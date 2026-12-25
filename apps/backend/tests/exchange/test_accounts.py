"""Прив'язка «акаунт ↔ режим ↔ ключ ↔ комп'ютер» і перевірка ключів при старті (ТЗ §6.4, §14, T3.6).

БД — транзакція тесту (`conn`, відкат після тесту); коміти модуля стають savepoint-ами. Біржа — підставне джерело
дозволів (межа адаптера), без мережі. Кожен тест бере свій `HOST_ID`, щоб не чіпати акаунти інших тестів у БД воркера.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from pydantic import SecretStr
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.api.models import AuditLog
from app.core.clock import FakeClock
from app.core.config import Settings
from app.exchange import accounts as accounts_module
from app.exchange.accounts import (
    UNVERIFIABLE_CONFIRM_ACTION,
    SourceFactory,
    TradingBlock,
    account_trading_block,
    bybit_source_factory,
    confirmation_target,
    credentials_for,
    expected_key_set,
    key_statuses,
    run_startup_key_checks,
)
from app.exchange.bybit import ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.errors import ExchangeTimeout, MalformedResponse
from app.exchange.key_check import ApiKeyInfo, ApiKeyInfoSource, key_fingerprint
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import AccountRateLimiter, ProcessRole, RateLimiter
from tests.exchange.factories import FAKE_NOW_MS
from tests.exchange.test_bybit_private import _open
from tests.exchange.test_bybit_public import _ok
from tests.exchange.test_key_check import API_KEY as BODY_API_KEY
from tests.exchange.test_key_check import _key_body, _key_handler

KEY = "AAkeyForAccountsTest1"
SECRET = "AAsecretForAccountsTest0123456789"  # noqa: S105 — вигаданий рядок
# Як реальний ключ бота (T3.9): «Контракт: Ордери» в кабінеті дає і `Derivatives: DerivativesTrade`.
TRADE = {"ContractTrade": ("Order", "Position"), "Derivatives": ("DerivativesTrade",)}
# Ключ з усіма торговими дозволами й незнайомим дозволом — `UNVERIFIABLE` (без торгових був би блок T3.12).
UNKNOWN = {**TRADE, "FiatP2P": ("FiatP2POrder",)}
NO_POSITION = {"ContractTrade": ("Order",), "Derivatives": ("DerivativesTrade",)}

pytestmark = pytest.mark.integration


def _settings(host: str = "t1", **keys: str) -> Settings:
    values: dict[str, Any] = {"host_id": host}
    values.update({name: SecretStr(value) for name, value in keys.items()})
    return Settings(_env_file=None, **values)  # type: ignore[arg-type]


def _demo_keys() -> dict[str, str]:
    return {"bybit_demo_api_key": KEY, "bybit_demo_api_secret": SECRET}


def _info(**overrides: object) -> ApiKeyInfo:
    values: dict[str, object] = {
        "read_only": False,
        "permissions": TRADE,
        "ip_bound": True,
        "is_master": False,
        "deadline_day": None,
        "expired_at": None,
        "uta": 1,
    }
    values.update(overrides)
    return ApiKeyInfo(**values)  # type: ignore[arg-type]


class _Source:
    def __init__(self, answer: ApiKeyInfo | BaseException) -> None:
        self._answer = answer

    async def fetch_api_key_info(self) -> ApiKeyInfo:
        if isinstance(self._answer, BaseException):
            raise self._answer
        return self._answer


class _Factory:
    """Підставне джерело дозволів: пам'ятає, з яким режимом і ключем його створили, і чи закрили."""

    def __init__(self, answer: ApiKeyInfo | BaseException) -> None:
        self.answer = answer
        self.opened: list[tuple[ExchangeMode, str]] = []
        self.account_ids: list[uuid.UUID] = []
        self.closed = 0

    @asynccontextmanager
    async def __call__(
        self, account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials
    ) -> AsyncIterator[_Source]:
        self.account_ids.append(account_id)
        self.opened.append((mode, credentials.api_key.get_secret_value()))
        try:
            yield _Source(self.answer)
        finally:
            self.closed += 1


def _sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


async def _account(
    conn: AsyncConnection, *, mode: str = "demo", host: str = "t1", key_set: str | None = None
) -> uuid.UUID:
    suffix = uuid.uuid4().hex[:8]
    result = await conn.execute(
        insert(ExchangeAccount)
        .values(
            name=f"acc-{suffix}",
            exchange="bybit",
            mode=mode,
            env_key_set=key_set or f"BYBIT_{mode.upper()}",
            allowed_host_id=host,
        )
        .returning(ExchangeAccount.id)
    )
    return result.scalar_one()


async def _row(conn: AsyncConnection, account_id: uuid.UUID) -> ExchangeAccount:
    async with AsyncSession(bind=conn) as session:
        return (await session.execute(select(ExchangeAccount).where(ExchangeAccount.id == account_id))).scalar_one()


async def _confirm(
    conn: AsyncConnection, account_id: uuid.UUID, target: str | None, *, confirmed: bool = True, actor: str = "cli"
) -> None:
    assert target is not None
    await conn.execute(
        insert(AuditLog).values(
            actor=actor,
            action=UNVERIFIABLE_CONFIRM_ACTION,
            account_id=account_id,
            target=target,
            reason="перевірено вручну в кабінеті Bybit",
            confirmed=confirmed,
        )
    )


async def _target(conn: AsyncConnection, account_id: uuid.UUID) -> str | None:
    row = await _row(conn, account_id)
    return confirmation_target(row.key_check_details, row.key_check_at_ms)


# --- Набір ключів і режим ---


def test_key_set_is_strictly_bybit_mode() -> None:
    assert expected_key_set(ExchangeMode.DEMO) == "BYBIT_DEMO"
    assert expected_key_set(ExchangeMode.TESTNET) == "BYBIT_TESTNET"
    assert expected_key_set(ExchangeMode.LIVE) == "BYBIT_LIVE"


def test_credentials_are_taken_only_for_their_mode() -> None:
    settings = _settings(**_demo_keys())
    demo, reason = credentials_for(settings, ExchangeMode.DEMO)
    assert demo is not None
    assert reason is None
    assert demo.api_key.get_secret_value() == KEY
    for mode in (ExchangeMode.TESTNET, ExchangeMode.LIVE):
        assert credentials_for(settings, mode) == (None, "key_not_configured")


@pytest.mark.parametrize(
    "keys",
    [{"bybit_demo_api_key": KEY}, {"bybit_demo_api_secret": SECRET}],
    ids=["no-secret", "no-key"],
)
def test_half_a_key_is_missing(keys: dict[str, str]) -> None:
    assert credentials_for(_settings(**keys), ExchangeMode.DEMO) == (None, "key_incomplete")


def test_blank_key_is_missing_without_echo() -> None:
    with capture_logs() as logs:
        creds, reason = credentials_for(
            _settings(bybit_demo_api_key=" " + KEY, bybit_demo_api_secret=SECRET), ExchangeMode.DEMO
        )
    assert (creds, reason) == (None, "key_malformed")
    assert KEY not in repr(logs)


# --- Перевірка при старті ---


@pytest.mark.asyncio
async def test_ok_key_is_stored_with_time_details_and_fingerprint(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="t1")
    factory = _Factory(_info())
    statuses = await run_startup_key_checks(_sessions(conn), _settings("t1", **_demo_keys()), source_factory=factory)
    assert [status.account_id for status in statuses] == [account]
    assert statuses[0].block is None
    assert factory.opened == [(ExchangeMode.DEMO, KEY)]
    # Перевірка йде через чергу лімітера саме цього акаунта (T3.8).
    assert factory.account_ids == [account]
    assert factory.closed == 1
    row = await _row(conn, account)
    assert row.key_check_result == "OK"
    assert row.key_check_at_ms == FAKE_NOW_MS
    assert row.key_check_details is not None
    assert row.key_check_details["key_fingerprint"] == key_fingerprint(SecretStr(KEY))
    assert row.key_check_details["permissions"] == {
        "ContractTrade": ["Order", "Position"],
        "Derivatives": ["DerivativesTrade"],
    }
    text = repr(row.key_check_details)
    assert KEY not in text
    assert SECRET not in text


@pytest.mark.asyncio
async def test_withdraw_key_blocks_and_logs_critical_without_the_key(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    account = await _account(conn, host="t2")
    factory = _Factory(_info(permissions={"Wallet": ("Withdraw",)}))
    with capture_logs() as logs:
        statuses = await run_startup_key_checks(
            _sessions(conn), _settings("t2", **_demo_keys()), source_factory=factory
        )
    assert statuses[0].block == TradingBlock.KEY_CHECK
    assert statuses[0].key_check_result == "WITHDRAW_ENABLED"
    assert (await _row(conn, account)).key_check_result == "WITHDRAW_ENABLED"
    critical = [entry for entry in logs if entry["log_level"] == "critical"]
    assert [entry["event"] for entry in critical] == ["key_withdraw_enabled"]
    assert critical[0]["account_id"] == str(account)
    assert KEY not in repr(logs)
    assert SECRET not in repr(logs)


@pytest.mark.asyncio
async def test_missing_key_is_recorded_without_network(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="t3")
    factory = _Factory(_info())
    statuses = await run_startup_key_checks(_sessions(conn), _settings("t3"), source_factory=factory)
    assert factory.opened == []
    assert statuses[0].key_check_result == "KEY_MISSING"
    row = await _row(conn, account)
    assert row.key_check_result == "KEY_MISSING"
    assert row.key_check_details == {"reason": "key_not_configured", "warnings": []}


@pytest.mark.asyncio
async def test_key_set_of_another_mode_is_never_used(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    """Адаптер іншого режиму не потрапляє до акаунта: live-акаунт з набором BYBIT_DEMO — без мережі, KEY_MISSING."""
    account = await _account(conn, mode="live", host="t4", key_set="BYBIT_DEMO")
    factory = _Factory(_info())
    statuses = await run_startup_key_checks(_sessions(conn), _settings("t4", **_demo_keys()), source_factory=factory)
    assert factory.opened == []
    assert statuses[0].block == TradingBlock.KEY_SET_MISMATCH
    row = await _row(conn, account)
    assert row.key_check_result == "KEY_MISSING"
    assert row.key_check_details == {"reason": "key_set_mismatch", "warnings": []}


@pytest.mark.asyncio
async def test_foreign_host_account_is_neither_checked_nor_written(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    account = await _account(conn, host="t6")
    factory = _Factory(_info())
    statuses = await run_startup_key_checks(_sessions(conn), _settings("t5", **_demo_keys()), source_factory=factory)
    assert account not in [status.account_id for status in statuses]
    assert factory.opened == []
    assert (await _row(conn, account)).key_check_result is None


@pytest.mark.asyncio
async def test_check_failure_is_check_failed_not_ok(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="t7")
    factory = _Factory(ExchangeTimeout("timeout"))
    statuses = await run_startup_key_checks(_sessions(conn), _settings("t7", **_demo_keys()), source_factory=factory)
    assert statuses[0].key_check_result == "CHECK_FAILED"
    assert statuses[0].block == TradingBlock.KEY_CHECK
    assert (await _row(conn, account)).key_check_result == "CHECK_FAILED"
    assert factory.closed == 1


@pytest.mark.asyncio
async def test_one_account_failing_does_not_stop_the_others(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    demo = await _account(conn, host="t8")
    testnet = await _account(conn, mode="testnet", host="t8")

    class _BrokenForDemo(_Factory):
        @asynccontextmanager
        async def __call__(
            self, account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials
        ) -> AsyncIterator[_Source]:
            if mode is ExchangeMode.DEMO:
                raise RuntimeError("adapter construction failed")
            async with super().__call__(account_id, mode, credentials) as source:
                yield source

    keys = {**_demo_keys(), "bybit_testnet_api_key": KEY + "T", "bybit_testnet_api_secret": SECRET + "T"}
    statuses = await run_startup_key_checks(
        _sessions(conn), _settings("t8", **keys), source_factory=_BrokenForDemo(_info())
    )
    by_id = {status.account_id: status.key_check_result for status in statuses}
    assert by_id == {demo: "CHECK_FAILED", testnet: "OK"}


# --- Допуск до торгівлі (для T5.1/T4.4) ---


async def _block(
    conn: AsyncConnection, account_id: uuid.UUID, settings: Settings, since: int = FAKE_NOW_MS
) -> TradingBlock | None:
    async with _sessions(conn)() as session:
        return await account_trading_block(session, account_id, settings=settings, checked_since_ms=since)


async def _listed(
    conn: AsyncConnection, account_id: uuid.UUID, settings: Settings, since: int = FAKE_NOW_MS
) -> TradingBlock | None:
    async with _sessions(conn)() as session:
        statuses = await key_statuses(session, settings=settings, checked_since_ms=since)
    return next(status.block for status in statuses if status.account_id == account_id)


@pytest.mark.asyncio
async def test_trading_block_requires_a_check_by_this_process(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="u1")
    settings = _settings("u1", **_demo_keys())
    assert await _block(conn, account, settings, since=0) == TradingBlock.KEY_NOT_CHECKED
    await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info()))
    assert await _block(conn, account, settings) is None
    # Результат попереднього запуску процесу не рахується.
    assert await _block(conn, account, settings, since=FAKE_NOW_MS + 1) == TradingBlock.KEY_NOT_CHECKED
    assert await _block(conn, account, _settings("u2", **_demo_keys()), since=0) == TradingBlock.HOST_ID_MISMATCH
    async with _sessions(conn)() as session:
        missing = await account_trading_block(session, uuid.uuid4(), settings=settings, checked_since_ms=0)
    assert missing == TradingBlock.ACCOUNT_NOT_FOUND


@pytest.mark.asyncio
async def test_result_for_another_key_than_in_env_is_not_admitted(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    # Рев'ю T3.6: результат міг записати інший процес (інший `.env`) уже після старту цього — допуск лише для
    # того ключа, який тримає цей процес.
    account = await _account(conn, host="u6")
    await run_startup_key_checks(_sessions(conn), _settings("u6", **_demo_keys()), source_factory=_Factory(_info()))
    other_key = _settings("u6", bybit_demo_api_key="AAanotherKeyAccounts1", bybit_demo_api_secret=SECRET)
    assert await _block(conn, account, other_key) == TradingBlock.KEY_NOT_CHECKED
    assert await _listed(conn, account, other_key) == TradingBlock.KEY_NOT_CHECKED
    assert await _block(conn, account, _settings("u6")) == TradingBlock.KEY_NOT_CHECKED


@pytest.mark.asyncio
async def test_unverifiable_needs_a_cli_confirmation_for_this_key_and_permissions(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    account = await _account(conn, host="u3")
    settings = _settings("u3", **_demo_keys())
    factory = _Factory(_info(permissions=UNKNOWN))
    await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    target = await _target(conn, account)
    assert target is not None
    assert target.startswith(key_fingerprint(SecretStr(KEY)) + "/scope:")

    assert await _block(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    # Відбиток іншого ключа, лише відбиток ключа (без набору дозволів), непідтверджений запис, запис не з терміналу.
    await _confirm(conn, account, key_fingerprint(SecretStr("another-key-123")))
    await _confirm(conn, account, key_fingerprint(SecretStr(KEY)))
    await _confirm(conn, account, target, confirmed=False)
    await _confirm(conn, account, target, actor="api")
    assert await _block(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    assert await _listed(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    await _confirm(conn, account, target)
    assert await _block(conn, account, settings) is None
    assert await _listed(conn, account, settings) is None
    statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert statuses[0].block is None
    assert statuses[0].unverifiable_confirmed is True


@pytest.mark.asyncio
async def test_new_permission_on_the_same_key_needs_a_new_confirmation(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    # Рев'ю T3.6: дозволи ключа редагуються в кабінеті без зміни ключа — підтвердження стосується лише того набору,
    # який бачила людина.
    account = await _account(conn, host="u7")
    settings = _settings("u7", **_demo_keys())
    await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info(permissions=UNKNOWN)))
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings) is None
    fake_clock.advance(1_000)
    statuses = await run_startup_key_checks(
        _sessions(conn),
        settings,
        source_factory=_Factory(_info(permissions={**UNKNOWN, "BitCard": ("BitCardTrade",)})),
    )
    assert statuses[0].block == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    assert statuses[0].unverifiable_confirmed is False
    assert await _block(conn, account, settings, since=FAKE_NOW_MS + 1_000) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED


def test_confirmation_target_ignores_order_and_empty_categories() -> None:
    # `read_only: False` пише кожна справжня перевірка з переліком дозволів; без нього `target` — `None` (T3.13).
    common = {"key_fingerprint": "sha256:00", "reason": "r", "read_only": False}
    base = {**common, "permissions": {"A": ["x", "y"], "B": []}}
    same = {**common, "permissions": {"A": ["y", "x"], "C": []}}
    assert confirmation_target(base, 1) is not None
    assert confirmation_target(base, 1) == confirmation_target(same, 1)
    assert confirmation_target({**base, "reason": "other"}, 1) != confirmation_target(base, 1)
    assert confirmation_target({**base, "permissions": {"A": ["x"]}}, 1) != confirmation_target(base, 1)
    assert confirmation_target({**base, "key_fingerprint": "sha256:01"}, 1) != confirmation_target(base, 1)
    assert confirmation_target({"reason": "r"}, 1) is None
    assert confirmation_target(None, 1) is None


def test_confirmation_target_depends_on_read_only() -> None:
    """T3.13: ключ лише на читання підтвердити не можна, а ознака «лише читання» — частина того, що бачила людина."""
    unknown = {"key_fingerprint": "sha256:00", "reason": "r", "permissions": {"A": ["x", "y"], "B": []}}
    write = {**unknown, "read_only": False}
    assert confirmation_target({**unknown, "read_only": True}, 1) is None
    target = confirmation_target(write, 1)
    assert target is not None
    # Ознака входить у відбиток: запис, даний до T3.13, не діє.
    assert target != _target_before_t3_13(unknown)
    # Порядок і порожні категорії на відбиток не впливають і з цією ознакою; час перевірки — теж.
    assert confirmation_target({**write, "permissions": {"C": [], "A": ["y", "x"]}}, 2) == target
    # Одноразове підтвердження (біржа не повернула ні дозволів, ні ознаки) лишається.
    one_time = {"key_fingerprint": "sha256:00", "reason": "malformed_response"}
    assert confirmation_target(one_time, 1) is not None
    assert confirmation_target({**one_time, "read_only": True}, 1) is None


# --- T3.13: ключ лише на читання не допускається й не підтверджується ---


def _target_before_t3_13(details: dict[str, Any]) -> str:
    """`confirmation_target`, як його рахував код до T3.13: без ознаки «лише читання»."""
    permissions = {category: sorted(items) for category, items in details["permissions"].items() if items}
    scope = {"reason": details["reason"], "permissions": dict(sorted(permissions.items()))}
    encoded = json.dumps(scope, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return f"{details['key_fingerprint']}/scope:{hashlib.sha256(encoded).hexdigest()[:16]}"


async def _set_check(conn: AsyncConnection, account_id: uuid.UUID, *, result: str, details: dict[str, Any]) -> None:
    await conn.execute(
        update(ExchangeAccount)
        .where(ExchangeAccount.id == account_id)
        .values(key_check_result=result, key_check_details=details)
    )


@pytest.mark.asyncio
async def test_confirmed_key_switched_to_read_only_is_blocked(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    """Підтверджений ключ на запис перемкнули на «лише читання»: після перезапуску допуску немає."""
    account = await _account(conn, host="r1")
    settings = _settings("r1", **_demo_keys())
    await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info(permissions=UNKNOWN)))
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings) is None
    fake_clock.advance(1_000)
    with capture_logs() as logs:
        statuses = await run_startup_key_checks(
            _sessions(conn), settings, source_factory=_Factory(_info(read_only=True, permissions=UNKNOWN))
        )
    assert statuses[0].key_check_result == "READ_ONLY"
    assert statuses[0].block == TradingBlock.KEY_CHECK
    assert statuses[0].unverifiable_confirmed is False
    assert statuses[0].warnings == ("unknown_permission:FiatP2P.FiatP2POrder",)
    assert [entry["reason"] for entry in logs if entry["event"] == "key_check_blocked"] == ["read_only"]
    since = FAKE_NOW_MS + 1_000
    assert await _block(conn, account, settings, since=since) == TradingBlock.KEY_CHECK
    assert await _listed(conn, account, settings, since=since) == TradingBlock.KEY_CHECK


@pytest.mark.asyncio
async def test_confirmation_given_to_a_read_only_key_does_not_admit_it_after_switching_to_write(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    """Запис до T3.13 дали ключу лише на читання. Той самий ключ перемкнули на запис з тими самими дозволами: людина
    цього стану не бачила, тож старий запис не діє, а нове підтвердження — діє."""
    account = await _account(conn, host="r2")
    settings = _settings("r2", **_demo_keys())
    factory = _Factory(_info(permissions=UNKNOWN))
    await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    details = (await _row(conn, account)).key_check_details
    assert details is not None
    await _confirm(conn, account, _target_before_t3_13(details))
    assert await _block(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    assert await _listed(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    # Ключ на запис з незнайомим дозволом і далі підтверджується, і нова перевірка підтвердження не скидає.
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings) is None
    fake_clock.advance(1_000)
    statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert statuses[0].block is None
    assert statuses[0].unverifiable_confirmed is True


@pytest.mark.asyncio
async def test_old_unverifiable_row_of_a_read_only_key_is_not_admitted(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    """Рядок, який записав код до T3.13 (`UNVERIFIABLE`, `read_only = true`), допуску не дає навіть із записом
    підтвердження: друга межа, незалежна від `classify_key_info`."""
    account = await _account(conn, host="r3")
    settings = _settings("r3", **_demo_keys())
    await run_startup_key_checks(
        _sessions(conn), settings, source_factory=_Factory(_info(read_only=True, permissions=UNKNOWN))
    )
    details = dict((await _row(conn, account)).key_check_details or {})
    details["reason"] = "unknown_permission:FiatP2P.FiatP2POrder"
    assert details["read_only"] is True
    await _set_check(conn, account, result="UNVERIFIABLE", details=details)
    await _confirm(conn, account, _target_before_t3_13(details))
    assert await _block(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    assert await _listed(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    assert await _target(conn, account) is None


@pytest.mark.asyncio
async def test_read_only_key_switched_to_write_without_positions_is_never_admitted(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    """Сценарій задачі: лише читання з незнайомим дозволом → у кабінеті увімкнули запис без «Позицій» → перезапуск.
    Допуску немає ні до, ні після перезапуску, і жодне підтвердження його не дає."""
    account = await _account(conn, host="r4")
    settings = _settings("r4", **_demo_keys())
    no_position = {**NO_POSITION, "FiatP2P": ("FiatP2POrder",)}
    await run_startup_key_checks(
        _sessions(conn), settings, source_factory=_Factory(_info(read_only=True, permissions=no_position))
    )
    assert (await _row(conn, account)).key_check_result == "READ_ONLY"
    assert await _target(conn, account) is None
    # До перезапуску діє стара перевірка: ключ уже на запис, але допуску немає.
    assert await _block(conn, account, settings) == TradingBlock.KEY_CHECK
    fake_clock.advance(1_000)
    statuses = await run_startup_key_checks(
        _sessions(conn), settings, source_factory=_Factory(_info(permissions=no_position))
    )
    assert statuses[0].key_check_result == "TRADE_PERMISSION_MISSING"
    assert statuses[0].block == TradingBlock.KEY_CHECK
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings, since=FAKE_NOW_MS + 1_000) == TradingBlock.KEY_CHECK


# Зіпсована відповідь `query-api` через справжній парсер адаптера: факти, які біржа однозначно повідомила, не губляться.


def _adapter_factory(clock: FakeClock, body: dict[str, object]) -> SourceFactory:
    """Справжній `BybitAdapter` з підставним HTTP: розбір → `check_key` → `confirmation_target` → допуск."""

    @asynccontextmanager
    async def factory(
        account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials
    ) -> AsyncIterator[ApiKeyInfoSource]:
        async with _open(clock, _key_handler(_ok(body))) as (adapter, _limiter, _private):
            yield adapter

    return factory


_LISTED: dict[str, object] = {"ContractTrade": ["Order", "Position"], "Derivatives": ["DerivativesTrade"]}
_BROKEN_FIELDS: list[tuple[str, dict[str, object]]] = [
    ("ips-null", {"ips": None}),
    ("ips-str", {"ips": "*"}),
    ("deadline-str", {"deadlineDay": "3"}),
    ("master-str", {"isMaster": "false"}),
    ("uta-str", {"uta": "1"}),
    ("expired-int", {"expiredAt": 0}),
]
_BROKEN_PERMISSIONS: list[tuple[str, dict[str, object]]] = [
    ("category-null", {"permissions": {**_LISTED, "FiatP2P": None}}),
    ("permissions-list", {"permissions": []}),
    ("permissions-null", {"permissions": None}),
]
_BROKEN = _BROKEN_FIELDS + _BROKEN_PERMISSIONS


def _assert_nothing_leaked(logs: object, details: dict[str, Any]) -> None:
    text = repr(logs) + repr(details)
    for value in (KEY, SECRET, BODY_API_KEY, "24617703", "24617000", "203.0.113.7"):
        assert value not in text


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", [item for _, item in _BROKEN], ids=[name for name, _ in _BROKEN])
async def test_read_only_in_a_malformed_answer_is_still_read_only(
    conn: AsyncConnection, fake_clock: FakeClock, broken: dict[str, object]
) -> None:
    """Рев'ю T3.13: `readOnly = 1` поруч із зіпсованим полем губився, і ключ можна було підтвердити одноразово."""
    account = await _account(conn, host="r5")
    settings = _settings("r5", **_demo_keys())
    factory = _adapter_factory(fake_clock, _key_body(readOnly=1, **broken))
    with capture_logs() as logs:
        statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert (statuses[0].key_check_result, statuses[0].reason) == ("READ_ONLY", "read_only")
    # Видно, що відповідь зіпсована.
    assert statuses[0].warnings == ("malformed_response",)
    assert statuses[0].block == TradingBlock.KEY_CHECK
    row = await _row(conn, account)
    details = dict(row.key_check_details or {})
    assert details["read_only"] is True
    assert confirmation_target(details, row.key_check_at_ms) is None
    assert await _block(conn, account, settings) == TradingBlock.KEY_CHECK
    assert await _listed(conn, account, settings) == TradingBlock.KEY_CHECK
    _assert_nothing_leaked(logs, details)


_WITHDRAW_BROKEN = [
    (name, {"permissions": {**_LISTED, "Wallet": ["AccountTransfer", "Withdraw"]}, **item})
    for name, item in _BROKEN_FIELDS
] + [
    ("category-null", {"permissions": {"FiatP2P": None, "Wallet": ["AccountTransfer", "Withdraw"]}}),
    ("item-int", {"permissions": {"Wallet": [1, "Withdraw"]}}),
    ("not-a-list", {"permissions": {"Wallet": "Withdraw"}}),
    ("not-an-object", {"permissions": ["Withdraw"]}),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("read_only", [0, 1, "1"], ids=["write", "read-only", "flag-broken"])
@pytest.mark.parametrize("broken", [item for _, item in _WITHDRAW_BROKEN], ids=[name for name, _ in _WITHDRAW_BROKEN])
async def test_withdraw_in_a_malformed_answer_is_still_withdraw(
    conn: AsyncConnection, fake_clock: FakeClock, broken: dict[str, object], read_only: object
) -> None:
    """Видиме право виводу важливіше за все інше, хоч би що ще було зіпсоване; підтвердження його не знімає."""
    account = await _account(conn, host="r6")
    settings = _settings("r6", **_demo_keys())
    factory = _adapter_factory(fake_clock, _key_body(readOnly=read_only, **broken))
    with capture_logs() as logs:
        statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert (statuses[0].key_check_result, statuses[0].reason) == ("WITHDRAW_ENABLED", "withdraw_permission")
    assert statuses[0].warnings == ("malformed_response",)
    critical = [entry["event"] for entry in logs if entry["log_level"] == "critical"]
    assert critical == ["key_withdraw_enabled"]
    details = dict((await _row(conn, account)).key_check_details or {})
    target = await _target(conn, account)
    if target is not None:
        await _confirm(conn, account, target)
    assert await _block(conn, account, settings) == TradingBlock.KEY_CHECK
    assert await _listed(conn, account, settings) == TradingBlock.KEY_CHECK
    _assert_nothing_leaked(logs, details)


_STILL_UNKNOWN = [(f"write-{name}", {"readOnly": 0, **item}) for name, item in _BROKEN] + [
    ("flag-2", {"readOnly": 2}),
    ("flag-str", {"readOnly": "1"}),
    ("flag-bool", {"readOnly": True}),
    ("flag-null", {"readOnly": None}),
    ("flag-and-field", {"readOnly": "1", "ips": None}),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [item for _, item in _STILL_UNKNOWN], ids=[name for name, _ in _STILL_UNKNOWN])
async def test_malformed_answer_without_known_facts_stays_one_time_unverifiable(
    conn: AsyncConnection, fake_clock: FakeClock, body: dict[str, object]
) -> None:
    """Ключ на запис або зіпсована сама ознака — як і було: `UNVERIFIABLE`, підтвердження до наступної перевірки."""
    account = await _account(conn, host="r7")
    settings = _settings("r7", **_demo_keys())
    factory = _adapter_factory(fake_clock, _key_body(**body))
    with capture_logs() as logs:
        statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert (statuses[0].key_check_result, statuses[0].reason) == ("UNVERIFIABLE", "malformed_response")
    details = dict((await _row(conn, account)).key_check_details or {})
    assert details == {
        "reason": "malformed_response",
        "warnings": [],
        "key_fingerprint": key_fingerprint(SecretStr(KEY)),
    }
    _assert_nothing_leaked(logs, details)
    assert await _block(conn, account, settings) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings) is None
    fake_clock.advance(1_000)
    statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert statuses[0].block == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED


@pytest.mark.parametrize("read_only", [None, 0, 1, "false", "true"], ids=repr)
def test_permission_list_without_an_explicit_write_flag_cannot_be_confirmed(read_only: object) -> None:
    """Перелік дозволів є, а «ключ на запис» прямо не сказано — підтвердити не можна (fail-closed)."""
    listed = {"key_fingerprint": "sha256:00", "reason": "r", "permissions": {"A": ["x"]}}
    assert confirmation_target({**listed, "read_only": read_only}, 1) is None
    assert confirmation_target(listed, 1) is None
    assert confirmation_target({**listed, "read_only": False}, 1) is not None


@pytest.mark.asyncio
async def test_confirmation_never_unblocks_other_results(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="u4")
    settings = _settings("u4", **_demo_keys())
    await run_startup_key_checks(
        _sessions(conn), settings, source_factory=_Factory(_info(permissions={"Wallet": ("Withdraw",)}))
    )
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings) == TradingBlock.KEY_CHECK
    assert await _listed(conn, account, settings) == TradingBlock.KEY_CHECK


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "permissions",
    [NO_POSITION, {**NO_POSITION, "FiatP2P": ("FiatP2POrder",)}],
    ids=["no-position", "no-position-and-unknown"],
)
async def test_missing_trade_permission_blocks_and_a_confirmation_does_not_help(
    conn: AsyncConnection, fake_clock: FakeClock, permissions: dict[str, tuple[str, ...]]
) -> None:
    """T3.12: ключ без «Позицій» не допускає жодне ручне підтвердження — ні нове, ні дане раніше для `UNVERIFIABLE`."""
    account = await _account(conn, host="u4")
    settings = _settings("u4", **_demo_keys())
    with capture_logs() as logs:
        statuses = await run_startup_key_checks(
            _sessions(conn), settings, source_factory=_Factory(_info(permissions=permissions))
        )
    assert statuses[0].block == TradingBlock.KEY_CHECK
    assert statuses[0].key_check_result == "TRADE_PERMISSION_MISSING"
    assert statuses[0].reason == "missing_trade_permission:ContractTrade.Position"
    assert (await _row(conn, account)).key_check_result == "TRADE_PERMISSION_MISSING"
    blocked = [entry for entry in logs if entry["event"] == "key_check_blocked"]
    assert [(entry["log_level"], entry["reason"]) for entry in blocked] == [
        ("error", "missing_trade_permission:ContractTrade.Position")
    ]
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings) == TradingBlock.KEY_CHECK
    assert await _listed(conn, account, settings) == TradingBlock.KEY_CHECK


@pytest.mark.asyncio
async def test_adding_the_missing_permission_unblocks_the_same_key_after_a_new_check(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    """Галочку додали в кабінеті: ключ той самий, але допуск з'являється лише після нової перевірки (перезапуску)."""
    account = await _account(conn, host="u4")
    settings = _settings("u4", **_demo_keys())
    await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info(permissions=NO_POSITION)))
    assert await _block(conn, account, settings) == TradingBlock.KEY_CHECK
    fake_clock.advance(1_000)
    statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info()))
    assert statuses[0].key_check_result == "OK"
    assert await _block(conn, account, settings, since=FAKE_NOW_MS + 1_000) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "keys", "key_set", "expected"),
    [
        (_info(), True, None, None),
        (_info(permissions=UNKNOWN), True, None, TradingBlock.UNVERIFIABLE_NOT_CONFIRMED),
        (_info(permissions={"Wallet": ("Withdraw",)}), True, None, TradingBlock.KEY_CHECK),
        (_info(permissions=NO_POSITION), True, None, TradingBlock.KEY_CHECK),
        (_info(read_only=True), True, None, TradingBlock.KEY_CHECK),
        (ExchangeTimeout("t"), True, None, TradingBlock.KEY_CHECK),
        (_info(), False, None, TradingBlock.KEY_CHECK),
        (_info(), True, "BYBIT_DEMO_OTHER", TradingBlock.KEY_SET_MISMATCH),
    ],
    ids=["ok", "unverifiable", "withdraw", "no-position", "read-only", "check-failed", "no-key", "key-set"],
)
async def test_key_statuses_and_trading_block_agree(
    conn: AsyncConnection,
    fake_clock: FakeClock,
    answer: ApiKeyInfo | BaseException,
    keys: bool,
    key_set: str | None,
    expected: TradingBlock | None,
) -> None:
    account = await _account(conn, host="u8", key_set=key_set)
    settings = _settings("u8", **(_demo_keys() if keys else {}))
    statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(answer))
    assert [status.block for status in statuses if status.account_id == account] == [expected]
    assert await _block(conn, account, settings) == expected
    assert await _listed(conn, account, settings) == expected


@pytest.mark.asyncio
async def test_never_checked_account_is_not_checked_in_both(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="u9")
    settings = _settings("u9", **_demo_keys())
    assert await _block(conn, account, settings, since=0) == TradingBlock.KEY_NOT_CHECKED
    assert await _listed(conn, account, settings, since=0) == TradingBlock.KEY_NOT_CHECKED


@pytest.mark.asyncio
async def test_statuses_ignore_previous_runs_and_foreign_hosts(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    own = await _account(conn, host="u5")
    foreign = await _account(conn, mode="testnet", host="v5")
    settings = _settings("u5", **_demo_keys())
    await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info()))
    assert await _listed(conn, own, settings) is None
    assert await _listed(conn, foreign, settings) == TradingBlock.HOST_ID_MISMATCH
    # Результат попереднього запуску показується, але допуску не дає.
    async with _sessions(conn)() as session:
        stale = [
            s
            for s in await key_statuses(session, settings=settings, checked_since_ms=FAKE_NOW_MS + 1)
            if s.account_id == own
        ]
    assert stale[0].block == TradingBlock.KEY_NOT_CHECKED
    assert stale[0].key_check_result == "OK"
    assert stale[0].key_check_at_ms == FAKE_NOW_MS
    # Без `HOST_ID` жоден акаунт не допущений.
    no_host = Settings(_env_file=None, **{name: SecretStr(value) for name, value in _demo_keys().items()})  # type: ignore[arg-type]
    assert await _listed(conn, own, no_host) == TradingBlock.HOST_ID_MISMATCH


@pytest.mark.asyncio
async def test_api_view_of_real_statuses_has_no_key_or_fingerprint(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    # Рев'ю T3.6: відбиток лежить у `key_check_details` — у відповідь `/system/keys` він не потрапляє.
    from app.api.system import KeysResponse, _key_check

    account = await _account(conn, host="w1")
    settings = _settings("w1", **_demo_keys())
    await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info(permissions=UNKNOWN)))
    stored = (await _row(conn, account)).key_check_details or {}
    assert stored["key_fingerprint"] == key_fingerprint(SecretStr(KEY))
    async with _sessions(conn)() as session:
        statuses = [
            s for s in await key_statuses(session, settings=settings, checked_since_ms=0) if s.account_id == account
        ]
    body = KeysResponse(host_id="w1", accounts=[_key_check(status) for status in statuses]).model_dump_json()
    assert "UNVERIFIABLE_NOT_CONFIRMED" in body
    for value in (KEY, SECRET, key_fingerprint(SecretStr(KEY)), "scope:"):
        assert value not in body


def test_without_a_permission_list_the_confirmation_is_one_time() -> None:
    # Рішення власника (рев'ю T3.6, раунд 2): без переліку дозволів увімкнений пізніше Withdraw не змінив би `target`.
    details = {"key_fingerprint": "sha256:00", "reason": "malformed_response", "warnings": []}
    assert confirmation_target(details, 1) != confirmation_target(details, 2)
    assert confirmation_target(details, None) is None
    with_permissions = {
        **details,
        "reason": "unknown_permission:A.x",
        "read_only": False,
        "permissions": {"A": ["x"]},
    }
    assert confirmation_target(with_permissions, 1) is not None
    assert confirmation_target(with_permissions, 1) == confirmation_target(with_permissions, 2)


@pytest.mark.asyncio
async def test_malformed_answer_confirmation_lasts_only_until_the_next_check(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    account = await _account(conn, host="w2")
    settings = _settings("w2", **_demo_keys())
    factory = _Factory(MalformedResponse("bybit: permissions — не об'єкт"))
    await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert (await _row(conn, account)).key_check_result == "UNVERIFIABLE"
    await _confirm(conn, account, await _target(conn, account))
    assert await _block(conn, account, settings) is None
    fake_clock.advance(1_000)
    statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert statuses[0].block == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    assert await _block(conn, account, settings, since=FAKE_NOW_MS + 1_000) == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED


# --- Черга лімітера акаунта (T3.8) ---


@pytest.mark.asyncio
async def test_bybit_key_source_uses_the_queue_of_its_account(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[dict[str, Any]] = []

    class _RecordingAdapter:
        def __init__(self, **kwargs: Any) -> None:
            built.append(kwargs)

        async def aclose(self) -> None:
            built.append({"closed": True})

    monkeypatch.setattr(accounts_module, "BybitAdapter", _RecordingAdapter)
    settings = _settings("t1", **_demo_keys())
    limiter = RateLimiter.from_settings(settings, role=ProcessRole.TRADING)
    account_id = uuid.UUID("00000000-0000-4000-8000-0000000000c1")
    credentials = BybitCredentials(api_key=SecretStr(KEY), api_secret=SecretStr(SECRET))
    try:
        factory = bybit_source_factory(limiter, settings)
        async with factory(account_id, ExchangeMode.DEMO, credentials):
            pass
    finally:
        await limiter.aclose()
    queue = built[0]["limiter"]
    assert isinstance(queue, AccountRateLimiter)
    assert queue.account_id == account_id
    assert built[0]["mode"] is ExchangeMode.DEMO
    assert built[-1] == {"closed": True}
