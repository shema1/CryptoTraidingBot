"""Прив'язка «акаунт ↔ режим ↔ ключ ↔ комп'ютер» і перевірка ключів при старті (ТЗ §6.4, §14, T3.6).

БД — транзакція тесту (`conn`, відкат після тесту); коміти модуля стають savepoint-ами. Біржа — підставне джерело
дозволів (межа адаптера), без мережі. Кожен тест бере свій `HOST_ID`, щоб не чіпати акаунти інших тестів у БД воркера.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from pydantic import SecretStr
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.api.models import AuditLog
from app.core.clock import FakeClock
from app.core.config import Settings
from app.exchange.accounts import (
    UNVERIFIABLE_CONFIRM_ACTION,
    TradingBlock,
    account_trading_block,
    credentials_for,
    expected_key_set,
    run_startup_key_checks,
)
from app.exchange.bybit import ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.errors import ExchangeTimeout
from app.exchange.key_check import ApiKeyInfo, key_fingerprint
from app.exchange.models import ExchangeAccount
from tests.exchange.factories import FAKE_NOW_MS

KEY = "AAkeyForAccountsTest1"
SECRET = "AAsecretForAccountsTest0123456789"  # noqa: S105 — вигаданий рядок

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
        "permissions": {"ContractTrade": ("Order", "Position")},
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
        self.closed = 0

    @asynccontextmanager
    async def __call__(self, mode: ExchangeMode, credentials: BybitCredentials) -> AsyncIterator[_Source]:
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


async def _confirm(conn: AsyncConnection, account_id: uuid.UUID, target: str, *, confirmed: bool = True) -> None:
    await conn.execute(
        insert(AuditLog).values(
            actor="cli",
            action=UNVERIFIABLE_CONFIRM_ACTION,
            account_id=account_id,
            target=target,
            reason="перевірено вручну в кабінеті Bybit",
            confirmed=confirmed,
        )
    )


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
    assert factory.closed == 1
    row = await _row(conn, account)
    assert row.key_check_result == "OK"
    assert row.key_check_at_ms == FAKE_NOW_MS
    assert row.key_check_details is not None
    assert row.key_check_details["key_fingerprint"] == key_fingerprint(SecretStr(KEY))
    assert row.key_check_details["permissions"] == {"ContractTrade": ["Order", "Position"]}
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
        async def __call__(self, mode: ExchangeMode, credentials: BybitCredentials) -> AsyncIterator[_Source]:
            if mode is ExchangeMode.DEMO:
                raise RuntimeError("adapter construction failed")
            async with super().__call__(mode, credentials) as source:
                yield source

    keys = {**_demo_keys(), "bybit_testnet_api_key": KEY + "T", "bybit_testnet_api_secret": SECRET + "T"}
    statuses = await run_startup_key_checks(
        _sessions(conn), _settings("t8", **keys), source_factory=_BrokenForDemo(_info())
    )
    by_id = {status.account_id: status.key_check_result for status in statuses}
    assert by_id == {demo: "CHECK_FAILED", testnet: "OK"}


# --- Допуск до торгівлі (для T5.1/T4.4) ---


@pytest.mark.asyncio
async def test_trading_block_requires_a_check_by_this_process(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="u1")
    settings = _settings("u1", **_demo_keys())
    async with _sessions(conn)() as session:
        assert await account_trading_block(session, account, host_id="u1", checked_since_ms=0) == (
            TradingBlock.KEY_NOT_CHECKED
        )
    await run_startup_key_checks(_sessions(conn), settings, source_factory=_Factory(_info()))
    async with _sessions(conn)() as session:
        assert await account_trading_block(session, account, host_id="u1", checked_since_ms=FAKE_NOW_MS) is None
        # Результат попереднього запуску процесу не рахується.
        stale = await account_trading_block(session, account, host_id="u1", checked_since_ms=FAKE_NOW_MS + 1)
        assert stale == TradingBlock.KEY_NOT_CHECKED
        assert await account_trading_block(session, account, host_id="u2", checked_since_ms=0) == (
            TradingBlock.HOST_ID_MISMATCH
        )
        assert await account_trading_block(session, uuid.uuid4(), host_id="u1", checked_since_ms=0) == (
            TradingBlock.ACCOUNT_NOT_FOUND
        )


@pytest.mark.asyncio
async def test_unverifiable_needs_a_confirmation_for_this_very_key(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    account = await _account(conn, host="u3")
    settings = _settings("u3", **_demo_keys())
    factory = _Factory(_info(permissions={"FiatP2P": ("FiatP2POrder",)}))
    await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)

    async def block() -> TradingBlock | None:
        async with _sessions(conn)() as session:
            return await account_trading_block(session, account, host_id="u3", checked_since_ms=FAKE_NOW_MS)

    assert await block() == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    await _confirm(conn, account, key_fingerprint(SecretStr("another-key-123")))
    assert await block() == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    await _confirm(conn, account, key_fingerprint(SecretStr(KEY)), confirmed=False)
    assert await block() == TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    await _confirm(conn, account, key_fingerprint(SecretStr(KEY)))
    assert await block() is None
    statuses = await run_startup_key_checks(_sessions(conn), settings, source_factory=factory)
    assert statuses[0].block is None
    assert statuses[0].unverifiable_confirmed is True


@pytest.mark.asyncio
async def test_confirmation_never_unblocks_withdraw(conn: AsyncConnection, fake_clock: FakeClock) -> None:
    account = await _account(conn, host="u4")
    await run_startup_key_checks(
        _sessions(conn),
        _settings("u4", **_demo_keys()),
        source_factory=_Factory(_info(permissions={"Wallet": ("Withdraw",)})),
    )
    await _confirm(conn, account, key_fingerprint(SecretStr(KEY)))
    async with _sessions(conn)() as session:
        assert await account_trading_block(session, account, host_id="u4", checked_since_ms=0) == (
            TradingBlock.KEY_CHECK
        )
