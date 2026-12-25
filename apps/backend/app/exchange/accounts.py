"""Акаунти біржі: прив'язка «акаунт ↔ режим ↔ ключ ↔ комп'ютер» і перевірка ключів при старті (ТЗ §6.4, §14, T3.6).

Правила (рішення 0032):
- набір ключів акаунта — лише `BYBIT_<MODE>` його режиму (`expected_key_set`): ключ demo не потрапить до live-акаунта,
  а адаптер іншого режиму — до ботів акаунта. Інший набір → `KEY_MISSING` (`key_set_mismatch`) без мережі;
- акаунт із `allowed_host_id ≠ HOST_ID` цей комп'ютер не торгує й не перевіряє (його веде інший комп'ютер);
- перевірка — при кожному старті торгового процесу; результат, час і деталі (без ключа) — в `exchange_accounts`;
- допуск до торгівлі (`account_trading_block`, `key_statuses` — одна функція `_block`) вимагає перевірки **цим**
  процесом (`checked_since_ms`) саме ключа з `.env` цього процесу (відбиток) і результату `OK` або `UNVERIFIABLE` з
  ручним підтвердженням людиною з терміналу для цього ключа, набору дозволів і ознаки «лише читання» (`audit_log`,
  `UNVERIFIABLE_CONFIRM_ACTION`, `actor = cli`, `target` = `confirmation_target`). `WITHDRAW_ENABLED` і решту не
  знімає ніщо, крім іншого ключа й перезапуску; `TRADE_PERMISSION_MISSING` — ще й додані в кабінеті галочки того
  самого ключа, теж після перезапуску (T3.12). Ключ, про який біржа повідомила «лише читання», не допускається й не
  підтверджується ніколи: `READ_ONLY`, а `confirmation_target` для нього — `None` (T3.13).

Мережеві виклики — поза транзакціями: спершу читання акаунтів, потім запити до біржі, потім короткий запис на акаунт.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import AsyncIterator, Callable, Collection, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Final

from pydantic import SecretStr, ValidationError
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.models import AuditLog
from app.core.clock import now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.exchange.bybit import PRIVATE_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.key_check import (
    ApiKeyInfoSource,
    KeyCheckOutcome,
    KeyCheckResult,
    check_key,
    failed,
    key_fingerprint,
)
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import AccountRateLimiter, RateLimiter

_log = get_logger("app.exchange.accounts")

# Дія `audit_log`: людина підтвердила, що в ключа, який біржа не дала перевірити, немає права виводу.
UNVERIFIABLE_CONFIRM_ACTION: Final = "keys.unverifiable_confirmed"
# Хто може підтвердити: лише людина з терміналу (`python -m app.keys confirm`); запис від API чи іншого `actor` не діє.
UNVERIFIABLE_CONFIRM_ACTOR: Final = "cli"
_SCOPE_HEX: Final = 16
# ТЗ §6.4, рішення 0062 (T5.17): явно тестові режими. На машині розробки (без `HEARTBEAT_URL`) чужі акаунти цих
# режимів не дають сповіщення `no_own_accounts`, а свої — `live_account_without_heartbeat`; так само розрізняє їх
# «Потребує уваги» (T6.17). Live і будь-який інший режим сповіщають завжди (fail-closed).
TEST_ACCOUNT_MODES: Final[frozenset[str]] = frozenset({ExchangeMode.DEMO.value, ExchangeMode.TESTNET.value})

# (акаунт, режим, ключ) → джерело дозволів. Акаунт — щоб запит ішов у чергу лімітера саме цього UID (T3.8).
SourceFactory = Callable[[uuid.UUID, ExchangeMode, BybitCredentials], AbstractAsyncContextManager[ApiKeyInfoSource]]


class TradingBlock(StrEnum):
    """Чому боти акаунта не можуть стартувати на цьому комп'ютері (fail-closed)."""

    ACCOUNT_NOT_FOUND = "ACCOUNT_NOT_FOUND"
    HOST_ID_MISMATCH = "HOST_ID_MISMATCH"  # `allowed_host_id` акаунта ≠ `HOST_ID` (ТЗ §6.4)
    KEY_SET_MISMATCH = "KEY_SET_MISMATCH"  # `env_key_set` ≠ `BYBIT_<MODE>` режиму акаунта
    KEY_NOT_CHECKED = "KEY_NOT_CHECKED"  # цей процес ще не перевіряв ключ
    UNVERIFIABLE_NOT_CONFIRMED = "UNVERIFIABLE_NOT_CONFIRMED"  # біржа не дала перевірити, людина не підтвердила
    # Результат перевірки не `OK` (вивід, бракує торгового дозволу, лише читання, недійсний, немає, збій).
    KEY_CHECK = "KEY_CHECK"


@dataclass(frozen=True, slots=True)
class AccountKeyStatus:
    """Стан ключа акаунта для старту й `GET /system/keys` — без ключів."""

    account_id: uuid.UUID
    name: str
    mode: str
    allowed_host_id: str
    key_check_result: str | None
    key_check_at_ms: int | None
    reason: str | None
    warnings: tuple[str, ...]
    unverifiable_confirmed: bool
    block: TradingBlock | None


def expected_key_set(mode: ExchangeMode) -> str:
    """Набір змінних `.env` для режиму: `BYBIT_DEMO`, `BYBIT_TESTNET`, `BYBIT_LIVE`."""
    return f"BYBIT_{ExchangeMode(mode).value.upper()}"


def credentials_for(settings: Settings, mode: ExchangeMode) -> tuple[BybitCredentials | None, str | None]:
    """Ключ режиму з `Settings`: `(ключ, None)` або `(None, причина)`. Значення в причину й логи не потрапляють."""
    mode = ExchangeMode(mode)
    key: SecretStr | None = getattr(settings, f"bybit_{mode.value}_api_key")
    secret: SecretStr | None = getattr(settings, f"bybit_{mode.value}_api_secret")
    if key is None and secret is None:
        return None, "key_not_configured"
    if key is None or secret is None:
        return None, "key_incomplete"
    try:
        return BybitCredentials(api_key=key, api_secret=secret), None
    except ValidationError:
        # Текст помилки pydantic може містити введення — не логуємо й не передаємо далі.
        return None, "key_malformed"


@asynccontextmanager
async def bybit_key_source(
    mode: ExchangeMode, credentials: BybitCredentials, *, limiter: AccountRateLimiter, recv_window_ms: int
) -> AsyncIterator[ApiKeyInfoSource]:
    """Адаптер Bybit режиму `mode` лише для запиту дозволів; закривається після перевірки.

    `limiter` — черга акаунта (`RateLimiter.for_account`): 429 перевірки одного ключа не затримує інші акаунти.
    """
    adapter = BybitAdapter(mode=mode, limiter=limiter, credentials=credentials, recv_window_ms=recv_window_ms)
    try:
        yield adapter
    finally:
        await adapter.aclose()


def bybit_source_factory(limiter: RateLimiter, settings: Settings) -> SourceFactory:
    """Джерела дозволів на лімітері торгового процесу: кожен акаунт — у своїй черзі (`for_account`) на хості
    свого режиму (`PRIVATE_HOSTS`): бан IP Testnet не зупиняє перевірку й SL Live (T3.11)."""

    def factory(
        account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials
    ) -> AbstractAsyncContextManager[ApiKeyInfoSource]:
        return bybit_key_source(
            mode,
            credentials,
            limiter=limiter.for_account(account_id, host=PRIVATE_HOSTS[mode]),
            recv_window_ms=settings.recv_window_ms,
        )

    return factory


async def run_startup_key_checks(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    source_factory: SourceFactory,
    account_ids: Collection[uuid.UUID] | None = None,
) -> list[AccountKeyStatus]:
    """Перевірити ключі всіх акаунтів цього комп'ютера й записати результат. Повертає їхній стан (без чужих).

    `account_ids` — лише ці акаунти (повтор після `CHECK_FAILED`, торговий процес `app/trading/runtime.py`, T5.1);
    `None` — усі. Збій одного акаунта не зупиняє інших: будь-який виняток дає `CHECK_FAILED`. Виняток БД — назовні
    (старт не продовжується без запису результату).
    """
    host_id = _require_host(settings)
    query = select(ExchangeAccount).order_by(ExchangeAccount.name)
    if account_ids is not None:
        wanted = tuple(account_ids)
        if any(not isinstance(account, uuid.UUID) for account in wanted):
            raise TypeError("account_ids: значення мають бути UUID")
        if not wanted:
            return []
        query = query.where(ExchangeAccount.id.in_(wanted))
    async with sessions() as session:
        accounts = list((await session.execute(query)).scalars())
    statuses: list[AccountKeyStatus] = []
    for account in accounts:
        if account.allowed_host_id != host_id:
            _log.info(
                "key_check_skipped_foreign_host",
                account_id=str(account.id),
                allowed_host_id=account.allowed_host_id,
                host_id=host_id,
            )
            continue
        outcome, fingerprint = await _check_account(account, settings, source_factory)
        details = dict(outcome.details)
        if fingerprint is not None:
            details["key_fingerprint"] = fingerprint
        checked_at = now_ms()
        async with sessions() as session, session.begin():
            await session.execute(
                update(ExchangeAccount)
                .where(ExchangeAccount.id == account.id)
                .values(
                    key_check_result=outcome.result.value,
                    key_check_at_ms=checked_at,
                    key_check_details=details,
                    updated_at_ms=checked_at,
                )
            )
        async with sessions() as session:
            confirmed = await unverifiable_confirmed(session, account.id, details, checked_at)
        status = _status(
            account,
            result=outcome.result.value,
            checked_at=checked_at,
            details=details,
            confirmed=confirmed,
            block=_block(
                account,
                settings,
                result=outcome.result.value,
                checked_at=checked_at,
                details=details,
                checked_since_ms=checked_at,
                confirmed=confirmed,
            ),
        )
        _log_outcome(account, outcome, confirmed=confirmed)
        statuses.append(status)
    return statuses


async def account_trading_block(
    session: AsyncSession, account_id: uuid.UUID, *, settings: Settings, checked_since_ms: int
) -> TradingBlock | None:
    """`None` — торгувати можна (T5.1, T4.4): акаунт цього комп'ютера, набір ключів режиму, ключ перевірено цим
    процесом (`key_check_at_ms ≥ checked_since_ms`) і перевірено саме ключ із `.env` цього процесу (відбиток), а
    результат — `OK` або підтверджений людиною `UNVERIFIABLE` для цього ключа й набору дозволів.
    """
    account = (
        await session.execute(select(ExchangeAccount).where(ExchangeAccount.id == account_id))
    ).scalar_one_or_none()
    if account is None:
        return TradingBlock.ACCOUNT_NOT_FOUND
    confirmed = await unverifiable_confirmed(session, account.id, account.key_check_details, account.key_check_at_ms)
    return _block(
        account,
        settings,
        result=account.key_check_result,
        checked_at=account.key_check_at_ms,
        details=account.key_check_details,
        checked_since_ms=checked_since_ms,
        confirmed=confirmed,
    )


async def key_statuses(session: AsyncSession, *, settings: Settings, checked_since_ms: int) -> list[AccountKeyStatus]:
    """Стан ключів усіх акаунтів для `GET /system/keys` — та сама функція допуску, що й `account_trading_block`.

    Чужий акаунт (або немає `HOST_ID`) — `HOST_ID_MISMATCH`. Результат, старший за `checked_since_ms` (попередній
    запуск процесу) або для іншого ключа, ніж у `.env`, показується, але допуску не дає — `KEY_NOT_CHECKED`.
    """
    accounts = list((await session.execute(select(ExchangeAccount).order_by(ExchangeAccount.name))).scalars())
    statuses: list[AccountKeyStatus] = []
    for account in accounts:
        details = account.key_check_details or {}
        confirmed = await unverifiable_confirmed(session, account.id, details, account.key_check_at_ms)
        block = _block(
            account,
            settings,
            result=account.key_check_result,
            checked_at=account.key_check_at_ms,
            details=details,
            checked_since_ms=checked_since_ms,
            confirmed=confirmed,
        )
        statuses.append(
            _status(
                account,
                result=account.key_check_result,
                checked_at=account.key_check_at_ms,
                details=details,
                confirmed=confirmed,
                block=block,
            )
        )
    return statuses


async def _check_account(
    account: ExchangeAccount, settings: Settings, source_factory: SourceFactory
) -> tuple[KeyCheckOutcome, str | None]:
    try:
        mode = ExchangeMode(account.mode)
    except ValueError:
        return failed(KeyCheckResult.KEY_MISSING, "unknown_mode"), None
    if account.env_key_set != expected_key_set(mode):
        return failed(KeyCheckResult.KEY_MISSING, "key_set_mismatch"), None
    credentials, reason = credentials_for(settings, mode)
    if credentials is None:
        return failed(KeyCheckResult.KEY_MISSING, reason or "key_not_configured"), None
    fingerprint = key_fingerprint(credentials.api_key)
    try:
        async with source_factory(account.id, mode, credentials) as source:
            outcome = await check_key(source)
    except Exception as exc:  # noqa: BLE001 — fail-closed: збій створення/закриття адаптера = CHECK_FAILED
        _log.error("key_check_source_failed", account_id=str(account.id), error_type=type(exc).__name__)
        outcome = failed(KeyCheckResult.CHECK_FAILED, f"source_failed:{type(exc).__name__}")
    return outcome, fingerprint


def current_key_fingerprint(settings: Settings, mode: str) -> str | None:
    """Відбиток ключа режиму з `.env` цього процесу; `None` — ключа немає або режим невідомий."""
    try:
        credentials, _reason = credentials_for(settings, ExchangeMode(mode))
    except ValueError:
        return None
    return None if credentials is None else key_fingerprint(credentials.api_key)


def _static_block(account: ExchangeAccount) -> TradingBlock | None:
    try:
        mode = ExchangeMode(account.mode)
    except ValueError:
        return TradingBlock.KEY_SET_MISMATCH
    if account.env_key_set != expected_key_set(mode):
        return TradingBlock.KEY_SET_MISMATCH
    return None


def _block(
    account: ExchangeAccount,
    settings: Settings,
    *,
    result: str | None,
    checked_at: int | None,
    details: dict[str, Any] | None,
    checked_since_ms: int,
    confirmed: bool,
) -> TradingBlock | None:
    """Єдине правило допуску (старт, `account_trading_block`, `GET /system/keys`). Порядок — від загального до ключа."""
    if settings.host_id is None or account.allowed_host_id != settings.host_id:
        return TradingBlock.HOST_ID_MISMATCH
    static = _static_block(account)
    if static is not None:
        return static
    if result is None or checked_at is None or checked_at < checked_since_ms:
        return TradingBlock.KEY_NOT_CHECKED
    if result not in (KeyCheckResult.OK, KeyCheckResult.UNVERIFIABLE):
        return TradingBlock.KEY_CHECK
    # Перевірено мав бути саме ключ цього процесу: інакше результат міг записати інший процес з іншим `.env`.
    stored = (details or {}).get("key_fingerprint")
    current = current_key_fingerprint(settings, account.mode)
    if current is None or stored != current:
        return TradingBlock.KEY_NOT_CHECKED
    if result == KeyCheckResult.UNVERIFIABLE and not confirmed:
        return TradingBlock.UNVERIFIABLE_NOT_CONFIRMED
    return None


def confirmation_target(details: dict[str, Any] | None, checked_at_ms: int | None) -> str | None:
    """`target` запису підтвердження: відбиток ключа + відбиток того, що бачила людина (причина, ознака «лише читання» й
    непорожні дозволи).

    Новий ключ, новий дозвіл, інша ознака «лише читання» чи інша причина `UNVERIFIABLE` дають інший `target` — потрібне
    нове підтвердження (рішення 0032). Якщо біржа не повернула переліку дозволів (`malformed_response`,
    `endpoint_unavailable`, `rejected:…`), увімкнений пізніше Withdraw не змінив би `target`, тому підтвердження
    **одноразове**: до відбитка входить час цієї перевірки, і після кожної нової перевірки (перезапуску) його треба дати
    знову. Ознаки «лише читання» в такому рядку немає (видиме в зіпсованій відповіді «лише читання» — це вже
    `READ_ONLY`), тож її людина перевіряє в кабінеті.
    `None` — підтвердити не можна, і жоден запис не діє: ключ лише на читання (T3.13); перелік дозволів є, а
    `read_only` не рівно `False`; немає відбитка ключа (або часу перевірки для одноразового підтвердження).
    """
    if details is None:
        return None
    fingerprint = details.get("key_fingerprint")
    if not isinstance(fingerprint, str):
        return None
    read_only = details.get("read_only")
    if read_only is True:
        return None
    raw = details.get("permissions")
    scope: dict[str, Any] = {"reason": details.get("reason"), "read_only": read_only}
    if isinstance(raw, dict):
        if read_only is not False:
            return None
        permissions: dict[str, list[str]] = {}
        for category, items in raw.items():
            values = sorted(str(item) for item in items) if isinstance(items, list) else [repr(items)]
            if values:
                permissions[str(category)] = values
        scope["permissions"] = dict(sorted(permissions.items()))
    else:
        if checked_at_ms is None:
            return None
        scope["one_time_check_at_ms"] = checked_at_ms
    encoded = json.dumps(scope, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return f"{fingerprint}/scope:{hashlib.sha256(encoded).hexdigest()[:_SCOPE_HEX]}"


async def unverifiable_confirmed(
    session: AsyncSession, account_id: uuid.UUID, details: dict[str, Any] | None, checked_at_ms: int | None
) -> bool:
    """Є запис `audit_log` від людини з терміналу (`actor = cli`) для цього ключа й набору дозволів (рішення 0032)."""
    target = confirmation_target(details, checked_at_ms)
    if target is None:
        return False
    found = await session.execute(
        select(AuditLog.id)
        .where(
            AuditLog.action == UNVERIFIABLE_CONFIRM_ACTION,
            AuditLog.actor == UNVERIFIABLE_CONFIRM_ACTOR,
            AuditLog.account_id == account_id,
            AuditLog.target == target,
            AuditLog.confirmed.is_(True),
        )
        .limit(1)
    )
    return found.first() is not None


def _status(
    account: ExchangeAccount,
    *,
    result: str | None,
    checked_at: int | None,
    details: dict[str, Any],
    confirmed: bool,
    block: TradingBlock | None,
) -> AccountKeyStatus:
    reason = details.get("reason")
    warnings = details.get("warnings")
    return AccountKeyStatus(
        account_id=account.id,
        name=account.name,
        mode=account.mode,
        allowed_host_id=account.allowed_host_id,
        key_check_result=result,
        key_check_at_ms=checked_at,
        reason=reason if isinstance(reason, str) else None,
        warnings=tuple(str(item) for item in warnings) if isinstance(warnings, list) else (),
        unverifiable_confirmed=confirmed,
        block=block,
    )


def _log_outcome(account: ExchangeAccount, outcome: KeyCheckOutcome, *, confirmed: bool) -> None:
    context = {
        "account_id": str(account.id),
        "mode": account.mode,
        "result": outcome.result.value,
        "reason": outcome.reason,
        "warnings": list(outcome.warnings),
    }
    if outcome.result is KeyCheckResult.OK:
        _log.info("key_check_ok", **context)
    elif outcome.result is KeyCheckResult.WITHDRAW_ENABLED:
        _log.critical("key_withdraw_enabled", **context, hint="ключ має право виводу: боти режиму не стартують")
    elif outcome.result is KeyCheckResult.UNVERIFIABLE and not confirmed:
        _log.critical(
            "key_unverifiable",
            **context,
            hint="біржа не дала перевірити право виводу: python -m app.keys confirm --account <назва>",
        )
    elif outcome.result is KeyCheckResult.UNVERIFIABLE:
        _log.warning("key_unverifiable_confirmed", **context)
    else:
        _log.error("key_check_blocked", **context)
    if outcome.warnings:
        _log.warning("key_check_warnings", **context)


def _require_host(settings: Settings) -> str:
    if settings.host_id is None:
        raise ValueError("HOST_ID не задано: перевірка ключів і торгівля неможливі (ТЗ §6.4)")
    return settings.host_id


__all__: Sequence[str] = (
    "UNVERIFIABLE_CONFIRM_ACTION",
    "UNVERIFIABLE_CONFIRM_ACTOR",
    "AccountKeyStatus",
    "SourceFactory",
    "TradingBlock",
    "account_trading_block",
    "bybit_source_factory",
    "confirmation_target",
    "credentials_for",
    "current_key_fingerprint",
    "expected_key_set",
    "key_statuses",
    "run_startup_key_checks",
    "unverifiable_confirmed",
)
