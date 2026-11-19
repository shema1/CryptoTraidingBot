"""Група `/system` (ТЗ §16): `GET /system/health` (T0.7), `GET /system/keys` (T3.6); решта — T6.1/T6.2."""

from __future__ import annotations

import asyncio
import uuid
from typing import Final, Literal

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.api.context import DbPing, context
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.core.clock import monotonic_ms, now_ms
from app.core.logging import get_logger
from app.exchange.accounts import AccountKeyStatus, TradingBlock
from app.exchange.key_check import KeyCheckResult

_log = get_logger("app.api")

# Скільки чекати `SELECT 1`, перш ніж вважати БД недоступною (health не повинен висіти).
HEALTH_DB_TIMEOUT_MS: Final = 2000
# Скільки чекати читання стану ключів з БД, перш ніж відповісти 503 (запит не повинен висіти разом із БД).
KEYS_DB_TIMEOUT_MS: Final = 5000

router = APIRouter(prefix="/system", tags=["system"])


class HealthChecks(BaseModel):
    # Торговий процес досі тримає single-instance lock (ТЗ §6.4); `false` — процес завершується.
    instance_lock: bool
    # `SELECT 1` у БД пройшов за HEALTH_DB_TIMEOUT_MS.
    database: bool


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    # Поточний час сервера, мс UTC.
    time_ms: int
    # Скільки працює API, мс (монотонний годинник).
    uptime_ms: int
    checks: HealthChecks


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Стан торгового процесу",
    responses={
        503: {"model": HealthResponse, "description": "Деградація: lock втрачено або БД недоступна"},
        401: {"model": ErrorResponse, "description": "Немає або неправильний токен"},
        403: {"model": ErrorResponse, "description": "Недозволений Host або Origin"},
    },
)
async def health(request: Request) -> JSONResponse:
    ctx = context(request)
    checks = HealthChecks(instance_lock=ctx.lock.held, database=await _database_ok(ctx.db_ping))
    healthy = checks.instance_lock and checks.database
    body = HealthResponse(
        status="ok" if healthy else "degraded",
        time_ms=now_ms(),
        uptime_ms=monotonic_ms() - ctx.started_monotonic_ms,
        checks=checks,
    )
    if not healthy:
        _log.warning("api_health_degraded", instance_lock=checks.instance_lock, database=checks.database)
    return JSONResponse(body.model_dump(mode="json"), status_code=200 if healthy else 503)


async def _database_ok(ping: DbPing) -> bool:
    try:
        async with asyncio.timeout(HEALTH_DB_TIMEOUT_MS / 1000):
            await ping()
    except Exception as exc:  # noqa: BLE001 — health лише звітує: текст помилки (DSN, хост) назовні не віддається
        _log.warning("api_health_db_failed", error_type=type(exc).__name__)
        return False
    return True


class AccountKeyCheck(BaseModel):
    """Стан ключа одного акаунта. Самих ключів, секретів і відбитка ключа тут немає (ТЗ §14)."""

    account_id: uuid.UUID
    name: str
    # Режим акаунта: `demo` / `testnet` / `live`.
    mode: str
    # Комп'ютер, якому дозволено торгувати цим акаунтом (ТЗ §6.4).
    allowed_host_id: str
    # Результат останньої перевірки дозволів; `null` — ще не перевірявся.
    key_check_result: KeyCheckResult | None
    # Час останньої перевірки, мс UTC.
    key_check_at_ms: int | None
    # Машинний код причини (`ok`, `withdraw_permission`, `key_not_configured`, `unknown_permission:…` …).
    reason: str | None
    # Попередження без блокування (`no_ip_whitelist`, `expires_soon`, `master_account_key`, `no_trade_permission`).
    warnings: list[str]
    # `UNVERIFIABLE` підтверджено людиною для ключа й дозволів останньої перевірки (за відбитком у БД; якщо ключ
    # у `.env` з того часу замінили, `trading_block` = `KEY_NOT_CHECKED`) (`python -m app.keys confirm`).
    unverifiable_confirmed: bool
    # Чому боти акаунта не стартують на цьому комп'ютері; `null` — ключ допущений до торгівлі.
    trading_block: TradingBlock | None


class KeysResponse(BaseModel):
    # `HOST_ID` цього комп'ютера.
    host_id: str | None
    accounts: list[AccountKeyCheck]


@router.get(
    "/keys",
    response_model=KeysResponse,
    summary="Статус перевірки ключів біржі",
    responses={503: {"model": ErrorResponse, "description": "БД не відповіла за KEYS_DB_TIMEOUT_MS"}},
    description=(
        "Результат і час перевірки дозволів ключа кожного акаунта, причина блокування ботів. "
        "Лише результат, без ключів (ТЗ §14, §16)."
    ),
)
async def keys(request: Request) -> KeysResponse:
    ctx = context(request)
    try:
        async with asyncio.timeout(KEYS_DB_TIMEOUT_MS / 1000):
            statuses = await ctx.key_statuses()
    except TimeoutError as exc:
        _log.warning("api_keys_db_timeout", timeout_ms=KEYS_DB_TIMEOUT_MS)
        raise ApiError(503, ErrorCode.DATABASE_UNAVAILABLE, "БД не відповіла вчасно: стан ключів невідомий") from exc
    return KeysResponse(host_id=ctx.settings.host_id, accounts=[_key_check(status) for status in statuses])


def _key_check(status: AccountKeyStatus) -> AccountKeyCheck:
    result = status.key_check_result
    return AccountKeyCheck(
        account_id=status.account_id,
        name=status.name,
        mode=status.mode,
        allowed_host_id=status.allowed_host_id,
        # Невідоме значення в БД неможливе (CHECK); якщо колись з'явиться — не губимо, а показуємо як збій.
        key_check_result=None if result is None else _known_result(result),
        key_check_at_ms=status.key_check_at_ms,
        reason=status.reason,
        warnings=list(status.warnings),
        unverifiable_confirmed=status.unverifiable_confirmed,
        trading_block=status.block,
    )


def _known_result(result: str) -> KeyCheckResult:
    try:
        return KeyCheckResult(result)
    except ValueError:
        _log.error("api_unknown_key_check_result", result=result)
        return KeyCheckResult.CHECK_FAILED
