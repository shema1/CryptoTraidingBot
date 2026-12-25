"""Група `/system` (ТЗ §16): `GET /system/health` (T0.7), `GET /system/keys` (T3.6), `GET /system/processes` (T6.18),
`POST /system/accounts/{id}/reconcile` і `/system/alerts` (T6.1); створення акаунтів — T6.1 (3/4),
небезпечні дії (Emergency Stop) — T6.2."""

from __future__ import annotations

import asyncio
import os
import uuid
from typing import Annotated, Final, Literal

from fastapi import APIRouter, Path, Request
from fastapi.responses import JSONResponse

from app.api.base import ApiModel
from app.api.common import AccountIdPath, audit_after
from app.api.context import ApiContext, DbPing, context, db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.freshness import DataDelayResponse, load_data_delay
from app.core.clock import monotonic_ms, now_ms
from app.core.logging import get_logger
from app.exchange.accounts import AccountKeyStatus, TradingBlock
from app.exchange.key_check import KeyCheckResult
from app.jobs.processes import ProcessInfo, ProcessState, load_processes, queued_unknown_kinds

_log = get_logger("app.api")

# Скільки чекати `SELECT 1`, перш ніж вважати БД недоступною (health не повинен висіти).
HEALTH_DB_TIMEOUT_MS: Final = 2000
# Скільки чекати читання стану ключів з БД, перш ніж відповісти 503 (запит не повинен висіти разом із БД).
KEYS_DB_TIMEOUT_MS: Final = 5000

router = APIRouter(prefix="/system", tags=["system"])


class HealthChecks(ApiModel):
    instance_lock: bool
    """Торговий процес досі тримає single-instance lock (ТЗ §6.4); `false` — процес завершується."""
    database: bool
    """`SELECT 1` у БД пройшов за HEALTH_DB_TIMEOUT_MS."""


class HealthResponse(ApiModel):
    status: Literal["ok", "degraded"]
    """`ok` — усі перевірки пройшли; `degraded` — є збій (див. `checks`)."""
    time_ms: int
    """Поточний час сервера, мс UTC."""
    uptime_ms: int
    """Скільки працює API, мс (монотонний годинник)."""
    checks: HealthChecks
    """Результати перевірок."""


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


class AccountKeyCheck(ApiModel):
    """Стан ключа одного акаунта. Самих ключів, секретів і відбитка ключа тут немає (ТЗ §14)."""

    account_id: uuid.UUID
    """Акаунт біржі."""
    name: str
    """Назва акаунта."""
    mode: str
    """Режим акаунта: `demo` / `testnet` / `live`."""
    allowed_host_id: str
    """Комп'ютер, якому дозволено торгувати цим акаунтом (ТЗ §6.4)."""
    key_check_result: KeyCheckResult | None
    """Результат останньої перевірки дозволів; `null` — ще не перевірявся."""
    key_check_at_ms: int | None
    """Час останньої перевірки, мс UTC."""
    reason: str | None
    """Машинний код причини (`ok`, `withdraw_permission`, `missing_trade_permission:…`, `key_not_configured`,
    `unknown_permission:…` …); після двокрапки — дозволи `Категорія.Дозвіл` через кому."""
    warnings: list[str]
    """Попередження, які самі не блокують: `no_ip_whitelist`, `expires_soon`, `master_account_key`,
    `no_trade_permission` (бракує торгового дозволу, а результат уже `WITHDRAW_ENABLED` чи ключ лише на читання),
    `unknown_permission:…` (незнайомий дозвіл за результату `TRADE_PERMISSION_MISSING` чи `READ_ONLY`),
    `malformed_response` (відповідь біржі зіпсована, але `WITHDRAW_ENABLED` чи `READ_ONLY` з неї видно)."""
    unverifiable_confirmed: bool
    """`UNVERIFIABLE` підтверджено людиною для ключа й дозволів останньої перевірки (за відбитком у БД; якщо ключ
    у `.env` з того часу замінили, `trading_block` = `KEY_NOT_CHECKED`); підтверджує лише людина з терміналу."""
    trading_block: TradingBlock | None
    """Чому боти акаунта не стартують на цьому комп'ютері; `null` — ключ допущений до торгівлі."""


class KeysResponse(ApiModel):
    host_id: str | None
    """`HOST_ID` цього комп'ютера."""
    accounts: list[AccountKeyCheck]
    """Результат перевірки ключа кожного акаунта (без самих ключів)."""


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


# Причина тригера звірки з API (`reconcile_triggered.reason` у логу).
RECONCILE_REASON: Final = "api_request"
AUDIT_ACTION_ACCOUNT_RECONCILE: Final = "account.reconcile"
# `alert_id` центру сповіщень — 16 hex-символів; шаблон ширший, щоб не прив'язуватись до формату.
AlertId = Annotated[
    str, Path(pattern=r"^[A-Za-z0-9]{1,64}$", description="Ідентифікатор сповіщення (`GET /system/alerts`)")
]


class ReconcileRequested(ApiModel):
    account_id: uuid.UUID
    """Акаунт, для якого запрошено звірку."""
    requested: bool
    """`true`: тригер прийнято; результат звірки видно в статусах ботів і `GET /system/health`/логах."""


@router.post(
    "/accounts/{account_id}/reconcile",
    status_code=202,
    response_model=ReconcileRequested,
    summary="Запустити звірку акаунта",
    responses={
        409: {"model": ErrorResponse, "description": "Акаунт не зібраний цим процесом (ACCOUNT_NOT_ASSEMBLED)"},
        503: {"model": ErrorResponse, "description": "Торговий процес недоступний (TRADING_UNAVAILABLE)"},
    },
    description=(
        "Тригер звірки: боти акаунта стають `RECONCILING`, нові входи заблоковані до підтвердженої звірки. "
        "Лише зменшує ризик, тож не потребує підтвердження людини й lock-перевірки (ТЗ §6.1, §11, §16). "
        "Прийнятий запит пишеться в `audit_log` (`account.reconcile`)."
    ),
)
async def request_reconcile(account_id: AccountIdPath, request: Request) -> ReconcileRequested:
    ctx = context(request)
    if ctx.trading is None:
        raise ApiError(503, ErrorCode.TRADING_UNAVAILABLE, "Торговий процес недоступний")
    try:
        await ctx.trading.request_reconcile(account_id, RECONCILE_REASON)
    except KeyError as exc:
        raise ApiError(
            409,
            ErrorCode.ACCOUNT_NOT_ASSEMBLED,
            "Акаунт не зібраний цим процесом: його немає, ключ не пройшов перевірку або акаунт іншого комп'ютера",
        ) from exc
    _log.info("api_reconcile_requested", account_id=str(account_id), idempotency_key=_key(request))
    # Після дії й окремою транзакцією (b3-ui.md М3, П7): блок входів уже піднято в пам'яті, тож ні БД без зв'язку,
    # ні збій запису не роблять звірку невиконаною.
    if ctx.sessions is None:
        _log.error("api_audit_write_failed", action=AUDIT_ACTION_ACCOUNT_RECONCILE, account_id=str(account_id))
    else:
        await audit_after(
            request,
            ctx.sessions,
            action=AUDIT_ACTION_ACCOUNT_RECONCILE,
            account_id=account_id,
            target=str(account_id),
            payload={"reason": RECONCILE_REASON},
            result={"requested": True},
        )
    return ReconcileRequested(account_id=account_id, requested=True)


class AlertItem(ApiModel):
    alert_id: str
    """Ідентифікатор сповіщення (для підтвердження)."""
    key: str
    """Ключ події (стабільний між повторами одного стану)."""
    text: str
    """Текст сповіщення, пропущений через маскування секретів."""
    acknowledged: bool
    """`true` — людина вже підтвердила: повтори в Telegram зупинено."""
    deliveries: int
    """Скільки разів доставлено в Telegram і скільки разів подія повторилась."""
    occurrences: int
    """Скільки разів сповіщення повторилось."""


class AlertsResponse(ApiModel):
    alerts: list[AlertItem]
    """Активні CRITICAL-сповіщення, що чекають підтвердження."""


class AlertAcknowledged(ApiModel):
    alert_id: str
    """Підтверджене сповіщення."""
    acknowledged: bool
    """`true` — повтори зупинено."""


_ALERTS_UNAVAILABLE: Final = "Центр сповіщень не запущено: задайте TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID і HOST_ID"


@router.get(
    "/alerts",
    response_model=AlertsResponse,
    summary="CRITICAL-сповіщення, що тривають",
    responses={503: {"model": ErrorResponse, "description": "Центр сповіщень не запущено (ALERTS_UNAVAILABLE)"}},
    description="Стан у пам'яті процесу: після рестарту сповіщення, що триває, з'явиться знову (ТЗ §12).",
)
async def list_alerts(request: Request) -> AlertsResponse:
    center = context(request).alerts
    if center is None:
        raise ApiError(503, ErrorCode.ALERTS_UNAVAILABLE, _ALERTS_UNAVAILABLE)
    return AlertsResponse(
        alerts=[
            AlertItem(
                alert_id=a.alert_id,
                key=a.key,
                text=a.text,
                acknowledged=a.acknowledged,
                deliveries=a.deliveries,
                occurrences=a.occurrences,
            )
            for a in center.active_critical()
        ]
    )


@router.post(
    "/alerts/{alert_id}/ack",
    response_model=AlertAcknowledged,
    summary="Підтвердити CRITICAL-сповіщення",
    responses={
        404: {"model": ErrorResponse, "description": "Такого сповіщення немає (ALERT_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "Центр сповіщень не запущено (ALERTS_UNAVAILABLE)"},
    },
    description="Зупиняє лише повтори сповіщення; на торгівлю, захист і стан ботів не впливає (ТЗ §12).",
)
async def acknowledge_alert(alert_id: AlertId, request: Request) -> AlertAcknowledged:
    center = context(request).alerts
    if center is None:
        raise ApiError(503, ErrorCode.ALERTS_UNAVAILABLE, _ALERTS_UNAVAILABLE)
    if not center.acknowledge(alert_id):
        raise ApiError(404, ErrorCode.ALERT_NOT_FOUND, "Такого сповіщення немає (минуло або було до рестарту)")
    _log.info("api_alert_acknowledged", alert_id=alert_id, idempotency_key=_key(request))
    return AlertAcknowledged(alert_id=alert_id, acknowledged=True)


class HeartbeatResponse(ApiModel):
    enabled: bool
    """`true` — задано `HEARTBEAT_URL` і задачу ping запущено. Самого URL у відповіді немає."""
    last_delivered_at_ms: int | None
    """Час останнього ping, який прийняв зовнішній сервіс, мс UTC. `null` — ще не було або ping вимкнено."""
    problems: list[str] | None
    """Чинні причини, чому ping не надсилається (`TradingRuntime.liveness_problems`). Порожній список — цикл живий.
    `null` — торгового процесу немає, живість невідома (це не «живий»)."""


@router.get(
    "/heartbeat",
    response_model=HeartbeatResponse,
    summary="Останній heartbeat і живість циклу",
    description=(
        "Час останнього доставленого ping і чинні причини пропуску (ТЗ §12). Причини читаються зараз, "
        "а не з пам'яті про минулий ping. URL сервісу не віддається."
    ),
)
async def heartbeat_status(request: Request) -> HeartbeatResponse:
    ctx = context(request)
    view = ctx.heartbeat
    return HeartbeatResponse(
        enabled=view is not None,
        last_delivered_at_ms=None if view is None else view.last_delivered_at_ms,
        problems=read_liveness(ctx.trading),
    )


def read_liveness(trading: object) -> list[str] | None:
    """Причини, чому цикл не живий; `None` — процесу немає, живість невідома. Збій проби — `liveness_check_failed:*`."""
    if trading is None:
        return None
    probe = getattr(trading, "liveness_problems", None)
    if not callable(probe):
        return None
    try:
        found = probe()
    except Exception as exc:  # noqa: BLE001 — текст винятку може містити адресу; назовні лише тип
        _log.warning("api_liveness_failed", error_type=type(exc).__name__)
        return [f"liveness_check_failed:{type(exc).__name__}"]
    if not isinstance(found, tuple) or not all(type(item) is str for item in found):
        _log.error("api_liveness_shape")
        return ["liveness_check_failed:shape"]
    return list(found)


@router.get(
    "/data-delay",
    response_model=DataDelayResponse,
    summary="Затримка ринкових даних",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description=(
        "Наскільки остання закрита свічка торгового символу і кожного бота відстає від свічки, "
        "яка вже мала закритися (ТЗ §12). Число рахує API; екран його не перераховує."
    ),
)
async def data_delay(request: Request) -> DataDelayResponse:
    ctx = context(request)
    sessions = db_sessions(request)
    async with sessions() as session:
        return await load_data_delay(session, now_ms=now_ms(), trading_symbol=ctx.settings.trading_symbol)


# Скільки чекати читання стану процесів з БД, перш ніж відповісти 503.
PROCESSES_DB_TIMEOUT_MS: Final = 5000

ProcessRoleOut = Literal["backend", "worker", "collector"]


class ProcessOut(ApiModel):
    """Стан одного процесу (b3-ui.md Е2). Версія й види — лише для `RUNNING`, інакше `null` (невідомо)."""

    role: ProcessRoleOut
    """`backend` — торговий процес (він же API), `worker` — воркер задач, `collector` — колектор."""
    state: ProcessState
    """`RUNNING` — lock тримає процес, чий запис про себе дійсний; `NOT_RUNNING` — lock ніхто не тримає;
    `UNKNOWN` — lock тримають, але версія й види невідомі (причина — `reason`)."""
    reason: str | None
    """Код причини `UNKNOWN`: `no_record` (процес на коді без запису стану або запис не вдався), `stale_record`
    (запис попереднього запуску), `holder_not_visible`, `several_holders`, `lock_not_held` (торговий процес)."""
    session_pid: int | None
    """pid сесії PostgreSQL, що тримає lock (воркер і колектор)."""
    os_pid: int | None
    """pid процесу ОС."""
    since_ms: int | None
    """Відколи процес тримає lock: старт сесії lock (воркер, колектор) або старт API (торговий процес), мс UTC."""
    started_at_ms: int | None
    """Коли процес записав свій стан, мс UTC."""
    code_commit: str | None
    """git-коміт коду, який процес завантажив на старті; `null` — невідомо."""
    code_dirty: bool | None
    """`true` — на старті в теці бекенду були незакомічені зміни; `null` — невідомо."""
    job_kinds: list[str] | None
    """Лише воркер: види задач, які він бере з черги. Інші види в черзі чекають (`QUEUED`). `null` — невідомо:
    вважати, що будь-який вид може бути невідомим воркеру."""


class ProcessesResponse(ApiModel):
    as_of_ms: int
    """Час відповіді, мс UTC."""
    processes: list[ProcessOut]
    """Торговий процес, воркер і колектор — у цьому порядку."""
    queued_unknown_kinds: list[str] | None
    """Види задач у `QUEUED`, яких воркер не знає (не візьме, доки не оновиться). `null` — воркер не `RUNNING`,
    перевірити неможливо."""


@router.get(
    "/processes",
    response_model=ProcessesResponse,
    summary="Стан торгового процесу, воркера й колектора",
    responses={503: {"model": ErrorResponse, "description": "БД недоступна або не відповіла вчасно"}},
    description=(
        "Чи тримає процес свій lock, відколи, pid і версію коду (git-коміт і ознака змін), для воркера — види "
        "задач. Запис воркера чи колектора дійсний, лише якщо його зробила сесія, що зараз тримає lock; інакше "
        "`UNKNOWN` (b3-ui.md Е2). Лише читання БД."
    ),
)
async def processes(request: Request) -> ProcessesResponse:
    ctx = context(request)
    sessions = db_sessions(request)
    try:
        async with asyncio.timeout(PROCESSES_DB_TIMEOUT_MS / 1000), sessions() as session:
            found = await load_processes(session)
            worker = next(info for info in found if info.role == "worker")
            unknown = (
                None
                if worker.state != "RUNNING" or worker.job_kinds is None
                else await queued_unknown_kinds(session, worker.job_kinds)
            )
    except TimeoutError as exc:
        _log.warning("api_processes_db_timeout", timeout_ms=PROCESSES_DB_TIMEOUT_MS)
        raise ApiError(503, ErrorCode.DATABASE_UNAVAILABLE, "БД не відповіла вчасно: стан процесів невідомий") from exc
    return ProcessesResponse(
        as_of_ms=now_ms(),
        processes=[_backend_process(ctx), *(_process_out(info) for info in found)],
        queued_unknown_kinds=unknown,
    )


def _backend_process(ctx: ApiContext) -> ProcessOut:
    held = ctx.lock.held
    version = ctx.code_version
    return ProcessOut(
        role="backend",
        state="RUNNING" if held else "UNKNOWN",
        reason=None if held else "lock_not_held",
        session_pid=None,
        os_pid=os.getpid(),
        since_ms=ctx.started_ms,
        started_at_ms=ctx.started_ms,
        code_commit=version.commit if held else None,
        code_dirty=version.dirty if held else None,
        job_kinds=None,
    )


def _process_out(info: ProcessInfo) -> ProcessOut:
    return ProcessOut(
        role=info.role,
        state=info.state,
        reason=info.reason,
        session_pid=info.session_pid,
        os_pid=info.os_pid,
        since_ms=info.since_ms,
        started_at_ms=info.started_at_ms,
        code_commit=info.code_commit,
        code_dirty=info.code_dirty,
        job_kinds=None if info.job_kinds is None else list(info.job_kinds),
    )


def _key(request: Request) -> str | None:
    return getattr(request.state, "idempotency_key", None)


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
