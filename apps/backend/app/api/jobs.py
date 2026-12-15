"""Група `/jobs` (ТЗ §5.6, §6.4, §16, T6.1 3/4, T6.9): задачі воркера.

Задачі виконує воркер (`python -m app.jobs.worker`). API читає `jobs`, скасовує, перезапускає `FAILED`
(`cancel_job` / `restart_failed_job`) і ставить Optuna (`enqueue_optuna_job`). Ні скасування, ні перезапуск,
ні постановка пошуку не торкаються торгівлі, тож підтвердження людини й lock не потрібні. Дії пишуть `audit_log`
у тій самій транзакції, що й зміна.

Перезапуск — лише `FAILED`, не backfill і не вид, що пише в журнал спроб (`optuna_meta` і будь-який невідомий вид,
T6.18): той самий рядок, `attempt` + 1. Кожна задача у відповіді несе `writes_journal` і `actions` — дії, які API
зараз дозволить (UI їх лише показує, команда перевіряє сама). ML Studio продовжує Optuna
іншим шляхом (`POST /jobs/{id}/resume`): новий рядок із тими самими параметрами, зі `CANCELED` або `FAILED`,
щоб зірваний рядок лишився історією. Відмову видно в `details.reason`.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal

from fastapi import APIRouter, Query, Request
from pydantic import ConfigDict, Field
from sqlalchemy import select

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    DecimalStr,
    JobIdPath,
    PageCursor,
    PageLimit,
    fetch_page,
    idempotency_key,
    one_of,
)
from app.api.context import context, db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.core.config import Settings
from app.core.logging import get_logger
from app.data.backfill import backfill_symbols
from app.jobs.drift import JOB_KIND_DRIFT
from app.jobs.models import JOB_STATUSES, Job
from app.jobs.worker import JobRestartRefused, cancel_job, job_actions, restart_failed_job, writes_journal

if TYPE_CHECKING:
    from app.ml.optuna_search import OptunaJobRequest

_log = get_logger("app.api")

router = APIRouter(prefix="/jobs", tags=["jobs"])

AUDIT_ACTION_JOB_CANCEL: Final = "job.cancel"
AUDIT_ACTION_JOB_RESTART: Final = "job.restart"
AUDIT_ACTION_OPTUNA_ENQUEUE: Final = "job.optuna.enqueue"
AUDIT_ACTION_OPTUNA_RESUME: Final = "job.optuna.resume"
# Той самий формат, що CHECK `kind_format` таблиці `jobs`.
KIND_RE: Final = "^[a-z][a-z0-9_]*$"
# Межі й дефолти форми. Збіг із `OPTUNA_TRIALS_*`, `research.DEFAULT_*` і `TargetParams` перевіряє тест.
OPTUNA_FORM_TRIALS_MIN: Final = 100
OPTUNA_FORM_TRIALS_MAX: Final = 200
OPTUNA_FORM_TRIALS: Final = 100
OPTUNA_FORM_SEED: Final = 1
OPTUNA_SEED_MAX: Final = 2_147_483_647
OPTUNA_FORM_EQUITY: Final = "10000"
OPTUNA_FORM_MARGIN: Final = "0.01"
OPTUNA_FORM_MIN_EQUITY: Final = "1000"
OPTUNA_FORM_MAX_NOTIONAL: Final = "50000"
_DECIMAL_RE: Final = r"^(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,18})?$"


class JobOut(ApiModel):
    id: uuid.UUID
    """Ідентифікатор задачі."""
    kind: str
    """Вид задачі: `backfill_candles`, `backfill_derivatives`, `backfill_order_flow`, `refresh_instruments`,
    `optuna_meta`, `drift_check`; інший — невідомий цьому коду (`writes_journal`)."""
    status: str
    """`QUEUED` / `RUNNING` / `DONE` / `FAILED` / `CANCELED` (ТЗ §5.6)."""
    priority: int
    """Менше значення — раніше в черзі воркера."""
    params: dict[str, Any]
    """Параметри задачі (за видом). Якщо в БД лежить не об'єкт, відповідь віддає порожній об'єкт."""
    progress: DecimalStr
    """Частка виконаного, від 0 до 1."""
    progress_message: str | None
    """Короткий опис поточного кроку; `null` — немає."""
    result: dict[str, Any] | None
    """Підсумок виконання (за видом); `null` — задача не завершена."""
    error: str | None
    """Код причини (`STALE_HEARTBEAT`, `HANDLER_ERROR`, `BACKFILL_INCOMPLETE`, `CANCELED`, …), без тексту винятку."""
    attempt: int
    """Номер спроби: росте при ручному перезапуску."""
    created_at_ms: int
    """Час постановки в чергу, мс UTC."""
    started_at_ms: int | None
    """Початок виконання, мс UTC; `null` — ще не стартувала."""
    heartbeat_at_ms: int | None
    """Останній сигнал життя воркера, мс UTC; `null` — задача не виконувалась."""
    finished_at_ms: int | None
    """Завершення (`DONE` / `FAILED` / `CANCELED`), мс UTC; `null` — ще триває."""
    writes_journal: bool
    """Задача пише спроби в журнал (N для DSR): `optuna_meta` і будь-який вид, невідомий бекенду. Таку задачу
    вручну не перезапускають; Optuna продовжує ML Studio."""
    actions: list[Literal["cancel", "restart"]]
    """Дії, які API зараз дозволить: `cancel` (`QUEUED`/`RUNNING`, крім `drift_check`), `restart` (`FAILED`, не
    backfill і не `writes_journal`). Порожньо — лише перегляд."""


class JobPage(ApiModel):
    items: list[JobOut]
    """Задачі сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


def _object(value: object) -> dict[str, Any] | None:
    """JSONB у відповіді — лише об'єкт. Список або рядок не валять список задач."""
    if isinstance(value, dict):
        return value
    return None


def job_out(job: Job) -> JobOut:
    return JobOut(
        id=job.id,
        kind=job.kind,
        status=job.status,
        priority=job.priority,
        params=_object(job.params) or {},
        progress=job.progress,
        progress_message=job.progress_message,
        result=_object(job.result),
        error=job.error,
        attempt=job.attempt,
        created_at_ms=job.created_at_ms,
        started_at_ms=job.started_at_ms,
        heartbeat_at_ms=job.heartbeat_at_ms,
        finished_at_ms=job.finished_at_ms,
        writes_journal=writes_journal(job.kind),
        actions=list(job_actions(job.kind, job.status)),
    )


def _refused(command: str, reason: str, details: dict[str, Any]) -> ApiError:
    return ApiError(
        409,
        ErrorCode.COMMAND_REFUSED,
        f"Команду відхилено: {reason}",
        details={**details, "command": command, "reason": reason},
    )


def _not_found() -> ApiError:
    return ApiError(404, ErrorCode.JOB_NOT_FOUND, "Задачі немає")


_JOB_ERRORS: Final[dict[int | str, dict[str, Any]]] = {
    404: {"model": ErrorResponse, "description": "Задачі немає (JOB_NOT_FOUND)"},
    409: {"model": ErrorResponse, "description": "Команду відхилено (COMMAND_REFUSED, `details.reason`)"},
    503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
}


@router.get(
    "",
    response_model=JobPage,
    summary="Список задач воркера",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_jobs(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    status: Annotated[
        str | None, Query(pattern=one_of(JOB_STATUSES), description="Лише задачі в цьому статусі")
    ] = None,
    kind: Annotated[str | None, Query(pattern=KIND_RE, max_length=64, description="Лише задачі цього виду")] = None,
) -> JobPage:
    sessions = db_sessions(request)
    stmt = select(Job)
    if status is not None:
        stmt = stmt.where(Job.status == status)
    if kind is not None:
        stmt = stmt.where(Job.kind == kind)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=Job.created_at_ms, id_col=Job.id, limit=limit, cursor=cursor
        )
    return JobPage(items=[job_out(row) for row in rows], next_cursor=next_cursor)


@router.get(
    "/{job_id}",
    response_model=JobOut,
    summary="Картка задачі",
    responses={k: v for k, v in _JOB_ERRORS.items() if k != 409},
)
async def get_job(job_id: JobIdPath, request: Request) -> JobOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        job = await session.get(Job, job_id)
    if job is None:
        raise _not_found()
    return job_out(job)


@router.post(
    "/{job_id}/cancel",
    response_model=JobOut,
    summary="Скасувати задачу",
    responses=_JOB_ERRORS,
    description=(
        "`QUEUED` чи `RUNNING` → `CANCELED`. Воркер бачить зміну за ≤ 5 с і знімає обробник; перервана спроба Optuna "
        "в журнал не пишеться. Завершену задачу скасувати не можна (`job_not_cancelable`). "
        "`drift_check` скасувати не можна (`drift_check_not_cancelable`): інакше добова перевірка губиться, "
        "а `dedup_key` доби не дає поставити нову."
    ),
)
async def cancel(job_id: JobIdPath, request: Request) -> JobOut:
    sessions = db_sessions(request)
    async with sessions() as session, session.begin():
        job = await session.scalar(select(Job).where(Job.id == job_id).with_for_update())
        if job is None:
            raise _not_found()
        previous = job.status
        if job.kind == JOB_KIND_DRIFT:
            raise _refused("cancel_job", "drift_check_not_cancelable", {"kind": job.kind, "status": previous})
        if not await cancel_job(session, job_id):
            raise _refused("cancel_job", "job_not_cancelable", {"status": previous})
        await session.refresh(job)
        await context(request).audit.write(
            session,
            action=AUDIT_ACTION_JOB_CANCEL,
            target=str(job_id),
            idempotency_key=idempotency_key(request),
            result={"kind": job.kind, "previous_status": previous},
        )
        out = job_out(job)
    _log.info("api_job_canceled", job_id=str(job_id), kind=out.kind, previous_status=previous)
    return out


@router.post(
    "/{job_id}/restart",
    response_model=JobOut,
    summary="Перезапустити задачу `FAILED`",
    responses=_JOB_ERRORS,
    description=(
        "`FAILED` → `QUEUED` того самого рядка (`attempt` + 1, параметри зберігаються). "
        "Backfill не перезапускається (`job_kind_not_restartable`): його ставить новий запит `POST /data/backfill` "
        "чи `POST /data/order-flow`. Вид, що пише в журнал спроб (`optuna_meta`, невідомий вид), — "
        "`job_writes_journal`. "
        "Якщо тим часом є активна задача з тим самим `dedup_key` — `job_dedup_active`. "
        "Optuna зі `CANCELED` або `FAILED` ML Studio продовжує через `POST /jobs/{id}/resume` (новий рядок)."
    ),
)
async def restart(job_id: JobIdPath, request: Request) -> JobOut:
    sessions = db_sessions(request)
    async with sessions() as session, session.begin():
        try:
            await restart_failed_job(session, job_id)
        except JobRestartRefused as refused:
            if refused.reason == "job_not_found":
                raise _not_found() from refused
            _log.warning("api_job_restart_refused", job_id=str(job_id), reason=refused.reason)
            raise _refused("restart_job", refused.reason, refused.details) from refused
        job = await session.get(Job, job_id)
        if job is None:
            raise RuntimeError("задача зникла усередині транзакції")
        await context(request).audit.write(
            session,
            action=AUDIT_ACTION_JOB_RESTART,
            target=str(job_id),
            idempotency_key=idempotency_key(request),
            result={"kind": job.kind, "attempt": job.attempt},
        )
        out = job_out(job)
    _log.info("api_job_restarted", job_id=str(job_id), kind=out.kind, attempt=out.attempt)
    return out


class OptunaStrategyOut(ApiModel):
    name: str
    """Ім'я правила: `ema_cross` або `breakout`. Періоди фіксовані."""
    params: dict[str, Any]
    """Періоди правила. Пошук їх не змінює."""


class OptunaSpec(ApiModel):
    strategies: list[OptunaStrategyOut]
    """Правила, які можна поставити в пошук."""
    n_trials_min: int
    """Нижня межа кількості спроб."""
    n_trials_max: int
    """Верхня межа кількості спроб."""
    n_trials_default: int
    """Скільки спроб ставить порожнє тіло."""
    seed_default: int
    """Seed порожнього тіла."""
    symbols: list[str]
    """Символи з налаштувань. Тіло задачі їх не приймає."""
    trading_symbol: str
    """Торговий символ налаштувань. Він входить у `symbols`."""
    initial_equity: str
    """Стартовий капітал бектесту пошуку, рядок Decimal."""
    maintenance_margin_rate: str
    """Ставка підтримуючої маржі бектесту, рядок Decimal."""
    min_equity_usd: str
    """Нижня межа капіталу бектесту, рядок Decimal."""
    max_notional_per_symbol_usd: str
    """Стеля номіналу символу в бектесті, рядок Decimal."""
    target: dict[str, Any]
    """Таргет, з яким воркер навчає. Тіло задачі його не приймає."""
    min_edge_atr: str
    """Нижня межа очікуваної вигоди за замовчуванням. Пошук її не перебирає."""
    min_confidence: str
    """Нижня межа ймовірності за замовчуванням. Пошук її не перебирає."""
    ranges: dict[str, Any]
    """Діапазони LightGBM (ТЗ §5А.7). Тіло задачі їх не приймає."""


class OptunaEnqueueIn(ApiModel):
    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    strategy: Literal["ema_cross", "breakout"] = "ema_cross"
    """Первинне правило. Періоди фіксовані і з тіла не приймаються."""
    n_trials: int = Field(default=OPTUNA_FORM_TRIALS, ge=OPTUNA_FORM_TRIALS_MIN, le=OPTUNA_FORM_TRIALS_MAX)
    """Скільки спроб записати (ТЗ §5А.7)."""
    seed: int = Field(default=OPTUNA_FORM_SEED, ge=0, le=OPTUNA_SEED_MAX)
    """Seed пошуку. Продовження зсуває його на кількість уже записаних спроб."""
    initial_equity: str = Field(default=OPTUNA_FORM_EQUITY, pattern=_DECIMAL_RE, max_length=40)
    """Стартовий капітал бектесту, рядок Decimal."""
    maintenance_margin_rate: str = Field(default=OPTUNA_FORM_MARGIN, pattern=_DECIMAL_RE, max_length=40)
    """Ставка підтримуючої маржі, рядок Decimal, менше за 1."""
    min_equity_usd: str = Field(default=OPTUNA_FORM_MIN_EQUITY, pattern=_DECIMAL_RE, max_length=40)
    """Нижня межа капіталу бектесту, рядок Decimal."""
    max_notional_per_symbol_usd: str = Field(default=OPTUNA_FORM_MAX_NOTIONAL, pattern=_DECIMAL_RE, max_length=40)
    """Стеля номіналу символу в бектесті, рядок Decimal."""


def _optuna_request(body: OptunaEnqueueIn, settings: Settings) -> OptunaJobRequest:
    from app.ml.optuna_search import OptunaJobRequest
    from app.ml.strategy import PRIMARY_CANDIDATES

    found = [item for item in PRIMARY_CANDIDATES if item.name == body.strategy]
    if len(found) != 1:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Невідоме правило Optuna")
    symbols = backfill_symbols(trading_symbol=settings.trading_symbol, research_symbols=settings.research_symbols)
    return OptunaJobRequest(
        strategy=found[0],
        n_trials=body.n_trials,
        seed=body.seed,
        symbols=symbols,
        trading_symbol=settings.trading_symbol,
        initial_equity=Decimal(body.initial_equity),
        maintenance_margin_rate=Decimal(body.maintenance_margin_rate),
        min_equity_usd=Decimal(body.min_equity_usd),
        max_notional_per_symbol_usd=Decimal(body.max_notional_per_symbol_usd),
    )


def _strategy_params(metadata: dict[str, Any]) -> dict[str, Any]:
    params = metadata.get("params")
    return dict(params) if isinstance(params, dict) else {}


def _bad_optuna(exc: Exception) -> ApiError:
    return ApiError(
        422,
        ErrorCode.VALIDATION_ERROR,
        "Параметри Optuna не з контракту",
        details={"reason": "optuna_bad_params"},
    )


def _resume_reason(message: str) -> str:
    if "скасовану або зірвану" in message:
        return "optuna_not_resumable"
    if "не задача Optuna" in message:
        return "not_optuna"
    return "optuna_bad_params"


@router.get(
    "/optuna/spec",
    response_model=OptunaSpec,
    summary="Параметри пошуку Optuna",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description=(
        "Те, з чим воркер запускає пошук: правила, таргет, діапазони LightGBM і символи налаштувань. "
        "Таргет, діапазони й символи тіло задачі не змінює."
    ),
)
async def optuna_spec(request: Request) -> OptunaSpec:
    from app.ml.decision import DEFAULT_MIN_CONFIDENCE, DEFAULT_MIN_EDGE_ATR
    from app.ml.optuna_search import OPTUNA_TRIALS_MAX, OPTUNA_TRIALS_MIN, search_space_payload
    from app.ml.strategy import PRIMARY_CANDIDATES
    from app.ml.trade_sim import TargetParams

    settings = context(request).settings
    symbols = backfill_symbols(trading_symbol=settings.trading_symbol, research_symbols=settings.research_symbols)
    target = TargetParams()
    return OptunaSpec(
        strategies=[
            OptunaStrategyOut(name=item.name, params=_strategy_params(item.metadata())) for item in PRIMARY_CANDIDATES
        ],
        n_trials_min=OPTUNA_TRIALS_MIN,
        n_trials_max=OPTUNA_TRIALS_MAX,
        n_trials_default=OPTUNA_FORM_TRIALS,
        seed_default=OPTUNA_FORM_SEED,
        symbols=list(symbols),
        trading_symbol=settings.trading_symbol,
        initial_equity=OPTUNA_FORM_EQUITY,
        maintenance_margin_rate=OPTUNA_FORM_MARGIN,
        min_equity_usd=OPTUNA_FORM_MIN_EQUITY,
        max_notional_per_symbol_usd=OPTUNA_FORM_MAX_NOTIONAL,
        target={
            "tp_atr_mult": format(target.tp_atr_mult, "f"),
            "sl_atr_mult": format(target.sl_atr_mult, "f"),
            "horizon_bars": target.horizon_bars,
        },
        min_edge_atr=format(DEFAULT_MIN_EDGE_ATR, "f"),
        min_confidence=format(DEFAULT_MIN_CONFIDENCE, "f"),
        ranges=search_space_payload(),
    )


@router.post(
    "/optuna",
    status_code=202,
    response_model=JobOut,
    summary="Поставити пошук Optuna",
    responses={
        422: {"model": ErrorResponse, "description": "Тіло не з контракту (VALIDATION_ERROR)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "Ставить `optuna_meta` для символів налаштувань. Поки для цього торгового символу пошук уже "
        "`QUEUED` або `RUNNING`, повертається він, а не другий рядок. Виконує воркер. Hold-out не відкривається."
    ),
)
async def enqueue_optuna(request: Request, body: OptunaEnqueueIn) -> JobOut:
    from app.ml.optuna_search import OptunaParamsError, enqueue_optuna_job, job_params

    sessions = db_sessions(request)
    settings = context(request).settings
    optuna_request = _optuna_request(body, settings)
    try:
        job_params(optuna_request)
    except OptunaParamsError as exc:
        raise _bad_optuna(exc) from exc
    async with sessions() as session, session.begin():
        job_id = await enqueue_optuna_job(session, optuna_request)
        job = await session.get(Job, job_id)
        if job is None:
            raise RuntimeError("задача Optuna зникла усередині транзакції")
        out = job_out(job)
        await context(request).audit.write(
            session,
            action=AUDIT_ACTION_OPTUNA_ENQUEUE,
            target=str(job_id),
            idempotency_key=idempotency_key(request),
            request=body.model_dump(mode="json"),
            result={"job_id": str(job_id), "status": job.status},
        )
    _log.info("api_optuna_enqueued", job_id=str(job_id), trading_symbol=settings.trading_symbol, status=out.status)
    return out


@router.post(
    "/{job_id}/resume",
    response_model=JobOut,
    summary="Продовжити пошук Optuna",
    responses=_JOB_ERRORS,
    description=(
        "Новий рядок `QUEUED` з тими самими параметрами, включно з `experiment_id`, зі статусу `CANCELED` або "
        "`FAILED`. `DONE` не повторюється (`optuna_not_resumable`). Якщо пошук цього символу вже активний, "
        "повертається він. Відповідь — задача, яка виконуватиметься: її id може відрізнятися від шляху."
    ),
)
async def resume_optuna(job_id: JobIdPath, request: Request) -> JobOut:
    from app.ml.optuna_search import JOB_KIND_OPTUNA, OptunaParamsError, resume_optuna_job

    sessions = db_sessions(request)
    async with sessions() as session, session.begin():
        existing = await session.get(Job, job_id)
        if existing is None:
            raise _not_found()
        if existing.kind != JOB_KIND_OPTUNA:
            raise _refused("resume_optuna", "not_optuna", {"kind": existing.kind})
        try:
            resumed_id = await resume_optuna_job(session, job_id)
        except OptunaParamsError as exc:
            raise _refused("resume_optuna", _resume_reason(str(exc)), {"job_id": str(job_id)}) from exc
        job = await session.get(Job, resumed_id)
        if job is None:
            raise RuntimeError("задача Optuna зникла усередині транзакції")
        await context(request).audit.write(
            session,
            action=AUDIT_ACTION_OPTUNA_RESUME,
            target=str(job_id),
            idempotency_key=idempotency_key(request),
            result={"resumed_job_id": str(resumed_id), "status": job.status},
        )
        out = job_out(job)
    _log.info("api_optuna_resumed", job_id=str(job_id), resumed_job_id=str(out.id), status=out.status)
    return out
