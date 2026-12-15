"""Група `/data` (ТЗ §4.2, §16, T6.1 3/4): прогалини в даних і постановка backfill.

`GET /data/gaps` — лише читання таблиці `data_gaps` (її пишуть сканер прогалин і докачування, `app/data/gaps.py`).
`POST /data/backfill` ставить у чергу воркера (`jobs`) докачування свічок (з funding) і деривативів для символів
налаштувань (`TRADING_SYMBOL`, `RESEARCH_SYMBOLS`) від `BACKFILL_START_MS`: символи й початок з API не приймаються,
тож запит не може ні розширити, ні здешевити задачу. Задачі інкрементальні й ідемпотентні (`ON CONFLICT DO NOTHING`,
`dedup_key`): поки така задача `QUEUED`/`RUNNING`, повторний запит повертає її id, а не створює другу. Кеш
інструментів (`refresh_instruments`) тут не ставиться — він змінює правила розміру позиції, а не дані. До біржі API не
ходить: це робить воркер зі своєю часткою rate limit (ТЗ §6.5). Дія пишеться в `audit_log` (`data.backfill`).

`POST /data/order-flow` ставить `backfill_order_flow` (потік ордерів з архіву угод Bybit, T6.18, b3-ui.md Е1) з
параметрами, як у CLI `enqueue order-flow`, і тією самою перевіркою (`validate_order_flow_request`): символи лише з
налаштувань, від `ORDER_FLOW_START_MS`, не далі вчорашньої доби. Активна задача одна: поки вона є, відповідь —
вона з `existing: true` і її власними параметрами. `audit_log` `data.order_flow` — у тій самій транзакції.
`GET /data/order-flow/estimate` — ціна до запуску з тих самих параметрів: лише читання БД.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any, Final

from fastapi import APIRouter, Query, Request
from pydantic import ConfigDict, Field
from sqlalchemy import select

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    PageCursor,
    PageLimit,
    SymbolFilter,
    fetch_page,
    idempotency_key,
    one_of,
)
from app.api.context import context, db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.jobs import JobOut, job_out
from app.core.clock import now_ms
from app.core.logging import get_logger
from app.data.backfill import backfill_symbols, enqueue_backfill_job
from app.data.derivatives import derivative_symbols, enqueue_derivatives_job
from app.data.models import GAP_SOURCES, INTERVAL_RE, DataGap
from app.data.order_flow import (
    JOB_KIND_ORDER_FLOW,
    OrderFlowRequest,
    OrderFlowRequestError,
    enqueue_order_flow,
    estimate_order_flow,
    validate_order_flow_request,
)
from app.jobs.models import Job

_log = get_logger("app.api")

router = APIRouter(prefix="/data", tags=["data"])

AUDIT_ACTION_DATA_BACKFILL: Final = "data.backfill"
AUDIT_ACTION_DATA_ORDER_FLOW: Final = "data.order_flow"
_SYMBOL_PATTERN: Final = r"^[A-Z0-9]+/[A-Z0-9]+:[A-Z0-9]+$"
_MAX_SYMBOLS: Final = 32
# Список символів у query — через кому (масив у query OpenAPI не обмежує патерном елемента).
_SYMBOL_LIST_PATTERN: Final = r"^[A-Z0-9]+/[A-Z0-9]+:[A-Z0-9]+(?:,[A-Z0-9]+/[A-Z0-9]+:[A-Z0-9]+){0,31}$"
# Межі доби в тілі й query: мс UTC, до 2100-01-01 (точніше — початок доби, перевіряє `validate_order_flow_request`).
_MAX_MS: Final = 4_102_444_800_000
GAP_STATES: Final = ("open", "resolved")


class GapOut(ApiModel):
    id: int
    """Ідентифікатор прогалини."""
    source: str
    """Ряд даних, у якому виявлено прогалину: `candles`, `open_interest`, `premium_index`, `mark_candles`, …"""
    exchange: str
    """Біржа даних."""
    symbol: str
    """Символ ряду даних."""
    timeframe: str
    """Таймфрейм ряду (`1m`, `1h`, …)."""
    from_ms: int
    """Напіввідкритий інтервал `[from_ms, to_ms)`, мс UTC (ТЗ §4.2)."""
    to_ms: int
    """Кінець прогалини (не включно), мс UTC."""
    detected_at_ms: int
    """Коли прогалину виявлено, мс UTC."""
    resolved_at_ms: int | None
    """`null` — прогалина відкрита: дані не докачано (чи їх на біржі немає)."""


class GapPage(ApiModel):
    items: list[GapOut]
    """Прогалини сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


class BackfillQueued(ApiModel):
    candles_job_id: uuid.UUID
    """Задачі воркера (нові або вже активні): прогрес і стан — `GET /jobs/{id}`."""
    derivatives_job_id: uuid.UUID
    """Задача докачування похідних даних (OI, premium index, mark-свічки)."""
    candle_symbols: list[str]
    """Символи, для яких докачуються свічки."""
    derivative_symbols: list[str]
    """Символи, для яких докачуються похідні дані."""
    start_ms: int
    """Початок докачування (`BACKFILL_START_MS`), мс UTC; докачується лише відсутнє."""


@router.get(
    "/gaps",
    response_model=GapPage,
    summary="Прогалини в даних",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description=(
        "Нові (за часом виявлення) першими; сторінки за курсором `next_cursor`. Інтерполяції OHLCV немає: прогалину "
        "закриває лише докачування (ТЗ §4.2)."
    ),
)
async def list_gaps(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    state: Annotated[str | None, Query(pattern=one_of(GAP_STATES), description="`open` або `resolved`")] = None,
    source: Annotated[str | None, Query(pattern=one_of(GAP_SOURCES), description="Лише цей ряд даних")] = None,
    symbol: SymbolFilter = None,
    timeframe: Annotated[
        str | None, Query(pattern=INTERVAL_RE, description="Лише цей таймфрейм (`1m`, `1h`, …)")
    ] = None,
) -> GapPage:
    sessions = db_sessions(request)
    stmt = select(DataGap)
    if state == "open":
        stmt = stmt.where(DataGap.resolved_at_ms.is_(None))
    elif state == "resolved":
        stmt = stmt.where(DataGap.resolved_at_ms.is_not(None))
    if source is not None:
        stmt = stmt.where(DataGap.source == source)
    if symbol is not None:
        stmt = stmt.where(DataGap.symbol == symbol)
    if timeframe is not None:
        stmt = stmt.where(DataGap.timeframe == timeframe)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=DataGap.detected_at_ms, id_col=DataGap.id, limit=limit, cursor=cursor
        )
    return GapPage(
        items=[
            GapOut(
                id=row.id,
                source=row.source,
                exchange=row.exchange,
                symbol=row.symbol,
                timeframe=row.timeframe,
                from_ms=row.from_ms,
                to_ms=row.to_ms,
                detected_at_ms=row.detected_at_ms,
                resolved_at_ms=row.resolved_at_ms,
            )
            for row in rows
        ],
        next_cursor=next_cursor,
    )


@router.post(
    "/backfill",
    status_code=202,
    response_model=BackfillQueued,
    summary="Поставити докачування даних",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description=(
        "Свічки 1h, funding і деривативи для символів налаштувань від `BACKFILL_START_MS`. Виконує воркер "
        "(`python -m app.jobs.worker`); поки така задача активна, повертається її id. Без тіла."
    ),
)
async def request_backfill(request: Request) -> BackfillQueued:
    ctx = context(request)
    sessions = db_sessions(request)
    settings = ctx.settings
    candles = backfill_symbols(trading_symbol=settings.trading_symbol, research_symbols=settings.research_symbols)
    derivatives = derivative_symbols(settings.research_symbols)
    start_ms = settings.backfill_start_ms
    async with sessions() as session, session.begin():
        candles_job = await enqueue_backfill_job(session, symbols=candles, start_ms=start_ms)
        derivatives_job = await enqueue_derivatives_job(session, symbols=derivatives, start_ms=start_ms)
        queued = BackfillQueued(
            candles_job_id=candles_job,
            derivatives_job_id=derivatives_job,
            candle_symbols=list(candles),
            derivative_symbols=list(derivatives),
            start_ms=start_ms,
        )
        await ctx.audit.write(
            session,
            action=AUDIT_ACTION_DATA_BACKFILL,
            target=str(candles_job),
            idempotency_key=idempotency_key(request),
            request=None,
            result=queued.model_dump(mode="json"),
        )
    _log.info(
        "api_backfill_queued",
        candles_job_id=str(candles_job),
        derivatives_job_id=str(derivatives_job),
        start_ms=start_ms,
    )
    return queued


class OrderFlowIn(ApiModel):
    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    symbols: list[Annotated[str, Field(pattern=_SYMBOL_PATTERN, max_length=40)]] | None = Field(
        default=None, max_length=_MAX_SYMBOLS
    )
    """Символи CCXT (`ETH/USDT:USDT`) лише з налаштувань (`TRADING_SYMBOL`, `RESEARCH_SYMBOLS`); `null` — усі
    `RESEARCH_SYMBOLS`."""
    start_ms: int | None = Field(default=None, ge=0, le=_MAX_MS)
    """Перша доба, мс UTC — початок доби, не раніше `ORDER_FLOW_START_MS`; `null` — `ORDER_FLOW_START_MS`."""
    end_ms: int | None = Field(default=None, ge=0, le=_MAX_MS)
    """Кінець виключно, мс UTC — початок доби, не пізніше початку сьогоднішньої (остання доба — вчора); `null` — до
    початку доби виконання задачі."""


class OrderFlowQueued(ApiModel):
    job: JobOut
    """Задача, що виконуватиметься: нова або вже активна. Прогрес — `GET /jobs/{id}` і WS `jobs`."""
    existing: bool
    """`true` — задача вже була активна; її параметри (`job.params`) можуть відрізнятися від запиту."""


class OrderFlowSymbolOut(ApiModel):
    symbol: str
    """Символ CCXT."""
    days_to_load: int
    """Доби з неповним набором годин у `order_flow_hourly`: їх задача качатиме."""
    days_complete: int
    """Доби, що вже повні: задача їх пропустить без мережі."""


class OrderFlowEstimateOut(ApiModel):
    symbols: list[OrderFlowSymbolOut]
    """По символу: скільки діб качати і скільки вже є."""
    start_ms: int
    """Перша доба, мс UTC."""
    end_ms: int
    """Кінець виключно, мс UTC (для `end_ms = null` — початок сьогоднішньої доби)."""
    days_to_load: int
    """Усього діб до завантаження."""
    estimated_ms: int | None
    """Орієнтовна тривалість, мс — за швидкістю останньої завершеної задачі потоку ордерів; `null` — такої ще не
    було, час невідомий. Обсяг у байтах не оцінюється."""
    rate_job_id: uuid.UUID | None
    """Задача, з якої взято швидкість; `null` — немає."""
    active_job: JobOut | None
    """Активна задача потоку ордерів: постановка поверне її (`existing`), а не нову."""
    running_job: JobOut | None
    """Що воркер виконує зараз. Він бере задачі по одній без витіснення: нова задача, зокрема `drift_check`, чекає,
    поки ця не скінчиться."""


_ORDER_FLOW_ERRORS: Final[dict[int | str, dict[str, Any]]] = {
    422: {"model": ErrorResponse, "description": "Параметри не з контракту (VALIDATION_ERROR, `details.reason`)"},
    503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
}


def _order_flow_request(
    request: Request, *, symbols: list[str] | None, start_ms: int | None, end_ms: int | None
) -> OrderFlowRequest:
    try:
        return validate_order_flow_request(
            context(request).settings, symbols=symbols, start_ms=start_ms, end_ms=end_ms, now=now_ms()
        )
    except OrderFlowRequestError as exc:
        raise ApiError(
            422,
            ErrorCode.VALIDATION_ERROR,
            f"Параметри потоку ордерів відхилено: {exc}",
            details={"reason": exc.reason},
        ) from exc


@router.post(
    "/order-flow",
    status_code=202,
    response_model=OrderFlowQueued,
    summary="Поставити потік ордерів",
    responses=_ORDER_FLOW_ERRORS,
    description=(
        "Задача `backfill_order_flow`: годинні агрегати з архіву угод Bybit для символів налаштувань (T2.26, "
        "рішення 0060). Ті самі параметри й перевірка, що в CLI `python -m app.jobs.enqueue order-flow`. Поки "
        "активна задача є, повертається вона (`existing: true`). Пріоритет у черзі — після `drift_check`. Ціна до "
        "запуску — `GET /data/order-flow/estimate`. Виконує воркер; API до біржі не ходить."
    ),
)
async def request_order_flow(request: Request, body: OrderFlowIn) -> OrderFlowQueued:
    ctx = context(request)
    wanted = _order_flow_request(request, symbols=body.symbols, start_ms=body.start_ms, end_ms=body.end_ms)
    sessions = db_sessions(request)
    async with sessions() as session, session.begin():
        enqueued = await enqueue_order_flow(
            session,
            symbols=wanted.symbols,
            start_ms=wanted.start_ms,
            end_ms=wanted.end_ms,
            parallel_days=ctx.settings.order_flow_parallel_days,
        )
        job = await session.get(Job, enqueued.job_id)
        if job is None:
            raise RuntimeError("задача потоку ордерів зникла усередині транзакції")
        queued = OrderFlowQueued(job=job_out(job), existing=enqueued.existing)
        await ctx.audit.write(
            session,
            action=AUDIT_ACTION_DATA_ORDER_FLOW,
            target=str(enqueued.job_id),
            idempotency_key=idempotency_key(request),
            request=body.model_dump(mode="json"),
            result={"job_id": str(enqueued.job_id), "existing": enqueued.existing, "params": queued.job.params},
        )
    _log.info(
        "api_order_flow_queued",
        job_id=str(enqueued.job_id),
        existing=enqueued.existing,
        symbols=list(wanted.symbols),
        start_ms=wanted.start_ms,
        end_ms=wanted.end_ms,
    )
    return queued


@router.get(
    "/order-flow/estimate",
    response_model=OrderFlowEstimateOut,
    summary="Ціна постановки потоку ордерів",
    responses=_ORDER_FLOW_ERRORS,
    description=(
        "Скільки діб докачає задача з цими параметрами (з `order_flow_hourly`), орієнтовний час за швидкістю "
        "останньої завершеної задачі, активна задача потоку ордерів і те, що воркер виконує зараз. Лише читання БД."
    ),
)
async def order_flow_estimate(
    request: Request,
    symbols: Annotated[
        str | None,
        Query(
            pattern=_SYMBOL_LIST_PATTERN,
            max_length=_MAX_SYMBOLS * 41,
            description="Символи CCXT з налаштувань через кому; без — `RESEARCH_SYMBOLS`",
        ),
    ] = None,
    start_ms: Annotated[
        int | None, Query(ge=0, le=_MAX_MS, description="Перша доба, мс UTC; без — `ORDER_FLOW_START_MS`")
    ] = None,
    end_ms: Annotated[
        int | None, Query(ge=0, le=_MAX_MS, description="Кінець виключно, мс UTC; без — початок сьогодні")
    ] = None,
) -> OrderFlowEstimateOut:
    wanted = _order_flow_request(
        request, symbols=None if symbols is None else symbols.split(","), start_ms=start_ms, end_ms=end_ms
    )
    sessions = db_sessions(request)
    async with sessions() as session:
        estimate = await estimate_order_flow(session, wanted, now=now_ms())
        active = await session.scalar(
            select(Job)
            .where(Job.kind == JOB_KIND_ORDER_FLOW, Job.status.in_(("QUEUED", "RUNNING")))
            .order_by(Job.created_at_ms, Job.id)
            .limit(1)
        )
        running = await session.scalar(
            select(Job).where(Job.status == "RUNNING").order_by(Job.started_at_ms.desc(), Job.id).limit(1)
        )
    return OrderFlowEstimateOut(
        symbols=[
            OrderFlowSymbolOut(symbol=item.symbol, days_to_load=item.days_to_load, days_complete=item.days_complete)
            for item in estimate.symbols
        ],
        start_ms=estimate.start_ms,
        end_ms=estimate.end_ms,
        days_to_load=estimate.days_to_load,
        estimated_ms=estimate.estimated_ms,
        rate_job_id=estimate.rate_job_id,
        active_job=None if active is None else job_out(active),
        running_job=None if running is None else job_out(running),
    )
