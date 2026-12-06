"""Група `/data` (ТЗ §4.2, §16, T6.1 3/4): прогалини в даних і постановка backfill.

`GET /data/gaps` — лише читання таблиці `data_gaps` (її пишуть сканер прогалин і докачування, `app/data/gaps.py`).
`POST /data/backfill` ставить у чергу воркера (`jobs`) докачування свічок (з funding) і деривативів для символів
налаштувань (`TRADING_SYMBOL`, `RESEARCH_SYMBOLS`) від `BACKFILL_START_MS`: символи й початок з API не приймаються,
тож запит не може ні розширити, ні здешевити задачу. Задачі інкрементальні й ідемпотентні (`ON CONFLICT DO NOTHING`,
`dedup_key`): поки така задача `QUEUED`/`RUNNING`, повторний запит повертає її id, а не створює другу. Кеш
інструментів (`refresh_instruments`) тут не ставиться — він змінює правила розміру позиції, а не дані. До біржі API не
ходить: це робить воркер зі своєю часткою rate limit (ТЗ §6.5). Дія пишеться в `audit_log` (`data.backfill`).
"""

from __future__ import annotations

import uuid
from typing import Annotated, Final

from fastapi import APIRouter, Query, Request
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
from app.api.errors import ErrorResponse
from app.core.logging import get_logger
from app.data.backfill import backfill_symbols, enqueue_backfill_job
from app.data.derivatives import derivative_symbols, enqueue_derivatives_job
from app.data.models import GAP_SOURCES, INTERVAL_RE, DataGap

_log = get_logger("app.api")

router = APIRouter(prefix="/data", tags=["data"])

AUDIT_ACTION_DATA_BACKFILL: Final = "data.backfill"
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
