"""`GET /data/chart` (T6.8, ТЗ §2, §16А.3): закриті свічки й позначки позицій для графіка.

Читає лише БД. Свічки — таблиця `candles` (біржа `bybit`, лише закриті). Testnet-свічки туди не пишуться
(рішення 0044), тож ряд на графіку — той, що зібрав backfill і боти Demo/Live. Позначка стоїть на свічці
входу: час береться з `signals.entry_candle_open_time_ms`, а без сигналу — з `opened_at_ms`, округленого
вниз до таймфрейму. Позначка поза відданими свічками не повертається, крім `from_open_time_ms`: тоді
позначки вже показаного вікна оновлюються без повторної віддачі старих свічок. Відкрита позиція віддає рівні
входу, SL і TP навіть якщо її свічка входу поза вікном. Ціни — рядки. Прогалини не заповнюються.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Final

from fastapi import APIRouter, Query, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.base import ApiModel
from app.api.common import DecimalStr, one_of
from app.api.context import db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.core.db import SYMBOL_RE
from app.data.models import Candle
from app.exchange.models import EXCHANGES
from app.exchange.types import Timeframe
from app.trading.models import Position, Signal

router = APIRouter(prefix="/data", tags=["data"])

# Свічки пише один рядок біржі. Набір `EXCHANGES` зараз — один елемент.
_EXCHANGE: Final = EXCHANGES[0]
_DEFAULT_LIMIT: Final = 300
_MAX_LIMIT: Final = 1000
_TIMEFRAMES: Final[tuple[str, ...]] = tuple(item.value for item in Timeframe)


class ChartCandleOut(ApiModel):
    open_time_ms: int
    """Час відкриття закритої свічки, мс UTC."""
    open: DecimalStr
    """Ціна відкриття (рядок)."""
    high: DecimalStr
    """Максимум свічки (рядок)."""
    low: DecimalStr
    """Мінімум свічки (рядок)."""
    close: DecimalStr
    """Ціна закриття (рядок)."""
    volume: DecimalStr
    """Обсяг (рядок)."""


class ChartMarkOut(ApiModel):
    position_id: uuid.UUID
    """Позиція, якій належить позначка."""
    mode: str
    """Режим позиції: `demo` / `testnet` / `live`."""
    side: str
    """`LONG` / `SHORT`."""
    status: str
    """`OPEN` / `CLOSED` / `CLOSED_EXTERNALLY`."""
    candle_open_time_ms: int
    """Свічка входу, мс UTC. Збігається з `open_time_ms` однієї зі свічок цієї відповіді."""
    entry_price: DecimalStr | None
    """Середня ціна входу з `fills`; `null` — fills ще немає."""
    sl_price: DecimalStr | None
    """Біржовий stop-loss; `null` — немає."""
    tp_price: DecimalStr | None
    """Take-profit; `null` — не задано."""
    protection_status: str | None
    """`PROTECTED` або `ENTRY_FILLED_UNPROTECTED`; `null` — для закритої позиції поле може бути порожнім."""
    realized_pnl: DecimalStr | None
    """PnL у USDT із `fills`; `null` — ще не закрита або ще не пораховано."""
    opened_at_ms: int
    """Час відкриття позиції, мс UTC."""


class ChartOpenOut(ApiModel):
    position_id: uuid.UUID
    """Відкрита позиція, чиї рівні можна провести на графіку."""
    mode: str
    """Режим позиції: `demo` / `testnet` / `live`."""
    side: str
    """`LONG` / `SHORT`."""
    status: str
    """Завжди `OPEN`: закрита позиція рівнів на графік не ставить."""
    entry_price: DecimalStr | None
    """Середня ціна входу з `fills`; `null` — fills ще немає."""
    sl_price: DecimalStr | None
    """Біржовий stop-loss; `null` — немає."""
    tp_price: DecimalStr | None
    """Take-profit; `null` — не задано."""
    protection_status: str | None
    """`PROTECTED` — біржовий SL підтверджено; `ENTRY_FILLED_UNPROTECTED` — позиція без підтвердженого SL."""
    realized_pnl: DecimalStr | None
    """PnL у USDT із `fills`; для відкритої позиції зазвичай `null`."""
    opened_at_ms: int
    """Час відкриття позиції, мс UTC."""


class ChartOut(ApiModel):
    symbol: str
    """Символ ряду."""
    timeframe: str
    """Таймфрейм ряду."""
    candles: list[ChartCandleOut]
    """Закриті свічки від старішої до новішої. Дірок між ними відповідь не заповнює."""
    marks: list[ChartMarkOut]
    """Позиції, чия свічка входу є серед `candles`, або (якщо задано `from_open_time_ms`) у вже завантаженому вікні."""
    open_positions: list[ChartOpenOut]
    """Усі відкриті позиції символу, включно з тими, чий вхід поза вікном свічок."""


def entry_candle_open_ms(*, opened_at_ms: int, signal_open_ms: int | None, step_ms: int) -> int:
    """Свічка, на яку ставиться позначка. Сигнал задає її прямо; без сигналу — година (або інший крок),
    у яку потрапив `opened_at_ms`."""
    if signal_open_ms is not None:
        return signal_open_ms
    return opened_at_ms // step_ms * step_ms


def _step_ms(timeframe: str) -> int:
    try:
        return Timeframe(timeframe).duration_ms
    except ValueError:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Невідомий таймфрейм") from None


async def load_chart(
    session: AsyncSession,
    *,
    symbol: str,
    timeframe: str,
    limit: int,
    before_open_time_ms: int | None,
    from_open_time_ms: int | None,
) -> ChartOut:
    step_ms = _step_ms(timeframe)
    candle_stmt = (
        select(Candle)
        .where(Candle.exchange == _EXCHANGE, Candle.symbol == symbol, Candle.timeframe == timeframe)
        .order_by(Candle.open_time_ms.desc())
        .limit(limit)
    )
    if before_open_time_ms is not None:
        candle_stmt = candle_stmt.where(Candle.open_time_ms < before_open_time_ms)
    stored = list(reversed((await session.scalars(candle_stmt)).all()))
    candles = [
        ChartCandleOut(
            open_time_ms=row.open_time_ms,
            open=row.open,
            high=row.high,
            low=row.low,
            close=row.close,
            volume=row.volume,
        )
        for row in stored
    ]
    opens = {row.open_time_ms for row in stored}
    newest = stored[-1].open_time_ms if stored else None
    linked = await session.execute(
        select(Position, Signal.entry_candle_open_time_ms)
        .outerjoin(Signal, Signal.id == Position.signal_id)
        .where(Position.symbol == symbol)
        .order_by(Position.opened_at_ms, Position.id)
    )
    marks: list[ChartMarkOut] = []
    open_positions: list[ChartOpenOut] = []
    for position, signal_open in linked.tuples():
        if position.status == "OPEN":
            open_positions.append(
                ChartOpenOut(
                    position_id=position.id,
                    mode=position.mode,
                    side=position.side,
                    status=position.status,
                    entry_price=position.entry_price,
                    sl_price=position.sl_price,
                    tp_price=position.tp_price,
                    protection_status=position.protection_status,
                    realized_pnl=position.realized_pnl,
                    opened_at_ms=position.opened_at_ms,
                )
            )
        candle_open = entry_candle_open_ms(
            opened_at_ms=position.opened_at_ms, signal_open_ms=signal_open, step_ms=step_ms
        )
        in_page = candle_open in opens
        in_loaded_span = (
            from_open_time_ms is not None and newest is not None and from_open_time_ms <= candle_open <= newest
        )
        if not in_page and not in_loaded_span:
            continue
        marks.append(
            ChartMarkOut(
                position_id=position.id,
                mode=position.mode,
                side=position.side,
                status=position.status,
                candle_open_time_ms=candle_open,
                entry_price=position.entry_price,
                sl_price=position.sl_price,
                tp_price=position.tp_price,
                protection_status=position.protection_status,
                realized_pnl=position.realized_pnl,
                opened_at_ms=position.opened_at_ms,
            )
        )
    marks.sort(key=lambda mark: (mark.candle_open_time_ms, str(mark.position_id)))
    open_positions.sort(key=lambda row: str(row.position_id))
    return ChartOut(symbol=symbol, timeframe=timeframe, candles=candles, marks=marks, open_positions=open_positions)


@router.get(
    "/chart",
    response_model=ChartOut,
    summary="Свічки й позначки для графіка",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description=(
        "Останні закриті свічки символу (старіші — через `before_open_time_ms`) і позиції цього символу. "
        "Позначка є, якщо її свічка входу ввійшла у відповідь. `from_open_time_ms` додає позначки старіших свічок "
        "цього вікна, щоб оновити їх без повторної віддачі самих свічок. Відкриті позиції віддають ціни входу, SL і TP "
        "навіть поза вікном. Інтерполяції немає."
    ),
)
async def get_chart(
    request: Request,
    symbol: Annotated[str, Query(pattern=SYMBOL_RE, description="Символ USDT-perpetual, напр. `BTC/USDT:USDT`")],
    timeframe: Annotated[str, Query(pattern=one_of(_TIMEFRAMES), description="Таймфрейм свічок")],
    limit: Annotated[
        int,
        Query(ge=1, le=_MAX_LIMIT, description=f"Скільки останніх свічок віддати (1–{_MAX_LIMIT})"),
    ] = _DEFAULT_LIMIT,
    before_open_time_ms: Annotated[
        int | None,
        Query(ge=0, description="Лише свічки, відкриті строго раніше за цей час, мс UTC"),
    ] = None,
    from_open_time_ms: Annotated[
        int | None,
        Query(
            ge=0,
            description=(
                "Додати позначки зі свічкою входу не раніше за цей час, мс UTC, "
                "навіть якщо самої свічки в цій сторінці немає"
            ),
        ),
    ] = None,
) -> ChartOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        return await load_chart(
            session,
            symbol=symbol,
            timeframe=timeframe,
            limit=limit,
            before_open_time_ms=before_open_time_ms,
            from_open_time_ms=from_open_time_ms,
        )
