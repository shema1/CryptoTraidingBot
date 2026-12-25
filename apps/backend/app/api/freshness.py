"""Затримка свічок для дашборда (ТЗ §12, T6.7).

Затримка рахується тут, а не в UI: екран лише показує число. Очікувана свічка — остання, що вже мала
закритися на `now_ms` для цього таймфрейму. `delay_ms = expected_open − last_open`: 0 — ряд устиг,
додатне — відставання, від'ємне — у БД є свічка новіша за очікувану (локальний годинник позаду).
Свічок немає або таймфрейм не з `Timeframe` — `null`, а не вигаданий нуль.
"""

from __future__ import annotations

from typing import Final

from sqlalchemy import func, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.base import ApiModel
from app.core.config import DEFAULT_TRADING_SYMBOL
from app.data.models import Candle
from app.exchange.models import EXCHANGES
from app.exchange.types import Timeframe
from app.trading.bot_data import BOT_TIMEFRAME
from app.trading.models import Bot

# Єдина біржа свічок. Набір `EXCHANGES` зараз — один елемент; інша біржа сюди не потрапляє.
_EXCHANGE: Final = EXCHANGES[0]


class DataDelayItem(ApiModel):
    symbol: str
    """Символ ряду свічок."""
    timeframe: str
    """Таймфрейм ряду (`1h` для торгового символу без бота)."""
    last_open_time_ms: int | None
    """`open_time_ms` останньої закритої свічки в БД; `null` — ряду ще немає."""
    delay_ms: int | None
    """Відставання останньої закритої свічки від тієї, що вже мала закритися, мс. `0` — дані встигли.
    Додатне — ряд відстає. Від'ємне — свічка новіша за очікувану. `null` — свічок немає або таймфрейм невідомий."""


class DataDelayResponse(ApiModel):
    as_of_ms: int
    """Час, на який пораховано затримку, мс UTC."""
    items: list[DataDelayItem]
    """Торговий символ (`1h`) і кожен бот (його символ і таймфрейм), без повторів."""


def candle_delay_ms(*, now_ms: int, timeframe_ms: int, last_open_ms: int | None) -> int | None:
    """Відставання останньої закритої свічки. `None` — свічки ще немає."""
    if type(now_ms) is not int or now_ms < 0:
        raise ValueError("now_ms має бути int мс ≥ 0")
    if type(timeframe_ms) is not int or timeframe_ms <= 0:
        raise ValueError("timeframe_ms має бути додатним int")
    if last_open_ms is None:
        return None
    if type(last_open_ms) is not int or last_open_ms < 0:
        raise ValueError("last_open_ms має бути int мс ≥ 0")
    current_open = now_ms // timeframe_ms * timeframe_ms
    return current_open - timeframe_ms - last_open_ms


def _duration_ms(timeframe: str) -> int | None:
    try:
        return Timeframe(timeframe).duration_ms
    except ValueError:
        return None


async def load_data_delay(
    session: AsyncSession, *, now_ms: int, trading_symbol: str = DEFAULT_TRADING_SYMBOL
) -> DataDelayResponse:
    """Ряди, за якими дашборд показує затримку: торговий символ і боти."""
    bots = (await session.execute(select(Bot.symbol, Bot.timeframe))).all()
    series = _series(trading_symbol, [(row.symbol, row.timeframe) for row in bots])
    stored = await latest_open_times(session, series)
    items = [
        DataDelayItem(
            symbol=symbol,
            timeframe=timeframe,
            last_open_time_ms=stored.get((symbol, timeframe)),
            delay_ms=_delay(now_ms, timeframe, stored.get((symbol, timeframe))),
        )
        for symbol, timeframe in series
    ]
    return DataDelayResponse(as_of_ms=now_ms, items=items)


def _series(trading_symbol: str, bots: list[tuple[str, str]]) -> list[tuple[str, str]]:
    ordered: list[tuple[str, str]] = [(trading_symbol, BOT_TIMEFRAME.value)]
    seen = set(ordered)
    for symbol, timeframe in sorted(bots):
        pair = (symbol, timeframe)
        if pair not in seen:
            seen.add(pair)
            ordered.append(pair)
    return ordered


def _delay(now_ms: int, timeframe: str, last_open_ms: int | None) -> int | None:
    duration = _duration_ms(timeframe)
    if duration is None or last_open_ms is None:
        return None
    return candle_delay_ms(now_ms=now_ms, timeframe_ms=duration, last_open_ms=last_open_ms)


async def latest_open_times(session: AsyncSession, series: list[tuple[str, str]]) -> dict[tuple[str, str], int]:
    """`open_time_ms` останньої свічки кожного ряду (символ, таймфрейм); ряду без свічок у відповіді немає."""
    if not series:
        return {}
    rows = (
        await session.execute(
            select(Candle.symbol, Candle.timeframe, func.max(Candle.open_time_ms))
            .where(Candle.exchange == _EXCHANGE)
            .where(tuple_(Candle.symbol, Candle.timeframe).in_(series))
            .group_by(Candle.symbol, Candle.timeframe)
        )
    ).all()
    found: dict[tuple[str, str], int] = {}
    for symbol, timeframe, opened in rows:
        if type(opened) is not int:
            continue
        found[(symbol, timeframe)] = opened
    return found
