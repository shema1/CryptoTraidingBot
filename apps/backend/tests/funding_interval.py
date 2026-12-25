"""Зіпсований інтервал funding для тестів T2.31: у кеші (`instruments`) і в котируванні (`Ticker`) фейкової біржі."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from app.exchange.fake import FakeExchangeAdapter
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.risk.gate_world import instrument_upsert

# (кеш, котирування): інший інтервал, невідомий усюди, у кеші справний, а поле тикера біржа віддала зіпсованим.
BROKEN_INTERVALS = pytest.mark.parametrize(
    ("cached", "quoted"), [(240, 240), (None, None), (480, None)], ids=["240", "null", "broken-ticker"]
)


async def set_cached_interval(engine: AsyncEngine, mode: str, minutes: int | None, *, symbol: str = SYMBOL) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            instrument_upsert(
                mode, status="Trading", updated_at_ms=FAKE_NOW_MS, symbol=symbol, funding_interval_min=minutes
            )
        )


@asynccontextmanager
async def funding_interval(
    engine: AsyncEngine, fake: FakeExchangeAdapter, *, cached: int | None, quoted: int | None, mode: str = "demo"
) -> AsyncIterator[None]:
    """Інтервал `SYMBOL` на час блоку. Рядок кешу спільний для тестів воркера, тож після блоку він знову 480."""
    await set_cached_interval(engine, mode, cached)
    fake.set_ticker_funding_interval(SYMBOL, quoted)
    try:
        yield
    finally:
        await set_cached_interval(engine, mode, 480)
        fake.set_ticker_funding_interval(SYMBOL, 480)
