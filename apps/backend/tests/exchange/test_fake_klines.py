"""Публічний потік свічок і `fetch_candle_open` фейка (T5.2): доставка за темою, дубль, пропуск, обрив, збій
підписки."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from decimal import Decimal

import pytest

from app.exchange.errors import ExchangeTimeout, ExchangeUnavailable, PublicStreamLost
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Instrument, KlineStreamConnected, KlineStreamEvent, KlineUpdate, Timeframe
from tests.exchange.factories import FAKE_NOW_MS, H1_MS, INSTRUMENT, SYMBOL, hourly_candle

T = (FAKE_NOW_MS // H1_MS) * H1_MS
OTHER = "ETH/USDT:USDT"


@pytest.fixture
def fake() -> FakeExchangeAdapter:
    fake = FakeExchangeAdapter()
    fake.add_instrument(INSTRUMENT, last_price=Decimal("60000"))
    fake.add_instrument(
        Instrument.model_validate({**INSTRUMENT.model_dump(), "symbol": OTHER}), last_price=Decimal("2000")
    )
    return fake


async def _next(gen: AsyncGenerator[KlineStreamEvent, None]) -> KlineStreamEvent:
    return await asyncio.wait_for(anext(gen), timeout=1)


async def _connected(fake: FakeExchangeAdapter, symbol: str = SYMBOL) -> AsyncGenerator[KlineStreamEvent, None]:
    gen = fake.subscribe_kline_stream(symbol=symbol, timeframe=Timeframe.H1)
    assert type(await _next(gen)) is KlineStreamConnected
    return gen


@pytest.mark.asyncio
async def test_an_update_reaches_only_subscribers_of_its_symbol_and_timeframe(fake: FakeExchangeAdapter) -> None:
    ours = await _connected(fake)
    theirs = await _connected(fake, OTHER)
    try:
        fake.push_kline(hourly_candle(T - H1_MS, "60010"), confirm=True)
        update = await _next(ours)
        assert isinstance(update, KlineUpdate)
        assert (update.open_time_ms, update.confirm, update.close) == (T - H1_MS, True, Decimal("60010"))
        assert update.exchange_ts_ms == FAKE_NOW_MS
        assert update.candle() == hourly_candle(T - H1_MS, "60010")
        pending = asyncio.ensure_future(_next(theirs))
        await asyncio.sleep(0)
        assert not pending.done()
        pending.cancel()
    finally:
        await ours.aclose()
        await theirs.aclose()
    assert fake.kline_subscribers(SYMBOL, Timeframe.H1) == 0


@pytest.mark.asyncio
async def test_dropped_and_duplicated_updates(fake: FakeExchangeAdapter) -> None:
    gen = await _connected(fake)
    try:
        fake.kline_drop_next()
        fake.push_kline(hourly_candle(T - 2 * H1_MS, "60000"), confirm=True)
        fake.kline_duplicate_next()
        fake.push_kline(hourly_candle(T - H1_MS, "60010"), confirm=True)
        first, second = await _next(gen), await _next(gen)
    finally:
        await gen.aclose()
    assert first == second
    assert isinstance(first, KlineUpdate)
    assert first.open_time_ms == T - H1_MS


@pytest.mark.asyncio
async def test_disconnect_delivers_queued_updates_then_raises(fake: FakeExchangeAdapter) -> None:
    gen = await _connected(fake)
    fake.push_kline(hourly_candle(T - H1_MS, "60010"), confirm=False)
    fake.kline_disconnect()
    fake.push_kline(hourly_candle(T - H1_MS, "60010"), confirm=True)  # без підписника — загублено
    assert isinstance(await _next(gen), KlineUpdate)
    with pytest.raises(PublicStreamLost):
        await _next(gen)
    assert fake.kline_subscribers(SYMBOL, Timeframe.H1) == 0


@pytest.mark.asyncio
async def test_a_failed_subscription_raises_and_the_next_one_connects(fake: FakeExchangeAdapter) -> None:
    fake.fail_next("subscribe_kline_stream", Fault.unavailable())
    with pytest.raises(ExchangeUnavailable):
        await _next(fake.subscribe_kline_stream(symbol=SYMBOL, timeframe=Timeframe.H1))
    gen = await _connected(fake)
    await gen.aclose()
    calls = fake.calls_to("subscribe_kline_stream")
    assert len(calls) == 2
    assert calls[-1].priority is None
    assert calls[-1].args == {"symbol": SYMBOL, "timeframe": Timeframe.H1}


@pytest.mark.asyncio
async def test_candle_open_of_forming_and_future_candles(fake: FakeExchangeAdapter) -> None:
    fake.add_candles([hourly_candle(T - H1_MS, "60010"), hourly_candle(T, "60100")])
    assert await fake.fetch_candle_open(symbol=SYMBOL, timeframe=Timeframe.H1, open_time_ms=T) == Decimal("60090")
    assert await fake.fetch_candles(symbol=SYMBOL, timeframe=Timeframe.H1, start_ms=T) == []  # формується
    assert await fake.fetch_candle_open(symbol=SYMBOL, timeframe=Timeframe.H1, open_time_ms=T + H1_MS) is None
    fake.server_time_offset_ms = -(FAKE_NOW_MS - T) - 1  # біржа ще не дійшла до t
    assert await fake.fetch_candle_open(symbol=SYMBOL, timeframe=Timeframe.H1, open_time_ms=T) is None
    assert fake.calls_to("fetch_candle_open")[-1].priority is RequestPriority.DATA


@pytest.mark.asyncio
async def test_candle_open_faults_and_validation(fake: FakeExchangeAdapter) -> None:
    fake.fail_next("fetch_candle_open", Fault.timeout())
    with pytest.raises(ExchangeTimeout):
        await fake.fetch_candle_open(symbol=SYMBOL, timeframe=Timeframe.H1, open_time_ms=T)
    with pytest.raises(ValueError, match="вирівняний"):
        await fake.fetch_candle_open(symbol=SYMBOL, timeframe=Timeframe.H1, open_time_ms=T + 1)
