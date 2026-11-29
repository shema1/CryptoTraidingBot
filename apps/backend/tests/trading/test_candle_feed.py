"""`CandleFeed` (ТЗ §5.5, §6.3 п. 1; T5.2): WS — основний канал закриття свічки, REST — резерв; дубль каналів один
раз; `open[t]` з першого WS-оновлення або REST; реконект із backoff і jitter; збої без проковтування конфігурації.

Біржа — `FakeExchangeAdapter`. Час — `FakeClock` і віртуальний сон: тест сам розв'язує сни в порядку їхніх дедлайнів.
"""

from __future__ import annotations

import asyncio
import heapq
from collections.abc import AsyncIterator, MutableMapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pytest
from structlog.testing import capture_logs

from app.core.clock import FakeClock, now_ms
from app.data.gaps import CANDLE_SETTLE_MS
from app.exchange.bybit import KLINE_FINALITY_MARGIN_MS
from app.exchange.errors import AdapterConfigError
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.types import Candle, Timeframe
from app.trading.candle_feed import (
    OPEN_REST_RETRY_MS,
    OPEN_WS_GRACE_MS,
    RECONNECT_MAX_MS,
    RECONNECT_RESET_AFTER_MS,
    REST_FALLBACK_CONNECTED_MS,
    REST_FALLBACK_DISCONNECTED_MS,
    REST_RETRY_BASE_MS,
    CandleFeed,
    CandleSource,
    ClosedCandle,
    reconnect_delay_bounds,
)
from tests.exchange.factories import FAKE_NOW_MS, H1_MS, INSTRUMENT, SYMBOL, hourly_candle

TF = Timeframe.H1
T = FAKE_NOW_MS  # межа: закривається свічка t-1 = [T - 1h, T), відкривається t
assert T % H1_MS == 0
PREV = T - H1_MS  # свічка t-1
START = T - 10_000  # тест починається за 10 с до межі


async def _settle() -> None:
    for _ in range(60):
        await asyncio.sleep(0)


@dataclass
class VirtualTime:
    """Сни `CandleFeed`: кожен чекає, доки тест не доведе годинник до його дедлайну (`advance_to`)."""

    clock: FakeClock
    requests: list[int] = field(default_factory=list)
    _heap: list[tuple[int, int, asyncio.Future[None]]] = field(default_factory=list)
    _seq: int = 0

    async def sleep(self, ms: int) -> None:
        self.requests.append(ms)
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._seq += 1
        heapq.heappush(self._heap, (self.clock.now_ms() + max(ms, 0), self._seq, future))
        await future

    async def advance_to(self, target_ms: int) -> None:
        await _settle()
        while True:
            while self._heap and self._heap[0][2].done():
                heapq.heappop(self._heap)
            if not self._heap or self._heap[0][0] > target_ms:
                break
            deadline, _, future = heapq.heappop(self._heap)
            if deadline > self.clock.now_ms():
                self.clock.advance(deadline - self.clock.now_ms())
            future.set_result(None)
            await _settle()
        if target_ms > self.clock.now_ms():
            self.clock.advance(target_ms - self.clock.now_ms())
        await _settle()


def _high(_low: int, high: int) -> int:
    return high


@dataclass
class Stand:
    fake: FakeExchangeAdapter
    feed: CandleFeed
    time: VirtualTime
    task: asyncio.Task[None]

    def drained(self) -> list[ClosedCandle]:
        items: list[ClosedCandle] = []
        while not self.feed._queue.empty():
            items.append(self.feed._queue.get_nowait())
        return items

    def rest_calls(self) -> list[int]:
        return [call.ts_ms for call in self.fake.calls_to("fetch_candles")]


@asynccontextmanager
async def _stand(
    fake_clock: FakeClock,
    *,
    after_open_ms: int = PREV - H1_MS,
    connect: bool = True,
) -> AsyncIterator[Stand]:
    fake_clock.set_now(START)
    fake = FakeExchangeAdapter()
    fake.add_instrument(INSTRUMENT, last_price=Decimal("60000"))
    if not connect:
        fake.fail_next("subscribe_kline_stream", Fault.unavailable(), times=1_000)
    time = VirtualTime(fake_clock)
    feed = CandleFeed(fake, symbol=SYMBOL, timeframe=TF, after_open_ms=after_open_ms, sleep=time.sleep, jitter=_high)
    task = asyncio.create_task(feed.run())
    await _settle()
    try:
        yield Stand(fake=fake, feed=feed, time=time, task=task)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def _candle(open_ms: int, close: str = "60010") -> Candle:
    return hourly_candle(open_ms, close)


def _events(logs: Sequence[MutableMapping[str, Any]], name: str) -> list[MutableMapping[str, Any]]:
    return [entry for entry in logs if entry["event"] == name]


# --- Параметри ---


def test_rest_fallback_waits_are_the_settle_and_finality_margins() -> None:
    assert REST_FALLBACK_CONNECTED_MS == CANDLE_SETTLE_MS + KLINE_FINALITY_MARGIN_MS == 2_000
    assert REST_FALLBACK_DISCONNECTED_MS == CANDLE_SETTLE_MS == 1_500


@pytest.mark.parametrize(
    ("failures", "bounds"),
    [(1, (500, 1_000)), (2, (1_000, 2_000)), (3, (2_000, 4_000)), (7, (30_000, 60_000)), (50, (30_000, 60_000))],
)
def test_reconnect_backoff_doubles_up_to_the_cap(failures: int, bounds: tuple[int, int]) -> None:
    assert reconnect_delay_bounds(failures) == bounds
    assert bounds[1] <= RECONNECT_MAX_MS


def test_reconnect_backoff_needs_a_failure() -> None:
    with pytest.raises(ValueError, match="failures"):
        reconnect_delay_bounds(0)


def test_after_open_must_be_aligned() -> None:
    with pytest.raises(ValueError, match="after_open_ms"):
        CandleFeed(FakeExchangeAdapter(), symbol=SYMBOL, timeframe=TF, after_open_ms=PREV + 1)


@pytest.mark.asyncio
async def test_run_twice_is_refused(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        with pytest.raises(RuntimeError, match="уже"):
            await stand.feed.run()


# --- WS основний ---


@pytest.mark.asyncio
async def test_a_ws_confirm_closes_the_candle_at_once_without_rest(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        assert stand.feed.connected
        await stand.time.advance_to(T + 200)
        stand.fake.push_kline(_candle(PREV), confirm=True)
        closed = await asyncio.wait_for(stand.feed.next_closed(), timeout=1)
        assert closed == ClosedCandle(candle=_candle(PREV), source=CandleSource.WS, received_at_ms=T + 200)
        await stand.time.advance_to(T + H1_MS - 1)  # до наступної межі REST не потрібен
        assert stand.rest_calls() == []
        assert stand.feed.last_open_ms == PREV


@pytest.mark.asyncio
async def test_a_forming_update_does_not_close_the_candle(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        await stand.time.advance_to(T - 5_000)
        stand.fake.push_kline(_candle(PREV), confirm=False)
        await _settle()
        assert stand.drained() == []


@pytest.mark.asyncio
async def test_a_duplicated_ws_confirm_is_delivered_once(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        await stand.time.advance_to(T + 200)
        stand.fake.kline_duplicate_next()
        stand.fake.push_kline(_candle(PREV), confirm=True)
        await _settle()
        assert [item.candle.open_time_ms for item in stand.drained()] == [PREV]


# --- REST-резерв ---


@pytest.mark.asyncio
async def test_a_missing_confirm_is_closed_by_rest_after_the_connected_grace(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.add_candles([_candle(PREV)])
        stand.fake.kline_drop_next()
        stand.fake.push_kline(_candle(PREV), confirm=True)  # загублений confirm
        with capture_logs() as logs:
            await stand.time.advance_to(T + REST_FALLBACK_CONNECTED_MS - 1)
            assert stand.rest_calls() == []
            await stand.time.advance_to(T + REST_FALLBACK_CONNECTED_MS)
        assert stand.rest_calls() == [T + REST_FALLBACK_CONNECTED_MS]
        [closed] = stand.drained()
        assert (closed.candle, closed.source) == (_candle(PREV), CandleSource.REST)
        assert _events(logs, "kline_confirm_late")[0]["log_level"] == "warning"
        call = stand.fake.calls_to("fetch_candles")[0]
        assert call.args["start_ms"] == PREV
        assert call.args["end_ms"] == T


@pytest.mark.asyncio
async def test_a_late_confirm_after_rest_is_a_duplicate(fake_clock: FakeClock) -> None:
    """Тонкий ринок (T5.2 1/5: Testnet DOGEUSDT — `confirm` через 24 с): REST закрив свічку, пізній `confirm` —
    дубль."""
    async with _stand(fake_clock) as stand:
        stand.fake.add_candles([_candle(PREV)])
        await stand.time.advance_to(T + REST_FALLBACK_CONNECTED_MS)
        assert [item.source for item in stand.drained()] == [CandleSource.REST]
        with capture_logs() as logs:
            await stand.time.advance_to(T + 24_000)
            stand.fake.push_kline(_candle(PREV), confirm=True)
            await _settle()
        assert stand.drained() == []
        assert _events(logs, "candle_channel_mismatch") == []


@pytest.mark.asyncio
async def test_a_late_confirm_with_other_ohlcv_is_an_error_and_the_first_version_stays(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.add_candles([_candle(PREV)])
        await stand.time.advance_to(T + REST_FALLBACK_CONNECTED_MS)
        [first] = stand.drained()
        with capture_logs() as logs:
            stand.fake.push_kline(_candle(PREV, "60500"), confirm=True)
            await _settle()
        assert stand.drained() == []
        [mismatch] = _events(logs, "candle_channel_mismatch")
        assert mismatch["log_level"] == "error"
        assert (mismatch["first_source"], mismatch["late_source"]) == ("rest", "ws")
        assert first.candle == _candle(PREV)


@pytest.mark.asyncio
async def test_rest_after_a_ws_confirm_is_a_duplicate(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock, after_open_ms=PREV - 2 * H1_MS) as stand:
        # Пропущена t-2 змушує REST; WS тим часом закриває t-1 — REST-відповідь з t-1 не дублюється.
        stand.fake.add_candles([_candle(PREV)])
        await stand.time.advance_to(T + 100)
        stand.fake.push_kline(_candle(PREV), confirm=True)
        await stand.time.advance_to(T + H1_MS)
        assert [item.candle.open_time_ms for item in stand.drained()] == [PREV]


@pytest.mark.asyncio
async def test_without_a_stream_rest_closes_at_the_settle_margin(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock, connect=False) as stand:
        assert not stand.feed.connected
        stand.fake.add_candles([_candle(PREV)])
        await stand.time.advance_to(T + REST_FALLBACK_DISCONNECTED_MS - 1)
        assert stand.rest_calls() == []
        await stand.time.advance_to(T + REST_FALLBACK_DISCONNECTED_MS)
        assert stand.rest_calls() == [T + REST_FALLBACK_DISCONNECTED_MS]
        assert [item.source for item in stand.drained()] == [CandleSource.REST]


@pytest.mark.asyncio
async def test_a_drop_before_the_boundary_moves_rest_earlier(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.add_candles([_candle(PREV)])
        stand.fake.fail_next("subscribe_kline_stream", Fault.unavailable(), times=1_000)
        await stand.time.advance_to(T + 100)
        stand.fake.kline_disconnect()
        await stand.time.advance_to(T + REST_FALLBACK_DISCONNECTED_MS)
        assert stand.rest_calls() == [T + REST_FALLBACK_DISCONNECTED_MS]


@pytest.mark.asyncio
async def test_rest_without_the_candle_retries_with_backoff(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        first = T + REST_FALLBACK_CONNECTED_MS
        with capture_logs() as logs:
            await stand.time.advance_to(first + REST_RETRY_BASE_MS - 1)
        assert stand.rest_calls() == [first]
        assert stand.drained() == []
        assert _events(logs, "candle_rest_not_ready")
        await stand.time.advance_to(first + REST_RETRY_BASE_MS + 2 * REST_RETRY_BASE_MS - 1)
        assert stand.rest_calls() == [first, first + REST_RETRY_BASE_MS]
        stand.fake.add_candles([_candle(PREV)])
        await stand.time.advance_to(first + 3 * REST_RETRY_BASE_MS)
        assert stand.rest_calls() == [first, first + REST_RETRY_BASE_MS, first + 3 * REST_RETRY_BASE_MS]
        assert [item.candle.open_time_ms for item in stand.drained()] == [PREV]
        assert len(_events(logs, "kline_confirm_late")) == 1  # попередження — раз на свічку, не на повтор


@pytest.mark.asyncio
async def test_a_rest_failure_is_retried_not_fatal(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.add_candles([_candle(PREV)])
        stand.fake.fail_next("fetch_candles", Fault.unavailable())
        first = T + REST_FALLBACK_CONNECTED_MS
        with capture_logs() as logs:
            await stand.time.advance_to(first + REST_RETRY_BASE_MS)
        assert stand.rest_calls() == [first, first + REST_RETRY_BASE_MS]
        assert [item.candle.open_time_ms for item in stand.drained()] == [PREV]
        assert _events(logs, "candle_rest_failed")[0]["error_type"] == "ExchangeUnavailable"
        assert not stand.task.done()


@pytest.mark.asyncio
async def test_rest_catches_up_several_missed_candles_in_order(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock, after_open_ms=PREV - 3 * H1_MS, connect=False) as stand:
        stand.fake.add_candles([_candle(PREV - 2 * H1_MS), _candle(PREV), _candle(PREV - H1_MS)])
        await stand.time.advance_to(T + REST_FALLBACK_DISCONNECTED_MS)
        opens = [item.candle.open_time_ms for item in stand.drained()]
        assert opens == [PREV - 2 * H1_MS, PREV - H1_MS, PREV]


@pytest.mark.asyncio
async def test_a_skipped_candle_warns_and_the_feed_moves_on(fake_clock: FakeClock) -> None:
    """t-2 не дав ніхто, t-1 закрив WS: потік іде далі; дірку бачить і докачує цикл бота (b2 §5 крок 3)."""
    async with _stand(fake_clock, after_open_ms=PREV - 2 * H1_MS) as stand:
        with capture_logs() as logs:
            await stand.time.advance_to(T + 100)
            stand.fake.push_kline(_candle(PREV), confirm=True)
            await _settle()
        assert [item.candle.open_time_ms for item in stand.drained()] == [PREV]
        [skipped] = _events(logs, "candle_feed_skipped")
        assert (skipped["from_ms"], skipped["to_ms"]) == (PREV - H1_MS, PREV)
        stand.fake.add_candles([_candle(PREV - H1_MS)])
        await stand.time.advance_to(T + H1_MS - 1)
        assert stand.drained() == []  # старша за віддану свічка вже не віддається


# --- Реконект ---


@pytest.mark.asyncio
async def test_a_dropped_stream_reconnects_with_growing_jittered_backoff(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.fail_next("subscribe_kline_stream", Fault.unavailable(), times=2)
        stand.fake.kline_disconnect()
        await _settle()
        assert not stand.feed.connected
        reconnects = [ms for ms in stand.time.requests if ms in (1_000, 2_000, 4_000)]
        assert reconnects == [1_000]
        await stand.time.advance_to(now_ms() + 1_000 + 2_000 + 4_000)
        assert [ms for ms in stand.time.requests if ms in (1_000, 2_000, 4_000)] == [1_000, 2_000, 4_000]
        assert stand.feed.connected
        assert stand.fake.kline_subscribers(SYMBOL, TF) == 1
        assert len(stand.fake.calls_to("subscribe_kline_stream")) == 4


@pytest.mark.asyncio
async def test_a_long_lived_connection_starts_the_backoff_over(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.kline_disconnect()
        await stand.time.advance_to(now_ms() + 1_000)
        assert stand.feed.connected
        stand.fake.kline_disconnect()  # прожило 0 мс — серія триває
        await _settle()
        await stand.time.advance_to(now_ms() + 2_000)
        assert stand.feed.connected
        await stand.time.advance_to(now_ms() + RECONNECT_RESET_AFTER_MS)
        before = len(stand.time.requests)
        stand.fake.kline_disconnect()
        await _settle()
        assert 1_000 in stand.time.requests[before:]  # серію почато заново


@pytest.mark.asyncio
async def test_a_config_error_is_not_swallowed(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.fail_next("subscribe_kline_stream", Fault.config_error())
        stand.fake.kline_disconnect()
        await stand.time.advance_to(now_ms() + 1_000)
        with pytest.raises(AdapterConfigError):
            await asyncio.wait_for(stand.task, timeout=1)
        assert not stand.feed.connected


@pytest.mark.asyncio
async def test_a_rest_config_error_is_not_swallowed(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock, connect=False) as stand:
        stand.fake.fail_next("fetch_candles", Fault.config_error())
        await stand.time.advance_to(T + REST_FALLBACK_DISCONNECTED_MS)
        with pytest.raises(AdapterConfigError):
            await asyncio.wait_for(stand.task, timeout=1)


# --- open[t] ---


@pytest.mark.asyncio
async def test_open_comes_from_the_first_ws_update_of_t(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        await stand.time.advance_to(T + 200)
        stand.fake.push_kline(_candle(PREV), confirm=True)
        stand.fake.push_kline(_candle(T, "60100"), confirm=False)  # приходить разом із confirm t-1
        await _settle()
        assert await stand.feed.open_price(T, deadline_ms=T + 5_000) == Decimal("60090")
        assert stand.fake.calls_to("fetch_candle_open") == []


@pytest.mark.asyncio
async def test_open_waits_for_the_ws_update_while_connected(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        await stand.time.advance_to(T + 200)
        stand.fake.push_kline(_candle(PREV), confirm=True)
        pending = asyncio.ensure_future(stand.feed.open_price(T, deadline_ms=T + 5_000))
        await stand.time.advance_to(T + 300)
        assert not pending.done()
        stand.fake.push_kline(_candle(T, "60100"), confirm=False)
        assert await asyncio.wait_for(pending, timeout=1) == Decimal("60090")
        assert stand.fake.calls_to("fetch_candle_open") == []


@pytest.mark.asyncio
async def test_open_falls_back_to_rest_after_the_ws_grace(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.add_candles([_candle(T, "60100")])  # свічка t формується на біржі
        await stand.time.advance_to(T + 200)
        stand.fake.push_kline(_candle(PREV), confirm=True)
        stand.fake.kline_drop_next()
        stand.fake.push_kline(_candle(T, "60100"), confirm=False)  # перше оновлення t загублено
        pending = asyncio.ensure_future(stand.feed.open_price(T, deadline_ms=T + 5_000))
        await stand.time.advance_to(T + 200 + OPEN_WS_GRACE_MS)
        assert await asyncio.wait_for(pending, timeout=1) == Decimal("60090")
        assert [call.ts_ms for call in stand.fake.calls_to("fetch_candle_open")] == [T + 200 + OPEN_WS_GRACE_MS]


@pytest.mark.asyncio
async def test_open_goes_to_rest_at_once_when_rest_closed_t_minus_1(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        stand.fake.add_candles([_candle(PREV), _candle(T, "60100")])
        await stand.time.advance_to(T + REST_FALLBACK_CONNECTED_MS)
        assert [item.source for item in stand.drained()] == [CandleSource.REST]
        assert await stand.feed.open_price(T, deadline_ms=T + 5_000) == Decimal("60090")
        assert [call.ts_ms for call in stand.fake.calls_to("fetch_candle_open")] == [T + REST_FALLBACK_CONNECTED_MS]


@pytest.mark.asyncio
async def test_open_goes_to_rest_at_once_without_a_stream(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock, connect=False) as stand:
        stand.fake.add_candles([_candle(T, "60100")])
        await stand.time.advance_to(T + 300)
        assert await stand.feed.open_price(T, deadline_ms=T + 5_000) == Decimal("60090")
        assert [call.ts_ms for call in stand.fake.calls_to("fetch_candle_open")] == [T + 300]


@pytest.mark.asyncio
async def test_no_open_before_the_deadline_is_none_not_a_substitute(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock, connect=False) as stand:
        stand.fake.fail_next("fetch_candle_open", Fault.unavailable())
        await stand.time.advance_to(T + 300)
        pending = asyncio.ensure_future(stand.feed.open_price(T, deadline_ms=T + 2_000))
        with capture_logs() as logs:
            await stand.time.advance_to(T + 2_000)
            value = await asyncio.wait_for(pending, timeout=1)
        assert value is None
        times = [call.ts_ms for call in stand.fake.calls_to("fetch_candle_open")]
        assert times == [T + 300 + k * OPEN_REST_RETRY_MS for k in range(4)]  # 300, 800, 1300, 1800
        assert _events(logs, "candle_open_rest_failed")
        assert _events(logs, "candle_open_unavailable")[0]["log_level"] == "warning"


@pytest.mark.asyncio
async def test_a_different_open_from_another_channel_is_an_error_and_the_first_stays(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        await stand.time.advance_to(T + 200)
        stand.fake.push_kline(_candle(T, "60100"), confirm=False)
        with capture_logs() as logs:
            stand.fake.push_kline(_candle(T, "60300"), confirm=False)
            await _settle()
        assert await stand.feed.open_price(T, deadline_ms=T + 5_000) == Decimal("60090")
        [mismatch] = _events(logs, "kline_open_mismatch")
        assert (mismatch["first"], mismatch["late"]) == ("60090", "60290")


@pytest.mark.asyncio
async def test_open_price_validates_the_candle(fake_clock: FakeClock) -> None:
    async with _stand(fake_clock) as stand:
        with pytest.raises(ValueError, match="вирівняний"):
            await stand.feed.open_price(T + 1, deadline_ms=T + 5_000)
