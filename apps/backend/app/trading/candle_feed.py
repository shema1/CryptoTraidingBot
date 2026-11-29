"""Потік закритих свічок бота: WS — основний канал, REST — резерв (ТЗ §5.5, §6.3 п. 1; T5.2).

Один `CandleFeed` на бота (символ і таймфрейм бота, адаптер **режиму бота**: Demo і Live читають mainnet, Testnet —
testnet). Контракт — `docs/architecture/b2-bot.md` §5 «Звідки свічка» і §9.

**Закриття свічки** `[T - tf, T)`:
- WS: `confirm = true` — свічка закрита одразу, без очікування `CANDLE_SETTLE_MS` (OHLCV з `confirm` = REST, T5.2 1/5,
  `docs/bybit-assumptions.md` розділ 17; ціль ТЗ §5.5 — менше 1 с);
- REST-резерв: `confirm` не прийшов до `T + CANDLE_SETTLE_MS + KLINE_FINALITY_MARGIN_MS` (2000 мс) за локальним
  годинником, поки потік підключений, або до `T + CANDLE_SETTLE_MS` (1500 мс), поки потоку немає (обрив, тиша
  `ws_stale_s`, реконект). Раніше REST не питається: адаптер однаково не віддасть свічку раніше
  `T + KLINE_FINALITY_MARGIN_MS` за часом біржі, а годинник може розходитись із біржею до 1 с. На тонкому ринку
  `confirm` буває пізнім на десятки секунд — тоді свічку закриває REST, а пізній `confirm` відкидається як дубль.
  Немає свічки у відповіді або збій REST — повтор з backoff (`REST_RETRY_BASE_MS` … `REST_RETRY_MAX_MS`), доки свічку
  не закриє будь-який канал або не настане наступна межа (тоді запит бере всі ще не віддані свічки разом).
- **Дубль каналів — один раз.** Свічки віддаються строго за зростанням `open_time_ms`; свічка не новіша за останню
  віддану — дубль (WS двічі, WS після REST, REST після WS). Дубль з іншими OHLCV — `candle_channel_mismatch` (error):
  перша віддана версія лишається, бо запис у БД — `ON CONFLICT DO NOTHING`.
- **Пропуск не заповнюється.** Якщо канал віддав свічку `t-1`, а `t-2` не віддав ніхто (WS загубив `confirm`, а
  REST ще не встиг), потік іде далі з попередженням `candle_feed_skipped`: цілісність вікна, `DATA_GAP` і докачування
  інтервалу дірки — справа циклу бота (b2 §5 крок 3), не потоку.

**`open[t]`** (`open_price`) — з першого WS-оновлення свічки `t` (воно приходить разом із `confirm` `t-1`); резерв —
REST `fetch_candle_open`: одразу, якщо потоку немає або `t-1` закрив REST, інакше після `OPEN_WS_GRACE_MS` без
WS-оновлення. Чекати не довше `deadline_ms`, який задає цикл (не пізніше `open + max_signal_age_ms`); не дочекались —
`None` і входу немає. Підставляти `close[t-1]` чи котирування не можна (b2 §5 крок 7). Різний `open` двох джерел —
`kline_open_mismatch` (error), береться перший.

**Реконект** — з backoff і jitter (`RECONNECT_BASE_MS` … `RECONNECT_MAX_MS`, рівномірно в `[d/2, d]`); з'єднання,
що прожило `RECONNECT_RESET_AFTER_MS` після підтвердження підписки, починає серію заново. `AdapterConfigError` (і будь-
який не-`ExchangeError`) не ковтається: `run()` падає, задача бота під наглядом акаунта стає `ERROR` (b2 §4).

Свічка в потоці лише закрита й лише свого символу й таймфрейму; що з нею робити (буфер, запис у БД, сигнал) —
цикл бота.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Final, Protocol

from app.core.clock import monotonic_ms, now_ms
from app.core.logging import get_logger
from app.data.gaps import CANDLE_SETTLE_MS
from app.exchange.bybit import KLINE_FINALITY_MARGIN_MS
from app.exchange.errors import AdapterConfigError, ExchangeError
from app.exchange.types import Candle, KlineStreamConnected, KlineStreamEvent, KlineUpdate, Timeframe

__all__ = [
    "OPEN_REST_RETRY_MS",
    "OPEN_WS_GRACE_MS",
    "RECONNECT_BASE_MS",
    "RECONNECT_MAX_MS",
    "RECONNECT_RESET_AFTER_MS",
    "REST_CATCHUP_BARS",
    "REST_FALLBACK_CONNECTED_MS",
    "REST_FALLBACK_DISCONNECTED_MS",
    "REST_RETRY_BASE_MS",
    "REST_RETRY_MAX_MS",
    "CandleFeed",
    "CandleSource",
    "ClosedCandle",
    "KlineSource",
    "reconnect_delay_bounds",
]

_LOG = get_logger(__name__)

# REST-резерв після межі свічки (локальний годинник): з живим потоком WS ще має шанс прислати `confirm`.
REST_FALLBACK_CONNECTED_MS: Final = CANDLE_SETTLE_MS + KLINE_FINALITY_MARGIN_MS
# Без потоку — щойно свічка гарантовано остаточна за часом біржі (запас 500 мс + розбіжність годинника до 1 с).
REST_FALLBACK_DISCONNECTED_MS: Final = CANDLE_SETTLE_MS
REST_RETRY_BASE_MS: Final = 1_000
REST_RETRY_MAX_MS: Final = 30_000
# Скільки свічок назад бере один REST-запит резерву. Довший простій добирає відновлення буфера (b2 §5 крок 6).
REST_CATCHUP_BARS: Final = 1_000
RECONNECT_BASE_MS: Final = 1_000
RECONNECT_MAX_MS: Final = 60_000
RECONNECT_RESET_AFTER_MS: Final = 60_000
# Перше оновлення `t` приходить разом із `confirm` `t-1`; якщо його досі немає — REST після цієї паузи.
OPEN_WS_GRACE_MS: Final = 500
OPEN_REST_RETRY_MS: Final = 500
# Скільки останніх свічок пам'ятати для звірки дублів і `open`.
_RECENT_BARS: Final = 16

SleepMs = Callable[[int], Awaitable[None]]
Jitter = Callable[[int, int], int]


class CandleSource(StrEnum):
    WS = "ws"
    REST = "rest"


@dataclass(frozen=True, slots=True)
class ClosedCandle:
    """Закрита свічка й канал, що закрив її першим. `received_at_ms` — локальний час, коли її віддав потік."""

    candle: Candle
    source: CandleSource
    received_at_ms: int


class KlineSource(Protocol):
    """Частина `ExchangeAdapter`, потрібна потоку свічок (адаптер режиму бота)."""

    def subscribe_kline_stream(
        self, *, symbol: str, timeframe: Timeframe
    ) -> AsyncGenerator[KlineStreamEvent, None]: ...

    async def fetch_candles(
        self,
        *,
        symbol: str,
        timeframe: Timeframe,
        start_ms: int,
        end_ms: int | None = None,
        limit: int | None = None,
    ) -> list[Candle]: ...

    async def fetch_candle_open(self, *, symbol: str, timeframe: Timeframe, open_time_ms: int) -> Decimal | None: ...


def reconnect_delay_bounds(failures: int) -> tuple[int, int]:
    """Межі паузи перед `failures`-м поспіль реконектом (≥ 1): `[d/2, d]`, `d = min(MAX, BASE · 2^(n-1))`."""
    if type(failures) is not int or failures < 1:
        raise ValueError("failures має бути int ≥ 1")
    ceiling = min(RECONNECT_MAX_MS, RECONNECT_BASE_MS * 2 ** min(failures - 1, 16))
    return ceiling // 2, ceiling


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


def _system_jitter() -> Jitter:
    rng = random.Random()  # noqa: S311 — jitter паузи реконекту, не секрет і не ключ
    return rng.randint


class CandleFeed:
    """Закриті свічки одного символу й таймфрейму. `run()` — задача потоку; `next_closed()` / `open_price()` — цикл.

    `after_open_ms` — `open_time_ms` останньої свічки, яку цикл уже має (з буфера); віддаються лише новіші.
    """

    def __init__(
        self,
        source: KlineSource,
        *,
        symbol: str,
        timeframe: Timeframe,
        after_open_ms: int,
        sleep: SleepMs | None = None,
        jitter: Jitter | None = None,
        bot_id: str | None = None,
    ) -> None:
        if type(timeframe) is not Timeframe:
            raise TypeError("timeframe має бути Timeframe")
        if type(after_open_ms) is not int or after_open_ms < 0 or after_open_ms % timeframe.duration_ms != 0:
            raise ValueError("after_open_ms має бути int мс ≥ 0, вирівняний за таймфреймом")
        self._source = source
        self._symbol = symbol
        self._timeframe = timeframe
        self._tf = timeframe.duration_ms
        self._last_open = after_open_ms
        self._sleep = sleep if sleep is not None else _sleep_ms
        self._jitter = jitter if jitter is not None else _system_jitter()
        self._log = _LOG.bind(symbol=symbol, timeframe=timeframe.value, bot_id=bot_id)
        self._queue: asyncio.Queue[ClosedCandle] = asyncio.Queue()
        self._connected = False
        self._changed = asyncio.Event()
        # Віддані свічки (для звірки дублів), їхні канали, `open` свічок (з WS чи REST) і джерело `open`.
        self._emitted: dict[int, ClosedCandle] = {}
        self._opens: dict[int, tuple[Decimal, CandleSource]] = {}
        self._running = False

    @property
    def connected(self) -> bool:
        """Чи підтверджена підписка WS зараз."""
        return self._connected

    @property
    def last_open_ms(self) -> int:
        """`open_time_ms` останньої відданої свічки (або `after_open_ms`, поки нічого не віддано)."""
        return self._last_open

    async def next_closed(self) -> ClosedCandle:
        """Наступна закрита свічка, строго новіша за попередню. Чекає, доки її закриє WS або REST."""
        return await self._queue.get()

    async def run(self) -> None:
        """WS із реконектом і REST-резерв, доки задачу не скасують. Падіння одного — падіння обох (виняток далі)."""
        if self._running:
            raise RuntimeError("CandleFeed.run уже виконується")
        self._running = True
        tasks = [
            asyncio.create_task(self._ws_loop(), name=f"candle-feed-ws-{self._symbol}"),
            asyncio.create_task(self._rest_loop(), name=f"candle-feed-rest-{self._symbol}"),
        ]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            for task in done:
                task.result()  # виняток задачі — далі; нормального завершення циклів немає
            raise RuntimeError("цикл потоку свічок завершився без винятку")
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._connected = False
            self._running = False

    async def open_price(self, open_time_ms: int, *, deadline_ms: int) -> Decimal | None:
        """`open` свічки `open_time_ms` (свічки входу `t`) або `None`, якщо до `deadline_ms` його не дав жоден канал."""
        if type(open_time_ms) is not int or open_time_ms < 0 or open_time_ms % self._tf != 0:
            raise ValueError("open_time_ms має бути int мс, вирівняний за таймфреймом")
        if type(deadline_ms) is not int:
            raise TypeError("deadline_ms має бути int мс")
        previous = self._emitted.get(open_time_ms - self._tf)
        rest_now = not self._connected or (previous is not None and previous.source is CandleSource.REST)
        rest_at = now_ms() if rest_now else now_ms() + OPEN_WS_GRACE_MS
        while True:
            changed = self._changed
            known = self._opens.get(open_time_ms)
            if known is not None:
                return known[0]
            current = now_ms()
            if current >= deadline_ms:
                self._log.warning("candle_open_unavailable", open_time_ms=open_time_ms, deadline_ms=deadline_ms)
                return None
            if current >= rest_at:
                value = await self._rest_open(open_time_ms)
                if value is not None:
                    self._record_open(open_time_ms, value, CandleSource.REST)
                    return self._opens[open_time_ms][0]
                rest_at = now_ms() + OPEN_REST_RETRY_MS
                continue
            await self._wait(changed, min(deadline_ms, rest_at))

    # --- WS ---

    async def _ws_loop(self) -> None:
        failures = 0
        while True:
            confirmed_mono: int | None = None
            try:
                async with contextlib.aclosing(
                    self._source.subscribe_kline_stream(symbol=self._symbol, timeframe=self._timeframe)
                ) as events:
                    async for event in events:
                        if isinstance(event, KlineStreamConnected):
                            confirmed_mono = monotonic_ms()
                            self._set_connected(True)
                            self._log.info("kline_stream_connected", connected_at_ms=event.connected_at_ms)
                        else:
                            self._on_update(event)
                self._log.warning("kline_stream_ended")
            except AdapterConfigError:
                raise
            except ExchangeError as exc:
                self._log.warning("kline_stream_lost", error_type=type(exc).__name__, error=str(exc)[:200])
            finally:
                self._set_connected(False)
            if confirmed_mono is not None and monotonic_ms() - confirmed_mono >= RECONNECT_RESET_AFTER_MS:
                failures = 0
            failures += 1
            low, high = reconnect_delay_bounds(failures)
            delay = self._jitter(low, high)
            self._log.info("kline_stream_reconnect_wait", delay_ms=delay, failures=failures)
            await self._sleep(delay)

    def _on_update(self, update: KlineUpdate) -> None:
        if update.symbol != self._symbol or update.timeframe is not self._timeframe:
            self._log.error("kline_update_foreign", update_symbol=update.symbol, update_tf=update.timeframe.value)
            return
        self._record_open(update.open_time_ms, update.open, CandleSource.WS)
        if update.confirm:
            self._emit(update.candle(), CandleSource.WS)
        self._notify()

    # --- REST ---

    async def _rest_loop(self) -> None:
        retry_close: int | None = None
        retry_at = 0
        retry_ms = REST_RETRY_BASE_MS
        while True:
            changed = self._changed
            current = now_ms()
            boundary = (current // self._tf) * self._tf
            delay = REST_FALLBACK_CONNECTED_MS if self._connected else REST_FALLBACK_DISCONNECTED_MS
            if boundary - self._tf <= self._last_open:
                retry_close = None
                wake = boundary + self._tf + delay
            else:
                if retry_close != boundary:
                    retry_close, retry_at, retry_ms = boundary, 0, REST_RETRY_BASE_MS
                when = max(boundary + delay, retry_at)
                if current >= when:
                    await self._rest_close(boundary, first_attempt=retry_at == 0)
                    if self._last_open < boundary - self._tf:
                        retry_at = now_ms() + retry_ms
                        retry_ms = min(retry_ms * 2, REST_RETRY_MAX_MS)
                    continue
                wake = when
            await self._wait(changed, wake)

    async def _rest_close(self, boundary: int, *, first_attempt: bool) -> None:
        start = max(self._last_open + self._tf, boundary - REST_CATCHUP_BARS * self._tf)
        if self._connected and first_attempt:
            self._log.warning("kline_confirm_late", open_time_ms=boundary - self._tf, late_ms=now_ms() - boundary)
        try:
            candles = await self._source.fetch_candles(
                symbol=self._symbol, timeframe=self._timeframe, start_ms=start, end_ms=boundary
            )
        except AdapterConfigError:
            raise
        except ExchangeError as exc:
            self._log.warning("candle_rest_failed", open_time_ms=boundary - self._tf, error_type=type(exc).__name__)
            return
        for candle in sorted(candles, key=lambda item: item.open_time_ms):
            if candle.symbol != self._symbol or candle.timeframe is not self._timeframe:
                self._log.error("candle_rest_foreign", candle_symbol=candle.symbol)
                continue
            self._emit(candle, CandleSource.REST)
        if self._last_open < boundary - self._tf:
            self._log.info("candle_rest_not_ready", open_time_ms=boundary - self._tf)
        self._notify()

    async def _rest_open(self, open_time_ms: int) -> Decimal | None:
        try:
            return await self._source.fetch_candle_open(
                symbol=self._symbol, timeframe=self._timeframe, open_time_ms=open_time_ms
            )
        except AdapterConfigError:
            raise
        except ExchangeError as exc:
            self._log.warning("candle_open_rest_failed", open_time_ms=open_time_ms, error_type=type(exc).__name__)
            return None

    # --- спільне ---

    def _emit(self, candle: Candle, source: CandleSource) -> None:
        open_ms = candle.open_time_ms
        if open_ms <= self._last_open:
            first = self._emitted.get(open_ms)
            if first is not None and first.candle != candle:
                self._log.error(
                    "candle_channel_mismatch",
                    open_time_ms=open_ms,
                    first_source=first.source.value,
                    first=_ohlcv(first.candle),
                    late_source=source.value,
                    late=_ohlcv(candle),
                )
            return
        if open_ms > self._last_open + self._tf:
            self._log.warning(
                "candle_feed_skipped", from_ms=self._last_open + self._tf, to_ms=open_ms, source=source.value
            )
        closed = ClosedCandle(candle=candle, source=source, received_at_ms=now_ms())
        self._last_open = open_ms
        self._emitted[open_ms] = closed
        self._record_open(open_ms, candle.open, source)
        self._prune()
        self._queue.put_nowait(closed)
        self._log.info(
            "candle_closed", open_time_ms=open_ms, source=source.value, late_ms=now_ms() - candle.close_time_ms
        )

    def _record_open(self, open_ms: int, value: Decimal, source: CandleSource) -> None:
        if open_ms <= self._last_open - _RECENT_BARS * self._tf:
            return
        known = self._opens.get(open_ms)
        if known is None:
            self._opens[open_ms] = (value, source)
        elif known[0] != value:
            self._log.error(
                "kline_open_mismatch",
                open_time_ms=open_ms,
                first=str(known[0]),
                first_source=known[1].value,
                late=str(value),
                late_source=source.value,
            )

    def _prune(self) -> None:
        floor = self._last_open - _RECENT_BARS * self._tf
        for store in (self._emitted, self._opens):
            for key in [key for key in store if key <= floor]:
                del store[key]

    def _set_connected(self, value: bool) -> None:
        if self._connected is not value:
            self._connected = value
            self._notify()

    def _notify(self) -> None:
        """Розбудити очікування (REST-резерв, `open_price`): стан потоку змінився."""
        previous = self._changed
        self._changed = asyncio.Event()
        previous.set()

    async def _wait(self, event: asyncio.Event, until_ms: int) -> None:
        """Чекати подію або локальний час `until_ms`, що настане раніше."""
        delay = until_ms - now_ms()
        if event.is_set() or delay <= 0:
            return
        sleeper = asyncio.ensure_future(self._sleep(delay))
        waiter = asyncio.ensure_future(event.wait())
        try:
            await asyncio.wait({sleeper, waiter}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleeper, waiter):
                task.cancel()
            await asyncio.gather(sleeper, waiter, return_exceptions=True)


def _ohlcv(candle: Candle) -> dict[str, str]:
    return {
        "open": str(candle.open),
        "high": str(candle.high),
        "low": str(candle.low),
        "close": str(candle.close),
        "volume": str(candle.volume),
    }
