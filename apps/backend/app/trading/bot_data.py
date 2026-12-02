"""Дані бота: буфер фіч, запис закритої свічки, цілісність вікна, `DATA_GAP` (T5.2 3/5).

Контракт — `docs/architecture/b2-bot.md` §5 кроки 1, 3–6 і абзац «Чиї ціни» (рішення 0044). Один `BotMarketData`
на бота; його кличе цикл бота (частина 4/5) після кожної закритої свічки з `CandleFeed`.

**Чиї ціни.** Ринок бота визначає публічний хост його режиму (`PUBLIC_HOSTS`), не назва режиму:
- mainnet (Demo, Live) — свічки й прогалини в спільних таблицях (`candles`, `data_gaps`), деривативи — з колектора
  (`open_interest`, `premium_index`, `long_short_ratio`, `liquidations_hourly`), funding — з `MarketDataSync`;
- testnet — **нічого не пише в БД** і не читає рядки mainnet: буфер у пам'яті процесу, свічки, funding і години
  деривативів — лише з REST testnet-хоста. Ліквідацій REST не віддає (ТЗ §4.4), тож Testnet-бот із моделлю на
  ліквідаціях не стартує (`mode_data_refusal`, рішення власника 2026-11-29, рішення 0044).

**Порядок свічки `t-1`** (`on_closed`): свічка → буфер; Demo/Live — фоновий запис `store_candles`
(`ON CONFLICT DO NOTHING`), не чекаючи інференсу; далі `check(T)`, `T = open(t-1) + 1h` — час рішення:
1. фонові записи старших свічок (до `t-2` включно) дочекатися; запис `t-1` іде паралельно;
2. дочитати в буфер години деривативів і funding (Demo/Live — з БД разом із відкритими прогалинами вікна; Testnet —
   з REST лише відсутні години `derivative_window`);
3. цілісність — усі умови разом (b2 §5 кроки 3, 4):
   - сітка свічок буфера `[T − FEATURE_LOOKBACK_BARS·1h, T)` без дірок, тобто й свічка `t-1` у буфері;
   - Demo/Live: у БД свічки вікна до `t-2` (остання, записана до цієї події) і немає відкритого рядка `data_gaps`
     свічок у вікні; `has_open_gap` = `False` означає лише «відкритого рядка немає», тому дірку сітки міряє ще й буфер
     і БД;
   - для кожного джерела моделі — години `derivative_window(source, T)` у буфері й (Demo/Live) без відкритого рядка
     прогалини; funding — подія в `[T − FUNDING_MAX_STALE_MS, T)`;
   - рядок `FeatureBuffer.latest()` саме для `T` (`entry_open_time_ms == T`) і валідний;
4. щось не так — причина `DATA_GAP` (`bot_status.add_pause_reason`, своя транзакція), warning `bot_data_gap`,
   докачування **інтервалу дірки** свічок (`backfill_candle_range`: курсор `max(час)` внутрішню дірку не закриває;
   Testnet — у буфер, не в `candles`) і funding, повторна перевірка. Інференсу цієї свічки немає (`row = None`), навіть
   якщо докачування встигло. Вікно знову ціле — причину зняти (`remove_pause_reason`) за будь-якого статусу.
   Години деривативів Demo/Live бот сам не докачує: їх пише колектор, а вікно дериватива коротке (до
   `OI_CHANGE_BARS + 1` годин) і саме виходить за дірку.

Перевірка йде за будь-якого статусу бота (`PAUSED` з `DATA_GAP` інакше ніколи не зняв би причину). Статус бота
модуль пише лише через `app/trading/bot_status.py`, окремою транзакцією.

**Відновлення** (`restore`, старт задачі бота): Demo/Live — хвіст простою з REST у `candles` (`backfill_candle_range`
від останньої свічки БД, не раніше початку вікна), потім вікно з БД; Testnet — вікно з REST testnet-хоста.
Повертає `open_time_ms` останньої свічки буфера: від неї `CandleFeed(after_open_ms=)` віддає новіші.

Ціни в буфері — float: межа ML. ATR(t-1) і `open[t]` торговий шар бере як `Decimal` (частина 4/5).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any, Final, Protocol

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import CLOCK_DRIFT_LIMIT_MS, now_ms
from app.core.logging import get_logger
from app.data.backfill import (
    EXCHANGE,
    MarketDataSource,
    backfill_candle_range,
    backfill_symbol,
    candles_closed_at,
    forming_open_ms,
    funding_known_at,
    store_candles,
)
from app.data.derivatives import DerivativesSource
from app.data.gaps import CANDLE_SOURCE, GapRange, find_gaps
from app.data.models import Candle as StoredCandle
from app.data.models import FundingRate as StoredFunding
from app.data.models import LiquidationsHourly as StoredLiquidations
from app.data.models import LongShortRatio as StoredLongShort
from app.data.models import OpenInterest as StoredOpenInterest
from app.data.models import PremiumIndex as StoredPremium
from app.exchange.bybit import PUBLIC_HOSTS, ExchangeMode
from app.exchange.errors import ExchangeError
from app.exchange.rate_limit import BybitHost
from app.exchange.types import Candle, Timeframe
from app.ml.features import (
    FEATURE_GAP_SOURCES,
    FEATURE_LOOKBACK_MS,
    HOUR_MS,
    SOURCE_FUNDING,
    SOURCE_LIQUIDATIONS,
    SOURCE_LONG_SHORT,
    SOURCE_OPEN_INTEREST,
    SOURCE_PREMIUM,
    CandleBar,
    FeatureBuffer,
    FeatureRows,
    LiquidationBar,
    LongShortPoint,
    SymbolData,
    TimedValue,
    derivative_window,
    load_feature_gaps,
    sources_from_columns,
)
from app.ml.trade_sim import SimCandle
from app.trading.bot_status import add_pause_reason, remove_pause_reason

__all__ = [
    "BOT_TIMEFRAME",
    "CANDLE_PAGE",
    "DATA_GAP_REASON",
    "BotDataSource",
    "BotMarketData",
    "GapKind",
    "WindowCheck",
    "WindowGap",
    "buffer_gaps",
    "mode_data_refusal",
    "model_data_sources",
    "stores_candles",
]

_LOG = get_logger(__name__)

DATA_GAP_REASON: Final = "DATA_GAP"
# Фічі, модель і детектор прогалин — лише 1h (артефакт пише `timeframe = "1h"`; 4h — лише дослідження, рішення 0025).
BOT_TIMEFRAME: Final = Timeframe.H1
# Сторінка REST kline (Bybit — до 1000). Вікно фіч — 1300 свічок, тобто дві сторінки.
CANDLE_PAGE: Final = 1000
_HOURLY_SOURCES: Final = (SOURCE_OPEN_INTEREST, SOURCE_PREMIUM, SOURCE_LONG_SHORT, SOURCE_LIQUIDATIONS)


class BotDataSource(MarketDataSource, DerivativesSource, Protocol):
    """Публічні дані режиму бота: свічки, funding і години деривативів. `BybitAdapter` цей протокол задовольняє."""


class GapKind(StrEnum):
    """Чому вікно фіч неціле. `source` у `WindowGap` — джерело даних (`candles`, `open_interest`, …, `funding`)."""

    # Дірка сітки свічок у буфері (зокрема немає `t-1`).
    CANDLES = "candles"
    # Demo/Live: у БД немає свічок вікна до `t-2`.
    STORED_CANDLES = "stored_candles"
    # Demo/Live: відкритий рядок `data_gaps` перетинає вікно джерела.
    OPEN_GAP = "open_gap"
    # Немає години дериватива з `derivative_window`.
    DERIVATIVE = "derivative"
    # Немає ставки funding у `[T − FUNDING_MAX_STALE_MS, T)`.
    FUNDING = "funding"
    # Рядок фіч не для `T` або невалідний, хоча дані на місці.
    ROW = "row"


@dataclass(frozen=True, slots=True)
class WindowGap:
    kind: GapKind
    source: str
    ranges: tuple[GapRange, ...] = ()

    def payload(self) -> dict[str, Any]:
        return {"kind": self.kind.value, "source": self.source, "ranges": [[r.from_ms, r.to_ms] for r in self.ranges]}


@dataclass(frozen=True, slots=True)
class WindowCheck:
    """Підсумок перевірки вікна для часу рішення `decision_ms` (`T`, відкриття свічки `t`).

    `row` — рядок фіч рівно для `T` і лише коли вікно ціле. `None` — інференсу цієї свічки немає.
    """

    decision_ms: int
    gaps: tuple[WindowGap, ...]
    row: FeatureRows | None

    @property
    def whole(self) -> bool:
        return not self.gaps and self.row is not None


def stores_candles(mode: ExchangeMode) -> bool:
    """Чи ринок режиму — mainnet, який живе в спільних таблицях даних (рішення 0044). Testnet — ні."""
    return PUBLIC_HOSTS[mode] is BybitHost.MAINNET


def model_data_sources(metadata: Mapping[str, Any]) -> frozenset[str]:
    """Джерела деривативів, які читає модель: з колонок рецепта артефакту. `rule_only` фіч не читає — жодного.

    Зіпсовані колонки — `ValueError` (модель із невідтворюваним набором не торгує).
    """
    if metadata.get("label_type") == "rule_only":
        return frozenset()
    recipe = metadata.get("recipe")
    columns = recipe.get("feature_columns") if isinstance(recipe, Mapping) else None
    if not isinstance(columns, list) or not all(type(name) is str for name in columns):
        raise ValueError("у метаданих моделі немає recipe.feature_columns")
    return sources_from_columns(columns)


def mode_data_refusal(mode: ExchangeMode, sources: Collection[str]) -> str | None:
    """Код відмови старту, якщо ринок режиму не дає історії джерела моделі. Інакше `None`.

    Ліквідації є лише потоком уперед (ТЗ §4.4), а колектор слухає тільки mainnet: бот поза mainnet із моделлю на
    ліквідаціях не мав би вікна `LIQ_BARS` годин ніколи (рішення власника 2026-11-29, рішення 0044).
    """
    if not stores_candles(mode) and SOURCE_LIQUIDATIONS in sources:
        return "liquidations_unavailable_for_mode"
    return None


def buffer_gaps(data: SymbolData, *, decision_ms: int, sources: Collection[str]) -> tuple[WindowGap, ...]:
    """Дірки вікна фіч у даних буфера для рядка `T = decision_ms`: сітка свічок і години джерел моделі."""
    window_start = decision_ms - FEATURE_LOOKBACK_MS
    gaps: list[WindowGap] = []
    candle_holes = find_gaps(
        (bar.open_time_ms for bar in data.candles), start_ms=window_start, end_ms=decision_ms, step_ms=HOUR_MS
    )
    if candle_holes:
        gaps.append(WindowGap(GapKind.CANDLES, CANDLE_SOURCE, candle_holes))
    series: dict[str, Iterable[int]] = {
        SOURCE_OPEN_INTEREST: (point.ts_ms for point in data.open_interest),
        SOURCE_PREMIUM: (point.ts_ms for point in data.premium),
        SOURCE_LONG_SHORT: (point.ts_ms for point in data.long_short),
        SOURCE_LIQUIDATIONS: (point.ts_ms for point in data.liquidations),
    }
    for source in _HOURLY_SOURCES:
        if source not in sources:
            continue
        start, end = derivative_window(source, decision_ms)
        holes = find_gaps(series[source], start_ms=start, end_ms=end, step_ms=HOUR_MS)
        if holes:
            gaps.append(WindowGap(GapKind.DERIVATIVE, source, holes))
    if SOURCE_FUNDING in sources:
        start, end = derivative_window(SOURCE_FUNDING, decision_ms)
        if not any(start <= point.ts_ms < end for point in data.funding):
            gaps.append(WindowGap(GapKind.FUNDING, SOURCE_FUNDING, (GapRange(start, end),)))
    return tuple(gaps)


class BotMarketData:
    """Буфер фіч одного бота і цілісність його вікна. Див. docstring модуля."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        source: BotDataSource,
        *,
        bot_id: uuid.UUID,
        symbol: str,
        mode: ExchangeMode,
        timeframe: Timeframe,
        sources: Collection[str],
    ) -> None:
        if not isinstance(bot_id, uuid.UUID):
            raise TypeError("bot_id має бути UUID")
        if timeframe is not BOT_TIMEFRAME:
            raise ValueError("бот торгує лише 1h: фічі, модель і детектор прогалин — 1h")
        enabled = frozenset(sources)
        refusal = mode_data_refusal(mode, enabled)
        if refusal is not None:
            raise ValueError(f"дані моделі недоступні для режиму {mode.value}: {refusal}")
        self.buffer = FeatureBuffer(symbol, enabled_sources=enabled)
        # Свічка, що випала з вікна буфера на останній події (`T − FEATURE_LOOKBACK_BARS − 1` год): правилу треба на
        # одну закриту свічку більше, ніж фічам (`entry_series`).
        self._evicted: CandleBar | None = None
        # Кеш перетворення свічок буфера в `SimCandle` (Decimal) за `open_time_ms`.
        self._sim: dict[int, tuple[CandleBar, SimCandle]] = {}
        self._sessions = sessions
        self._bot_id = bot_id
        self._symbol = symbol
        self._sources = enabled
        self._log = _LOG.bind(bot_id=str(bot_id), symbol=symbol, mode=mode.value)
        self._store: _Store = (
            _StoredMarket(sessions, source, symbol=symbol, sources=enabled, log=self._log)
            if stores_candles(mode)
            else _MemoryMarket(source, symbol=symbol, sources=enabled, log=self._log)
        )

    async def restore(self) -> int:
        """Наповнити буфер вікном до свічки, що формується. Повертає `open_time_ms` останньої свічки буфера."""
        end = forming_open_ms(now_ms())
        await self._store.restore(self.buffer, end_ms=end)
        newest = self.buffer.newest_candle_ms
        return end - HOUR_MS if newest is None else newest

    async def on_closed(self, candle: Candle) -> WindowCheck:
        """Закрита свічка `t-1` з потоку: буфер, запис (Demo/Live), перевірка вікна для `T = open(t-1) + 1h`."""
        if candle.symbol != self._symbol or candle.timeframe is not BOT_TIMEFRAME:
            raise ValueError("свічка не символу або не таймфрейму бота")
        if candle.close_time_ms > now_ms() + CLOCK_DRIFT_LIMIT_MS:
            # Закриття підтвердила біржа; локальний годинник може відставати від неї до межі розбіжності.
            raise ValueError("свічка ще не закрита: кінець пізніше за локальний годинник з допуском розбіжності")
        # Свічка `t-1 − FEATURE_LOOKBACK_BARS` зараз випаде з вікна буфера; правило її ще читає (`entry_series`).
        self._evicted = self.buffer.candle(candle.open_time_ms - FEATURE_LOOKBACK_MS)
        self.buffer.upsert_candle(_bar(candle))
        self._store.persist(candle)
        return await self.check(candle.close_time_ms)

    async def check(self, decision_ms: int) -> WindowCheck:
        """Цілісність вікна для `T`; ставить і знімає `DATA_GAP`. `row` — лише коли вікно ціле."""
        if type(decision_ms) is not int or decision_ms % HOUR_MS != 0 or decision_ms < FEATURE_LOOKBACK_MS:
            raise ValueError("decision_ms має бути відкриттям години, не раніше за вікно фіч")
        await self._store.settle(before_ms=decision_ms - HOUR_MS)
        await self._store.refresh(self.buffer, decision_ms)
        gaps, row = await self._evaluate(decision_ms)
        if not gaps and row is not None:
            await self._clear_data_gap(decision_ms)
            return WindowCheck(decision_ms, (), row)
        await self._set_data_gap(decision_ms, gaps)
        await self._store.backfill(self.buffer, gaps, decision_ms)
        await self._store.refresh(self.buffer, decision_ms)
        after, again = await self._evaluate(decision_ms)
        if not after and again is not None:
            await self._clear_data_gap(decision_ms)
        else:
            self._log.warning("bot_data_gap_persists", decision_ms=decision_ms, gaps=[gap.payload() for gap in after])
        # Інференсу цієї свічки немає, навіть якщо докачування встигло (b2 §5 крок 3).
        return WindowCheck(decision_ms, gaps, None)

    def entry_series(self, decision_ms: int, entry_open: Decimal) -> tuple[SimCandle, ...]:
        """Ряд для первинного правила й ATR(t-1) на відкритті `T = decision_ms` (b2 §5 крок 7).

        Закриті свічки буфера до `T` у Decimal (`SimCandle`, як у дослідженні), попереду — свічка, що випала з вікна
        на останній події, якщо вона саме `T − (FEATURE_LOOKBACK_BARS + 1)·1h`. Останньою — **копія** свічки входу
        `t`: усі ціни дорівнюють `entry_open` (свічка ще не закрита; правило її OHLC не читає). Копія не потрапляє в
        буфер, у фічі й у БД.

        Ціни буфера — float з Decimal біржі/БД; `Decimal(repr(float))` повертає те саме число (ціни Bybit мають
        не більше 15 значущих цифр), а EMA правила й так рахується на `float(close)` — тож ряд дорівнює ряду
        дослідження з БД (parity-тест `tests/trading/test_bot_loop.py`). Перевірки цілісності тут немає: ряд
        береться лише після цілого вікна (`WindowCheck.row`); дірку правило й ATR самі бачать як «немає сигналу».
        """
        if type(decision_ms) is not int or decision_ms % HOUR_MS != 0:
            raise ValueError("decision_ms має бути відкриттям години")
        if type(entry_open) is not Decimal or not entry_open.is_finite() or entry_open <= 0:
            raise ValueError("entry_open має бути додатний Decimal")
        bars = [bar for bar in self.buffer.snapshot().candles if bar.open_time_ms < decision_ms]
        evicted = self._evicted
        if (
            evicted is not None
            and evicted.open_time_ms == decision_ms - FEATURE_LOOKBACK_MS - HOUR_MS
            and (not bars or bars[0].open_time_ms > evicted.open_time_ms)
        ):
            bars.insert(0, evicted)
        series = [self._sim_candle(bar) for bar in bars]
        self._sim = {bar.open_time_ms: self._sim[bar.open_time_ms] for bar in bars}
        series.append(
            SimCandle(open_time_ms=decision_ms, open=entry_open, high=entry_open, low=entry_open, close=entry_open)
        )
        return tuple(series)

    def candle_open(self, open_time_ms: int) -> Decimal | None:
        """`open` закритої свічки буфера з цим `open_time_ms` (Decimal, як `entry_series`) або `None`, якщо її в буфері
        немає. Опорна ціна slippage time-stop-виходу (T5.3 3/3): на Testnet свічки в БД не пишуться (рішення 0044)."""
        bar = self.buffer.candle(open_time_ms)
        return None if bar is None else _decimal(bar.open)

    def _sim_candle(self, bar: CandleBar) -> SimCandle:
        cached = self._sim.get(bar.open_time_ms)
        if cached is not None and cached[0] == bar:
            return cached[1]
        sim = SimCandle(
            open_time_ms=bar.open_time_ms,
            open=_decimal(bar.open),
            high=_decimal(bar.high),
            low=_decimal(bar.low),
            close=_decimal(bar.close),
        )
        self._sim[bar.open_time_ms] = (bar, sim)
        return sim

    async def aclose(self) -> None:
        """Дочекатися фонових записів свічок (зупинка задачі бота)."""
        await self._store.settle(before_ms=None)

    async def _evaluate(self, decision_ms: int) -> tuple[tuple[WindowGap, ...], FeatureRows | None]:
        snapshot = self.buffer.snapshot()
        gaps = buffer_gaps(snapshot, decision_ms=decision_ms, sources=self._sources)
        gaps += await self._store.stored_gaps(decision_ms)
        if gaps:
            return gaps, None
        rows = self.buffer.latest()
        if (
            rows.entry_open_time_ms.size != 1
            or int(rows.entry_open_time_ms[0]) != decision_ms
            or not bool(rows.valid[0])
        ):
            return (WindowGap(GapKind.ROW, CANDLE_SOURCE),), None
        return (), rows

    async def _set_data_gap(self, decision_ms: int, gaps: Sequence[WindowGap]) -> None:
        self._log.warning("bot_data_gap", decision_ms=decision_ms, gaps=[gap.payload() for gap in gaps])
        async with self._sessions() as session, session.begin():
            change = await add_pause_reason(session, self._bot_id, DATA_GAP_REASON)
        if change is not None:
            self._log.warning(
                "bot_pause_reason_added",
                reason=DATA_GAP_REASON,
                status_before=change.status_before,
                status_after=change.status_after,
                pause_reasons=list(change.reasons_after),
            )

    async def _clear_data_gap(self, decision_ms: int) -> None:
        async with self._sessions() as session, session.begin():
            change = await remove_pause_reason(session, self._bot_id, DATA_GAP_REASON)
        if change is not None:
            self._log.info(
                "bot_pause_reason_removed",
                reason=DATA_GAP_REASON,
                decision_ms=decision_ms,
                status_before=change.status_before,
                status_after=change.status_after,
                pause_reasons=list(change.reasons_after),
            )


class _Store(Protocol):
    async def restore(self, buffer: FeatureBuffer, *, end_ms: int) -> None: ...

    def persist(self, candle: Candle) -> None: ...

    async def settle(self, *, before_ms: int | None) -> None: ...

    async def refresh(self, buffer: FeatureBuffer, decision_ms: int) -> None: ...

    async def stored_gaps(self, decision_ms: int) -> tuple[WindowGap, ...]: ...

    async def backfill(self, buffer: FeatureBuffer, gaps: Sequence[WindowGap], decision_ms: int) -> None: ...


class _StoredMarket:
    """Demo/Live: спільні таблиці mainnet. Свічки бот пише сам, деривативи — колектор, funding — `MarketDataSync`."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        source: BotDataSource,
        *,
        symbol: str,
        sources: frozenset[str],
        log: Any,
    ) -> None:
        self._sessions = sessions
        self._source = source
        self._symbol = symbol
        self._sources = sources
        self._log = log
        self._writes: dict[int, asyncio.Task[None]] = {}
        self._open_gaps: dict[str, tuple[GapRange, ...]] = {}

    async def restore(self, buffer: FeatureBuffer, *, end_ms: int) -> None:
        window_start = end_ms - FEATURE_LOOKBACK_MS
        async with self._sessions() as session:
            stored = await session.scalar(_max_candle(self._symbol))
        start = window_start if stored is None else max(stored + HOUR_MS, window_start)
        if start < end_ms:
            await self._backfill_range(GapRange(start, end_ms))
        await self._load_candles(buffer, window_start, end_ms)
        await self.refresh(buffer, end_ms)

    def persist(self, candle: Candle) -> None:
        task = asyncio.ensure_future(self._write(candle))
        task.set_name(f"bot-candle-write-{candle.open_time_ms}")
        self._writes[candle.open_time_ms] = task

    async def settle(self, *, before_ms: int | None) -> None:
        waiting = [
            (open_ms, task) for open_ms, task in self._writes.items() if before_ms is None or open_ms < before_ms
        ]
        for open_ms, task in waiting:
            await asyncio.wait([task])
            del self._writes[open_ms]

    async def refresh(self, buffer: FeatureBuffer, decision_ms: int) -> None:
        window_start = decision_ms - FEATURE_LOOKBACK_MS
        async with self._sessions() as session:
            self._open_gaps = await load_feature_gaps(
                session, exchange=EXCHANGE, symbol=self._symbol, start_ms=window_start, end_ms=decision_ms
            )
            for source in _HOURLY_SOURCES:
                if source not in self._sources:
                    continue
                start, _end = derivative_window(source, decision_ms)
                await _load_hourly(session, buffer, source, symbol=self._symbol, start_ms=start, end_ms=decision_ms)
            if SOURCE_FUNDING in self._sources:
                start, end = derivative_window(SOURCE_FUNDING, decision_ms)
                rows = await session.execute(
                    select(StoredFunding.funding_time_ms, StoredFunding.rate).where(
                        StoredFunding.exchange == EXCHANGE,
                        StoredFunding.symbol == self._symbol,
                        StoredFunding.funding_time_ms >= start,
                        StoredFunding.funding_time_ms < end,
                    )
                )
                for ts, rate in rows.all():
                    buffer.upsert_funding(TimedValue(int(ts), float(rate)))
        for source in FEATURE_GAP_SOURCES:
            buffer.set_gaps(source, self._open_gaps.get(source, ()))

    async def stored_gaps(self, decision_ms: int) -> tuple[WindowGap, ...]:
        window_start = decision_ms - FEATURE_LOOKBACK_MS
        before_last = decision_ms - HOUR_MS
        async with self._sessions() as session:
            stored = (
                await session.scalars(
                    select(StoredCandle.open_time_ms).where(
                        StoredCandle.exchange == EXCHANGE,
                        StoredCandle.symbol == self._symbol,
                        StoredCandle.timeframe == BOT_TIMEFRAME.value,
                        StoredCandle.open_time_ms >= window_start,
                        StoredCandle.open_time_ms < before_last,
                    )
                )
            ).all()
        gaps: list[WindowGap] = []
        holes = find_gaps(stored, start_ms=window_start, end_ms=before_last, step_ms=HOUR_MS)
        if holes:
            gaps.append(WindowGap(GapKind.STORED_CANDLES, CANDLE_SOURCE, holes))
        candle_rows = _overlapping(self._open_gaps.get(CANDLE_SOURCE, ()), window_start, decision_ms)
        if candle_rows:
            gaps.append(WindowGap(GapKind.OPEN_GAP, CANDLE_SOURCE, candle_rows))
        for source in _HOURLY_SOURCES:
            if source not in self._sources:
                continue
            start, end = derivative_window(source, decision_ms)
            rows = _overlapping(self._open_gaps.get(source, ()), start, end)
            if rows:
                gaps.append(WindowGap(GapKind.OPEN_GAP, source, rows))
        return tuple(gaps)

    async def backfill(self, buffer: FeatureBuffer, gaps: Sequence[WindowGap], decision_ms: int) -> None:
        window_start = decision_ms - FEATURE_LOOKBACK_MS
        for hole in _candle_holes(gaps, window_start, decision_ms):
            await self._backfill_range(hole)
            await self._load_candles(buffer, hole.from_ms, hole.to_ms)
        if any(gap.kind is GapKind.FUNDING for gap in gaps):
            start, _end = derivative_window(SOURCE_FUNDING, decision_ms)
            try:
                await backfill_symbol(
                    self._sessions, self._source, symbol=self._symbol, start_ms=start, candles=False, funding=True
                )
            except ExchangeError as exc:
                self._log.warning("bot_funding_backfill_failed", error_type=type(exc).__name__)

    async def _backfill_range(self, hole: GapRange) -> None:
        try:
            await backfill_candle_range(
                self._sessions, self._source, symbol=self._symbol, start_ms=hole.from_ms, end_ms=hole.to_ms
            )
        except ExchangeError as exc:
            # Дірка лишається: наступна свічка знову побачить її і повторить докачування.
            self._log.warning(
                "bot_candle_backfill_failed",
                from_ms=hole.from_ms,
                to_ms=hole.to_ms,
                error_type=type(exc).__name__,
            )

    async def _load_candles(self, buffer: FeatureBuffer, start_ms: int, end_ms: int) -> None:
        async with self._sessions() as session:
            rows = (
                await session.scalars(
                    select(StoredCandle)
                    .where(
                        StoredCandle.exchange == EXCHANGE,
                        StoredCandle.symbol == self._symbol,
                        StoredCandle.timeframe == BOT_TIMEFRAME.value,
                        StoredCandle.open_time_ms >= start_ms,
                        StoredCandle.open_time_ms < end_ms,
                    )
                    .order_by(StoredCandle.open_time_ms)
                )
            ).all()
        for row in rows:
            buffer.upsert_candle(
                CandleBar(
                    open_time_ms=row.open_time_ms,
                    open=float(row.open),
                    high=float(row.high),
                    low=float(row.low),
                    close=float(row.close),
                    volume=float(row.volume),
                )
            )

    async def _write(self, candle: Candle) -> None:
        try:
            await store_candles(self._sessions, [candle])
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — свічки t-2 у БД не буде: наступна перевірка дасть DATA_GAP і докачає
            self._log.error("bot_candle_write_failed", open_time_ms=candle.open_time_ms, error_type=type(exc).__name__)


class _MemoryMarket:
    """Testnet: лише REST testnet-хоста, лише пам'ять процесу (рішення 0044). У БД нічого не пише і не читає."""

    def __init__(self, source: BotDataSource, *, symbol: str, sources: frozenset[str], log: Any) -> None:
        self._source = source
        self._symbol = symbol
        self._sources = sources
        self._log = log

    async def restore(self, buffer: FeatureBuffer, *, end_ms: int) -> None:
        await self._fetch_candles(buffer, GapRange(end_ms - FEATURE_LOOKBACK_MS, end_ms))
        await self.refresh(buffer, end_ms)

    def persist(self, candle: Candle) -> None:
        return None

    async def settle(self, *, before_ms: int | None) -> None:
        return None

    async def refresh(self, buffer: FeatureBuffer, decision_ms: int) -> None:
        snapshot = buffer.snapshot()
        for gap in buffer_gaps(snapshot, decision_ms=decision_ms, sources=self._sources):
            if gap.kind is GapKind.DERIVATIVE and gap.source != SOURCE_LIQUIDATIONS:
                for hole in gap.ranges:
                    await self._fetch_hourly(buffer, gap.source, hole)
            elif gap.kind is GapKind.FUNDING:
                await self._fetch_funding(buffer, gap.ranges[0])

    async def stored_gaps(self, decision_ms: int) -> tuple[WindowGap, ...]:
        return ()

    async def backfill(self, buffer: FeatureBuffer, gaps: Sequence[WindowGap], decision_ms: int) -> None:
        for hole in _candle_holes(gaps, decision_ms - FEATURE_LOOKBACK_MS, decision_ms):
            await self._fetch_candles(buffer, hole)

    async def _fetch_candles(self, buffer: FeatureBuffer, hole: GapRange) -> None:
        current = now_ms()
        end = min(hole.to_ms, forming_open_ms(current))
        cursor = hole.from_ms
        while cursor < end:
            try:
                batch = await self._source.fetch_candles(
                    symbol=self._symbol, timeframe=BOT_TIMEFRAME, start_ms=cursor, end_ms=end, limit=CANDLE_PAGE
                )
            except ExchangeError as exc:
                self._log.warning("bot_candle_fetch_failed", from_ms=cursor, to_ms=end, error_type=type(exc).__name__)
                return
            accepted = [
                candle
                for candle in candles_closed_at(batch, now=current)
                if candle.symbol == self._symbol
                and candle.timeframe is BOT_TIMEFRAME
                and cursor <= candle.open_time_ms < end
            ]
            if not accepted:
                return
            for candle in accepted:
                buffer.upsert_candle(_bar(candle))
            advanced = max(candle.open_time_ms for candle in accepted) + HOUR_MS
            if advanced <= cursor or len(batch) < CANDLE_PAGE:
                return
            cursor = advanced

    async def _fetch_hourly(self, buffer: FeatureBuffer, source: str, hole: GapRange) -> None:
        symbol, start, end = self._symbol, hole.from_ms, hole.to_ms
        try:
            if source == SOURCE_OPEN_INTEREST:
                for oi in await self._source.fetch_open_interest(
                    symbol=symbol, timeframe=BOT_TIMEFRAME, start_ms=start, end_ms=end
                ):
                    if _in_hole(oi.symbol, oi.ts_ms, self._symbol, hole):
                        buffer.upsert_open_interest(TimedValue(oi.ts_ms, float(oi.open_interest)))
            elif source == SOURCE_PREMIUM:
                for premium in await self._source.fetch_premium_index(
                    symbol=symbol, timeframe=BOT_TIMEFRAME, start_ms=start, end_ms=end
                ):
                    if _in_hole(premium.symbol, premium.ts_ms, self._symbol, hole):
                        buffer.upsert_premium(TimedValue(premium.ts_ms, float(premium.close)))
            elif source == SOURCE_LONG_SHORT:
                for ratio in await self._source.fetch_long_short_ratio(
                    symbol=symbol, timeframe=BOT_TIMEFRAME, start_ms=start, end_ms=end
                ):
                    if _in_hole(ratio.symbol, ratio.ts_ms, self._symbol, hole):
                        buffer.upsert_long_short(
                            LongShortPoint(ratio.ts_ms, float(ratio.buy_ratio), float(ratio.sell_ratio))
                        )
        except ExchangeError as exc:
            self._log.warning(
                "bot_derivative_fetch_failed",
                source=source,
                from_ms=hole.from_ms,
                to_ms=hole.to_ms,
                error_type=type(exc).__name__,
            )

    async def _fetch_funding(self, buffer: FeatureBuffer, hole: GapRange) -> None:
        current = now_ms()
        try:
            rates = await self._source.fetch_funding_history(
                symbol=self._symbol, start_ms=hole.from_ms, end_ms=hole.to_ms
            )
        except ExchangeError as exc:
            self._log.warning("bot_funding_fetch_failed", error_type=type(exc).__name__)
            return
        for rate in funding_known_at(rates, now=current, start_ms=hole.from_ms):
            if rate.symbol == self._symbol and rate.funding_time_ms < hole.to_ms:
                buffer.upsert_funding(TimedValue(rate.funding_time_ms, float(rate.rate)))


def _bar(candle: Candle) -> CandleBar:
    return CandleBar(
        open_time_ms=candle.open_time_ms,
        open=float(candle.open),
        high=float(candle.high),
        low=float(candle.low),
        close=float(candle.close),
        volume=float(candle.volume),
    )


def _decimal(value: float) -> Decimal:
    """Ціна буфера назад у Decimal: найкоротший `repr` float повертає число, з якого float зроблено."""
    return Decimal(repr(value))


def _in_hole(symbol: str, ts_ms: int, wanted: str, hole: GapRange) -> bool:
    return symbol == wanted and hole.from_ms <= ts_ms < hole.to_ms


def _overlapping(rows: Iterable[GapRange], start_ms: int, end_ms: int) -> tuple[GapRange, ...]:
    return tuple(row for row in rows if row.from_ms < end_ms and start_ms < row.to_ms)


def _candle_holes(gaps: Sequence[WindowGap], start_ms: int, end_ms: int) -> tuple[GapRange, ...]:
    """Інтервали свічок для докачування: дірки буфера, БД і відкриті рядки свічок, обрізані вікном і злиті."""
    pieces: list[tuple[int, int]] = []
    for gap in gaps:
        if gap.source != CANDLE_SOURCE or gap.kind is GapKind.ROW:
            continue
        for item in gap.ranges:
            lo, hi = max(item.from_ms, start_ms), min(item.to_ms, end_ms)
            if lo < hi:
                pieces.append((lo, hi))
    merged: list[list[int]] = []
    for lo, hi in sorted(pieces):
        if merged and lo <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], hi)
        else:
            merged.append([lo, hi])
    return tuple(GapRange(lo - lo % HOUR_MS, hi + (-hi) % HOUR_MS) for lo, hi in merged)


def _max_candle(symbol: str) -> Any:
    return select(func.max(StoredCandle.open_time_ms)).where(
        StoredCandle.exchange == EXCHANGE,
        StoredCandle.symbol == symbol,
        StoredCandle.timeframe == BOT_TIMEFRAME.value,
    )


_HOURLY_TABLES: Final = {
    SOURCE_OPEN_INTEREST: StoredOpenInterest,
    SOURCE_PREMIUM: StoredPremium,
    SOURCE_LONG_SHORT: StoredLongShort,
    SOURCE_LIQUIDATIONS: StoredLiquidations,
}


async def _load_hourly(
    session: AsyncSession, buffer: FeatureBuffer, source: str, *, symbol: str, start_ms: int, end_ms: int
) -> None:
    table: Any = _HOURLY_TABLES[source]
    rows = (
        await session.scalars(
            select(table).where(
                table.exchange == EXCHANGE,
                table.symbol == symbol,
                table.interval == BOT_TIMEFRAME.value,
                table.ts_ms >= start_ms,
                table.ts_ms < end_ms,
            )
        )
    ).all()
    for row in rows:
        ts = int(row.ts_ms)
        if source == SOURCE_OPEN_INTEREST:
            buffer.upsert_open_interest(TimedValue(ts, float(row.open_interest)))
        elif source == SOURCE_PREMIUM:
            buffer.upsert_premium(TimedValue(ts, float(row.close)))
        elif source == SOURCE_LONG_SHORT:
            buffer.upsert_long_short(LongShortPoint(ts, float(row.buy_ratio), float(row.sell_ratio)))
        else:
            buffer.upsert_liquidation(LiquidationBar(ts, float(row.long_notional), float(row.short_notional)))
