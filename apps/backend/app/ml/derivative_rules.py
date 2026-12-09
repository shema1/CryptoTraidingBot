"""Первинні правила з даних деривативів `funding_extreme` і `oi_flush` (рішення 0057, T2.24; ТЗ §5.1, §5А.3 п. 2).

Лише дослідження: допуск, артефакт і live для цих правил відмовляють (`artifacts.strategy_from_metadata` приймає лише
`PRIMARY_CANDIDATES`). Параметри зафіксовано до першого прогону (план T2.24, затверджено власником 2026-12-09) і не
підбираються: зміна будь-якого числа нижче — нове рішення. Строгий хвіст `funding_extreme` і те, що `oi_flush` у
прогін T2.25 не йде, власник вирішив за підрахунком частоти сигналів (лише кількість, без цін після входу й PnL,
рішення 0057, розділ «Підрахунок частоти»): на Bybit funding у спокої стоїть рівно на базовій ставці 0,01%, тож
нестрогий хвіст спрацьовував на звичайній ставці, а сигналів `oi_flush` на фолд менше за мінімум угод G1.

Правило часу — те саме, що у фічах (`app/ml/features.py`). Рішення `T` — відкриття свічки входу:

- funding — остання виплата **строго до** `T` (виплата з міткою рівно `T` у live ще може не бути в БД);
- OI — години, що закрились щонайменше за `DERIVATIVE_LAG_MS` до `T`: остання — `T − 2h`, вікно зміни за 24 год —
  `derivative_window(open_interest, T)` = `[T − 26h, T − 1h)`, як у фічі `oi_chg_24`; дірка в ньому (явна в
  `data_gaps` чи відсутня година) — немає значення;
- ціна — лише закриті свічки ТФ до `T`; свічку входу й пізніші правило не читає.

Перцентилі — nearest-rank (`nearest_rank`) лише з хвостового вікна 90 діб того самого символу, без поточного
значення. Нестача історії (менше `MIN_COVERAGE_PCT` очікуваних значень у вікні) — без сигналу. Інтерполяції немає.
Пам'яті між викликами немає: сигнал на `T` — функція лише рядів до `T`, тож прохід історії і live рахують однаково.

`funding_extreme` — контр-позиція до перекошеного funding. Кандидат — лише перша свічка ТФ, що відкривається строго
після виплати (`T − bar_ms ≤ f_time < T`): одна виплата — один кандидат. Перцентилі — серед виплат символу в
`[f_time − 90 діб, f_time)`. Хвіст строгий: `SHORT`, якщо `f > p95` і `f > 0`; `LONG`, якщо `f < p5` і `f < 0`
(ставка, що дорівнює перцентилю, — не крайність: у спокої p95 і є базова ставка). Якщо у вікні менше
90% з 270 очікуваних виплат або якась виплата вікна чи сама `f` не на сітці 8 год (інтервал funding символу інший чи
змінювався), сигналу немає: бектест рахує funding за сіткою 8 год (питання T3.7, `docs/bybit-assumptions.md`).

`oi_flush` — розворот після різкого скидання позицій. На рішенні `X`: `o24` = log(OI `X − 2h` / OI `X − 26h`) і
`r24` = log(close свічки, що закрилась у `X`, / close свічки, що закрилась у `X − 24h`). Умова на `X`: `o24 ≤ p10` і
`|r24| ≥ p90`, де перцентилі — зі значень на свічках рішень ТФ у `[X − 90 діб, X)`. Сторона — проти руху
(`r24 < 0` → `LONG`). Кандидат на `T` — лише якщо умова виконується на `T` і не виконувалась на жодній свічці рішення в
`(T − 24h, T)`; свічка цього інтервалу, де умову не оцінити, — без сигналу (fail-closed). Тож кандидатів не більше
одного на 24 год без стану між викликами.
"""

from __future__ import annotations

import math
from bisect import bisect_left
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Final

from app.data.gaps import GapRange
from app.exchange.types import PositionSide
from app.ml.features import DERIVATIVE_LAG_MS, HOUR_MS, OI_CHANGE_BARS, SOURCE_OPEN_INTEREST, SymbolData
from app.ml.trade_sim import SimCandle

DAY_MS: Final = 24 * HOUR_MS
RULE_WINDOW_DAYS: Final = 90
RULE_WINDOW_MS: Final = RULE_WINDOW_DAYS * DAY_MS
# Частка очікуваних значень хвостового вікна, без якої перцентилі не рахуються.
MIN_COVERAGE_PCT: Final = 90

FUNDING_GRID_HOURS: Final = 8
FUNDING_GRID_MS: Final = FUNDING_GRID_HOURS * HOUR_MS
FUNDING_HIGH_PCT: Final = 95
FUNDING_LOW_PCT: Final = 5

OI_LOW_PCT: Final = 10
MOVE_HIGH_PCT: Final = 90
OI_FLUSH_SPAN_HOURS: Final = 24
OI_FLUSH_SPAN_MS: Final = OI_FLUSH_SPAN_HOURS * HOUR_MS
OI_FLUSH_COOLDOWN_HOURS: Final = 24
OI_FLUSH_COOLDOWN_MS: Final = OI_FLUSH_COOLDOWN_HOURS * HOUR_MS

# Зміна OI — та сама, що фіча `oi_chg_24`: 24 години, остання — `T − DERIVATIVE_LAG_MS − 1h`.
if OI_CHANGE_BARS != OI_FLUSH_SPAN_HOURS:  # pragma: no cover - захист від розходження з фічами
    raise RuntimeError("зміна OI правила має збігатися з фічею oi_chg_24")
_OI_LAST_MS: Final = DERIVATIVE_LAG_MS + HOUR_MS  # остання година OI, яку бачить рішення `T`: `T − 2h`
_OI_READ_HOURS: Final = OI_FLUSH_SPAN_HOURS + 1  # години `[T − 26h, T − 1h)`, як `derivative_window`


def funding_extreme_params() -> dict[str, Any]:
    """Параметри `funding_extreme` для `StrategySpec.metadata()` і журналу спроб."""
    return {
        "window_days": RULE_WINDOW_DAYS,
        "high_pct": FUNDING_HIGH_PCT,
        "low_pct": FUNDING_LOW_PCT,
        "tail": "strict",
        "min_coverage_pct": MIN_COVERAGE_PCT,
        "funding_grid_hours": FUNDING_GRID_HOURS,
    }


def oi_flush_params() -> dict[str, Any]:
    """Параметри `oi_flush` для `StrategySpec.metadata()` і журналу спроб."""
    return {
        "window_days": RULE_WINDOW_DAYS,
        "oi_low_pct": OI_LOW_PCT,
        "move_high_pct": MOVE_HIGH_PCT,
        "span_hours": OI_FLUSH_SPAN_HOURS,
        "cooldown_hours": OI_FLUSH_COOLDOWN_HOURS,
        "min_coverage_pct": MIN_COVERAGE_PCT,
    }


def nearest_rank(sorted_values: Sequence[float], pct: int) -> float:
    """Перцентиль nearest-rank відсортованої вибірки: елемент з рангом `ceil(pct·n/100)`. Без інтерполяції."""
    if type(pct) is not int or not 1 <= pct <= 100:
        raise ValueError("перцентиль від 1 до 100")
    count = len(sorted_values)
    if count == 0:
        raise ValueError("перцентиль порожньої вибірки")
    rank = (pct * count + 99) // 100
    return float(sorted_values[rank - 1])


def _min_count(expected: int) -> int:
    return (MIN_COVERAGE_PCT * expected + 99) // 100


@dataclass(frozen=True, slots=True, eq=False)
class DerivativeSeries:
    """Ряди деривативів одного символу для правил рішення 0057.

    `funding_times` / `funding_rates` — виплати за зростанням часу (мс UTC, частка за інтервал). `open_interest` —
    година (початок, мс UTC, вирівняний за 1h) → OI. `oi_gaps` — відкриті прогалини OI з `data_gaps`.
    Рівність — за тотожністю: ряди великі, а порівнювати історії за вмістом ніхто не повинен.
    """

    symbol: str
    funding_times: tuple[int, ...]
    funding_rates: tuple[float, ...]
    open_interest: Mapping[int, float]
    oi_gaps: tuple[GapRange, ...]

    def __post_init__(self) -> None:
        if type(self.symbol) is not str or not self.symbol:
            raise ValueError("symbol має бути непорожній рядок")
        times = tuple(self.funding_times)
        rates = tuple(self.funding_rates)
        if len(times) != len(rates):
            raise ValueError("funding: час і ставки різної довжини")
        previous = -1
        for stamp, rate in zip(times, rates, strict=True):
            if type(stamp) is not int or stamp <= previous:
                raise ValueError("funding: час має зростати й бути int мс")
            if type(rate) is not float or not math.isfinite(rate):
                raise ValueError("funding: ставка має бути скінченним float")
            previous = stamp
        points: dict[int, float] = {}
        for stamp, value in dict(self.open_interest).items():
            if type(stamp) is not int or stamp < 0 or stamp % HOUR_MS != 0:
                raise ValueError("OI: година не вирівняна за 1h")
            if type(value) is not float or not math.isfinite(value) or value <= 0.0:
                raise ValueError("OI: значення має бути скінченним float > 0")
            points[stamp] = value
        gaps = tuple(self.oi_gaps)
        if any(type(gap) is not GapRange for gap in gaps):
            raise ValueError("OI: прогалина має бути GapRange")
        object.__setattr__(self, "funding_times", times)
        object.__setattr__(self, "funding_rates", rates)
        object.__setattr__(self, "open_interest", MappingProxyType(points))
        object.__setattr__(self, "oi_gaps", tuple(sorted(gaps, key=lambda gap: (gap.from_ms, gap.to_ms))))

    @classmethod
    def from_symbol_data(cls, symbol: str, data: SymbolData) -> DerivativeSeries:
        """Ряди з `SymbolData` фіч: ті самі завантажені й обрізані до hold-out дані, що бачить `compute_features`.

        Година з OI ≤ 0 (буває на початку історії символу) — пропуск, як у фічі: log-зміна з неї не рахується
        (`features._log_change` дає NaN). Інтерполяції немає.
        """
        funding = sorted((point.ts_ms, float(point.value)) for point in data.funding)
        return cls(
            symbol=symbol,
            funding_times=tuple(stamp for stamp, _ in funding),
            funding_rates=tuple(rate for _, rate in funding),
            open_interest={point.ts_ms: float(point.value) for point in data.open_interest if point.value > 0},
            oi_gaps=tuple(data.gaps.get(SOURCE_OPEN_INTEREST, ())),
        )

    def __repr__(self) -> str:
        return (
            f"DerivativeSeries(symbol={self.symbol!r}, funding={len(self.funding_times)}, "
            f"open_interest={len(self.open_interest)}, oi_gaps={len(self.oi_gaps)})"
        )


def funding_extreme_side(
    candles: Sequence[SimCandle], entry_index: int, series: DerivativeSeries, *, bar_ms: int
) -> PositionSide | None:
    """`funding_extreme` на відкритті свічки `entry_index`. Свічки правило не читає, лише час рішення."""
    decision = candles[entry_index].open_time_ms
    times = series.funding_times
    last = bisect_left(times, decision) - 1
    if last < 0:
        return None
    paid_at = times[last]
    if paid_at < decision - bar_ms:
        # Цю виплату вже бачила попередня свічка: одна виплата — один кандидат.
        return None
    first = bisect_left(times, paid_at - RULE_WINDOW_MS)
    window = range(first, last)
    if len(window) < _min_count(RULE_WINDOW_MS // FUNDING_GRID_MS):
        return None
    if any(times[index] % FUNDING_GRID_MS != 0 for index in range(first, last + 1)):
        return None
    rates = series.funding_rates
    ordered = sorted(rates[index] for index in window)
    rate = rates[last]
    # Хвіст строгий: ставка, рівна перцентилю, — не крайність (у спокої p95 — сама базова ставка 0,01%).
    if rate > 0.0 and rate > nearest_rank(ordered, FUNDING_HIGH_PCT):
        return PositionSide.SHORT
    if rate < 0.0 and rate < nearest_rank(ordered, FUNDING_LOW_PCT):
        return PositionSide.LONG
    return None


@dataclass(frozen=True, slots=True)
class _FlushPoint:
    oi_change: float | None
    price_change: float | None


def oi_flush_side(
    candles: Sequence[SimCandle], entry_index: int, series: DerivativeSeries, *, bar_ms: int
) -> PositionSide | None:
    """`oi_flush` на відкритті свічки `entry_index`. Читає лише закриті свічки `candles[:entry_index]`."""
    if RULE_WINDOW_MS % bar_ms != 0 or OI_FLUSH_COOLDOWN_MS % bar_ms != 0 or OI_FLUSH_SPAN_MS % bar_ms != 0:
        raise ValueError("таймфрейм oi_flush має ділити добу")
    decision = candles[entry_index].open_time_ms
    window_points = RULE_WINDOW_MS // bar_ms
    cooldown_points = OI_FLUSH_COOLDOWN_MS // bar_ms - 1
    points = _flush_points(candles, entry_index, series, bar_ms=bar_ms, count=cooldown_points + window_points + 1)
    current = _flush_condition(points, 0, window_points)
    if current is not True:
        return None
    for offset in range(1, cooldown_points + 1):
        # Умова на свічці рішення в `(T − 24h, T)` — уже був кандидат; неоцінювана свічка — невизначеність.
        if _flush_condition(points, offset, window_points) is not False:
            return None
    move = points[0].price_change
    if move is None or move == 0.0:  # pragma: no cover - умова вище вже вимагає |r24| ≥ p90 і r24 ≠ 0
        return None
    if decision % bar_ms != 0:  # pragma: no cover - SymbolHistory і primary_side тримають сітку
        return None
    return PositionSide.LONG if move < 0.0 else PositionSide.SHORT


def _flush_condition(points: Sequence[_FlushPoint], offset: int, window_points: int) -> bool | None:
    """Умова `oi_flush` на рішенні `T − offset·bar_ms`. None — оцінити не можна (немає значення чи історії)."""
    point = points[offset]
    if point.oi_change is None or point.price_change is None:
        return None
    oi_changes: list[float] = []
    moves: list[float] = []
    for sample in points[offset + 1 : offset + 1 + window_points]:
        if sample.oi_change is None or sample.price_change is None:
            continue
        oi_changes.append(sample.oi_change)
        moves.append(abs(sample.price_change))
    if len(oi_changes) < _min_count(window_points):
        return None
    oi_changes.sort()
    moves.sort()
    flushed = point.oi_change <= nearest_rank(oi_changes, OI_LOW_PCT)
    strong = point.price_change != 0.0 and abs(point.price_change) >= nearest_rank(moves, MOVE_HIGH_PCT)
    return flushed and strong


def _flush_points(
    candles: Sequence[SimCandle], entry_index: int, series: DerivativeSeries, *, bar_ms: int, count: int
) -> tuple[_FlushPoint, ...]:
    """`o24` і `r24` на рішеннях `T, T − bar_ms, …` (`count` штук). Порядок — від `T` назад."""
    decision = candles[entry_index].open_time_ms
    earliest = decision - (count - 1) * bar_ms
    # Ціни: закриття свічок до `T` (вхід і пізніші не читаються).
    oldest_open = earliest - bar_ms - OI_FLUSH_SPAN_MS
    start = bisect_left(candles, oldest_open, hi=entry_index, key=_open_time)
    closes = {bar.open_time_ms: float(bar.close) for bar in candles[start:entry_index]}
    # OI: години `[earliest − 26h, T − 1h)`; година годиться, якщо є значення і явна прогалина її не зачіпає.
    first_hour = earliest - DERIVATIVE_LAG_MS - _OI_READ_HOURS * HOUR_MS
    last_hour = decision - DERIVATIVE_LAG_MS  # не включно
    usable = _usable_hours(series, first_hour, last_hour)
    oi = series.open_interest
    result: list[_FlushPoint] = []
    for offset in range(count):
        at = decision - offset * bar_ms
        result.append(
            _FlushPoint(
                oi_change=_oi_change(oi, usable, first_hour, at),
                price_change=_price_change(closes, at, bar_ms),
            )
        )
    return tuple(result)


def _usable_hours(series: DerivativeSeries, first_hour: int, last_hour: int) -> list[int]:
    """Префіксні суми придатних годин `[first_hour, last_hour)`: `sums[i]` — придатних серед перших `i`."""
    oi = series.open_interest
    hours = max(0, (last_hour - first_hour) // HOUR_MS)
    usable = [first_hour + index * HOUR_MS >= 0 and (first_hour + index * HOUR_MS) in oi for index in range(hours)]
    for gap in series.oi_gaps:
        if gap.to_ms <= first_hour or gap.from_ms >= last_hour:
            continue
        lo = max(0, (gap.from_ms - first_hour) // HOUR_MS)
        hi = min(hours, -(-(gap.to_ms - first_hour) // HOUR_MS))
        for index in range(lo, hi):
            usable[index] = False
    sums = [0]
    for flag in usable:
        sums.append(sums[-1] + (1 if flag else 0))
    return sums


def _oi_change(oi: Mapping[int, float], usable: Sequence[int], first_hour: int, at: int) -> float | None:
    """log(OI `at − 2h` / OI `at − 26h`), якщо всі години `[at − 26h, at − 1h)` придатні (як `derivative_window`)."""
    window_end = at - DERIVATIVE_LAG_MS
    window_start = window_end - _OI_READ_HOURS * HOUR_MS
    lo = (window_start - first_hour) // HOUR_MS
    hi = (window_end - first_hour) // HOUR_MS
    if window_start < 0 or lo < 0 or hi >= len(usable) or usable[hi] - usable[lo] != _OI_READ_HOURS:
        return None
    last = oi[at - _OI_LAST_MS]
    previous = oi[at - _OI_LAST_MS - OI_FLUSH_SPAN_MS]
    return math.log(last / previous)


def _price_change(closes: Mapping[int, float], at: int, bar_ms: int) -> float | None:
    """log(close свічки, що закрилась у `at`, / close свічки, що закрилась у `at − 24h`)."""
    last = closes.get(at - bar_ms)
    previous = closes.get(at - bar_ms - OI_FLUSH_SPAN_MS)
    if last is None or previous is None:
        return None
    return math.log(last / previous)


def _open_time(bar: SimCandle) -> int:
    return bar.open_time_ms
