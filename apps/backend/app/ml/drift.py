"""Drift ключових фіч моделі: PSI проти навчальної вибірки (ТЗ §5.7, T5.8 2/3, рішення 0049).

Що рахується:

- **Ключові фічі** — `DRIFT_TOP_FEATURES` колонок рецепта з найбільшим gain LightGBM (`feature_gains`,
  `key_features`). Колонка сторони `side_long` meta-моделі — не фіча ринку (її немає в `compute_features()`), у
  вибір не входить. Колонка з нульовим gain модель не використовує — її зсув моделі не шкодить.
- **Еталон** — рядки `compute_features()` торгового символу з часом входу в `train_range_ms` рецепта; **поточна
  вибірка** — рядки з часом входу в `[day_ms − DRIFT_WINDOW_MS, day_ms)`. Той самий код фіч, що в навчанні та live
  (інваріант 10): ряд символу з БД, джерела деривативів — з колонок рецепта (`sources_from_columns`). Рядок для
  входу `t` бачить лише дані, відомі на закриття `t-1`; дані від `day_ms` не завантажуються взагалі.
  Беруться всі валідні години (стан ринку, який бачить модель), а не лише свічки-кандидати первинного правила:
  кандидатів за 30 днів замало для 10 кошиків.
- **PSI** — `DRIFT_BINS` квантильних кошиків еталона (`quantile_edges`; повтори меж зливаються, тож у дискретної
  фічі кошиків менше), частка порожнього кошика — не менше `PSI_EPSILON`. Значення округлюється до
  `PSI_DECIMALS` знаків, і поріг порівнюється саме з записаним числом.
- **Вердикт** — порушення, якщо PSI хоч однієї ключової фічі строго більший за `PSI_WARNING` (0.25).

Вимір, який зробити не можна (схема фіч розійшлась, рядків замало, у моделі немає gain), — `UNMEASURABLE` з
причиною, не порушення і не «норма»: серію порушень він не змінює (рішення 0049).

Чисті функції синхронні й важкі (`compute_features` на всьому навчальному діапазоні): їх кличе лише воркер у потоці
(`asyncio.to_thread`), не торговий процес. Запис результату й пауза ботів — `app/jobs/drift.py`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final

import numpy as np
from numpy.typing import NDArray
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.data.backfill import EXCHANGE
from app.data.models import Candle, FundingRate, LiquidationsHourly, LongShortRatio, OpenInterest, PremiumIndex
from app.ml.artifacts import ArtifactError, LoadedModel
from app.ml.features import (
    D1_MS,
    FEATURE_LOOKBACK_MS,
    FUNDING_MAX_STALE_MS,
    HOUR_MS,
    PREPROCESSING_VERSION,
    SOURCE_FUNDING,
    SOURCE_LIQUIDATIONS,
    SOURCE_LONG_SHORT,
    SOURCE_OPEN_INTEREST,
    SOURCE_PREMIUM,
    CandleBar,
    LiquidationBar,
    LongShortPoint,
    SymbolData,
    TimedValue,
    compute_features,
    feature_schema_hash,
    load_feature_gaps,
    sources_from_columns,
)
from app.ml.meta_model import SIDE_COLUMN
from app.ml.models import DRIFT_CHECK_OUTCOMES, DRIFT_CHECK_REASONS, DRIFT_MEASURED, DRIFT_UNMEASURABLE

FloatArray = NDArray[np.float64]

DAY_MS: Final = D1_MS
DRIFT_TOP_FEATURES: Final = 5
DRIFT_BINS: Final = 10
DRIFT_WINDOW_DAYS: Final = 30
DRIFT_WINDOW_MS: Final = DRIFT_WINDOW_DAYS * DAY_MS
# ТЗ §5.7: PSI > 0.25 — попередження; у `DRIFT_PAUSE_STREAK` перевірках поспіль — пауза `DRIFT`.
PSI_WARNING: Final = Decimal("0.25")
DRIFT_PAUSE_STREAK: Final = 3
# Частка порожнього кошика (стандартна практика PSI): без неї ln(0) дав би нескінченність.
PSI_EPSILON: Final = 1e-4
PSI_DECIMALS: Final = 6
# Менше рядків — `UNMEASURABLE`: на кількох десятках рядків 10 кошиків дають шум, а не вимір.
# Поточна вибірка — щонайменше половина вікна (15 діб годин), еталон — щонайменше повне вікно.
DRIFT_MIN_CURRENT_ROWS: Final = DRIFT_WINDOW_MS // HOUR_MS // 2
DRIFT_MIN_REFERENCE_ROWS: Final = DRIFT_WINDOW_MS // HOUR_MS

MEASURED: Final = DRIFT_MEASURED
UNMEASURABLE: Final = DRIFT_UNMEASURABLE

# Причини `UNMEASURABLE` (рядок `drift_checks.reason`; повний набір — `DRIFT_CHECK_REASONS`, CHECK таблиці).
REASON_SCHEMA_MISMATCH: Final = "schema_mismatch"
REASON_NO_GAIN: Final = "no_gain"
REASON_REFERENCE_ROWS: Final = "reference_rows"
REASON_CURRENT_ROWS: Final = "current_rows"
REASON_ARTIFACT: Final = "artifact_error"

_TIMEFRAME: Final = "1h"


@dataclass(frozen=True, slots=True)
class FeatureDrift:
    """PSI однієї ключової фічі. `gain` — gain LightGBM, `bins` — скільки кошиків лишилось після злиття меж."""

    name: str
    gain: float
    psi: Decimal
    bins: int

    def payload(self) -> dict[str, Any]:
        return {"name": self.name, "gain": format(self.gain, ".6g"), "psi": format(self.psi, "f"), "bins": self.bins}


@dataclass(frozen=True, slots=True)
class DriftMeasurement:
    """Результат виміру однієї моделі на одну добу. `UNMEASURABLE` — `reason` і порожній `features`."""

    outcome: str
    reason: str | None
    features: tuple[FeatureDrift, ...]
    reference_rows: int
    current_rows: int
    reference_ms: tuple[int, int]
    current_ms: tuple[int, int]

    def __post_init__(self) -> None:
        if self.outcome not in DRIFT_CHECK_OUTCOMES:
            raise ValueError("невідомий результат виміру drift")
        if (self.outcome == UNMEASURABLE) != (self.reason is not None):
            raise ValueError("причина — лише в UNMEASURABLE")
        if self.reason is not None and self.reason not in DRIFT_CHECK_REASONS:
            raise ValueError("невідома причина UNMEASURABLE")
        if self.outcome == MEASURED and not self.features:
            raise ValueError("MEASURED без ключових фіч")
        if self.outcome == UNMEASURABLE and self.features:
            raise ValueError("UNMEASURABLE без фіч")

    @property
    def max_psi(self) -> Decimal | None:
        return max((item.psi for item in self.features), default=None)

    @property
    def breach(self) -> bool | None:
        """PSI хоч однієї ключової фічі > 0.25. Для `UNMEASURABLE` — `None` (невідомо)."""
        top = self.max_psi
        return None if top is None else top > PSI_WARNING

    def details(self) -> dict[str, Any]:
        return {
            "features": [item.payload() for item in self.features],
            "reference_ms": list(self.reference_ms),
            "current_ms": list(self.current_ms),
            "reference_rows": self.reference_rows,
            "current_rows": self.current_rows,
            "bins": DRIFT_BINS,
            "psi_warning": format(PSI_WARNING, "f"),
        }


def unmeasurable(
    reason: str,
    *,
    reference_ms: tuple[int, int],
    current_ms: tuple[int, int],
    reference_rows: int = 0,
    current_rows: int = 0,
) -> DriftMeasurement:
    return DriftMeasurement(
        outcome=UNMEASURABLE,
        reason=reason,
        features=(),
        reference_rows=reference_rows,
        current_rows=current_rows,
        reference_ms=reference_ms,
        current_ms=current_ms,
    )


def current_window(day_ms: int) -> tuple[int, int]:
    """Поточна вибірка перевірки доби `day_ms`: `[day_ms − 30 діб, day_ms)`. Доба — північ UTC."""
    if type(day_ms) is not int or day_ms < DRIFT_WINDOW_MS or day_ms % DAY_MS != 0:
        raise ValueError("day_ms — північ UTC у мс")
    return day_ms - DRIFT_WINDOW_MS, day_ms


def quantile_edges(reference: FloatArray, bins: int = DRIFT_BINS) -> FloatArray:
    """Внутрішні межі `bins` квантильних кошиків еталона, без повторів (зростають строго)."""
    if bins < 2:
        raise ValueError("кошиків щонайменше 2")
    values = np.asarray(reference, dtype=np.float64)
    if values.size == 0 or not np.isfinite(values).all():
        raise ValueError("еталон порожній або не скінченний")
    quantiles = np.arange(1, bins, dtype=np.float64) / bins
    # Межі — значення самої вибірки (`lower`), не інтерполяція: інакше дискретна фіча отримала б межу між
    # сусідніми значеннями, якої в даних немає.
    return np.unique(np.quantile(values, quantiles, method="lower"))


def bin_shares(values: FloatArray, edges: FloatArray) -> FloatArray:
    """Частки значень у кошиках `(−∞, e0], (e0, e1], …, (e_last, +∞)`; сума — 1.

    Межа — значення еталона (`quantile_edges`, `lower`), тож саме це значення лишається в нижньому кошику: на
    еталоні без повторів кошики рівні.
    """
    data = np.asarray(values, dtype=np.float64)
    if data.size == 0 or not np.isfinite(data).all():
        raise ValueError("вибірка порожня або не скінченна")
    index = np.searchsorted(edges, data, side="left")
    counts = np.bincount(index, minlength=edges.size + 1).astype(np.float64)
    shares: FloatArray = counts / data.size
    return shares


def population_stability_index(reference: FloatArray, current: FloatArray, bins: int = DRIFT_BINS) -> float:
    """PSI = Σ (поточна − еталон) · ln(поточна / еталон) на квантильних кошиках еталона."""
    edges = quantile_edges(reference, bins)
    expected = np.maximum(bin_shares(reference, edges), PSI_EPSILON)
    actual = np.maximum(bin_shares(current, edges), PSI_EPSILON)
    return float(np.sum((actual - expected) * np.log(actual / expected)))


def psi_decimal(value: float) -> Decimal:
    """PSI у вигляді, який пишеться в БД і з яким порівнюється поріг."""
    if not np.isfinite(value) or value < 0:
        raise ValueError("PSI має бути скінченним і невід'ємним")
    return Decimal(format(value, f".{PSI_DECIMALS}f"))


def feature_gains(loaded: LoadedModel) -> dict[str, float]:
    """Gain LightGBM кожної колонки рецепта. `rule_only` фіч не має — `ArtifactError`.

    Бустер вчився на матриці без назв (`Column_i`), тож gain зіставляється з колонками за позицією: у meta після
    колонок рецепта стоїть `side_long` (`predict_probability`), у direct — лише колонки рецепта.
    """
    label_type = loaded.metadata.get("label_type")
    if label_type not in ("meta", "direct") or loaded.booster is None:
        raise ArtifactError("drift рахується лише для моделей LightGBM (meta, direct)")
    columns = _recipe_columns(loaded.metadata)
    width = len(columns) + (1 if label_type == "meta" else 0)
    gains = np.asarray(loaded.booster.feature_importance(importance_type="gain"), dtype=np.float64)
    if gains.shape != (width,) or not np.isfinite(gains).all():
        raise ArtifactError("gain бустера не відповідає колонкам рецепта")
    return {name: float(gains[index]) for index, name in enumerate(columns)}


def key_features(gains: Mapping[str, float], k: int = DRIFT_TOP_FEATURES) -> tuple[str, ...]:
    """До `k` колонок із найбільшим додатним gain; рівний gain — за порядком колонок."""
    if k < 1:
        raise ValueError("k ≥ 1")
    order = {name: index for index, name in enumerate(gains)}
    used = [name for name, gain in gains.items() if gain > 0.0 and name != SIDE_COLUMN]
    used.sort(key=lambda name: (-gains[name], order[name]))
    return tuple(used[:k])


def measure_drift(
    *,
    columns: Sequence[str],
    gains: Mapping[str, float],
    reference: SymbolData,
    current: SymbolData,
    reference_ms: tuple[int, int],
    current_ms: tuple[int, int],
) -> DriftMeasurement:
    """PSI ключових фіч: рядки `reference` з входом у `reference_ms` проти рядків `current` з входом у `current_ms`.

    `columns` — колонки рецепта моделі; фічі рахує той самий `compute_features()` з джерелами цих колонок.
    Поточний код дає інший набір колонок — `UNMEASURABLE` (`schema_mismatch`): модель із такою схемою й так не
    торгує (`assert_runtime`), а порівнювати різні фічі — самообман.
    """
    wanted = tuple(columns)
    try:
        sources = sources_from_columns(wanted)
    except ValueError:
        return unmeasurable(REASON_SCHEMA_MISMATCH, reference_ms=reference_ms, current_ms=current_ms)
    reference_rows = _window_rows(reference, sources, reference_ms)
    current_rows = _window_rows(current, sources, current_ms)
    if reference_rows is None or current_rows is None:
        return unmeasurable(REASON_SCHEMA_MISMATCH, reference_ms=reference_ms, current_ms=current_ms)
    ref_columns, ref_values = reference_rows
    cur_columns, cur_values = current_rows
    if ref_columns != wanted or cur_columns != wanted:
        return unmeasurable(REASON_SCHEMA_MISMATCH, reference_ms=reference_ms, current_ms=current_ms)
    n_ref, n_cur = ref_values.shape[0], cur_values.shape[0]
    counts = {"reference_rows": n_ref, "current_rows": n_cur}
    if n_ref < DRIFT_MIN_REFERENCE_ROWS:
        return unmeasurable(REASON_REFERENCE_ROWS, reference_ms=reference_ms, current_ms=current_ms, **counts)
    if n_cur < DRIFT_MIN_CURRENT_ROWS:
        return unmeasurable(REASON_CURRENT_ROWS, reference_ms=reference_ms, current_ms=current_ms, **counts)
    if set(gains) != set(wanted):
        raise ArtifactError("gain не відповідає колонкам рецепта")
    key = key_features(gains)
    if not key:
        return unmeasurable(REASON_NO_GAIN, reference_ms=reference_ms, current_ms=current_ms, **counts)
    drifts: list[FeatureDrift] = []
    for name in key:
        index = wanted.index(name)
        expected, actual = ref_values[:, index], cur_values[:, index]
        drifts.append(
            FeatureDrift(
                name=name,
                gain=gains[name],
                psi=psi_decimal(population_stability_index(expected, actual)),
                bins=int(quantile_edges(expected).size + 1),
            )
        )
    return DriftMeasurement(
        outcome=MEASURED,
        reason=None,
        features=tuple(drifts),
        reference_rows=n_ref,
        current_rows=n_cur,
        reference_ms=reference_ms,
        current_ms=current_ms,
    )


def recipe_window(metadata: Mapping[str, Any]) -> tuple[int, int]:
    """`train_range_ms` рецепта — еталон drift. Зіпсований — `ArtifactError`."""
    raw = metadata.get("train_range_ms")
    if not isinstance(raw, list) or len(raw) != 2 or any(type(item) is not int for item in raw) or raw[1] <= raw[0]:
        raise ArtifactError("train_range_ms зіпсований")
    return raw[0], raw[1]


def recipe_columns(metadata: Mapping[str, Any]) -> tuple[str, ...]:
    """Колонки фіч рецепта, звірені з `feature_schema_hash` і `preprocessing_version` артефакту."""
    columns = _recipe_columns(metadata)
    if metadata.get("feature_schema_hash") != feature_schema_hash(columns):
        raise ArtifactError("feature_schema_hash не збігається з колонками рецепта")
    return columns


def preprocessing_matches(metadata: Mapping[str, Any]) -> bool:
    return metadata.get("preprocessing_version") == PREPROCESSING_VERSION


async def load_drift_data(
    session: AsyncSession,
    *,
    symbol: str,
    window: tuple[int, int],
    sources: frozenset[str],
) -> SymbolData:
    """Ряд символу для рядків фіч з входом у `window`: від `window[0] − FEATURE_LOOKBACK_MS` до `window[1]`.

    Нічого з часом від `window[1]` не читається, тож рядок входу `t` не може побачити даних після закриття `t-1`
    (інваріант 10). Деривативи — лише джерела моделі; funding — з запасом `FUNDING_MAX_STALE_MS` до вікна (так само,
    як буфер live). Прогалини — відкриті рядки `data_gaps` вікна (`load_feature_gaps`).
    """
    start_window, end = window
    if end <= start_window:
        raise ValueError("порожнє вікно drift")
    start = start_window - FEATURE_LOOKBACK_MS
    candles = (
        await session.scalars(
            select(Candle)
            .where(
                Candle.exchange == EXCHANGE,
                Candle.symbol == symbol,
                Candle.timeframe == _TIMEFRAME,
                Candle.open_time_ms >= start,
                Candle.open_time_ms < end,
            )
            .order_by(Candle.open_time_ms)
        )
    ).all()
    bars = tuple(
        CandleBar(
            open_time_ms=row.open_time_ms,
            open=float(row.open),
            high=float(row.high),
            low=float(row.low),
            close=float(row.close),
            volume=float(row.volume),
        )
        for row in candles
    )
    open_interest: tuple[TimedValue, ...] = ()
    premium: tuple[TimedValue, ...] = ()
    long_short: tuple[LongShortPoint, ...] = ()
    liquidations: tuple[LiquidationBar, ...] = ()
    funding: tuple[TimedValue, ...] = ()
    if SOURCE_OPEN_INTEREST in sources:
        rows = await _hourly(session, OpenInterest, symbol, start, end)
        open_interest = tuple(TimedValue(row.ts_ms, float(row.open_interest)) for row in rows)
    if SOURCE_PREMIUM in sources:
        rows = await _hourly(session, PremiumIndex, symbol, start, end)
        premium = tuple(TimedValue(row.ts_ms, float(row.close)) for row in rows)
    if SOURCE_LONG_SHORT in sources:
        rows = await _hourly(session, LongShortRatio, symbol, start, end)
        long_short = tuple(LongShortPoint(row.ts_ms, float(row.buy_ratio), float(row.sell_ratio)) for row in rows)
    if SOURCE_LIQUIDATIONS in sources:
        rows = await _hourly(session, LiquidationsHourly, symbol, start, end)
        liquidations = tuple(
            LiquidationBar(row.ts_ms, float(row.long_notional), float(row.short_notional)) for row in rows
        )
    if SOURCE_FUNDING in sources:
        found = (
            await session.execute(
                select(FundingRate.funding_time_ms, FundingRate.rate)
                .where(
                    FundingRate.exchange == EXCHANGE,
                    FundingRate.symbol == symbol,
                    FundingRate.funding_time_ms >= start - FUNDING_MAX_STALE_MS,
                    FundingRate.funding_time_ms < end,
                )
                .order_by(FundingRate.funding_time_ms)
            )
        ).all()
        funding = tuple(TimedValue(int(ts), float(rate)) for ts, rate in found)
    gaps = await load_feature_gaps(session, exchange=EXCHANGE, symbol=symbol, start_ms=start, end_ms=end)
    return SymbolData(
        candles=bars,
        open_interest=open_interest,
        premium=premium,
        long_short=long_short,
        liquidations=liquidations,
        funding=funding,
        gaps=gaps,
    )


def _recipe_columns(metadata: Mapping[str, Any]) -> tuple[str, ...]:
    recipe = metadata.get("recipe")
    columns = recipe.get("feature_columns") if isinstance(recipe, Mapping) else None
    if not isinstance(columns, list) or not columns or not all(type(name) is str for name in columns):
        raise ArtifactError("у рецепті немає колонок фіч")
    if len(set(columns)) != len(columns) or SIDE_COLUMN in columns:
        raise ArtifactError("колонки рецепта зіпсовані")
    return tuple(columns)


def _window_rows(
    data: SymbolData, sources: frozenset[str], window: tuple[int, int]
) -> tuple[tuple[str, ...], FloatArray] | None:
    """Колонки й валідні рядки `compute_features()` з входом у `[window)`. Невідоме джерело — `None`."""
    start, end = window
    try:
        computed = compute_features({_SERIES_KEY: data}, enabled_sources=sources)
    except ValueError:
        return None
    entries = computed.entry_open_time_ms
    keep = computed.valid & (entries >= start) & (entries < end)
    values: FloatArray = computed.values[keep]
    return computed.columns, values


# Ключ ряду в `compute_features`: символ на фічі не впливає (ідентифікатора символу в колонках немає).
_SERIES_KEY: Final = "BTC/USDT:USDT"


async def _hourly(session: AsyncSession, table: Any, symbol: str, start: int, end: int) -> Sequence[Any]:
    return (
        await session.scalars(
            select(table)
            .where(
                table.exchange == EXCHANGE,
                table.symbol == symbol,
                table.interval == _TIMEFRAME,
                table.ts_ms >= start,
                table.ts_ms < end,
            )
            .order_by(table.ts_ms)
        )
    ).all()
