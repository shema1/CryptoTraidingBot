"""Drift ключових фіч: PSI, поріг «емпіричний нуль», вибір фіч за gain і вимір на синтетичному зсуві (ТЗ §5.7,
T5.8 2/3 і 4/4, рішення 0049)."""

from __future__ import annotations

import dataclasses
from decimal import Decimal
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pytest

from app.ml.artifacts import ArtifactError, LoadedModel
from app.ml.drift import (
    DAY_MS,
    DRIFT_CEILING_SHARE,
    DRIFT_MIN_CURRENT_ROWS,
    DRIFT_MIN_NULL_WINDOWS,
    DRIFT_MIN_REFERENCE_ROWS,
    DRIFT_NULL_STEP_MS,
    DRIFT_WINDOW_MS,
    MEASURED,
    PSI_WARNING,
    REASON_CURRENT_ROWS,
    REASON_NO_GAIN,
    REASON_REFERENCE_ROWS,
    REASON_SCHEMA_MISMATCH,
    UNMEASURABLE,
    DriftMeasurement,
    FeatureDrift,
    bin_shares,
    current_window,
    drift_threshold,
    feature_gains,
    key_features,
    measure_drift,
    null_psi,
    null_windows,
    population_stability_index,
    psi_ceiling,
    psi_decimal,
    quantile_edges,
    recipe_window,
)
from app.ml.features import FEATURE_LOOKBACK_BARS, HOUR_MS, CandleBar, SymbolData, feature_columns
from app.ml.meta_model import SIDE_COLUMN

pytestmark = pytest.mark.unit

COLUMNS = feature_columns(())
T0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z — північ UTC
# Еталон — 120 діб: 91 вікно емпіричного нуля (мінімум — `DRIFT_MIN_NULL_WINDOWS`).
REF_DAYS = 120
REF_ROWS = REF_DAYS * 24
CUR_ROWS = DRIFT_WINDOW_MS // HOUR_MS


# --------------------------------------------------------------------------- PSI


def test_same_distribution_gives_psi_near_zero_and_a_shift_gives_more_than_the_warning() -> None:
    rng = np.random.default_rng(7)
    reference = rng.normal(0.0, 1.0, 5000)
    same = rng.normal(0.0, 1.0, 2000)
    small = rng.normal(0.1, 1.0, 2000)
    shifted = rng.normal(1.0, 1.0, 2000)
    assert population_stability_index(reference, same) < 0.02
    assert population_stability_index(reference, small) < 0.1
    assert population_stability_index(reference, shifted) > float(PSI_WARNING)


def test_psi_matches_the_formula_on_known_bins() -> None:
    reference = np.arange(10, dtype=np.float64)  # межі 0, 1, …, 8: по одному значенню в кошику
    current = np.array([0.0] * 5 + [9.0] * 5)
    edges = quantile_edges(reference)
    expected = bin_shares(reference, edges)
    actual = bin_shares(current, edges)
    assert expected.tolist() == [0.1] * 10
    assert actual.tolist() == [0.5] + [0.0] * 8 + [0.5]
    floor = np.maximum(actual, 1e-4)
    manual = float(np.sum((floor - expected) * np.log(floor / expected)))
    assert population_stability_index(reference, current) == pytest.approx(manual)


def test_empty_bins_are_floored_so_psi_stays_finite() -> None:
    reference = np.linspace(0.0, 1.0, 1000)
    current = np.full(100, 5.0)  # усе в останньому кошику
    value = population_stability_index(reference, current)
    assert np.isfinite(value)
    assert value > 1.0


def test_repeated_edges_merge_bins_of_a_discrete_feature() -> None:
    reference = np.array([0.0] * 80 + [1.0] * 20)
    edges = quantile_edges(reference)
    assert edges.tolist() == [0.0, 1.0]
    assert bin_shares(np.array([0.0, 1.0, 1.0, 1.0]), edges).tolist() == [0.25, 0.75, 0.0]


def test_psi_rejects_empty_or_non_finite_samples() -> None:
    with pytest.raises(ValueError, match="еталон"):
        quantile_edges(np.array([]))
    with pytest.raises(ValueError, match="еталон"):
        quantile_edges(np.array([1.0, np.nan]))
    with pytest.raises(ValueError, match="вибірка"):
        bin_shares(np.array([np.inf]), np.array([0.5]))


def test_threshold_is_compared_with_the_stored_rounded_value() -> None:
    assert psi_decimal(0.2500004) == Decimal("0.250000")
    assert not _measured(Decimal("0.25")).breach
    assert _measured(Decimal("0.250001")).breach
    with pytest.raises(ValueError, match="PSI"):
        psi_decimal(float("nan"))


def test_unmeasurable_has_no_verdict() -> None:
    result = DriftMeasurement(UNMEASURABLE, REASON_NO_GAIN, (), 0, 0, (0, 1), (0, 1))
    assert result.breach is None
    assert result.max_psi is None
    with pytest.raises(ValueError, match="причина"):
        DriftMeasurement(UNMEASURABLE, None, (), 0, 0, (0, 1), (0, 1))
    with pytest.raises(ValueError, match="MEASURED без"):
        DriftMeasurement(MEASURED, None, (), 0, 0, (0, 1), (0, 1), DRIFT_MIN_NULL_WINDOWS)
    features = _measured(Decimal("0.1")).features
    with pytest.raises(ValueError, match="замало вікон"):
        DriftMeasurement(MEASURED, None, features, 1, 1, (0, 1), (0, 1), DRIFT_MIN_NULL_WINDOWS - 1)
    with pytest.raises(ValueError, match="невідома причина"):
        DriftMeasurement(UNMEASURABLE, "made_up", (), 0, 0, (0, 1), (0, 1))


def _measured(*values: Decimal, null_p95: Decimal = Decimal("0.1")) -> DriftMeasurement:
    threshold = max(PSI_WARNING, null_p95)
    features = tuple(
        FeatureDrift(f"f{index}", 1.0, value, 10, null_p95, threshold, CEILING) for index, value in enumerate(values)
    )
    return DriftMeasurement(MEASURED, None, features, 1, 1, (0, 1), (0, 1), DRIFT_MIN_NULL_WINDOWS)


CEILING = Decimal("8.283089")  # 10 рівних кошиків: уся вибірка в одному


def test_psi_ceiling_is_the_whole_sample_in_one_bin_and_flags_a_saturated_threshold() -> None:
    assert psi_ceiling(np.arange(10, dtype=np.float64)) == CEILING
    assert psi_ceiling(np.arange(10, dtype=np.float64)) == psi_decimal(
        population_stability_index(np.arange(10, dtype=np.float64), np.zeros(5))
    )
    near = DRIFT_CEILING_SHARE * CEILING
    assert FeatureDrift("x", 1.0, Decimal("0.1"), 10, near, near, CEILING).near_ceiling is True
    below = near - Decimal("0.000001")
    assert FeatureDrift("x", 1.0, Decimal("0.1"), 10, below, below, CEILING).near_ceiling is False


# --------------------------------------------------------------------------- емпіричний нуль (T5.8 4/4)


def test_null_windows_step_back_a_day_from_the_reference_end_and_stay_inside_it() -> None:
    start = T0 + 5 * HOUR_MS  # еталон не з півночі: вікна прив'язані до кінця
    end = start + 32 * DAY_MS
    windows = null_windows((start, end))
    assert windows == tuple((e - DRIFT_WINDOW_MS, e) for e in (end - 2 * DAY_MS, end - DAY_MS, end))
    assert DRIFT_NULL_STEP_MS == DAY_MS
    assert null_windows((start, start + DRIFT_WINDOW_MS - 1)) == ()
    with pytest.raises(ValueError, match="еталон"):
        null_windows((end, start))


def test_null_psi_uses_the_reference_bins_and_skips_windows_with_too_few_rows() -> None:
    hours = 40 * 24
    entries = T0 + np.arange(hours, dtype=np.int64) * HOUR_MS
    values = np.arange(hours, dtype=np.float64)  # зростає: кожне вікно лягає в свої кошики
    windows = null_windows((T0, T0 + hours * HOUR_MS))
    full = null_psi(values, entries, windows)
    assert full.size == len(windows) == 11
    first = values[: DRIFT_WINDOW_MS // HOUR_MS]
    assert full[0] == pytest.approx(population_stability_index(values, first))
    # Дірка в рядках перших вікон: вікна з менш ніж `DRIFT_MIN_CURRENT_ROWS` рядками не рахуються.
    keep = (entries < T0 + 2 * DAY_MS) | (entries >= T0 + 20 * DAY_MS)
    sparse = null_psi(values[keep], entries[keep], windows)
    kept = entries[keep]
    expected = sum(1 for a, b in windows if int(np.count_nonzero((kept >= a) & (kept < b))) >= DRIFT_MIN_CURRENT_ROWS)
    assert 0 < sparse.size == expected < full.size
    with pytest.raises(ValueError, match="зростанням"):
        null_psi(values[::-1], entries[::-1], windows)


def test_threshold_is_the_floor_or_the_null_p95_whichever_is_higher() -> None:
    low = np.full(100, 0.05)
    assert drift_threshold(low) == (Decimal("0.050000"), PSI_WARNING)
    high = np.linspace(0.0, 1.0, 101)  # p95 лінійно — 0.95
    assert drift_threshold(high) == (Decimal("0.950000"), Decimal("0.950000"))
    with pytest.raises(ValueError, match="вікон"):
        drift_threshold(np.array([]))


def test_breach_is_psi_above_the_own_threshold_of_the_feature() -> None:
    assert _measured(Decimal("0.5"), null_p95=Decimal("0.6")).breach is False
    assert _measured(Decimal("0.6"), null_p95=Decimal("0.6")).breach is False
    assert _measured(Decimal("0.600001"), null_p95=Decimal("0.6")).breach is True
    assert _measured(Decimal("0.1"), Decimal("0.7"), null_p95=Decimal("0.6")).breach is True
    with pytest.raises(ValueError, match="поріг"):
        FeatureDrift("x", 1.0, Decimal("0.3"), 10, Decimal("0.6"), PSI_WARNING, CEILING)
    with pytest.raises(ValueError, match="поріг"):
        FeatureDrift("x", 1.0, Decimal("0.3"), 10, Decimal("0.1"), Decimal("0.1"), CEILING)


# --------------------------------------------------------------------------- ключові фічі


def test_key_features_are_the_five_largest_positive_gains_ties_by_column_order() -> None:
    gains = {"a": 1.0, "b": 5.0, "c": 0.0, "d": 3.0, "e": 3.0, "f": 2.0, "g": 4.0, "h": 0.5}
    assert key_features(gains) == ("b", "g", "d", "e", "f")
    assert key_features({"a": 0.0, "b": 0.0}) == ()
    assert key_features({"a": 1.0, SIDE_COLUMN: 9.0}) == ("a",)


def test_feature_gains_map_the_booster_by_position_without_the_side_column() -> None:
    columns = ("x0", "x1", "x2")
    rng = np.random.default_rng(3)
    matrix = rng.normal(size=(400, 4))
    labels = (matrix[:, 1] > 0).astype(np.int32)  # мітку визначає лише x1
    booster = _booster(matrix, labels)
    gains = feature_gains(_loaded("meta", columns, booster))
    assert set(gains) == set(columns)
    assert key_features(gains)[0] == "x1"
    assert gains["x1"] > 10 * max(gains["x0"], gains["x2"])


def test_feature_gains_refuse_rule_only_and_a_booster_of_another_width() -> None:
    columns = ("x0", "x1", "x2")
    rng = np.random.default_rng(4)
    matrix = rng.normal(size=(200, 3))
    booster = _booster(matrix, (matrix[:, 0] > 0).astype(np.int32))
    with pytest.raises(ArtifactError, match="gain"):
        feature_gains(_loaded("meta", columns, booster))  # meta чекає колонки + side_long
    assert set(feature_gains(_loaded("direct", columns, booster))) == set(columns)
    with pytest.raises(ArtifactError, match="LightGBM"):
        feature_gains(_loaded("rule_only", columns, None))


def _booster(matrix: np.ndarray, labels: np.ndarray) -> lgb.Booster:
    model = lgb.LGBMClassifier(
        n_estimators=10, num_leaves=4, deterministic=True, n_jobs=1, verbosity=-1, random_state=1
    )
    model.fit(matrix, labels)
    booster = model.booster_
    assert isinstance(booster, lgb.Booster)
    return booster


def _loaded(label_type: str, columns: tuple[str, ...], booster: lgb.Booster | None) -> LoadedModel:
    metadata = {"label_type": label_type, "recipe": {"feature_columns": list(columns)}}
    return LoadedModel(directory=Path("."), metadata=metadata, booster=booster, calibrator=None)


# --------------------------------------------------------------------------- вимір


def _walk(start_ms: int, sigmas: list[float], seed: int) -> tuple[CandleBar, ...]:
    """Годинні свічки підряд від `start_ms`: лог-доходність свічки `i` з розкидом `sigmas[i]`."""
    rng = np.random.default_rng(seed)
    price = 100.0
    bars: list[CandleBar] = []
    for index, sigma in enumerate(sigmas):
        step = float(rng.normal(0.0, sigma))
        close = price * float(np.exp(step))
        spread = abs(step) + sigma / 2
        bars.append(
            CandleBar(
                open_time_ms=start_ms + index * HOUR_MS,
                open=price,
                high=max(price, close) * (1 + spread),
                low=min(price, close) * (1 - spread),
                close=close,
                volume=1000.0 + float(rng.uniform(0, 100)),
            )
        )
        price = close
    return tuple(bars)


# Еталон: перші REF_ROWS входів після прогріву; поточне вікно — останні 30 діб. Рядок входу `t` = свічка `t-1`.
REF_START = T0 + FEATURE_LOOKBACK_BARS * HOUR_MS
REF_END = REF_START + REF_ROWS * HOUR_MS
CUR_START = REF_END + FEATURE_LOOKBACK_BARS * HOUR_MS
CUR_END = CUR_START + CUR_ROWS * HOUR_MS
TOTAL_BARS = (CUR_END - T0) // HOUR_MS - 1  # остання свічка — `CUR_END − 2h`: вхід `CUR_END − 1h`


def _series(calm: float, volatile: float) -> SymbolData:
    switch = (CUR_START - T0) // HOUR_MS - FEATURE_LOOKBACK_BARS // 2
    sigmas = [calm if index < switch else volatile for index in range(TOTAL_BARS)]
    return SymbolData(candles=_walk(T0, sigmas, seed=11))


VOL_GAINS = dict.fromkeys(COLUMNS, 0.0) | {"atr_pct": 9.0, "ret_std_24": 8.0, "hl_range": 7.0}


def _measure(data: SymbolData, *, gains: dict[str, float] = VOL_GAINS, columns: tuple[str, ...] = COLUMNS):  # type: ignore[no-untyped-def]
    return measure_drift(
        columns=columns,
        gains=gains,
        reference=data,
        current=data,
        reference_ms=(REF_START, REF_END),
        current_ms=(CUR_START, CUR_END),
    )


@pytest.fixture(scope="module")
def shifted() -> SymbolData:
    return _series(calm=0.004, volatile=0.02)


@pytest.fixture(scope="module")
def steady() -> SymbolData:
    return _series(calm=0.004, volatile=0.004)


def test_synthetic_volatility_shift_breaches_the_warning_on_key_features(shifted: SymbolData) -> None:
    result = _measure(shifted)
    assert result.outcome == MEASURED
    assert [item.name for item in result.features] == ["atr_pct", "ret_std_24", "hl_range"]
    assert result.reference_rows >= DRIFT_MIN_REFERENCE_ROWS
    assert result.current_rows == CUR_ROWS
    assert all(item.psi > item.threshold for item in result.features)
    assert result.breach is True
    assert result.null_windows == REF_DAYS - DRIFT_WINDOW_MS // DAY_MS + 1
    details = result.details()
    assert details["features"][0]["name"] == "atr_pct"
    assert set(details["features"][0]) == {"name", "gain", "psi", "bins", "null_p95", "threshold", "psi_ceiling"}
    assert (details["null_quantile"], details["null_windows"]) == ("0.95", result.null_windows)


SLOW_GAINS = dict.fromkeys(COLUMNS, 0.0) | {"atr_pct_1d": 9.0, "ret_1d": 8.0, "atr_pct_4h": 6.0}


def test_slow_feature_exceeds_the_fixed_floor_in_a_steady_regime_but_not_its_empirical_null(
    steady: SymbolData,
) -> None:
    """Рішення власника 0049 (T5.8 4/4): без зсуву автокорельована фіча старшого ТФ дає PSI вище 0.25, а нуль з
    власного еталона піднімає її поріг. Хибні порушення це зменшує, але не прибирає: у цьому ряду `atr_pct_1d` усе
    одно вище свого порогу (залишковий ризик записано в 0049)."""
    result = _measure(steady, gains=SLOW_GAINS)
    features = {item.name: item for item in result.features}
    ret_1d = features["ret_1d"]
    assert ret_1d.psi > PSI_WARNING
    assert ret_1d.threshold == ret_1d.null_p95 > ret_1d.psi
    assert ret_1d.breach is False
    assert features["atr_pct_1d"].threshold > PSI_WARNING


def test_thresholds_depend_only_on_the_reference(steady: SymbolData, shifted: SymbolData) -> None:
    """Ряди збігаються до зсуву (той самий seed), тож нуль однаковий: поточне вікно на поріг не впливає."""
    calm, moved = _measure(steady), _measure(shifted)
    assert [(item.name, item.null_p95, item.threshold) for item in calm.features] == [
        (item.name, item.null_p95, item.threshold) for item in moved.features
    ]
    assert calm.breach is False
    assert moved.breach is True


def test_reference_too_short_for_the_null_is_unmeasurable(steady: SymbolData) -> None:
    days = DRIFT_WINDOW_MS // DAY_MS + DRIFT_MIN_NULL_WINDOWS - 1  # рівно мінімум вікон
    enough = measure_drift(
        columns=COLUMNS,
        gains=VOL_GAINS,
        reference=steady,
        current=steady,
        reference_ms=(REF_START, REF_START + days * DAY_MS),
        current_ms=(CUR_START, CUR_END),
    )
    assert (enough.outcome, enough.null_windows) == (MEASURED, DRIFT_MIN_NULL_WINDOWS)
    short = measure_drift(
        columns=COLUMNS,
        gains=VOL_GAINS,
        reference=steady,
        current=steady,
        reference_ms=(REF_START, REF_START + (days - 1) * DAY_MS),
        current_ms=(CUR_START, CUR_END),
    )
    assert (short.outcome, short.reason) == (UNMEASURABLE, REASON_REFERENCE_ROWS)
    assert short.null_windows == DRIFT_MIN_NULL_WINDOWS - 1  # з рядка видно, чому не виміряно
    assert short.breach is None


HOURLY_GAINS = dict.fromkeys(COLUMNS, 0.0) | {"log_ret_1": 9.0, "hl_range": 8.0, "body_ratio": 7.0}


def test_same_regime_does_not_breach(steady: SymbolData) -> None:
    """Без зсуву PSI годинних фіч нижче порогу. Еталон — увесь спокійний відрізок (як `train_range_ms`, що довший
    за 30 діб): на згладжених фічах (ATR, 1d) 30-денне вікно шумить сильніше — ризик хибних попереджень записано в
    рішенні 0049."""
    result = measure_drift(
        columns=COLUMNS,
        gains=HOURLY_GAINS,
        reference=steady,
        current=steady,
        reference_ms=(REF_START, CUR_START),
        current_ms=(CUR_START, CUR_END),
    )
    assert result.outcome == MEASURED
    assert result.max_psi is not None
    assert result.max_psi < PSI_WARNING
    assert result.breach is False


def test_data_after_the_current_window_does_not_change_the_measurement(shifted: SymbolData) -> None:
    """Look-ahead: свічки від кінця вікна (навіть абсурдні) не входять у жоден рядок вікна."""
    base = _measure(shifted)
    last = shifted.candles[-1]
    tail = tuple(CandleBar(last.open_time_ms + step * HOUR_MS, 1e6, 2e6, 1.0, 5e5, 1e9) for step in range(1, 48))
    longer = dataclasses.replace(shifted, candles=shifted.candles + tail)
    assert _measure(longer) == base


def test_too_few_rows_is_unmeasurable_not_a_verdict(shifted: SymbolData) -> None:
    short_current = measure_drift(
        columns=COLUMNS,
        gains=VOL_GAINS,
        reference=shifted,
        current=shifted,
        reference_ms=(REF_START, REF_END),
        current_ms=(CUR_END - (DRIFT_MIN_CURRENT_ROWS - 1) * HOUR_MS, CUR_END),
    )
    assert (short_current.outcome, short_current.reason) == (UNMEASURABLE, REASON_CURRENT_ROWS)
    assert short_current.breach is None
    short_reference = measure_drift(
        columns=COLUMNS,
        gains=VOL_GAINS,
        reference=shifted,
        current=shifted,
        reference_ms=(REF_START, REF_START + 10 * HOUR_MS),
        current_ms=(CUR_START, CUR_END),
    )
    assert short_reference.reason == REASON_REFERENCE_ROWS


def test_other_column_order_is_a_schema_mismatch(steady: SymbolData) -> None:
    columns = tuple(reversed(COLUMNS))
    result = _measure(steady, columns=columns, gains=dict.fromkeys(columns, 1.0))
    assert (result.outcome, result.reason) == (UNMEASURABLE, REASON_SCHEMA_MISMATCH)


def test_model_without_gain_is_unmeasurable(steady: SymbolData) -> None:
    result = _measure(steady, gains=dict.fromkeys(COLUMNS, 0.0))
    assert result.reason == REASON_NO_GAIN


def test_windows_are_utc_days_and_the_recipe_range() -> None:
    day = T0 + 40 * DAY_MS
    assert current_window(day) == (day - DRIFT_WINDOW_MS, day)
    with pytest.raises(ValueError, match="північ"):
        current_window(day + 1)
    assert recipe_window({"train_range_ms": [1, 2]}) == (1, 2)
    for broken in (None, [2, 1], [1], ["1", 2]):
        with pytest.raises(ArtifactError):
            recipe_window({"train_range_ms": broken})
