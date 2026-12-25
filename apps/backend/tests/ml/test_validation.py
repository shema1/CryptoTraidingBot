"""Walk-forward, embargo і hold-out (ТЗ §5.2.4, §5А.6, T2.5)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.data.gaps import GapRange
from app.exchange.types import PositionSide
from app.ml.artifacts import _lgbm_payload
from app.ml.features import (
    HOUR_MS,
    SOURCE_LIQUIDATIONS,
    CandleBar,
    LiquidationBar,
    SymbolData,
    compute_features,
)
from app.ml.meta_model import lgbm_journal_params
from app.ml.trade_sim import (
    DirectClass,
    DirectSample,
    ExitReason,
    MetaSample,
    SimulatedTrade,
    StopPriceSource,
)
from app.ml.validation import (
    DAY_MS,
    DEFAULT_HOLDOUT_FRACTION,
    MIN_TRADES_PER_FOLD,
    MIN_TRAIN_MS,
    TEST_SEGMENT_EXTENDED_MS,
    TEST_SEGMENT_MS,
    HoldoutLimitError,
    HoldoutNotNewerError,
    LabelStats,
    ResearchSplit,
    SampleRow,
    SplitLeakError,
    SplitPurpose,
    TradeCount,
    _opening_no,
    _sealed_holdout,
    build_split,
    early_stopping_problem,
    guard_sample_weights,
    holdout_bounds,
    is_holdout_row,
    label_diagnostics,
    label_overlaps_test,
    reject_holdout,
    require_train_coverage,
    rows_for,
    train_coverage_ms,
)
from app.risk.costs import CostModel
from app.risk.limits import RiskLimits

BTC = "BTC/USDT:USDT"
ETH = "ETH/USDT:USDT"
HOUR = HOUR_MS


def _count(n: int = MIN_TRADES_PER_FOLD) -> TradeCount:
    def count(_start: int, _end: int) -> int:
        return n

    return count


def _split(
    *,
    data_from_ms: int = 0,
    data_to_ms: int = 500 * HOUR,
    horizon_bars: int = 4,
    count_trades: TradeCount | None = None,
    embargo_bars: int | None = None,
    min_train_ms: int = 48 * HOUR,
    test_segment_ms: int = 24 * HOUR,
    test_segment_extended_ms: int = 48 * HOUR,
) -> ResearchSplit:
    return build_split(
        data_from_ms=data_from_ms,
        data_to_ms=data_to_ms,
        horizon_bars=horizon_bars,
        count_trades=_count() if count_trades is None else count_trades,
        embargo_bars=embargo_bars,
        min_train_ms=min_train_ms,
        test_segment_ms=test_segment_ms,
        test_segment_extended_ms=test_segment_extended_ms,
    )


def _row(symbol: str, hour: int, index: int | None = None) -> SampleRow:
    return SampleRow(symbol=symbol, time_ms=hour * HOUR, index=hour if index is None else index)


def _sim(
    *,
    side: PositionSide,
    source: StopPriceSource,
    reason: ExitReason = ExitReason.TAKE_PROFIT,
) -> SimulatedTrade:
    return SimulatedTrade(
        side=side,
        entry_index=0,
        exit_index=1,
        entry_open_time_ms=0,
        exit_open_time_ms=HOUR,
        exit_reason=reason,
        stop_price_source=source,
        reference_entry=Decimal("100"),
        reference_stop=Decimal("90"),
        reference_take_profit=Decimal("110"),
        reference_exit=Decimal("110"),
        entry_fill=Decimal("100"),
        exit_fill=Decimal("110"),
        funding=Decimal("0"),
        loss_per_unit=Decimal("10"),
        net_per_unit=Decimal("1"),
        atr=Decimal("10"),
    )


def test_other_symbol_that_crosses_the_test_is_not_in_train() -> None:
    split = _split()
    fold = split.folds[0]
    # Тест фолду — [48h, 72h), embargo — 4 години до нього.
    eth_inside = _row(ETH, 50)
    btc_inside = _row(BTC, 60, index=3)
    eth_overlap = _row(ETH, 45)
    eth_before = _row(ETH, 43)
    train = rows_for([eth_inside, btc_inside, eth_overlap, eth_before], split, SplitPurpose.TRAIN, fold_index=0)
    assert train == (eth_before,)
    assert label_overlaps_test(eth_inside, split, 0)
    assert label_overlaps_test(eth_overlap, split, 0)
    assert not label_overlaps_test(eth_before, split, 0)
    assert fold.test_start_ms == 48 * HOUR
    assert fold.embargo_start_ms == fold.test_start_ms - 4 * HOUR
    assert eth_inside in rows_for([eth_inside], split, SplitPurpose.TEST, fold_index=0)


def test_later_fold_trains_on_the_earlier_test_except_the_embargo() -> None:
    split = _split()
    early = _row(ETH, 50)
    tail = _row(BTC, 70)
    assert early in rows_for([early], split, SplitPurpose.TEST, fold_index=0)
    assert early in rows_for([early], split, SplitPurpose.TRAIN, fold_index=1)
    assert tail in rows_for([tail], split, SplitPurpose.TEST, fold_index=0)
    assert rows_for([tail], split, SplitPurpose.TRAIN, fold_index=1) == ()
    assert split.folds[1].embargo_start_ms == 68 * HOUR
    assert split.folds[1].train_start_ms == split.data_from_ms


def test_holdout_indexes_never_enter_train_optuna_or_calibration() -> None:
    split = _split()
    holdout = _row(ETH, 400, index=7)
    test_row = _row(BTC, 50, index=1)
    train_row = _row(ETH, 10, index=2)
    universe = [holdout, test_row, train_row]
    assert is_holdout_row(holdout, split)
    for purpose in (
        SplitPurpose.OPTUNA,
        SplitPurpose.CALIBRATION,
        SplitPurpose.THRESHOLDS,
        SplitPurpose.PRIMARY_STRATEGY,
    ):
        chosen = rows_for(universe, split, purpose)
        assert holdout not in chosen
        assert train_row not in chosen
        assert chosen == (test_row,)
        with pytest.raises(SplitLeakError, match="hold-out"):
            reject_holdout(universe, split, purpose=purpose)
    fitting = rows_for(universe, split, SplitPurpose.TRAIN, fold_index=0)
    assert holdout not in fitting
    assert test_row not in fitting
    assert fitting == (train_row,)
    with pytest.raises(SplitLeakError, match="hold-out"):
        reject_holdout([holdout], split, purpose=SplitPurpose.TRAIN)


def test_path_reserve_and_short_tail_are_not_scored() -> None:
    split = _split()
    # Останній тест закінчується раніше за hold-out на горизонт і на хвіст, коротший за відрізок.
    reserve = _row(BTC, split.decision_end_ms // HOUR)
    between = _row(ETH, split.unused_from_ms // HOUR)
    assert reserve.time_ms == split.decision_end_ms
    assert split.decision_end_ms == split.holdout_from_ms - split.horizon_bars * HOUR
    assert between not in rows_for([between], split, SplitPurpose.OPTUNA)
    assert reserve not in rows_for([reserve], split, SplitPurpose.CALIBRATION)
    assert rows_for([between, reserve], split, SplitPurpose.TRAIN, fold_index=0) == ()
    with pytest.raises(SplitLeakError, match="hold-out"):
        reject_holdout([reserve], split, purpose=SplitPurpose.OPTUNA)
    for fold in split.folds:
        last_entry = fold.test_end_ms - HOUR
        assert last_entry + split.horizon_bars * HOUR < split.holdout_from_ms


def test_wider_embargo_excludes_bars_before_the_label_would_reach_the_test() -> None:
    split = _split(embargo_bars=6)
    # Горизонт 4, embargo 6: бар за 5 годин до тесту в тест не дивиться, але в train не входить.
    almost = _row(ETH, 43)
    clear = _row(BTC, 41)
    assert split.folds[0].test_start_ms == 48 * HOUR
    assert not label_overlaps_test(almost, split, 0)
    assert rows_for([almost, clear], split, SplitPurpose.TRAIN, fold_index=0) == (clear,)


def test_fold_extends_until_the_trading_symbol_has_enough_trades() -> None:
    calls: list[tuple[int, int]] = []

    def count(start: int, end: int) -> int:
        calls.append((start, end))
        return 19 if end - start < 48 * HOUR else 20

    short = _split()
    extended = _split(count_trades=count)
    assert all(not fold.extended for fold in short.folds)
    assert len(extended.folds) < len(short.folds)
    assert extended.folds[0].extended
    assert extended.folds[0].test_end_ms - extended.folds[0].test_start_ms == 48 * HOUR
    assert not extended.folds[0].below_min_trades
    assert all(end <= extended.decision_end_ms < extended.holdout_from_ms for _start, end in calls)


def test_exact_minimum_does_not_extend_and_a_short_extension_stays_below() -> None:
    exact = _split(count_trades=_count(20))
    assert all(not fold.extended and not fold.below_min_trades for fold in exact.folds)
    calls: list[tuple[int, int]] = []

    def few(start: int, end: int) -> int:
        calls.append((start, end))
        return 5

    capped = _split(
        data_to_ms=200 * HOUR,
        count_trades=few,
        test_segment_extended_ms=1000 * HOUR,
    )
    assert len(capped.folds) == 1
    fold = capped.folds[0]
    assert fold.extended
    assert fold.below_min_trades
    assert fold.n_trading_trades == 5
    assert fold.test_end_ms == capped.decision_end_ms
    assert fold.test_end_ms < capped.holdout_from_ms
    assert all(end <= capped.decision_end_ms for _start, end in calls)


def test_defaults_are_one_year_then_ninety_days_and_twenty_percent() -> None:
    calls: list[int] = []

    def count(start: int, end: int) -> int:
        calls.append(end - start)
        return MIN_TRADES_PER_FOLD if end - start >= TEST_SEGMENT_EXTENDED_MS else MIN_TRADES_PER_FOLD - 1

    split = build_split(data_from_ms=0, data_to_ms=800 * DAY_MS, horizon_bars=24, count_trades=count)
    assert split.holdout_fraction == DEFAULT_HOLDOUT_FRACTION
    assert split.holdout_from_ms == 640 * DAY_MS
    assert split.min_train_ms == MIN_TRAIN_MS
    assert split.folds[0].test_start_ms == MIN_TRAIN_MS
    assert split.folds[0].extended
    assert split.folds[0].test_end_ms - split.folds[0].test_start_ms == TEST_SEGMENT_EXTENDED_MS
    assert split.embargo_bars == 24
    assert split.min_trades_per_fold == MIN_TRADES_PER_FOLD
    plain = build_split(
        data_from_ms=0,
        data_to_ms=800 * DAY_MS,
        horizon_bars=24,
        count_trades=_count(),
    )
    assert all(not fold.extended for fold in plain.folds)
    assert plain.folds[0].test_end_ms - plain.folds[0].test_start_ms == TEST_SEGMENT_MS
    assert plain == build_split(data_from_ms=0, data_to_ms=800 * DAY_MS, horizon_bars=24, count_trades=_count())


def test_holdout_fraction_is_at_least_the_request_and_rejects_the_rest() -> None:
    start, end = holdout_bounds(0, 10 * HOUR, fraction=Decimal("0.15"))
    assert start == 8 * HOUR
    assert end == 10 * HOUR
    assert end - start >= int(Decimal(10 * HOUR) * Decimal("0.15"))
    with pytest.raises(ValueError, match="15–20%"):
        holdout_bounds(0, 500 * HOUR, fraction=Decimal("0.14"))
    with pytest.raises(ValueError, match="15–20%"):
        holdout_bounds(0, 500 * HOUR, fraction=Decimal("0.21"))
    with pytest.raises(TypeError):
        holdout_bounds(0, 500 * HOUR, fraction=0.2)  # type: ignore[arg-type]


def test_embargo_shorter_than_the_horizon_is_rejected() -> None:
    with pytest.raises(ValueError, match="embargo"):
        _split(embargo_bars=3)
    with pytest.raises(ValueError, match="історія"):
        _split(data_to_ms=80 * HOUR)


def test_sample_weights_refuse_test_and_holdout_rows() -> None:
    split = _split()
    train = (_row(ETH, 10), _row(BTC, 20))
    assert guard_sample_weights(train, split, 0) == train
    with pytest.raises(SplitLeakError, match="train"):
        guard_sample_weights((*train, _row(ETH, 50)), split, 0)
    with pytest.raises(SplitLeakError, match="train"):
        guard_sample_weights((_row(BTC, 400),), split, 0)


def test_label_diagnostics_record_last_stop_and_both_targets() -> None:
    stopped = _sim(side=PositionSide.LONG, source=StopPriceSource.LAST, reason=ExitReason.STOP_LOSS)
    meta = MetaSample(symbol=BTC, label=0, trade=stopped)
    direct = DirectSample(
        symbol=ETH,
        entry_index=0,
        label=DirectClass.FLAT,
        both_reached_tp=True,
        long_trade=_sim(side=PositionSide.LONG, source=StopPriceSource.LAST),
        short_trade=_sim(side=PositionSide.SHORT, source=StopPriceSource.MARK),
    )
    marked = _sim(side=PositionSide.LONG, source=StopPriceSource.MARK, reason=ExitReason.TIME_STOP)
    clean = MetaSample(symbol=BTC, label=0, trade=marked)
    stats = label_diagnostics([meta, direct, clean])
    assert stats == LabelStats(n_labels=3, n_last_stop=2, n_both_reached_tp=1)
    assert stats.last_stop_share == Decimal(2) / Decimal(3)
    assert label_diagnostics([]).last_stop_share is None


def test_train_coverage_does_not_see_a_gap_in_the_test_or_the_holdout() -> None:
    split = _split()
    lo, hi = train_coverage_ms(split, 0)
    assert (lo, hi) == (0, split.folds[0].embargo_start_ms)
    require_train_coverage(split, 0, lo, hi)

    def columns(gap: GapRange, end: int) -> tuple[str, ...]:
        points = tuple(LiquidationBar(stamp, 0.0, 0.0) for stamp in range(0, end, HOUR))
        data = SymbolData(
            candles=(CandleBar(0, 100.0, 100.0, 100.0, 100.0, 1.0),),
            liquidations=points,
            gaps={SOURCE_LIQUIDATIONS: (gap,)},
        )
        rows = compute_features(
            {BTC: data},
            enabled_sources=frozenset({SOURCE_LIQUIDATIONS}),
            coverage_start_ms=lo,
            coverage_end_ms=end,
        )
        return rows.columns

    test_gap = GapRange(50 * HOUR, 51 * HOUR)
    assert "liq_ratio" in columns(test_gap, hi)
    assert "liq_ratio" not in columns(test_gap, split.folds[0].test_end_ms)
    holdout_gap = GapRange(split.holdout_from_ms, split.holdout_from_ms + HOUR)
    assert "liq_ratio" in columns(holdout_gap, hi)
    assert "liq_ratio" not in columns(holdout_gap, split.holdout_from_ms + HOUR)
    with pytest.raises(SplitLeakError, match="покриття"):
        require_train_coverage(split, 0, lo, split.folds[0].test_end_ms)
    with pytest.raises(SplitLeakError, match="покриття"):
        require_train_coverage(split, 0, lo, split.holdout_to_ms)


def test_the_line_keeps_one_sealed_holdout_until_a_shift() -> None:
    assert _sealed_holdout((), ()) is None
    assert _sealed_holdout(((400, 500),), ()) == (400, 500)
    with pytest.raises(SplitLeakError, match="кілька"):
        _sealed_holdout(((400, 500), (425, 500)), ())
    assert _sealed_holdout(((400, 500),), ((500, 600, 1),)) == (500, 600)
    # Зсув — новіший експеримент: старе вікно відпускається без жодного відкриття.
    assert _sealed_holdout(((400, 500), (500, 625)), ()) == (500, 625)
    assert _sealed_holdout(((400, 500), (500, 625)), ((400, 500, 1), (400, 500, 2))) == (500, 625)


def test_opening_counter_stops_at_two_and_a_shift_must_be_newer() -> None:
    assert _opening_no((), 0, 10) == 1
    assert _opening_no(((0, 10, 1),), 0, 10) == 2
    with pytest.raises(HoldoutLimitError):
        _opening_no(((0, 10, 1), (0, 10, 2)), 0, 10)
    with pytest.raises(HoldoutNotNewerError):
        _opening_no(((0, 10, 1),), 5, 12)
    assert _opening_no(((0, 10, 2),), 10, 20) == 1
    with pytest.raises(HoldoutNotNewerError):
        _opening_no(((0, 10, 1), (10, 20, 1)), 0, 10)


def test_unaligned_row_and_unknown_purpose_are_rejected() -> None:
    split = _split()
    with pytest.raises(ValueError, match="вирівнян"):
        rows_for([SampleRow(symbol=BTC, time_ms=1, index=0)], split, SplitPurpose.TRAIN, fold_index=0)
    with pytest.raises(ValueError, match="призначення"):
        rows_for([], split, "live")
    with pytest.raises(ValueError, match="fold_index"):
        rows_for([], split, SplitPurpose.OPTUNA, fold_index=0)


@given(hour=st.integers(min_value=0, max_value=499), symbol=st.sampled_from((BTC, ETH)))
@settings(max_examples=50)
def test_no_symbol_crosses_from_the_test_or_the_holdout_into_train(hour: int, symbol: str) -> None:
    split = _split()
    row = SampleRow(symbol=symbol, time_ms=hour * HOUR, index=hour)
    if is_holdout_row(row, split):
        assert rows_for([row], split, SplitPurpose.OPTUNA) == ()
        assert rows_for([row], split, SplitPurpose.CALIBRATION) == ()
        with pytest.raises(SplitLeakError):
            reject_holdout([row], split, purpose=SplitPurpose.THRESHOLDS)
    for fold in split.folds:
        fitting = rows_for([row], split, SplitPurpose.TRAIN, fold_index=fold.index)
        overlaps = fold.test_start_ms <= row.time_ms < fold.test_end_ms or label_overlaps_test(row, split, fold.index)
        if overlaps or is_holdout_row(row, split):
            assert fitting == ()


# --- 4h (рішення 0025, T2.19) -------------------------------------------------------------------------------------

H4 = 4 * HOUR


def _split_4h(**overrides: object) -> ResearchSplit:
    values: dict[str, object] = {
        "data_from_ms": 0,
        "data_to_ms": 2000 * HOUR,
        "horizon_bars": 4,
        "count_trades": _count(),
        "min_train_ms": 192 * HOUR,
        "test_segment_ms": 96 * HOUR,
        "test_segment_extended_ms": 192 * HOUR,
        "bar_ms": H4,
    }
    values.update(overrides)
    return build_split(**values)  # type: ignore[arg-type]


def test_four_hour_split_counts_horizon_and_embargo_in_four_hour_bars() -> None:
    split = _split_4h()
    assert split.bar_ms == H4
    assert split.holdout_from_ms % H4 == 0
    # Запас шляху перед hold-out і embargo — у свічках ТФ: 4 свічки по 4h = 16 год, не 4 год.
    assert split.decision_end_ms == split.holdout_from_ms - 4 * H4
    for fold in split.folds:
        assert fold.embargo_start_ms == fold.test_start_ms - 4 * H4
        assert fold.test_start_ms % H4 == 0


def test_four_hour_label_reaching_the_test_is_never_train() -> None:
    split = _split_4h()
    fold = split.folds[1]
    # Рядок 4h за 3 свічки до тесту: мітка (4 свічки) дочитує тест — embargo його не пускає в train.
    near = SampleRow(symbol=BTC, time_ms=fold.test_start_ms - 3 * H4, index=0)
    far = SampleRow(symbol=BTC, time_ms=fold.embargo_start_ms - H4, index=1)
    assert label_overlaps_test(near, split, fold.index)
    assert rows_for([near, far], split, SplitPurpose.TRAIN, fold_index=fold.index) == (far,)


def test_four_hour_split_rejects_rows_off_the_four_hour_grid() -> None:
    split = _split_4h()
    off_grid = SampleRow(symbol=BTC, time_ms=split.folds[0].test_start_ms + HOUR, index=0)
    with pytest.raises(ValueError, match="вирівняний"):
        is_holdout_row(off_grid, split)


def test_only_one_and_four_hour_bars_are_supported() -> None:
    with pytest.raises(ValueError, match="1h або 4h"):
        _split_4h(bar_ms=2 * HOUR)


def test_four_hour_holdout_bounds_align_to_the_bar() -> None:
    start, end = 0, 1001 * H4
    holdout_from, holdout_to = holdout_bounds(start, end, bar_ms=H4)
    assert holdout_to == end
    assert holdout_from % H4 == 0
    assert holdout_to - holdout_from >= (end - start) * DEFAULT_HOLDOUT_FRACTION
    with pytest.raises(ValueError, match="вирівняні"):
        holdout_bounds(start, end + HOUR, bar_ms=H4)


def test_same_window_gives_the_same_holdout_on_one_and_four_hours() -> None:
    """Варіанти 4h ділять запечатаний hold-out лінії 1h (рішення 0025), якщо межі кратні 4h."""
    start, end = 0, 9000 * H4
    assert holdout_bounds(start, end) == holdout_bounds(start, end, bar_ms=H4)


# ---------------------------------------------------------------- налаштування бектесту в журналі (T2.18)


def _research_limits() -> RiskLimits:
    return RiskLimits(
        min_equity_usd=Decimal("100"),
        max_notional_per_symbol_usd=Decimal("50000"),
        max_funding_rate_abs=Decimal("0.003"),
    )


def test_backtest_settings_roundtrip_every_limit_as_text() -> None:
    from app.ml.validation import BacktestSettings, backtest_from_payload, backtest_payload

    limits = _research_limits()
    payload = backtest_payload(limits=limits, initial_equity=Decimal("10000"), maintenance_margin_rate=Decimal("0.01"))
    assert payload["initial_equity"] == "10000"
    assert payload["maintenance_margin_rate"] == "0.01"
    # Семантика бектесту (рішення 0056, T2.23): 2 — сигнал свічки виходу за open не входить.
    assert payload["semantics"] == 2
    # Кожне поле лімітів — у журналі: допуск hold-out проганяє бектест рівно з ними.
    assert set(payload["limits"]) == set(RiskLimits.model_fields)
    assert payload["limits"]["risk_per_trade_pct"] == "0.005"
    assert payload["limits"]["max_open_positions"] == 3
    assert payload["limits"]["max_funding_rate_abs"] == "0.003"
    restored = backtest_from_payload(payload)
    assert restored == BacktestSettings(
        limits=limits, initial_equity=Decimal("10000"), maintenance_margin_rate=Decimal("0.01")
    )
    no_funding = RiskLimits(min_equity_usd=Decimal("1"), max_notional_per_symbol_usd=Decimal("1"))
    stored = backtest_payload(limits=no_funding, initial_equity=Decimal("1"), maintenance_margin_rate=Decimal("0.5"))
    assert stored["limits"]["max_funding_rate_abs"] is None
    assert backtest_from_payload(stored).limits == no_funding


@pytest.mark.parametrize(
    "mutate",
    [
        lambda p: p.pop("limits"),
        lambda p: p.pop("initial_equity"),
        lambda p: p.update(extra="1"),
        lambda p: p["limits"].pop("max_drawdown_pct"),
        lambda p: p["limits"].update(unknown="1"),
        lambda p: p["limits"].update(max_drawdown_pct=0.1),
        lambda p: p["limits"].update(max_open_positions="3"),
        lambda p: p.update(initial_equity="-1"),
        lambda p: p.update(maintenance_margin_rate="abc"),
        lambda p: p["limits"].update(risk_per_trade_pct="0.5"),
        # Журнал до T2.23 семантики не має: бектест входив на свічці виходу за open (рішення 0056).
        lambda p: p.pop("semantics"),
        lambda p: p.update(semantics=1),
        lambda p: p.update(semantics=3),
        lambda p: p.update(semantics="2"),
        lambda p: p.update(semantics=True),
    ],
)
def test_backtest_settings_refuse_a_broken_payload(mutate: Any) -> None:
    from app.ml.validation import backtest_from_payload, backtest_payload

    payload = backtest_payload(
        limits=_research_limits(), initial_equity=Decimal("10000"), maintenance_margin_rate=Decimal("0.01")
    )
    mutate(payload)
    with pytest.raises(ValueError, match="журнал"):
        backtest_from_payload(payload)


def test_only_the_current_backtest_semantics_is_current() -> None:
    from app.ml.backtest import BACKTEST_SEMANTICS
    from app.ml.validation import backtest_payload, is_current_backtest

    payload = backtest_payload(
        limits=_research_limits(), initial_equity=Decimal("10000"), maintenance_margin_rate=Decimal("0.01")
    )
    assert BACKTEST_SEMANTICS == 2
    assert is_current_backtest(payload) is True
    old = {key: value for key, value in payload.items() if key != "semantics"}
    assert is_current_backtest(old) is False
    assert is_current_backtest({**payload, "semantics": 1}) is False
    assert is_current_backtest({**payload, "semantics": True}) is False
    assert is_current_backtest(None) is False
    assert is_current_backtest("2") is False


def test_costs_roundtrip_through_the_journal() -> None:
    from app.ml.validation import costs_from_payload, costs_payload

    for costs in (
        CostModel(),
        CostModel(slippage_sl_atr=Decimal("0.2"), slippage_sl_bps=Decimal("3"), taker_fee_rate=Decimal("0.0007")),
    ):
        assert costs_from_payload(costs_payload(costs)) == costs


@pytest.mark.parametrize(
    "mutate",
    [
        lambda p: p.pop("taker_fee_rate"),
        lambda p: p.update(extra="1"),
        lambda p: p.update(taker_fee_rate=0.000605),
        lambda p: p.update(taker_fee_rate=1),
        lambda p: p.update(taker_fee_rate=None),
        lambda p: p.update(slippage_entry_atr=None),
        lambda p: p.update(taker_fee_rate="NaN"),
        lambda p: p.update(slippage_tp_atr="Infinity"),
        lambda p: p.update(maker_fee_rate="abc"),
        lambda p: p.update(slippage_sl_atr="-0.1"),
    ],
)
def test_costs_refuse_a_broken_payload(mutate: Any) -> None:
    from app.ml.validation import costs_from_payload, costs_payload

    payload = costs_payload(CostModel())
    mutate(payload)
    with pytest.raises(ValueError, match="журнал"):
        costs_from_payload(payload)
    broken: tuple[object, ...] = (None, "costs", [])
    for missing in broken:
        with pytest.raises(ValueError, match="журнал"):
            costs_from_payload(missing)


def test_cheaper_costs_names_every_rate_below_the_base_model() -> None:
    from app.ml.validation import cheaper_costs

    assert cheaper_costs(CostModel()) == ()
    assert cheaper_costs(CostModel().scaled(Decimal(2))) == ()
    # Явний SL, рівний 2× входу, — та сама база; трохи нижчий — дешевший.
    assert cheaper_costs(CostModel(slippage_sl_atr=Decimal("0.10"))) == ()
    assert cheaper_costs(CostModel(slippage_sl_atr=Decimal("0.0999"))) == ("slippage_sl_atr",)
    # Дешевший вхід тягне за собою SL, який рахується як 2× входу.
    assert cheaper_costs(CostModel(slippage_entry_atr=Decimal("0.04"))) == ("slippage_entry_atr", "slippage_sl_atr")
    # Дорожча одна ставка не перекриває дешевшої іншої.
    mixed = CostModel(taker_fee_rate=Decimal("0.01"), maker_fee_rate=Decimal("0.0006"))
    assert cheaper_costs(mixed) == ("maker_fee_rate",)


def test_default_research_settings_can_open_the_holdout() -> None:
    """Дослідження зі стандартними аргументами команди має лишати hold-out доступним (рішення 0067)."""
    from app.ml import research
    from app.ml.validation import BacktestSettings, live_limit_problem

    settings = BacktestSettings(
        limits=research.research_limits(
            min_equity_usd=research.DEFAULT_MIN_EQUITY_USD,
            max_notional_per_symbol_usd=research.DEFAULT_MAX_NOTIONAL_PER_SYMBOL_USD,
        ),
        initial_equity=research.DEFAULT_INITIAL_EQUITY,
        maintenance_margin_rate=research.DEFAULT_MAINTENANCE_MARGIN_RATE,
    )
    assert live_limit_problem(settings) is None


_LGBM = _lgbm_payload(lgbm_journal_params())
_CAP = _LGBM["n_estimators"]


@pytest.mark.parametrize(
    ("params", "blocked"),
    [
        ({}, False),
        ({"lgbm": _LGBM}, False),
        ({"lgbm": _LGBM, "best_iteration": None}, False),
        ({"lgbm": _LGBM, "best_iteration": [_CAP, _CAP, _CAP]}, False),
        ({"lgbm": _LGBM, "best_iteration": [_CAP, _CAP - 1, _CAP]}, True),
        # Однакове у всіх фолдах, але не те число, з яким учитиметься модель допуску.
        ({"lgbm": _LGBM, "best_iteration": [40, 40]}, True),
        # Зіпсований запис: невідомо, скільки дерев бачив G1.
        ({"lgbm": _LGBM, "best_iteration": []}, True),
        ({"lgbm": _LGBM, "best_iteration": _CAP}, True),
        ({"lgbm": _LGBM, "best_iteration": [_CAP, None]}, True),
        ({"lgbm": _LGBM, "best_iteration": [_CAP, str(_CAP)]}, True),
        ({"lgbm": _LGBM, "best_iteration": [float(_CAP)]}, True),
        ({"lgbm": {**_LGBM, "n_estimators": 1}, "best_iteration": [True]}, True),
        ({"best_iteration": [_CAP]}, True),
        ({"lgbm": {"num_leaves": 31}, "best_iteration": [_CAP]}, True),
    ],
)
def test_early_stopping_is_a_problem_unless_every_fold_used_the_recipe_trees(
    params: dict[str, Any], blocked: bool
) -> None:
    assert (early_stopping_problem(params) is not None) is blocked
