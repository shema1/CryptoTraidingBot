"""Правило покриття потоку ордерів (рішення 0060 розділ 4, T2.28).

Відкрита прогалина, рядок години якої в БД є (обсяг архіву не збігся зі свічкою), викидає лише рядки, що читають цю
годину, а джерела на весь фолд не вимикає. Години без рядка чи з RPI-угодами джерело вимикають, як і раніше. Втрати
обмежено: понад 25 % рядків train символу у фолді або понад 24 години прогалин з 2022 року — відмова до запису.
"""

from __future__ import annotations

import dataclasses
import json
from decimal import Decimal
from typing import Any

import numpy as np
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncConnection

from app.data.gaps import GapRange
from app.ml import direct_model, features, meta_model, research_cycle, validation
from app.ml.direct_model import run_direct_experiment, train_direct
from app.ml.features import (
    DERIVATIVE_LAG_MS,
    FEATURE_LOOKBACK_BARS,
    HOUR_MS,
    ORDER_FLOW_BARS,
    SOURCE_LIQUIDATIONS,
    SOURCE_LONG_SHORT,
    SOURCE_OPEN_INTEREST,
    SOURCE_ORDER_FLOW,
    SOURCE_PREMIUM,
    LiquidationBar,
    LongShortPoint,
    OrderFlowBar,
    SymbolData,
    TimedValue,
    compute_features,
    feature_columns,
    order_flow_gap_hours,
    order_flow_row_loss,
    sources_covering,
)
from app.ml.meta_model import run_meta_experiment, train_meta
from app.ml.models import Experiment, ExperimentTrial
from app.ml.optuna_search import OptunaParamsError, run_optuna_study
from app.ml.research_cycle import OrderFlowRefused, run_order_flow_research, run_order_flow_search
from app.ml.strategy import BREAKOUT, SymbolHistory
from app.ml.validation import (
    ORDER_FLOW_COVERAGE_KEY,
    ORDER_FLOW_DIRECT_STAGE,
    ORDER_FLOW_GAP_HOURS_FROM_MS,
    ORDER_FLOW_MAX_GAP_HOURS,
    ORDER_FLOW_MAX_TRAIN_LOSS,
    ORDER_FLOW_META_STAGE,
    ORDER_FLOW_OPTUNA_STAGE,
    ORDER_FLOW_STAGES,
    OrderFlowCoverage,
    OrderFlowFoldRows,
    OrderFlowNotCovered,
    ResearchSplit,
    measure_order_flow_coverage,
    order_flow_coverage_changes,
    order_flow_coverage_problems,
    require_order_flow_features,
    train_coverage_ms,
)
from tests.ml.test_direct_model import _two_folds
from tests.ml.test_meta import _EQUITY, _MARGIN, _SEED, BTC, _wide_limits, _zero_costs
from tests.ml.test_order_flow_research import _common, _flow_data, _stage_one
from tests.ml.test_research_cycle import _TARGET, _sessions, _symbols

HOUR = HOUR_MS
# Рядок `T` читає години `[T − 25h, T − 1h)`, тож година `H` викидає рядки `[H + 2h, H + 25h]`.
_FIRST_READER = DERIVATIVE_LAG_MS + HOUR
_LAST_READER = DERIVATIVE_LAG_MS + ORDER_FLOW_BARS * HOUR


@pytest.fixture(autouse=True)
def _stage(monkeypatch: pytest.MonkeyPatch) -> None:
    """Тестові колонки, вікно вибору й правило лінії — на синтетичних даних, як у `test_order_flow_research.py`."""
    monkeypatch.setattr(features, "ORDER_FLOW_REPLACED_PRICE_COLUMNS", ("ret_std_24", "upper_wick_ratio"))
    books, split = _two_folds()
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_WINDOW_MS", train_coverage_ms(split, split.folds[0].index))
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_SYMBOLS", _symbols(books))
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_META_RULES", {BTC: BREAKOUT})


def _gapped(
    books: tuple[SymbolHistory, ...], *ranges: tuple[int, int], source: str = SOURCE_ORDER_FLOW
) -> dict[str, SymbolData]:
    """Повний потік ордерів з відкритими прогалинами `[від, до)`: рядки годин є, обсяг не збігся зі свічкою."""
    gaps = {source: tuple(GapRange(start, stop) for start, stop in ranges)}
    return {symbol: dataclasses.replace(data, gaps=gaps) for symbol, data in _flow_data(books).items()}


def _eligible(split: ResearchSplit, fold_index: int) -> list[int]:
    """Рядки train фолду, які дають свічки: повне вікно `FEATURE_LOOKBACK_BARS` годин історії."""
    start, end = train_coverage_ms(split, fold_index)
    return [time for time in range(start, end, split.bar_ms) if time >= FEATURE_LOOKBACK_BARS * HOUR]


def _readers(hour: int) -> set[int]:
    return set(range(hour + _FIRST_READER, hour + _LAST_READER + HOUR, HOUR))


def _no_db() -> Any:
    raise AssertionError("до БД не мало дійти")


# ---------------------------------------------------------------- джерело не вимикається


def test_open_gap_with_a_row_keeps_the_source_and_drops_only_its_readers() -> None:
    books, split = _two_folds()
    hour = _eligible(split, 0)[100]
    data = _gapped(books, (hour, hour + HOUR))
    start, end = train_coverage_ms(split, 0)
    assert SOURCE_ORDER_FLOW in sources_covering(data, start_ms=start, end_ms=end)
    rows = compute_features(data, coverage_start_ms=start, coverage_end_ms=end)
    plain = compute_features(_flow_data(books), coverage_start_ms=start, coverage_end_ms=end)
    assert rows.columns == plain.columns
    lost = set(rows.entry_open_time_ms[plain.valid & ~rows.valid].tolist())
    assert lost == _readers(hour)


def test_gap_never_touches_the_rows_that_do_not_read_its_hour() -> None:
    """Look-ahead: рядки до години прогалини (і ті, що її ще не читають) — ті самі числа, що без прогалини."""
    books, split = _two_folds()
    hour = _eligible(split, 0)[100]
    start, end = train_coverage_ms(split, 0)
    rows = compute_features(_gapped(books, (hour, hour + HOUR)), coverage_start_ms=start, coverage_end_ms=end)
    plain = compute_features(_flow_data(books), coverage_start_ms=start, coverage_end_ms=end)
    times = plain.entry_open_time_ms
    for mask in (times < hour + _FIRST_READER, times > hour + _LAST_READER):
        assert mask.any()
        np.testing.assert_array_equal(rows.valid[mask], plain.valid[mask])
        np.testing.assert_array_equal(rows.values[mask], plain.values[mask])


@pytest.mark.parametrize("known", [False, True], ids=["row-missing", "row-missing-and-gap-open"])
def test_hour_without_a_row_still_disables_the_source(known: bool) -> None:
    """Доби немає в архіві або година має RPI-угоди (`load_order_flow` її не віддає): джерело не покриває train."""
    books, split = _two_folds()
    hour = _eligible(split, 0)[100]
    data = _flow_data(books, hole_at=hour)
    if known:
        gaps = {SOURCE_ORDER_FLOW: (GapRange(hour, hour + HOUR),)}
        data = {symbol: dataclasses.replace(item, gaps=gaps) for symbol, item in data.items()}
    start, end = train_coverage_ms(split, 0)
    assert SOURCE_ORDER_FLOW not in sources_covering(data, start_ms=start, end_ms=end)
    with pytest.raises(OrderFlowNotCovered, match="фолду 0"):
        require_order_flow_features(data, _symbols(books), split)


@pytest.mark.parametrize("source", [SOURCE_OPEN_INTEREST, SOURCE_PREMIUM, SOURCE_LONG_SHORT, SOURCE_LIQUIDATIONS])
def test_open_gap_still_disables_the_other_sources(source: str) -> None:
    """Правило змінено лише для потоку ордерів: колонки стадій, які вже є в журналі, мають лишитися тими самими."""
    books, split = _two_folds()
    start, end = train_coverage_ms(split, 0)
    times = range(0, end, HOUR)
    full = dataclasses.replace(
        _flow_data(books)[BTC],
        order_flow=(),
        open_interest=tuple(TimedValue(time, 1_000.0 + time / HOUR) for time in times),
        premium=tuple(TimedValue(time, 0.0001) for time in times),
        long_short=tuple(LongShortPoint(time, 0.5, 0.5) for time in times),
        liquidations=tuple(LiquidationBar(time, 5.0, 7.0) for time in times),
    )
    assert source in sources_covering({BTC: full}, start_ms=start, end_ms=end)
    hour = _eligible(split, 0)[100]
    holed = dataclasses.replace(full, gaps={source: (GapRange(hour, hour + HOUR),)})
    assert source not in sources_covering({BTC: holed}, start_ms=start, end_ms=end)
    rows = compute_features({BTC: holed}, coverage_start_ms=start, coverage_end_ms=end)
    kept = {SOURCE_OPEN_INTEREST, SOURCE_PREMIUM, SOURCE_LONG_SHORT, SOURCE_LIQUIDATIONS} - {source}
    assert rows.columns == feature_columns(kept)


# ---------------------------------------------------------------- підрахунок втрат


def test_row_loss_is_the_mask_of_compute_features() -> None:
    """Підрахунок і модель бачать одну маску: прогалини, відсутній рядок, година без угод, дірка у свічках."""
    books, split = _two_folds()
    first = _eligible(split, 0)[0]
    data = _gapped(books, (first + 50 * HOUR, first + 53 * HOUR), (first + 300 * HOUR, first + 301 * HOUR))[BTC]
    empty, missing = first + 500 * HOUR, first + 700 * HOUR
    flow = tuple(
        OrderFlowBar(bar.ts_ms, 0, 0.0, 0.0) if bar.ts_ms == empty else bar
        for bar in data.order_flow
        if bar.ts_ms != missing
    )
    holed = first + 1500 * HOUR
    data = dataclasses.replace(
        data, order_flow=flow, candles=tuple(bar for bar in data.candles if bar.open_time_ms != holed)
    )
    with_flow = compute_features({BTC: data}, enabled_sources={SOURCE_ORDER_FLOW})
    without = compute_features({BTC: data}, enabled_sources=())
    by_candles, dropped = order_flow_row_loss(data, with_flow.entry_open_time_ms.tolist())
    np.testing.assert_array_equal(by_candles, without.valid)
    np.testing.assert_array_equal(by_candles & ~dropped, with_flow.valid)
    assert not (dropped & ~by_candles).any()
    lost = set(with_flow.entry_open_time_ms[dropped].tolist())
    # Година без угод скасовує лише рядок, для якого вона остання; відсутня — усі рядки, що її читають.
    assert empty + _FIRST_READER in lost
    assert empty + _FIRST_READER + HOUR not in lost
    assert _readers(missing) <= lost


def test_coverage_counts_train_and_oos_rows_of_every_fold() -> None:
    books, split = _two_folds()
    in_train = _eligible(split, 0)[100]
    in_test = split.folds[1].test_start_ms + 40 * HOUR
    data = _gapped(books, (in_train, in_train + HOUR), (in_test, in_test + 2 * HOUR))
    coverage = require_order_flow_features(data, _symbols(books), split)
    assert [(row.symbol, row.fold_index) for row in coverage.rows] == [(BTC, fold.index) for fold in split.folds]
    for row, fold in zip(coverage.rows, split.folds, strict=True):
        assert row.train_rows == len(_eligible(split, fold.index))
        assert row.train_dropped == ORDER_FLOW_BARS
        assert row.oos_rows == (fold.test_end_ms - fold.test_start_ms) // split.bar_ms
    # Прогалина 2 години поспіль у тесті фолду 1: train обох фолдів її не бачить.
    assert [row.oos_dropped for row in coverage.rows] == [0, ORDER_FLOW_BARS + 1]


def test_gap_hours_count_open_gaps_and_missing_rows_once() -> None:
    bars = tuple(OrderFlowBar(index * HOUR, 5, 10.0, 9.0) for index in range(100) if index not in (40, 41))
    data = SymbolData(
        candles=(),
        order_flow=bars,
        gaps={SOURCE_ORDER_FLOW: (GapRange(10 * HOUR, 13 * HOUR), GapRange(41 * HOUR, 43 * HOUR))},
    )
    assert order_flow_gap_hours(data, start_ms=0, end_ms=100 * HOUR) == 6
    assert order_flow_gap_hours(data, start_ms=12 * HOUR, end_ms=41 * HOUR) == 2
    assert order_flow_gap_hours(data, start_ms=50 * HOUR, end_ms=50 * HOUR) == 0


# ---------------------------------------------------------------- межі втрат


def test_loss_limits_are_the_ones_fixed_by_decision_0060() -> None:
    assert Decimal("0.25") == ORDER_FLOW_MAX_TRAIN_LOSS
    assert ORDER_FLOW_MAX_GAP_HOURS == 24
    assert ORDER_FLOW_GAP_HOURS_FROM_MS == 1_640_995_200_000  # 2022-01-01 00:00 UTC


def _coverage(*, rows: int = 400, dropped: int = 0, oos_dropped: int = 0, gap_hours: int = 0) -> OrderFlowCoverage:
    return OrderFlowCoverage(
        rows=(
            OrderFlowFoldRows(BTC, 0, train_rows=rows, train_dropped=dropped, oos_rows=100, oos_dropped=oos_dropped),
        ),
        gap_hours={BTC: gap_hours},
        row_mask_sha256={BTC: "0" * 64},
    )


@pytest.mark.parametrize(
    ("coverage", "refused"),
    [
        (_coverage(dropped=100), False),  # рівно 25 %
        (_coverage(dropped=101), True),
        (_coverage(gap_hours=24), False),
        (_coverage(gap_hours=25), True),
        (_coverage(rows=0), True),  # train символу порожній: частку рахувати ні з чого
        (_coverage(oos_dropped=100), False),  # OOS лише показує звіт
    ],
    ids=["quarter", "over-quarter", "24h", "25h", "no-train-rows", "oos-only"],
)
def test_loss_limits_are_inclusive(coverage: OrderFlowCoverage, refused: bool) -> None:
    problems = order_flow_coverage_problems(coverage)
    assert bool(problems) is refused
    assert all(BTC in problem for problem in problems)


@pytest.mark.asyncio
async def test_train_loss_limit_on_the_rows_of_the_first_fold() -> None:
    """Суцільна прогалина k годин викидає k + 23 рядки: рівно чверть train — ще прогін, на рядок більше — відмова."""
    books, split = _two_folds()
    rows = _eligible(split, 0)
    allowed = len(rows) // 4
    start = rows[200]
    hours = allowed - (ORDER_FLOW_BARS - 1)
    coverage = require_order_flow_features(_gapped(books, (start, start + hours * HOUR)), _symbols(books), split)
    assert (coverage.rows[0].train_rows, coverage.rows[0].train_dropped) == (len(rows), allowed)
    over = _gapped(books, (start, start + (hours + 1) * HOUR))
    with pytest.raises(OrderFlowNotCovered, match="25"):
        require_order_flow_features(over, _symbols(books), split)
    for stage in (run_order_flow_research, run_order_flow_search):
        with pytest.raises(OrderFlowRefused) as refused:
            await stage(_no_db, books, **_common(split, feature_data=over))  # type: ignore[arg-type]
        assert refused.value.kind == "not_covered"


def test_gap_hour_limit_reads_only_hours_from_2022_to_the_holdout(monkeypatch: pytest.MonkeyPatch) -> None:
    books, split = _two_folds()
    # На синтетичній історії (1970) «2022 рік» — тест останнього фолду.
    since = split.folds[-1].test_start_ms
    monkeypatch.setattr(validation, "ORDER_FLOW_GAP_HOURS_FROM_MS", since)
    symbols = _symbols(books)
    before = (since - 30 * HOUR, since)
    sealed = (split.holdout_from_ms, split.holdout_from_ms + 100 * HOUR)
    inside = (since + 10 * HOUR, since + 34 * HOUR)
    coverage = require_order_flow_features(_gapped(books, before, inside, sealed), symbols, split)
    assert coverage.gap_hours == {BTC: 24}
    with pytest.raises(OrderFlowNotCovered, match="25 год"):
        require_order_flow_features(_gapped(books, before, (inside[0], inside[1] + HOUR), sealed), symbols, split)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_gap_over_the_whole_range_is_refused_before_any_write(conn: AsyncConnection) -> None:
    """Потік завантажили раніше за свічки: `data_gaps` закриває весь ряд. Це відмова, а не порожній train і `FAILED`."""
    books, split = _two_folds()
    data = _gapped(books, (0, split.data_to_ms))
    sessions = _sessions(conn)
    with pytest.raises(OrderFlowRefused) as refused:
        await run_order_flow_research(sessions, books, **_common(split, feature_data=data))
    assert refused.value.kind == "not_covered"
    with pytest.raises(OrderFlowRefused) as search:
        await run_order_flow_search(sessions, books, **_common(split, feature_data=data))
    assert search.value.kind == "not_covered"
    async with sessions() as session:
        assert (await session.execute(select(func.count()).select_from(Experiment))).scalar_one() == 0
        assert (await session.execute(select(func.count()).select_from(ExperimentTrial))).scalar_one() == 0


@pytest.mark.asyncio
async def test_experiments_of_order_flow_stages_check_the_loss_themselves() -> None:
    books, split = _two_folds()
    options = _common(split, feature_data=_gapped(books, (0, split.data_to_ms)))
    with pytest.raises(OrderFlowNotCovered):
        await run_direct_experiment(None, books, stage=ORDER_FLOW_DIRECT_STAGE, **options)  # type: ignore[arg-type]
    with pytest.raises(OrderFlowNotCovered):
        await run_meta_experiment(None, books, spec=BREAKOUT, stage=ORDER_FLOW_META_STAGE, **options)  # type: ignore[arg-type]
    with pytest.raises(OrderFlowNotCovered):
        await run_optuna_study(
            None,  # type: ignore[arg-type]
            books,
            spec=BREAKOUT,
            n_trials=1,
            trial_bounds=(1, 30),
            stage=ORDER_FLOW_OPTUNA_STAGE,
            **options,
        )


# ---------------------------------------------------------------- навчання й журнал


def _train_rows(monkeypatch: pytest.MonkeyPatch, module: Any, train: Any) -> tuple[list[set[int]], Any]:
    """Час рядків, на яких вчиться кожен фолд: їх отримує `guard_sample_weights`."""
    seen: list[set[int]] = []
    original = validation.guard_sample_weights

    def spy(rows: Any, split: ResearchSplit, fold_index: int) -> Any:
        seen.append({row.time_ms for row in rows})
        return original(rows, split, fold_index)

    monkeypatch.setattr(module, "guard_sample_weights", spy)
    run = train()
    monkeypatch.setattr(module, "guard_sample_weights", original)
    return seen, run


def test_direct_and_meta_lose_the_same_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """Обидві ролі етапу 1 відкидають рівно ті рядки, які порахував `order_flow_row_loss`, у train і в OOS."""
    books, split = _two_folds()
    options: dict[str, Any] = {
        "split": split,
        "trading_symbol": BTC,
        "limits": _wide_limits(),
        "initial_equity": _EQUITY,
        "maintenance_margin_rate": _MARGIN,
        "seed": _SEED,
        "costs": _zero_costs(),
        "params": _TARGET,
    }
    in_train, in_test = _eligible(split, 0)[300], split.folds[1].test_start_ms + 60 * HOUR
    gapped = _gapped(books, (in_train, in_train + 5 * HOUR), (in_test, in_test + 5 * HOUR))
    times = [bar.open_time_ms for bar in books[0].candles]
    _by_candles, mask = order_flow_row_loss(gapped[BTC], times)
    dropped = {time for time, lost in zip(times, mask.tolist(), strict=True) if lost}
    assert len(dropped) == 2 * (ORDER_FLOW_BARS + 4)

    def direct(data: dict[str, SymbolData]) -> Any:
        return train_direct(books, feature_data=data, **options)

    def meta(data: dict[str, SymbolData]) -> Any:
        return train_meta(books, spec=BREAKOUT, feature_data=data, **options)

    for module, train in ((direct_model, direct), (meta_model, meta)):
        plain_rows, plain = _train_rows(monkeypatch, module, lambda run=train: run(_flow_data(books)))
        rows, run = _train_rows(monkeypatch, module, lambda run=train: run(gapped))
        assert len(rows) == len(split.folds)
        for full, kept in zip(plain_rows, rows, strict=True):
            assert full & dropped, "прогалина має зачепити рядки train, інакше тест порожній"
            assert kept == full - dropped
        assert {fold.model.schema_hash for fold in run.folds} == {fold.model.schema_hash for fold in plain.folds}
        if module is direct_model:
            lost = [
                (len(before.observations) + before.n_flat) - (len(after.observations) + after.n_flat)
                for before, after in zip(plain.folds, run.folds, strict=True)
            ]
            assert lost == [0, ORDER_FLOW_BARS + 4]
        else:
            for before, after in zip(plain.folds, run.folds, strict=True):
                assert {row.time_ms for row in after.scored} == {row.time_ms for row in before.scored} - dropped


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
async def test_stage_one_runs_with_gaps_and_records_the_limits_and_the_loss(conn: AsyncConnection) -> None:
    books, split = _two_folds()
    hour = _eligible(split, 0)[100]
    data = _gapped(books, (hour, hour + HOUR))
    sessions = _sessions(conn)
    report = await run_order_flow_research(sessions, books, **_common(split, feature_data=data))
    assert [signal.state for signal in report.signals] == ["COMPLETE", "COMPLETE"]
    assert report.coverage == require_order_flow_features(data, _symbols(books), split)
    async with sessions() as session:
        experiments = (await session.scalars(select(Experiment).order_by(Experiment.id))).all()
    assert {item.params["stage"] for item in experiments} == ORDER_FLOW_STAGES - {ORDER_FLOW_OPTUNA_STAGE}
    for item in experiments:
        recorded = item.params[ORDER_FLOW_COVERAGE_KEY]
        assert recorded == report.coverage.payload()
        assert (recorded["max_train_loss"], recorded["max_gap_hours"]) == ("0.25", 24)
        assert recorded["gap_hours_from_ms"] == ORDER_FLOW_GAP_HOURS_FROM_MS
        assert recorded["gap_hours"] == {BTC: 0}
        assert [row["train_dropped"] for row in recorded["rows"]] == [ORDER_FLOW_BARS] * len(split.folds)


# ---------------------------------------------------------------- етапи 1 і 2 — на тих самих рядках


def test_row_mask_hash_sees_moved_rows_that_the_counts_do_not() -> None:
    books, split = _two_folds()
    hour = _eligible(split, 0)[100]

    def measure(*ranges: tuple[int, int]) -> OrderFlowCoverage:
        return measure_order_flow_coverage(_gapped(books, *ranges), split)

    first, moved = measure((hour, hour + HOUR)), measure((hour + 48 * HOUR, hour + 49 * HOUR))
    assert (first.rows, first.gap_hours) == (moved.rows, moved.gap_hours)
    assert first.row_mask_sha256 != moved.row_mask_sha256
    assert first.payload() != moved.payload()
    assert measure((hour, hour + HOUR)).payload() == first.payload()
    # Hold-out у маску не входить: нові дані після `holdout_from_ms` рядків дослідження не змінюють.
    sealed = (split.holdout_from_ms, split.holdout_from_ms + HOUR)
    assert measure((hour, hour + HOUR), sealed).payload() == first.payload()


def test_coverage_changes_name_the_difference_and_refuse_a_missing_record() -> None:
    books, split = _two_folds()
    hour = _eligible(split, 0)[100]
    current = measure_order_flow_coverage(_gapped(books, (hour, hour + HOUR)), split)
    moved = measure_order_flow_coverage(_gapped(books, (hour + 48 * HOUR, hour + 49 * HOUR)), split)
    assert order_flow_coverage_changes(json.loads(json.dumps(current.payload())), current) == ()
    assert order_flow_coverage_changes(moved.payload(), current) == ("row_mask_sha256", f"символи {BTC}")
    absent: tuple[object, ...] = (None, {}, [])
    for missing in absent:
        assert order_flow_coverage_changes(missing, current) != ()
    old = {key: value for key, value in current.payload().items() if key != "row_mask_sha256"}
    assert order_flow_coverage_changes(old, current) == ("row_mask_sha256",)


def test_row_mask_hash_sees_rows_the_candles_lost() -> None:
    """Дірка у свічках міняє рядки train, хоч потік ордерів той самий."""
    books, split = _two_folds()
    data = _flow_data(books)
    hour = split.folds[0].train_start_ms + 3 * HOUR
    holed = {
        symbol: dataclasses.replace(item, candles=tuple(bar for bar in item.candles if bar.open_time_ms != hour))
        for symbol, item in data.items()
    }
    plain, lost = (measure_order_flow_coverage(item, split) for item in (data, holed))
    assert plain.row_mask_sha256 != lost.row_mask_sha256


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
async def test_search_refuses_rows_other_than_stage_one_and_the_search_recorded(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`data_gaps` змінились між етапами чи точками пошуку: кількість та сама, рядки інші — відмова до запису."""
    books, split = _two_folds()
    sessions = _sessions(conn)
    hour = _eligible(split, 0)[100]
    data = _gapped(books, (hour, hour + HOUR))
    moved = _gapped(books, (hour + 48 * HOUR, hour + 49 * HOUR))
    monkeypatch.setattr(research_cycle, "_signal_passes", lambda role, nets: True)
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_OPTUNA_LINE_BUDGET", 2)

    async def counts() -> tuple[int, int]:
        async with sessions() as session:
            experiments = (await session.execute(select(func.count()).select_from(Experiment))).scalar_one()
            trials = (await session.execute(select(func.count()).select_from(ExperimentTrial))).scalar_one()
        return experiments, trials

    await _stage_one(sessions, books, split, feature_data=data)
    assert await counts() == (2, 2)
    with pytest.raises(OrderFlowRefused, match=BTC) as stage_one:
        await run_order_flow_search(sessions, books, **_common(split, feature_data=moved))
    assert stage_one.value.kind == "inconsistent"
    assert await counts() == (2, 2)

    # Рядки ті самі, а прогалина іншого джерела нова: колонки чи рядки моделі змінились би — теж відмова.
    other_gap = {
        symbol: dataclasses.replace(item, gaps={**item.gaps, SOURCE_OPEN_INTEREST: (GapRange(hour, hour + HOUR),)})
        for symbol, item in data.items()
    }
    assert measure_order_flow_coverage(other_gap, split) == measure_order_flow_coverage(data, split)
    with pytest.raises(OrderFlowRefused, match="дан") as other_data:
        await run_order_flow_search(sessions, books, **_common(split, feature_data=other_gap))
    assert other_data.value.kind == "inconsistent"
    assert await counts() == (2, 2)

    # Пошук, розпочатий на інших рядках, ніж етап 1 і поточні дані: продовження відмовляє.
    options = _common(split, spec=BREAKOUT, n_trials=1, trial_bounds=(1, 30), stage=ORDER_FLOW_OPTUNA_STAGE)
    started = await run_optuna_study(sessions, books, **options, feature_data=moved)
    assert await counts() == (3, 3)
    with pytest.raises(OrderFlowRefused, match=started.experiment_id) as resumed:
        await run_order_flow_search(sessions, books, **_common(split, feature_data=data))
    assert resumed.value.kind == "inconsistent"
    with pytest.raises(OptunaParamsError, match="рядк"):
        await run_optuna_study(
            sessions, books, **{**options, "n_trials": 2}, feature_data=data, experiment_id=started.experiment_id
        )
    assert await counts() == (3, 3)
