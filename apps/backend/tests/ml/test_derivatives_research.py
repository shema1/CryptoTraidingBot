"""Дослідження правил з даних деривативів у дослідницькому циклі (рішення 0057, T2.24, частина 2/2).

Каталог `DERIVATIVE_RUN_SPECS` на тих самих фолдах, вибір правила строго проти «завжди FLAT», meta без Optuna і
`rule_only` — у власних стадіях журналу, які звіт ітерації 1 не бачить. Бюджет спроб і заборона повтору перевіряються
до будь-якого запису. Допуск, артефакт, Optuna, API і hold-out для правил деривативів відмовляють.
"""

from __future__ import annotations

import math
import random
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from app.ml import research_cycle
from app.ml.artifacts import ArtifactError, GitState, build_metadata
from app.ml.decision import DecisionRule
from app.ml.derivative_rules import FUNDING_GRID_MS, DerivativeSeries
from app.ml.features import HOUR_MS, feature_columns
from app.ml.meta_model import (
    _candidates,
    _holdout_rule_signals,
    fit_frozen_meta,
    lgbm_journal_params,
    run_meta_experiment,
    train_meta,
)
from app.ml.models import Experiment, ExperimentTrial, HoldoutOpening
from app.ml.research_cycle import (
    DERIVATIVES_JOURNAL_LIMIT,
    DERIVATIVES_LINE_BUDGET,
    DERIVATIVES_PLANNED_TRIALS,
    DERIVATIVES_STOP,
    DerivativesRefused,
    iteration_one_from_journal,
    run_derivatives_research,
)
from app.ml.statistics import fold_outcome_from_report
from app.ml.strategy import (
    ALWAYS_FLAT,
    BREAKOUT,
    DERIVATIVE_RUN_SPECS,
    EMA_CROSS,
    FUNDING_EXTREME,
    OI_FLUSH,
    DerivativeSelection,
    FoldScore,
    RuleReport,
    StrategyComparison,
    SymbolHistory,
    backtest_fold_signals,
    compare_strategies,
    primary_candidates,
    primary_signals,
    rule_fold_signals,
    select_derivative_rule,
)
from app.ml.trade_sim import SimCandle
from app.ml.validation import (
    DERIVATIVES_CATALOG_STAGE,
    DERIVATIVES_META_STAGE,
    DERIVATIVES_RULE_ONLY_STAGE,
    DERIVATIVES_STAGES,
    ResearchSplit,
    create_experiment,
    journal_trial_count,
    line_trial_count,
    record_trial,
)
from app.risk.costs import CostModel, FundingEvent
from tests.db.factories import make_model
from tests.ml.holdout_proofs import open_holdout_after_gate
from tests.ml.test_meta import _EQUITY, _MARGIN, _SEED, BTC, ETH, _wide_limits, _zero_costs
from tests.ml.test_research_cycle import _TARGET, _cycle, _sessions, _symbols, _two_fold_setup
from tests.risk.conftest import instrument

HOUR = HOUR_MS
# Ринок для `funding_extreme`: виплати кожні 8 год; кожна 30-а — крайня позитивна, кожна 15-а після неї — крайня
# від'ємна (по 3,3% на бік: строгий хвіст p95/p5 вікна 270 виплат їх бачить). Після крайньої виплати ціна йде проти
# натовпу 4 години, а кожна четверта — у бік натовпу (щоб у мітках meta були обидва класи).
_EXTREME_EVERY = 30
_EXTREME_RATE = 0.003


def _market(
    hours: int, *, symbol: str = BTC, seed: int = 5, contrarian_moves: bool = True
) -> tuple[SymbolHistory, DerivativeSeries]:
    rng = random.Random(seed)  # noqa: S311 — детерміновані тестові дані
    rates: dict[int, float] = {}
    drift: dict[int, float] = {}
    extremes = 0
    for payout in range(hours * HOUR // FUNDING_GRID_MS):
        rate = 0.0001 + 0.00002 * math.sin(payout * 1.7)
        toward = 0
        if payout and payout % _EXTREME_EVERY == 0:
            rate, toward = _EXTREME_RATE, -1  # натовп у лонгах — рух униз
        elif payout % _EXTREME_EVERY == _EXTREME_EVERY // 2:
            rate, toward = -_EXTREME_RATE, 1
        rates[payout * FUNDING_GRID_MS] = rate
        if toward and contrarian_moves:
            move = toward if extremes % 4 != 3 else -toward
            extremes += 1
            first = payout * FUNDING_GRID_MS // HOUR + 1  # перша 1h-свічка строго після виплати
            for hour in range(first, first + 4):
                drift[hour] = move * 0.008
    price = 100.0
    bars: list[SimCandle] = []
    for hour in range(hours):
        open_ = price
        close = price * math.exp(drift.get(hour, 0.0) + rng.gauss(0, 0.003))
        high = max(open_, close) * (1 + abs(rng.gauss(0, 0.001)))
        low = min(open_, close) * (1 - abs(rng.gauss(0, 0.001)))
        bars.append(
            SimCandle(
                open_time_ms=hour * HOUR,
                open=Decimal(f"{open_:.4f}"),
                high=Decimal(f"{high:.4f}"),
                low=Decimal(f"{low:.4f}"),
                close=Decimal(f"{close:.4f}"),
            )
        )
        price = close
    series = DerivativeSeries(
        symbol=symbol,
        funding_times=tuple(rates),
        funding_rates=tuple(rates.values()),
        open_interest={},
        oi_gaps=(),
    )
    history = SymbolHistory(
        symbol=symbol,
        candles=tuple(bars),
        instrument=instrument(symbol=symbol),
        funding=(FundingEvent(time_ms=0, rate=Decimal(0), mark_price=Decimal(100)),),
        derivatives=series,
    )
    return history, series


def _derivative_books(**kwargs: Any) -> tuple[tuple[SymbolHistory, ...], ResearchSplit]:
    """Ринок деривативів на тій самій розбивці, що ітерація 1 `_two_fold_setup` (5800 годин, два фолди)."""
    _books, split = _two_fold_setup()
    history, _series = _market(5800, **kwargs)
    return (history,), split


def _without_derivatives(books: tuple[SymbolHistory, ...]) -> tuple[SymbolHistory, ...]:
    return tuple(
        SymbolHistory(
            symbol=item.symbol,
            candles=item.candles,
            instrument=item.instrument,
            mark_candles=item.mark_candles,
            funding=item.funding,
            bar_ms=item.bar_ms,
        )
        for item in books
    )


def _compare(books: tuple[SymbolHistory, ...], split: ResearchSplit) -> StrategyComparison:
    return compare_strategies(
        books,
        split=split,
        trading_symbol=BTC,
        limits=_wide_limits(),
        initial_equity=_EQUITY,
        maintenance_margin_rate=_MARGIN,
        seed=_SEED,
        costs=_zero_costs(),
        params=_TARGET,
        specs=DERIVATIVE_RUN_SPECS,
    )


async def _research(
    sessions: async_sessionmaker[AsyncSession],
    books: tuple[SymbolHistory, ...],
    split: ResearchSplit,
    *,
    seed: int = _SEED,
) -> research_cycle.DerivativesReport:
    return await run_derivatives_research(
        sessions,
        books,
        split=split,
        trading_symbol=BTC,
        limits=_wide_limits(),
        initial_equity=_EQUITY,
        maintenance_margin_rate=_MARGIN,
        seed=seed,
        costs=_zero_costs(),
        params=_TARGET,
    )


# ---------------------------------------------------------------- каталог і вибір


def test_catalog_reads_the_derivative_series_of_each_history() -> None:
    books, split = _derivative_books()
    comparison = _compare(books, split)
    rule = next(item for item in comparison.variants if item.spec == FUNDING_EXTREME)
    history = books[0]
    expected = primary_signals(
        FUNDING_EXTREME,
        history.candles,
        horizon_bars=split.horizon_bars,
        seed=_SEED,
        bar_ms=history.bar_ms,
        derivatives=history.derivatives,
    )
    for fold, score in zip(split.folds, rule.scores, strict=True):
        inside = [
            item
            for item in expected
            if fold.test_start_ms <= history.candles[item.entry_index].open_time_ms < fold.test_end_ms
        ]
        assert inside, "у тесті фолду немає сигналів funding_extreme — тест порожній"
        assert score.trading_signals == len(inside)
    # Правило без рядів деривативів не вгадує сигналів: відмова до будь-якого прогону.
    with pytest.raises(ValueError, match="деривативів"):
        _compare(_without_derivatives(books), split)


def test_rule_fold_signals_are_the_signals_the_catalog_traded() -> None:
    books, split = _derivative_books()
    comparison = _compare(books, split)
    rule = next(item for item in comparison.variants if item.spec == FUNDING_EXTREME)
    history = books[0]
    for fold, record in zip(split.folds, rule.folds, strict=True):
        signals = rule_fold_signals(history, FUNDING_EXTREME, split=split, fold=fold, seed=_SEED)
        common: dict[str, Any] = {
            "split": split,
            "fold": fold,
            "limits": _wide_limits(),
            "initial_equity": _EQUITY,
            "maintenance_margin_rate": _MARGIN,
            "seed": _SEED,
            "costs": _zero_costs(),
            "params": _TARGET,
        }
        again = backtest_fold_signals(history, signals, **common)
        recorded = next(item for item in record.reports if item.symbol == BTC)
        # Ті самі сигнали тим самим вікном — той самий прогін, що в каталозі.
        assert again.n_signals == recorded.n_signals
        assert again.trades == recorded.trades
        stress = backtest_fold_signals(history, signals, cost_factor=Decimal(2), **common)
        assert stress.n_signals == recorded.n_signals
        outcome = fold_outcome_from_report(stress, below_min_trades=fold.below_min_trades)
        assert outcome.cost_factor == Decimal(2)


def _score(index: int, net: str) -> FoldScore:
    return FoldScore(
        fold_index=index,
        test_start_ms=index,
        test_end_ms=index + 1,
        trading_net_usd=Decimal(net),
        trading_trades=1,
        trading_signals=1,
        trading_profit_factor=None,
        all_symbols_net_usd=Decimal(net),
        all_symbols_trades=1,
    )


def _comparison(**medians: tuple[str, ...]) -> StrategyComparison:
    _books, split = _two_fold_setup()
    specs = {"always_flat": ALWAYS_FLAT, "funding_extreme": FUNDING_EXTREME, "oi_flush": OI_FLUSH, "ema": EMA_CROSS}
    variants = tuple(
        RuleReport(spec=specs[name], scores=tuple(_score(index, net) for index, net in enumerate(nets)))
        for name, nets in medians.items()
    )
    return StrategyComparison(split=split, seed=1, trading_symbol=BTC, variants=variants, oos_rows=())


def test_derivative_rule_is_chosen_only_strictly_above_always_flat() -> None:
    flat = ("0", "0", "0")
    better = select_derivative_rule(_comparison(always_flat=flat, funding_extreme=("-5", "3", "4")))
    assert better.chosen == FUNDING_EXTREME
    assert better.beats_flat is True
    for nets in (("-5", "0", "4"), ("-5", "-1", "4")):
        refused = select_derivative_rule(_comparison(always_flat=flat, funding_extreme=nets))
        assert refused.chosen is None
        assert refused.beats_flat is False
    # Кандидати ітерації 1 і правила поза каталогом прогону (`oi_flush`) у вибір не входять, хоч би які були.
    only_others = select_derivative_rule(
        _comparison(always_flat=flat, funding_extreme=("-1", "-1", "-1"), oi_flush=("9", "9", "9"), ema=("9", "9", "9"))
    )
    assert only_others.chosen is None
    with pytest.raises(ValueError, match="FLAT"):
        select_derivative_rule(_comparison(funding_extreme=("1", "1", "1")))
    with pytest.raises(ValueError, match="кандидат"):
        DerivativeSelection(chosen=EMA_CROSS, beats_flat=True)
    with pytest.raises(ValueError, match="кандидат"):
        DerivativeSelection(chosen=OI_FLUSH, beats_flat=True)
    assert better.metadata() == {
        "selected": [FUNDING_EXTREME.metadata()],
        "criterion": "median_fold_net_usd",
        "beats_flat": [True],
        "catalog": [spec.metadata() for spec in DERIVATIVE_RUN_SPECS],
        "decision": "0057",
    }
    assert refused.metadata()["selected"] == []


# ---------------------------------------------------------------- meta і відмови


def test_meta_trains_on_funding_extreme_candidates_read_with_the_derivative_series() -> None:
    books, split = _derivative_books()
    history = books[0]
    found = _candidates(FUNDING_EXTREME, history, split, _TARGET, _zero_costs(), _SEED)
    prefix = tuple(bar for bar in history.candles if bar.open_time_ms < split.holdout_from_ms)
    expected = [
        item.entry_index
        for item in primary_candidates(
            FUNDING_EXTREME, prefix, symbol=BTC, seed=_SEED, bar_ms=history.bar_ms, derivatives=history.derivatives
        )
        if prefix[item.entry_index].open_time_ms < split.decision_end_ms
    ]
    assert expected, "кандидатів funding_extreme немає — тест порожній"
    assert [item.row.index for item in found] == expected
    run = train_meta(
        books,
        spec=FUNDING_EXTREME,
        split=split,
        trading_symbol=BTC,
        limits=_wide_limits(),
        initial_equity=_EQUITY,
        maintenance_margin_rate=_MARGIN,
        seed=_SEED,
        costs=_zero_costs(),
        params=_TARGET,
    )
    assert len(run.folds) == len(split.folds)
    assert run.spec == FUNDING_EXTREME
    # Правила поза каталогом прогону meta не вчить; без рядів деривативів правило не рахується.
    for spec in (OI_FLUSH, ALWAYS_FLAT):
        with pytest.raises(ValueError, match="кандидат"):
            train_meta(
                books,
                spec=spec,
                split=split,
                trading_symbol=BTC,
                limits=_wide_limits(),
                initial_equity=_EQUITY,
                maintenance_margin_rate=_MARGIN,
                seed=_SEED,
                costs=_zero_costs(),
                params=_TARGET,
            )
    with pytest.raises(ValueError, match="деривативів"):
        _candidates(FUNDING_EXTREME, _without_derivatives(books)[0], split, _TARGET, _zero_costs(), _SEED)


def test_admission_artifact_and_holdout_signals_refuse_derivative_rules() -> None:
    books, split = _derivative_books()
    with pytest.raises(ValueError, match="кандидат"):
        fit_frozen_meta(books, spec=FUNDING_EXTREME, split=split, trading_symbol=BTC, seed=_SEED, params=_TARGET)
    with pytest.raises(ValueError, match="кандидат"):
        _holdout_rule_signals(books[0], FUNDING_EXTREME, split=split, seed=_SEED)
    for label_type in ("meta", "rule_only"):
        with pytest.raises(ArtifactError, match="кандидат"):
            build_metadata(
                model_version="rule-only-2026-12-09-001",
                label_type=label_type,
                spec=FUNDING_EXTREME,
                trade_symbol=BTC,
                train_symbols=(BTC,),
                feature_columns=feature_columns(()),
                target=_TARGET,
                costs=CostModel(),
                rule=DecisionRule(),
                experiment_id="exp-0001",
                seed=1,
                data_hash="sha256:" + "ab" * 32,
                git=GitState(commit="abc123", dirty=False),
                library_versions={"python": "3.11.0"},
                train_range_ms=(0, 1_000),
                recipe_lgbm=None if label_type == "rule_only" else lgbm_journal_params(),
                coverage_ms=(0, 800),
                train_rows=10,
                include_holdout=False,
                calibrator_method=None,
            )


@pytest.mark.asyncio
async def test_optuna_and_the_api_refuse_derivative_rules() -> None:
    from app.api.jobs import OptunaEnqueueIn
    from app.ml.optuna_search import OptunaParamsError, _strategy, run_optuna_study

    for spec in (FUNDING_EXTREME, OI_FLUSH):
        with pytest.raises(OptunaParamsError, match="ema_cross або breakout"):
            _strategy(spec.name)
        with pytest.raises(ValidationError):
            OptunaEnqueueIn(strategy=spec.name)  # type: ignore[arg-type]
        books, split = _derivative_books()
        with pytest.raises(OptunaParamsError, match="зафіксованому кандидаті"):
            await run_optuna_study(
                None,  # type: ignore[arg-type]  # відмова до будь-якої сесії
                books,
                spec=spec,
                split=split,
                trading_symbol=BTC,
                limits=_wide_limits(),
                initial_equity=_EQUITY,
                maintenance_margin_rate=_MARGIN,
                seed=_SEED,
                n_trials=100,
            )


@pytest.mark.asyncio
async def test_research_without_derivative_series_is_refused_before_the_database() -> None:
    books, split = _derivative_books()

    def _no_db() -> Any:
        raise AssertionError("до БД не мало дійти")

    with pytest.raises(ValueError, match="деривативів"):
        await run_derivatives_research(
            _no_db,  # type: ignore[arg-type]
            _without_derivatives(books),
            split=split,
            trading_symbol=BTC,
            limits=_wide_limits(),
            initial_equity=_EQUITY,
            maintenance_margin_rate=_MARGIN,
            seed=_SEED,
            costs=_zero_costs(),
            params=_TARGET,
        )


def test_budget_is_the_one_fixed_by_decision_0057() -> None:
    # Каталог (`always_flat` + `funding_extreme`), meta і `rule_only`: ≤ 4 спроби на лінію, N ≤ 40 (рішення власника
    # 2026-12-09). Інша межа — лише новим рішенням.
    assert DERIVATIVES_PLANNED_TRIALS == len(DERIVATIVE_RUN_SPECS) + 2 == 4
    assert DERIVATIVES_LINE_BUDGET == 4
    assert DERIVATIVES_JOURNAL_LIMIT == 40
    assert {DERIVATIVES_CATALOG_STAGE, DERIVATIVES_META_STAGE, DERIVATIVES_RULE_ONLY_STAGE} == DERIVATIVES_STAGES


# ---------------------------------------------------------------- журнал (БД)


async def _experiments(sessions: async_sessionmaker[AsyncSession]) -> list[Experiment]:
    async with sessions() as session:
        return list((await session.execute(select(Experiment).order_by(Experiment.id))).scalars().all())


async def _trials(sessions: async_sessionmaker[AsyncSession], experiment_id: str) -> list[ExperimentTrial]:
    async with sessions() as session:
        return list(
            (
                await session.execute(
                    select(ExperimentTrial)
                    .where(ExperimentTrial.experiment_id == experiment_id)
                    .order_by(ExperimentTrial.trial_no)
                )
            )
            .scalars()
            .all()
        )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_research_writes_catalog_meta_and_rule_only_in_their_own_stages(conn: AsyncConnection) -> None:
    books, split = _derivative_books()
    sessions = _sessions(conn)
    report = await _research(sessions, books, split)
    assert report.selection.chosen == FUNDING_EXTREME
    assert report.hold_out_opened is False
    # `rule_only` пишеться до meta: збій навчання meta не забирає висновку про правило без ML.
    catalog, rule_only, meta = await _experiments(sessions)
    assert (catalog.params["stage"], catalog.label_type) == (DERIVATIVES_CATALOG_STAGE, "meta")
    assert catalog.primary_strategy == report.selection.metadata()
    assert (meta.params["stage"], meta.label_type) == (DERIVATIVES_META_STAGE, "meta")
    assert meta.primary_strategy == FUNDING_EXTREME.metadata()
    assert "optuna_search" not in meta.params
    # Рецепт журналу без Optuna (Decimal у журналі — рядком).
    recipe = {key: str(value) if isinstance(value, Decimal) else value for key, value in lgbm_journal_params().items()}
    assert meta.params["lgbm"] == recipe
    assert (rule_only.params["stage"], rule_only.label_type) == (DERIVATIVES_RULE_ONLY_STAGE, "rule_only")
    assert rule_only.primary_strategy == FUNDING_EXTREME.metadata()
    for item in (catalog, meta, rule_only):
        assert item.params["target"] == catalog.params["target"]
        assert item.params["costs"] == catalog.params["costs"]
        assert item.params["backtest"] == catalog.params["backtest"]
        assert item.params["validation"] == catalog.params["validation"]
    catalog_trials = await _trials(sessions, catalog.id)
    assert [trial.params["strategy"] for trial in catalog_trials] == [spec.metadata() for spec in DERIVATIVE_RUN_SPECS]
    (meta_trial,) = await _trials(sessions, meta.id)
    (rule_trial,) = await _trials(sessions, rule_only.id)
    assert meta_trial.state == "COMPLETE"
    assert rule_trial.state == "COMPLETE"
    assert rule_trial.params == {"role": "rule_only", "strategy": FUNDING_EXTREME.metadata()}
    # `rule_only` — те саме правило на тих самих фолдах, що в каталозі: ряд R той самий, спроба — окрема (+1 до N).
    rule_in_catalog = next(trial for trial in catalog_trials if trial.params["strategy"] == FUNDING_EXTREME.metadata())
    assert rule_trial.oos_results == rule_in_catalog.oos_results
    assert rule_trial.oos_entry_ms == rule_in_catalog.oos_entry_ms
    async with sessions() as session:
        assert await line_trial_count(session, BTC) == DERIVATIVES_PLANNED_TRIALS
        openings = (await session.execute(select(func.count()).select_from(HoldoutOpening))).scalar_one()
    assert openings == 0
    assert [(rule.spec_name, rule.experiment_id, rule.trial_id) for rule in report.rules] == [
        ("funding_extreme · meta", meta.id, meta_trial.id),
        ("funding_extreme · rule_only", rule_only.id, rule_trial.id),
    ]
    # Стрес `rule_only` — ті самі сигнали з подвоєними витратами, по фолду на фолд.
    assert len(report.rule_only_stress) == len(split.folds)
    assert all(item.cost_factor == Decimal(2) for item in report.rule_only_stress)
    # Два фолди — менше чотирьох оцінених: G1 не пройдено, лінія зупиняється (рішення 0057, розділ 4).
    assert not any(rule.passed for rule in report.rules)
    assert report.next_step == DERIVATIVES_STOP


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rule_not_above_always_flat_stops_without_meta_or_rule_only(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _none(_comparison: StrategyComparison) -> DerivativeSelection:
        return DerivativeSelection(chosen=None, beats_flat=False)

    monkeypatch.setattr(research_cycle, "select_derivative_rule", _none)
    books, split = _derivative_books()
    sessions = _sessions(conn)
    report = await _research(sessions, books, split)
    (catalog,) = await _experiments(sessions)
    assert catalog.params["stage"] == DERIVATIVES_CATALOG_STAGE
    assert catalog.primary_strategy["selected"] == []
    assert len(await _trials(sessions, catalog.id)) == len(DERIVATIVE_RUN_SPECS)
    assert report.rules == ()
    assert report.next_step == DERIVATIVES_STOP


@pytest.mark.integration
@pytest.mark.asyncio
async def test_iteration_one_from_the_journal_does_not_see_derivatives_experiments(conn: AsyncConnection) -> None:
    """Каталог і meta деривативів на тих самих фолдах, таргеті й витратах не ламають звіт ітерації 1 з журналу."""
    iteration_books, split = _two_fold_setup()
    sessions = _sessions(conn)
    first = await _cycle(sessions, iteration_books, split)
    books, same_split = _derivative_books()
    assert same_split == split
    await _research(sessions, books, split)
    stages = [item.params.get("stage") for item in await _experiments(sessions)]
    assert set(stages) >= DERIVATIVES_STAGES
    async with sessions() as session:
        restored = await iteration_one_from_journal(
            session,
            split=split,
            trading_symbol=BTC,
            symbols=_symbols(iteration_books),
            seed=_SEED,
            target=_TARGET,
            costs=_zero_costs(),
        )
    assert restored.selection == first.selection
    assert restored.comparison_trials == first.comparison_trials
    assert [rule.experiment_id for rule in restored.rules] == [rule.experiment_id for rule in first.rules]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_second_run_on_the_same_folds_is_refused_before_any_write(conn: AsyncConnection) -> None:
    books, split = _derivative_books()
    sessions = _sessions(conn)
    await _research(sessions, books, split)
    async with sessions() as session:
        before = await journal_trial_count(session)
    # Інший seed — та сама спроба вдруге: прихований вибір кращого прогону.
    with pytest.raises(DerivativesRefused) as refused:
        await _research(sessions, books, split, seed=_SEED + 1)
    assert refused.value.kind == "repeated"
    async with sessions() as session:
        assert await journal_trial_count(session) == before
    assert len(await _experiments(sessions)) == 3


async def _failed_trials(
    sessions: async_sessionmaker[AsyncSession],
    split: ResearchSplit,
    *,
    line: str,
    count: int,
    params: dict[str, Any],
    label_type: str = "meta",
) -> None:
    async with sessions() as session, session.begin():
        experiment_id = await create_experiment(
            session,
            split=split,
            research_line=line,
            symbols=(line,),
            label_type=label_type,
            primary_strategy=FUNDING_EXTREME.metadata() if label_type == "rule_only" else {},
            params=params,
            seed=_SEED,
        )
        for _ in range(count):
            await record_trial(session, experiment_id=experiment_id, split=split, state="FAILED", params={"x": 1})


@pytest.mark.integration
@pytest.mark.asyncio
async def test_budget_of_the_journal_is_checked_before_any_write(conn: AsyncConnection) -> None:
    books, split = _derivative_books()
    sessions = _sessions(conn)
    # Спроби іншої лінії теж у N (рішення 0026): з ними план не вміщується в N ≤ 40.
    await _failed_trials(
        sessions, split, line=ETH, count=DERIVATIVES_JOURNAL_LIMIT - DERIVATIVES_PLANNED_TRIALS + 1, params={}
    )
    with pytest.raises(DerivativesRefused) as refused:
        await _research(sessions, books, split)
    assert refused.value.kind == "budget_journal"
    assert len(await _experiments(sessions)) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_budget_of_the_line_counts_every_derivatives_trial_of_the_line(conn: AsyncConnection) -> None:
    books, split = _derivative_books()
    sessions = _sessions(conn)
    # Спроба деривативів лінії вже є (не каталог на цих фолдах): ще 4 не вміщуються в бюджет лінії.
    await _failed_trials(
        sessions, split, line=BTC, count=1, params={"stage": DERIVATIVES_RULE_ONLY_STAGE}, label_type="rule_only"
    )
    with pytest.raises(DerivativesRefused) as refused:
        await _research(sessions, books, split)
    assert refused.value.kind == "budget_line"
    assert len(await _experiments(sessions)) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_opened_holdout_refuses_derivatives_research(conn: AsyncConnection) -> None:
    books, split = _derivative_books()
    sessions = _sessions(conn)
    await _failed_trials(sessions, split, line=ETH, count=1, params={})
    (other,) = await _experiments(sessions)
    version = await make_model(conn)
    # Відрізок спільний для всіх ліній (рішення 0026): відкриття іншою лінією — теж відкриття.
    await conn.execute(
        insert(HoldoutOpening).values(
            research_line=ETH,
            holdout_from_ms=split.holdout_from_ms,
            holdout_to_ms=split.holdout_to_ms,
            opening_no=1,
            experiment_id=other.id,
            model_version=version,
        )
    )
    with pytest.raises(DerivativesRefused) as refused:
        await _research(sessions, books, split)
    assert refused.value.kind == "holdout_opened"
    assert len(await _experiments(sessions)) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_meta_of_a_derivative_rule_is_journaled_only_in_its_own_stage(conn: AsyncConnection) -> None:
    books, split = _derivative_books()
    sessions = _sessions(conn)
    common: dict[str, Any] = {
        "split": split,
        "trading_symbol": BTC,
        "limits": _wide_limits(),
        "initial_equity": _EQUITY,
        "maintenance_margin_rate": _MARGIN,
        "seed": _SEED,
        "costs": _zero_costs(),
        "params": _TARGET,
    }
    async with sessions() as session:
        # Правило деривативів зі стадією ітерації 1 потрапило б у звіт ітерації 1, а кандидат ітерації 1 зі стадією
        # деривативів — сховався б від нього. Відмова до створення експерименту.
        with pytest.raises(ValueError, match="стаді"):
            await run_meta_experiment(session, books, spec=FUNDING_EXTREME, **common)
        with pytest.raises(ValueError, match="стаді"):
            await run_meta_experiment(session, books, spec=BREAKOUT, stage=DERIVATIVES_META_STAGE, **common)
        with pytest.raises(ValueError, match="стаді"):
            await run_meta_experiment(session, books, spec=FUNDING_EXTREME, stage="anything", **common)
        assert (await session.execute(select(func.count()).select_from(Experiment))).scalar_one() == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_holdout_never_opens_for_derivatives_experiments(conn: AsyncConnection) -> None:
    """Навіть на 1h (де 4h-відмова не діє) hold-out експериментом правил деривативів не відкривається (рішення 0057)."""
    _books, split = _two_fold_setup()
    sessions = _sessions(conn)
    cases: list[tuple[str, dict[str, Any], dict[str, Any]]] = [
        ("meta", {"selected": [FUNDING_EXTREME.metadata()]}, {"stage": DERIVATIVES_CATALOG_STAGE}),
        ("meta", FUNDING_EXTREME.metadata(), {"stage": DERIVATIVES_META_STAGE}),
        ("rule_only", FUNDING_EXTREME.metadata(), {"stage": DERIVATIVES_RULE_ONLY_STAGE}),
        # Без стадії — за самим правилом експерименту (окремо чи серед обраних).
        ("meta", {"selected": [FUNDING_EXTREME.metadata()]}, {}),
        ("rule_only", FUNDING_EXTREME.metadata(), {}),
        ("rule_only", OI_FLUSH.metadata(), {}),
    ]
    async with sessions() as session:
        for label_type, primary, params in cases:
            experiment_id = await create_experiment(
                session,
                split=split,
                research_line=BTC,
                symbols=(BTC,),
                label_type=label_type,
                primary_strategy=primary,
                params=params,
                seed=_SEED,
            )
            with pytest.raises(ValueError, match="0057"):
                await open_holdout_after_gate(session, experiment_id=experiment_id, trial_id=1, model_version="m")
        assert (await session.execute(select(func.count()).select_from(HoldoutOpening))).scalar_one() == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_meta_failure_keeps_rule_only_and_the_failed_trial_and_forbids_a_repeat(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.ml import meta_model

    def _broken(*_args: object, **_kwargs: object) -> object:
        raise meta_model.MetaTrainError("фолд не навчився")

    monkeypatch.setattr(meta_model, "train_meta", _broken)
    books, split = _derivative_books()
    sessions = _sessions(conn)
    with pytest.raises(meta_model.MetaTrainError):
        await _research(sessions, books, split)
    catalog, rule_only, meta = await _experiments(sessions)
    assert catalog.params["stage"] == DERIVATIVES_CATALOG_STAGE
    assert (rule_only.params["stage"], rule_only.label_type) == (DERIVATIVES_RULE_ONLY_STAGE, "rule_only")
    (rule_trial,) = await _trials(sessions, rule_only.id)
    assert rule_trial.state == "COMPLETE"
    assert meta.params["stage"] == DERIVATIVES_META_STAGE
    (failed,) = await _trials(sessions, meta.id)
    assert failed.state == "FAILED"
    # Спроба лишається meta (як COMPLETE): стадія дослідження — лише в експерименті.
    assert (failed.params["stage"], failed.params["role"]) == ("meta_model", "meta")
    async with sessions() as session:
        assert await line_trial_count(session, BTC) == DERIVATIVES_PLANNED_TRIALS
    with pytest.raises(DerivativesRefused) as refused:
        await _research(sessions, books, split)
    assert refused.value.kind == "repeated"
    assert len(await _experiments(sessions)) == 3


def test_market_helper_produces_strict_extremes() -> None:
    """Самоперевірка фікстури: крайні виплати рідші за 5% на бік, тож строгий хвіст їх бачить."""
    _history, series = _market(5800)
    positives = sum(1 for rate in series.funding_rates if rate == _EXTREME_RATE)
    negatives = sum(1 for rate in series.funding_rates if rate == -_EXTREME_RATE)
    assert 0 < positives / len(series.funding_rates) < 0.05
    assert 0 < negatives / len(series.funding_rates) < 0.05
