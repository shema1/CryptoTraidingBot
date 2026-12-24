"""Стадія дослідження `order_flow` (рішення 0060 розділ 4, T2.27 частина 2/3).

Етап 1 — `direct` і meta з фічами потоку ордерів, рецепт журналу, у власних стадіях; бюджет 2 спроби на лінію і N ≤ 42.
Етап 2 — Optuna лише за умовою (медіана фолду торгового символу > 0 і ≥ 4 фолдів у плюсі, усі фолди разом із
прогрівними), ≤ 30 точок на лінію, N ≤ 102. Повтор, відкритий відрізок, бюджет, необрані колонки і непокритий train —
відмова до будь-якого запису.
"""

from __future__ import annotations

import dataclasses
from decimal import Decimal
from typing import Any

import optuna
import pytest
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from app.ml import features, research_cycle
from app.ml.artifacts import hash_inputs
from app.ml.direct_model import run_direct_experiment
from app.ml.features import (
    SOURCE_ORDER_FLOW,
    CandleBar,
    OrderFlowBar,
    OrderFlowColumnsNotChosen,
    SymbolData,
    feature_columns,
    feature_schema_hash,
)
from app.ml.meta_model import lgbm_journal_params, run_meta_experiment
from app.ml.models import Experiment, ExperimentTrial, HoldoutOpening
from app.ml.optuna_search import OptunaParamsError, run_optuna_study
from app.ml.research_cycle import (
    ORDER_FLOW_DIRECT_SEARCH,
    ORDER_FLOW_JOURNAL_LIMIT,
    ORDER_FLOW_META_RULES,
    ORDER_FLOW_MIN_POSITIVE_FOLDS,
    ORDER_FLOW_OPTUNA,
    ORDER_FLOW_OPTUNA_LINE_BUDGET,
    ORDER_FLOW_SEPARATE_TASK,
    ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT,
    ORDER_FLOW_STAGE_ONE_TRIALS,
    ORDER_FLOW_STOP,
    OrderFlowRefused,
    OrderFlowRole,
    StageTwoSignal,
    choose_order_flow_search,
    direct_runs_on_same_folds,
    iteration_one_from_journal,
    order_flow_verdict,
    run_order_flow_research,
    run_order_flow_search,
    stage_two_condition,
)
from app.ml.strategy import BREAKOUT, EMA_CROSS, SymbolHistory
from app.ml.validation import (
    DIRECT_STAGE,
    ORDER_FLOW_DIRECT_STAGE,
    ORDER_FLOW_META_STAGE,
    ORDER_FLOW_OPTUNA_STAGE,
    OrderFlowNotCovered,
    ResearchSplit,
    create_experiment,
    journal_trial_count,
    line_trial_count,
    record_trial,
    require_order_flow_features,
    train_coverage_ms,
)
from tests.db.factories import make_model
from tests.ml.test_direct_model import _two_folds
from tests.ml.test_meta import _EQUITY, _MARGIN, _SEED, BTC, ETH, _wide_limits, _zero_costs
from tests.ml.test_research_cycle import _TARGET, _cycle, _sessions, _symbols, _two_fold_setup

HOUR = features.HOUR_MS
_PAIR = ("ret_std_24", "upper_wick_ratio")


@pytest.fixture
def chosen_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    # Тестова пара, навмисно не та, що в рішенні 0060 (справжню звіряє `test_order_flow_columns.py`).
    monkeypatch.setattr(features, "ORDER_FLOW_REPLACED_PRICE_COLUMNS", _PAIR)
    # «Вибір» зроблено на синтетичних даних тестів: інакше стадія відмовить (`choice_mismatch`).
    books, split = _two_folds()
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_WINDOW_MS", train_coverage_ms(split, split.folds[0].index))
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_SYMBOLS", _symbols(books))


@pytest.fixture
def unchosen_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    # Порожня стала — вибір не записано: стадія мусить відмовити (fail-closed).
    monkeypatch.setattr(features, "ORDER_FLOW_REPLACED_PRICE_COLUMNS", ())


@pytest.fixture
def breakout_line(monkeypatch: pytest.MonkeyPatch) -> None:
    # Синтетичний ринок `_two_folds` дає сигнали `breakout`; правило meta лінії — стала рішення 0060.
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_META_RULES", {BTC: BREAKOUT})


def _flow_data(books: tuple[SymbolHistory, ...], *, hole_at: int | None = None) -> dict[str, SymbolData]:
    """Ряди фіч з потоком ордерів на кожну годину історії. `hole_at` — година без рядка (прогалина)."""
    data: dict[str, SymbolData] = {}
    for history in books:
        candles = tuple(
            CandleBar(bar.open_time_ms, float(bar.open), float(bar.high), float(bar.low), float(bar.close), 1.0)
            for bar in history.candles
        )
        flow = tuple(
            OrderFlowBar(bar.open_time_ms, 5 + index % 3, 100.0 + index % 7, 90.0 + index % 5)
            for index, bar in enumerate(history.candles)
            if bar.open_time_ms != hole_at
        )
        data[history.symbol] = SymbolData(candles=candles, order_flow=flow)
    return data


def _common(split: ResearchSplit, **extra: Any) -> dict[str, Any]:
    return {
        "split": split,
        "trading_symbol": BTC,
        "limits": _wide_limits(),
        "initial_equity": _EQUITY,
        "maintenance_margin_rate": _MARGIN,
        "seed": _SEED,
        "costs": _zero_costs(),
        "params": _TARGET,
        **extra,
    }


async def _stage_one(
    sessions: async_sessionmaker[AsyncSession],
    books: tuple[SymbolHistory, ...],
    split: ResearchSplit,
    *,
    seed: int = _SEED,
    feature_data: dict[str, SymbolData] | None = None,
) -> research_cycle.OrderFlowReport:
    data = _flow_data(books) if feature_data is None else feature_data
    return await run_order_flow_research(sessions, books, **_common(split, seed=seed, feature_data=data))


async def _search(
    sessions: async_sessionmaker[AsyncSession],
    books: tuple[SymbolHistory, ...],
    split: ResearchSplit,
    **extra: Any,
) -> research_cycle.OrderFlowSearchReport:
    return await run_order_flow_search(
        sessions,
        books,
        **_common(
            split,
            feature_data=_flow_data(books),
            sampler=optuna.samplers.RandomSampler(seed=3),
            pruner=optuna.pruners.NopPruner(),
            **extra,
        ),
    )


def _no_db() -> Any:
    raise AssertionError("до БД не мало дійти")


# ---------------------------------------------------------------- сталі й умова етапу 2


def test_budget_and_rules_are_the_ones_fixed_by_decision_0060() -> None:
    # Етап 1: `direct` і meta на лінію, N ≤ 42; етап 2: ≤ 30 точок на лінію, N ≤ 102 (рішення 0060, розділ 4).
    assert ORDER_FLOW_STAGE_ONE_TRIALS == 2
    assert ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT == 42
    assert ORDER_FLOW_OPTUNA_LINE_BUDGET == 30
    assert ORDER_FLOW_JOURNAL_LIMIT == 102
    assert ORDER_FLOW_MIN_POSITIVE_FOLDS == 4
    # Правило meta — те, що обрала ітерація 1 варіанта B лінії (`exp-0005`/`exp-0006`, `exp-0010`/`exp-0011`).
    assert dict(ORDER_FLOW_META_RULES) == {BTC: EMA_CROSS, ETH: BREAKOUT}


@pytest.mark.parametrize(
    ("nets", "passed"),
    [
        (("0", "0", "1", "1", "1", "1"), True),  # прогрівні — нуль, усі чотири оцінені в плюсі
        (("0", "0", "1", "1", "1", "-1"), False),  # лише 3 фолди в плюсі
        (("0", "0", "5", "5", "-1", "-1"), False),  # медіана 0 — не більше нуля
        (("-1", "1", "1", "1", "1", "-100"), True),  # медіана 1, 4 у плюсі: сума не входить
        (("0.01", "0.01", "0.01", "0.01", "-9", "-9"), True),
        (("0", "0", "0", "0", "0", "0"), False),  # нуль — не плюс
    ],
    ids=["all-evaluated-up", "three-up", "median-zero", "big-loss-fold", "tiny-up", "flat"],
)
def test_stage_two_condition_counts_every_fold_warmups_included(nets: tuple[str, ...], passed: bool) -> None:
    assert stage_two_condition(tuple(Decimal(item) for item in nets)) is passed


def test_stage_two_condition_refuses_an_empty_series() -> None:
    with pytest.raises(ValueError, match="фолд"):
        stage_two_condition(())


def _signal(role: OrderFlowRole, passed: bool) -> StageTwoSignal:
    return StageTwoSignal(
        role=role,
        spec_name="direct_3class" if role == "direct" else "ema_cross",
        experiment_id="exp-0001",
        trial_id=1,
        state="COMPLETE",
        median_net_usd=Decimal(1) if passed else Decimal(-1),
        positive_folds=4 if passed else 1,
        n_folds=6,
        passed=passed,
    )


def test_search_takes_meta_when_it_passes_and_refuses_direct_alone_or_no_signal() -> None:
    assert choose_order_flow_search((_signal("direct", False), _signal("meta", True))) == "meta"
    # Обидві пройшли — meta (рішення власника 2026-12-22: пошук для `direct` лише якщо умову виконав тільки він).
    assert choose_order_flow_search((_signal("direct", True), _signal("meta", True))) == "meta"
    with pytest.raises(OrderFlowRefused) as only_direct:
        choose_order_flow_search((_signal("direct", True), _signal("meta", False)))
    assert only_direct.value.kind == "direct_search_missing"
    with pytest.raises(OrderFlowRefused) as none:
        choose_order_flow_search((_signal("direct", False), _signal("meta", False)))
    assert none.value.kind == "no_signal"


def test_verdict_of_stage_one_follows_decision_0060() -> None:
    passed, failed = _signal("meta", True), _signal("meta", False)
    direct_passed, direct_failed = _signal("direct", True), _signal("direct", False)
    # G1 на порогах ТЗ — окрема задача live до hold-out (рішення 0060, розділ 5), не Optuna.
    assert order_flow_verdict((direct_failed, failed), g1_passed=True) == ORDER_FLOW_SEPARATE_TASK
    assert order_flow_verdict((direct_failed, passed), g1_passed=False) == ORDER_FLOW_OPTUNA
    assert order_flow_verdict((direct_passed, passed), g1_passed=False) == ORDER_FLOW_OPTUNA
    assert order_flow_verdict((direct_passed, failed), g1_passed=False) == ORDER_FLOW_DIRECT_SEARCH
    assert order_flow_verdict((direct_failed, failed), g1_passed=False) == ORDER_FLOW_STOP


# ---------------------------------------------------------------- відмови до БД


@pytest.mark.asyncio
@pytest.mark.usefixtures("unchosen_columns")
async def test_research_without_chosen_columns_is_refused_before_the_database() -> None:
    books, split = _two_folds()
    # Без колонок, що поступаються, набору фіч немає.
    with pytest.raises(OrderFlowRefused) as refused:
        await run_order_flow_research(_no_db, books, **_common(split, feature_data=_flow_data(books)))  # type: ignore[arg-type]
    assert refused.value.kind == "columns_not_chosen"
    with pytest.raises(OrderFlowRefused) as search:
        await run_order_flow_search(_no_db, books, **_common(split, feature_data=_flow_data(books)))  # type: ignore[arg-type]
    assert search.value.kind == "columns_not_chosen"


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", ["start", "end", "symbols"])
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_split_other_than_the_recorded_choice_is_refused_before_the_database(
    changed: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Колонки обрано без журналу (рішення 0060, розділ 3): інше вікно чи символи — вибір спершу звіряє людина."""
    books, split = _two_folds()
    start, end = train_coverage_ms(split, split.folds[0].index)
    if changed == "symbols":
        monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_SYMBOLS", (*_symbols(books), "XRP/USDT:USDT"))
    else:
        window = (start - HOUR, end) if changed == "start" else (start, end - HOUR)
        monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_WINDOW_MS", window)
    for stage in (run_order_flow_research, run_order_flow_search):
        with pytest.raises(OrderFlowRefused) as refused:
            await stage(_no_db, books, **_common(split, feature_data=_flow_data(books)))  # type: ignore[arg-type]
        assert refused.value.kind == "choice_mismatch"


@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_order_flow_not_covering_train_of_every_fold_is_refused_before_the_database() -> None:
    books, split = _two_folds()
    first_train = train_coverage_ms(split, 0)
    hole = first_train[0] + 10 * HOUR
    # Без потоку ордерів, з дірою в train першого фолду: модель тихо навчилась би без нових фіч.
    for data in (None, _flow_data(books, hole_at=hole)):
        with pytest.raises(OrderFlowRefused) as refused:
            await run_order_flow_research(_no_db, books, **_common(split, feature_data=data))  # type: ignore[arg-type]
        assert refused.value.kind == "not_covered"
        with pytest.raises(OrderFlowRefused) as search:
            await run_order_flow_search(_no_db, books, **_common(split, feature_data=data))  # type: ignore[arg-type]
        assert search.value.kind == "not_covered"


@pytest.mark.usefixtures("chosen_columns")
def test_require_order_flow_features_checks_columns_and_every_fold() -> None:
    books, split = _two_folds()
    symbols = _symbols(books)
    require_order_flow_features(_flow_data(books), symbols, split)
    with pytest.raises(OrderFlowNotCovered):
        require_order_flow_features(None, symbols, split)
    with pytest.raises(OrderFlowNotCovered):
        require_order_flow_features({}, symbols, split)
    # Діра в train останнього фолду (після train першого) — теж відмова: кожен фолд має вчитись з потоком ордерів.
    last = train_coverage_ms(split, split.folds[-1].index)
    hole = last[1] - 5 * HOUR
    assert hole >= train_coverage_ms(split, 0)[1]
    with pytest.raises(OrderFlowNotCovered):
        require_order_flow_features(_flow_data(books, hole_at=hole), symbols, split)
    # Діра після train (embargo, тест) не забирає джерела з навчання.
    require_order_flow_features(_flow_data(books, hole_at=split.folds[-1].test_start_ms + 3 * HOUR), symbols, split)


@pytest.mark.usefixtures("unchosen_columns")
def test_require_order_flow_features_refuses_unchosen_columns() -> None:
    books, split = _two_folds()
    with pytest.raises(OrderFlowColumnsNotChosen):
        require_order_flow_features(_flow_data(books), _symbols(books), split)


@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns")
async def test_experiments_of_order_flow_stages_refuse_features_without_order_flow() -> None:
    books, split = _two_folds()
    plain = {history.symbol: dataclasses.replace(_flow_data(books)[history.symbol], order_flow=()) for history in books}
    # Перевірка — до створення експерименту: сесії `None` достатньо, бо до БД не доходить.
    with pytest.raises(OrderFlowNotCovered):
        await run_meta_experiment(
            None,  # type: ignore[arg-type]
            books,
            spec=BREAKOUT,
            stage=ORDER_FLOW_META_STAGE,
            **_common(split, feature_data=plain),
        )
    with pytest.raises(OrderFlowNotCovered):
        await run_direct_experiment(
            None,  # type: ignore[arg-type]
            books,
            stage=ORDER_FLOW_DIRECT_STAGE,
            **_common(split, feature_data=plain),
        )
    with pytest.raises(OrderFlowNotCovered):
        await run_optuna_study(
            None,  # type: ignore[arg-type]
            books,
            spec=BREAKOUT,
            n_trials=1,
            trial_bounds=(1, 30),
            stage=ORDER_FLOW_OPTUNA_STAGE,
            **_common(split, feature_data=plain),
        )


@pytest.mark.asyncio
async def test_stage_of_experiments_is_checked_before_the_database() -> None:
    books, split = _two_folds()
    with pytest.raises(ValueError, match="стаді"):
        await run_direct_experiment(None, books, stage="anything", **_common(split))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="стаді"):
        await run_meta_experiment(None, books, spec=BREAKOUT, stage="anything", **_common(split))  # type: ignore[arg-type]
    with pytest.raises(OptunaParamsError, match="стаді"):
        await run_optuna_study(
            None,  # type: ignore[arg-type]
            books,
            spec=BREAKOUT,
            n_trials=100,
            stage="derivatives_meta",
            **_common(split),
        )


def test_data_hash_includes_order_flow_and_keeps_old_hashes_without_it() -> None:
    books, _split = _two_fold_setup()
    with_flow = _flow_data(books)
    plain = {key: dataclasses.replace(value, order_flow=()) for key, value in with_flow.items()}
    changed = {key: dataclasses.replace(value, order_flow=value.order_flow[:-1]) for key, value in with_flow.items()}
    assert hash_inputs(books, with_flow) != hash_inputs(books, plain)
    assert hash_inputs(books, with_flow) != hash_inputs(books, changed)
    # Без потоку ордерів ключа немає: `data_hash` рядів, записаних до T2.27, не змінився.
    from app.ml.artifacts import _feature_payload

    assert "order_flow" not in _feature_payload(plain[BTC])
    assert "order_flow" in _feature_payload(with_flow[BTC])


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


async def _failed_trials(
    sessions: async_sessionmaker[AsyncSession],
    split: ResearchSplit,
    *,
    line: str,
    count: int,
    params: dict[str, Any],
) -> None:
    async with sessions() as session, session.begin():
        experiment_id = await create_experiment(
            session,
            split=split,
            research_line=line,
            symbols=(line,),
            label_type="meta",
            primary_strategy={},
            params=params,
            seed=_SEED,
        )
        for _ in range(count):
            await record_trial(session, experiment_id=experiment_id, split=split, state="FAILED", params={"x": 1})


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_stage_one_writes_direct_and_meta_in_their_own_stages(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.ml import meta_model

    trained: list[Any] = []
    original = meta_model.train_meta

    def _spy(*args: Any, **kwargs: Any) -> Any:
        run = original(*args, **kwargs)
        trained.append(run)
        return run

    monkeypatch.setattr(meta_model, "train_meta", _spy)
    books, split = _two_folds()
    sessions = _sessions(conn)
    report = await _stage_one(sessions, books, split)
    assert report.hold_out_opened is False
    direct, meta = await _experiments(sessions)
    assert (direct.params["stage"], direct.label_type) == (ORDER_FLOW_DIRECT_STAGE, "direct")
    assert (meta.params["stage"], meta.label_type) == (ORDER_FLOW_META_STAGE, "meta")
    assert meta.primary_strategy == BREAKOUT.metadata()
    assert "optuna_search" not in meta.params
    recipe = {key: str(value) if isinstance(value, Decimal) else value for key, value in lgbm_journal_params().items()}
    for item in (direct, meta):
        assert item.params["lgbm"] == recipe
        assert item.params["validation"] == direct.params["validation"]
        assert item.params["target"] == direct.params["target"]
        assert item.params["costs"] == direct.params["costs"]
        assert item.params["backtest"] == direct.params["backtest"]
    (direct_trial,) = await _trials(sessions, direct.id)
    (meta_trial,) = await _trials(sessions, meta.id)
    # Спроби лишаються `direct` і meta (G1 відрізняє їх за `params.stage` спроби), стадія дослідження — в експерименті.
    assert direct_trial.params["stage"] == DIRECT_STAGE
    assert meta_trial.params["stage"] == "meta_model"
    # Фічі — з потоком ордерів: без нього стадія не мала б сенсу.
    with_flow = feature_schema_hash(feature_columns({SOURCE_ORDER_FLOW}))
    assert direct_trial.params["feature_schema_hash"] == with_flow
    # Схему рецепта meta пише лише з підігнаним правилом входу (на двох прогрівних фолдах його немає): з прогону.
    (meta_run,) = trained
    assert [fold.model.schema_hash for fold in meta_run.folds] == [with_flow] * len(split.folds)
    async with sessions() as session:
        assert await line_trial_count(session, BTC) == ORDER_FLOW_STAGE_ONE_TRIALS
        assert (await session.execute(select(func.count()).select_from(HoldoutOpening))).scalar_one() == 0
        # Ітерація 2 цих фолдів не бачить `direct` потоку ордерів як свою.
        assert (
            await direct_runs_on_same_folds(
                session, split=split, trading_symbol=BTC, target=_TARGET, costs=_zero_costs()
            )
            == ()
        )
    assert [(rule.spec_name, rule.experiment_id, rule.trial_id) for rule in report.rules] == [
        ("direct_3class", direct.id, direct_trial.id),
        ("breakout · meta", meta.id, meta_trial.id),
    ]
    assert [signal.role for signal in report.signals] == ["direct", "meta"]
    # Два фолди, обидва прогрівні: угод немає, медіана 0 — сигналу немає, лінія зупиняється.
    assert not any(signal.passed for signal in report.signals)
    assert all(signal.n_folds == len(split.folds) for signal in report.signals)
    assert report.next_step == ORDER_FLOW_STOP


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_iteration_one_from_the_journal_does_not_see_order_flow_experiments(conn: AsyncConnection) -> None:
    iteration_books, split = _two_fold_setup()
    books, same_split = _two_folds()
    assert same_split == split
    sessions = _sessions(conn)
    first = await _cycle(sessions, iteration_books, split)
    await _stage_one(sessions, books, split)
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
    assert [rule.experiment_id for rule in restored.rules] == [rule.experiment_id for rule in first.rules]


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_second_stage_one_on_the_same_folds_is_refused_before_any_write(conn: AsyncConnection) -> None:
    books, split = _two_folds()
    sessions = _sessions(conn)
    await _stage_one(sessions, books, split)
    async with sessions() as session:
        before = await journal_trial_count(session)
    with pytest.raises(OrderFlowRefused) as refused:
        await _stage_one(sessions, books, split, seed=_SEED + 1)
    assert refused.value.kind == "repeated"
    async with sessions() as session:
        assert await journal_trial_count(session) == before
    assert len(await _experiments(sessions)) == 2


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_stage_one_budgets_are_checked_before_any_write(conn: AsyncConnection) -> None:
    books, split = _two_folds()
    sessions = _sessions(conn)
    # Спроби іншої лінії теж у N (рішення 0026): з ними етап 1 не вміщується в N ≤ 42.
    await _failed_trials(
        sessions, split, line=ETH, count=ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT - ORDER_FLOW_STAGE_ONE_TRIALS + 1, params={}
    )
    with pytest.raises(OrderFlowRefused) as journal:
        await _stage_one(sessions, books, split)
    assert journal.value.kind == "budget_journal"
    assert len(await _experiments(sessions)) == 1


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_stage_one_line_budget_counts_every_stage_one_trial_of_the_line(conn: AsyncConnection) -> None:
    books, split = _two_folds()
    sessions = _sessions(conn)
    # Спроба етапу 1 лінії вже є (не на цих фолдах): ще дві не вміщуються в бюджет лінії.
    await _failed_trials(sessions, split, line=BTC, count=1, params={"stage": ORDER_FLOW_META_STAGE})
    with pytest.raises(OrderFlowRefused) as refused:
        await _stage_one(sessions, books, split)
    assert refused.value.kind == "budget_line"
    assert len(await _experiments(sessions)) == 1


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_an_opened_holdout_refuses_both_stages(conn: AsyncConnection) -> None:
    books, split = _two_folds()
    sessions = _sessions(conn)
    await _failed_trials(sessions, split, line=ETH, count=1, params={})
    (other,) = await _experiments(sessions)
    version = await make_model(conn)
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
    with pytest.raises(OrderFlowRefused) as refused:
        await _stage_one(sessions, books, split)
    assert refused.value.kind == "holdout_opened"
    with pytest.raises(OrderFlowRefused) as search:
        await _search(sessions, books, split)
    assert search.value.kind == "holdout_opened"
    assert len(await _experiments(sessions)) == 1


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_direct_failure_still_runs_meta_keeps_the_failed_trial_and_forbids_a_repeat(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.ml import direct_model

    def _broken(*_args: object, **_kwargs: object) -> object:
        raise direct_model.DirectTrainError("фолд не навчився")

    monkeypatch.setattr(direct_model, "train_direct", _broken)
    books, split = _two_folds()
    sessions = _sessions(conn)
    with pytest.raises(direct_model.DirectTrainError):
        await _stage_one(sessions, books, split)
    direct, meta = await _experiments(sessions)
    assert direct.params["stage"] == ORDER_FLOW_DIRECT_STAGE
    (failed,) = await _trials(sessions, direct.id)
    assert failed.state == "FAILED"
    assert failed.params["stage"] == DIRECT_STAGE
    # Збій `direct` не забирає в лінії meta: повтор етапу 1 потім заборонено.
    assert meta.params["stage"] == ORDER_FLOW_META_STAGE
    (meta_trial,) = await _trials(sessions, meta.id)
    assert meta_trial.state == "COMPLETE"
    with pytest.raises(OrderFlowRefused) as refused:
        await _stage_one(sessions, books, split)
    assert refused.value.kind == "repeated"


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_search_needs_stage_one_and_its_signal(conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch) -> None:
    books, split = _two_folds()
    sessions = _sessions(conn)
    with pytest.raises(OrderFlowRefused) as missing:
        await _search(sessions, books, split)
    assert missing.value.kind == "missing"
    await _stage_one(sessions, books, split)
    # Обидва фолди прогрівні: умови немає — пошук не починається, нічого не пишеться.
    with pytest.raises(OrderFlowRefused) as none:
        await _search(sessions, books, split)
    assert none.value.kind == "no_signal"
    # Умову виконав лише `direct`: пошуку для `direct` ще немає (рішення власника 2026-12-22).
    monkeypatch.setattr(research_cycle, "stage_two_condition", lambda nets: True)
    monkeypatch.setattr(research_cycle, "_signal_passes", lambda role, nets: role == "direct")
    with pytest.raises(OrderFlowRefused) as only_direct:
        await _search(sessions, books, split)
    assert only_direct.value.kind == "direct_search_missing"
    assert len(await _experiments(sessions)) == 2
    # Інший seed — не ті спроби етапу 1: журнал не про цей прогін.
    monkeypatch.setattr(research_cycle, "_signal_passes", lambda role, nets: True)
    with pytest.raises(OrderFlowRefused) as other_seed:
        await _search(sessions, books, split, seed=_SEED + 1)
    assert other_seed.value.kind == "inconsistent"
    # Інші налаштування бектесту: етап 1 і точки пошуку рахувались би з різними грошима й лімітами.
    others: list[dict[str, Any]] = [
        {"initial_equity": _EQUITY * 2},
        {"maintenance_margin_rate": _MARGIN * 2},
        {"limits": _wide_limits().model_copy(update={"risk_per_trade_pct": Decimal("0.001")})},
    ]
    for other in others:
        with pytest.raises(OrderFlowRefused, match=next(iter(other))) as settings:
            await _search(sessions, books, split, **other)
        assert settings.value.kind == "inconsistent"
    assert len(await _experiments(sessions)) == 2


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_search_runs_optuna_on_meta_in_its_own_stage_resumes_and_stops_at_the_budget(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.ml import meta_model

    books, split = _two_folds()
    sessions = _sessions(conn)
    await _stage_one(sessions, books, split)
    trained: list[Any] = []
    original = meta_model.train_meta

    def _spy(*args: Any, **kwargs: Any) -> Any:
        run = original(*args, **kwargs)
        trained.append(run)
        return run

    monkeypatch.setattr(meta_model, "train_meta", _spy)
    monkeypatch.setattr(research_cycle, "_signal_passes", lambda role, nets: True)
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_OPTUNA_LINE_BUDGET", 1)
    first = await _search(sessions, books, split)
    assert (first.trials_recorded, first.trials_total, first.stopped) == (1, 1, False)
    *_stage, search = await _experiments(sessions)
    assert (search.params["stage"], search.label_type) == (ORDER_FLOW_OPTUNA_STAGE, "meta")
    assert search.primary_strategy == BREAKOUT.metadata()
    assert "optuna_search" in search.params
    assert search.params["validation"] == _stage[0].params["validation"]
    assert first.experiment_id == search.id
    # Перерваний пошук продовжує той самий експеримент до бюджету лінії, а не починає новий.
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_OPTUNA_LINE_BUDGET", 2)
    second = await _search(sessions, books, split)
    assert second.experiment_id == search.id
    assert (second.trials_recorded, second.trials_total) == (1, 2)
    trials = await _trials(sessions, search.id)
    assert len(trials) == 2
    with_flow = feature_schema_hash(feature_columns({SOURCE_ORDER_FLOW}))
    # Кожна точка вчилась з потоком ордерів (схема фолдів прогону; рецепт G1 пишеться лише з правилом входу).
    assert len(trained) == 2
    assert all(fold.model.schema_hash == with_flow for run in trained for fold in run.folds)
    assert len(await _experiments(sessions)) == 3
    # Бюджет вичерпано — повтор відмовляє до запису.
    with pytest.raises(OrderFlowRefused) as repeated:
        await _search(sessions, books, split)
    assert repeated.value.kind == "repeated"
    async with sessions() as session:
        assert await line_trial_count(session, BTC) == ORDER_FLOW_STAGE_ONE_TRIALS + 2


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("chosen_columns", "breakout_line")
async def test_search_journal_limit_is_checked_before_the_search_and_before_every_trial(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    books, split = _two_folds()
    sessions = _sessions(conn)
    await _stage_one(sessions, books, split)
    monkeypatch.setattr(research_cycle, "_signal_passes", lambda role, nets: True)
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_OPTUNA_LINE_BUDGET", 3)
    async with sessions() as session:
        total = await journal_trial_count(session)
    # План (3 точки) не вміщується в N: відмова до запису.
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_JOURNAL_LIMIT", total + 2)
    with pytest.raises(OrderFlowRefused) as refused:
        await _search(sessions, books, split)
    assert refused.value.kind == "budget_journal"
    assert len(await _experiments(sessions)) == 2
    # Паралельна спроба іншої лінії під час пошуку (воркер Optuna) не проштовхує N за межу: пошук зупиняється.
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_JOURNAL_LIMIT", total + 3)
    calls = {"n": 0}
    original = research_cycle.journal_trial_count

    async def _growing(session: AsyncSession) -> int:
        calls["n"] += 1
        found = await original(session)
        return found + (1 if calls["n"] > 1 else 0)

    monkeypatch.setattr(research_cycle, "journal_trial_count", _growing)
    report = await _search(sessions, books, split)
    assert report.stopped is True
    assert report.trials_total < 3
