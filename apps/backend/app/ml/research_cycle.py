"""Дослідницький цикл моделі, ітерація 1 (ТЗ §5А.3 п. 2–10, §5А.11 п. 1; T2.12).

Порядок: бейзлайни й кандидати на walk-forward → вибір 1–2 правил (`select_primary`) → по одному
meta-експерименту на правило → перегляд Gate G1 без запису. Кожна спроба — у журналі лінії, тож
N для DSR росте з кожним кроком.

Цикл hold-out не відкриває ніколи. Він повертає перегляди, а рішення відкрити hold-out приймає
людина окремим викликом `open_holdout_after_recheck` (§5А.10, крок 2; рішення 0074).

Ітерація 2 (T2.13) — пряме 3-класове прогнозування (`direct_model.py`) — запускається лише після
ітерації 1, що не пройшла G1 (`run_iteration_two` відмовляє інакше, ТЗ §5А.3 п. 13). Її спроба — у
тому ж журналі лінії, перегляд G1 — без відкриття hold-out. Окремим прогоном (T2.20) звіт ітерації 1
відновлюється з журналу (`iteration_one_from_journal`), а не передається з пам'яті.

Дослідження правил з даних деривативів (рішення 0057, T2.24) — `run_derivatives_research`: каталог
`DERIVATIVE_RUN_SPECS` (`always_flat` + `funding_extreme`) → вибір правила строго над `always_flat`
(`select_derivative_rule`) → meta-модель (без Optuna) і `rule_only` цього правила. Стадії журналу — власні
(`DERIVATIVES_STAGES`), тож звіт ітерації 1 з журналу їх не бачить. Бюджет (≤ 4 спроби на лінію, N ≤ 40) і заборона
повтору перевіряються до запису; hold-out цикл не відкриває, а `open_holdout_after_gate` для цих експериментів
відмовляє.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Literal

import optuna
from sqlalchemy import and_, func, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import get_logger
from app.ml.direct_model import DirectExperiment, run_direct_experiment
from app.ml.features import SOURCE_ORDER_FLOW, OrderFlowColumnsNotChosen, SymbolData, feature_columns
from app.ml.fingerprint import read_fingerprint, same_recorded_series
from app.ml.meta_model import MetaExperiment, run_meta_experiment
from app.ml.models import Experiment, ExperimentTrial, HoldoutOpening
from app.ml.optuna_search import run_optuna_study
from app.ml.statistics import (
    FoldOutcome,
    G1Preview,
    GateThresholds,
    fold_outcome_from_report,
    fold_outcomes_from_metrics,
    preview_gate_g1,
)
from app.ml.strategy import (
    BREAKOUT,
    DERIVATIVE_RUN_SPECS,
    EMA_CROSS,
    PRIMARY_CANDIDATES,
    SELECTION_CRITERION,
    DerivativeSelection,
    PrimarySelection,
    StrategyComparison,
    StrategySpec,
    SymbolHistory,
    backtest_fold_signals,
    compare_strategies,
    record_strategy_comparison,
    rule_fold_signals,
    select_derivative_rule,
    select_primary,
)
from app.ml.trade_sim import TargetParams
from app.ml.validation import (
    DERIVATIVES_CATALOG_STAGE,
    DERIVATIVES_META_STAGE,
    DERIVATIVES_RULE_ONLY_STAGE,
    DERIVATIVES_STAGES,
    DIRECT_STAGE,
    FINGERPRINT_KEY,
    ORDER_FLOW_COVERAGE_KEY,
    ORDER_FLOW_DIRECT_STAGE,
    ORDER_FLOW_META_STAGE,
    ORDER_FLOW_OPTUNA_STAGE,
    ORDER_FLOW_STAGES,
    BacktestSettings,
    OrderFlowCoverage,
    OrderFlowNotCovered,
    RecordedTrial,
    ResearchSplit,
    _lock_journal,
    _lock_line,
    backtest_from_payload,
    backtest_payload,
    costs_payload,
    create_experiment,
    is_current_backtest,
    journal_trial_count,
    order_flow_coverage_changes,
    record_trial,
    require_order_flow_features,
    target_payload,
    train_coverage_ms,
    validation_payload,
)
from app.risk.costs import CostModel
from app.risk.limits import RiskLimits

SessionFactory = async_sessionmaker[AsyncSession]

_LOG = get_logger("app.ml.research_cycle")

# Наступний крок, якщо жодне правило не пройшло перегляд G1 (§5А.11 п. 2).
ITERATION_TWO = "iteration_two"
# Хоча б одне правило пройшло перегляд. Відкриває hold-out лише людина (`open_holdout_after_recheck`).
WAIT_FOR_HUMAN_HOLDOUT = "wait_for_human_holdout"
# Ітерація 2 не пройшла G1: наступний крок — зміна символу або таймфрейму (ТЗ §5А.11 п. 3). Вирішує людина.
CHANGE_LINE_OR_TIMEFRAME = "change_line_or_timeframe"
# Ім'я перегляду прямого прогнозу в `RuleResult.spec_name` (правила meta мають назву стратегії).
DIRECT_SPEC_NAME = "direct_3class"
# `experiments.params.stage` експериментів ітерації 1: каталог правил і meta-модель обраного правила.
CATALOG_STAGE = "primary_strategy"
META_STAGE = "meta_model"


JournalProblem = Literal["missing", "ambiguous", "inconsistent", "repeated"]


class JournalMismatch(ValueError):
    """Журнал лінії не дає однозначної ітерації 1 для ітерації 2 (T2.20). `kind` — щоб людина знала, що робити.

    `missing` — ітерації 1 на цих фолдах, таргеті й витратах немає; `ambiguous` — кілька прогонів (який брати, вирішує
    людина); `inconsistent` — журнал не збігається з даними прогону (символи, seed, meta-спроби); `repeated` —
    ітерацію 2 на цих фолдах уже прогнано (повтор — прихований вибір, лише новим рішенням).
    """

    def __init__(self, kind: JournalProblem, message: str) -> None:
        super().__init__(message)
        self.kind: JournalProblem = kind


@dataclass(frozen=True, slots=True)
class RuleResult:
    """Перегляд G1 одного обраного правила. `passed` — лише про перегляд, не про відкриття.

    `passed` вимагає порогів ТЗ (без `preview.loosened`) і підігнаного правила входу: інакше відкриття
    hold-out не може дати `CANDIDATE`, і його не варто витрачати.
    """

    spec_name: str
    experiment_id: str
    trial_id: int
    decision_error: str | None
    preview: G1Preview

    @property
    def passed(self) -> bool:
        return (
            self.decision_error is None
            and self.preview.decision.passed
            and not self.preview.loosened
            and self.preview.dsr is not None
            and self.preview.pbo is not None
        )


@dataclass(frozen=True, slots=True)
class IterationOneReport:
    selection: PrimarySelection
    comparison_trials: tuple[RecordedTrial, ...]
    rules: tuple[RuleResult, ...]
    next_step: str
    # Цикл hold-out не відкриває. Поле фіксує це в звіті, а не лише в документації.
    hold_out_opened: bool = False
    # Порівняння каталогу (бейзлайни й кандидати по фолдах) — для звіту людині. Числа ті самі, що в журналі.
    comparison: StrategyComparison | None = None


def iteration_one_verdict(passed: Sequence[bool]) -> str:
    """Що далі після перегляду G1 обраних правил. Жодного відкриття тут не відбувається."""
    return WAIT_FOR_HUMAN_HOLDOUT if any(passed) else ITERATION_TWO


async def run_iteration_one(
    sessions: SessionFactory,
    histories: Sequence[SymbolHistory],
    *,
    split: ResearchSplit,
    trading_symbol: str,
    limits: RiskLimits,
    initial_equity: Decimal,
    maintenance_margin_rate: Decimal,
    seed: int,
    costs: CostModel | None = None,
    params: TargetParams | None = None,
    feature_data: Mapping[str, SymbolData] | None = None,
    thresholds: GateThresholds | None = None,
) -> IterationOneReport:
    """Ітерація 1 на вже завантаженій розбивці. Завантаження історій — окремий крок (`load_optuna_inputs`).

    Порівняння каталогу йде на тих самих фолдах, що й meta-експерименти: один `split`, один `seed`.
    Вибір `select_primary` — лише за OOS walk-forward, до будь-якого навчання meta-моделі.
    `sessions` — фабрика сесій: каталог і кожен meta-експеримент комітяться окремо, спроба `FAILED` —
    ще до прокидання винятку. Так журнал має кожну спробу, навіть якщо цикл упав посередині.
    Перегляди G1 — лише після запису спроб усіх обраних правил: кожен бачить повне N лінії і всіх
    суперників у PBO, як потім побачить `open_holdout_after_gate`.
    Таргет і витрати визначаються один раз (без явних — горизонт розбивки і `CostModel()`, як у
    `run_meta_experiment`) і йдуть і в порівняння каталогу, і в meta-експерименти, і в журнал каталогу.
    """
    target = params if params is not None else TargetParams(horizon_bars=split.horizon_bars)
    cost_model = costs if costs is not None else CostModel()
    fingerprint = await read_fingerprint(histories, feature_data, split=split)
    comparison = await asyncio.to_thread(
        compare_strategies,
        histories,
        split=split,
        trading_symbol=trading_symbol,
        limits=limits,
        initial_equity=initial_equity,
        maintenance_margin_rate=maintenance_margin_rate,
        seed=seed,
        costs=cost_model,
        params=target,
    )
    selection = select_primary(comparison)
    # Кожен крок — окрема транзакція, як спроби Optuna: те, що людина побачить у перегляді, уже в журналі,
    # і rollback викликача не стирає спроб (N для DSR не занижується).
    async with sessions() as session, session.begin():
        comparison_experiment = await create_experiment(
            session,
            split=split,
            research_line=trading_symbol,
            symbols=tuple(history.symbol for history in histories),
            label_type="meta",
            primary_strategy=selection.metadata(),
            params={
                "stage": CATALOG_STAGE,
                "target": target_payload(target),
                "costs": costs_payload(cost_model),
                "backtest": backtest_payload(
                    limits=limits, initial_equity=initial_equity, maintenance_margin_rate=maintenance_margin_rate
                ),
            },
            seed=seed,
        )
        comparison_trials = await record_strategy_comparison(
            session,
            experiment_id=comparison_experiment,
            comparison=comparison,
            fingerprint=fingerprint,
        )
    # Спершу всі спроби, потім перегляди: інакше перше правило бачило б менше N і не мало б суперника в PBO,
    # а людина — оптимістичніший перегляд, ніж порахує саме відкриття.
    recorded: list[tuple[StrategySpec, MetaExperiment]] = []
    for spec in selection.chosen:
        async with sessions() as session:
            try:
                meta = await run_meta_experiment(
                    session,
                    histories,
                    spec=spec,
                    split=split,
                    trading_symbol=trading_symbol,
                    limits=limits,
                    initial_equity=initial_equity,
                    maintenance_margin_rate=maintenance_margin_rate,
                    seed=seed,
                    costs=cost_model,
                    params=target,
                    feature_data=feature_data,
                )
            except Exception:
                # `run_meta_experiment` уже поклав у сесію спробу `FAILED` (модель навчена): фіксуємо її до
                # прокидання, інакше закриття сесії відкотило б її. Скасування (`CancelledError`) не пишеться.
                await _keep_failed_trial(session, spec.name)
                raise
            await session.commit()
        recorded.append((spec, meta))
    rules: list[RuleResult] = []
    async with sessions() as session:
        for spec, meta in recorded:
            preview = await preview_gate_g1(
                session,
                experiment_id=meta.experiment_id,
                trial_id=meta.trial.trial_id,
                stress=meta.run.stress,
                thresholds=thresholds,
            )
            rules.append(
                RuleResult(
                    spec_name=spec.name,
                    experiment_id=meta.experiment_id,
                    trial_id=meta.trial.trial_id,
                    decision_error=meta.decision_error,
                    preview=preview,
                )
            )
    return IterationOneReport(
        selection=selection,
        comparison_trials=comparison_trials,
        rules=tuple(rules),
        next_step=iteration_one_verdict(tuple(item.passed for item in rules)),
        comparison=comparison,
    )


async def iteration_one_from_journal(
    session: AsyncSession,
    *,
    split: ResearchSplit,
    trading_symbol: str,
    symbols: Sequence[str],
    seed: int,
    target: TargetParams,
    costs: CostModel,
    thresholds: GateThresholds | None = None,
) -> IterationOneReport:
    """Звіт ітерації 1 з журналу лінії — для ітерації 2 окремим прогоном (T2.20). Нічого не пише.

    Береться рівно один каталог (`stage = primary_strategy`) лінії з тією самою розбивкою, таргетом і витратами, а
    за ним — meta-експерименти обраних ним правил (без пошуку Optuna): по одному на правило, у порядку вибору, кожен
    з однією `COMPLETE`-спробою. Символи й seed каталогу і meta мають збігатися з прогоном ітерації 2. Інакше —
    `JournalMismatch` з причиною: немає, кілька прогонів (який брати, вирішує людина), журнал не збігається.

    Перегляди G1 рахуються наново на поточному журналі — так, як їх зараз порахувало б `open_holdout_after_gate`.
    З новими спробами лінії вони можуть відрізнятися від звіту ітерації 1 (N для DSR росте,
    суперники в PBO змінюються). `hold_out_opened` — чи лінія або будь-яка лінія на цьому самому відрізку вже
    відкривала hold-out (рішення 0026): тоді ітерація 2 відмовляє.
    """
    # Каталог і meta іншої семантики бектесту (до T2.23 — вхід на свічці виходу за `open`) не беруться: звіт
    # ітерації 1 не змішує двох бектестів (рішення 0056). `direct_runs_on_same_folds` рахує будь-яку семантику:
    # повтор ітерації 2 на тих самих фолдах — прихований вибір, хоч яким бектестом пораховано попередній.
    same = [
        item
        for item in await _same_folds(session, split=split, trading_symbol=trading_symbol, target=target, costs=costs)
        if is_current_backtest(item.params.get("backtest"))
    ]
    catalogs = [item for item in same if item.params.get("stage") == CATALOG_STAGE]
    if not catalogs:
        raise JournalMismatch("missing", "ітерації 1 з цією розбивкою, таргетом і витратами в журналі лінії немає")
    if len(catalogs) > 1:
        names = ", ".join(item.id for item in catalogs)
        raise JournalMismatch(
            "ambiguous",
            f"у журналі кілька прогонів ітерації 1 на тих самих фолдах ({names}): який брати, вирішує людина",
        )
    catalog = catalogs[0]
    selection = _selection_from_journal(catalog.primary_strategy)
    metas = [
        item
        for item in same
        if item.params.get("stage") == META_STAGE
        and item.label_type == "meta"
        and "optuna_search" not in item.params
        and (item.created_at_ms, item.id) > (catalog.created_at_ms, catalog.id)
    ]
    if [item.primary_strategy for item in metas] != [spec.metadata() for spec in selection.chosen]:
        raise JournalMismatch(
            "inconsistent", f"meta-експерименти після каталогу {catalog.id} не збігаються з обраними правилами"
        )
    for item in (catalog, *metas):
        if list(item.symbols) != list(symbols):
            raise JournalMismatch("inconsistent", f"символи експерименту {item.id} не ті, що в цьому прогоні")
        if item.seed != seed:
            raise JournalMismatch("inconsistent", f"seed експерименту {item.id} — {item.seed}, а не {seed}")
    comparison_trials = tuple(
        RecordedTrial(
            experiment_id=catalog.id,
            trial_id=trial.id,
            trial_no=trial.trial_no,
            line_trial_no=int(trial.metrics["line_trial_no"]),
        )
        for trial in await _trials(session, catalog.id)
    )
    if not comparison_trials:
        raise JournalMismatch("inconsistent", f"у каталозі {catalog.id} немає спроб")
    rules: list[RuleResult] = []
    for spec, meta in zip(selection.chosen, metas, strict=True):
        trials = await _trials(session, meta.id)
        if len(trials) != 1 or trials[0].state != "COMPLETE":
            raise JournalMismatch(
                "inconsistent", f"meta-експеримент {meta.id} ітерації 1 не завершився однією COMPLETE-спробою"
            )
        trial = trials[0]
        preview = await preview_gate_g1(session, experiment_id=meta.id, trial_id=trial.id, thresholds=thresholds)
        error = trial.params.get("decision_error")
        rules.append(
            RuleResult(
                spec_name=spec.name,
                experiment_id=meta.id,
                trial_id=trial.id,
                decision_error=None if error is None else str(error),
                preview=preview,
            )
        )
    return IterationOneReport(
        selection=selection,
        comparison_trials=comparison_trials,
        rules=tuple(rules),
        next_step=iteration_one_verdict(tuple(item.passed for item in rules)),
        hold_out_opened=await _segment_opened(session, split=split, trading_symbol=trading_symbol),
    )


async def _segment_opened(session: AsyncSession, *, split: ResearchSplit, trading_symbol: str) -> bool:
    """Чи лінія або будь-яка лінія на вікні, що перетинає hold-out розбивки, уже відкривала hold-out.

    Відрізок спільний для всіх ліній (рішення 0026): відкриття вікна будь-якою лінією теж закриває ітерацію 2 і
    дослідження деривативів.
    """
    opened = await session.scalar(
        select(func.count())
        .select_from(HoldoutOpening)
        .where(
            or_(
                HoldoutOpening.research_line == trading_symbol,
                and_(
                    HoldoutOpening.holdout_from_ms < split.holdout_to_ms,
                    HoldoutOpening.holdout_to_ms > split.holdout_from_ms,
                ),
            )
        )
    )
    return bool(opened)


async def direct_runs_on_same_folds(
    session: AsyncSession,
    *,
    split: ResearchSplit,
    trading_symbol: str,
    target: TargetParams,
    costs: CostModel,
) -> tuple[str, ...]:
    """Експерименти `direct` лінії на тих самих фолдах, таргеті й витратах (будь-який seed, стан спроби і семантика
    бектесту).

    Ітерація 2 на них — одна: повтор з іншим seed — прихований вибір кращого прогону (T2.20, рев'ю).
    """
    same = await _same_folds(session, split=split, trading_symbol=trading_symbol, target=target, costs=costs)
    return tuple(item.id for item in same if item.params.get("stage") == DIRECT_STAGE)


async def _same_folds(
    session: AsyncSession,
    *,
    split: ResearchSplit,
    trading_symbol: str,
    target: TargetParams,
    costs: CostModel,
) -> list[Experiment]:
    expected = {
        "validation": validation_payload(split),
        "target": target_payload(target),
        "costs": costs_payload(costs),
    }
    found = (
        (
            await session.execute(
                select(Experiment)
                .where(Experiment.research_line == trading_symbol)
                .order_by(Experiment.created_at_ms, Experiment.id)
            )
        )
        .scalars()
        .all()
    )
    return [item for item in found if all(item.params.get(key) == value for key, value in expected.items())]


def _selection_from_journal(primary: dict[str, object]) -> PrimarySelection:
    """`PrimarySelection` з `experiments.primary_strategy` каталогу. Лише зафіксовані кандидати."""
    if primary.get("criterion") != SELECTION_CRITERION:
        raise JournalMismatch("inconsistent", "критерій вибору в журналі каталогу не той, що в коді")
    selected = primary.get("selected")
    beats_flat = primary.get("beats_flat")
    if not isinstance(selected, list) or not isinstance(beats_flat, list):
        raise JournalMismatch("inconsistent", "вибір правил у журналі каталогу зіпсований")
    chosen: list[StrategySpec] = []
    for item in selected:
        spec = next((candidate for candidate in PRIMARY_CANDIDATES if candidate.metadata() == item), None)
        if spec is None:
            raise JournalMismatch("inconsistent", f"правило {item!r} з журналу — не зафіксований кандидат")
        chosen.append(spec)
    if any(type(flag) is not bool for flag in beats_flat):
        raise JournalMismatch("inconsistent", "beats_flat у журналі каталогу зіпсований")
    return PrimarySelection(chosen=tuple(chosen), beats_flat=tuple(beats_flat))


async def _trials(session: AsyncSession, experiment_id: str) -> list[ExperimentTrial]:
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


@dataclass(frozen=True, slots=True)
class IterationTwoReport:
    """Пряме 3-класове прогнозування: один перегляд G1. `hold_out_opened` завжди `False`, як і в ітерації 1."""

    experiment: RuleResult
    next_step: str
    hold_out_opened: bool = False


def iteration_two_verdict(passed: bool) -> str:
    """Після ітерації 2 — відкриття hold-out людиною, або зміна символу чи таймфрейму (§5А.11 п. 3)."""
    return WAIT_FOR_HUMAN_HOLDOUT if passed else CHANGE_LINE_OR_TIMEFRAME


async def run_iteration_two(
    sessions: SessionFactory,
    histories: Sequence[SymbolHistory],
    *,
    after: IterationOneReport,
    split: ResearchSplit,
    trading_symbol: str,
    limits: RiskLimits,
    initial_equity: Decimal,
    maintenance_margin_rate: Decimal,
    seed: int,
    costs: CostModel | None = None,
    params: TargetParams | None = None,
    feature_data: Mapping[str, SymbolData] | None = None,
    thresholds: GateThresholds | None = None,
) -> IterationTwoReport:
    """Ітерація 2 лише після ітерації 1, що не пройшла G1 (ТЗ §5А.3 п. 13). Інакше `ValueError` до будь-якого запису.

    Одна на фолди, таргет і витрати: якщо на лінії вже є експеримент `direct` з ними — `JournalMismatch("repeated")`
    до будь-якого запису (T2.20).

    Спроба `direct` пишеться в журнал лінії й кожна її частина комітиться окремо, як в ітерації 1.
    Перегляд G1 — після запису спроби; hold-out не відкривається.
    """
    if after.hold_out_opened or after.next_step != ITERATION_TWO:
        raise ValueError("ітерація 2 лише після ітерації 1, що не пройшла G1 (ТЗ §5А.3 п. 13)")
    target = params if params is not None else TargetParams(horizon_bars=split.horizon_bars)
    cost_model = costs if costs is not None else CostModel()
    async with sessions() as session:
        # Ті самі фолди, що в ітерації 1 (T2.13, рев'ю): розбивка і лінія мають збігатися з експериментами перегляду.
        await _require_same_folds(session, after, split=split, trading_symbol=trading_symbol)
        # Одна ітерація 2 на фолди, таргет і витрати (T2.20, рев'ю): повтор з іншим seed — прихований вибір.
        earlier = await direct_runs_on_same_folds(
            session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model
        )
        if earlier:
            raise JournalMismatch(
                "repeated",
                f"ітерацію 2 на цих фолдах уже прогнано ({', '.join(earlier)}): повтор — лише новим рішенням",
            )
        try:
            recorded = await run_direct_experiment(
                session,
                histories,
                split=split,
                trading_symbol=trading_symbol,
                limits=limits,
                initial_equity=initial_equity,
                maintenance_margin_rate=maintenance_margin_rate,
                seed=seed,
                costs=cost_model,
                params=target,
                feature_data=feature_data,
            )
        except Exception:
            # `run_direct_experiment` уже поклав у сесію спробу `FAILED`: фіксуємо її до прокидання винятку.
            await _keep_failed_trial(session, DIRECT_SPEC_NAME)
            raise
        await session.commit()
    async with sessions() as session:
        preview = await preview_gate_g1(
            session,
            experiment_id=recorded.experiment_id,
            trial_id=recorded.trial.trial_id,
            thresholds=thresholds,
        )
    evaluation = recorded.evaluation
    result = RuleResult(
        spec_name=DIRECT_SPEC_NAME,
        experiment_id=recorded.experiment_id,
        trial_id=recorded.trial.trial_id,
        decision_error=evaluation.decision_error or evaluation.cross_error,
        preview=preview,
    )
    return IterationTwoReport(experiment=result, next_step=iteration_two_verdict(result.passed))


async def _require_same_folds(
    session: AsyncSession,
    after: IterationOneReport,
    *,
    split: ResearchSplit,
    trading_symbol: str,
) -> None:
    """Експерименти ітерації 1 мають ту саму розбивку і лінію, що й ітерація 2. Інакше — `ValueError` без запису."""
    expected = validation_payload(split)
    ids = {rule.experiment_id for rule in after.rules} | {trial.experiment_id for trial in after.comparison_trials}
    for experiment_id in sorted(ids):
        experiment = await session.get(Experiment, experiment_id)
        if experiment is None:
            raise ValueError(f"експеримента {experiment_id} ітерації 1 немає в журналі")
        if experiment.research_line != trading_symbol:
            raise ValueError("лінія ітерації 2 не та, що в ітерації 1")
        if experiment.params.get("validation") != expected:
            raise ValueError("розбивка ітерації 2 не та, що в ітерації 1 (ті самі фолди обов'язкові)")


async def _keep_failed_trial(session: AsyncSession, spec_name: str) -> None:
    """Закомітити спробу `FAILED` перед прокиданням винятку. Невдалий commit — у лог; далі летить
    початковий виняток, бо він пояснює збій, а не commit."""
    try:
        await session.commit()
    except SQLAlchemyError as exc:
        _LOG.error("research_cycle_failed_trial_not_committed", strategy=spec_name, error=type(exc).__name__)


# ---------------------------------------------------------------- дослідження деривативів (рішення 0057, T2.24)

# Бюджет спроб (рішення 0057, розділ 3; власник 2026-12-09): ≤ 4 спроби деривативів на лінію і N журналу ≤ 40 після
# прогону. Перевищити — лише новим рішенням.
DERIVATIVES_LINE_BUDGET: int = 4
DERIVATIVES_JOURNAL_LIMIT: int = 40
# План прогону лінії: каталог (`always_flat` + `funding_extreme`), meta і `rule_only` обраного правила. Бюджет
# перевіряється на весь план, навіть якщо правило не обійде `always_flat` і meta з `rule_only` не буде.
DERIVATIVES_PLANNED_TRIALS: int = len(DERIVATIVE_RUN_SPECS) + 2
# Наступний крок: G1 не пройдено — стоп лінії (висновок про відсутність переваги — після обох ліній, рішення 0057,
# розділ 4); пройдено — окрема задача до hold-out (live-дані деривативів, торговий шлях, 4h у live).
DERIVATIVES_STOP = "derivatives_stop"
DERIVATIVES_SEPARATE_TASK = "derivatives_separate_task"

DerivativesProblem = Literal["repeated", "holdout_opened", "budget_line", "budget_journal"]


class DerivativesRefused(ValueError):
    """Дослідження деривативів відмовлено до будь-якого запису (рішення 0057). `kind` — щоб людина знала, що робити.

    `repeated` — каталог деривативів на цих фолдах, таргеті й витратах у лінії вже є (повтор з іншим seed —
    прихований вибір); `holdout_opened` — відрізок уже відкривали (оцінка після перегляду hold-out — не дослідження);
    `budget_line` / `budget_journal` — план не вміщується в бюджет лінії чи журналу.
    """

    def __init__(self, kind: DerivativesProblem, message: str) -> None:
        super().__init__(message)
        self.kind: DerivativesProblem = kind


@dataclass(frozen=True, slots=True)
class DerivativesReport:
    """Прогін дослідження деривативів однієї лінії. `rules` порожній, якщо правило не обійшло `always_flat`.

    `rule_only_stress` — стрес (`cost_factor = 2`) тих самих сигналів `rule_only` по фолдах; для meta стрес —
    у її прогоні. `hold_out_opened` завжди `False`: цикл hold-out не відкриває.
    """

    selection: DerivativeSelection
    comparison: StrategyComparison
    catalog_trials: tuple[RecordedTrial, ...]
    rules: tuple[RuleResult, ...]
    rule_only_stress: tuple[FoldOutcome, ...]
    next_step: str
    hold_out_opened: bool = False


def derivatives_verdict(passed: Sequence[bool]) -> str:
    """Що далі після переглядів G1 meta і `rule_only`. Жодного відкриття тут не відбувається."""
    return DERIVATIVES_SEPARATE_TASK if any(passed) else DERIVATIVES_STOP


async def run_derivatives_research(
    sessions: SessionFactory,
    histories: Sequence[SymbolHistory],
    *,
    split: ResearchSplit,
    trading_symbol: str,
    limits: RiskLimits,
    initial_equity: Decimal,
    maintenance_margin_rate: Decimal,
    seed: int,
    costs: CostModel | None = None,
    params: TargetParams | None = None,
    feature_data: Mapping[str, SymbolData] | None = None,
    thresholds: GateThresholds | None = None,
) -> DerivativesReport:
    """Дослідження правил з даних деривативів на одній лінії (рішення 0057, розділ 3). Hold-out не відкриває.

    1. Каталог `DERIVATIVE_RUN_SPECS` на тих самих фолдах, що ітерація 1 (`always_flat` пишеться заново, +1 до N).
    2. `select_derivative_rule`: правило строго над `always_flat` за медіаною фолдів торгового символу, інакше стоп.
    3. Для обраного — `rule_only` у власному експерименті: та сама спроба правила, що в каталозі (ряд R той самий),
       окремо в N; стрес — ті самі сигнали (`rule_fold_signals`) з подвоєними витратами. Потім meta-модель
       (`run_meta_experiment`, рецепт `lgbm_journal_params()`, без Optuna). `rule_only` — першим: збій навчання meta
       не забирає висновку про правило без ML (повтор потім заборонено).

    Кожна історія має нести ряди деривативів (`SymbolHistory.derivatives`), інакше `ValueError` до БД. Повтор на тих
    самих фолдах (будь-який seed), відкритий відрізок, бюджет лінії (`DERIVATIVES_LINE_BUDGET` спроб деривативів) і
    журналу (`DERIVATIVES_JOURNAL_LIMIT` спроб після прогону) — `DerivativesRefused` до будь-якого запису; перевірка
    повторюється під lock журналу й лінії в транзакції каталогу. Таймфрейм і таргет (варіант B) задає раннер.
    Запис і перегляди — як в ітерації 1: кожен експеримент комітиться окремо, `FAILED` meta — до прокидання винятку,
    перегляди G1 — після запису всіх спроб.
    """
    if not histories or any(history.derivatives is None for history in histories):
        raise ValueError("дослідження рішення 0057 потребує рядів деривативів кожної історії (`derivatives`)")
    trading = next((history for history in histories if history.symbol == trading_symbol), None)
    if trading is None:
        raise ValueError("торгового символу немає серед історій")
    target = params if params is not None else TargetParams(horizon_bars=split.horizon_bars)
    cost_model = costs if costs is not None else CostModel()
    async with sessions() as session:
        await _require_derivatives_allowed(
            session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model
        )
    fingerprint = await read_fingerprint(histories, feature_data, split=split)
    comparison = await asyncio.to_thread(
        compare_strategies,
        histories,
        split=split,
        trading_symbol=trading_symbol,
        limits=limits,
        initial_equity=initial_equity,
        maintenance_margin_rate=maintenance_margin_rate,
        seed=seed,
        costs=cost_model,
        params=target,
        specs=DERIVATIVE_RUN_SPECS,
    )
    selection = select_derivative_rule(comparison)
    backtest = backtest_payload(
        limits=limits, initial_equity=initial_equity, maintenance_margin_rate=maintenance_margin_rate
    )
    common_params = {"target": target_payload(target), "costs": costs_payload(cost_model), "backtest": backtest}
    symbols = tuple(history.symbol for history in histories)
    async with sessions() as session, session.begin():
        # Під lock журналу й лінії: паралельний прогін не пройде перевірку разом з цим.
        await _lock_journal(session)
        await _lock_line(session, trading_symbol)
        await _require_derivatives_allowed(
            session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model
        )
        catalog_id = await create_experiment(
            session,
            split=split,
            research_line=trading_symbol,
            symbols=symbols,
            label_type="meta",
            primary_strategy=selection.metadata(),
            params={"stage": DERIVATIVES_CATALOG_STAGE, **common_params},
            seed=seed,
        )
        catalog_trials = await record_strategy_comparison(
            session, experiment_id=catalog_id, comparison=comparison, fingerprint=fingerprint
        )
    chosen = selection.chosen
    if chosen is None:
        return DerivativesReport(
            selection=selection,
            comparison=comparison,
            catalog_trials=catalog_trials,
            rules=(),
            rule_only_stress=(),
            next_step=DERIVATIVES_STOP,
        )
    variant = next(item for item in comparison.variants if item.spec == chosen)
    stress = await asyncio.to_thread(
        _rule_only_stress,
        trading,
        chosen,
        split=split,
        limits=limits,
        initial_equity=initial_equity,
        maintenance_margin_rate=maintenance_margin_rate,
        seed=seed,
        costs=cost_model,
        params=target,
    )
    # `rule_only` — до meta: йому навчання не потрібне, і збій meta (повтор потім заборонено) не забере в лінії
    # висновку про правило без ML.
    async with sessions() as session, session.begin():
        rule_only_id = await create_experiment(
            session,
            split=split,
            research_line=trading_symbol,
            symbols=symbols,
            label_type="rule_only",
            primary_strategy=chosen.metadata(),
            params={"stage": DERIVATIVES_RULE_ONLY_STAGE, **common_params},
            seed=seed,
        )
        # Та сама спроба правила, що в каталозі: ряд R і угоди ті самі, але `rule_only` — окрема спроба в N.
        rule_only = await record_trial(
            session,
            experiment_id=rule_only_id,
            split=split,
            state="COMPLETE",
            params={"role": "rule_only", "strategy": chosen.metadata()},
            folds=variant.folds,
            fingerprint=fingerprint,
        )
    async with sessions() as session:
        try:
            meta = await run_meta_experiment(
                session,
                histories,
                spec=chosen,
                split=split,
                trading_symbol=trading_symbol,
                limits=limits,
                initial_equity=initial_equity,
                maintenance_margin_rate=maintenance_margin_rate,
                seed=seed,
                costs=cost_model,
                params=target,
                feature_data=feature_data,
                stage=DERIVATIVES_META_STAGE,
            )
        except Exception:
            await _keep_failed_trial(session, chosen.name)
            raise
        await session.commit()
    async with sessions() as session:
        meta_preview = await preview_gate_g1(
            session,
            experiment_id=meta.experiment_id,
            trial_id=meta.trial.trial_id,
            stress=meta.run.stress,
            thresholds=thresholds,
        )
        rule_preview = await preview_gate_g1(
            session,
            experiment_id=rule_only_id,
            trial_id=rule_only.trial_id,
            stress=stress,
            thresholds=thresholds,
        )
    rules = (
        RuleResult(
            spec_name=f"{chosen.name} · meta",
            experiment_id=meta.experiment_id,
            trial_id=meta.trial.trial_id,
            decision_error=meta.decision_error,
            preview=meta_preview,
        ),
        RuleResult(
            spec_name=f"{chosen.name} · rule_only",
            experiment_id=rule_only_id,
            trial_id=rule_only.trial_id,
            decision_error=None,
            preview=rule_preview,
        ),
    )
    return DerivativesReport(
        selection=selection,
        comparison=comparison,
        catalog_trials=catalog_trials,
        rules=rules,
        rule_only_stress=stress,
        next_step=derivatives_verdict(tuple(item.passed for item in rules)),
    )


def _rule_only_stress(
    history: SymbolHistory,
    spec: StrategySpec,
    *,
    split: ResearchSplit,
    limits: RiskLimits,
    initial_equity: Decimal,
    maintenance_margin_rate: Decimal,
    seed: int,
    costs: CostModel,
    params: TargetParams,
) -> tuple[FoldOutcome, ...]:
    """Стрес G1 `rule_only`: ті самі сигнали фолду, що торгував каталог, з подвійними витратами."""
    outcomes: list[FoldOutcome] = []
    for fold in split.folds:
        signals = rule_fold_signals(history, spec, split=split, fold=fold, seed=seed)
        report = backtest_fold_signals(
            history,
            signals,
            split=split,
            fold=fold,
            limits=limits,
            initial_equity=initial_equity,
            maintenance_margin_rate=maintenance_margin_rate,
            seed=seed,
            costs=costs,
            params=params,
            cost_factor=Decimal(2),
        )
        outcomes.append(fold_outcome_from_report(report, below_min_trades=fold.below_min_trades))
    return tuple(outcomes)


async def _require_derivatives_allowed(
    session: AsyncSession,
    *,
    split: ResearchSplit,
    trading_symbol: str,
    target: TargetParams,
    costs: CostModel,
) -> None:
    """Повтор, відкритий відрізок і бюджет (рішення 0057, розділ 3) — `DerivativesRefused` до будь-якого запису."""
    same = await _same_folds(session, split=split, trading_symbol=trading_symbol, target=target, costs=costs)
    earlier = [item.id for item in same if item.params.get("stage") == DERIVATIVES_CATALOG_STAGE]
    if earlier:
        raise DerivativesRefused(
            "repeated",
            f"дослідження деривативів на цих фолдах уже прогнано ({', '.join(earlier)}): повтор — лише новим рішенням",
        )
    if await _segment_opened(session, split=split, trading_symbol=trading_symbol):
        raise DerivativesRefused(
            "holdout_opened", "hold-out цього відрізка вже відкривали: дослідження після перегляду — не дослідження"
        )
    used = await _derivatives_line_trials(session, trading_symbol)
    if used + DERIVATIVES_PLANNED_TRIALS > DERIVATIVES_LINE_BUDGET:
        raise DerivativesRefused(
            "budget_line",
            f"у лінії вже {used} спроб деривативів, план {DERIVATIVES_PLANNED_TRIALS}: бюджет лінії "
            f"{DERIVATIVES_LINE_BUDGET} (рішення 0057)",
        )
    total = await journal_trial_count(session)
    if total + DERIVATIVES_PLANNED_TRIALS > DERIVATIVES_JOURNAL_LIMIT:
        raise DerivativesRefused(
            "budget_journal",
            f"у журналі {total} спроб, план {DERIVATIVES_PLANNED_TRIALS}: межа N {DERIVATIVES_JOURNAL_LIMIT} "
            "(рішення 0057)",
        )


async def _derivatives_line_trials(session: AsyncSession, trading_symbol: str) -> int:
    """Спроби деривативів лінії: експерименти зі стадією з `DERIVATIVES_STAGES`, будь-які фолди, seed і стан."""
    found = await session.execute(
        select(Experiment.id, Experiment.params).where(Experiment.research_line == trading_symbol)
    )
    ids = [row.id for row in found if isinstance(row.params, dict) and row.params.get("stage") in DERIVATIVES_STAGES]
    if not ids:
        return 0
    count = await session.scalar(
        select(func.count()).select_from(ExperimentTrial).where(ExperimentTrial.experiment_id.in_(ids))
    )
    return int(count or 0)


# ---------------------------------------------------------------- дослідження потоку ордерів (рішення 0060, T2.27)

# Етап 1 (рішення 0060, розділ 4): `direct` і meta з фічами потоку ордерів на лінію, рецепт журналу, без Optuna;
# N журналу після етапу 1 — не більше 42. Етап 2 — лише за умовою, ≤ 30 точок Optuna на лінію, N ≤ 102.
# Перевищити — лише новим рішенням.
ORDER_FLOW_STAGE_ONE_TRIALS: int = 2
ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT: int = 42
ORDER_FLOW_OPTUNA_LINE_BUDGET: int = 30
ORDER_FLOW_JOURNAL_LIMIT: int = 102
# Умова етапу 2: медіана чистого результату торгового символу по фолдах > 0 і стільки фолдів у плюсі. Фолди — усі
# фолди розбивки, прогрівні теж (рішення власника 2026-12-22): угод у них немає, результат 0, і в плюсі вони не бувають.
ORDER_FLOW_MIN_POSITIVE_FOLDS: int = 4
# Правило meta лінії — те, яке обрала ітерація 1 варіанта B (BTC — `exp-0005`/`exp-0006`, ETH — `exp-0010`/`exp-0011`).
ORDER_FLOW_META_RULES: Mapping[str, StrategySpec] = {"BTC/USDT:USDT": EMA_CROSS, "ETH/USDT:USDT": BREAKOUT}
# Дані, на яких обрано `ORDER_FLOW_REPLACED_PRICE_COLUMNS` (рішення 0060, розділ 3, 2026-12-25): train першого фолду
# `[start, end)` мс UTC (2021-10-15 00:00 … 2022-10-07 00:00) і символи. Вибір зроблено без журналу, тож інша розбивка
# лінії — відмова `choice_mismatch`: спершу звірити вибір командою `python -m app.ml.order_flow_columns`.
ORDER_FLOW_CHOICE_WINDOW_MS: tuple[int, int] = (1_634_256_000_000, 1_665_100_800_000)
ORDER_FLOW_CHOICE_SYMBOLS: tuple[str, ...] = (
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
    "SOL/USDT:USDT",
    "XRP/USDT:USDT",
    "BNB/USDT:USDT",
    "DOGE/USDT:USDT",
    "ADA/USDT:USDT",
    "LTC/USDT:USDT",
)
ORDER_FLOW_STAGE_ONE_STAGES: frozenset[str] = frozenset({ORDER_FLOW_DIRECT_STAGE, ORDER_FLOW_META_STAGE})
# Наступний крок після етапу 1 або пошуку. G1 на порогах ТЗ — окрема задача live до hold-out (рішення 0060, розділ 5).
ORDER_FLOW_STOP = "order_flow_stop"
ORDER_FLOW_OPTUNA = "order_flow_optuna"
ORDER_FLOW_DIRECT_SEARCH = "order_flow_direct_search"
ORDER_FLOW_SEPARATE_TASK = "order_flow_separate_task"
# Ім'я перегляду meta в `RuleResult.spec_name` (direct — `DIRECT_SPEC_NAME`).
_META_SUFFIX = " · meta"

OrderFlowProblem = Literal[
    "columns_not_chosen",
    "choice_mismatch",
    "not_covered",
    "gaps_stale",
    "repeated",
    "holdout_opened",
    "budget_line",
    "budget_journal",
    "missing",
    "inconsistent",
    "no_signal",
    "direct_search_missing",
]
OrderFlowRole = Literal["direct", "meta"]


class OrderFlowRefused(ValueError):
    """Стадію `order_flow` відмовлено до будь-якого запису (рішення 0060). `kind` — щоб людина знала, що робити.

    `columns_not_chosen` — колонки, що поступаються потоку ордерів, ще не обрано; `choice_mismatch` — train першого
    фолду або символи не ті, на яких їх обрано (`ORDER_FLOW_CHOICE_*`); `not_covered` — потік ордерів не покриває
    train якогось фолду (без нових фіч спроба лише збільшила б N) або його прогалини викидають більше рядків, ніж
    дозволяють межі рішення 0060 (`ORDER_FLOW_MAX_*`); `gaps_stale` — розбіжна година без відкритої прогалини
    (`OrderFlowGapsStale` завантажувача, перекладає раннер); `repeated` — етап 1 на цих фолдах уже прогнано
    або пошук пройшов бюджет; `holdout_opened` — відрізок уже відкривали; `budget_line` / `budget_journal` — план
    не вміщується в бюджет; `missing` / `inconsistent` — для пошуку немає етапу 1 лінії на цих фолдах або журнал не
    збігається з прогоном; `no_signal` — етап 1 не виконав умови етапу 2; `direct_search_missing` — умову виконав
    лише `direct`, а пошуку для `direct` немає (рішення власника 2026-12-22: лише окремою роботою).
    """

    def __init__(self, kind: OrderFlowProblem, message: str) -> None:
        super().__init__(message)
        self.kind: OrderFlowProblem = kind


@dataclass(frozen=True, slots=True)
class StageTwoSignal:
    """Умова етапу 2 для однієї спроби етапу 1 — з журналу (фолди торгового символу після витрат).

    Спроба не `COMPLETE` сигналу не дає (`median_net_usd` — `None`).
    """

    role: OrderFlowRole
    spec_name: str
    experiment_id: str
    trial_id: int
    state: str
    median_net_usd: Decimal | None
    positive_folds: int
    n_folds: int
    passed: bool


@dataclass(frozen=True, slots=True)
class OrderFlowReport:
    """Етап 1 стадії `order_flow` однієї лінії: перегляди G1 і умова етапу 2. Hold-out не відкривається.

    `coverage` — рядки, які викинули прогалини потоку ордерів, за символом і фолдом.
    """

    rules: tuple[RuleResult, ...]
    signals: tuple[StageTwoSignal, ...]
    next_step: str
    coverage: OrderFlowCoverage
    hold_out_opened: bool = False


@dataclass(frozen=True, slots=True)
class OrderFlowSearchReport:
    """Етап 2 (Optuna) стадії `order_flow` однієї лінії. `best` — найкраща `COMPLETE`-точка за метрикою пошуку.

    `stopped` — пошук зупинено межею N журналу (`ORDER_FLOW_JOURNAL_LIMIT`) до бюджету лінії. `coverage` — як в етапі 1.
    """

    experiment_id: str
    trials_recorded: int
    trials_total: int
    stopped: bool
    best: RuleResult | None
    signals: tuple[StageTwoSignal, ...]
    next_step: str
    coverage: OrderFlowCoverage
    hold_out_opened: bool = False


def stage_two_condition(nets: Sequence[Decimal]) -> bool:
    """Умова етапу 2 (рішення 0060, розділ 4): медіана фолдів > 0 і ≥ `ORDER_FLOW_MIN_POSITIVE_FOLDS` у плюсі.

    `nets` — чистий результат торгового символу кожного фолду розбивки, прогрівних теж. Нуль — не плюс.
    """
    if not nets:
        raise ValueError("умова етапу 2 потребує хоча б одного фолду")
    positive = sum(1 for net in nets if net > 0)
    return _median(nets) > 0 and positive >= ORDER_FLOW_MIN_POSITIVE_FOLDS


def _signal_passes(role: OrderFlowRole, nets: Sequence[Decimal]) -> bool:
    """Умова однієї спроби. Однакова для `direct` і meta; `role` — щоб тести могли розвести спроби."""
    del role
    return stage_two_condition(nets)


def _median(values: Sequence[Decimal]) -> Decimal:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def choose_order_flow_search(signals: Sequence[StageTwoSignal]) -> OrderFlowRole:
    """Яку спробу етапу 1 шукати Optuna (не більше однієї на лінію). Лише meta: пошуку для `direct` немає.

    Meta виконала умову — пошук для неї (і коли `direct` теж виконав). Лише `direct` — `direct_search_missing`
    (рішення власника 2026-12-22: пошук для `direct` — окремою роботою). Ніхто — `no_signal`, лінія зупиняється.
    """
    by_role = {signal.role: signal for signal in signals}
    if set(by_role) != {"direct", "meta"} or len(signals) != 2:
        raise ValueError("етап 1 — рівно одна спроба direct і одна meta")
    if by_role["meta"].passed:
        return "meta"
    if by_role["direct"].passed:
        raise OrderFlowRefused(
            "direct_search_missing",
            "умову етапу 2 виконав лише direct: пошуку Optuna для direct немає, лише окремою роботою (рішення 0060)",
        )
    raise OrderFlowRefused("no_signal", "етап 1 не виконав умови етапу 2: Optuna не запускається (рішення 0060)")


def order_flow_verdict(signals: Sequence[StageTwoSignal], *, g1_passed: bool) -> str:
    """Що далі після етапу 1. Жодного відкриття hold-out тут не відбувається."""
    if g1_passed:
        return ORDER_FLOW_SEPARATE_TASK
    by_role = {signal.role: signal for signal in signals}
    if by_role.get("meta") is not None and by_role["meta"].passed:
        return ORDER_FLOW_OPTUNA
    if by_role.get("direct") is not None and by_role["direct"].passed:
        return ORDER_FLOW_DIRECT_SEARCH
    return ORDER_FLOW_STOP


def _order_flow_meta_rule(trading_symbol: str) -> StrategySpec:
    spec = ORDER_FLOW_META_RULES.get(trading_symbol)
    if spec is None:
        raise ValueError("стадія order_flow — лише для ліній рішення 0060 (BTC, ETH)")
    return spec


def _require_order_flow_inputs(
    histories: Sequence[SymbolHistory],
    feature_data: Mapping[str, SymbolData] | None,
    split: ResearchSplit,
) -> OrderFlowCoverage:
    """Колонки обрано на цій розбивці й символах, потік ордерів покриває train кожного фолду, а прогалини викидають не
    більше рядків, ніж дозволяє рішення 0060, — інакше `OrderFlowRefused` до будь-якого запису. Повертає втрати."""
    symbols = tuple(history.symbol for history in histories)
    try:
        feature_columns(frozenset({SOURCE_ORDER_FLOW}))
    except OrderFlowColumnsNotChosen as exc:
        raise OrderFlowRefused("columns_not_chosen", str(exc)) from exc
    window = train_coverage_ms(split, split.folds[0].index)
    if window != ORDER_FLOW_CHOICE_WINDOW_MS or set(symbols) != set(ORDER_FLOW_CHOICE_SYMBOLS):
        raise OrderFlowRefused(
            "choice_mismatch",
            f"колонки обрано на train {ORDER_FLOW_CHOICE_WINDOW_MS} мс і символах {sorted(ORDER_FLOW_CHOICE_SYMBOLS)}, "
            f"а в прогоні {window} і {sorted(symbols)} (рішення 0060, розділ 3)",
        )
    try:
        return require_order_flow_features(feature_data, symbols, split)
    except OrderFlowNotCovered as exc:
        raise OrderFlowRefused("not_covered", str(exc)) from exc


async def run_order_flow_research(
    sessions: SessionFactory,
    histories: Sequence[SymbolHistory],
    *,
    split: ResearchSplit,
    trading_symbol: str,
    limits: RiskLimits,
    initial_equity: Decimal,
    maintenance_margin_rate: Decimal,
    seed: int,
    costs: CostModel | None = None,
    params: TargetParams | None = None,
    feature_data: Mapping[str, SymbolData] | None = None,
    thresholds: GateThresholds | None = None,
) -> OrderFlowReport:
    """Етап 1 стадії `order_flow` на одній лінії (рішення 0060, розділ 4). Hold-out не відкриває.

    1. `direct` (`run_direct_experiment`, стадія `ORDER_FLOW_DIRECT_STAGE`) і meta на правилі лінії
       (`ORDER_FLOW_META_RULES`, стадія `ORDER_FLOW_META_STAGE`), обидва з `lgbm_journal_params()` і фічами потоку
       ордерів. Кожен — окремий експеримент і окрема транзакція; `FAILED` фіксується до прокидання винятку.
       Збій `direct` після запису його спроби не скасовує meta (повтор етапу 1 потім заборонено): виняток летить після
       meta.
    2. Перегляди G1 — після запису обох спроб; умова етапу 2 (`stage_two_condition`) — з фолдів спроб у журналі.

    Колонки потоку ордерів мають бути обрані, а його ряд — покривати train кожного фолду в межах втрат рядків через
    прогалини (`not_covered`, `require_order_flow_features`; втрати — у звіті й `experiments.params`); повтор на
    тих самих фолдах (будь-який seed), відкритий відрізок, бюджет лінії (`ORDER_FLOW_STAGE_ONE_TRIALS` спроб етапу 1)
    і журналу (`ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT` після етапу) — `OrderFlowRefused` до будь-якого запису; перевірка
    повторюється під lock журналу й лінії в транзакції `direct`. Таймфрейм і таргет (варіант B) задає раннер.
    """
    meta_spec = _order_flow_meta_rule(trading_symbol)
    coverage = await asyncio.to_thread(_require_order_flow_inputs, histories, feature_data, split)
    target = params if params is not None else TargetParams(horizon_bars=split.horizon_bars)
    cost_model = costs if costs is not None else CostModel()
    async with sessions() as session:
        await _require_stage_one_allowed(
            session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model
        )
    direct_failure: Exception | None = None
    direct: DirectExperiment | None = None
    async with sessions() as session:
        # Під lock журналу й лінії: паралельний прогін не пройде перевірку разом з цим.
        await _lock_journal(session)
        await _lock_line(session, trading_symbol)
        await _require_stage_one_allowed(
            session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model
        )
        try:
            direct = await run_direct_experiment(
                session,
                histories,
                split=split,
                trading_symbol=trading_symbol,
                limits=limits,
                initial_equity=initial_equity,
                maintenance_margin_rate=maintenance_margin_rate,
                seed=seed,
                costs=cost_model,
                params=target,
                feature_data=feature_data,
                stage=ORDER_FLOW_DIRECT_STAGE,
            )
        except Exception as exc:  # noqa: BLE001 — спроба FAILED фіксується, виняток летить після meta
            await _keep_failed_trial(session, DIRECT_SPEC_NAME)
            _LOG.error("order_flow_direct_failed", symbol=trading_symbol, error=type(exc).__name__)
            direct_failure = exc
        else:
            await session.commit()
    if direct_failure is not None:
        async with sessions() as session:
            same = await _same_folds(
                session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model
            )
        if not any(item.params.get("stage") == ORDER_FLOW_DIRECT_STAGE for item in same):
            # Збій до запису спроби: етап 1 лінії ще не почався, meta без `direct` не запускається.
            raise direct_failure
    async with sessions() as session:
        try:
            meta = await run_meta_experiment(
                session,
                histories,
                spec=meta_spec,
                split=split,
                trading_symbol=trading_symbol,
                limits=limits,
                initial_equity=initial_equity,
                maintenance_margin_rate=maintenance_margin_rate,
                seed=seed,
                costs=cost_model,
                params=target,
                feature_data=feature_data,
                stage=ORDER_FLOW_META_STAGE,
            )
        except Exception:
            # Спроба `FAILED` meta — у журнал; збій `direct` (якщо був) уже в лозі `order_flow_direct_failed`.
            await _keep_failed_trial(session, meta_spec.name)
            raise
        await session.commit()
    if direct_failure is not None:
        raise direct_failure
    if direct is None:
        raise RuntimeError("спроби direct етапу 1 немає після запису")
    async with sessions() as session:
        direct_preview = await preview_gate_g1(
            session, experiment_id=direct.experiment_id, trial_id=direct.trial.trial_id, thresholds=thresholds
        )
        meta_preview = await preview_gate_g1(
            session,
            experiment_id=meta.experiment_id,
            trial_id=meta.trial.trial_id,
            stress=meta.run.stress,
            thresholds=thresholds,
        )
        signals = (
            await _journal_signal(session, "direct", DIRECT_SPEC_NAME, direct.experiment_id, split),
            await _journal_signal(session, "meta", meta_spec.name + _META_SUFFIX, meta.experiment_id, split),
        )
    rules = (
        RuleResult(
            spec_name=DIRECT_SPEC_NAME,
            experiment_id=direct.experiment_id,
            trial_id=direct.trial.trial_id,
            decision_error=direct.evaluation.decision_error or direct.evaluation.cross_error,
            preview=direct_preview,
        ),
        RuleResult(
            spec_name=meta_spec.name + _META_SUFFIX,
            experiment_id=meta.experiment_id,
            trial_id=meta.trial.trial_id,
            decision_error=meta.decision_error,
            preview=meta_preview,
        ),
    )
    return OrderFlowReport(
        rules=rules,
        signals=signals,
        next_step=order_flow_verdict(signals, g1_passed=any(item.passed for item in rules)),
        coverage=coverage,
    )


async def run_order_flow_search(
    sessions: SessionFactory,
    histories: Sequence[SymbolHistory],
    *,
    split: ResearchSplit,
    trading_symbol: str,
    limits: RiskLimits,
    initial_equity: Decimal,
    maintenance_margin_rate: Decimal,
    seed: int,
    costs: CostModel | None = None,
    params: TargetParams | None = None,
    feature_data: Mapping[str, SymbolData] | None = None,
    thresholds: GateThresholds | None = None,
    sampler: optuna.samplers.BaseSampler | None = None,
    pruner: optuna.pruners.BasePruner | None = None,
) -> OrderFlowSearchReport:
    """Етап 2 стадії `order_flow` (рішення 0060, розділ 4): Optuna лише за умовою, ≤ 30 точок на лінію. Hold-out не
    відкриває.

    Етап 1 читається з журналу лінії (рівно один `direct` і одна meta стадії `order_flow` на тих самих фолдах, таргеті,
    витратах, символах і seed), умова — з фолдів їхніх спроб (`stage_two_condition`). Пошук — для meta
    (`choose_order_flow_search`), у власній стадії `ORDER_FLOW_OPTUNA_STAGE`, ті самі дані, фолди, таргет і рецепт
    правила входу (`run_optuna_study`, межі §5А.7). Перерваний пошук продовжує той самий експеримент до
    `ORDER_FLOW_OPTUNA_LINE_BUDGET` точок; більше — `repeated`. План має вміститись у бюджет лінії й
    `ORDER_FLOW_JOURNAL_LIMIT`, а перед кожною точкою межа N перевіряється знову: спроби інших ліній, записані під час
    пошуку, не проштовхують N за межу (пошук зупиняється, `stopped`).

    `sampler` і `pruner` — лише для тестів: пошук бере TPE із seed і медіанний pruner, як задача воркера.
    """
    meta_spec = _order_flow_meta_rule(trading_symbol)
    coverage = await asyncio.to_thread(_require_order_flow_inputs, histories, feature_data, split)
    target = params if params is not None else TargetParams(horizon_bars=split.horizon_bars)
    cost_model = costs if costs is not None else CostModel()
    symbols = tuple(history.symbol for history in histories)
    budget = ORDER_FLOW_OPTUNA_LINE_BUDGET
    limit = ORDER_FLOW_JOURNAL_LIMIT
    async with sessions() as session:
        if await _segment_opened(session, split=split, trading_symbol=trading_symbol):
            raise OrderFlowRefused(
                "holdout_opened", "hold-out цього відрізка вже відкривали: дослідження після перегляду — не дослідження"
            )
        same = await _same_folds(session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model)
        signals = await _stage_one_signals(
            session,
            same,
            split=split,
            symbols=symbols,
            seed=seed,
            meta_spec=meta_spec,
            backtest=BacktestSettings(
                limits=limits, initial_equity=initial_equity, maintenance_margin_rate=maintenance_margin_rate
            ),
            coverage=coverage,
        )
        choose_order_flow_search(signals)
        searches = [item for item in same if item.params.get("stage") == ORDER_FLOW_OPTUNA_STAGE]
        if len(searches) > 1:
            names = ", ".join(item.id for item in searches)
            raise OrderFlowRefused("inconsistent", f"у лінії кілька пошуків потоку ордерів на цих фолдах ({names})")
        for item in searches:
            _require_same_rows(item, coverage)
        resume_id = searches[0].id if searches else None
        done = 0 if resume_id is None else len(await _trials(session, resume_id))
        if done >= budget:
            raise OrderFlowRefused(
                "repeated", f"пошук {resume_id} уже пройшов бюджет {budget} точок лінії (рішення 0060)"
            )
        planned = budget - done
        used = await _line_trials_in_stages(session, trading_symbol, frozenset({ORDER_FLOW_OPTUNA_STAGE}))
        if used + planned > budget:
            raise OrderFlowRefused(
                "budget_line",
                f"у лінії вже {used} точок пошуку потоку ордерів, план {planned}: бюджет лінії {budget} (рішення 0060)",
            )
        total = await journal_trial_count(session)
        if total + planned > limit:
            raise OrderFlowRefused(
                "budget_journal", f"у журналі {total} спроб, план {planned}: межа N {limit} (рішення 0060)"
            )
        recorded = [
            (item.id, dict(trial.metrics or {}))
            for item in same
            if item.params.get("stage") in ORDER_FLOW_STAGES
            for trial in await _trials(session, item.id)
        ]
    # Поза сесією: хеш усіх рядів рахується секунди.
    foreign = await asyncio.to_thread(_on_other_series, recorded, histories, feature_data, split)
    if foreign:
        raise OrderFlowRefused(
            "inconsistent",
            f"дані до hold-out не ті, на яких пораховано {', '.join(foreign)}: свічки, прогалини чи інше джерело "
            "змінились після етапу 1",
        )

    async def _over_limit() -> bool:
        # Перед кожною точкою: спроби інших ліній (воркер Optuna) теж у N (рішення 0026).
        async with sessions() as check:
            return await journal_trial_count(check) + 1 > limit

    async def _only_search(session: AsyncSession, experiment_id: str) -> None:
        # У транзакції створення, під lock журналу й лінії (`create_experiment`): другий пошук на цих фолдах — відмова.
        others = [
            item.id
            for item in await _same_folds(
                session, split=split, trading_symbol=trading_symbol, target=target, costs=cost_model
            )
            if item.params.get("stage") == ORDER_FLOW_OPTUNA_STAGE and item.id != experiment_id
        ]
        if others:
            raise OrderFlowRefused("repeated", f"пошук потоку ордерів на цих фолдах уже є ({', '.join(others)})")

    result = await run_optuna_study(
        sessions,
        histories,
        spec=meta_spec,
        split=split,
        trading_symbol=trading_symbol,
        limits=limits,
        initial_equity=initial_equity,
        maintenance_margin_rate=maintenance_margin_rate,
        seed=seed,
        n_trials=budget,
        costs=cost_model,
        params=target,
        feature_data=feature_data,
        experiment_id=resume_id,
        on_created=_only_search,
        should_stop=_over_limit,
        trial_bounds=(1, budget),
        sampler=sampler,
        pruner=pruner,
        stage=ORDER_FLOW_OPTUNA_STAGE,
    )
    async with sessions() as session:
        best = _best_search_trial(await _trials(session, result.experiment_id))
        rule: RuleResult | None = None
        if best is not None:
            preview = await preview_gate_g1(
                session, experiment_id=result.experiment_id, trial_id=best.id, thresholds=thresholds
            )
            error = best.params.get("decision_error")
            rule = RuleResult(
                spec_name=meta_spec.name + _META_SUFFIX + " · optuna",
                experiment_id=result.experiment_id,
                trial_id=best.id,
                decision_error=None if error is None else str(error),
                preview=preview,
            )
    return OrderFlowSearchReport(
        experiment_id=result.experiment_id,
        trials_recorded=result.trials_recorded,
        trials_total=result.trials_total,
        stopped=result.stopped,
        best=rule,
        signals=signals,
        next_step=ORDER_FLOW_SEPARATE_TASK if rule is not None and rule.passed else ORDER_FLOW_STOP,
        coverage=coverage,
    )


def _best_search_trial(trials: Sequence[ExperimentTrial]) -> ExperimentTrial | None:
    """Найкраща `COMPLETE`-точка за метрикою пошуку (нічия — раніша), як `research_summary.representative_trial`."""
    scored: list[tuple[Decimal, ExperimentTrial]] = []
    for trial in trials:
        if trial.state != "COMPLETE":
            continue
        record = trial.params.get("optuna")
        value = record.get("value") if isinstance(record, dict) else None
        if isinstance(value, str):
            scored.append((Decimal(value), trial))
    if not scored:
        return None
    return max(scored, key=lambda item: (item[0], -item[1].trial_no))[1]


async def _stage_one_signals(
    session: AsyncSession,
    same: Sequence[Experiment],
    *,
    split: ResearchSplit,
    symbols: Sequence[str],
    seed: int,
    meta_spec: StrategySpec,
    backtest: BacktestSettings,
    coverage: OrderFlowCoverage,
) -> tuple[StageTwoSignal, ...]:
    """Етап 1 лінії з журналу: рівно один `direct` і одна meta стадії `order_flow` на цих фолдах — інакше відмова.

    `backtest` — налаштування цього прогону: умова етапу 2 рахувалась з лімітами й капіталом етапу 1, тож пошук з
    іншими порівнював би різні речі. `coverage` — рядки цього прогону: мають бути ті самі, що записав етап 1.
    """
    direct = [item for item in same if item.params.get("stage") == ORDER_FLOW_DIRECT_STAGE]
    meta = [item for item in same if item.params.get("stage") == ORDER_FLOW_META_STAGE]
    if not direct and not meta:
        raise OrderFlowRefused("missing", "етапу 1 потоку ордерів на цих фолдах у журналі лінії немає")
    if len(direct) != 1 or len(meta) != 1:
        raise OrderFlowRefused("inconsistent", "етап 1 потоку ордерів — рівно один direct і одна meta на цих фолдах")
    for item in (direct[0], meta[0]):
        if list(item.symbols) != list(symbols):
            raise OrderFlowRefused("inconsistent", f"символи експерименту {item.id} не ті, що в цьому прогоні")
        if item.seed != seed:
            raise OrderFlowRefused("inconsistent", f"seed експерименту {item.id} — {item.seed}, а не {seed}")
        if not is_current_backtest(item.params.get("backtest")):
            raise OrderFlowRefused("inconsistent", f"бектест експерименту {item.id} іншої семантики (рішення 0056)")
        changed = _changed_backtest(item.params.get("backtest"), backtest)
        if changed:
            raise OrderFlowRefused(
                "inconsistent",
                f"налаштування бектесту експерименту {item.id} не ті, що в прогоні: {', '.join(changed)}",
            )
        _require_same_rows(item, coverage)
    if meta[0].primary_strategy != meta_spec.metadata():
        raise OrderFlowRefused("inconsistent", f"правило meta {meta[0].id} не те, що в рішенні 0060 для лінії")
    return (
        await _journal_signal(session, "direct", DIRECT_SPEC_NAME, direct[0].id, split),
        await _journal_signal(session, "meta", meta_spec.name + _META_SUFFIX, meta[0].id, split),
    )


def _require_same_rows(experiment: Experiment, coverage: OrderFlowCoverage) -> None:
    """Експеримент порахований на тих самих рядках, що й цей прогін, — інакше відмова до запису."""
    changed = order_flow_coverage_changes(experiment.params.get(ORDER_FLOW_COVERAGE_KEY), coverage)
    if changed:
        raise OrderFlowRefused(
            "inconsistent",
            f"рядки експерименту {experiment.id} не ті, що в прогоні (прогалини чи свічки змінились): "
            f"{', '.join(changed)}",
        )


def _on_other_series(
    recorded: Sequence[tuple[str, Mapping[str, Any]]],
    histories: Sequence[SymbolHistory],
    feature_data: Mapping[str, SymbolData] | None,
    split: ResearchSplit,
) -> tuple[str, ...]:
    """Експерименти, чиї спроби пораховано на інших рядах. Однакові відбитки перевіряються один раз."""
    checked: list[tuple[object, bool]] = []
    foreign: list[str] = []
    for experiment_id, metrics in recorded:
        stamp = metrics.get(FINGERPRINT_KEY)
        same = next((result for known, result in checked if known == stamp), None)
        if same is None:
            same = same_recorded_series(metrics, histories, feature_data, split=split)
            checked.append((stamp, same))
        if not same and experiment_id not in foreign:
            foreign.append(experiment_id)
    return tuple(foreign)


def _changed_backtest(stored: object, current: BacktestSettings) -> tuple[str, ...]:
    """Поля налаштувань бектесту, що відрізняються від журналу. Запис, який не розібрати, — теж відмінність."""
    try:
        recorded = backtest_from_payload(stored)
    except ValueError as exc:
        return (str(exc),)
    changed = [
        f"limits.{name}"
        for name in RiskLimits.model_fields
        if getattr(recorded.limits, name) != getattr(current.limits, name)
    ]
    if recorded.initial_equity != current.initial_equity:
        changed.append("initial_equity")
    if recorded.maintenance_margin_rate != current.maintenance_margin_rate:
        changed.append("maintenance_margin_rate")
    return tuple(changed)


async def _journal_signal(
    session: AsyncSession, role: OrderFlowRole, spec_name: str, experiment_id: str, split: ResearchSplit
) -> StageTwoSignal:
    trials = await _trials(session, experiment_id)
    if len(trials) != 1:
        raise OrderFlowRefused("inconsistent", f"експеримент {experiment_id} етапу 1 має не одну спробу")
    trial = trials[0]
    if trial.state != "COMPLETE":
        return StageTwoSignal(
            role=role,
            spec_name=spec_name,
            experiment_id=experiment_id,
            trial_id=trial.id,
            state=trial.state,
            median_net_usd=None,
            positive_folds=0,
            n_folds=len(split.folds),
            passed=False,
        )
    nets = tuple(fold.total_net_usd for fold in fold_outcomes_from_metrics(trial.metrics))
    if len(nets) != len(split.folds):
        raise OrderFlowRefused("inconsistent", f"спроба {trial.id} етапу 1 має не всі фолди розбивки")
    return StageTwoSignal(
        role=role,
        spec_name=spec_name,
        experiment_id=experiment_id,
        trial_id=trial.id,
        state=trial.state,
        median_net_usd=_median(nets),
        positive_folds=sum(1 for net in nets if net > 0),
        n_folds=len(nets),
        passed=_signal_passes(role, nets),
    )


async def _require_stage_one_allowed(
    session: AsyncSession,
    *,
    split: ResearchSplit,
    trading_symbol: str,
    target: TargetParams,
    costs: CostModel,
) -> None:
    """Повтор, відкритий відрізок і бюджет етапу 1 (рішення 0060, розділ 4) — `OrderFlowRefused` до запису."""
    same = await _same_folds(session, split=split, trading_symbol=trading_symbol, target=target, costs=costs)
    earlier = [item.id for item in same if item.params.get("stage") in ORDER_FLOW_STAGE_ONE_STAGES]
    if earlier:
        raise OrderFlowRefused(
            "repeated",
            f"етап 1 потоку ордерів на цих фолдах уже прогнано ({', '.join(earlier)}): повтор — лише новим рішенням",
        )
    if await _segment_opened(session, split=split, trading_symbol=trading_symbol):
        raise OrderFlowRefused(
            "holdout_opened", "hold-out цього відрізка вже відкривали: дослідження після перегляду — не дослідження"
        )
    used = await _line_trials_in_stages(session, trading_symbol, ORDER_FLOW_STAGE_ONE_STAGES)
    if used + ORDER_FLOW_STAGE_ONE_TRIALS > ORDER_FLOW_STAGE_ONE_TRIALS:
        raise OrderFlowRefused(
            "budget_line",
            f"у лінії вже {used} спроб етапу 1 потоку ордерів, план {ORDER_FLOW_STAGE_ONE_TRIALS}: бюджет лінії "
            f"{ORDER_FLOW_STAGE_ONE_TRIALS} (рішення 0060)",
        )
    total = await journal_trial_count(session)
    if total + ORDER_FLOW_STAGE_ONE_TRIALS > ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT:
        raise OrderFlowRefused(
            "budget_journal",
            f"у журналі {total} спроб, план {ORDER_FLOW_STAGE_ONE_TRIALS}: межа N {ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT} "
            "після етапу 1 (рішення 0060)",
        )


async def _line_trials_in_stages(session: AsyncSession, trading_symbol: str, stages: frozenset[str]) -> int:
    """Спроби лінії в експериментах зі стадією з `stages`: будь-які фолди, seed і стан."""
    found = await session.execute(
        select(Experiment.id, Experiment.params).where(Experiment.research_line == trading_symbol)
    )
    ids = [row.id for row in found if isinstance(row.params, dict) and row.params.get("stage") in stages]
    if not ids:
        return 0
    count = await session.scalar(
        select(func.count()).select_from(ExperimentTrial).where(ExperimentTrial.experiment_id.in_(ids))
    )
    return int(count or 0)
