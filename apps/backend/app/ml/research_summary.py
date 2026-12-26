"""Зведення досліджень журналу для ML Studio: етапи, вердикт і числа поруч із порогами (T6.13).

ТЗ §5.3 (умови допуску), §5А.10 (G1 і hold-out), §5А.11 (критерій зупинки). Лише читання: модуль нічого не пише,
не відкриває hold-out і не перераховує допуск. Gate G1 — тією самою функцією `preview_gate_g1`, з порогами за
замовчуванням (`GateThresholds()`), тож числа й пороги — ті самі об'єкти, з яких G1 склав рішення.

Дослідження — один експеримент журналу (`experiments`). Два види:

- **вибір правила** (`params.stage` ∈ `CATALOG_STAGES`): каталог порівнює правила з «завжди FLAT» на тих самих
  фолдах; вердикт — чи хоч одне обране правило строго краще за FLAT (`primary_strategy.beats_flat`, як записав
  каталог). G1 тут не застосовується: угоди правила без моделі допускає окремий `rule_only`;
- **модель** (решта: `meta`, `direct`, `rule_only`, Optuna): воронка навчання → фолди → G1 → hold-out → допуск →
  `CANDIDATE` → `APPROVED`. Етап, на якому дослідження зупинилось, і коди причин рахує цей модуль.

Спроба, за якою судять модель (`representative_trial`): та, якою відкрили hold-out; інакше єдина придатна; для
Optuna — найкраща за записаною метрикою пошуку; інакше остання. Придатна — `COMPLETE`, не позначена недійсною і не
опорний бейзлайн. Інші спроби G1 перевіряє на вимогу `gate_for_trial`.

Спробу, якою відкрили hold-out, позначено недійсною — вердикт `REJECTED` (`TRIAL_INVALIDATED`) за будь-якого статусу
моделі в БД, і лічильники моделей для торгівлі її не рахують (рішення 0077).
"""

from __future__ import annotations

import statistics as stdstats
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any, Final

from sqlalchemy import Text, cast, func, or_, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import defer

from app.core.logging import get_logger
from app.ml.artifacts import (
    FOLD_SHARE_MIN,
    HOLDOUT_MIN_NET_PF,
    HOLDOUT_MIN_TRADES,
    OOS_MIN_TRADES,
    PF_LOWER_BOUND,
    REASON_DRAWDOWN,
    REASON_FILTER,
    REASON_FOLD_SHARE,
    REASON_MIN_TRADES,
    REASON_NET_PF,
    REASON_OOS_TRADES,
    REASON_PF_LOWER,
)
from app.ml.models import (
    HOLDOUT_OPENING_LIMIT,
    Experiment,
    ExperimentTrial,
    HoldoutOpening,
    ModelArtifact,
    TrialInvalidation,
)
from app.ml.research_cycle import CATALOG_STAGE
from app.ml.statistics import (
    G1_COST_FACTOR,
    G1_DSR,
    G1_ENTRY_RULE,
    G1_EVALUATED_FOLDS,
    G1_FILTER,
    G1_FOLD_SHARE,
    G1_MEDIAN_PF,
    G1_MIN_TRADES_FOLD,
    G1_MIN_TRADES_TOTAL,
    G1_PBO,
    G1_STRESS,
    FoldOutcome,
    G1Preview,
    GateThresholds,
    fold_outcomes_from_metrics,
    holdout_blockers,
    loosened_thresholds,
    parse_oos_results,
    preview_gate_g1,
    total_net,
    warmup_folds,
)
from app.ml.strategy import is_reference_baseline
from app.ml.validation import DERIVATIVES_CATALOG_STAGE, HOLDOUT_MAX_DRAWDOWN_PCT, SplitLeakError

SessionFactory = async_sessionmaker[AsyncSession]
_LOG = get_logger("app.ml.research_summary")
GateFn = Callable[..., Awaitable[G1Preview]]

KIND_CATALOG: Final = "catalog"
KIND_MODEL: Final = "model"
CATALOG_STAGES: Final = frozenset({CATALOG_STAGE, DERIVATIVES_CATALOG_STAGE})

STAGE_CATALOG: Final = "CATALOG"
STAGE_TRAINING: Final = "TRAINING"
STAGE_WALK_FORWARD: Final = "WALK_FORWARD"
STAGE_G1: Final = "G1"
STAGE_HOLDOUT: Final = "HOLDOUT"
STAGE_ADMISSION: Final = "ADMISSION"
STAGE_CANDIDATE: Final = "CANDIDATE"
STAGE_APPROVED: Final = "APPROVED"
MODEL_STAGES: Final = (
    STAGE_TRAINING,
    STAGE_WALK_FORWARD,
    STAGE_G1,
    STAGE_HOLDOUT,
    STAGE_ADMISSION,
    STAGE_CANDIDATE,
    STAGE_APPROVED,
)

# Стан етапу. `WAITING` — далі потрібна дія людини або команда CLI; `BLOCKED` — етап недосяжний за правилами
# проєкту (рішення в коді), а не через результат моделі.
STATUS_PASSED: Final = "PASSED"
STATUS_FAILED: Final = "FAILED"
STATUS_WAITING: Final = "WAITING"
STATUS_BLOCKED: Final = "BLOCKED"
STATUS_NOT_REACHED: Final = "NOT_REACHED"
STAGE_STATUSES: Final = (STATUS_PASSED, STATUS_FAILED, STATUS_WAITING, STATUS_BLOCKED, STATUS_NOT_REACHED)

VERDICT_REJECTED: Final = "REJECTED"
VERDICT_WAITING: Final = "WAITING"
VERDICT_BLOCKED: Final = "BLOCKED"
VERDICT_CANDIDATE: Final = "CANDIDATE"
VERDICT_APPROVED: Final = "APPROVED"
VERDICT_RETIRED: Final = "RETIRED"
VERDICT_RULE_BEATS_FLAT: Final = "RULE_BEATS_FLAT"
VERDICT_NO_RULE_BEATS_FLAT: Final = "NO_RULE_BEATS_FLAT"
VERDICTS: Final = (
    VERDICT_REJECTED,
    VERDICT_WAITING,
    VERDICT_BLOCKED,
    VERDICT_CANDIDATE,
    VERDICT_APPROVED,
    VERDICT_RETIRED,
    VERDICT_RULE_BEATS_FLAT,
    VERDICT_NO_RULE_BEATS_FLAT,
)

# Причини, яких немає серед кодів G1 і допуску.
REASON_NO_TRIALS: Final = "NO_TRIALS"
REASON_NO_COMPLETE_TRIAL: Final = "NO_COMPLETE_TRIAL"
REASON_G1_NOT_EVALUABLE: Final = "G1_NOT_EVALUABLE"
# `rule_only`: стрес рахує раннер (ті самі сигнали ×2) і в журнал не пише, тож тут G1 бачить «стресу немає».
REASON_G1_STRESS_NOT_RECORDED: Final = "G1_STRESS_NOT_RECORDED"
REASON_G1_LOOSENED: Final = "G1_LOOSENED"
REASON_HOLDOUT_EXHAUSTED: Final = "HOLDOUT_BLOCK_EXHAUSTED"
REASON_HOLDOUT_HUMAN: Final = "HOLDOUT_HUMAN"
REASON_ADMISSION_PENDING: Final = "ADMISSION_PENDING"
REASON_CANDIDATE_PENDING: Final = "CANDIDATE_PENDING"
REASON_APPROVAL_PENDING: Final = "APPROVAL_PENDING"
REASON_MODEL_RETIRED: Final = "MODEL_RETIRED"
# Hold-out цього експерименту вже відкривали, і допуск тоді провалився (ТЗ §5А.10: після невдачі не підганяти).
REASON_HOLDOUT_REOPENED: Final = "HOLDOUT_REOPENED_AFTER_FAILURE"
REASON_CATALOG_NO_RULE: Final = "CATALOG_NO_RULE_BEATS_FLAT"
# Спробу, якою відкрили hold-out, людина потім позначила недійсною (рішення 0077): її модель не торгує.
REASON_TRIAL_INVALIDATED: Final = "TRIAL_INVALIDATED"

# Коди G1, що стосуються самих фолдів walk-forward (угоди, PF, частка прибуткових). Решта — перевірки G1 поверх них.
WALK_FORWARD_REASONS: Final = frozenset(
    {G1_MIN_TRADES_FOLD, G1_MIN_TRADES_TOTAL, G1_EVALUATED_FOLDS, G1_MEDIAN_PF, G1_FOLD_SHARE}
)

SELECTION_OPENING: Final = "opening"
SELECTION_ONLY: Final = "only"
SELECTION_OPTUNA_BEST: Final = "optuna_best"
SELECTION_LATEST: Final = "latest"

COMPARE_GE: Final = "ge"
COMPARE_GT: Final = "gt"
COMPARE_LT: Final = "lt"
COMPARE_LE: Final = "le"

_TRADABLE_STATUSES: Final = ("CANDIDATE", "APPROVED")


@dataclass(frozen=True, slots=True)
class Reason:
    code: str
    """Стабільний код причини (G1_*, HOLDOUT_*, коди цього модуля)."""
    detail: str | None = None
    """Текст помилки, якщо G1 не вдалося оцінити (`G1_NOT_EVALUABLE`)."""


@dataclass(frozen=True, slots=True)
class StageState:
    stage: str
    status: str


@dataclass(frozen=True, slots=True)
class Metric:
    """Число поруч із порогом. `passed` — з кодів причин рішення, а не нове порівняння."""

    key: str
    value: Decimal | int | bool | None
    threshold: Decimal | int | None
    compare: str | None
    passed: bool | None
    unbounded: bool = False


@dataclass(frozen=True, slots=True)
class FoldPoint:
    fold_index: int
    test_start_ms: int
    test_end_ms: int
    warmup: bool
    n_trades: int
    net_usd: Decimal
    profit_factor: Decimal | None
    below_min_trades: bool
    unfiltered_net_usd: Decimal | None


@dataclass(frozen=True, slots=True)
class EquityPoint:
    entry_ms: int
    cum_r: Decimal


@dataclass(frozen=True, slots=True)
class Comparison:
    """Чистий результат оцінених фолдів торгового символу проти правила без фільтра і «завжди FLAT» (0 угод)."""

    model_net_usd: Decimal | None
    unfiltered_net_usd: Decimal | None
    scored_unfiltered_net_usd: Decimal | None
    flat_net_usd: Decimal = Decimal(0)
    stress_net_usd: Decimal | None = None


@dataclass(frozen=True, slots=True)
class GateView:
    """G1 однієї спроби для екрана: етапи навчання → фолди → G1, причини, числа з порогами."""

    trial_id: int
    trial_no: int
    stages: tuple[StageState, ...]
    reasons: tuple[Reason, ...]
    metrics: tuple[Metric, ...]
    comparison: Comparison | None
    n_trials: int | None
    passed: bool
    from_opening: bool


@dataclass(frozen=True, slots=True)
class RuleRow:
    """Рядок каталогу правил: медіана чистого результату фолдів — критерій каталогу (`median_fold_net_usd`)."""

    trial_id: int
    name: str
    params: dict[str, Any]
    baseline: bool
    n_trades: int | None
    total_net_usd: Decimal | None
    median_fold_net_usd: Decimal | None
    selected: bool
    beats_flat: bool | None


@dataclass(frozen=True, slots=True)
class TrialRow:
    id: int
    trial_no: int
    state: str
    invalidated: bool
    baseline: bool
    optuna_value: Decimal | None
    created_at_ms: int


@dataclass(frozen=True, slots=True)
class ModelRow:
    model_version: str
    status: str
    validated_by: str | None
    created_at_ms: int
    trial_invalidated: bool
    """Спробу її допуску позначено недійсною: статус у БД лишається, але нових входів модель не відкриває."""


@dataclass(frozen=True, slots=True)
class ResearchSummary:
    experiment_id: str
    kind: str
    research_line: str
    timeframe: str
    label_type: str
    stage: str | None
    rule: dict[str, Any]
    target: dict[str, Any] | None
    created_at_ms: int
    trial_count: int
    verdict: str
    stopped_at: str | None
    reasons: tuple[Reason, ...]
    stages: tuple[StageState, ...]
    trial_id: int | None
    trial_selection: str | None
    optuna: bool


@dataclass(frozen=True, slots=True)
class ResearchDetail:
    summary: ResearchSummary
    gate: GateView | None
    admission: tuple[Metric, ...]
    admission_reasons: tuple[str, ...]
    folds: tuple[FoldPoint, ...]
    equity: tuple[EquityPoint, ...]
    rules: tuple[RuleRow, ...]
    trials: tuple[TrialRow, ...]
    models: tuple[ModelRow, ...]
    holdout_from_ms: int | None
    holdout_to_ms: int | None
    segment_openings: int
    opening_limit: int
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class JournalHeader:
    trial_count: int
    """N для DSR: усі спроби журналу, усіх ліній (рішення 0026)."""
    experiment_count: int
    tradable_models: int
    approved_models: int
    holdout_openings: int


@dataclass(slots=True)
class _Context:
    """Усе, що зведення читає з БД, одним проходом. Ряди угод (`oos_results`) тут не вантажаться."""

    experiments: list[Experiment]
    trials: dict[str, list[ExperimentTrial]]
    invalidated: set[int]
    openings: dict[str, list[HoldoutOpening]]
    segment_openings: dict[tuple[int, int], int]
    models: dict[str, list[ModelArtifact]]


async def journal_header(sessions: SessionFactory) -> JournalHeader:
    # Моделі недійсної спроби статусу не втрачають, але не торгують (рішення 0077) — у лічильники не входять.
    marked = select(cast(TrialInvalidation.trial_id, Text))
    stopped = select(HoldoutOpening.model_version).where(HoldoutOpening.result["trial_id"].astext.in_(marked))
    not_stopped = or_(ModelArtifact.validated_by.is_(None), ModelArtifact.validated_by.not_in(stopped))
    async with sessions() as session:
        trials = int(await session.scalar(select(func.count()).select_from(ExperimentTrial)) or 0)
        experiments = int(await session.scalar(select(func.count()).select_from(Experiment)) or 0)
        tradable = int(
            await session.scalar(
                select(func.count())
                .select_from(ModelArtifact)
                .where(ModelArtifact.status.in_(_TRADABLE_STATUSES), not_stopped)
            )
            or 0
        )
        approved = int(
            await session.scalar(
                select(func.count()).select_from(ModelArtifact).where(ModelArtifact.status == "APPROVED", not_stopped)
            )
            or 0
        )
        openings = int(await session.scalar(select(func.count()).select_from(HoldoutOpening)) or 0)
    return JournalHeader(
        trial_count=trials,
        experiment_count=experiments,
        tradable_models=tradable,
        approved_models=approved,
        holdout_openings=openings,
    )


async def summarize_research(
    sessions: SessionFactory,
    *,
    gate: GateFn = preview_gate_g1,
) -> list[ResearchSummary]:
    """Усі дослідження журналу, нові першими. Одна перевірка G1 на дослідження (спроба `representative_trial`)."""
    ctx = await _load(sessions, experiment_id=None)
    items: list[ResearchSummary] = []
    for experiment in sorted(ctx.experiments, key=lambda row: (row.created_at_ms, row.id), reverse=True):
        summary, _view = await _summarize(sessions, ctx, experiment, gate=gate)
        items.append(summary)
    return items


async def research_detail(
    sessions: SessionFactory,
    experiment_id: str,
    *,
    gate: GateFn = preview_gate_g1,
) -> ResearchDetail | None:
    """Сторінка одного дослідження. `None` — експерименту немає."""
    ctx = await _load(sessions, experiment_id=experiment_id)
    experiment = next((row for row in ctx.experiments if row.id == experiment_id), None)
    if experiment is None:
        return None
    summary, view = await _summarize(sessions, ctx, experiment, gate=gate)
    trials = ctx.trials.get(experiment.id, [])
    window = _holdout_window(experiment)
    segment = 0 if window is None else ctx.segment_openings.get(window, 0)
    opening = _latest_opening(ctx, experiment.id)
    admission_block = _admission_block(opening)
    folds: tuple[FoldPoint, ...] = ()
    equity: tuple[EquityPoint, ...] = ()
    if summary.trial_id is not None:
        trial = next(row for row in trials if row.id == summary.trial_id)
        folds = _fold_points(trial)
        equity = await _equity(sessions, trial.id)
    return ResearchDetail(
        summary=summary,
        gate=view,
        admission=() if admission_block is None else _admission_metrics(admission_block),
        admission_reasons=() if admission_block is None else _codes(admission_block.get("reasons")),
        folds=folds,
        equity=equity,
        rules=_rule_rows(experiment, trials) if summary.kind == KIND_CATALOG else (),
        trials=tuple(
            TrialRow(
                id=row.id,
                trial_no=row.trial_no,
                state=row.state,
                invalidated=row.id in ctx.invalidated,
                baseline=is_reference_baseline(row.params),
                optuna_value=_optuna_value(row),
                created_at_ms=row.created_at_ms,
            )
            for row in sorted(trials, key=lambda item: item.trial_no)
        ),
        models=tuple(
            ModelRow(
                model_version=row.model_version,
                status=row.status,
                validated_by=row.validated_by,
                created_at_ms=row.created_at_ms,
                trial_invalidated=_model_trial_id(ctx, row) in ctx.invalidated,
            )
            for row in sorted(ctx.models.get(experiment.id, []), key=lambda item: item.created_at_ms)
        ),
        holdout_from_ms=None if window is None else window[0],
        holdout_to_ms=None if window is None else window[1],
        segment_openings=segment,
        opening_limit=HOLDOUT_OPENING_LIMIT,
        params=dict(experiment.params) if isinstance(experiment.params, dict) else {},
    )


async def gate_for_trial(
    sessions: SessionFactory,
    experiment_id: str,
    trial_id: int,
    *,
    gate: GateFn = preview_gate_g1,
) -> GateView | None:
    """G1 будь-якої спроби експерименту на вимогу. `None` — такої спроби в експерименті немає."""
    ctx = await _load(sessions, experiment_id=experiment_id)
    experiment = next((row for row in ctx.experiments if row.id == experiment_id), None)
    if experiment is None:
        return None
    trial = next((row for row in ctx.trials.get(experiment_id, []) if row.id == trial_id), None)
    if trial is None:
        return None
    return await _gate_view(sessions, experiment, trial, gate=gate)


async def experiment_exists(sessions: SessionFactory, experiment_id: str) -> bool:
    async with sessions() as session:
        return await session.get(Experiment, experiment_id) is not None


def is_catalog(experiment: Experiment) -> bool:
    params = experiment.params if isinstance(experiment.params, Mapping) else {}
    return params.get("stage") in CATALOG_STAGES


def representative_trial(
    trials: Sequence[ExperimentTrial],
    *,
    invalidated: set[int],
    opened_trial_id: int | None,
) -> tuple[ExperimentTrial | None, str | None]:
    """Спроба, за якою судять дослідження, і чому саме вона (`SELECTION_*`)."""
    if opened_trial_id is not None:
        opened = next((row for row in trials if row.id == opened_trial_id), None)
        if opened is not None:
            return opened, SELECTION_OPENING
    eligible = [
        row
        for row in trials
        if row.state == "COMPLETE" and row.id not in invalidated and not is_reference_baseline(row.params)
    ]
    if not eligible:
        return None, None
    if len(eligible) == 1:
        return eligible[0], SELECTION_ONLY
    scored = [(value, row) for row in eligible if (value := _optuna_value(row)) is not None]
    if scored:
        best = max(scored, key=lambda item: (item[0], -item[1].trial_no))
        return best[1], SELECTION_OPTUNA_BEST
    return max(eligible, key=lambda row: row.trial_no), SELECTION_LATEST


async def _load(sessions: SessionFactory, *, experiment_id: str | None) -> _Context:
    async with sessions() as session:
        exp_stmt = select(Experiment)
        trial_stmt = select(ExperimentTrial).options(
            defer(ExperimentTrial.oos_results),
            defer(ExperimentTrial.oos_entry_ms),
        )
        model_stmt = select(ModelArtifact).options(defer(ModelArtifact.metadata_json))
        opening_stmt = select(HoldoutOpening)
        if experiment_id is not None:
            exp_stmt = exp_stmt.where(Experiment.id == experiment_id)
            trial_stmt = trial_stmt.where(ExperimentTrial.experiment_id == experiment_id)
            model_stmt = model_stmt.where(ModelArtifact.experiment_id == experiment_id)
        experiments = list((await session.execute(exp_stmt)).scalars())
        trials: dict[str, list[ExperimentTrial]] = {}
        for row in (await session.execute(trial_stmt)).scalars():
            trials.setdefault(row.experiment_id, []).append(row)
        ids = [row.id for items in trials.values() for row in items]
        invalidated: set[int] = set()
        if ids:
            invalidated = {
                int(item)
                for item in (
                    await session.scalars(select(TrialInvalidation.trial_id).where(TrialInvalidation.trial_id.in_(ids)))
                ).all()
            }
        openings: dict[str, list[HoldoutOpening]] = {}
        segments: dict[tuple[int, int], int] = {}
        for opening in (await session.execute(opening_stmt)).scalars():
            openings.setdefault(opening.experiment_id, []).append(opening)
            key = (int(opening.holdout_from_ms), int(opening.holdout_to_ms))
            segments[key] = segments.get(key, 0) + 1
        models: dict[str, list[ModelArtifact]] = {}
        for model in (await session.execute(model_stmt)).scalars():
            if model.experiment_id is not None:
                models.setdefault(model.experiment_id, []).append(model)
    return _Context(
        experiments=experiments,
        trials=trials,
        invalidated=invalidated,
        openings=openings,
        segment_openings=segments,
        models=models,
    )


async def _summarize(
    sessions: SessionFactory,
    ctx: _Context,
    experiment: Experiment,
    *,
    gate: GateFn,
) -> tuple[ResearchSummary, GateView | None]:
    trials = ctx.trials.get(experiment.id, [])
    params = experiment.params if isinstance(experiment.params, Mapping) else {}
    target = params.get("target")
    rule = experiment.primary_strategy if isinstance(experiment.primary_strategy, dict) else {}
    optuna = isinstance(params.get("optuna_search"), Mapping)
    common: dict[str, Any] = {
        "experiment_id": experiment.id,
        "kind": KIND_CATALOG if is_catalog(experiment) else KIND_MODEL,
        "research_line": experiment.research_line,
        "timeframe": experiment.timeframe,
        "label_type": experiment.label_type,
        "stage": params.get("stage") if isinstance(params.get("stage"), str) else None,
        "rule": rule,
        "target": dict(target) if isinstance(target, Mapping) else None,
        "created_at_ms": experiment.created_at_ms,
        "trial_count": len(trials),
        "optuna": optuna,
    }
    if is_catalog(experiment):
        return _catalog_summary(experiment, trials, common), None
    opening = _latest_opening(ctx, experiment.id)
    opened_trial = _opened_trial_id(opening)
    trial, selection = representative_trial(trials, invalidated=ctx.invalidated, opened_trial_id=opened_trial)
    if trial is None:
        reason = Reason(REASON_NO_TRIALS if not trials else REASON_NO_COMPLETE_TRIAL)
        stages = _stages({STAGE_TRAINING: STATUS_FAILED})
        summary = ResearchSummary(
            **common,
            verdict=VERDICT_REJECTED,
            stopped_at=STAGE_TRAINING,
            reasons=(reason,),
            stages=stages,
            trial_id=None,
            trial_selection=None,
        )
        return summary, None
    view = await _gate_view(sessions, experiment, trial, gate=gate, opening=opening)
    states = {item.stage: item.status for item in view.stages}
    if not view.passed:
        # Провал — `REJECTED`; лише «невідомо» (стрес `rule_only` не записано) — `BLOCKED`, а не «відхилено».
        failed = [item.stage for item in view.stages if item.status == STATUS_FAILED]
        blocked = [item.stage for item in view.stages if item.status == STATUS_BLOCKED]
        stopped = failed[0] if failed else blocked[0]
        summary = ResearchSummary(
            **common,
            verdict=VERDICT_REJECTED if failed else VERDICT_BLOCKED,
            stopped_at=stopped,
            reasons=view.reasons,
            stages=_stages(states),
            trial_id=trial.id,
            trial_selection=selection,
        )
        return summary, view
    verdict, stopped_at, reasons = await _after_g1(sessions, ctx, experiment, trial, opening, states)
    earlier_failed = sorted(
        row.id
        for row in ctx.openings.get(experiment.id, [])
        if row is not opening and (_admission_block(row) or {}).get("passed") is False
    )
    if earlier_failed:
        detail = ", ".join(str(item) for item in earlier_failed)
        reasons = (*reasons, Reason(REASON_HOLDOUT_REOPENED, f"невдалі відкриття: {detail}"))
    summary = ResearchSummary(
        **common,
        verdict=verdict,
        stopped_at=stopped_at,
        reasons=reasons,
        stages=_stages(states),
        trial_id=trial.id,
        trial_selection=selection,
    )
    return summary, view


async def _after_g1(
    sessions: SessionFactory,
    ctx: _Context,
    experiment: Experiment,
    trial: ExperimentTrial,
    opening: HoldoutOpening | None,
    states: dict[str, str],
) -> tuple[str, str | None, tuple[Reason, ...]]:
    """Етапи після пройденого G1. `states` доповнюється на місці."""
    if opening is None:
        async with sessions() as session:
            blockers = await holdout_blockers(session, experiment.id, trial_id=trial.id)
        window = _holdout_window(experiment)
        if window is not None and ctx.segment_openings.get(window, 0) >= HOLDOUT_OPENING_LIMIT:
            blockers = (*blockers, REASON_HOLDOUT_EXHAUSTED)
        if blockers:
            states[STAGE_HOLDOUT] = STATUS_BLOCKED
            return VERDICT_BLOCKED, STAGE_HOLDOUT, tuple(Reason(code) for code in blockers)
        states[STAGE_HOLDOUT] = STATUS_WAITING
        return VERDICT_WAITING, STAGE_HOLDOUT, (Reason(REASON_HOLDOUT_HUMAN),)
    states[STAGE_HOLDOUT] = STATUS_PASSED
    admission = _admission_block(opening)
    if trial.id in ctx.invalidated:
        # Етапи далі не показуються, навіть якщо модель уже `CANDIDATE` чи `APPROVED`: вона не торгує.
        states[STAGE_ADMISSION] = STATUS_FAILED
        return VERDICT_REJECTED, STAGE_ADMISSION, (Reason(REASON_TRIAL_INVALIDATED),)
    if admission is None:
        states[STAGE_ADMISSION] = STATUS_WAITING
        return VERDICT_WAITING, STAGE_ADMISSION, (Reason(REASON_ADMISSION_PENDING),)
    if admission.get("passed") is not True:
        states[STAGE_ADMISSION] = STATUS_FAILED
        codes = _codes(admission.get("reasons"))
        return VERDICT_REJECTED, STAGE_ADMISSION, tuple(Reason(code) for code in codes)
    states[STAGE_ADMISSION] = STATUS_PASSED
    # Модель попередньої, уже недійсної спроби того самого експерименту вердикту не робить.
    statuses = {
        row.status for row in ctx.models.get(experiment.id, []) if _model_trial_id(ctx, row) not in ctx.invalidated
    }
    if "APPROVED" in statuses:
        states[STAGE_CANDIDATE] = STATUS_PASSED
        states[STAGE_APPROVED] = STATUS_PASSED
        return VERDICT_APPROVED, None, ()
    if "CANDIDATE" in statuses:
        states[STAGE_CANDIDATE] = STATUS_PASSED
        states[STAGE_APPROVED] = STATUS_WAITING
        return VERDICT_CANDIDATE, STAGE_APPROVED, (Reason(REASON_APPROVAL_PENDING),)
    if "RETIRED" in statuses:
        states[STAGE_CANDIDATE] = STATUS_PASSED
        return VERDICT_RETIRED, None, (Reason(REASON_MODEL_RETIRED),)
    states[STAGE_CANDIDATE] = STATUS_WAITING
    return VERDICT_WAITING, STAGE_CANDIDATE, (Reason(REASON_CANDIDATE_PENDING),)


async def _gate_view(
    sessions: SessionFactory,
    experiment: Experiment,
    trial: ExperimentTrial,
    *,
    gate: GateFn,
    opening: HoldoutOpening | None = None,
) -> GateView:
    """Етапи навчання → фолди → G1 однієї спроби. Відкритий hold-out — G1 зі знімка відкриття, без перерахунку."""
    if trial.state != "COMPLETE":
        return GateView(
            trial_id=trial.id,
            trial_no=trial.trial_no,
            stages=(StageState(STAGE_TRAINING, STATUS_FAILED),),
            reasons=(Reason(REASON_NO_COMPLETE_TRIAL),),
            metrics=(),
            comparison=None,
            n_trials=None,
            passed=False,
            from_opening=False,
        )
    opened = opening if opening is not None and _opened_trial_id(opening) == trial.id else None
    if opened is not None:
        return _view_from_opening(trial, opened)
    try:
        async with sessions() as session:
            preview = await gate(session, experiment_id=experiment.id, trial_id=trial.id)
    except DBAPIError:
        # Збій БД чи `lock_timeout` — не властивість спроби: викликач відповідає «повторіть», а не вердиктом.
        raise
    except (ValueError, SplitLeakError, KeyError, TypeError) as exc:
        # Зіпсований чи старий запис журналу не має валити весь список: спроба лишається «не оцінено» з причиною.
        if isinstance(exc, (KeyError, TypeError)):
            _LOG.warning(
                "research_gate_failed",
                experiment_id=experiment.id,
                trial_id=trial.id,
                error=type(exc).__name__,
            )
        return GateView(
            trial_id=trial.id,
            trial_no=trial.trial_no,
            stages=(StageState(STAGE_TRAINING, STATUS_PASSED), StageState(STAGE_WALK_FORWARD, STATUS_FAILED)),
            reasons=(Reason(REASON_G1_NOT_EVALUABLE, str(exc)),),
            metrics=(),
            comparison=None,
            n_trials=None,
            passed=False,
            from_opening=False,
        )
    codes = list(preview.decision.reasons)
    if experiment.label_type == "rule_only" and G1_STRESS in codes:
        codes[codes.index(G1_STRESS)] = REASON_G1_STRESS_NOT_RECORDED
    if preview.loosened:
        codes.append(REASON_G1_LOOSENED)
    walk = [code for code in codes if code in WALK_FORWARD_REASONS]
    rest = [code for code in codes if code not in WALK_FORWARD_REASONS]
    # Фолди не пройшли, а решта G1 чиста — до G1 дослідження не дійшло. Якщо названо й решту, людина бачить усі
    # причини одразу, і етап G1 теж провалено.
    if rest == [REASON_G1_STRESS_NOT_RECORDED] and not walk:
        g1_status = STATUS_BLOCKED
    else:
        g1_status = STATUS_FAILED if rest else STATUS_NOT_REACHED if walk else STATUS_PASSED
    stages = (
        StageState(STAGE_TRAINING, STATUS_PASSED),
        StageState(STAGE_WALK_FORWARD, STATUS_FAILED if walk else STATUS_PASSED),
        StageState(STAGE_G1, g1_status),
    )
    reasons = tuple(Reason(code) for code in (*walk, *rest))
    comparison = Comparison(
        model_net_usd=total_net(fold.total_net_usd for fold in preview.folds) if preview.folds else None,
        unfiltered_net_usd=preview.unfiltered_total_net,
        scored_unfiltered_net_usd=preview.scored_unfiltered_total_net,
        stress_net_usd=total_net(item.total_net_usd for item in preview.stress) if preview.stress else None,
    )
    return GateView(
        trial_id=trial.id,
        trial_no=trial.trial_no,
        stages=stages,
        reasons=reasons,
        metrics=_gate_metrics(preview, set(codes), label_type=experiment.label_type),
        comparison=comparison,
        n_trials=preview.n_trials,
        passed=not codes,
        from_opening=False,
    )


def _gate_metrics(preview: G1Preview, codes: set[str], *, label_type: str) -> tuple[Metric, ...]:
    limits = preview.thresholds if preview.thresholds is not None else GateThresholds()
    decision = preview.decision
    folds = preview.folds
    min_fold = min((fold.n_trades for fold in folds), default=None)
    return (
        Metric("dsr", preview.dsr, limits.dsr_min, COMPARE_GE, G1_DSR not in codes),
        Metric("pbo", preview.pbo, limits.pbo_max, COMPARE_LT, G1_PBO not in codes),
        Metric("oos_trades", decision.n_trades, limits.min_oos_trades, COMPARE_GE, G1_MIN_TRADES_TOTAL not in codes),
        Metric(
            "median_pf",
            decision.median_pf,
            limits.median_pf_min,
            COMPARE_GE,
            G1_MEDIAN_PF not in codes,
            unbounded=decision.median_pf_unbounded,
        ),
        Metric(
            "profitable_fold_share",
            decision.profitable_fold_share,
            limits.profitable_fold_share,
            COMPARE_GE,
            G1_FOLD_SHARE not in codes,
        ),
        Metric("evaluated_folds", len(folds), limits.min_evaluated_folds, COMPARE_GE, G1_EVALUATED_FOLDS not in codes),
        Metric("min_fold_trades", min_fold, limits.min_trades_per_fold, COMPARE_GE, G1_MIN_TRADES_FOLD not in codes),
        # Стрес `rule_only` у журнал не пишеться: G1 тут не знає результату, а не бачить провал.
        Metric(
            "stress",
            None,
            None,
            None,
            None if REASON_G1_STRESS_NOT_RECORDED in codes else G1_STRESS not in codes,
        ),
        # Порівняння з правилом без фільтра — лише meta (рішення 0017); правило входу — meta і direct (рішення 0024).
        Metric("filter", None, None, None, G1_FILTER not in codes if label_type == "meta" else None),
        Metric(
            "entry_rule",
            None,
            None,
            None,
            G1_ENTRY_RULE not in codes if label_type in ("meta", "direct") else None,
        ),
        Metric("cost_factor", None, None, None, G1_COST_FACTOR not in codes),
        Metric("warmup_folds", decision.warmup_folds, None, None, None),
    )


# Ключ числа G1 → назва порогу в `GateThresholds` (для позначки послаблених порогів відкриття).
_THRESHOLD_OF: Final = {
    "dsr": "dsr_min",
    "pbo": "pbo_max",
    "oos_trades": "min_oos_trades",
    "median_pf": "median_pf_min",
    "profitable_fold_share": "profitable_fold_share",
}


def _view_from_opening(trial: ExperimentTrial, opening: HoldoutOpening) -> GateView:
    """G1 спроби, якою відкрили hold-out: числа зі знімка відкриття, без перерахунку на поточному журналі.

    Відкриття пройшло G1 на порогах зі свого запису. Якщо хоч один слабший за ТЗ (`loosened` запису або сам поріг),
    поруч із числом показується поріг ТЗ, а G1 провалено з `G1_LOOSENED`: такий G1 не дає `CANDIDATE` ніколи
    (`promote_to_candidate`), тож вердикт не може вести далі. Число проти порогу ТЗ не порівнюється наново —
    `passed` такого числа невідомий (`None`).
    """
    result = opening.result if isinstance(opening.result, Mapping) else {}
    raw = result.get("thresholds")
    try:
        used = GateThresholds.model_validate(raw) if isinstance(raw, Mapping) else GateThresholds()
    except ValueError:
        used = GateThresholds()
    recorded = result.get("loosened")
    loosened = set(loosened_thresholds(used))
    if isinstance(recorded, list):
        loosened.update(str(name) for name in recorded)
    limits = GateThresholds() if loosened else used

    def passed(key: str) -> bool | None:
        return None if _THRESHOLD_OF[key] in loosened else True

    metrics = (
        Metric("dsr", _dec(result.get("dsr")), limits.dsr_min, COMPARE_GE, passed("dsr")),
        Metric("pbo", _dec(result.get("pbo")), limits.pbo_max, COMPARE_LT, passed("pbo")),
        Metric("oos_trades", _int(result.get("n_trades")), limits.min_oos_trades, COMPARE_GE, passed("oos_trades")),
        Metric(
            "median_pf",
            _dec(result.get("median_pf")),
            limits.median_pf_min,
            COMPARE_GE,
            passed("median_pf"),
            unbounded=result.get("median_pf_unbounded") is True,
        ),
        Metric(
            "profitable_fold_share",
            _dec(result.get("profitable_fold_share")),
            limits.profitable_fold_share,
            COMPARE_GE,
            passed("profitable_fold_share"),
        ),
        Metric("warmup_folds", _int(result.get("warmup_folds")), None, None, None),
    )
    stages = (
        StageState(STAGE_TRAINING, STATUS_PASSED),
        StageState(STAGE_WALK_FORWARD, STATUS_PASSED),
        StageState(STAGE_G1, STATUS_FAILED if loosened else STATUS_PASSED),
    )
    reasons = (Reason(REASON_G1_LOOSENED, ", ".join(sorted(loosened))),) if loosened else ()
    return GateView(
        trial_id=trial.id,
        trial_no=trial.trial_no,
        stages=stages,
        reasons=reasons,
        metrics=metrics,
        comparison=Comparison(
            model_net_usd=None,
            unfiltered_net_usd=_dec(result.get("unfiltered_total_net")),
            scored_unfiltered_net_usd=_dec(result.get("scored_unfiltered_total_net")),
        ),
        n_trials=_int(result.get("n_trials_line")),
        passed=not loosened,
        from_opening=True,
    )


def _catalog_summary(
    experiment: Experiment,
    trials: Sequence[ExperimentTrial],
    common: dict[str, Any],
) -> ResearchSummary:
    primary = experiment.primary_strategy if isinstance(experiment.primary_strategy, Mapping) else {}
    beats = primary.get("beats_flat")
    flags = [item is True for item in beats] if isinstance(beats, list) else []
    beats_any = any(flags)
    status = STATUS_PASSED if beats_any else STATUS_FAILED
    if not trials:
        status = STATUS_FAILED
    reasons: tuple[Reason, ...] = ()
    if not trials:
        reasons = (Reason(REASON_NO_TRIALS),)
    elif not beats_any:
        reasons = (Reason(REASON_CATALOG_NO_RULE),)
    return ResearchSummary(
        **common,
        verdict=VERDICT_RULE_BEATS_FLAT if beats_any and trials else VERDICT_NO_RULE_BEATS_FLAT,
        stopped_at=None if status == STATUS_PASSED else STAGE_CATALOG,
        reasons=reasons,
        stages=(StageState(STAGE_CATALOG, status),),
        trial_id=None,
        trial_selection=None,
    )


def _rule_rows(experiment: Experiment, trials: Sequence[ExperimentTrial]) -> tuple[RuleRow, ...]:
    primary = experiment.primary_strategy if isinstance(experiment.primary_strategy, Mapping) else {}
    selected_raw = primary.get("selected")
    selected = [item for item in selected_raw if isinstance(item, Mapping)] if isinstance(selected_raw, list) else []
    beats_raw = primary.get("beats_flat")
    beats = list(beats_raw) if isinstance(beats_raw, list) else []
    rows: list[RuleRow] = []
    for trial in sorted(trials, key=lambda row: row.trial_no):
        spec = trial.params.get("strategy") if isinstance(trial.params, Mapping) else None
        name = str(spec.get("name")) if isinstance(spec, Mapping) else "?"
        spec_params = dict(spec.get("params") or {}) if isinstance(spec, Mapping) else {}
        position = next(
            (
                index
                for index, item in enumerate(selected)
                if item.get("name") == name and dict(item.get("params") or {}) == spec_params
            ),
            None,
        )
        nets = _fold_nets(trial)
        rows.append(
            RuleRow(
                trial_id=trial.id,
                name=name,
                params=spec_params,
                baseline=is_reference_baseline(trial.params),
                n_trades=_trial_trades(trial),
                total_net_usd=None if nets is None else total_net(nets),
                median_fold_net_usd=None if not nets else Decimal(stdstats.median(nets)),
                selected=position is not None,
                beats_flat=(beats[position] is True) if position is not None and position < len(beats) else None,
            )
        )
    return tuple(rows)


def _fold_nets(trial: ExperimentTrial) -> list[Decimal] | None:
    try:
        return [fold.total_net_usd for fold in fold_outcomes_from_metrics(trial.metrics)]
    except (ValueError, TypeError):
        return None


def _trial_trades(trial: ExperimentTrial) -> int | None:
    try:
        return sum(fold.n_trades for fold in fold_outcomes_from_metrics(trial.metrics))
    except (ValueError, TypeError):
        return None


def _fold_points(trial: ExperimentTrial) -> tuple[FoldPoint, ...]:
    metrics = trial.metrics if isinstance(trial.metrics, Mapping) else {}
    raw = metrics.get("folds")
    try:
        outcomes: tuple[FoldOutcome, ...] = fold_outcomes_from_metrics(metrics)
    except (ValueError, TypeError):
        return ()
    if not isinstance(raw, list) or len(raw) != len(outcomes):
        return ()
    warm = warmup_folds(trial.params, metrics) or 0
    points: list[FoldPoint] = []
    for position, (item, outcome) in enumerate(zip(raw, outcomes, strict=True)):
        index, start, end = item.get("fold_index"), item.get("test_start_ms"), item.get("test_end_ms")
        if type(index) is not int or type(start) is not int or type(end) is not int:
            return ()
        meta = item.get("meta")
        unfiltered = None
        if isinstance(meta, Mapping):
            block = meta.get("unfiltered")
            numbers = block.get("metrics") if isinstance(block, Mapping) else None
            if isinstance(numbers, Mapping):
                unfiltered = _dec(numbers.get("total_net_usd"))
        points.append(
            FoldPoint(
                fold_index=index,
                test_start_ms=start,
                test_end_ms=end,
                warmup=position < warm,
                n_trades=outcome.n_trades,
                net_usd=outcome.total_net_usd,
                profit_factor=outcome.profit_factor,
                below_min_trades=outcome.below_min_trades,
                unfiltered_net_usd=unfiltered,
            )
        )
    return tuple(points)


async def _equity(sessions: SessionFactory, trial_id: int) -> tuple[EquityPoint, ...]:
    """Крива капіталу walk-forward у R торгового символу: сума R угод за часом входу (ряд DSR і PBO)."""
    async with sessions() as session:
        row = (
            await session.execute(
                select(ExperimentTrial.oos_results, ExperimentTrial.oos_entry_ms).where(ExperimentTrial.id == trial_id)
            )
        ).one_or_none()
    if row is None:
        return ()
    raw_results, entry_ms = row
    try:
        returns = parse_oos_results(raw_results)
    except (ValueError, TypeError):
        return ()
    if len(returns) != len(entry_ms):
        return ()
    ordered = sorted(zip(entry_ms, returns, strict=True), key=lambda item: item[0])
    points: list[EquityPoint] = []
    running = Decimal(0)
    for time_ms, value in ordered:
        running = total_net((running, value))
        points.append(EquityPoint(entry_ms=int(time_ms), cum_r=running))
    return tuple(points)


def _admission_block(opening: HoldoutOpening | None) -> dict[str, Any] | None:
    if opening is None or not isinstance(opening.result, Mapping):
        return None
    block = opening.result.get("admission")
    return dict(block) if isinstance(block, Mapping) else None


def _admission_metrics(admission: Mapping[str, Any]) -> tuple[Metric, ...]:
    """Умови 2–4 ТЗ §5.3 з записаного допуску. Пороги — сталі `artifacts.py`, з якими допуск рахував."""
    codes = set(_codes(admission.get("reasons")))
    limit = _dec(admission.get("max_drawdown_limit_pct")) or HOLDOUT_MAX_DRAWDOWN_PCT
    return (
        Metric(
            "holdout_net_pf",
            _dec(admission.get("holdout_net_pf")),
            HOLDOUT_MIN_NET_PF,
            COMPARE_GE,
            REASON_NET_PF not in codes,
            unbounded=admission.get("holdout_pf_unbounded") is True,
        ),
        Metric(
            "holdout_trades",
            _int(admission.get("holdout_trades")),
            HOLDOUT_MIN_TRADES,
            COMPARE_GE,
            REASON_MIN_TRADES not in codes,
        ),
        Metric(
            "oos_trades", _int(admission.get("oos_trades")), OOS_MIN_TRADES, COMPARE_GE, REASON_OOS_TRADES not in codes
        ),
        Metric(
            "pf_lower_bound",
            admission.get("lower_pf_above_one") is True,
            PF_LOWER_BOUND,
            COMPARE_GT,
            REASON_PF_LOWER not in codes,
        ),
        Metric(
            "max_drawdown_pct",
            _dec(admission.get("max_drawdown_pct")),
            limit,
            COMPARE_LE,
            REASON_DRAWDOWN not in codes,
        ),
        Metric(
            "profitable_fold_share",
            _dec(admission.get("profitable_fold_share")),
            FOLD_SHARE_MIN,
            COMPARE_GE,
            REASON_FOLD_SHARE not in codes,
        ),
        Metric("filter", None, None, None, REASON_FILTER not in codes),
    )


def _latest_opening(ctx: _Context, experiment_id: str) -> HoldoutOpening | None:
    rows = ctx.openings.get(experiment_id, [])
    return max(rows, key=lambda row: (row.opened_at_ms, row.id)) if rows else None


def _opened_trial_id(opening: HoldoutOpening | None) -> int | None:
    if opening is None or not isinstance(opening.result, Mapping):
        return None
    value = opening.result.get("trial_id")
    return value if type(value) is int else None


def _model_trial_id(ctx: _Context, model: ModelArtifact) -> int | None:
    """Спроба, на якій стоїть модель: відкриття hold-out її моделі допуску (або її самої). `None` — допуску немає."""
    evidence = model.validated_by or model.model_version
    rows = ctx.openings.get(model.experiment_id or "", [])
    return _opened_trial_id(next((row for row in rows if row.model_version == evidence), None))


def _holdout_window(experiment: Experiment) -> tuple[int, int] | None:
    params = experiment.params if isinstance(experiment.params, Mapping) else {}
    validation = params.get("validation")
    if not isinstance(validation, Mapping):
        return None
    start, end = validation.get("holdout_from_ms"), validation.get("holdout_to_ms")
    if type(start) is int and type(end) is int:
        return start, end
    return None


def _stages(states: Mapping[str, str]) -> tuple[StageState, ...]:
    return tuple(StageState(stage, states.get(stage, STATUS_NOT_REACHED)) for stage in MODEL_STAGES)


def _optuna_value(trial: ExperimentTrial) -> Decimal | None:
    params = trial.params if isinstance(trial.params, Mapping) else {}
    block = params.get("optuna")
    if trial.state != "COMPLETE" or not isinstance(block, Mapping):
        return None
    return _dec(block.get("value"))


def _codes(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        return ()
    return tuple(item for item in value if isinstance(item, str))


def _dec(value: object) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, (int, str)):
        try:
            parsed = Decimal(value)
        except (InvalidOperation, ValueError):
            return None
        return parsed if parsed.is_finite() else None
    return None


def _int(value: object) -> int | None:
    return value if type(value) is int else None
