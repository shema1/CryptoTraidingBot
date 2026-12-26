"""Дослідження ML Studio: список із вердиктом, сторінка дослідження і G1 спроби на вимогу (T6.13).

ТЗ §5.3, §5А.10, §5А.11, §16. Вердикти, етапи й причини рахує `app/ml/research_summary.py`; тут — лише схеми
відповіді й запуск розрахунку поза циклом подій (`ResearchCache.run`, по одному). Лише читання: hold-out не
відкривається, журнал не змінюється, з'єднання розрахунку — `default_transaction_read_only`.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Annotated, Any, Final, TypeVar

from fastapi import APIRouter, Path, Request
from sqlalchemy.exc import DBAPIError

from app.api.base import ApiModel
from app.api.common import DecimalStr
from app.api.context import context, db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.experiments import ExperimentIdPath
from app.api.research_cache import ResearchCache, SessionFactory
from app.ml import research_summary as rs

router = APIRouter(prefix="/models", tags=["models"])

T = TypeVar("T")
TrialIdPath = Annotated[
    int, Path(ge=1, le=2**63 - 1, description="Ідентифікатор спроби журналу (`experiment_trials.id`)")
]

_READ_ERRORS: Final[dict[int | str, dict[str, Any]]] = {
    503: {
        "model": ErrorResponse,
        "description": "БД не підключено або журнал зайнятий записом довше за ліміт очікування (DATABASE_UNAVAILABLE)",
    },
}
_NOT_FOUND: Final[dict[int | str, dict[str, Any]]] = {
    404: {
        "model": ErrorResponse,
        "description": "Експерименту або спроби немає (EXPERIMENT_NOT_FOUND, TRIAL_NOT_FOUND)",
    },
}


class ReasonOut(ApiModel):
    code: str
    """Код причини: `G1_*` (Gate G1), `HOLDOUT_*` (допуск і блокування hold-out) або коди зведення
    (`NO_TRIALS`, `HOLDOUT_HUMAN`, `CANDIDATE_PENDING`, …). Текст для людини — у довідці UI за кодом."""
    detail: str | None
    """Текст помилки, якщо G1 не вдалося оцінити (`G1_NOT_EVALUABLE`). Інакше `null`."""


class StageOut(ApiModel):
    stage: str
    """Етап: `CATALOG` (вибір правила) або `TRAINING`, `WALK_FORWARD`, `G1`, `HOLDOUT`, `ADMISSION`, `CANDIDATE`,
    `APPROVED`."""
    status: str
    """`PASSED`, `FAILED`, `WAITING` (потрібна дія людини або CLI), `BLOCKED` (недосяжний за правилами проєкту),
    `NOT_REACHED`."""


class MetricOut(ApiModel):
    key: str
    """Що за число: `dsr`, `pbo`, `oos_trades`, `median_pf`, `profitable_fold_share`, `evaluated_folds`,
    `min_fold_trades`, `warmup_folds`; без числа — перевірки `stress`, `filter`, `entry_rule`, `cost_factor`;
    допуск — `holdout_net_pf`, `holdout_trades`, `pf_lower_bound`, `max_drawdown_pct`."""
    value: DecimalStr | None
    """Значення числом (рядок без експоненти). `null` — немає числа або воно не порахувалось."""
    flag: bool | None
    """Значення-прапорець (`pf_lower_bound`: нижня межа bootstrap-інтервалу PF вища за поріг). Інакше `null`."""
    threshold: DecimalStr | None
    """Поріг ТЗ, з яким рішення порівнювало значення. `null` — порогу немає."""
    compare: str | None
    """Як порівнюється з порогом: `ge` (≥), `gt` (>), `lt` (<), `le` (≤). `null` — без порогу."""
    passed: bool | None
    """Чи пройдено — з кодів причин самого рішення. `null` — не застосовується."""
    unbounded: bool
    """PF без збитків (нескінченний): вищий за будь-який поріг."""


class ComparisonOut(ApiModel):
    model_net_usd: DecimalStr | None
    """Чистий результат торгового символу на оцінених фолдах walk-forward, USDT. `null` — не порахувалось."""
    unfiltered_net_usd: DecimalStr | None
    """Те саме правило без ML-фільтра на всіх його сигналах, USDT. `null` — не meta або звітів немає."""
    scored_unfiltered_net_usd: DecimalStr | None
    """Правило без фільтра лише на сигналах, які модель оцінила, USDT. `null` — не meta або звітів немає."""
    flat_net_usd: DecimalStr
    """«Завжди FLAT» — нуль угод і нуль результату, USDT."""
    stress_net_usd: DecimalStr | None
    """Ті самі сигнали з подвоєними витратами, USDT. `null` — стресу в журналі немає."""


class GateOut(ApiModel):
    trial_id: int
    """Спроба, яку перевіряли."""
    trial_no: int
    """Номер спроби в експерименті."""
    stages: list[StageOut]
    """Етапи навчання → фолди → G1 цієї спроби."""
    reasons: list[ReasonOut]
    """Усі причини, чому G1 не пройдено. Порожньо — пройдено."""
    metrics: list[MetricOut]
    """Ключові числа поруч із порогами G1."""
    comparison: ComparisonOut | None
    """Порівняння з правилом без фільтра і «завжди FLAT». `null` — спроба не оцінювалась."""
    n_trials: int | None
    """N для DSR, з яким рахувалось рішення (усі спроби журналу). `null` — G1 не рахувався."""
    passed: bool
    """G1 пройдено на порогах ТЗ (без послаблень і з правилом входу)."""
    from_opening: bool
    """Числа зі знімка відкриття hold-out, а не перерахунок за поточним журналом."""


class ResearchItem(ApiModel):
    experiment_id: str
    """Ідентифікатор експерименту журналу (`exp-0001`)."""
    kind: str
    """`catalog` — вибір правила проти «завжди FLAT»; `model` — модель або `rule_only` з воронкою до `APPROVED`."""
    research_line: str
    """Торговий символ лінії."""
    timeframe: str
    """Таймфрейм дослідження."""
    label_type: str
    """`meta` / `direct` / `rule_only`."""
    stage: str | None
    """`params.stage` експерименту (`primary_strategy`, `meta_model`, `direct_model`, …). `null` — не записано."""
    rule: dict[str, Any]
    """Первинне правило (`name`, `params`) або, для каталогу, вибір (`selected`, `beats_flat`)."""
    target: dict[str, Any] | None
    """Параметри таргета (`tp_atr_mult`, `sl_atr_mult`, `horizon_bars`). `null` — не записано."""
    optuna: bool
    """Експеримент пошуку Optuna."""
    created_at_ms: int
    """Час створення, мс UTC."""
    trial_count: int
    """Спроб у цьому експерименті."""
    verdict: str
    """`REJECTED`, `WAITING`, `BLOCKED`, `CANDIDATE`, `APPROVED`, `RETIRED`; для каталогу — `RULE_BEATS_FLAT` або
    `NO_RULE_BEATS_FLAT`."""
    stopped_at: str | None
    """Етап, на якому дослідження зупинилось або чекає. `null` — пройшло все."""
    reasons: list[ReasonOut]
    """Причини зупинки чи очікування."""
    stages: list[StageOut]
    """Етапи воронки по порядку."""
    trial_id: int | None
    """Спроба, за якою судять дослідження. `null` — каталог або придатної спроби немає."""
    trial_selection: str | None
    """Чому ця спроба: `opening` (нею відкрили hold-out), `only`, `optuna_best` (найкраща за метрикою Optuna),
    `latest`. `null` — спроби немає."""


class ResearchJournalOut(ApiModel):
    trial_count: int
    """Усі спроби журналу, усіх ліній. Це N для DSR: кожна нова спроба підвищує планку для наступних."""
    experiment_count: int
    """Експериментів у журналі."""
    tradable_models: int
    """Моделей `CANDIDATE` і `APPROVED` (Demo/Testnet)."""
    approved_models: int
    """Моделей `APPROVED` (допущені до Live)."""
    holdout_openings: int
    """Відкриттів hold-out усіма лініями."""


class ResearchList(ApiModel):
    journal: ResearchJournalOut
    """Стан журналу простими числами."""
    items: list[ResearchItem]
    """Дослідження, нові першими."""


class FoldPointOut(ApiModel):
    fold_index: int
    """Номер фолду walk-forward."""
    test_start_ms: int
    """Початок тесту фолду, мс UTC."""
    test_end_ms: int
    """Кінець тесту (не включно), мс UTC."""
    warmup: bool
    """Фолд прогріву правила входу: угод немає, в умови G1 не входить."""
    n_trades: int
    """Угод торгового символу."""
    net_usd: DecimalStr
    """Чистий результат торгового символу, USDT."""
    profit_factor: DecimalStr | None
    """PF фолду. `null` — без збитків або без угод."""
    below_min_trades: bool
    """Фолд не набрав мінімум угод навіть після подовження."""
    unfiltered_net_usd: DecimalStr | None
    """Правило без ML-фільтра в цьому фолді, USDT. `null` — не meta."""


class EquityPointOut(ApiModel):
    entry_ms: int
    """Час входу угоди, мс UTC."""
    cum_r: DecimalStr
    """Сума R усіх угод до цієї включно (ряд DSR і PBO)."""


class RuleRowOut(ApiModel):
    trial_id: int
    """Спроба каталогу."""
    name: str
    """Назва правила."""
    params: dict[str, Any]
    """Параметри правила."""
    baseline: bool
    """Опорний бейзлайн (`always_flat`, `always_long`, `random`)."""
    n_trades: int | None
    """Угод торгового символу по всіх фолдах."""
    total_net_usd: DecimalStr | None
    """Сума чистого результату фолдів, USDT."""
    median_fold_net_usd: DecimalStr | None
    """Медіана чистого результату фолдів — критерій каталогу, USDT."""
    selected: bool
    """Каталог обрав це правило для наступного кроку."""
    beats_flat: bool | None
    """Обране правило строго краще за «завжди FLAT». `null` — не обране."""


class TrialRowOut(ApiModel):
    id: int
    """Ідентифікатор спроби."""
    trial_no: int
    """Номер спроби в експерименті."""
    state: str
    """`COMPLETE` / `PRUNED` / `FAILED`."""
    invalidated: bool
    """Людина позначила спробу недійсною (у N лишається)."""
    baseline: bool
    """Опорний бейзлайн каталогу."""
    optuna_value: DecimalStr | None
    """Метрика пошуку Optuna. `null` — не Optuna або не COMPLETE."""
    created_at_ms: int
    """Час запису, мс UTC."""


class ModelRowOut(ApiModel):
    model_version: str
    """Версія моделі."""
    status: str
    """`TRAINED` / `CANDIDATE` / `APPROVED` / `RETIRED` (механічний артефакт експерименту не має)."""
    validated_by: str | None
    """Модель допуску, за рецептом якої перенавчено цю. `null` — сама модель допуску."""
    created_at_ms: int
    """Час реєстрації, мс UTC."""
    trial_invalidated: bool
    """Спробу її допуску позначено недійсною: за будь-якого статусу модель нових входів не відкриває."""


class ResearchDetailOut(ApiModel):
    item: ResearchItem
    """Вердикт і етапи — те саме, що в списку."""
    gate: GateOut | None
    """G1 спроби, за якою судять. `null` — каталог або спроби немає."""
    admission: list[MetricOut]
    """Умови 2–4 ТЗ §5.3 на hold-out. Порожньо — допуск ще не рахувався."""
    admission_reasons: list[str]
    """Коди причин невдалого допуску (`HOLDOUT_*`)."""
    folds: list[FoldPointOut]
    """Фолди спроби по порядку."""
    equity: list[EquityPointOut]
    """Крива капіталу walk-forward у R торгового символу."""
    rules: list[RuleRowOut]
    """Правила каталогу. Порожньо — не каталог."""
    trials: list[TrialRowOut]
    """Усі спроби експерименту."""
    models: list[ModelRowOut]
    """Моделі цього експерименту."""
    holdout_from_ms: int | None
    """Початок запечатаного hold-out, мс UTC. `null` — розбивки немає."""
    holdout_to_ms: int | None
    """Кінець hold-out (не включно), мс UTC."""
    segment_openings: int
    """Скільки разів цей відрізок уже відкривали, усіма лініями."""
    opening_limit: int
    """Стеля відкриттів відрізка (ТЗ §5А.10)."""
    params: dict[str, Any]
    """Збережені параметри експерименту (технічні деталі: розбивка, бектест, витрати, рецепт)."""


def _decimal(value: Decimal | int | bool | None) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    return Decimal(value)


def _metric(item: rs.Metric) -> MetricOut:
    return MetricOut(
        key=item.key,
        value=_decimal(item.value),
        flag=item.value if isinstance(item.value, bool) else None,
        threshold=_decimal(item.threshold),
        compare=item.compare,
        passed=item.passed,
        unbounded=item.unbounded,
    )


def _reason(item: rs.Reason) -> ReasonOut:
    return ReasonOut(code=item.code, detail=item.detail)


def _stage(item: rs.StageState) -> StageOut:
    return StageOut(stage=item.stage, status=item.status)


def _item(summary: rs.ResearchSummary) -> ResearchItem:
    return ResearchItem(
        experiment_id=summary.experiment_id,
        kind=summary.kind,
        research_line=summary.research_line,
        timeframe=summary.timeframe,
        label_type=summary.label_type,
        stage=summary.stage,
        rule=summary.rule,
        target=summary.target,
        optuna=summary.optuna,
        created_at_ms=summary.created_at_ms,
        trial_count=summary.trial_count,
        verdict=summary.verdict,
        stopped_at=summary.stopped_at,
        reasons=[_reason(item) for item in summary.reasons],
        stages=[_stage(item) for item in summary.stages],
        trial_id=summary.trial_id,
        trial_selection=summary.trial_selection,
    )


def _gate(view: rs.GateView) -> GateOut:
    comparison = view.comparison
    return GateOut(
        trial_id=view.trial_id,
        trial_no=view.trial_no,
        stages=[_stage(item) for item in view.stages],
        reasons=[_reason(item) for item in view.reasons],
        metrics=[_metric(item) for item in view.metrics],
        comparison=None
        if comparison is None
        else ComparisonOut(
            model_net_usd=comparison.model_net_usd,
            unfiltered_net_usd=comparison.unfiltered_net_usd,
            scored_unfiltered_net_usd=comparison.scored_unfiltered_net_usd,
            flat_net_usd=comparison.flat_net_usd,
            stress_net_usd=comparison.stress_net_usd,
        ),
        n_trials=view.n_trials,
        passed=view.passed,
        from_opening=view.from_opening,
    )


def _detail(detail: rs.ResearchDetail) -> ResearchDetailOut:
    return ResearchDetailOut(
        item=_item(detail.summary),
        gate=None if detail.gate is None else _gate(detail.gate),
        admission=[_metric(item) for item in detail.admission],
        admission_reasons=list(detail.admission_reasons),
        folds=[
            FoldPointOut(
                fold_index=item.fold_index,
                test_start_ms=item.test_start_ms,
                test_end_ms=item.test_end_ms,
                warmup=item.warmup,
                n_trades=item.n_trades,
                net_usd=item.net_usd,
                profit_factor=item.profit_factor,
                below_min_trades=item.below_min_trades,
                unfiltered_net_usd=item.unfiltered_net_usd,
            )
            for item in detail.folds
        ],
        equity=[EquityPointOut(entry_ms=item.entry_ms, cum_r=item.cum_r) for item in detail.equity],
        rules=[
            RuleRowOut(
                trial_id=item.trial_id,
                name=item.name,
                params=item.params,
                baseline=item.baseline,
                n_trades=item.n_trades,
                total_net_usd=item.total_net_usd,
                median_fold_net_usd=item.median_fold_net_usd,
                selected=item.selected,
                beats_flat=item.beats_flat,
            )
            for item in detail.rules
        ],
        trials=[
            TrialRowOut(
                id=item.id,
                trial_no=item.trial_no,
                state=item.state,
                invalidated=item.invalidated,
                baseline=item.baseline,
                optuna_value=item.optuna_value,
                created_at_ms=item.created_at_ms,
            )
            for item in detail.trials
        ],
        models=[
            ModelRowOut(
                model_version=item.model_version,
                status=item.status,
                validated_by=item.validated_by,
                created_at_ms=item.created_at_ms,
                trial_invalidated=item.trial_invalidated,
            )
            for item in detail.models
        ],
        holdout_from_ms=detail.holdout_from_ms,
        holdout_to_ms=detail.holdout_to_ms,
        segment_openings=detail.segment_openings,
        opening_limit=detail.opening_limit,
        params=detail.params,
    )


def _busy() -> ApiError:
    return ApiError(
        503,
        ErrorCode.DATABASE_UNAVAILABLE,
        "Журнал зайнятий записом або БД недоступна; повторіть запит за кілька секунд",
    )


async def _isolated(
    cache: ResearchCache,
    sessions: SessionFactory,
    work: Callable[[SessionFactory], Awaitable[T]],
) -> T:
    try:
        return await cache.run(sessions, work)
    except (DBAPIError, OSError) as exc:
        # OSError — і відмова підключення, і `TimeoutError` asyncpg, які не загорнуто в DBAPIError.
        raise _busy() from exc


async def _list(sessions: SessionFactory) -> tuple[rs.JournalHeader, list[rs.ResearchSummary]]:
    return await rs.journal_header(sessions), await rs.summarize_research(sessions)


@router.get(
    "/research",
    response_model=ResearchList,
    summary="Дослідження з вердиктом",
    responses=_READ_ERRORS,
    description=(
        "Стан журналу і кожен експеримент з вердиктом, етапами й причинами зупинки. G1 — тією самою функцією, що "
        "відкриття hold-out, без запису. Розрахунок кешується, доки журнал не змінився."
    ),
)
async def list_research(request: Request) -> ResearchList:
    sessions = db_sessions(request)
    try:
        header, items = await context(request).research_cache.get(sessions, _list)
    except (DBAPIError, OSError) as exc:
        raise _busy() from exc
    return ResearchList(
        journal=ResearchJournalOut(
            trial_count=header.trial_count,
            experiment_count=header.experiment_count,
            tradable_models=header.tradable_models,
            approved_models=header.approved_models,
            holdout_openings=header.holdout_openings,
        ),
        items=[_item(item) for item in items],
    )


@router.get(
    "/research/{experiment_id}",
    response_model=ResearchDetailOut,
    summary="Сторінка дослідження",
    responses={**_READ_ERRORS, **_NOT_FOUND},
    description=(
        "Вердикт, воронка, числа поруч із порогами ТЗ, порівняння з правилом без фільтра і «завжди FLAT», фолди, "
        "крива капіталу walk-forward, допуск і моделі. Hold-out цим викликом не відкривається."
    ),
)
async def get_research(experiment_id: ExperimentIdPath, request: Request) -> ResearchDetailOut:
    sessions = db_sessions(request)

    async def work(inner: SessionFactory) -> rs.ResearchDetail | None:
        return await rs.research_detail(inner, experiment_id)

    detail = await _isolated(context(request).research_cache, sessions, work)
    if detail is None:
        raise ApiError(404, ErrorCode.EXPERIMENT_NOT_FOUND, "Експерименту немає")
    return _detail(detail)


@router.get(
    "/research/{experiment_id}/trials/{trial_id}/gate",
    response_model=GateOut,
    summary="G1 спроби на вимогу",
    responses={**_READ_ERRORS, **_NOT_FOUND},
    description="Перегляд Gate G1 будь-якої спроби експерименту: причини й числа з порогами. Нічого не записує.",
)
async def get_trial_gate(experiment_id: ExperimentIdPath, trial_id: TrialIdPath, request: Request) -> GateOut:
    sessions = db_sessions(request)

    async def work(inner: SessionFactory) -> tuple[bool, rs.GateView | None]:
        detail_exists = await rs.experiment_exists(inner, experiment_id)
        if not detail_exists:
            return False, None
        return True, await rs.gate_for_trial(inner, experiment_id, trial_id)

    exists, view = await _isolated(context(request).research_cache, sessions, work)
    if not exists:
        raise ApiError(404, ErrorCode.EXPERIMENT_NOT_FOUND, "Експерименту немає")
    if view is None:
        raise ApiError(404, ErrorCode.TRIAL_NOT_FOUND, "Спроби в цьому експерименті немає")
    return _gate(view)
