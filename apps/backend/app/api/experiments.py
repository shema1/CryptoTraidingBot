"""Читання журналу ML для ML Studio (ТЗ §5.2.5, §5А.6, §5А.10, §16А.3, T6.9).

Лише читання `experiments`, `experiment_trials` і `holdout_openings`. Метрики фолду — ті, що вже записав
журнал (`metrics.folds`): торговий символ, сума по всіх символах і порівняння з правилом без фільтра.
API їх не перераховує. Ряди угод (`oos_results`) у відповідь не входять.
"""

from __future__ import annotations

from typing import Annotated, Any, Final

from fastapi import APIRouter, Path, Query, Request
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.api.base import ApiModel
from app.api.common import DEFAULT_PAGE_LIMIT, DecimalStr, PageCursor, PageLimit, SymbolFilter, fetch_page, one_of
from app.api.context import db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.ml.models import LABEL_TYPES, Experiment, ExperimentTrial, HoldoutOpening, TrialInvalidation

router = APIRouter(prefix="/models", tags=["models"])

# CHECK `opening_no_max_2`: один відрізок відкривають не більше двох разів, усіма лініями разом.
HOLDOUT_OPENING_LIMIT: Final = 2
_METRIC_KEYS: Final = (
    "n_trades",
    "total_net_usd",
    "total_r",
    "profit_factor",
    "max_drawdown_pct",
    "hit_rate",
    "sharpe",
)
ExperimentIdPath = Annotated[
    str,
    Path(pattern=r"^exp-[0-9]{1,9}$", description="Ідентифікатор експерименту (`exp-0001`)"),
]

_READ_ERRORS: Final[dict[int | str, dict[str, Any]]] = {
    503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
}


class LineTrials(ApiModel):
    research_line: str
    """Торговий символ лінії журналу."""
    trials: int
    """Скільки спроб записано на цій лінії."""


class HoldoutSegment(ApiModel):
    holdout_from_ms: int
    """Початок запечатаного відрізка, мс UTC."""
    holdout_to_ms: int
    """Кінець відрізка (не включно), мс UTC."""
    openings: int
    """Скільки разів цей відрізок уже відкривали, усіма лініями разом."""
    limit: int
    """Стеля відкриттів цього відрізка (ТЗ §5А.10)."""


class JournalOut(ApiModel):
    trial_count: int
    """Усі спроби журналу, усіх ліній. Це N для DSR (рішення 0026)."""
    lines: list[LineTrials]
    """Лічильник окремо по лініях, у яких уже є спроби."""
    openings: list[HoldoutSegment]
    """Відкриття hold-out по відрізках."""


class ExperimentOut(ApiModel):
    id: str
    """Ідентифікатор експерименту."""
    research_line: str
    """Торговий символ лінії."""
    symbols: list[str]
    """Символи, на яких рахувався експеримент."""
    timeframe: str
    """Таймфрейм розбивки."""
    label_type: str
    """`meta` / `direct` / `rule_only`."""
    primary_strategy: dict[str, Any]
    """Первинне правило експерименту."""
    seed: int
    """Seed експерименту."""
    data_from_ms: int
    """Початок даних розбивки, мс UTC."""
    data_to_ms: int
    """Кінець даних розбивки (не включно), мс UTC."""
    holdout_from_ms: int | None
    """Початок hold-out зі збереженої розбивки. `null` — розбивки в параметрах немає."""
    holdout_to_ms: int | None
    """Кінець hold-out (не включно). `null` — розбивки в параметрах немає."""
    target: dict[str, Any] | None
    """Параметри таргета зі збережених параметрів. `null` — поля немає."""
    trial_count: int
    """Скільки спроб записано в цьому експерименті."""
    journal_n_at_opening: int | None
    """N журналу на момент відкриття hold-out. `null` — цей експеримент hold-out не відкривав."""
    dsr: DecimalStr | None
    """DSR зі знімка відкриття. `null` — ще не рахувалось."""
    pbo: DecimalStr | None
    """PBO зі знімка відкриття. `null` — ще не рахувалось."""
    created_at_ms: int
    """Час створення експерименту, мс UTC."""


class ExperimentPage(ApiModel):
    items: list[ExperimentOut]
    """Експерименти сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


class FoldOut(ApiModel):
    fold_index: int
    """Номер фолду walk-forward."""
    test_start_ms: int
    """Початок тесту фолду, мс UTC."""
    test_end_ms: int
    """Кінець тесту фолду (не включно), мс UTC."""
    trading: dict[str, Any] | None
    """Метрики торгового символу. `null` — у записі їх немає."""
    all_symbols: dict[str, Any] | None
    """Суми по всіх символах фолду. `null` — у записі їх немає."""
    symbols: list[dict[str, Any]]
    """Метрики кожного символу фолду: `symbol` і `metrics`."""
    unfiltered: dict[str, Any] | None
    """Правило без ML-фільтра на всіх його сигналах. `null` — порівняння в спробі немає."""
    scored_unfiltered: dict[str, Any] | None
    """Те саме правило лише на сигналах, які модель оцінила. `null` — порівняння немає."""


class TrialOut(ApiModel):
    id: int
    """Ідентифікатор спроби."""
    trial_no: int
    """Номер спроби в експерименті, з 1."""
    state: str
    """`COMPLETE` / `PRUNED` / `FAILED`."""
    created_at_ms: int
    """Час запису спроби, мс UTC."""
    line_trial_no: int | None
    """Номер спроби на лінії на момент запису. `null` — у метриках його немає."""
    holdout_opened: bool | None
    """Чи був hold-out уже відкритий, коли спробу записали. `null` — прапорця немає."""
    invalidated: bool
    """`true` — людина позначила спробу недійсною. У N вона лишається."""
    folds: list[FoldOut]
    """Фолди, які спроба встигла записати. Порожньо — фолдів у метриках немає."""


class TrialPage(ApiModel):
    items: list[TrialOut]
    """Спроби сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


def _not_found() -> ApiError:
    return ApiError(404, ErrorCode.EXPERIMENT_NOT_FOUND, "Експерименту немає")


def _kept(value: object) -> bool:
    return value is None or type(value) in (str, int, float)


def _scope(node: object) -> dict[str, Any] | None:
    """Поля метрик зі збереженого звіту. Немає звіту — `None`, без підстановки нулів."""
    if not isinstance(node, dict):
        return None
    metrics = node.get("metrics")
    source = metrics if isinstance(metrics, dict) else node
    if not isinstance(source, dict):
        return None
    picked = {key: source[key] for key in _METRIC_KEYS if key in source and _kept(source[key])}
    return picked or None


def _symbols(node: object) -> list[dict[str, Any]]:
    if not isinstance(node, dict) or not isinstance(node.get("per_symbol"), list):
        return []
    rows: list[dict[str, Any]] = []
    for report in node["per_symbol"]:
        if not isinstance(report, dict) or type(report.get("symbol")) is not str:
            continue
        metrics = _scope(report)
        if metrics is None:
            continue
        rows.append({"symbol": report["symbol"], "metrics": metrics})
    return rows


def _folds(metrics: object) -> list[FoldOut]:
    if not isinstance(metrics, dict) or not isinstance(metrics.get("folds"), list):
        return []
    folds: list[FoldOut] = []
    for item in metrics["folds"]:
        if not isinstance(item, dict):
            continue
        index, start, end = item.get("fold_index"), item.get("test_start_ms"), item.get("test_end_ms")
        if type(index) is not int or type(start) is not int or type(end) is not int:
            continue
        raw_meta = item.get("meta")
        meta = raw_meta if isinstance(raw_meta, dict) else {}
        folds.append(
            FoldOut(
                fold_index=index,
                test_start_ms=start,
                test_end_ms=end,
                trading=_scope(item.get("trading")),
                all_symbols=_scope(item.get("all_symbols")),
                symbols=_symbols(item.get("all_symbols")),
                unfiltered=_scope(meta.get("unfiltered")),
                scored_unfiltered=_scope(meta.get("scored_unfiltered")),
            )
        )
    return folds


def _int_metric(metrics: object, key: str) -> int | None:
    if not isinstance(metrics, dict):
        return None
    value = metrics.get(key)
    if type(value) is int and not isinstance(value, bool) and value >= 1:
        return value
    return None


def _opened(metrics: object) -> bool | None:
    if not isinstance(metrics, dict) or "holdout_opened" not in metrics:
        return None
    value = metrics["holdout_opened"]
    return value if type(value) is bool else None


def _window(params: object) -> tuple[int | None, int | None, dict[str, Any] | None]:
    if not isinstance(params, dict):
        return None, None, None
    validation = params.get("validation")
    start = end = None
    if isinstance(validation, dict):
        raw_start, raw_end = validation.get("holdout_from_ms"), validation.get("holdout_to_ms")
        if type(raw_start) is int and type(raw_end) is int:
            start, end = raw_start, raw_end
    target = params.get("target")
    return start, end, target if isinstance(target, dict) else None


def _experiment_out(row: Experiment, trial_count: int) -> ExperimentOut:
    start, end, target = _window(row.params)
    strategy = row.primary_strategy if isinstance(row.primary_strategy, dict) else {}
    return ExperimentOut(
        id=row.id,
        research_line=row.research_line,
        symbols=list(row.symbols),
        timeframe=row.timeframe,
        label_type=row.label_type,
        primary_strategy=strategy,
        seed=row.seed,
        data_from_ms=row.data_from_ms,
        data_to_ms=row.data_to_ms,
        holdout_from_ms=start,
        holdout_to_ms=end,
        target=target,
        trial_count=trial_count,
        journal_n_at_opening=row.n_trials_line,
        dsr=row.dsr,
        pbo=row.pbo,
        created_at_ms=row.created_at_ms,
    )


def _trial_out(row: ExperimentTrial, *, invalidated: bool) -> TrialOut:
    return TrialOut(
        id=row.id,
        trial_no=row.trial_no,
        state=row.state,
        created_at_ms=row.created_at_ms,
        line_trial_no=_int_metric(row.metrics, "line_trial_no"),
        holdout_opened=_opened(row.metrics),
        invalidated=invalidated,
        folds=_folds(row.metrics),
    )


@router.get(
    "/journal",
    response_model=JournalOut,
    summary="Журнал експериментів",
    responses=_READ_ERRORS,
    description="Кількість спроб (N для DSR) і відкриття hold-out. Hold-out цим викликом не відкривається.",
)
async def journal(request: Request) -> JournalOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        trial_count = int(await session.scalar(select(func.count()).select_from(ExperimentTrial)) or 0)
        line_rows = (
            await session.execute(
                select(Experiment.research_line, func.count(ExperimentTrial.id))
                .join(ExperimentTrial, ExperimentTrial.experiment_id == Experiment.id)
                .group_by(Experiment.research_line)
                .order_by(Experiment.research_line)
            )
        ).all()
        opening_rows = (
            await session.execute(
                select(
                    HoldoutOpening.holdout_from_ms,
                    HoldoutOpening.holdout_to_ms,
                    func.count(HoldoutOpening.id),
                )
                .group_by(HoldoutOpening.holdout_from_ms, HoldoutOpening.holdout_to_ms)
                .order_by(HoldoutOpening.holdout_from_ms)
            )
        ).all()
    return JournalOut(
        trial_count=trial_count,
        lines=[LineTrials(research_line=str(line), trials=int(count)) for line, count in line_rows],
        openings=[
            HoldoutSegment(
                holdout_from_ms=int(start),
                holdout_to_ms=int(end),
                openings=int(count),
                limit=HOLDOUT_OPENING_LIMIT,
            )
            for start, end, count in opening_rows
        ],
    )


@router.get(
    "/experiments",
    response_model=ExperimentPage,
    summary="Список експериментів",
    responses=_READ_ERRORS,
    description="Нові першими. DSR і PBO — знімок відкриття hold-out, не перерахунок.",
)
async def list_experiments(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    research_line: SymbolFilter = None,
    label_type: Annotated[str | None, Query(pattern=one_of(LABEL_TYPES), description="Лише цей тип міток")] = None,
) -> ExperimentPage:
    sessions = db_sessions(request)
    stmt = select(Experiment)
    if research_line is not None:
        stmt = stmt.where(Experiment.research_line == research_line)
    if label_type is not None:
        stmt = stmt.where(Experiment.label_type == label_type)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=Experiment.created_at_ms, id_col=Experiment.id, limit=limit, cursor=cursor
        )
        counts = await _trial_counts(session, [row.id for row in rows])
    return ExperimentPage(
        items=[_experiment_out(row, counts.get(row.id, 0)) for row in rows],
        next_cursor=next_cursor,
    )


@router.get(
    "/experiments/{experiment_id}/trials",
    response_model=TrialPage,
    summary="Спроби експерименту",
    responses={
        **_READ_ERRORS,
        404: {"model": ErrorResponse, "description": "Експерименту немає (EXPERIMENT_NOT_FOUND)"},
    },
    description=(
        "Нові першими. Кожен фолд віддає метрики торгового символу, суму по всіх символах і, для meta, "
        "правило без фільтра. Ряди угод не віддаються."
    ),
)
async def list_trials(
    experiment_id: ExperimentIdPath,
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
) -> TrialPage:
    sessions = db_sessions(request)
    stmt = (
        select(ExperimentTrial)
        .where(ExperimentTrial.experiment_id == experiment_id)
        .options(
            defer(ExperimentTrial.oos_results),
            defer(ExperimentTrial.oos_entry_ms),
            defer(ExperimentTrial.params),
        )
    )
    async with sessions() as session:
        if await session.get(Experiment, experiment_id) is None:
            raise _not_found()
        rows, next_cursor = await fetch_page(
            session,
            stmt,
            time_col=ExperimentTrial.created_at_ms,
            id_col=ExperimentTrial.id,
            limit=limit,
            cursor=cursor,
        )
        marked = await _invalidated(session, [row.id for row in rows])
    return TrialPage(
        items=[_trial_out(row, invalidated=row.id in marked) for row in rows],
        next_cursor=next_cursor,
    )


async def _trial_counts(session: AsyncSession, ids: list[str]) -> dict[str, int]:
    if not ids:
        return {}
    rows = (
        await session.execute(
            select(ExperimentTrial.experiment_id, func.count(ExperimentTrial.id))
            .where(ExperimentTrial.experiment_id.in_(ids))
            .group_by(ExperimentTrial.experiment_id)
        )
    ).all()
    return {str(experiment_id): int(count) for experiment_id, count in rows}


async def _invalidated(session: AsyncSession, ids: list[int]) -> set[int]:
    if not ids:
        return set()
    rows = (await session.scalars(select(TrialInvalidation.trial_id).where(TrialInvalidation.trial_id.in_(ids)))).all()
    return {int(item) for item in rows}
