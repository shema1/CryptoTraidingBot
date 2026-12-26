"""Група `/models` (ТЗ §5.4, §16, T6.1 3/4, T6.2 2/4): список, метрики, approve і позначка спроби.

Файл групи названо `ml_models`, бо `app/api/models.py` — таблиці API (`audit_log`, ключі ідемпотентності).
Джерело істини для статусу — БД (`models`); метрики, правило входу й рецепт — з `models.metadata_json`
(копія `model_metadata.json`, ТЗ §5.4). Шляху до файлу артефакту, хешів і `confirmed_audit_id` відповіді не містять.
`APPROVED` ставить лише людина: `POST /models/{version}/approve` після `confirm_action` (`model.approve`, фраза
`APPROVE MODEL <версія>`), і лише з `CANDIDATE` (`approve_model`). Позначка спроби недійсною —
`POST /models/trials/{id}/invalidate` (`trial.invalidate`, фраза з причиною, `invalidate_trial`, рішення 0015).
Модель позначеної спроби не затверджується, а вже допущена нових входів не відкриває (рішення 0077): відповідь на
позначку називає зупинені моделі та їхніх ботів, подія `model_trial_invalidated` (CRITICAL) несе це в Telegram.
Числа в `metrics` / `live_corridor` — статистика дослідження (JSON як у метаданих), а не гроші чи кількості
торгового шару.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Path, Query, Request
from pydantic import ConfigDict, Field, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    PageCursor,
    PageLimit,
    SymbolFilter,
    fetch_page,
    one_of,
)
from app.api.confirm import (
    Confirmation,
    approve_model_phrase,
    confirm_action,
    confirmation_headers,
    invalidate_trial_phrase,
)
from app.api.context import db_sessions, require_instance_lock
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.models import AUDIT_ACTION_MODEL_APPROVE, AUDIT_ACTION_TRIAL_INVALIDATE
from app.core.logging import get_logger
from app.ml.artifacts import (
    ArtifactError,
    ModelNotTradable,
    ModelTrialInvalidated,
    approve_model,
    models_stopped_by,
    require_approvable,
)
from app.ml.models import (
    LABEL_TYPES,
    MODEL_STATUSES,
    ExperimentTrial,
    ModelArtifact,
    TrialInvalidation,
    is_mechanical,
)
from app.ml.validation import ResearchLineBusy, invalidate_trial
from app.trading.models import Bot

_log = get_logger("app.api")

router = APIRouter(prefix="/models", tags=["models"])

ModelVersion = Annotated[str, Path(min_length=1, max_length=200, description="Версія моделі (`model_version`)")]
TrialIdPath = Annotated[
    int, Path(ge=1, le=2**63 - 1, description="Ідентифікатор спроби журналу (`experiment_trials.id`)")
]
ConfirmationHeaders = Annotated[Confirmation, Depends(confirmation_headers)]
# Причина входить у фразу підтвердження (межа заголовка — 1024); 400 лишає запас на префікс і id.
MAX_INVALIDATION_REASON_LEN = 400

_CONFIRM_ERRORS: dict[int | str, dict[str, Any]] = {
    403: {
        "model": ErrorResponse,
        "description": (
            "Немає заголовків — CONFIRMATION_REQUIRED (`details.phrase`); токен чи фраза не збіглися або "
            "підтвердження не підходить до дії — CONFIRMATION_INVALID"
        ),
    },
    429: {
        "model": ErrorResponse,
        "description": "CONFIRMATION_LOCKED: підтвердження заблоковані після невдалих токенів поспіль",
    },
    503: {
        "model": ErrorResponse,
        "description": (
            "БД не підключено (DATABASE_UNAVAILABLE), процес втратив lock (INSTANCE_LOCK_LOST, лише approve) "
            "або CONFIRM_TOKEN не задано (CONFIRMATION_UNAVAILABLE)"
        ),
    },
}


class ModelOut(ApiModel):
    model_version: str
    """Версія моделі (ключ артефакту)."""
    algorithm: str
    """Алгоритм моделі (зараз `lightgbm`)."""
    label_type: str
    """`meta` / `direct` / `rule_only` (ТЗ §5.1)."""
    trade_symbol: str
    """Символ, яким торгує модель."""
    timeframe: str
    """Таймфрейм сигналів моделі."""
    status: str
    """`TRAINED` / `CANDIDATE` / `APPROVED` / `RETIRED` (ТЗ §5А.10) або `MECHANICAL`. Live — лише `APPROVED`."""
    mechanical: bool
    """`true` — механічний артефакт для перевірки механіки бота: лише Demo/Testnet, без допуску й коридору (ТЗ §13)."""
    experiment_id: str | None
    """Експеримент дослідницького циклу, з якого модель; `null` — поза ним."""
    validated_by: str | None
    """Модель допуску, що пройшла hold-out за тим самим рецептом (ТЗ §5.4.1)."""
    git_commit: str
    """Коміт коду, яким навчено модель."""
    git_dirty: bool
    """`true` — навчено з незакоміченого коду: така модель не може бути `CANDIDATE`/`APPROVED`."""
    created_at_ms: int
    """Час створення моделі, мс UTC."""
    status_changed_at_ms: int
    """Час останньої зміни статусу, мс UTC."""
    metrics: dict[str, Any] | None
    """`metrics` з метаданих: `holdout_net_pf`, `trades`, `dsr`, `pbo` тощо; `null` — метрик немає."""


class ModelCard(ModelOut):
    live_corridor: dict[str, Any] | None
    """Коридор очікуваних результатів live (ТЗ §5.7); `null` до `CANDIDATE` і завжди для механічного артефакту."""
    decision_rule: dict[str, Any] | None
    """Пороги входу, таргет, витрати, правило — з метаданих; `null`, якщо поля немає."""
    target_params: dict[str, Any] | None
    """Параметри таргета (бар'єри, горизонт) з метаданих; `null`, якщо поля немає."""
    cost_model: dict[str, Any] | None
    """Модель витрат (комісії, проковзування, funding), за якою навчено й оцінено модель."""
    primary_strategy: dict[str, Any] | None
    """Первинне правило входу, яке мета-модель фільтрує (ТЗ §5.1); `null` — поле відсутнє."""
    n_trials_total: int | None
    """Скільки спроб записано в журнал до відкриття hold-out (основа DSR/PBO); `null` — ще не рахувалось."""


class ModelPage(ApiModel):
    items: list[ModelOut]
    """Моделі сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


def _dict(metadata: dict[str, Any], key: str) -> dict[str, Any] | None:
    value = metadata.get(key)
    return value if isinstance(value, dict) else None


def _out(row: ModelArtifact) -> dict[str, Any]:
    metadata = row.metadata_json
    return {
        "model_version": row.model_version,
        "algorithm": row.algorithm,
        "label_type": row.label_type,
        "trade_symbol": row.trade_symbol,
        "timeframe": row.timeframe,
        "status": row.status,
        "mechanical": is_mechanical(metadata),
        "experiment_id": row.experiment_id,
        "validated_by": row.validated_by,
        "git_commit": row.git_commit,
        "git_dirty": row.git_dirty,
        "created_at_ms": row.created_at_ms,
        "status_changed_at_ms": row.status_changed_at_ms,
        "metrics": _dict(metadata, "metrics"),
    }


@router.get(
    "",
    response_model=ModelPage,
    summary="Список моделей",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_models(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    status: Annotated[
        str | None, Query(pattern=one_of(MODEL_STATUSES), description="Лише моделі в цьому статусі")
    ] = None,
    trade_symbol: SymbolFilter = None,
    label_type: Annotated[
        str | None, Query(pattern=one_of(LABEL_TYPES), description="Лише цей тип міток (ТЗ §5.1)")
    ] = None,
) -> ModelPage:
    sessions = db_sessions(request)
    stmt = select(ModelArtifact)
    if status is not None:
        stmt = stmt.where(ModelArtifact.status == status)
    if trade_symbol is not None:
        stmt = stmt.where(ModelArtifact.trade_symbol == trade_symbol)
    if label_type is not None:
        stmt = stmt.where(ModelArtifact.label_type == label_type)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session,
            stmt,
            time_col=ModelArtifact.created_at_ms,
            id_col=ModelArtifact.model_version,
            limit=limit,
            cursor=cursor,
        )
    return ModelPage(items=[ModelOut(**_out(row)) for row in rows], next_cursor=next_cursor)


@router.get(
    "/{model_version}",
    response_model=ModelCard,
    summary="Картка моделі з метриками",
    responses={
        404: {"model": ErrorResponse, "description": "Моделі немає (MODEL_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
)
async def get_model(model_version: ModelVersion, request: Request) -> ModelCard:
    sessions = db_sessions(request)
    async with sessions() as session:
        row = await session.get(ModelArtifact, model_version)
    if row is None:
        raise ApiError(404, ErrorCode.MODEL_NOT_FOUND, "Моделі немає")
    metadata = row.metadata_json
    n_trials = metadata.get("n_trials_total")
    return ModelCard(
        **_out(row),
        live_corridor=row.live_corridor,
        decision_rule=_dict(metadata, "decision_rule"),
        target_params=_dict(metadata, "target_params"),
        cost_model=_dict(metadata, "cost_model"),
        primary_strategy=_dict(metadata, "primary_strategy"),
        n_trials_total=n_trials if type(n_trials) is int else None,
    )


class TrialInvalidateIn(ApiModel):
    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    reason: str = Field(min_length=1, max_length=MAX_INVALIDATION_REASON_LEN)
    """Чому спроба недійсна: витік або помилка конвеєра. Та сама причина входить у фразу підтвердження."""

    @field_validator("reason")
    @classmethod
    def _normalize_reason(cls, value: str) -> str:
        normalized = " ".join(value.split())
        if not normalized:
            raise ValueError("причина порожня")
        return normalized


class StoppedBot(ApiModel):
    id: uuid.UUID
    """Ідентифікатор бота."""
    mode: str
    """Режим бота: `demo` / `testnet` / `live`."""
    symbol: str
    """Символ бота."""
    status: str
    """Статус бота в мить позначки. Позначка його не змінює: відмовляє кожен новий вхід."""
    model_version: str
    """Поточна модель бота — одна зі `stopped_models`."""


class TrialInvalidated(ApiModel):
    trial_id: int
    """Спроба, яку позначено."""
    invalidation_id: int
    """Ідентифікатор позначки (`trial_invalidations.id`)."""
    reason: str
    """Причина, яку підтвердила людина."""
    stopped_models: list[str] | None
    """Моделі `CANDIDATE` і `APPROVED` цієї спроби: нових входів не відкривають. `null` — не вдалося з'ясувати."""
    stopped_bots: list[StoppedBot] | None
    """Незупинені боти цих моделей; захист і закриття позицій діють. `null` — не вдалося з'ясувати."""


def _line_busy(command: str) -> ApiError:
    """Lock лінії тримає дослідження. Доменна дія не записана; підтвердження в `audit_log` лишилось невикористаним."""
    return ApiError(
        409,
        ErrorCode.COMMAND_REFUSED,
        "Іде дослідження цієї лінії, дію не виконано: поставте ботів цієї моделі на паузу й повторіть пізніше",
        details={"command": command, "reason": "research_running"},
    )


def _approve_refused(exc: ArtifactError) -> ApiError:
    text = str(exc)
    if isinstance(exc, ModelTrialInvalidated):
        reason, message = (exc.reason, "Спробу цієї моделі позначено недійсною: модель не затверджується")
    elif isinstance(exc, ModelNotTradable):
        reason, message = (
            "validation_link_broken",
            "Не вдалося простежити модель до її спроби й відкриття hold-out: затвердження відхилено",
        )
    elif "старіше" in text:
        reason, message = (
            "approval_not_after_candidate",
            "Затвердження відхилено: підтвердження має бути після переходу моделі в CANDIDATE",
        )
    elif "коридор" in text:
        reason, message = ("corridor_mismatch", "Коридор моделі розійшовся: затвердження відхилено")
    elif "model.approve" in text:
        return ApiError(
            403,
            ErrorCode.CONFIRMATION_INVALID,
            "Підтвердження не підходить до цієї дії; підтвердіть її ще раз",
            details={"command": "model_approve", "reason": "confirmation_rejected"},
        )
    elif "direct" in text:
        reason, message = ("direct_not_approvable", "Модель direct не затверджується")
    else:
        reason, message = ("model_not_candidate", "Затвердити можна лише модель у статусі CANDIDATE")
    return ApiError(409, ErrorCode.COMMAND_REFUSED, message, details={"command": "model_approve", "reason": reason})


def _not_approvable(row: ModelArtifact) -> ApiError | None:
    """Відмова, видна з рядка моделі, — до діалогу підтвердження (нічого не записуємо)."""
    if row.label_type == "direct":
        return _approve_refused(ArtifactError("direct не стає APPROVED"))
    if row.status != "CANDIDATE":
        return _approve_refused(ArtifactError("APPROVED ставиться лише з CANDIDATE"))
    return None


@router.post(
    "/{model_version}/approve",
    response_model=ModelCard,
    summary="Затвердити модель (CANDIDATE → APPROVED)",
    responses={
        **_CONFIRM_ERRORS,
        404: {"model": ErrorResponse, "description": "Моделі немає (MODEL_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": (
                "COMMAND_REFUSED: не CANDIDATE (`model_not_candidate`), direct (`direct_not_approvable`), "
                "спробу моделі позначено недійсною (`trial_invalidated`), зв'язок моделі з допуском не простежити "
                "(`validation_link_broken`), коридор розійшовся (`corridor_mismatch`), підтвердження старіше за "
                "CANDIDATE (`approval_not_after_candidate`) або на лінії йде дослідження (`research_running`: "
                "повторити пізніше з новим підтвердженням)"
            ),
        },
    },
    description=(
        "Лише з `CANDIDATE` і лише з підтвердженням людини в тому самому запиті (будь-який режим, бо `APPROVED` "
        "відкриває Live): `X-Confirm-Token` і `X-Confirm-Phrase` = `APPROVE MODEL <model_version>`. "
        "Умова 7 днів Testnet — на людині, що підтверджує (ТЗ §5.3). `direct` не затверджується."
    ),
)
async def approve(model_version: ModelVersion, request: Request, confirmation: ConfirmationHeaders) -> ModelCard:
    sessions = db_sessions(request)
    async with sessions() as session:
        row = await session.get(ModelArtifact, model_version)
    if row is None:
        raise ApiError(404, ErrorCode.MODEL_NOT_FOUND, "Моделі немає")
    refused = _not_approvable(row)
    if refused is not None:
        raise refused
    try:
        async with sessions() as session:
            await require_approvable(session, model_version=model_version)
    except ArtifactError as exc:
        raise _approve_refused(exc) from exc
    # Затвердження відкриває моделі шлях у Live: процес, що втратив lock, його не ставить.
    require_instance_lock(request)
    audit_id = await confirm_action(
        request,
        sessions,
        confirmation,
        action=AUDIT_ACTION_MODEL_APPROVE,
        phrase=approve_model_phrase(model_version),
        account_id=None,
        target=model_version,
    )
    try:
        async with sessions() as session, session.begin():
            await approve_model(session, model_version=model_version, confirmed_audit_id=audit_id)
    except ArtifactError as exc:
        raise _approve_refused(exc) from exc
    except ResearchLineBusy as exc:
        raise _line_busy("model_approve") from exc
    _log.info("api_model_approved", model_version=model_version, audit_id=audit_id)
    return await get_model(model_version, request)


@router.post(
    "/trials/{trial_id}/invalidate",
    response_model=TrialInvalidated,
    summary="Позначити спробу журналу недійсною",
    responses={
        **_CONFIRM_ERRORS,
        404: {"model": ErrorResponse, "description": "Спроби немає (TRIAL_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": (
                "COMMAND_REFUSED: спробу вже позначено (`already_invalidated`) або на лінії йде дослідження "
                "(`research_running`: позначки немає; поставте ботів моделі на паузу й повторіть пізніше з новим "
                "підтвердженням)"
            ),
        },
    },
    description=(
        "Назавжди виключає спробу з PBO і з кандидатів (у N для DSR вона лишається). Модель цієї спроби не отримує "
        "допуску, `CANDIDATE` і `APPROVED`, а вже допущена нових входів не відкриває в жодному режимі; захист і "
        "закриття позицій діють (рішення 0077). Зняти позначку не можна. Лише з підтвердженням людини: "
        "`X-Confirm-Token` і `X-Confirm-Phrase` = `INVALIDATE TRIAL <id> <причина>` — причина та сама, що в тілі. "
        "Лише для витоку чи помилки конвеєра (рішення 0015)."
    ),
)
async def invalidate(
    trial_id: TrialIdPath, body: TrialInvalidateIn, request: Request, confirmation: ConfirmationHeaders
) -> TrialInvalidated:
    sessions = db_sessions(request)
    async with sessions() as session:
        trial = await session.get(ExperimentTrial, trial_id)
        if trial is None:
            raise ApiError(404, ErrorCode.TRIAL_NOT_FOUND, "Спроби немає в журналі")
        marked = await session.scalar(select(TrialInvalidation.id).where(TrialInvalidation.trial_id == trial_id))
    if marked is not None:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Спробу вже позначено недійсною",
            details={"command": "trial_invalidate", "reason": "already_invalidated"},
        )
    phrase = invalidate_trial_phrase(trial_id, body.reason)
    audit_id = await confirm_action(
        request,
        sessions,
        confirmation,
        action=AUDIT_ACTION_TRIAL_INVALIDATE,
        phrase=phrase,
        account_id=None,
        target=str(trial_id),
        payload={"reason": body.reason},
    )
    try:
        async with sessions() as session, session.begin():
            invalidation_id = await invalidate_trial(session, trial_id=trial_id, audit_id=audit_id, reason=body.reason)
    except ValueError as exc:
        raise _invalidate_refused(exc) from exc
    except ResearchLineBusy as exc:
        raise _line_busy("trial_invalidate") from exc
    _log.info("api_trial_invalidated", trial_id=trial_id, invalidation_id=invalidation_id, audit_id=audit_id)
    models, bots = await _stopped_by(sessions, trial_id)
    return TrialInvalidated(
        trial_id=trial_id,
        invalidation_id=invalidation_id,
        reason=body.reason,
        stopped_models=models,
        stopped_bots=bots,
    )


async def _stopped_by(
    sessions: async_sessionmaker[AsyncSession], trial_id: int
) -> tuple[list[str] | None, list[StoppedBot] | None]:
    """Кого зупинила вже закоммічена позначка: моделі та їхні незупинені боти. Зупинені є — CRITICAL.

    Збій тут позначки не скасовує: `None` у відповіді й той самий CRITICAL — людина перевіряє ботів сама.
    """
    models: list[str] | None = None
    bots: list[StoppedBot] | None = None
    try:
        async with sessions() as session:
            stopped = await models_stopped_by(session, trial_id=trial_id)
            rows = await session.execute(
                select(Bot.id, Bot.mode, Bot.symbol, Bot.status, Bot.model_version)
                .where(Bot.model_version.in_(stopped), Bot.status != "STOPPED")
                .order_by(Bot.mode, Bot.symbol, Bot.id)
            )
            bots = [StoppedBot.model_validate(dict(row)) for row in rows.mappings()]
            models = list(stopped)
    except Exception as exc:  # noqa: BLE001 — позначка вже в БД; невідомо, кого вона зупинила, — CRITICAL нижче
        _log.warning("api_trial_invalidated_impact_failed", trial_id=trial_id, error_type=type(exc).__name__)
    if models is None or bots is None:
        _log.critical(
            "model_trial_invalidated",
            trial_id=trial_id,
            hint="спробу позначено, але зупинених моделей і ботів не з'ясовано: перевірте моделі ботів у вебі",
        )
        return None, None
    if models:
        _log.critical(
            "model_trial_invalidated",
            trial_id=trial_id,
            models=models,
            bots=[f"{bot.mode} {bot.symbol} {bot.status} {bot.id}" for bot in bots],
            hint="нових входів ці моделі не відкривають, захист і закриття діють; призначте ботам іншу модель",
        )
    return models, bots


def _invalidate_refused(exc: ValueError) -> ApiError:
    text = str(exc)
    if text == "спроби немає в журналі":
        return ApiError(404, ErrorCode.TRIAL_NOT_FOUND, "Спроби немає в журналі")
    if text == "спробу вже позначено недійсною":
        return ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Спробу вже позначено недійсною",
            details={"command": "trial_invalidate", "reason": "already_invalidated"},
        )
    if "audit_log" in text:
        return ApiError(
            403,
            ErrorCode.CONFIRMATION_INVALID,
            "Підтвердження не підходить до цієї дії; підтвердіть її ще раз",
            details={"command": "trial_invalidate", "reason": "confirmation_rejected"},
        )
    return ApiError(
        409,
        ErrorCode.COMMAND_REFUSED,
        "Позначку спроби відхилено",
        details={"command": "trial_invalidate", "reason": "invalidate_refused"},
    )


class SlippageReport(ApiModel):
    model_version: str
    """Модель, для якої зібрано звіт."""
    calibration_modes: list[str]
    """Режими, з яких рахується рекомендація (Demo і Live)."""
    max_delay_ms: int
    """Пізніший за це вхід або time-stop у рекомендацію не входить, мс."""
    min_rows: int
    """Менше вчасних рядків — рекомендація ноги не змінюється."""
    malformed_rows: int
    """Рядки, які не вдалося прочитати."""
    current_cost_model: dict[str, Any]
    """Модель витрат, з якою навчено цю модель."""
    recommended_cost_model: dict[str, Any]
    """Рекомендація для наступного навчання. Затверджену модель не змінює."""
    legs: list[dict[str, Any]]
    """Ноги Demo і Live: статистика і статус рекомендації."""
    by_mode: dict[str, list[dict[str, Any]]]
    """Та сама статистика окремо по режимах, включно з Testnet без рекомендації."""


@router.get(
    "/{model_version}/slippage",
    response_model=SlippageReport,
    summary="Звіт калібрування slippage",
    responses={
        404: {"model": ErrorResponse, "description": "Моделі немає (MODEL_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": "COMMAND_REFUSED: модель витрат не читається (`calibration_unreadable`)",
        },
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "Лише читання `decision_log`. Рекомендація — для наступного навчання і лише з Demo та Live. "
        "Testnet показано окремо і в рекомендацію не входить. `cost_model` моделі не змінюється."
    ),
)
async def slippage(model_version: ModelVersion, request: Request) -> SlippageReport:
    from app.ml.slippage_calibration import CalibrationError, calibrate_model

    sessions = db_sessions(request)
    async with sessions() as session:
        try:
            report = await calibrate_model(session, model_version)
        except CalibrationError as exc:
            text = str(exc)
            if text.startswith("моделі ") and text.endswith(" немає"):
                raise ApiError(404, ErrorCode.MODEL_NOT_FOUND, "Моделі немає") from exc
            raise ApiError(
                409,
                ErrorCode.COMMAND_REFUSED,
                "Звіт калібрування не зібрати",
                details={"reason": "calibration_unreadable"},
            ) from exc
    return SlippageReport.model_validate(report.payload())
