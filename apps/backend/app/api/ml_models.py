"""Група `/models` (ТЗ §5.4, §16, T6.1 3/4): список моделей і метрики (лише читання).

Файл групи названо `ml_models`, бо `app/api/models.py` — таблиці API (`audit_log`, ключі ідемпотентності).
Джерело істини для статусу — БД (`models`); метрики, правило входу й рецепт — з `models.metadata_json`
(копія `model_metadata.json`, ТЗ §5.4). Шляху до файлу артефакту, хешів і `confirmed_audit_id` відповіді не містять.
**Approve моделі (`APPROVED`) і зміна статусу — T6.2**: тут їх немає, а `APPROVED` ставить лише людина з
підтвердженим `audit_log` `model.approve`. Числа в `metrics` / `live_corridor` — статистика дослідження (JSON як у
метаданих), а не гроші чи кількості торгового шару.
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Path, Query, Request
from pydantic import BaseModel
from sqlalchemy import select

from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    PageCursor,
    PageLimit,
    fetch_page,
    one_of,
)
from app.api.context import db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.core.db import SYMBOL_RE
from app.ml.models import LABEL_TYPES, MODEL_STATUSES, ModelArtifact

router = APIRouter(prefix="/models", tags=["models"])

ModelVersion = Annotated[str, Path(min_length=1, max_length=200, description="Версія моделі (`model_version`)")]


class ModelOut(BaseModel):
    model_version: str
    algorithm: str
    # `meta` / `direct` / `rule_only` (ТЗ §5.1).
    label_type: str
    trade_symbol: str
    timeframe: str
    # `TRAINED` / `CANDIDATE` / `APPROVED` / `RETIRED` (ТЗ §5А.10). Live — лише `APPROVED`.
    status: str
    experiment_id: str | None
    # Модель допуску, що пройшла hold-out за тим самим рецептом (ТЗ §5.4.1).
    validated_by: str | None
    git_commit: str
    # `true` — навчено з незакоміченого коду: така модель не може бути `CANDIDATE`/`APPROVED`.
    git_dirty: bool
    created_at_ms: int
    status_changed_at_ms: int
    # `metrics` з метаданих: `holdout_net_pf`, `trades`, `dsr`, `pbo` тощо; `null` — метрик немає.
    metrics: dict[str, Any] | None


class ModelCard(ModelOut):
    # Коридор очікуваних результатів live (ТЗ §5.7); `null` до `CANDIDATE`.
    live_corridor: dict[str, Any] | None
    # Пороги входу, таргет, витрати, правило — з метаданих; `null`, якщо поля немає.
    decision_rule: dict[str, Any] | None
    target_params: dict[str, Any] | None
    cost_model: dict[str, Any] | None
    primary_strategy: dict[str, Any] | None
    n_trials_total: int | None


class ModelPage(BaseModel):
    items: list[ModelOut]
    # `null` — це остання сторінка.
    next_cursor: str | None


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
    responses={503: {"model": ErrorResponse, "description": "БД недоступна (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_models(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    status: Annotated[str | None, Query(pattern=one_of(MODEL_STATUSES))] = None,
    trade_symbol: Annotated[str | None, Query(pattern=SYMBOL_RE)] = None,
    label_type: Annotated[str | None, Query(pattern=one_of(LABEL_TYPES))] = None,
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
        503: {"model": ErrorResponse, "description": "БД недоступна (DATABASE_UNAVAILABLE)"},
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
