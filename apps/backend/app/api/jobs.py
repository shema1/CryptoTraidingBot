"""Група `/jobs` (ТЗ §5.6, §6.4, §16, T6.1 3/4): задачі воркера — список, скасування, ручний перезапуск `FAILED`.

Задачі виконує воркер (`python -m app.jobs.worker`), API лише читає `jobs` і змінює їхній статус доменними функціями
`cancel_job` / `restart_failed_job` (`app/jobs/worker.py`). Ні скасування, ні перезапуск не торкаються торгівлі, тож
підтвердження людини й перевірки lock не потрібні; обидві дії пишуть `audit_log` (`job.cancel`, `job.restart`) у тій
самій транзакції, що й зміна.

Перезапуск — лише `FAILED` і лише не-backfill (`restart_failed_job`): backfill ставить новий рядок наступний прохід
(`POST /data/backfill`). Створення Optuna-задачі з UI — T6.9. Відмову доменної операції видно в `details.reason`
(`job_not_cancelable`, `job_not_failed`, `job_kind_not_restartable`, `job_dedup_active`), статус задачі лишається.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any, Final

from fastapi import APIRouter, Query, Request
from sqlalchemy import select

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    DecimalStr,
    JobIdPath,
    PageCursor,
    PageLimit,
    fetch_page,
    idempotency_key,
    one_of,
)
from app.api.context import context, db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.core.logging import get_logger
from app.jobs.drift import JOB_KIND_DRIFT
from app.jobs.models import JOB_STATUSES, Job
from app.jobs.worker import JobRestartRefused, cancel_job, restart_failed_job

_log = get_logger("app.api")

router = APIRouter(prefix="/jobs", tags=["jobs"])

AUDIT_ACTION_JOB_CANCEL: Final = "job.cancel"
AUDIT_ACTION_JOB_RESTART: Final = "job.restart"
# Той самий формат, що CHECK `kind_format` таблиці `jobs`.
KIND_RE: Final = "^[a-z][a-z0-9_]*$"


class JobOut(ApiModel):
    id: uuid.UUID
    """Ідентифікатор задачі."""
    kind: str
    """Вид задачі: `backfill_candles`, `backfill_derivatives`, `refresh_instruments`, `optuna_meta`, `drift_check`."""
    status: str
    """`QUEUED` / `RUNNING` / `DONE` / `FAILED` / `CANCELED` (ТЗ §5.6)."""
    priority: int
    """Менше значення — раніше в черзі воркера."""
    params: dict[str, Any]
    """Параметри задачі (за видом)."""
    progress: DecimalStr
    """Частка виконаного, від 0 до 1."""
    progress_message: str | None
    """Короткий опис поточного кроку; `null` — немає."""
    result: dict[str, Any] | None
    """Підсумок виконання (за видом); `null` — задача не завершена."""
    error: str | None
    """Код причини (`STALE_HEARTBEAT`, `HANDLER_ERROR`, `BACKFILL_INCOMPLETE`, `CANCELED`, …), без тексту винятку."""
    attempt: int
    """Номер спроби: росте при ручному перезапуску."""
    created_at_ms: int
    """Час постановки в чергу, мс UTC."""
    started_at_ms: int | None
    """Початок виконання, мс UTC; `null` — ще не стартувала."""
    heartbeat_at_ms: int | None
    """Останній сигнал життя воркера, мс UTC; `null` — задача не виконувалась."""
    finished_at_ms: int | None
    """Завершення (`DONE` / `FAILED` / `CANCELED`), мс UTC; `null` — ще триває."""


class JobPage(ApiModel):
    items: list[JobOut]
    """Задачі сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


def _out(job: Job) -> JobOut:
    return JobOut(
        id=job.id,
        kind=job.kind,
        status=job.status,
        priority=job.priority,
        params=job.params,
        progress=job.progress,
        progress_message=job.progress_message,
        result=job.result,
        error=job.error,
        attempt=job.attempt,
        created_at_ms=job.created_at_ms,
        started_at_ms=job.started_at_ms,
        heartbeat_at_ms=job.heartbeat_at_ms,
        finished_at_ms=job.finished_at_ms,
    )


def _refused(command: str, reason: str, details: dict[str, Any]) -> ApiError:
    return ApiError(
        409,
        ErrorCode.COMMAND_REFUSED,
        f"Команду відхилено: {reason}",
        details={**details, "command": command, "reason": reason},
    )


def _not_found() -> ApiError:
    return ApiError(404, ErrorCode.JOB_NOT_FOUND, "Задачі немає")


_JOB_ERRORS: Final[dict[int | str, dict[str, Any]]] = {
    404: {"model": ErrorResponse, "description": "Задачі немає (JOB_NOT_FOUND)"},
    409: {"model": ErrorResponse, "description": "Команду відхилено (COMMAND_REFUSED, `details.reason`)"},
    503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
}


@router.get(
    "",
    response_model=JobPage,
    summary="Список задач воркера",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_jobs(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    status: Annotated[
        str | None, Query(pattern=one_of(JOB_STATUSES), description="Лише задачі в цьому статусі")
    ] = None,
    kind: Annotated[str | None, Query(pattern=KIND_RE, max_length=64, description="Лише задачі цього виду")] = None,
) -> JobPage:
    sessions = db_sessions(request)
    stmt = select(Job)
    if status is not None:
        stmt = stmt.where(Job.status == status)
    if kind is not None:
        stmt = stmt.where(Job.kind == kind)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=Job.created_at_ms, id_col=Job.id, limit=limit, cursor=cursor
        )
    return JobPage(items=[_out(row) for row in rows], next_cursor=next_cursor)


@router.get(
    "/{job_id}",
    response_model=JobOut,
    summary="Картка задачі",
    responses={k: v for k, v in _JOB_ERRORS.items() if k != 409},
)
async def get_job(job_id: JobIdPath, request: Request) -> JobOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        job = await session.get(Job, job_id)
    if job is None:
        raise _not_found()
    return _out(job)


@router.post(
    "/{job_id}/cancel",
    response_model=JobOut,
    summary="Скасувати задачу",
    responses=_JOB_ERRORS,
    description=(
        "`QUEUED` чи `RUNNING` → `CANCELED`. Воркер бачить зміну за ≤ 5 с і знімає обробник; перервана спроба Optuna "
        "в журнал не пишеться. Завершену задачу скасувати не можна (`job_not_cancelable`). "
        "`drift_check` скасувати не можна (`drift_check_not_cancelable`): інакше добова перевірка губиться, "
        "а `dedup_key` доби не дає поставити нову."
    ),
)
async def cancel(job_id: JobIdPath, request: Request) -> JobOut:
    sessions = db_sessions(request)
    async with sessions() as session, session.begin():
        job = await session.scalar(select(Job).where(Job.id == job_id).with_for_update())
        if job is None:
            raise _not_found()
        previous = job.status
        if job.kind == JOB_KIND_DRIFT:
            raise _refused("cancel_job", "drift_check_not_cancelable", {"kind": job.kind, "status": previous})
        if not await cancel_job(session, job_id):
            raise _refused("cancel_job", "job_not_cancelable", {"status": previous})
        await session.refresh(job)
        await context(request).audit.write(
            session,
            action=AUDIT_ACTION_JOB_CANCEL,
            target=str(job_id),
            idempotency_key=idempotency_key(request),
            result={"kind": job.kind, "previous_status": previous},
        )
        out = _out(job)
    _log.info("api_job_canceled", job_id=str(job_id), kind=out.kind, previous_status=previous)
    return out


@router.post(
    "/{job_id}/restart",
    response_model=JobOut,
    summary="Перезапустити задачу `FAILED`",
    responses=_JOB_ERRORS,
    description=(
        "`FAILED` → `QUEUED` того самого рядка (`attempt` + 1, параметри й `experiment_id` Optuna зберігаються). "
        "Backfill не перезапускається (`job_kind_not_restartable`): його ставить новий запит `POST /data/backfill`. "
        "Якщо тим часом є активна задача з тим самим `dedup_key` — `job_dedup_active`."
    ),
)
async def restart(job_id: JobIdPath, request: Request) -> JobOut:
    sessions = db_sessions(request)
    async with sessions() as session, session.begin():
        try:
            await restart_failed_job(session, job_id)
        except JobRestartRefused as refused:
            if refused.reason == "job_not_found":
                raise _not_found() from refused
            _log.warning("api_job_restart_refused", job_id=str(job_id), reason=refused.reason)
            raise _refused("restart_job", refused.reason, refused.details) from refused
        job = await session.get(Job, job_id)
        if job is None:
            raise RuntimeError("задача зникла усередині транзакції")
        await context(request).audit.write(
            session,
            action=AUDIT_ACTION_JOB_RESTART,
            target=str(job_id),
            idempotency_key=idempotency_key(request),
            result={"kind": job.kind, "attempt": job.attempt},
        )
        out = _out(job)
    _log.info("api_job_restarted", job_id=str(job_id), kind=out.kind, attempt=out.attempt)
    return out
