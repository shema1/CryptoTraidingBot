"""Стан воркера й колектора для UI (T6.18, b3-ui.md Е2, рішення власника 2026-12-15).

**Запис.** Воркер і колектор, щойно взяли свій lock (`app/core/instance_lock.py`), записують у `process_status`
сесію lock (pid сесії PostgreSQL і її `backend_start`), pid процесу ОС, версію коду (`app/core/code_version.py`), а
воркер ще й види задач, які бере з черги. Новий старт перезаписує рядок ролі. Збій запису процес не зупиняє: UI
тоді бачить `UNKNOWN`, а черга йде як завжди.

**Читання** (`load_processes`, лише читання БД, М8). Власника lock видно в `pg_locks` + `pg_stat_activity`, як у
`_HOLDERS_SQL` lock. Стан ролі:

- `NOT_RUNNING` — lock ролі ніхто не тримає (процес не запущено);
- `RUNNING` — lock тримає рівно одна сесія і рядок ролі записала саме вона (`session_pid` і `backend_start_ms`
  збігаються): версія й види — з рядка;
- `UNKNOWN` — lock тримають, але рядка немає (`no_record`: старий код, що не пише запис, або запис не вдався), рядок
  іншої сесії (`stale_record`: попередній запуск), `backend_start` сесії не видно (`holder_not_visible`) або
  власників кілька (`several_holders`). Версія й види тоді невідомі (fail-closed): UI попереджає про будь-який вид.

Поля рядка, що не належить поточному власнику, назовні не віддаються.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal

from sqlalchemy import Text, bindparam, select, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.code_version import CodeVersion
from app.core.instance_lock import COLLECTOR_LOCK_ID, LOCK_NAMESPACE, WORKER_LOCK_ID, parse_client_os_pid
from app.core.logging import get_logger
from app.jobs.models import ProcessStatus

__all__ = [
    "LOCK_IDS",
    "ProcessInfo",
    "ProcessRole",
    "ProcessState",
    "load_processes",
    "queued_unknown_kinds",
    "record_process_start",
]

_log = get_logger(__name__)

ProcessRole = Literal["worker", "collector"]
ProcessState = Literal["RUNNING", "NOT_RUNNING", "UNKNOWN"]
UnknownReason = Literal["no_record", "stale_record", "holder_not_visible", "several_holders"]

LOCK_IDS: Final[Mapping[ProcessRole, int]] = {"worker": WORKER_LOCK_ID, "collector": COLLECTOR_LOCK_ID}
_ROLES: Final[tuple[ProcessRole, ...]] = ("worker", "collector")

# Рядок пише сама сесія lock: `backend_start` береться з `pg_stat_activity` сервера, а не з годинника процесу.
_RECORD_SQL: Final = text(
    """
INSERT INTO process_status
    (role, session_pid, backend_start_ms, os_pid, code_commit, code_dirty, job_kinds, started_at_ms)
SELECT :role, a.pid, (extract(epoch FROM a.backend_start) * 1000)::bigint, :os_pid, :commit, :dirty, :kinds, :now
FROM pg_stat_activity AS a
WHERE a.pid = :session_pid AND a.backend_start IS NOT NULL
ON CONFLICT (role) DO UPDATE SET
    session_pid = EXCLUDED.session_pid,
    backend_start_ms = EXCLUDED.backend_start_ms,
    os_pid = EXCLUDED.os_pid,
    code_commit = EXCLUDED.code_commit,
    code_dirty = EXCLUDED.code_dirty,
    job_kinds = EXCLUDED.job_kinds,
    started_at_ms = EXCLUDED.started_at_ms
RETURNING role
"""
).bindparams(bindparam("kinds", type_=ARRAY(Text)))

_HOLDERS_SQL: Final = text(
    """
SELECT l.objid::bigint AS lock_id,
       l.pid AS session_pid,
       a.application_name,
       (extract(epoch FROM a.backend_start) * 1000)::bigint AS backend_start_ms
FROM pg_locks AS l
LEFT JOIN pg_stat_activity AS a ON a.pid = l.pid
WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 2
  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND l.classid = CAST(:namespace AS bigint)::oid
  AND l.objid IN (CAST(:worker AS bigint)::oid, CAST(:collector AS bigint)::oid)
ORDER BY l.pid
"""
)

_QUEUED_UNKNOWN_SQL: Final = text(
    "SELECT DISTINCT kind FROM jobs WHERE status = 'QUEUED' AND NOT (kind = ANY(:kinds)) ORDER BY kind"
).bindparams(bindparam("kinds", type_=ARRAY(Text)))


@dataclass(frozen=True, slots=True)
class ProcessInfo:
    """Стан однієї ролі. Час — `int` мс UTC. Поля версії й видів — лише для `RUNNING`."""

    role: ProcessRole
    state: ProcessState
    reason: UnknownReason | None
    session_pid: int | None
    os_pid: int | None
    since_ms: int | None
    started_at_ms: int | None
    code_commit: str | None
    code_dirty: bool | None
    job_kinds: tuple[str, ...] | None


async def record_process_start(
    sessions: async_sessionmaker[AsyncSession],
    *,
    role: ProcessRole,
    session_pid: int,
    os_pid: int,
    version: CodeVersion,
    job_kinds: Collection[str] | None = None,
) -> bool:
    """Записати рядок ролі від імені сесії lock `session_pid`. `False` — не записано (лог), процес працює далі."""
    if (role == "worker") != (job_kinds is not None):
        raise ValueError("job_kinds пише лише воркер, і воркер — завжди")
    kinds = None if job_kinds is None else sorted(set(job_kinds))
    try:
        async with sessions() as session, session.begin():
            written = (
                await session.execute(
                    _RECORD_SQL,
                    {
                        "role": role,
                        "session_pid": session_pid,
                        "os_pid": os_pid,
                        "commit": version.commit,
                        "dirty": version.dirty,
                        "kinds": kinds,
                        "now": now_ms(),
                    },
                )
            ).scalar_one_or_none()
    except (OSError, TimeoutError, SQLAlchemyError) as exc:
        _log.error("process_status_write_failed", role=role, error_type=type(exc).__name__)
        return False
    if written is None:
        # Сесії lock уже немає в `pg_stat_activity`: watchdog lock це теж побачить і зупинить процес.
        _log.error("process_status_write_failed", role=role, error_type="session_not_found")
        return False
    _log.info(
        "process_status_recorded",
        role=role,
        session_pid=session_pid,
        code_commit=version.commit,
        code_dirty=version.dirty,
        job_kinds=kinds,
    )
    return True


@dataclass(frozen=True, slots=True)
class _Holder:
    session_pid: int
    os_pid: int | None
    backend_start_ms: int | None


async def load_processes(session: AsyncSession) -> list[ProcessInfo]:
    """Стан воркера й колектора: власник lock кожної ролі, звірений з рядком `process_status`."""
    rows = (
        await session.execute(
            _HOLDERS_SQL, {"namespace": LOCK_NAMESPACE, "worker": WORKER_LOCK_ID, "collector": COLLECTOR_LOCK_ID}
        )
    ).mappings()
    holders: dict[int, list[_Holder]] = {}
    for row in rows:
        application_name = row["application_name"]
        holders.setdefault(int(row["lock_id"]), []).append(
            _Holder(
                session_pid=int(row["session_pid"]),
                os_pid=parse_client_os_pid(application_name if isinstance(application_name, str) else None),
                backend_start_ms=None if row["backend_start_ms"] is None else int(row["backend_start_ms"]),
            )
        )
    records = {record.role: record for record in (await session.execute(select(ProcessStatus))).scalars()}
    return [_state(role, holders.get(LOCK_IDS[role], []), records.get(role)) for role in _ROLES]


async def queued_unknown_kinds(session: AsyncSession, known: Sequence[str]) -> list[str]:
    """Види задач у `QUEUED`, яких воркер не знає: їх він не бере, вони чекатимуть (рішення власника 3)."""
    return list((await session.execute(_QUEUED_UNKNOWN_SQL, {"kinds": list(known)})).scalars())


def _state(role: ProcessRole, holders: Sequence[_Holder], record: ProcessStatus | None) -> ProcessInfo:
    if not holders:
        return _info(role, "NOT_RUNNING", None, None)
    if len(holders) > 1:
        return _info(role, "UNKNOWN", "several_holders", None)
    holder = holders[0]
    if holder.backend_start_ms is None:
        return _info(role, "UNKNOWN", "holder_not_visible", holder)
    if record is None:
        return _info(role, "UNKNOWN", "no_record", holder)
    if record.session_pid != holder.session_pid or record.backend_start_ms != holder.backend_start_ms:
        return _info(role, "UNKNOWN", "stale_record", holder)
    return ProcessInfo(
        role=role,
        state="RUNNING",
        reason=None,
        session_pid=holder.session_pid,
        os_pid=record.os_pid,
        since_ms=holder.backend_start_ms,
        started_at_ms=record.started_at_ms,
        code_commit=record.code_commit,
        code_dirty=record.code_dirty,
        job_kinds=None if record.job_kinds is None else tuple(record.job_kinds),
    )


def _info(role: ProcessRole, state: ProcessState, reason: UnknownReason | None, holder: _Holder | None) -> ProcessInfo:
    return ProcessInfo(
        role=role,
        state=state,
        reason=reason,
        session_pid=None if holder is None else holder.session_pid,
        os_pid=None if holder is None else holder.os_pid,
        since_ms=None if holder is None else holder.backend_start_ms,
        started_at_ms=None,
        code_commit=None,
        code_dirty=None,
        job_kinds=None,
    )
