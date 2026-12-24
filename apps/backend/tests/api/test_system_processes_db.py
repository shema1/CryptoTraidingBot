"""Стан процесів (T6.18 2/3, b3-ui.md Е2): запис на старті, звірка з власником lock, `GET /system/processes`."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import delete, insert
from sqlalchemy.engine import URL
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.core.code_version import UNKNOWN_VERSION, CodeVersion
from app.core.instance_lock import (
    COLLECTOR_APPLICATION_NAME_PREFIX,
    COLLECTOR_LOCK_ID,
    WORKER_APPLICATION_NAME_PREFIX,
    WORKER_LOCK_ID,
    InstanceLock,
)
from app.jobs.models import Job, ProcessStatus
from app.jobs.processes import load_processes, queued_unknown_kinds, record_process_start
from tests.api.dbapi import Api
from tests.api.fakes import FakeLockState
from tests.db.dbutil import owner_begin

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

COMMIT = "a" * 40
VERSION = CodeVersion(commit=COMMIT, dirty=False)
KINDS = ("backfill_candles", "drift_check")


@pytest_asyncio.fixture
async def clean(engine: AsyncEngine) -> AsyncIterator[None]:
    async def wipe() -> None:
        async with owner_begin(engine) as conn:
            await conn.execute(delete(ProcessStatus))
            await conn.execute(delete(Job))

    await wipe()
    yield
    await wipe()


async def _lock(url: URL, role: str) -> InstanceLock:
    lock = (
        InstanceLock(url, lock_id=WORKER_LOCK_ID, application_name_prefix=WORKER_APPLICATION_NAME_PREFIX)
        if role == "worker"
        else InstanceLock(url, lock_id=COLLECTOR_LOCK_ID, application_name_prefix=COLLECTOR_APPLICATION_NAME_PREFIX)
    )
    await lock.acquire(wait_ms=0)
    return lock


async def _states(engine: AsyncEngine) -> dict[str, Any]:
    async with async_sessionmaker(engine)() as session:
        return {info.role: info for info in await load_processes(session)}


@pytest.mark.usefixtures("clean")
async def test_record_is_valid_only_for_the_session_that_holds_the_lock(engine: AsyncEngine, migrated_db: URL) -> None:
    sessions = async_sessionmaker(engine)
    states = await _states(engine)
    assert states["worker"].state == "NOT_RUNNING"
    assert states["collector"].state == "NOT_RUNNING"

    first = await _lock(migrated_db, "worker")
    try:
        # Lock тримає процес, що не записав себе (старий код): версія й види невідомі.
        worker = (await _states(engine))["worker"]
        assert (worker.state, worker.reason, worker.job_kinds) == ("UNKNOWN", "no_record", None)
        assert worker.session_pid == first.session_pid
        assert worker.since_ms is not None

        assert first.session_pid is not None
        assert await record_process_start(
            sessions, role="worker", session_pid=first.session_pid, os_pid=4242, version=VERSION, job_kinds=KINDS
        )
        worker = (await _states(engine))["worker"]
        assert worker.state == "RUNNING"
        assert worker.reason is None
        assert (worker.code_commit, worker.code_dirty, worker.job_kinds) == (COMMIT, False, KINDS)
        assert worker.os_pid == 4242
        assert worker.started_at_ms is not None
    finally:
        await first.release()

    # Процес зупинився: рядок лишився, але lock ніхто не тримає.
    assert (await _states(engine))["worker"].state == "NOT_RUNNING"

    second = await _lock(migrated_db, "worker")
    try:
        # Новий процес не записав себе: старий рядок належить іншій сесії й назовні не віддається.
        worker = (await _states(engine))["worker"]
        assert (worker.state, worker.reason) == ("UNKNOWN", "stale_record")
        assert (worker.code_commit, worker.code_dirty, worker.job_kinds) == (None, None, None)
    finally:
        await second.release()


@pytest.mark.usefixtures("clean")
async def test_collector_records_version_without_job_kinds(engine: AsyncEngine, migrated_db: URL) -> None:
    sessions = async_sessionmaker(engine)
    lock = await _lock(migrated_db, "collector")
    try:
        assert lock.session_pid is not None
        assert await record_process_start(
            sessions, role="collector", session_pid=lock.session_pid, os_pid=7, version=UNKNOWN_VERSION
        )
        collector = (await _states(engine))["collector"]
        assert collector.state == "RUNNING"
        assert (collector.code_commit, collector.code_dirty, collector.job_kinds) == (None, None, None)
        assert (await _states(engine))["worker"].state == "NOT_RUNNING"
    finally:
        await lock.release()


@pytest.mark.usefixtures("clean")
async def test_record_for_a_missing_session_is_not_written(engine: AsyncEngine) -> None:
    sessions = async_sessionmaker(engine)
    assert not await record_process_start(
        sessions, role="collector", session_pid=2_000_000_000, os_pid=7, version=VERSION
    )
    with pytest.raises(ValueError, match="job_kinds"):
        await record_process_start(sessions, role="worker", session_pid=1, os_pid=7, version=VERSION)
    with pytest.raises(ValueError, match="job_kinds"):
        await record_process_start(sessions, role="collector", session_pid=1, os_pid=7, version=VERSION, job_kinds=())


@pytest.mark.usefixtures("clean")
@pytest.mark.parametrize(
    "row",
    [
        {"role": "worker", "job_kinds": None},
        {"role": "collector", "job_kinds": ["drift_check"]},
        {"role": "trading", "job_kinds": None},
        {"role": "collector", "job_kinds": None, "code_dirty": None},
        {"role": "collector", "job_kinds": None, "code_commit": "not-a-hash"},
        {"role": "collector", "job_kinds": None, "session_pid": 0},
    ],
    ids=["worker_without_kinds", "collector_with_kinds", "unknown_role", "half_version", "bad_commit", "zero_pid"],
)
async def test_constraints_reject_inconsistent_rows(engine: AsyncEngine, row: dict[str, Any]) -> None:
    values = {
        "session_pid": 1,
        "backend_start_ms": 1,
        "os_pid": 1,
        "code_commit": COMMIT,
        "code_dirty": False,
        "started_at_ms": 1,
        **row,
    }
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(insert(ProcessStatus).values(**values))


@pytest.mark.usefixtures("clean")
async def test_queued_unknown_kinds_lists_only_queued_kinds_the_worker_lacks(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.execute(insert(Job), [{"kind": "drift_check", "params": {}}, {"kind": "coverage", "params": {}}])
        await conn.execute(insert(Job).values(kind="coverage", params={}))
        await conn.execute(insert(Job).values(kind="zeta", params={}, status="CANCELED", finished_at_ms=1))
    async with async_sessionmaker(engine)() as session:
        assert await queued_unknown_kinds(session, KINDS) == ["coverage"]
        assert await queued_unknown_kinds(session, ()) == ["coverage", "drift_check"]


@pytest.mark.usefixtures("clean")
async def test_endpoint_reports_backend_worker_and_collector(
    api_factory: Any, engine: AsyncEngine, migrated_db: URL
) -> None:
    api: Api = await api_factory()
    body = (await api.get("/system/processes")).json()
    assert [item["role"] for item in body["processes"]] == ["backend", "worker", "collector"]
    backend, worker, collector = body["processes"]
    assert backend["state"] == "RUNNING"
    assert worker["state"] == "NOT_RUNNING"
    assert collector["state"] == "NOT_RUNNING"
    # Воркер не працює: які види він знає — невідомо, тож і «невідомих у черзі» не перевірити.
    assert body["queued_unknown_kinds"] is None

    async with engine.begin() as conn:
        await conn.execute(insert(Job).values(kind="coverage", params={}))
    lock = await _lock(migrated_db, "worker")
    try:
        assert lock.session_pid is not None
        await record_process_start(
            async_sessionmaker(engine),
            role="worker",
            session_pid=lock.session_pid,
            os_pid=99,
            version=VERSION,
            job_kinds=KINDS,
        )
        response = await api.get("/system/processes")
        assert response.status_code == 200, response.text
        body = response.json()
        worker = body["processes"][1]
        assert worker["state"] == "RUNNING"
        assert worker["code_commit"] == COMMIT
        assert worker["code_dirty"] is False
        assert worker["job_kinds"] == list(KINDS)
        assert worker["session_pid"] == lock.session_pid
        assert body["queued_unknown_kinds"] == ["coverage"]
    finally:
        await lock.release()


@pytest.mark.usefixtures("clean")
async def test_backend_without_lock_is_unknown(api_factory: Any) -> None:
    api: Api = await api_factory(lock=FakeLockState(held=False))
    backend = (await api.get("/system/processes")).json()["processes"][0]
    assert (backend["state"], backend["reason"]) == ("UNKNOWN", "lock_not_held")
    assert (backend["code_commit"], backend["code_dirty"]) == (None, None)
