"""Група `/jobs` з БД (T6.1, частина 3, ТЗ §5.6, §6.4, §16): список, скасування, ручний перезапуск `FAILED`."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert, select

from app.core.clock import now_ms
from app.data.backfill import JOB_KIND_BACKFILL
from app.data.derivatives import JOB_KIND_DERIVATIVES
from app.data.order_flow import JOB_KIND_ORDER_FLOW
from app.jobs.drift import JOB_KIND_DRIFT
from app.jobs.models import Job
from app.jobs.worker import JOB_KIND_INSTRUMENTS
from tests.api.dbapi import Api, error_of

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

OPTUNA = "optuna_meta"
# Вид, який вручну перезапускається: не backfill і не пише в журнал спроб (T6.18).
RESTARTABLE = JOB_KIND_INSTRUMENTS


def _kind() -> str:
    # Унікальний `kind` на тест: списки фільтруються за ним (формат `^[a-z][a-z0-9_]*$`).
    return f"api_test_{uuid.uuid4().hex[:10]}"


async def _job(
    api: Api, status: str = "QUEUED", *, kind: str | None = None, dedup_key: str | None = None, **kw: Any
) -> uuid.UUID:
    now = now_ms()
    values: dict[str, Any] = {
        "kind": kind or _kind(),
        "status": status,
        "params": {"symbols": ["BTC/USDT:USDT"]},
        "dedup_key": dedup_key,
    }
    if status == "RUNNING":
        values.update(started_at_ms=now, heartbeat_at_ms=now)
    if status in ("DONE", "FAILED", "CANCELED"):
        values.update(started_at_ms=now, heartbeat_at_ms=now, finished_at_ms=now)
    if status == "FAILED":
        values.update(
            error="HANDLER_ERROR", result={"error_type": "OSError"}, progress=Decimal("0.4"), progress_message="fold 3"
        )
    values.update(kw)
    async with api.engine.begin() as conn:
        return (await conn.execute(insert(Job).values(**values).returning(Job.id))).scalar_one()


async def _row(api: Api, job: uuid.UUID) -> Any:
    async with api.engine.connect() as conn:
        return (await conn.execute(select(Job).where(Job.id == job))).one()


async def test_list_filters_and_card(api_factory: Any) -> None:
    api: Api = await api_factory()
    kind = _kind()
    queued = await _job(api, "QUEUED", kind=kind)
    failed = await _job(api, "FAILED", kind=kind)
    items = (await api.get("/jobs", params={"kind": kind})).json()["items"]
    assert {i["id"] for i in items} == {str(queued), str(failed)}
    only_failed = (await api.get("/jobs", params={"kind": kind, "status": "FAILED"})).json()["items"]
    assert [i["id"] for i in only_failed] == [str(failed)]
    card = (await api.get(f"/jobs/{failed}")).json()
    assert (card["status"], card["kind"], card["error"], card["attempt"]) == ("FAILED", kind, "HANDLER_ERROR", 1)
    assert isinstance(card["progress"], str)
    assert Decimal(card["progress"]) == Decimal("0.4")
    assert card["progress_message"] == "fold 3"
    assert card["result"] == {"error_type": "OSError"}
    assert card["finished_at_ms"] is not None


async def test_list_pages_by_uuid_cursor(api_factory: Any) -> None:
    api: Api = await api_factory()
    kind = _kind()
    created = [await _job(api, "QUEUED", kind=kind) for _ in range(3)]
    seen: list[str] = []
    cursor: str | None = None
    for _ in range(10):
        params: dict[str, Any] = {"kind": kind, "limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        page = (await api.get("/jobs", params=params)).json()
        seen += [i["id"] for i in page["items"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert sorted(seen) == sorted(str(c) for c in created)
    assert len(seen) == 3


async def test_unknown_job_is_404(api_factory: Any) -> None:
    api: Api = await api_factory()
    ghost = uuid.uuid4()
    for response in (
        await api.get(f"/jobs/{ghost}"),
        await api.call("POST", f"/jobs/{ghost}/cancel"),
        await api.call("POST", f"/jobs/{ghost}/restart"),
    ):
        assert response.status_code == 404
        assert error_of(response)["code"] == "JOB_NOT_FOUND"


@pytest.mark.parametrize("status", ["QUEUED", "RUNNING"])
async def test_cancel_active_job(api_factory: Any, status: str) -> None:
    api: Api = await api_factory()
    job = await _job(api, status)
    key = f"cancel-{uuid.uuid4()}"
    response = await api.call("POST", f"/jobs/{job}/cancel", key=key)
    assert response.status_code == 200, response.text
    assert (response.json()["status"], response.json()["error"]) == ("CANCELED", "CANCELED")
    row = await _row(api, job)
    assert (row.status, row.error) == ("CANCELED", "CANCELED")
    assert row.finished_at_ms is not None
    audit = await api.audit("job.cancel", target=str(job))
    assert len(audit) == 1
    assert audit[0].idempotency_key == key


@pytest.mark.parametrize("status", ["DONE", "FAILED", "CANCELED"])
async def test_cancel_finished_job_is_refused_and_not_changed(api_factory: Any, status: str) -> None:
    api: Api = await api_factory()
    job = await _job(api, status)
    before = await _row(api, job)
    response = await api.call("POST", f"/jobs/{job}/cancel")
    assert response.status_code == 409
    error = error_of(response)
    assert error["code"] == "COMMAND_REFUSED"
    assert (error["details"]["reason"], error["details"]["status"]) == ("job_not_cancelable", status)
    assert tuple(await _row(api, job)) == tuple(before)
    assert await api.audit("job.cancel", target=str(job)) == []


@pytest.mark.parametrize("status", ["QUEUED", "RUNNING", "FAILED"])
async def test_drift_check_cannot_be_canceled(api_factory: Any, status: str) -> None:
    api: Api = await api_factory()
    job = await _job(api, status, kind=JOB_KIND_DRIFT, dedup_key=f"drift_check:{uuid.uuid4().hex}")
    before = await _row(api, job)
    response = await api.call("POST", f"/jobs/{job}/cancel")
    assert response.status_code == 409
    error = error_of(response)
    assert error["code"] == "COMMAND_REFUSED"
    assert error["details"]["reason"] == "drift_check_not_cancelable"
    assert tuple(await _row(api, job)) == tuple(before)
    assert await api.audit("job.cancel", target=str(job)) == []


async def test_restart_failed_job_requeues_same_row(api_factory: Any) -> None:
    api: Api = await api_factory()
    job = await _job(api, "FAILED", kind=RESTARTABLE, dedup_key=f"instruments:{uuid.uuid4().hex}")
    before = await _row(api, job)
    key = f"restart-{uuid.uuid4()}"
    response = await api.call("POST", f"/jobs/{job}/restart", key=key)
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "QUEUED"
    row = await _row(api, job)
    assert row.status == "QUEUED"
    assert row.attempt == before.attempt + 1
    assert (row.error, row.result, row.started_at_ms, row.heartbeat_at_ms, row.finished_at_ms) == (
        None,
        None,
        None,
        None,
        None,
    )
    assert row.progress == 0
    assert row.progress_message is None
    # Параметри і ключ дедуплікації лишаються: задача продовжує той самий рядок.
    assert (row.params, row.dedup_key, row.kind, row.created_at_ms) == (
        before.params,
        before.dedup_key,
        RESTARTABLE,
        before.created_at_ms,
    )
    audit = await api.audit("job.restart", target=str(job))
    assert len(audit) == 1
    assert audit[0].idempotency_key == key


async def test_restart_retry_with_same_key_restarts_once(api_factory: Any) -> None:
    api: Api = await api_factory()
    job = await _job(api, "FAILED", kind=RESTARTABLE)
    key = f"restart-{uuid.uuid4()}"
    first = await api.call("POST", f"/jobs/{job}/restart", key=key)
    second = await api.call("POST", f"/jobs/{job}/restart", key=key)
    assert first.status_code == second.status_code == 200
    assert second.headers["Idempotency-Replayed"] == "true"
    assert (await _row(api, job)).attempt == 2


@pytest.mark.parametrize("status", ["QUEUED", "RUNNING", "DONE", "CANCELED"])
async def test_restart_requires_failed_status(api_factory: Any, status: str) -> None:
    api: Api = await api_factory()
    job = await _job(api, status, kind=RESTARTABLE)
    before = await _row(api, job)
    response = await api.call("POST", f"/jobs/{job}/restart")
    assert response.status_code == 409
    error = error_of(response)
    assert error["code"] == "COMMAND_REFUSED"
    assert (error["details"]["reason"], error["details"]["status"]) == ("job_not_failed", status)
    assert tuple(await _row(api, job)) == tuple(before)
    assert await api.audit("job.restart", target=str(job)) == []


@pytest.mark.parametrize("kind", [JOB_KIND_BACKFILL, JOB_KIND_DERIVATIVES, JOB_KIND_ORDER_FLOW])
async def test_backfill_jobs_are_not_restartable(api_factory: Any, kind: str) -> None:
    """Backfill ставить наступний прохід (`POST /data/backfill` чи розклад), а не ручний перезапуск (T1.8)."""
    api: Api = await api_factory()
    job = await _job(api, "FAILED", kind=kind)
    before = await _row(api, job)
    response = await api.call("POST", f"/jobs/{job}/restart")
    assert response.status_code == 409
    error = error_of(response)
    assert error["details"]["reason"] == "job_kind_not_restartable"
    assert error["details"]["kind"] == kind
    assert tuple(await _row(api, job)) == tuple(before)


async def test_restart_is_refused_when_same_dedup_key_is_active(api_factory: Any) -> None:
    api: Api = await api_factory()
    dedup = f"instruments:{uuid.uuid4().hex}"
    failed = await _job(api, "FAILED", kind=RESTARTABLE, dedup_key=dedup)
    active = await _job(api, "QUEUED", kind=RESTARTABLE, dedup_key=dedup)
    before = await _row(api, failed)
    response = await api.call("POST", f"/jobs/{failed}/restart")
    assert response.status_code == 409
    error = error_of(response)
    assert error["details"]["reason"] == "job_dedup_active"
    assert error["details"]["active_job_id"] == str(active)
    assert tuple(await _row(api, failed)) == tuple(before)
    assert (await _row(api, active)).status == "QUEUED"


@pytest.mark.parametrize("kind", [OPTUNA, "api_test_unknown_kind"], ids=["optuna", "unknown-kind"])
async def test_restart_refuses_kinds_that_write_the_trial_journal(api_factory: Any, kind: str) -> None:
    """Перезапуск Optuna додає спроби в журнал (N для DSR); невідомий вид — так само, fail-closed (b3-ui.md, р. 5)."""
    api: Api = await api_factory()
    job = await _job(api, "FAILED", kind=kind)
    before = await _row(api, job)
    response = await api.call("POST", f"/jobs/{job}/restart")
    assert response.status_code == 409
    error = error_of(response)
    assert (error["code"], error["details"]["reason"], error["details"]["kind"]) == (
        "COMMAND_REFUSED",
        "job_writes_journal",
        kind,
    )
    assert tuple(await _row(api, job)) == tuple(before)
    assert await api.audit("job.restart", target=str(job)) == []


@pytest.mark.parametrize(
    ("kind", "status", "writes_journal", "actions"),
    [
        (RESTARTABLE, "FAILED", False, ["restart"]),
        (RESTARTABLE, "QUEUED", False, ["cancel"]),
        (RESTARTABLE, "DONE", False, []),
        (JOB_KIND_BACKFILL, "FAILED", False, []),
        (JOB_KIND_ORDER_FLOW, "RUNNING", False, ["cancel"]),
        (JOB_KIND_DRIFT, "RUNNING", False, []),
        (OPTUNA, "RUNNING", True, ["cancel"]),
        (OPTUNA, "FAILED", True, []),
        ("api_test_unknown_kind", "FAILED", True, []),
    ],
    ids=[
        "restartable-failed",
        "restartable-queued",
        "restartable-done",
        "backfill-failed",
        "order-flow-running",
        "drift-running",
        "optuna-running",
        "optuna-failed",
        "unknown-failed",
    ],
)
async def test_job_lists_the_actions_the_backend_allows(
    api_factory: Any, kind: str, status: str, writes_journal: bool, actions: list[str]
) -> None:
    api: Api = await api_factory()
    dedup = f"{kind}:{uuid.uuid4().hex}" if kind == JOB_KIND_DRIFT else None
    job = await _job(api, status, kind=kind, dedup_key=dedup)
    card = (await api.get(f"/jobs/{job}")).json()
    assert (card["writes_journal"], card["actions"]) == (writes_journal, actions)
