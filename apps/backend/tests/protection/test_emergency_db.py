"""Крок 1 Emergency Stop (`app/protection/emergency.py`, ТЗ §10; Б1 §6.4; T4.3): запуск і `emergency_run_id`."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import func, select
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from structlog.testing import capture_logs

from app.protection.emergency import LogOnlyEmergency, request_emergency_stop
from app.risk.models import EmergencyRun, SystemState
from tests.db.dbutil import make_engine
from tests.db.factories import make_account

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


class _Waker:
    def __init__(self) -> None:
        self.woken: list[tuple[uuid.UUID, uuid.UUID]] = []

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        self.woken.append((account_id, run_id))


async def _state(engine: AsyncEngine, account: uuid.UUID) -> SystemState:
    async with async_sessionmaker(engine)() as session:
        return (await session.execute(select(SystemState).where(SystemState.account_id == account))).scalar_one()


async def test_request_starts_a_run_and_blocks_entries_without_touching_risk_status(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
        other = await make_account(conn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    before = await _state(engine, account)
    waker = _Waker()

    run_id = await request_emergency_stop(
        sessions, account_id=account, trigger="CRITICAL_ERROR", reason="protection_close_failed", waker=waker
    )

    state = await _state(engine, account)
    assert state.emergency_run_id == run_id
    assert state.risk_status == before.risk_status == "NORMAL"
    assert state.version == before.version + 1
    async with sessions() as session:
        run = (await session.execute(select(EmergencyRun).where(EmergencyRun.id == run_id))).scalar_one()
    assert (run.account_id, run.trigger, run.status) == (account, "CRITICAL_ERROR", "RUNNING")
    assert waker.woken == [(account, run_id)]
    assert (await _state(engine, other)).emergency_run_id is None  # інший акаунт не зачеплено


async def test_second_request_continues_the_active_run(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    first = await request_emergency_stop(sessions, account_id=account, trigger="CRITICAL_ERROR", reason="a")
    version = (await _state(engine, account)).version
    second = await request_emergency_stop(sessions, account_id=account, trigger="UI", reason="b")

    assert second == first
    assert (await _state(engine, account)).version == version  # вже прив'язаний — без запису
    async with sessions() as session:
        count = await session.scalar(
            select(func.count()).select_from(EmergencyRun).where(EmergencyRun.account_id == account)
        )
    assert count == 1


async def test_without_waker_the_request_is_a_critical_log(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    with capture_logs() as logs:
        run_id = await request_emergency_stop(
            async_sessionmaker(engine), account_id=account, trigger="CRITICAL_ERROR", reason="x"
        )
    requested = [entry for entry in logs if entry["event"] == "emergency_stop_requested"]
    assert requested == [
        {
            "event": "emergency_stop_requested",
            "log_level": "critical",
            "account_id": str(account),
            "run_id": str(run_id),
            "trigger": "CRITICAL_ERROR",
        }
    ]


async def test_unknown_trigger_is_rejected(engine: AsyncEngine) -> None:
    with pytest.raises(ValueError, match="тригер"):
        await request_emergency_stop(async_sessionmaker(engine), account_id=uuid.uuid4(), trigger="PPM", reason="x")
    with pytest.raises(ValueError, match="тригер"):
        LogOnlyEmergency("PPM")
