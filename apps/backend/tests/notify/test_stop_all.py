"""«Зупинити все» з Telegram на справжній БД (`app/notify/stop_all.py`, ТЗ §10.1, T5.6): лише акаунти цього
`HOST_ID`, тригер `TELEGRAM`, будиться задача протоколу акаунта."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import URL, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.exchange.models import ExchangeAccount
from app.notify import stop_all
from app.notify.stop_all import LateWaker, stop_all_own_accounts
from app.protection.emergency import EmergencyStopAllIncomplete
from app.risk.models import EmergencyRun
from tests.db.dbutil import make_engine
from tests.db.factories import make_account

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    value = make_engine(migrated_db)
    try:
        yield value
    finally:
        await value.dispose()


@pytest.fixture
def sessions(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


class Waker:
    def __init__(self) -> None:
        self.woken: list[tuple[uuid.UUID, uuid.UUID]] = []

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        self.woken.append((account_id, run_id))


_HOSTS = (f"y{char}" for char in "ghijklmnopqrstuvwxyz")


def _host() -> str:
    """Власний `HOST_ID` на тест (тестова БД спільна на прогін): лічильник, а `y[g-z]` інші тести не беруть."""
    return next(_HOSTS)


async def _names(sessions: async_sessionmaker[AsyncSession], host: str) -> dict[uuid.UUID, str]:
    async with sessions() as session:
        rows = await session.execute(select(ExchangeAccount).where(ExchangeAccount.allowed_host_id == host))
        return {row.id: f"{row.name} ({row.mode})" for row in rows.scalars()}


async def _account(engine: AsyncEngine, host: str) -> uuid.UUID:
    async with engine.begin() as conn:  # рядок `system_state` створює тригер БД разом з акаунтом
        return await make_account(conn, host_id=host)


async def _runs(sessions: async_sessionmaker[AsyncSession], accounts: list[uuid.UUID]) -> list[Any]:
    async with sessions() as session:
        rows = await session.scalars(select(EmergencyRun).where(EmergencyRun.account_id.in_(accounts)))
        return list(rows)


async def test_stops_only_accounts_of_this_host_with_trigger_telegram(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    host = _host()
    mine = [await _account(engine, host), await _account(engine, host)]
    foreign = await _account(engine, "zz")
    wakers = {mine[0]: Waker()}

    result = await stop_all_own_accounts(sessions, host_id=host, emergency=wakers.get)

    names = await _names(sessions, host)
    assert result.failed == ()
    assert result.started == (names[mine[0]],)  # лише для нього є задача протоколу
    assert result.unattended == (names[mine[1]],)
    runs = await _runs(sessions, [*mine, foreign])
    assert {run.account_id for run in runs} == set(mine)
    assert {run.trigger for run in runs} == {"TELEGRAM"}
    assert len({run.group_id for run in runs}) == 1
    run_of = {run.account_id: run.id for run in runs}
    assert wakers[mine[0]].woken == [(mine[0], run_of[mine[0]])]


async def test_waker_finds_the_task_at_wake_time() -> None:
    """Акаунт, зібраний, поки писався запуск, усе одно буде розбуджений: задачу шукають у мить `wake` (після
    коміту), а не при натисканні."""
    registry: dict[uuid.UUID, Waker] = {}
    account, run = uuid.uuid4(), uuid.uuid4()
    late = LateWaker(registry.get)
    late.wake(account_id=account, run_id=run)  # ще не зібраний — лише лог
    waker = registry[account] = Waker()

    late.wake(account_id=account, run_id=run)

    assert waker.woken == [(account, run)]


async def test_account_that_cannot_be_stopped_is_named(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Який акаунт не зупинено, людина бачить за назвою. Сам частковий збій — `test_emergency_stop_db.py`."""
    host = _host()
    good = await _account(engine, host)
    broken = await _account(engine, host)

    async def partial(*_args: object, **kwargs: Any) -> None:
        kwargs["wakers"][good].wake(account_id=good, run_id=uuid.uuid4())
        raise EmergencyStopAllIncomplete({broken: "LookupError"}, {good: uuid.uuid4()})

    monkeypatch.setattr(stop_all, "request_emergency_stop_all", partial)

    waker = Waker()
    result = await stop_all.stop_all_own_accounts(sessions, host_id=host, emergency=lambda _account_id: waker)

    names = await _names(sessions, host)
    assert result.failed == (names[broken],)
    assert result.started == (names[good],)
    assert result.unattended == ()


async def test_repeated_stop_keeps_one_run_per_account(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    host = _host()
    account = await _account(engine, host)

    await stop_all_own_accounts(sessions, host_id=host, emergency=lambda _account_id: None)
    await stop_all_own_accounts(sessions, host_id=host, emergency=lambda _account_id: None)

    assert len([run for run in await _runs(sessions, [account]) if run.status != "RELEASED"]) == 1
