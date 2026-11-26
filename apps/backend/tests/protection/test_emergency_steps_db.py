"""Emergency Stop — журнал кроків і скасування записаного ордера (`app/protection/emergency.py`; ТЗ §10.4; T4.6).

Журнал: кожна спроба кроку — рядок `emergency_steps` (`UNIQUE (run_id, step_no, attempt)`), `current_step` запуску —
крок, з якого продовжувати після рестарту. Скасування: write-ahead `PENDING_CANCEL` (`submission.cancel_order`) і,
якщо біржа відповіла «не серед активних», факт біржі за правилом `apply_exchange_order`.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import insert, select
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.errors import ExchangeUnavailable
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import ExchangeOrderStatus
from app.protection.emergency import (
    EmergencyRunNotRunning,
    begin_step,
    cancel_recorded_order,
    finish_step,
    load_active_run,
)
from app.reconcile.orders import OrderApplyOutcome
from app.risk.models import EmergencyRun, EmergencyStep
from app.trading.models import Order, OrderEvent
from app.trading.order_state import NewOrder, OrderRef, create_order
from app.trading.submission import CancelOutcome, SubmissionPolicy, SubmitOutcome, submit_order
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_bot, make_model, make_signal
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL, make_fake
from tests.permits import permit_for

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOST = "aa"
POLICY = SubmissionPolicy(recv_window_ms=5_000, escalation_ms=60_000)


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def sessions(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def _run(engine: AsyncEngine, account: uuid.UUID, **values: object) -> uuid.UUID:
    async with engine.begin() as conn:
        run_id: uuid.UUID = (
            await conn.execute(
                insert(EmergencyRun)
                .values(account_id=account, trigger="UI", started_at_ms=FAKE_NOW_MS, **values)
                .returning(EmergencyRun.id)
            )
        ).scalar_one()
    return run_id


async def _steps(sessions: async_sessionmaker[AsyncSession], run_id: uuid.UUID) -> list[EmergencyStep]:
    async with sessions() as session:
        rows = (
            await session.execute(
                select(EmergencyStep).where(EmergencyStep.run_id == run_id).order_by(EmergencyStep.id)
            )
        ).scalars()
        return list(rows)


async def _current_step(sessions: async_sessionmaker[AsyncSession], run_id: uuid.UUID) -> int:
    async with sessions() as session:
        return (await session.execute(select(EmergencyRun.current_step).where(EmergencyRun.id == run_id))).scalar_one()


# --- Активний запуск ---


async def test_no_active_run_is_none(engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    assert await load_active_run(sessions, account) is None


async def test_active_run_of_the_account_is_loaded(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
        other = await make_account(conn)
    group = uuid.uuid4()
    run_id = await _run(engine, account, group_id=group, current_step=3)
    await _run(engine, other)
    run = await load_active_run(sessions, account)
    assert run is not None
    assert (run.id, run.account_id, run.group_id, run.trigger, run.status, run.current_step) == (
        run_id,
        account,
        group,
        "UI",
        "RUNNING",
        3,
    )
    assert run.started_at_ms == FAKE_NOW_MS
    assert run.completed_at_ms is None


async def test_completed_run_is_still_the_active_run(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """`COMPLETED` — ціль досягнута, але `EMERGENCY_STOP` триває до ручного виходу (`RELEASED`)."""
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account, status="COMPLETED", completed_at_ms=FAKE_NOW_MS + 1, current_step=6)
    run = await load_active_run(sessions, account)
    assert run is not None
    assert (run.id, run.status, run.completed_at_ms) == (run_id, "COMPLETED", FAKE_NOW_MS + 1)


# --- Журнал кроків ---


async def test_first_attempt_of_a_step_is_recorded_and_becomes_the_current_step(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake_clock: FakeClock
) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account)
    step = await begin_step(sessions, run_id, 2, details={"symbols": [SYMBOL]})
    assert (step.run_id, step.step_no, step.attempt) == (run_id, 2, 1)
    [row] = await _steps(sessions, run_id)
    assert (row.id, row.step_no, row.attempt, row.status, row.details) == (
        step.id,
        2,
        1,
        "STARTED",
        {"symbols": [SYMBOL]},
    )
    assert row.started_at_ms == fake_clock.now_ms()
    assert row.finished_at_ms is None
    assert await _current_step(sessions, run_id) == 2


async def test_finished_step_records_the_result(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake_clock: FakeClock
) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account)
    ok = await begin_step(sessions, run_id, 2)
    fake_clock.advance(1_500)
    await finish_step(sessions, ok, ok=True, details={"cancelled": 2})
    failed = await begin_step(sessions, run_id, 3)
    await finish_step(sessions, failed, ok=False, error="ExchangeUnavailable")
    first, second = await _steps(sessions, run_id)
    assert (first.status, first.details, first.error, first.finished_at_ms) == (
        "SUCCEEDED",
        {"cancelled": 2},
        None,
        fake_clock.now_ms(),
    )
    assert (second.status, second.error) == ("FAILED", "ExchangeUnavailable")
    assert second.finished_at_ms is not None


async def test_repeated_step_takes_the_next_attempt(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Повтор кроку 3 після невдалої верифікації (крок 4) — нова спроба, а не перезапис (`UNIQUE` не порушено)."""
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account)
    for step_no in (3, 4, 3, 4, 3):
        await finish_step(sessions, await begin_step(sessions, run_id, step_no), ok=step_no == 3)
    rows = await _steps(sessions, run_id)
    assert [(r.step_no, r.attempt) for r in rows] == [(3, 1), (4, 1), (3, 2), (4, 2), (3, 3)]
    assert await _current_step(sessions, run_id) == 3


async def test_a_step_interrupted_by_a_restart_is_closed_as_failed(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Рестарт посеред кроку лишає `STARTED` без результату: наступна спроба закриває його як `FAILED`
    (`interrupted`) — у журналі немає «вічно незавершених» кроків, а крок повторюється з фактів біржі."""
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account)
    stale = await begin_step(sessions, run_id, 3)
    # «Рестарт»: процес не дійшов до finish_step; новий процес продовжує з current_step.
    assert await _current_step(sessions, run_id) == 3
    fresh = await begin_step(sessions, run_id, 3)
    assert fresh.attempt == 2
    first, second = await _steps(sessions, run_id)
    assert (first.id, first.status, first.error) == (stale.id, "FAILED", "interrupted")
    assert first.finished_at_ms is not None
    assert second.status == "STARTED"
    # Запізніле завершення перерваної спроби нічого не перезаписує.
    with capture_logs() as logs:
        await finish_step(sessions, stale, ok=True)
    assert (await _steps(sessions, run_id))[0].status == "FAILED"
    assert [e["log_level"] for e in logs if e["event"] == "emergency_step_already_closed"] == ["warning"]


async def test_step_details_with_decimals_and_ids_are_stored_as_json(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Рев'ю T4.6: розміри, ціни й PnL — `Decimal`; JSONB рушія їх не серіалізує, тож журнал нормалізує сам."""
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account)
    order_id = uuid.uuid4()
    step = await begin_step(sessions, run_id, 3, details={"qty": Decimal("0.010"), "order_id": order_id})
    await finish_step(sessions, step, ok=True, details={"pnl": Decimal("-12.5"), "orders": [order_id]})
    [row] = await _steps(sessions, run_id)
    assert row.details == {"pnl": "-12.5", "orders": [str(order_id)]}


@pytest.mark.parametrize("bad", [Decimal("NaN"), Decimal("Infinity"), object()], ids=["nan", "inf", "object"])
async def test_step_details_that_are_not_json_are_rejected_before_any_write(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], bad: object
) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account)
    with pytest.raises(ValueError, match="JSON"):
        await begin_step(sessions, run_id, 2, details={"x": bad})
    assert await _steps(sessions, run_id) == []
    assert await _current_step(sessions, run_id) == 1


@pytest.mark.parametrize("step_no", [0, 7, -1])
async def test_step_number_outside_the_protocol_is_rejected(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], step_no: int
) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account)
    with pytest.raises(ValueError, match="крок"):
        await begin_step(sessions, run_id, step_no)
    assert await _steps(sessions, run_id) == []


async def test_a_step_of_a_run_that_is_not_running_is_refused(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    async with engine.begin() as conn:
        account = await make_account(conn)
    run_id = await _run(engine, account, status="COMPLETED", completed_at_ms=FAKE_NOW_MS)
    with pytest.raises(EmergencyRunNotRunning):
        await begin_step(sessions, run_id, 2)
    with pytest.raises(LookupError):
        await begin_step(sessions, uuid.uuid4(), 2)
    assert await _steps(sessions, run_id) == []


async def test_steps_of_different_runs_are_numbered_separately(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    async with engine.begin() as conn:
        first_account = await make_account(conn)
        second_account = await make_account(conn)
    first = await _run(engine, first_account)
    second = await _run(engine, second_account)
    await begin_step(sessions, first, 2)
    assert (await begin_step(sessions, second, 2)).attempt == 1


# --- Скасування записаного ордера ---


async def _resting_entry(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake: FakeExchangeAdapter
) -> tuple[uuid.UUID, OrderRef]:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model)
        signal = await make_signal(conn, bot, model, entry_ms=FAKE_NOW_MS)
    order = NewOrder(
        account_id=account,
        mode="demo",
        bot_id=bot,
        origin="BOT",
        symbol=SYMBOL,
        side="BUY",
        order_type="LIMIT",
        reduce_only=False,
        qty=Decimal("0.010"),
        signal_id=signal,
        price=Decimal("50000"),
        sl_price=Decimal("48000"),
        tp_price=Decimal("56000"),
    )
    permit = permit_for(order)
    async with sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()

    async def no_sleep(ms: int) -> None:
        return None

    result = await submit_order(
        sessions,
        fake,
        ref,
        priority=RequestPriority.RECONCILE,
        policy=POLICY,
        sleeper=no_sleep,
        host_id=HOST,
        permit=permit,
    )
    assert result.outcome is SubmitOutcome.ACCEPTED
    return account, result.order


async def _state(sessions: async_sessionmaker[AsyncSession], order_id: uuid.UUID) -> str:
    async with sessions() as session:
        return (await session.execute(select(Order.state).where(Order.id == order_id))).scalar_one()


async def test_cancel_recorded_order_requests_the_cancel(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake_clock: FakeClock
) -> None:
    fake = make_fake()
    account, ref = await _resting_entry(engine, sessions, fake)
    done = await cancel_recorded_order(sessions, fake, ref.id, account_id=account, reason="emergency_stop")
    assert done.result.outcome is CancelOutcome.REQUESTED
    assert done.applied is None
    assert await _state(sessions, ref.id) == "PENDING_CANCEL"


async def test_cancel_of_an_already_cancelled_order_applies_the_exchange_fact(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake_clock: FakeClock
) -> None:
    """Повтор після рестарту: біржа вже скасувала — `NOT_ACTIVE`, факт `Cancelled` застосовано (`REST`)."""
    fake = make_fake()
    account, ref = await _resting_entry(engine, sessions, fake)
    await cancel_recorded_order(sessions, fake, ref.id, account_id=account, reason="emergency_stop")
    done = await cancel_recorded_order(sessions, fake, ref.id, account_id=account, reason="emergency_stop")
    assert done.result.outcome is CancelOutcome.NOT_ACTIVE
    assert done.applied is OrderApplyOutcome.APPLIED
    assert await _state(sessions, ref.id) == "CANCELED"
    async with sessions() as session:
        last = (
            await session.execute(
                select(OrderEvent.from_state, OrderEvent.to_state, OrderEvent.source)
                .where(OrderEvent.order_id == ref.id)
                .order_by(OrderEvent.id.desc())
                .limit(1)
            )
        ).one()
    assert tuple(last) == ("PENDING_CANCEL", "CANCELED", "REST")


async def test_cancel_of_an_order_filled_meanwhile_leaves_the_fill_to_fills(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake_clock: FakeClock
) -> None:
    """Ордер встиг виконатися: `FILLED` веде `fills` (дозавантаження — викликач), стан лишається `PENDING_CANCEL`."""
    fake = make_fake()
    account, ref = await _resting_entry(engine, sessions, fake)
    fake.fill_order(client_order_id=ref.client_order_id)
    done = await cancel_recorded_order(sessions, fake, ref.id, account_id=account, reason="emergency_stop")
    assert done.result.outcome is CancelOutcome.NOT_ACTIVE
    assert done.result.exchange_order is not None
    assert done.result.exchange_order.status is ExchangeOrderStatus.FILLED
    assert done.applied is OrderApplyOutcome.UNCHANGED
    assert await _state(sessions, ref.id) == "PENDING_CANCEL"


async def test_cancel_failure_is_reported_not_raised(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake_clock: FakeClock
) -> None:
    fake = make_fake()
    account, ref = await _resting_entry(engine, sessions, fake)
    fake.fail_next("cancel_order", Fault.unavailable())
    done = await cancel_recorded_order(sessions, fake, ref.id, account_id=account, reason="emergency_stop")
    assert done.result.outcome is CancelOutcome.FAILED
    assert done.result.error_type == ExchangeUnavailable.__name__
    assert done.applied is None
    assert await _state(sessions, ref.id) == "PENDING_CANCEL"


async def test_cancel_of_another_accounts_order_is_refused(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], fake_clock: FakeClock
) -> None:
    fake = make_fake()
    _account, ref = await _resting_entry(engine, sessions, fake)
    async with engine.begin() as conn:
        other = await make_account(conn)
    with pytest.raises(ValueError, match="акаунт"):
        await cancel_recorded_order(sessions, fake, ref.id, account_id=other, reason="emergency_stop")
    assert fake.calls_to("cancel_order") == []
    async with engine.begin() as conn:  # рядок не змінено
        assert (await conn.execute(select(Order.state).where(Order.id == ref.id))).scalar_one() == "OPEN"
