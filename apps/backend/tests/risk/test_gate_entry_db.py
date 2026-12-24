"""Шлях входу через `RiskGate` (ТЗ §8.1; Б1 §5; рішення 0036; T4.1): іншого шляху до вхідного ордера немає.

gate → `create_order(permit)` → `submit_order(permit)` на `FakeExchangeAdapter`; без допуску, з чужим, простроченим
чи використаним допуском вхід не пишеться й не відправляється. Виходи (`reduceOnly`) допуску не потребують і не
блокуються ні `HALTED`, ні Emergency Stop, ні непідтвердженою звіркою.
"""

from __future__ import annotations

import dataclasses
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import OrderAck, PlaceOrderRequest, PositionSide
from app.risk.gate import ManualEntryRequest
from app.risk.models import EmergencyRun
from app.risk.permit import RISK_PERMIT_TTL_MS, EntryPermit, PermitError
from app.trading.models import DecisionLog, Order, Signal
from app.trading.order_state import NewOrder, OrderRef, SubmissionBlocked, begin_submission, create_order
from app.trading.submission import NOT_SENT_CODE, SubmissionPolicy, SubmitOutcome, submit_order
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.exchange.factories import FAKE_NOW_MS, OTHER_SYMBOL, SYMBOL
from tests.risk.gate_world import HOST, World, build_world, gate_engine

__all__ = ["gate_engine", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

D = Decimal
POLICY = SubmissionPolicy(checks=3, check_interval_ms=2_500, recv_window_ms=5_000, escalation_ms=60_000)


@pytest_asyncio.fixture
async def world(gate_engine: AsyncEngine) -> World:
    return await build_world(gate_engine)


def entry_from(world: World, permit: EntryPermit, **overrides: Any) -> NewOrder:
    """Вхід бота за допуском — так його збиратиме цикл бота (T5.2)."""
    order = NewOrder(
        account_id=permit.account_id,
        mode=world.mode,
        bot_id=permit.bot_id,
        origin="BOT",
        symbol=permit.symbol,
        side="BUY" if permit.side is PositionSide.LONG else "SELL",
        order_type="MARKET",
        reduce_only=False,
        qty=permit.qty,
        signal_id=permit.signal_id,
        sl_price=permit.stop_price,
        tp_price=permit.take_profit_price,
    )
    return dataclasses.replace(order, **overrides)


async def sleep(_ms: int) -> None:
    return None


async def sleep_reason(_reason: str) -> None:
    return None


async def create(world: World, order: NewOrder, permit: EntryPermit | None) -> OrderRef:
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    return ref


async def orders_of(world: World) -> int:
    async with world.sessions() as session:
        return int(
            await session.scalar(select(func.count()).select_from(Order).where(Order.account_id == world.account)) or 0
        )


@pytest.mark.asyncio
async def test_gate_permit_is_the_way_to_send_an_entry(world: World) -> None:
    gate = world.gate()
    signal = await world.signal()
    locked_during_send: list[bool] = []
    real_place = world.fake.place_order

    async def place(request: PlaceOrderRequest, *, priority: RequestPriority) -> OrderAck:
        locked_during_send.append(gate._entries.locked())
        return await real_place(request, priority=priority)

    world.fake.place_order = place  # type: ignore[method-assign]
    async with gate.admit(world.request(signal)) as permit:
        assert isinstance(permit, EntryPermit)
        ref = await create(world, entry_from(world, permit), permit)
        assert permit.bound_order_id == ref.id
        result = await submit_order(
            world.sessions,
            world.fake,
            ref,
            priority=RequestPriority.RECONCILE,
            policy=POLICY,
            sleeper=sleep,
            host_id=HOST,
            permit=permit,
        )
        assert permit.consumed
    assert result.outcome is SubmitOutcome.ACCEPTED
    # place_order — після звільнення локу входів акаунта (Б1 §5).
    assert locked_during_send == [False]
    async with world.sessions() as session:
        approval = (
            await session.execute(
                select(DecisionLog.stage, DecisionLog.decision, DecisionLog.order_id, DecisionLog.details).where(
                    DecisionLog.bot_id == world.bot, DecisionLog.stage == "RISK"
                )
            )
        ).one()
    assert approval[:3] == ("RISK", "APPROVE", ref.id)
    assert approval[3]["risk_config_version"] == 1
    assert approval[3]["qty"] == format(permit.qty, "f")
    # Знаменник R угоди для коридору (T5.8, рішення 0049): бюджет стопа на одиницю, той самий, що в бектесті.
    assert approval[3]["loss_per_unit"] == format(permit.loss_per_unit, "f")
    assert 0 < permit.loss_per_unit * permit.qty <= permit.risk_usd


@pytest.mark.asyncio
async def test_entry_without_permit_is_not_written(world: World) -> None:
    signal = await world.signal()
    async with world.gate().admit(world.request(signal)) as permit:
        assert isinstance(permit, EntryPermit)
        order = entry_from(world, permit)
    with pytest.raises(PermitError, match="без допуску"):
        await create(world, order, None)
    assert await orders_of(world) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"qty": D("1")},
        {"sl_price": D("50000")},
        {"tp_price": None},
        {"side": "SELL"},
        {"symbol": "ETH/USDT:USDT"},
        {"signal_id": "other"},
        {"origin": "MANUAL_TEST"},
        {"order_type": "LIMIT", "price": D("70000"), "time_in_force": "IOC"},
    ],
    ids=["qty", "stop", "target", "side", "symbol", "signal", "origin", "worse-limit-price"],
)
async def test_entry_that_differs_from_the_permit_is_not_written(world: World, change: dict[str, Any]) -> None:
    signal = await world.signal()
    if change.get("signal_id") == "other":
        change = {"signal_id": await world.signal(entry_ms=FAKE_NOW_MS + 3_600_000)}
    async with world.gate().admit(world.request(signal)) as permit:
        assert isinstance(permit, EntryPermit)
        with pytest.raises(PermitError, match="не збігається"):
            await create(world, entry_from(world, permit, **change), permit)
    assert await orders_of(world) == 0


@pytest.mark.asyncio
async def test_limit_entry_not_worse_than_the_permit_is_written(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        better = permit.entry_price - D("10")
        ref = await create(
            world, entry_from(world, permit, order_type="LIMIT", price=better, time_in_force="IOC"), permit
        )
    assert ref.state == "CREATED"


@pytest.mark.asyncio
async def test_expired_permit_writes_nothing(world: World, fake_clock: FakeClock) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        fake_clock.advance(RISK_PERMIT_TTL_MS)
        with pytest.raises(PermitError, match="прострочено"):
            await create(world, entry_from(world, permit), permit)
    assert await orders_of(world) == 0


@pytest.mark.asyncio
async def test_one_permit_one_order(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        await create(world, entry_from(world, permit), permit)
        with pytest.raises(PermitError, match="іншого ордера"):
            await create(world, entry_from(world, permit), permit)
    assert await orders_of(world) == 1


@pytest.mark.asyncio
async def test_permit_after_the_admit_block_is_dead(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        order = entry_from(world, permit)
    with pytest.raises(PermitError, match="використано"):
        await create(world, order, permit)


@pytest.mark.asyncio
async def test_created_entry_without_this_process_permit_is_not_sent(world: World) -> None:
    """Рестарт (рішення 0036): `CREATED`-вхід попереднього процесу без допуску → `NOT_SENT`, сигнал прострочено."""
    signal = await world.signal()
    async with world.gate().admit(world.request(signal)) as permit:
        assert isinstance(permit, EntryPermit)
        ref = await create(world, entry_from(world, permit), permit)
    with pytest.raises(SubmissionBlocked) as blocked:
        await begin_submission(world.sessions, ref)
    assert blocked.value.reason == "no_risk_permit"
    result = await submit_order(
        world.sessions,
        world.fake,
        ref,
        priority=RequestPriority.RECONCILE,
        policy=POLICY,
        sleeper=sleep,
        host_id=HOST,
    )
    assert result.outcome is SubmitOutcome.NOT_SENT
    async with world.sessions() as session:
        row = (await session.execute(select(Order.state, Order.reject_code).where(Order.id == ref.id))).one()
        status = await session.scalar(select(Signal.status).where(Signal.id == signal))
    assert tuple(row) == ("REJECTED", NOT_SENT_CODE)
    assert status == "EXPIRED_UNEXECUTED"
    assert world.fake.calls_to("place_order") == []


@pytest.mark.asyncio
async def test_permit_of_another_order_does_not_open_write_ahead(world: World) -> None:
    first = await world.signal()
    async with world.gate().admit(world.request(first)) as permit:
        assert isinstance(permit, EntryPermit)
        ref = await create(world, entry_from(world, permit), permit)
    # Другий бот акаунта (той самий бот уже має вхід у `CREATED` — gate його не пустив би).
    eth_bot = await world.add_bot(OTHER_SYMBOL)
    second = await world.signal(bot=eth_bot)
    eth = world.request(second, bot=eth_bot, atr=D("30"), reference_price=D("3000"))
    async with world.gate().admit(eth) as other:
        assert isinstance(other, EntryPermit)
        await create(world, entry_from(world, other), other)
        with pytest.raises(SubmissionBlocked) as blocked:
            await begin_submission(world.sessions, ref, permit=other)
    assert blocked.value.reason == "risk_permit_invalid"


@pytest.mark.asyncio
async def test_exit_needs_no_permit_and_is_not_blocked_by_halted_emergency_or_reconcile(world: World) -> None:
    async with world.engine.begin() as conn:
        run = (
            await conn.execute(
                insert(EmergencyRun).values(account_id=world.account, trigger="UI").returning(EmergencyRun.id)
            )
        ).scalar_one()
    await world.set_state(risk_status="HALTED", emergency_run_id=run)
    world.stream.confirmed = False
    world.lock.held = False
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.010"))
    exit_order = NewOrder(
        account_id=world.account,
        mode=world.mode,
        bot_id=world.bot,
        origin="BOT",
        symbol=SYMBOL,
        side="SELL",
        order_type="MARKET",
        reduce_only=True,
        qty=D("0.010"),
    )
    ref = await create(world, exit_order, None)
    result = await submit_order(
        world.sessions,
        world.fake,
        ref,
        priority=RequestPriority.PROTECTION,
        policy=POLICY,
        sleeper=sleep,
        host_id=HOST,
    )
    assert result.outcome is SubmitOutcome.ACCEPTED


@pytest.mark.asyncio
async def test_exit_ignores_a_stray_permit_and_is_not_blocked(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        exit_order = entry_from(
            world, permit, reduce_only=True, side="SELL", signal_id=None, sl_price=None, tp_price=None
        )
        # Вихід не блокується ніколи (інваріант 5): зайвий допуск ігнорується з логом error.
        with capture_logs() as logs:
            ref = await create(world, exit_order, permit)
    assert ref.state == "CREATED"
    assert any(entry["event"] == "exit_with_risk_permit_ignored" for entry in logs)
    assert permit.bound_order_id is None


@pytest.mark.asyncio
async def test_manual_test_permit_has_no_signal_and_no_target(world: World) -> None:
    gate = world.gate()
    async with gate.admit_manual(ManualEntryRequest(bot_id=world.bot, side=PositionSide.LONG)) as permit:
        assert isinstance(permit, EntryPermit)
        assert permit.signal_id is None
        assert permit.take_profit_price is None
        assert permit.stop_price is not None
        assert permit.qty > 0
        order = NewOrder(
            account_id=permit.account_id,
            mode=world.mode,
            bot_id=permit.bot_id,
            origin="MANUAL_TEST",
            symbol=permit.symbol,
            side="BUY",
            order_type="MARKET",
            reduce_only=False,
            qty=permit.qty,
            sl_price=permit.stop_price,
            tp_price=None,
        )
        ref = await create(world, order, permit)
    assert ref.state == "CREATED"
    assert await orders_of(world) == 1


@pytest.mark.asyncio
async def test_manual_test_permit_refuses_live(gate_engine: AsyncEngine) -> None:
    from app.risk.gate import EntryRejection

    live = await build_world(gate_engine, mode="live")
    async with live.gate().admit_manual(ManualEntryRequest(bot_id=live.bot, side=PositionSide.SHORT)) as outcome:
        assert isinstance(outcome, EntryRejection)
        assert outcome.details.get("problem") == "manual_test_live"
    assert await orders_of(live) == 0


@pytest.mark.asyncio
async def test_manual_test_rejects_a_foreign_or_stale_confirmation(world: World) -> None:
    from app.api.models import AuditLog
    from app.core.clock import now_ms
    from app.trading.manual import ManualRefused, place_manual_test

    async def place(audit_id: int) -> None:
        await place_manual_test(
            world.sessions,
            world.gate(),
            world.fake,
            reconcile=sleep_reason,
            host_id=HOST,
            policy=POLICY,
            sleeper=sleep,
            bot_id=world.bot,
            side=PositionSide.LONG,
            sl_pct=D("0.01"),
            confirm_audit_id=audit_id,
        )

    with pytest.raises(ManualRefused) as foreign:
        await place(9_999_999)
    assert foreign.value.reason == "confirmation_rejected"
    async with world.sessions() as session, session.begin():
        stale = AuditLog(
            actor="ui",
            action="bot.manual_test",
            account_id=world.account,
            bot_id=world.bot,
            target="LONG",
            confirmed=True,
            ts_ms=now_ms() - 700_000,
        )
        session.add(stale)
        await session.flush()
        stale_id = stale.id
    with pytest.raises(ManualRefused) as expired:
        await place(stale_id)
    assert expired.value.reason == "confirmation_rejected"
    assert await orders_of(world) == 0


@pytest.mark.asyncio
async def test_manual_test_entry_also_needs_a_permit(world: World) -> None:
    manual = NewOrder(
        account_id=world.account,
        mode=world.mode,
        bot_id=world.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="BUY",
        order_type="MARKET",
        reduce_only=False,
        qty=D("0.010"),
    )
    with pytest.raises(PermitError, match="без допуску"):
        await create(world, manual, None)
    assert await orders_of(world) == 0
