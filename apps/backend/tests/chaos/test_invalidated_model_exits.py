"""Недійсна спроба моделі закриває лише вхід (T2.32, рішення 0077): захист і виходи працюють.

Людина позначила спробу недійсною, коли бот цієї моделі вже тримає позицію. Gate новий вхід відхиляє, а time-stop,
звірка й рестарт процесу поводяться так само, як із придатною моделлю.
"""

from __future__ import annotations

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.clock import FakeClock
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import PlaceOrderRequest, PositionSide, Side
from app.ml.artifacts import ModelTrialInvalidated
from app.risk.gate import EntryRejection
from app.risk.models import RiskEvent
from app.risk.reasons import RiskReason
from app.trading.bot_control import BotControlRefused, stop_bot
from app.trading.bot_loop import load_bot_model
from app.trading.bot_status import mark_error
from app.trading.models import Position
from app.trading.time_stop import TimeStopExecutor
from tests.exchange.factories import SYMBOL
from tests.reconcile.test_periodic import World, _aged_position, _bot, _closes, _exchange_qty, world
from tests.reconcile.test_startup import HOST, D, engine, logs
from tests.risk.gate_world import build_world, force_bot, insert_model, invalidate_model_trial
from tests.trading.test_bot_loop import POLICY, Harness, T, _bot_position, _sleep
from tests.trading.test_time_stop import _executor, _pass

__all__ = ["engine", "logs", "world"]

pytestmark = [pytest.mark.integration, pytest.mark.chaos, pytest.mark.asyncio]


async def _position_status(world: World, position_id: object) -> str | None:
    async with world.sessions() as session:
        return await session.scalar(select(Position.status).where(Position.id == position_id))


@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
async def test_the_gate_refuses_the_entry_and_the_time_stop_still_closes(
    engine: AsyncEngine, fake_clock: FakeClock, mode: str
) -> None:
    fake_clock.set_now(T + 300)
    gate_world = await build_world(engine, mode=mode, model_status="APPROVED")
    harness = Harness(gate_world, fake_clock)
    _signal, position_id = await _bot_position(harness)  # вхід 24 бари тому, `max_hold_bars = 24`: час вийшов
    gate_world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.010"))
    trial_id = await invalidate_model_trial(engine, gate_world.model)

    signal = await gate_world.signal(entry_ms=T, computed_at_ms=T + 200)
    async with gate_world.gate().admit(gate_world.request(signal)) as outcome:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is RiskReason.RISK_MODEL_STATUS
    async with gate_world.sessions() as session:
        details = await session.scalar(select(RiskEvent.details).where(RiskEvent.signal_id == signal))
    assert details is not None
    assert details["problem"] == "trial_invalidated"
    assert str(trial_id) in details["error"]
    assert harness.calls == []

    executor = TimeStopExecutor(
        gate_world.sessions,
        gate_world.fake,
        account_id=gate_world.account,
        host_id=HOST,
        policy=POLICY,
        sleeper=_sleep,
        reconcile=harness.stream.trigger,
        process_started_at_ms=T,
        jitter=lambda delay_ms: delay_ms,
    )
    report = await _pass(executor)
    assert report.started == (position_id,)
    [close] = [call.args["request"] for call in gate_world.fake.calls_to("place_order")]
    assert isinstance(close, PlaceOrderRequest)
    assert (close.side, close.qty, close.reduce_only) == (Side.SELL, D("0.010"), True)
    assert harness.priorities == [RequestPriority.PROTECTION]
    assert await gate_world.fake.fetch_positions(priority=RequestPriority.RECONCILE) == []


async def test_a_restart_with_an_open_position_leaves_the_bot_in_error_and_the_position_managed(world: World) -> None:
    """Рестарт: задача бота не стартує (`ERROR`), звірка й time-stop ведуть позицію до закриття. Далі — `stop_bot`."""
    async with world.engine.begin() as conn:
        world.model = await insert_model(conn, status="APPROVED")
    await force_bot(world.engine, world.bot, model_version=world.model)
    position_id = await _aged_position(world, age_bars=2)
    await invalidate_model_trial(world.engine, world.model)

    with pytest.raises(ModelTrialInvalidated):
        await load_bot_model(world.sessions, model_version=world.model, mode="demo")
    async with world.sessions() as session, session.begin():
        await mark_error(session, world.bot)
    report = await world.reconcile().run_pass()
    assert (report.ok, report.confirmed) == (True, True)
    assert (await _bot(world))[0] == "ERROR"  # звірка вдала, але бот сам не повертається
    assert await _position_status(world, position_id) == "OPEN"
    [held] = await world.fake.fetch_positions(priority=RequestPriority.RECONCILE)
    assert held.stop_loss == D("55000")
    with pytest.raises(BotControlRefused) as refused:
        await stop_bot(world.sessions, world.bot)
    assert refused.value.reason == "position_open"

    closing = await _pass(_executor(world))
    assert closing.started == (position_id,)
    [(request, priority)] = _closes(world)
    assert (request.side, request.qty, priority) == (Side.SELL, D("0.010"), RequestPriority.PROTECTION)
    assert await _exchange_qty(world) == D("0")
    await world.reconcile().run_pass()
    assert await _position_status(world, position_id) == "CLOSED"
    await stop_bot(world.sessions, world.bot)
    assert (await _bot(world))[0] == "STOPPED"
