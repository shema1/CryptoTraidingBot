"""Супервізор приватного потоку акаунта (ТЗ §11.2, рішення 0031; T3.5, документ блоку Б1 розділи 3, 4, 7).

`FakeExchangeAdapter` (дублі, пропуски, обрив, збої підписки) + справжня тестова БД (коміти окремими транзакціями, як у
проді) + підмінний годинник. Очікування — умова стану (черга Fake порожня, диспетчер вільний), не `sleep`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, select, update
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.data.time_sync import ClockJump
from app.exchange.errors import ExchangeUnavailable
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    ExchangeOrderStatus,
    FillUpdate,
    OrderUpdate,
    PlaceOrderRequest,
    PositionProtection,
    PositionSide,
    PositionUpdate,
    Side,
    new_client_order_id,
)
from app.exchange.types import Fill as ExchangeFill
from app.reconcile import orders as reconcile_orders
from app.reconcile.stream import (
    BACKFILL_ALERT_FAILURES,
    FILL_BACKFILL_OVERLAP_MS,
    FIRST_BACKFILL_LOOKBACK_MS,
    RECONNECT_BASE_MS,
    RECONNECT_CAP_MS,
    STABLE_CONNECTION_MS,
    AccountStream,
    ReconcileToken,
    clock_jump_handler,
    guard_clock,
)
from app.reconcile.stream import _Lost as _Lost
from app.trading.fills import FillOutcome, FillResult
from app.trading.models import Bot, Fill, Order, OrderEvent
from app.trading.order_state import (
    NewOrder,
    OrderRef,
    begin_submission,
    create_order,
    record_exchange_order_id,
    transition_order,
)
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_bot, make_model
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL, limit, make_fake, market
from tests.permits import permit_for

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOST = "aa"
QTY = Decimal("0.010")


class _Equity:
    def __init__(self) -> None:
        self.requests = 0
        self.ran = False

    def request(self) -> None:
        self.requests += 1

    async def run(self) -> None:
        self.ran = True
        await asyncio.Event().wait()


class _Clock:
    def __init__(self) -> None:
        self.rechecks: list[str] = []

    def request_recheck(self, *, reason: str) -> None:
        self.rechecks.append(reason)


class _Protection:
    def __init__(self) -> None:
        self.fills: list[tuple[str, FillOutcome]] = []
        self.positions: list[PositionUpdate] = []

    def fill_recorded(self, *, account_id: uuid.UUID, fill: ExchangeFill, result: FillResult) -> None:
        self.fills.append((fill.exec_id, result.outcome))

    def position_updated(self, *, account_id: uuid.UUID, update: PositionUpdate) -> None:
        self.positions.append(update)


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@dataclass
class World:
    sessions: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    account: uuid.UUID
    bot: uuid.UUID
    fake: FakeExchangeAdapter
    clock: FakeClock
    equity: _Equity = field(default_factory=_Equity)
    guard: _Clock = field(default_factory=_Clock)
    protection: _Protection = field(default_factory=_Protection)
    sleeps: list[int] = field(default_factory=list)
    jitter: float = 0.5

    async def sleep(self, ms: int) -> None:
        self.sleeps.append(ms)
        self.clock.advance(ms)
        await asyncio.sleep(0)

    def stream(self) -> AccountStream:
        return AccountStream(
            self.sessions,
            self.fake,
            account_id=self.account,
            clock=self.guard,
            equity=self.equity,
            protection=self.protection,
            sleep=self.sleep,
            jitter=lambda: self.jitter,
        )


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> World:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model)
    return World(
        sessions=async_sessionmaker(engine, expire_on_commit=False),
        engine=engine,
        account=account,
        bot=bot,
        fake=make_fake(),
        clock=fake_clock,
    )


@pytest_asyncio.fixture
async def running(world: World) -> AsyncIterator[tuple[World, AccountStream]]:
    stream = world.stream()
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _settled(world, stream)
        yield world, stream
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def _until(cond: Callable[[], bool | Awaitable[bool]], what: str) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10
    while True:
        value = cond()
        if not isinstance(value, bool):
            value = await value
        if value:
            return
        if loop.time() > deadline:
            pytest.fail(f"не дочекались: {what}")
        await asyncio.sleep(0)


async def _settled(world: World, stream: AccountStream) -> None:
    """Fake віддав усі події підписнику, диспетчер їх обробив."""
    await _until(lambda: all(n == 0 for n in world.fake.pending_stream_events()) and stream.idle, "обробка подій")


async def _entry(world: World) -> OrderRef:
    """Вхід (ручний тест Demo), доведений до `SUBMITTING` поки бот `RUNNING` — як write-ahead перед `place_order`."""
    order = NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=world.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="BUY",
        order_type="MARKET",
        reduce_only=False,
        qty=QTY,
    )
    permit = None if order.reduce_only else permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    return await begin_submission(world.sessions, ref, permit=permit)


async def _place(world: World, ref: OrderRef) -> None:
    assert ref.client_order_id is not None
    await world.fake.place_order(
        market(Side.BUY, str(QTY), client_order_id=ref.client_order_id), priority=RequestPriority.RECONCILE
    )


async def _order(world: World, order_id: uuid.UUID) -> Order:
    async with world.sessions() as session:
        return (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()


async def _fill_count(world: World) -> int:
    async with world.sessions() as session:
        query = select(func.count()).select_from(Fill).where(Fill.account_id == world.account)
        return (await session.execute(query)).scalar_one()


async def _bot(world: World) -> tuple[str, list[str]]:
    async with world.sessions() as session:
        bot = (await session.execute(select(Bot).where(Bot.id == world.bot))).scalar_one()
        return bot.status, list(bot.pause_reasons)


async def _set_bot(world: World, status: str) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status=status))


async def _sources(world: World, order_id: uuid.UUID) -> list[tuple[str, str]]:
    async with world.sessions() as session:
        rows = await session.execute(
            select(OrderEvent.to_state, OrderEvent.source)
            .where(OrderEvent.order_id == order_id)
            .order_by(OrderEvent.id)
        )
        return [(row.to_state, row.source) for row in rows]


# --- Підключення ---


async def test_connect_bumps_the_generation_rechecks_the_clock_and_backfills(world: World) -> None:
    stream = world.stream()
    assert (stream.generation, stream.entries_confirmed) == (1, False)  # старт процесу — тригер звірки
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _settled(world, stream)
        assert stream.connected_at_ms == FAKE_NOW_MS
        assert stream.generation == 2
        assert stream.reconcile_requested.is_set()
        assert world.guard.rechecks == ["private_ws_reconnect"]
        [call] = world.fake.calls_to("fetch_executions")
        # Fills акаунта ще немає: вікно — від `FIRST_BACKFILL_LOOKBACK_MS` до підключення, з перекриттям.
        assert call.args["start_ms"] == FAKE_NOW_MS - FIRST_BACKFILL_LOOKBACK_MS - FILL_BACKFILL_OVERLAP_MS
        assert call.priority is RequestPriority.RECONCILE
        assert await _bot(world) == ("RECONCILING", [])
        assert world.equity.ran
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.parametrize("status", ["ERROR", "EMERGENCY_STOP", "STOPPED", "STARTING"])
async def test_triggers_do_not_touch_stronger_statuses(world: World, status: str) -> None:
    await _set_bot(world, status)
    stream = world.stream()
    await stream.trigger("test")
    assert (await _bot(world))[0] == status


async def test_a_paused_bot_keeps_its_reasons_in_reconciling(world: World) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status="PAUSED", pause_reasons=["MANUAL"]))
    await world.stream().trigger("test")
    assert await _bot(world) == ("RECONCILING", ["MANUAL"])


# --- Fills з потоку ---


async def test_ws_fill_is_recorded_and_reported(world: World) -> None:
    ref = await _entry(world)
    stream = world.stream()
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _settled(world, stream)
        generation, requests = stream.generation, world.equity.requests
        await _place(world, ref)
        await _settled(world, stream)
        assert stream.generation == generation  # жодної аномалії
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    row = await _order(world, ref.id)
    assert (row.state, row.filled_qty) == ("FILLED", QTY)
    assert ("FILLED", "WS") in await _sources(world, ref.id)
    assert await _fill_count(world) == 1
    assert [outcome for _exec, outcome in world.protection.fills] == [FillOutcome.RECORDED]
    assert world.equity.requests >= requests + 2  # fill і баланс
    assert world.protection.positions[-1].position is not None


async def test_duplicate_events_are_harmless(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    ref = await _entry_after_start(world)
    generation = stream.generation
    world.fake.ws_duplicate_next(4)
    await _place(world, ref)
    await _settled(world, stream)
    assert await _fill_count(world) == 1
    assert [outcome for _exec, outcome in world.protection.fills] == [FillOutcome.RECORDED]
    assert stream.generation == generation


async def _entry_after_start(world: World) -> OrderRef:
    """Вхід після старту супервізора: бот уже `RECONCILING`, тож write-ahead тест робить за бота `RUNNING`."""
    status = (await _bot(world))[0]
    await _set_bot(world, "RUNNING")
    ref = await _entry(world)
    await _set_bot(world, status)
    return ref


async def test_a_dropped_fill_is_found_by_the_order_update(running: tuple[World, AccountStream]) -> None:
    """Fill загубився, а ордер біржі каже «виконано»: адресне дозавантаження за символом після черги подій."""
    world, stream = running
    ref = await _entry_after_start(world)
    world.fake.ws_drop_next(1)  # FillUpdate
    await _place(world, ref)
    await _settled(world, stream)
    row = await _order(world, ref.id)
    assert (row.state, row.filled_qty) == ("FILLED", QTY)
    targeted = [c for c in world.fake.calls_to("fetch_executions") if c.args.get("symbol") == SYMBOL]
    assert len(targeted) == 1
    assert [outcome for _exec, outcome in world.protection.fills] == [FillOutcome.RECORDED]


async def test_lost_events_are_backfilled_after_reconnect(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    ref = await _entry_after_start(world)
    first_connected = stream.connected_at_ms
    world.fake.ws_drop_next(4)  # усі події виконання
    await _place(world, ref)
    world.clock.advance(5_000)
    world.fake.ws_disconnect()
    await _until(lambda: stream.connected_at_ms not in (None, first_connected), "реконект")
    await _settled(world, stream)
    row = await _order(world, ref.id)
    assert (row.state, row.filled_qty) == ("FILLED", QTY)
    calls = world.fake.calls_to("fetch_executions")
    # Друге вікно — від горизонту, перевіреного першим дозавантаженням, з перекриттям, а не від «зараз».
    assert calls[-1].args["start_ms"] == FAKE_NOW_MS - FILL_BACKFILL_OVERLAP_MS
    assert world.guard.rechecks == ["private_ws_reconnect", "private_ws_reconnect"]


# --- Розрив і реконект ---


async def test_loss_blocks_entries_and_reconnects_with_backoff(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    token = stream.begin_reconcile()
    assert stream.confirm_reconciled(token)
    assert stream.entries_confirmed
    await _set_bot(world, "RUNNING")
    generation = stream.generation
    world.fake.fail_next("subscribe_private_stream", Fault.unavailable(), times=2)
    world.fake.ws_disconnect()
    await _until(lambda: stream.connected_at_ms is None, "розрив")
    assert not stream.entries_confirmed
    await _until(lambda: stream.connected_at_ms is not None, "реконект")
    await _settled(world, stream)
    # Розрив — тригер, нове підключення — ще один; невдалі спроби між ними покоління не рухають.
    assert stream.generation == generation + 2
    assert await _bot(world) == ("RECONCILING", [])
    base = RECONNECT_BASE_MS
    assert world.sleeps == [base * 3 // 4, base * 2 * 3 // 4, base * 4 * 3 // 4]  # jitter 0.5: d/2 + 0.5·d/2


async def test_backoff_is_capped(world: World) -> None:
    world.jitter = 0.999
    world.fake.fail_next("subscribe_private_stream", Fault.unavailable(), times=12)
    stream = world.stream()
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert max(world.sleeps) <= RECONNECT_CAP_MS
    assert world.sleeps[-1] >= RECONNECT_CAP_MS // 2


async def test_long_outage_is_critical_once_per_interval(world: World) -> None:
    world.fake.fail_next("subscribe_private_stream", Fault.unavailable(), times=40)
    stream = world.stream()
    with capture_logs() as logs:
        task = asyncio.create_task(stream.run())
        try:
            await _until(lambda: stream.connected_at_ms is not None, "підключення")
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    alerts = [e for e in logs if e["event"] == "private_stream_down"]
    assert alerts
    assert {e["log_level"] for e in alerts} == {"critical"}
    assert len(alerts) <= sum(world.sleeps) // 60_000 + 1


# --- Аномалії ---


async def test_fill_of_an_unknown_bot_order_triggers_reconcile(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    generation = stream.generation
    with capture_logs() as logs:
        await world.fake.place_order(
            market(Side.BUY, str(QTY), client_order_id=new_client_order_id(HOST)), priority=RequestPriority.RECONCILE
        )
        await _settled(world, stream)
    assert stream.generation > generation
    assert stream.reconcile_requested.is_set()
    assert any(e["event"] == "fill_unknown_order" for e in logs)
    assert world.protection.fills == []


async def test_fill_of_a_rejected_order_triggers_reconcile(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    ref = await _entry_after_start(world)
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL")
        ref = await transition_order(session, ref, "REJECTED", source="LOCAL", reject_code="NOT_FOUND")
        await session.commit()
    generation = stream.generation
    await _place(world, ref)
    await _settled(world, stream)
    assert stream.generation > generation


async def test_a_failing_handler_triggers_reconcile_and_the_queue_goes_on(
    running: tuple[World, AccountStream], monkeypatch: pytest.MonkeyPatch
) -> None:
    world, stream = running
    ref = await _entry_after_start(world)
    generation = stream.generation

    def broken(**_kwargs: Any) -> None:
        raise RuntimeError("bug")

    monkeypatch.setattr(world.protection, "position_updated", broken)
    with capture_logs() as logs:
        await _place(world, ref)
        await _settled(world, stream)
    assert stream.generation > generation
    assert [e["log_level"] for e in logs if e["event"] == "private_event_handler_failed"] == ["critical"]
    # Подія після зламаного обробника (баланс) оброблена: черга не зупинилась.
    assert (await _order(world, ref.id)).state == "FILLED"
    assert world.equity.requests > 0


# --- OrderUpdate ---


def _far_limit(client_order_id: str) -> PlaceOrderRequest:
    return limit(Side.BUY, str(QTY), "30000", client_order_id=client_order_id)


async def test_ws_acknowledges_a_submitting_order(running: tuple[World, AccountStream]) -> None:
    """WS підтвердив прийняття раніше за відповідь REST: `SUBMITTING → OPEN` з джерелом `WS` і id біржі."""
    world, stream = running
    ref = await _entry_after_start(world)
    assert ref.client_order_id is not None
    ack = await world.fake.place_order(_far_limit(ref.client_order_id), priority=RequestPriority.RECONCILE)
    await _settled(world, stream)
    row = await _order(world, ref.id)
    assert (row.state, row.exchange_order_id) == ("OPEN", ack.exchange_order_id)
    assert (await _sources(world, ref.id))[-1] == ("OPEN", "WS")


async def test_stale_or_fill_status_does_not_move_the_order(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    ref = await _entry_after_start(world)
    await _place(world, ref)
    await _settled(world, stream)
    events = await _sources(world, ref.id)
    generation = stream.generation
    [exchange_order] = [o for o in world.fake.all_orders() if o.client_order_id == ref.client_order_id]
    # Запізнілий «NEW» уже виконаного ордера (пакети WS приходять не по порядку).
    stale_order = type(exchange_order).model_validate(
        {
            **exchange_order.model_dump(),
            "status": ExchangeOrderStatus.NEW,
            "filled_qty": Decimal(0),
            "avg_fill_price": None,
        }
    )
    stale = OrderUpdate(order=stale_order)
    await stream.handle(stale)
    assert await _sources(world, ref.id) == events
    assert stream.generation == generation


async def test_order_update_of_another_symbol_is_an_anomaly(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    ref = await _entry_after_start(world)
    await _place(world, ref)
    await _settled(world, stream)
    [exchange_order] = [o for o in world.fake.all_orders() if o.client_order_id == ref.client_order_id]
    generation = stream.generation
    with capture_logs() as logs:
        await stream.handle(OrderUpdate(order=exchange_order.model_copy(update={"side": Side.SELL})))
    assert stream.generation == generation + 1
    assert [e["log_level"] for e in logs if e["event"] == "order_update_mismatch"] == ["critical"]


async def test_manual_order_update_is_ignored(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    generation = stream.generation
    manual = world.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=QTY, price=Decimal("30000"))
    await stream.handle(OrderUpdate(order=manual))
    assert stream.generation == generation


async def test_order_update_cancels_an_open_order(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    ref = await _entry_after_start(world)
    assert ref.client_order_id is not None
    await world.fake.place_order(_far_limit(ref.client_order_id), priority=RequestPriority.RECONCILE)
    await _settled(world, stream)
    # Скасування без `PENDING_CANCEL` у БД — для бота це скасування біржею (рішення 0027).
    await world.fake.cancel_order(
        symbol=SYMBOL, client_order_id=ref.client_order_id, priority=RequestPriority.PROTECTION
    )
    await _settled(world, stream)
    assert (await _order(world, ref.id)).state == "CANCELED"
    assert (await _sources(world, ref.id))[-1] == ("CANCELED", "WS")


async def test_order_update_after_seen_on_exchange_keeps_the_same_id(world: World) -> None:
    """T3.3: розв'язання вже записало id біржі в `SUBMISSION_UNKNOWN`; WS передає той самий id — `→ OPEN` (`WS`).

    Потік не запущено: подія подається напряму після запису id, без гонки з читачем."""
    ref = await _entry(world)
    assert ref.client_order_id is not None
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL")
        await session.commit()
    assert ref.client_order_id is not None
    ack = await world.fake.place_order(_far_limit(ref.client_order_id), priority=RequestPriority.RECONCILE)
    async with world.sessions() as session:
        await record_exchange_order_id(session, ref, ack.exchange_order_id)
        await session.commit()
    [snapshot] = [o for o in world.fake.all_orders() if o.client_order_id == ref.client_order_id]
    stream = world.stream()
    await stream.handle(OrderUpdate(order=snapshot))
    row = await _order(world, ref.id)
    assert (row.state, row.exchange_order_id) == ("OPEN", ack.exchange_order_id)
    assert (await _sources(world, ref.id))[-1] == ("OPEN", "WS")


# --- Підтвердження покоління ---


async def test_confirmation_needs_the_same_generation_and_a_live_stream(running: tuple[World, AccountStream]) -> None:
    _world, stream = running
    token = stream.begin_reconcile()
    await stream.trigger("test")
    assert not stream.confirm_reconciled(token)  # покоління змінилось під час звірки
    assert not stream.entries_confirmed
    token = stream.begin_reconcile()
    assert stream.confirm_reconciled(token)
    assert stream.entries_confirmed
    assert stream.confirmed_generation == stream.generation


async def test_confirmation_before_the_stream_connects_is_refused(world: World) -> None:
    stream = world.stream()
    token = stream.begin_reconcile()
    assert not stream.confirm_reconciled(token)
    assert not stream.entries_confirmed


async def test_a_reconcile_started_before_the_connection_is_refused(running: tuple[World, AccountStream]) -> None:
    """Звірка, що почалась раніше за підключення (за монотонним часом), не підтверджує покоління."""
    _world, stream = running
    current = stream.begin_reconcile()
    early = ReconcileToken(
        generation=current.generation, started_at_ms=current.started_at_ms, started_mono_ms=current.started_mono_ms - 1
    )
    assert not stream.confirm_reconciled(early)
    assert stream.confirm_reconciled(current)


async def test_a_wall_clock_jump_back_does_not_refuse_the_reconcile(running: tuple[World, AccountStream]) -> None:
    """Рев'ю T3.5 (9): порівняння з підключенням — за монотонним часом, тож стрибок системного годинника назад не
    блокує підтвердження (стрибок сам по собі — тригер `ClockGuard`, окремо)."""
    world, stream = running
    world.clock.jump_wall(-3_600_000)
    assert stream.confirm_reconciled(stream.begin_reconcile())


async def test_status_write_failure_still_blocks_entries(
    running: tuple[World, AccountStream], monkeypatch: pytest.MonkeyPatch
) -> None:
    _world, stream = running
    assert stream.confirm_reconciled(stream.begin_reconcile())

    class _Down:
        def __call__(self) -> Any:
            raise OSError("db down")

    monkeypatch.setattr(stream, "_sessions", _Down())
    with capture_logs() as logs:
        await stream.trigger("test")
    assert not stream.entries_confirmed
    assert [e["log_level"] for e in logs if e["event"] == "reconcile_trigger_not_recorded"] == ["critical"]


# --- Знімний блок входів (T5.1, частина 3/3) ---


async def test_a_hold_blocks_entries_until_released_and_a_new_reconcile_confirms(
    running: tuple[World, AccountStream],
) -> None:
    """Блок нагляду акаунта знімається, але входи відкриває лише нова підтверджена звірка: зняття — тригер
    (нове покоління, боти → `RECONCILING`), тож звірка, що почалась до зняття, нічого не підтверджує."""
    world, stream = running
    assert stream.confirm_reconciled(stream.begin_reconcile())
    stream.hold_entries("task_died:stream")
    assert stream.entries_held == frozenset({"task_died:stream"})
    assert not stream.entries_confirmed
    during = stream.begin_reconcile()
    assert not stream.confirm_reconciled(during)
    generation = stream.generation
    await stream.release_entries("task_died:stream")
    assert stream.entries_held == frozenset()
    assert stream.generation == generation + 1
    assert await _bot(world) == ("RECONCILING", [])
    assert not stream.entries_confirmed
    assert not stream.confirm_reconciled(during)  # звірка часу блоку
    assert stream.confirm_reconciled(stream.begin_reconcile())
    assert stream.entries_confirmed


async def test_every_hold_must_be_released(running: tuple[World, AccountStream]) -> None:
    _world, stream = running
    stream.hold_entries("task_died:stream")
    stream.hold_entries("task_died:emergency")
    stream.hold_entries("task_died:stream")  # повтор тієї самої причини — одна причина
    await stream.release_entries("task_died:stream")
    assert stream.entries_held == frozenset({"task_died:emergency"})
    assert not stream.confirm_reconciled(stream.begin_reconcile())
    await stream.release_entries("task_died:emergency")
    assert stream.confirm_reconciled(stream.begin_reconcile())


async def test_releasing_an_absent_hold_changes_nothing(running: tuple[World, AccountStream]) -> None:
    _world, stream = running
    assert stream.confirm_reconciled(stream.begin_reconcile())
    generation = stream.generation
    with capture_logs() as logs:
        await stream.release_entries("task_died:never")
    assert stream.generation == generation
    assert stream.entries_confirmed
    assert [e["log_level"] for e in logs if e["event"] == "entries_release_unknown"] == ["warning"]


async def test_a_release_does_not_lift_a_permanent_block(running: tuple[World, AccountStream]) -> None:
    """`block_entries` (годинник, монітор лімітів) діє до рестарту: зняття блоку нагляду його не скасовує."""
    _world, stream = running
    stream.block_entries("clock_guard_stopped")
    stream.hold_entries("task_died:stream")
    await stream.release_entries("task_died:stream")
    assert not stream.confirm_reconciled(stream.begin_reconcile())
    assert not stream.entries_confirmed


# --- Годинник ---


async def test_clock_jump_triggers_every_account(world: World) -> None:
    first, second = world.stream(), world.stream()
    handler = clock_jump_handler([first, second])
    await handler(ClockJump(skew_ms=4_000, wall_delta_ms=5_000, mono_delta_ms=1_000, epoch=1))
    assert (first.generation, second.generation) == (2, 2)
    assert await _bot(world) == ("RECONCILING", [])


async def test_a_dead_clock_guard_blocks_entries_for_good(running: tuple[World, AccountStream]) -> None:
    _world, stream = running

    class _Guard:
        async def run(self, *, on_jump: Any = None, sleep: Any = None) -> None:
            raise RuntimeError("bug in clock")

    with capture_logs() as logs, pytest.raises(RuntimeError):
        await guard_clock(_Guard(), [stream])
    assert [e["log_level"] for e in logs if e["event"] == "clock_guard_stopped"] == ["critical"]
    assert not stream.confirm_reconciled(stream.begin_reconcile())
    assert not stream.entries_confirmed


async def test_a_cancelled_clock_guard_is_a_shutdown(running: tuple[World, AccountStream]) -> None:
    _world, stream = running
    generation = stream.generation

    class _Guard:
        async def run(self, *, on_jump: Any = None, sleep: Any = None) -> None:
            await asyncio.Event().wait()

    task = asyncio.create_task(guard_clock(_Guard(), [stream]))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stream.generation == generation
    assert stream.confirm_reconciled(stream.begin_reconcile())


# --- Рев'ю T3.5: зауваження 1–14 ---


async def test_a_stopped_supervisor_blocks_entries(world: World) -> None:
    """(1) Скасований `run()` — потік ніхто не читає: входи заблоковано, хоча покоління було підтверджене."""
    stream = world.stream()
    task = asyncio.create_task(stream.run())
    await _until(lambda: stream.connected_at_ms is not None, "підключення")
    assert stream.confirm_reconciled(stream.begin_reconcile())
    assert stream.entries_confirmed
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not stream.entries_confirmed
    assert stream.connected_at_ms is None
    assert not stream.confirm_reconciled(stream.begin_reconcile())


async def test_loss_blocks_entries_even_while_the_dispatcher_is_busy(
    running: tuple[World, AccountStream], monkeypatch: pytest.MonkeyPatch
) -> None:
    """(2) Розрив фіксує читач синхронно: диспетчер, що завис на записі статусу, не відкладає блок входів."""
    world, stream = running
    assert stream.confirm_reconciled(stream.begin_reconcile())
    gate = asyncio.Event()

    async def stuck(_reason: str) -> None:
        await gate.wait()

    monkeypatch.setattr(stream, "_record", stuck)
    generation = stream.generation
    world.fake.ws_disconnect()
    await _until(lambda: stream.connected_at_ms is None, "розрив у читача")
    assert stream.generation > generation
    assert not stream.entries_confirmed
    gate.set()


async def test_backfill_does_not_hold_up_ws_fills(world: World) -> None:
    """(2) REST-дозавантаження — окрема задача: WS-fill записується, поки дозавантаження стоїть."""
    ref = await _entry(world)
    gate = asyncio.Event()
    original = world.fake.fetch_executions

    async def slow(**kwargs: Any) -> list[ExchangeFill]:
        await gate.wait()
        return await original(**kwargs)

    world.fake.fetch_executions = slow  # type: ignore[method-assign]
    stream = world.stream()
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _place(world, ref)
        await _until(_fills_recorded(world, 1), "WS-fill при завислому дозавантаженні")
        assert [outcome for _exec, outcome in world.protection.fills] == [FillOutcome.RECORDED]
    finally:
        gate.set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


def _fills_recorded(world: World, n: int) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        return await _fill_count(world) >= n

    return check


async def _snapshot(world: World, client_order_id: str) -> Any:
    [order] = [o for o in world.fake.all_orders() if o.client_order_id == client_order_id]
    return order


async def test_a_lost_race_is_retried_on_the_fresh_row(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """(3a) WS «New» прочитав `SUBMITTING`, а `submission` тим часом записав `SUBMISSION_UNKNOWN`: факт біржі не
    губиться — повтор на свіжому рядку дає `SUBMISSION_UNKNOWN → OPEN` з id біржі."""
    ref = await _entry(world)
    assert ref.client_order_id is not None
    await world.fake.place_order(_far_limit(ref.client_order_id), priority=RequestPriority.RECONCILE)
    snapshot = await _snapshot(world, ref.client_order_id)
    stream = world.stream()
    original = reconcile_orders.find_account_order  # спільне правило потоку й REST-звірки (T4.5)
    raced: list[bool] = []

    async def racing(session: AsyncSession, account_id: uuid.UUID, order: Any) -> Order | None:
        row = await original(session, account_id, order)
        if not raced:
            raced.append(True)
            async with world.sessions() as other:
                await transition_order(other, ref, "SUBMISSION_UNKNOWN", source="LOCAL")
                await other.commit()
        return row

    monkeypatch.setattr(reconcile_orders, "find_account_order", racing)
    generation = stream.generation
    await stream.handle(OrderUpdate(order=snapshot))
    row = await _order(world, ref.id)
    assert (row.state, row.exchange_order_id) == ("OPEN", snapshot.exchange_order_id)
    assert (await _sources(world, ref.id))[-2:] == [("SUBMISSION_UNKNOWN", "LOCAL"), ("OPEN", "WS")]
    assert stream.generation == generation


async def test_ioc_cancel_before_the_rest_ack(world: World) -> None:
    """(3b) «Cancelled» прийшов раніше за відповідь REST: `SUBMITTING → OPEN → CANCELED`, обидва ребра — з WS."""
    ref = await _entry(world)
    assert ref.client_order_id is not None
    await world.fake.place_order(_far_limit(ref.client_order_id), priority=RequestPriority.RECONCILE)
    await world.fake.cancel_order(
        symbol=SYMBOL, client_order_id=ref.client_order_id, priority=RequestPriority.PROTECTION
    )
    snapshot = await _snapshot(world, ref.client_order_id)
    await world.stream().handle(OrderUpdate(order=snapshot))
    row = await _order(world, ref.id)
    assert (row.state, row.exchange_order_id) == ("CANCELED", snapshot.exchange_order_id)
    assert (await _sources(world, ref.id))[-2:] == [("OPEN", "WS"), ("CANCELED", "WS")]


@pytest.mark.parametrize("path", [("SUBMISSION_UNKNOWN", "REJECTED"), ()], ids=["rejected", "created"])
async def test_exchange_fact_for_an_order_that_never_was_is_an_anomaly(world: World, path: tuple[str, ...]) -> None:
    """(3c) Ордер «не знайдено → REJECTED» (або ще `CREATED`), а біржа його має: CRITICAL і звірка."""
    order = NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=world.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="BUY",
        order_type="LIMIT",
        reduce_only=False,
        qty=QTY,
        price=Decimal("30000"),
    )
    permit = None if order.reduce_only else permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    if path:
        ref = await begin_submission(world.sessions, ref, permit=permit)
        async with world.sessions() as session:
            ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL")
            ref = await transition_order(session, ref, "REJECTED", source="LOCAL", reject_code="NOT_FOUND")
            await session.commit()
    assert ref.client_order_id is not None
    await world.fake.place_order(_far_limit(ref.client_order_id), priority=RequestPriority.RECONCILE)
    stream = world.stream()
    generation = stream.generation
    with capture_logs() as logs:
        await stream.handle(OrderUpdate(order=await _snapshot(world, ref.client_order_id)))
    assert stream.generation == generation + 1
    assert [e["log_level"] for e in logs if e["event"] == "order_update_contradicts_state"] == ["critical"]
    assert (await _order(world, ref.id)).state == ref.state


async def test_dropped_fill_of_an_exchange_stop_loss_is_backfilled(running: tuple[World, AccountStream]) -> None:
    """(4) SL спрацював на біржі (ордер біржі без `orderLinkId`), його execution загубився: `OrderUpdate` «Filled»
    дає адресне дозавантаження — fill закриття (збиток) у БД."""
    world, stream = running
    ref = await _entry_after_start(world)
    await _place(world, ref)
    await _settled(world, stream)
    await world.fake.set_position_protection(
        PositionProtection(symbol=SYMBOL, position_side=PositionSide.LONG, stop_loss=Decimal("59000"))
    )
    await _settled(world, stream)
    world.clock.advance(60_000)
    world.fake.ws_drop_next(2)  # «Triggered» і FillUpdate спрацювання SL; лишається «Filled»
    world.fake.set_price(SYMBOL, last=Decimal("58900"), mark=Decimal("58900"))
    await _settled(world, stream)
    assert await _fill_count(world) == 2
    assert any(c.args.get("symbol") == SYMBOL for c in world.fake.calls_to("fetch_executions"))
    assert [outcome for _exec, outcome in world.protection.fills] == [FillOutcome.RECORDED] * 2


async def test_unresolved_fill_lag_triggers_reconcile(running: tuple[World, AccountStream]) -> None:
    """(5) Адресне дозавантаження не знайшло виконання (REST запізнюється): не тихий warning, а звірка."""
    world, stream = running
    ref = await _entry_after_start(world)

    async def empty(**_kwargs: Any) -> list[ExchangeFill]:
        return []

    world.fake.fetch_executions = empty  # type: ignore[method-assign]
    world.fake.ws_drop_next(1)  # FillUpdate
    generation = stream.generation
    with capture_logs() as logs:
        await _place(world, ref)
        await _settled(world, stream)
    assert stream.generation == generation + 1
    assert [e["log_level"] for e in logs if e["event"] == "fills_lag_unresolved"] == ["error"]


async def test_a_failed_first_backfill_keeps_its_window_and_is_retried(world: World) -> None:
    """(6) Перше дозавантаження впало: повтор з backoff — з того самого старту, а не від новішого WS-fill."""
    world.fake.fail_next("fetch_executions", Fault.unavailable())
    stream = world.stream()
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: len(world.fake.calls_to("fetch_executions")) >= 2, "повтор дозавантаження")
        await _settled(world, stream)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    first, second = world.fake.calls_to("fetch_executions")[:2]
    assert first.args["start_ms"] == second.args["start_ms"]
    assert world.sleeps == [RECONNECT_BASE_MS * 3 // 4]


async def _reconnect(world: World, stream: AccountStream) -> None:
    connected = stream.connected_at_ms
    world.fake.ws_disconnect()
    await _until(lambda: stream.connected_at_ms not in (None, connected), "реконект")


async def test_a_flapping_stream_keeps_backing_off(running: tuple[World, AccountStream]) -> None:
    """(7) Потік підключається й одразу падає: серія спроб не скидається, backoff росте. Стабільне з'єднання
    (≥ `STABLE_CONNECTION_MS`) починає нову серію."""
    world, stream = running
    for _ in range(4):
        await _reconnect(world, stream)
    assert world.sleeps == sorted(world.sleeps)
    assert len(set(world.sleeps)) == 4
    world.clock.advance(STABLE_CONNECTION_MS)
    await _reconnect(world, stream)
    assert world.sleeps[-1] == RECONNECT_BASE_MS * 3 // 4


async def test_a_deadlock_while_recording_the_trigger_is_retried(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """(8) `40P01` при записі статусів — повтор, а не CRITICAL."""
    from app.trading.bot_status import mark_account_reconciling as original

    failed: list[bool] = []

    class _Deadlock(Exception):
        sqlstate = "40P01"

    async def flaky(session: AsyncSession, account_id: uuid.UUID, **kwargs: Any) -> Any:
        if not failed:
            failed.append(True)
            raise DBAPIError("UPDATE bots", None, _Deadlock())
        return await original(session, account_id, **kwargs)

    monkeypatch.setattr("app.reconcile.stream.mark_account_reconciling", flaky)
    with capture_logs() as logs:
        await world.stream().trigger("test")
    assert await _bot(world) == ("RECONCILING", [])
    assert not any(e["event"] == "reconcile_trigger_not_recorded" for e in logs)


async def test_order_update_with_another_client_order_id_is_an_anomaly(running: tuple[World, AccountStream]) -> None:
    """(14) Ордер знайдено за id біржі, а `clientOrderId` події інший — CRITICAL і звірка."""
    world, stream = running
    ref = await _entry_after_start(world)
    assert ref.client_order_id is not None
    await _place(world, ref)
    await _settled(world, stream)
    snapshot = await _snapshot(world, ref.client_order_id)
    other = type(snapshot).model_validate({**snapshot.model_dump(), "client_order_id": new_client_order_id(HOST)})
    generation = stream.generation
    with capture_logs() as logs:
        await stream.handle(OrderUpdate(order=other))
    assert stream.generation == generation + 1
    assert [e["log_level"] for e in logs if e["event"] == "order_update_mismatch"] == ["critical"]


# --- Повторне рев'ю T3.5 ---


async def test_a_fill_that_failed_to_record_keeps_its_window(world: World) -> None:
    """Fill дозавантаження не записався: горизонт не зсувається повз нього — наступне підключення повторює вікно від
    його `ts_ms` з перекриттям, без циклу backoff."""
    ref = await _entry(world)
    assert ref.client_order_id is not None
    await _place(world, ref)  # підписника ще немає: подія WS губиться, fill лише в REST
    [real] = await world.fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0)
    broken = real.model_copy(update={"side": Side.SELL})  # суперечить ордеру — `FillMismatch`
    world.clock.advance(600_000)
    calls: list[int] = []

    async def executions(*, start_ms: int, **_kwargs: Any) -> list[ExchangeFill]:
        calls.append(start_ms)
        return [broken]

    world.fake.fetch_executions = executions  # type: ignore[method-assign]
    stream = world.stream()
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _settled(world, stream)
        assert world.sleeps == []  # без повтору в циклі
        await _reconnect(world, stream)
        await _settled(world, stream)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert calls[1] == broken.ts_ms - FILL_BACKFILL_OVERLAP_MS


async def test_a_fill_of_a_rejected_order_is_backfilled_with_the_anomaly(running: tuple[World, AccountStream]) -> None:
    """Ордер «не знайдено → REJECTED» виконався, execution загубився: тригер і дозавантаження його fills."""
    world, stream = running
    ref = await _entry_after_start(world)
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL")
        ref = await transition_order(session, ref, "REJECTED", source="LOCAL", reject_code="NOT_FOUND")
        await session.commit()
    generation = stream.generation
    world.fake.ws_drop_next(1)  # FillUpdate
    await _place(world, ref)
    await _settled(world, stream)
    assert stream.generation > generation
    assert await _fill_count(world) == 1


async def test_a_late_status_write_does_not_undo_a_confirmed_reconcile(running: tuple[World, AccountStream]) -> None:
    """Диспетчер запізнився із записом статусів, а звірка вже підтвердила це покоління й випустила ботів."""
    world, stream = running
    generation = stream.generation
    assert stream.confirm_reconciled(stream.begin_reconcile())
    await _set_bot(world, "RUNNING")
    await stream.handle(_Lost(reason="late", generation=generation))
    assert (await _bot(world))[0] == "RUNNING"
    assert stream.entries_confirmed


async def test_a_backfill_that_keeps_failing_is_critical(world: World) -> None:
    world.fake.fail_next("fetch_executions", Fault.unavailable(), times=BACKFILL_ALERT_FAILURES)
    stream = world.stream()
    with capture_logs() as logs:
        task = asyncio.create_task(stream.run())
        try:
            await _until(
                lambda: len(world.fake.calls_to("fetch_executions")) > BACKFILL_ALERT_FAILURES, "повтори дозавантаження"
            )
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert [e["log_level"] for e in logs if e["event"] == "fills_backfill_failing"] == ["critical"]


async def test_a_second_concurrent_run_is_refused(running: tuple[World, AccountStream]) -> None:
    _world, stream = running
    with pytest.raises(RuntimeError, match="уже працює"):
        await stream.run()
    assert stream.entries_confirmed or stream.connected_at_ms is not None  # перший run() далі працює


# --- T3.10: вихід, урізаний біржею до розміру позиції (`docs/bybit-assumptions.md`, розділ 3) ---

POSITION_QTY = Decimal("0.004")


async def _truncated_exit(world: World) -> OrderRef:
    """Позиція 0,004 (ручна, на біржі) і reduceOnly-вихід бота на 0,010 у `SUBMITTING`."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=POSITION_QTY)
    order = NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=world.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="SELL",
        order_type="MARKET",
        reduce_only=True,
        qty=QTY,
    )
    permit = None if order.reduce_only else permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    return await begin_submission(world.sessions, ref, permit=permit)


async def _send_exit(world: World, ref: OrderRef) -> None:
    assert ref.client_order_id is not None
    await world.fake.place_order(
        market(Side.SELL, str(QTY), client_order_id=ref.client_order_id, reduce_only=True),
        priority=RequestPriority.PROTECTION,
    )


async def _last_payload(world: World, order_id: uuid.UUID) -> dict[str, Any]:
    async with world.sessions() as session:
        payload = (
            await session.execute(
                select(OrderEvent.payload)
                .where(OrderEvent.order_id == order_id)
                .order_by(OrderEvent.id.desc())
                .limit(1)
            )
        ).scalar_one()
    assert isinstance(payload, dict)
    return payload


async def test_an_exit_truncated_by_the_exchange_is_filled(running: tuple[World, AccountStream]) -> None:
    """Fill приходить раніше за статус: fills (0,004) < `qty` наміру (0,010) → `PARTIALLY_FILLED`; `Filled` біржі з
    урізаною `qty` закриває ордер (`WS`), `qty` наміру лишається, урізання — у події."""
    world, stream = running
    ref = await _truncated_exit(world)
    await _settled(world, stream)
    generation = stream.generation
    await _send_exit(world, ref)
    await _settled(world, stream)
    row = await _order(world, ref.id)
    assert (row.state, row.qty, row.filled_qty) == ("FILLED", QTY, POSITION_QTY)
    assert [state for state, _src in await _sources(world, ref.id)][-2:] == ["PARTIALLY_FILLED", "FILLED"]
    assert (await _sources(world, ref.id))[-1] == ("FILLED", "WS")
    assert (await _last_payload(world, ref.id))["exchange_qty"] == str(POSITION_QTY)
    assert stream.generation == generation


async def test_a_truncated_exit_whose_fill_was_lost_is_filled_after_the_backfill(
    running: tuple[World, AccountStream],
) -> None:
    """Fill загубився: статус `Filled` приходить першим і ще нічого не закриває; дозавантаження fills за символом —
    і той самий статус застосовується знову."""
    world, stream = running
    ref = await _truncated_exit(world)
    await _settled(world, stream)
    world.fake.ws_drop_next(1)  # FillUpdate виходу
    await _send_exit(world, ref)
    await _settled(world, stream)
    await _until(lambda: _state_is(world, ref.id, "FILLED"), "закриття урізаного виходу")
    row = await _order(world, ref.id)
    assert (row.qty, row.filled_qty) == (QTY, POSITION_QTY)
    assert (await _sources(world, ref.id))[-1] == ("FILLED", "WS")
    assert await _fill_count(world) == 2  # ручний вхід і вихід


async def _state_is(world: World, order_id: uuid.UUID, state: str) -> bool:
    return (await _order(world, order_id)).state == state


async def test_a_filled_entry_with_another_qty_is_left_to_fills(running: tuple[World, AccountStream]) -> None:
    """Лише reduceOnly: `Filled` входу з меншою `qty`, ніж намір, стану не змінює (його веде fills / звірка)."""
    world, stream = running
    ref = await _entry_after_start(world)
    await world.fake.place_order(
        market(Side.BUY, "0.004", client_order_id=ref.client_order_id), priority=RequestPriority.RECONCILE
    )
    await _settled(world, stream)
    row = await _order(world, ref.id)
    assert (row.state, row.filled_qty) == ("PARTIALLY_FILLED", Decimal("0.004"))


async def test_a_truncated_exit_is_not_filled_while_its_fills_never_arrive(
    running: tuple[World, AccountStream],
) -> None:
    """Рев'ю T3.10: головна властивість правила — без fills статус біржі ордер не закриває; лаг — звірка."""
    world, stream = running
    ref = await _truncated_exit(world)
    await _settled(world, stream)

    async def empty(**_kwargs: Any) -> list[ExchangeFill]:
        return []

    world.fake.fetch_executions = empty  # type: ignore[method-assign]
    world.fake.ws_drop_next(1)  # FillUpdate виходу
    generation = stream.generation
    with capture_logs() as logs:
        await _send_exit(world, ref)
        await _settled(world, stream)
    row = await _order(world, ref.id)
    assert (row.state, row.filled_qty) == ("SUBMITTING", Decimal(0))
    assert stream.generation == generation + 1
    assert [e["log_level"] for e in logs if e["event"] == "fills_lag_unresolved"] == ["error"]


async def test_a_truncated_exit_is_filled_when_the_ws_fill_lands_while_rest_fails(
    running: tuple[World, AccountStream],
) -> None:
    """Рев'ю T3.10, №1: статус `Filled` прийшов раніше за fill; адресне дозавантаження впало, але WS-fill тим часом
    записано — статус застосовується ще раз, ордер не застрягає в `PARTIALLY_FILLED`."""
    world, stream = running
    ref = await _truncated_exit(world)
    await _settled(world, stream)
    world.fake.ws_drop_next(4)  # fill, ордер, позиція, баланс виходу — подаємо самі в потрібному порядку
    await _send_exit(world, ref)
    await _settled(world, stream)
    [fill] = [
        f
        for f in await world.fake.fetch_executions(start_ms=0, priority=RequestPriority.RECONCILE)
        if f.client_order_id == ref.client_order_id
    ]
    [snapshot] = [o for o in world.fake.all_orders() if o.client_order_id == ref.client_order_id]

    async def ws_fill_then_failure(**_kwargs: Any) -> list[ExchangeFill]:
        await stream.handle(FillUpdate(fill=fill))
        raise ExchangeUnavailable("execution/list: 503")

    world.fake.fetch_executions = ws_fill_then_failure  # type: ignore[method-assign]
    await stream.handle(OrderUpdate(order=snapshot))
    await _until(lambda: _state_is(world, ref.id, "FILLED"), "закриття урізаного виходу")
    row = await _order(world, ref.id)
    assert (row.qty, row.filled_qty) == (QTY, POSITION_QTY)


async def test_a_duplicated_truncated_exit_is_filled_once(running: tuple[World, AccountStream]) -> None:
    world, stream = running
    ref = await _truncated_exit(world)
    await _settled(world, stream)
    generation = stream.generation
    world.fake.ws_duplicate_next(4)
    await _send_exit(world, ref)
    await _settled(world, stream)
    assert (await _order(world, ref.id)).state == "FILLED"
    assert [state for state, _src in await _sources(world, ref.id)].count("FILLED") == 1
    assert await _fill_count(world) == 2
    assert stream.generation == generation


async def test_a_truncated_exit_with_a_cancel_in_flight_is_filled(world: World) -> None:
    """Скасування в польоті: `PENDING_CANCEL → PARTIALLY_FILLED → FILLED` (події подаються напряму, без гонки)."""
    ref = await _truncated_exit(world)
    assert ref.client_order_id is not None
    ack = await world.fake.place_order(
        market(Side.SELL, str(QTY), client_order_id=ref.client_order_id, reduce_only=True),
        priority=RequestPriority.PROTECTION,
    )
    async with world.sessions() as session:
        ref = await transition_order(
            session, ref, "OPEN", source="REST", reason="ack", exchange_order_id=ack.exchange_order_id
        )
        ref = await transition_order(session, ref, "PENDING_CANCEL", source="LOCAL", reason="cancel")
        await session.commit()
    [fill] = [
        f
        for f in await world.fake.fetch_executions(start_ms=0, priority=RequestPriority.RECONCILE)
        if f.client_order_id == ref.client_order_id
    ]
    [snapshot] = [o for o in world.fake.all_orders() if o.client_order_id == ref.client_order_id]
    stream = world.stream()
    await stream.handle(FillUpdate(fill=fill))
    await stream.handle(OrderUpdate(order=snapshot))
    states = [state for state, _src in await _sources(world, ref.id)]
    assert states[-3:] == ["PENDING_CANCEL", "PARTIALLY_FILLED", "FILLED"]
