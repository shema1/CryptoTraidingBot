"""Chaos-сценарії 1–8 на `FakeExchangeAdapter` (ТЗ §18.2, T4.7).

Після відновлення кожен сценарій перевіряє інваріанти `tests/chaos/invariants.py`.
Доставка в Telegram — задача T5.6: тут фіксується рівень логу, який сповіщення має мати.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any, cast

import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy import func, insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.api.models import AUDIT_ACTION_RISK_HALTED_RELEASE
from app.core.clock import FakeClock
from app.core.config import Settings
from app.data.time_sync import CLOCK_JUMP_LIMIT_MS, JUMP_CHECK_INTERVAL_MS, ClockBlockReason, ClockGuard
from app.exchange.accounts import run_startup_key_checks
from app.exchange.bybit import ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.errors import ExchangeTimeout, RateLimited
from app.exchange.fake import Fault
from app.exchange.key_check import ApiKeyInfo
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import EndpointGroup, RequestPriority, limit_breach_from_response
from app.exchange.types import PlaceOrderRequest, PositionSide, Side
from app.protection.emergency import (
    EmergencyReleaseRefused,
    EmergencyStop,
    load_active_run,
    release_emergency_stop,
    reopen_completed_run,
    request_emergency_stop,
    stop_released_bots,
)
from app.protection.manager import ProtectionManager, ProtectionPolicy
from app.protection.positions import apply_fill, mark_protected
from app.reconcile.stream import AccountStream
from app.risk.models import EmergencyRun, SystemState
from app.risk.monitor import release_halted
from app.trading.bot_status import mark_process_start
from app.trading.fills import FillOutcome, ingest_fill
from app.trading.models import Bot, Fill, Order, Position
from app.trading.order_state import NewOrder, OrderConflict, OrderRef, begin_submission, create_order, transition_order
from app.trading.submission import (
    ResolutionOutcome,
    SubmissionPolicy,
    SubmitOutcome,
    SubmitResult,
    abandon_created,
    order_request,
    resolve_unknown,
    submit_order,
)
from tests.chaos.invariants import assert_recovered
from tests.chaos.stand import (
    ACCOUNT_B,
    HOST,
    Crash,
    CrashingAdapter,
    EmergencyEnv,
    ParkedSleeper,
    account_lane,
    completed_run,
    make_emergency_env,
    manual_position,
    mark_reconciled,
    opened_limiter,
    release_audit,
    wait_until_parked,
)
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_audit, make_bot, make_model
from tests.exchange.factories import SYMBOL, make_fake, market
from tests.permits import permit_for
from tests.protection.harness import TIMEOUT_MS, Equity, Harness, Waker, make_harness
from tests.protection.world import created_order
from tests.reconcile.test_startup import World as StartupWorld
from tests.reconcile.test_stream import World as StreamWorld

pytestmark = [pytest.mark.chaos, pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
ESCALATION_MS = 60_000
SUBMISSION = SubmissionPolicy(recv_window_ms=5_000, escalation_ms=ESCALATION_MS)
QTY = D("0.010")


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


async def _until_real(condition: Callable[[], Awaitable[bool]]) -> None:
    for _ in range(500):
        if await condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("умова не настала")


def _tick(clock: FakeClock) -> Callable[[int], Awaitable[None]]:
    async def sleep(ms: int) -> None:
        clock.advance(ms)
        await asyncio.sleep(0)

    return sleep


async def _order_row(sessions: async_sessionmaker[AsyncSession], order_id: uuid.UUID) -> Order:
    async with sessions() as session:
        return (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()


async def _ingest_new(harness: Harness) -> None:
    for fill in await harness.fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0):
        result = await ingest_fill(harness.world.sessions, account_id=harness.world.account, fill=fill, source="REST")
        if result.outcome is FillOutcome.RECORDED:
            harness.ppm.fill_recorded(account_id=harness.world.account, fill=fill, result=result)
    await harness.settle()


def _recovered(
    sessions: async_sessionmaker[AsyncSession],
    fake: object,
    *,
    account_id: uuid.UUID,
    bot_id: uuid.UUID,
    clock: FakeClock,
    **kwargs: object,
) -> Awaitable[None]:
    return assert_recovered(
        sessions,
        fake,  # type: ignore[arg-type]
        account_id=account_id,
        bot_id=bot_id,
        now_ms=clock.now_ms(),
        escalation_ms=ESCALATION_MS,
        protection_timeout_ms=TIMEOUT_MS,
        **kwargs,  # type: ignore[arg-type]
    )


# --- 1. kill -9 між SUBMITTING і відповіддю ---


async def test_kill_after_the_exchange_applied_the_order_does_not_send_it_again(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Біржа виконала ордер, процес помер до запису відповіді. Рестарт знаходить той самий clientOrderId."""
    h = await make_harness(engine, fake_clock)
    ref, permit = await created_order(h.world, side="BUY", qty="0.010", reduce_only=False, sl="59000", tp="62000")
    ref = await begin_submission(h.world.sessions, ref, permit=permit)
    row = await _order_row(h.world.sessions, ref.id)
    h.fake.fail_next("place_order", Fault.timeout(applied=True))
    with pytest.raises(ExchangeTimeout):
        await h.fake.place_order(order_request(row), priority=RequestPriority.RECONCILE)

    resolution = await resolve_unknown(
        h.world.sessions,
        h.fake,
        ref.id,
        policy=SUBMISSION,
        sleeper=_tick(fake_clock),
        process_restarted=True,
    )
    assert resolution.outcome is ResolutionOutcome.FOUND
    await _ingest_new(h)
    assert len(h.fake.calls_to("place_order")) == 1
    await _recovered(
        h.world.sessions,
        h.fake,
        account_id=h.world.account,
        bot_id=h.world.bot,
        clock=fake_clock,
        expect_bot="RUNNING",
        entries_blocked=False,
    )


async def test_kill_before_the_request_left_rejects_the_entry_without_a_position(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Коміт `SUBMITTING` уже є, `place_order` не викликався: вхід не повторюється, позиції немає."""
    h = await make_harness(engine, fake_clock)
    ref, permit = await created_order(h.world, side="BUY", qty="0.010", reduce_only=False, sl="59000")
    await begin_submission(h.world.sessions, ref, permit=permit)
    resolution = await resolve_unknown(
        h.world.sessions,
        h.fake,
        ref.id,
        policy=SUBMISSION,
        sleeper=_tick(fake_clock),
        process_restarted=True,
    )
    assert resolution.outcome is ResolutionOutcome.NOT_FOUND
    assert h.fake.calls_to("place_order") == []
    await _recovered(
        h.world.sessions,
        h.fake,
        account_id=h.world.account,
        bot_id=h.world.bot,
        clock=fake_clock,
        expect_bot="RUNNING",
        entries_blocked=False,
    )


# --- 2. обрив мережі ---


async def test_network_drop_during_entry_and_during_stop_change(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Обрив після того, як біржа виконала дію: вхід через `submit_order` і підтягування вже стоячого SL."""
    h = await make_harness(engine, fake_clock)
    ref, permit = await created_order(h.world, side="BUY", qty="0.010", reduce_only=False, sl="59000")
    h.fake.fail_next("place_order", Fault.unavailable(applied=True))
    reasons: list[str] = []

    async def reconcile(reason: str) -> None:
        reasons.append(reason)

    dropped = await submit_order(
        h.world.sessions,
        h.fake,
        ref,
        priority=RequestPriority.RECONCILE,
        policy=SUBMISSION,
        sleeper=_tick(fake_clock),
        host_id=HOST,
        permit=permit,
        reconcile=reconcile,
    )
    assert dropped.outcome is SubmitOutcome.FOUND
    assert reasons == ["submission_unknown"]
    assert len(h.fake.calls_to("place_order")) == 1
    await _ingest_new(h)
    assert (await h.position()).protection_status == "PROTECTED"
    assert (await h.position()).sl_price == D("59000")

    h.fake.fail_next("set_position_protection", Fault.unavailable(applied=True))
    tightened = await h.ppm.tighten_stop_loss(SYMBOL, D("59500"))
    await h.settle()
    assert tightened is False
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss == D("59500")

    async def confirmed() -> bool:
        return (await h.position()).sl_price == D("59500")

    await _until_real(confirmed)
    await h.settle()
    await _recovered(
        h.world.sessions,
        h.fake,
        account_id=h.world.account,
        bot_id=h.world.bot,
        clock=fake_clock,
        expect_bot="RUNNING",
        entries_blocked=False,
    )


# --- 3 і 4. потік: дублі, пропуски, реконект, частковий fill ---


async def _running_stream(
    engine: AsyncEngine, clock: FakeClock
) -> tuple[StreamWorld, AccountStream, ProtectionManager]:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model)
    world = StreamWorld(
        sessions=async_sessionmaker(engine, expire_on_commit=False),
        engine=engine,
        account=account,
        bot=bot,
        fake=make_fake(),
        clock=clock,
    )
    ppm = ProtectionManager(
        sessions=world.sessions,
        adapter=world.fake,
        account_id=world.account,
        policy=ProtectionPolicy(timeout_ms=TIMEOUT_MS, retry_ms=5_000),
        submission_policy=SUBMISSION,
        host_id=HOST,
        sleeper=world.sleep,
        equity=Equity(),
        emergency=Waker(),
    )
    stream = AccountStream(
        world.sessions,
        world.fake,
        account_id=world.account,
        clock=world.guard,
        equity=world.equity,
        protection=ppm,
        sleep=world.sleep,
        jitter=lambda: world.jitter,
    )
    return world, stream, ppm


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


async def _settled(world: StreamWorld, stream: AccountStream) -> None:
    await _until(lambda: all(n == 0 for n in world.fake.pending_stream_events()) and stream.idle, "обробка подій")


async def _fill_count(world: StreamWorld) -> int:
    async with world.sessions() as session:
        return (
            await session.execute(select(func.count()).select_from(Fill).where(Fill.account_id == world.account))
        ).scalar_one()


async def _bot_status(world: StreamWorld | StartupWorld) -> str:
    async with world.sessions() as session:
        return (await session.execute(select(Bot.status).where(Bot.id == world.bot))).scalar_one()


async def _set_bot(world: StreamWorld | StartupWorld, status: str) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status=status))


async def _place_protected_entry(world: StreamWorld) -> None:
    status = await _bot_status(world)
    await _set_bot(world, "RUNNING")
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
        sl_price=D("59000"),
        tp_price=D("62000"),
    )
    permit = permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    ref = await begin_submission(world.sessions, ref, permit=permit)
    await _set_bot(world, status)
    assert ref.client_order_id is not None
    await world.fake.place_order(
        market(Side.BUY, "0.010", stop_loss="59000", take_profit="62000", client_order_id=ref.client_order_id),
        priority=RequestPriority.RECONCILE,
    )


async def test_duplicate_and_dropped_events_reconnect_without_a_second_fill(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    world, stream, ppm = await _running_stream(engine, fake_clock)
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _settled(world, stream)
        world.fake.ws_duplicate_next(4)
        world.fake.ws_drop_next(1)
        await _place_protected_entry(world)
        await _settled(world, stream)
        first = stream.connected_at_ms
        fake_clock.advance(5_000)
        world.fake.ws_disconnect()
        await _until(lambda: stream.connected_at_ms not in (None, first), "реконект")
        await _settled(world, stream)
        await ppm.idle()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert await _fill_count(world) == 1
    await _recovered(
        world.sessions,
        world.fake,
        account_id=world.account,
        bot_id=world.bot,
        clock=fake_clock,
        expect_bot="RECONCILING",
        entries_blocked=True,
        block_reason="bot_not_running",
    )


async def test_partial_entry_keeps_one_order_and_protects_the_filled_qty(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    world, stream, ppm = await _running_stream(engine, fake_clock)
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _settled(world, stream)
        world.fake.partial_fill_next(D("0.004"), D("0.003"))
        await _place_protected_entry(world)
        await _settled(world, stream)
        await ppm.idle()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    async with world.sessions() as session:
        position = (
            await session.execute(
                select(Position).where(Position.account_id == world.account, Position.status == "OPEN")
            )
        ).scalar_one()
        order = (await session.execute(select(Order).where(Order.account_id == world.account))).scalar_one()
    assert position.qty == D("0.007")
    assert order.filled_qty == D("0.007")
    assert order.state == "CANCELED"
    # Залишок скасовує сам fake (MARKET/IOC). Наш `cancel_order` у цьому сценарії не викликається.
    assert world.fake.calls_to("cancel_order") == []
    open_orders = await world.fake.fetch_open_orders(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    assert all(item.client_order_id != order.client_order_id for item in open_orders)
    await _recovered(
        world.sessions,
        world.fake,
        account_id=world.account,
        bot_id=world.bot,
        clock=fake_clock,
        expect_bot="RECONCILING",
        entries_blocked=True,
        block_reason="bot_not_running",
    )


# --- 5. відмова SL ---


async def test_stop_rejection_force_closes_and_blocks_new_entries(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    h = await make_harness(engine, fake_clock)
    h.fake.fail_next("set_position_protection", Fault.rejected(code="BAD_SL"), times=50)
    with capture_logs() as logs:
        await h.entry(native=False, sl="59000")
        await h.settle()
    assert h.exchange_position() is None
    await _recovered(
        h.world.sessions,
        h.fake,
        account_id=h.world.account,
        bot_id=h.world.bot,
        clock=fake_clock,
        expect_bot="ERROR",
        entries_blocked=True,
        block_reason="bot_not_running",
        logs=logs,
        notifications=(("protection_force_close", "critical"), ("protection_bot_error", "critical")),
    )


# --- 6. ручна позиція ---

_DEMO_KEY = "AAkeyForChaosStartup01"
_DEMO_SECRET = "AAsecretForChaosStartup0123456789"  # noqa: S105 — вигаданий рядок


def _startup_settings() -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        host_id=HOST,
        bybit_demo_api_key=SecretStr(_DEMO_KEY),
        bybit_demo_api_secret=SecretStr(_DEMO_SECRET),
    )


class _KeySource:
    async def fetch_api_key_info(self) -> ApiKeyInfo:
        return ApiKeyInfo(
            read_only=False,
            permissions={"ContractTrade": ("Order", "Position"), "Derivatives": ("DerivativesTrade",)},
            ip_bound=True,
            is_master=False,
            deadline_day=None,
            expired_at=None,
            uta=1,
        )


@asynccontextmanager
async def _key_sources(
    account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials
) -> AsyncIterator[_KeySource]:
    yield _KeySource()


async def _owned_position(world: StartupWorld) -> uuid.UUID:
    """Позиція бота з fills і підтвердженим SL, як після попереднього процесу."""
    await _set_bot(world, "RUNNING")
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
        sl_price=D("55000"),
    )
    permit = permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    ref = await begin_submission(world.sessions, ref, permit=permit)
    ack = await world.fake.place_order(
        market(Side.BUY, "0.010", stop_loss="55000", client_order_id=ref.client_order_id),
        priority=RequestPriority.RECONCILE,
    )
    async with world.sessions() as session:
        await transition_order(session, ref, "OPEN", source="REST", exchange_order_id=ack.exchange_order_id)
        await session.commit()
    for fill in await world.fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0):
        await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="REST")
    async with world.sessions() as session, session.begin():
        change = await apply_fill(session, account_id=world.account, order_id=ref.id)
        assert change is not None
        await mark_protected(session, position_id=change.position_id, stop_loss=D("55000"), take_profit=None)
        position_id = change.position_id
    async with world.sessions() as session, session.begin():
        await mark_process_start(session, world.account)
    return position_id


async def _startup(engine: AsyncEngine, clock: FakeClock) -> StartupWorld:
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.execute(
            update(ExchangeAccount)
            .where(ExchangeAccount.env_key_set == "BYBIT_DEMO")
            .values(env_key_set="BYBIT_" + uuid.uuid4().hex[:8].upper())
        )
        account = (
            await conn.execute(
                insert(ExchangeAccount)
                .values(
                    name=f"acc-{uuid.uuid4().hex[:8]}",
                    exchange="bybit",
                    mode="demo",
                    env_key_set="BYBIT_DEMO",
                    allowed_host_id=HOST,
                )
                .returning(ExchangeAccount.id)
            )
        ).scalar_one()
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model)
    started = clock.now_ms()
    settings = _startup_settings()
    await run_startup_key_checks(sessions, settings, source_factory=_key_sources)
    async with sessions() as session, session.begin():
        await mark_process_start(session, account)
    return StartupWorld(
        sessions=sessions,
        engine=engine,
        account=account,
        bot=bot,
        model=model,
        fake=cast(Any, make_fake()),
        clock=clock,
        settings=settings,
        process_started_at_ms=started,
    )


async def test_manual_open_is_not_adopted_and_manual_close_matches_fills(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    unknown = await _startup(engine, fake_clock)
    unknown.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    report = await unknown.run()
    assert report.unknown_positions == (SYMBOL,)
    assert await _bot_status(unknown) == "PAUSED"
    async with unknown.sessions() as session:
        reasons = (await session.execute(select(Bot.pause_reasons).where(Bot.id == unknown.bot))).scalar_one()
    assert list(reasons) == ["UNKNOWN_POSITION"]
    async with unknown.sessions() as session:
        assert list((await session.scalars(select(Position).where(Position.account_id == unknown.account))).all()) == []
    await _recovered(
        unknown.sessions,
        unknown.fake,
        account_id=unknown.account,
        bot_id=unknown.bot,
        clock=fake_clock,
        expect_bot="PAUSED",
        expect_pause=("UNKNOWN_POSITION",),
        entries_blocked=True,
        block_reason="bot_not_running",
    )

    closed = await _startup(engine, fake_clock)
    position_id = await _owned_position(closed)
    closed.fake.set_price(SYMBOL, last=D("59000"), mark=D("59000"))
    closed.fake.close_position_externally(SYMBOL)
    close_report = await closed.run()
    async with closed.sessions() as session:
        row = (await session.execute(select(Position).where(Position.id == position_id))).scalar_one()
    assert (row.status, row.close_reason) == ("CLOSED", "EXCHANGE")
    assert row.realized_pnl == D("-10") - D("0.33") - D("0.3245")
    assert close_report.closed_positions == (position_id,)
    await _recovered(
        closed.sessions,
        closed.fake,
        account_id=closed.account,
        bot_id=closed.bot,
        clock=fake_clock,
        expect_bot="RUNNING",
        entries_blocked=False,
    )


# --- 7. Emergency Stop ---


async def test_emergency_stop_restart_after_a_lost_close_stays_flat(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await make_emergency_env(engine, fake_clock)
    await manual_position(env.fake)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="chaos")
    crashing = CrashingAdapter(env.fake, 1, after=True)
    with pytest.raises(Crash):
        await env.protocol(crashing).run_active()
    final = await env.protocol().run_active()
    assert final is not None
    assert final.status == "COMPLETED"
    closes = [
        call for call in env.fake.calls_to("place_order") if cast(PlaceOrderRequest, call.args["request"]).reduce_only
    ]
    assert len(closes) == 1
    assert await env.fake.fetch_positions(priority=RequestPriority.RECONCILE) == []
    await _recovered(
        env.sessions,
        env.fake,
        account_id=env.account,
        bot_id=env.bot,
        clock=fake_clock,
        expect_bot="EMERGENCY_STOP",
        entries_blocked=True,
        block_reason="bot_not_running",
    )


class _ReopenDuringPass:
    """Після коміту `COMPLETED`, ще всередині проходу, повертає запуск на крок 2 і будить задачу."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], env: EmergencyEnv) -> None:
        self._sessions = sessions
        self._env = env
        self.protocol: EmergencyStop | None = None
        self.reopened = False

    def __call__(self) -> _ReopenDuringPassSession:
        return _ReopenDuringPassSession(self)


class _ReopenDuringPassSession:
    def __init__(self, owner: _ReopenDuringPass) -> None:
        self._owner = owner
        self._inner: AsyncIterator[AsyncSession] | None = None

    async def __aenter__(self) -> AsyncSession:
        context = self._owner._sessions()
        self._inner = context  # type: ignore[assignment]
        return await context.__aenter__()

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        context = self._inner
        assert context is not None
        await context.__aexit__(exc_type, exc, tb)  # type: ignore[attr-defined]
        if exc_type is not None or self._owner.reopened:
            return
        run = await load_active_run(self._owner._sessions, self._owner._env.account)
        if run is None or run.status != "COMPLETED":
            return
        self._owner.reopened = True
        await manual_position(self._owner._env.fake)
        assert await reopen_completed_run(
            self._owner._sessions, account_id=self._owner._env.account, run_id=run.id, reason="chaos_during_pass"
        )
        protocol = self._owner.protocol
        assert protocol is not None
        protocol.wake(account_id=self._owner._env.account, run_id=run.id)


async def test_completed_run_reopens_during_the_protocols_own_pass(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Позиція з'являється в ту мить, коли прохід щойно записав `COMPLETED`: задача не губить `wake`."""
    env = await make_emergency_env(engine, fake_clock)
    await manual_position(env.fake)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="chaos")
    gate = _ReopenDuringPass(env.sessions, env)
    protocol = env.protocol(sessions=cast(async_sessionmaker[AsyncSession], gate))
    gate.protocol = protocol
    protocol.start()
    try:
        await protocol.wait_idle()
    finally:
        await protocol.stop()
    assert gate.reopened is True
    final = await load_active_run(env.sessions, env.account)
    assert final is not None
    assert final.status == "COMPLETED"
    assert final.current_step == 6
    closes = [
        call for call in env.fake.calls_to("place_order") if cast(PlaceOrderRequest, call.args["request"]).reduce_only
    ]
    assert len(closes) == 2
    assert await env.fake.fetch_positions(priority=RequestPriority.RECONCILE) == []
    await _recovered(
        env.sessions,
        env.fake,
        account_id=env.account,
        bot_id=env.bot,
        clock=fake_clock,
        expect_bot="EMERGENCY_STOP",
        entries_blocked=True,
        block_reason="bot_not_running",
    )


class _KillAfterRelease:
    """Після коміту `RELEASED` наступна сесія (`stop_released_bots`) — «kill -9»."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], account_id: uuid.UUID) -> None:
        self._sessions = sessions
        self.account_id = account_id
        self.committed = False

    def __call__(self) -> _KillAfterReleaseSession:
        return _KillAfterReleaseSession(self)


class _KillAfterReleaseSession:
    def __init__(self, owner: _KillAfterRelease) -> None:
        self._owner = owner
        self._inner: AsyncIterator[AsyncSession] | None = None

    async def __aenter__(self) -> AsyncSession:
        if self._owner.committed:
            raise Crash("stop_released_bots")
        context = self._owner._sessions()
        self._inner = context  # type: ignore[assignment]
        return await context.__aenter__()

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        context = self._inner
        assert context is not None
        await context.__aexit__(exc_type, exc, tb)  # type: ignore[attr-defined]
        if exc_type is not None or self._owner.committed:
            return
        async with self._owner._sessions() as session:
            linked = await session.scalar(
                select(SystemState.emergency_run_id).where(SystemState.account_id == self._owner.account_id)
            )
            status = await session.scalar(
                select(EmergencyRun.status)
                .where(EmergencyRun.account_id == self._owner.account_id)
                .order_by(EmergencyRun.started_at_ms.desc())
                .limit(1)
            )
        if linked is None and status == "RELEASED":
            self._owner.committed = True


async def test_kill_before_release_write_leaves_the_run_completed(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Падіння на першому читанні біржі — ще до запису: запуск лишається `COMPLETED`, повтор доводить вихід."""
    env = await make_emergency_env(engine, fake_clock)
    run_id = await completed_run(env)
    await mark_reconciled(env)
    audit_id = await release_audit(env, engine)
    crashing = CrashingAdapter(env.fake, 1, after=False)
    with pytest.raises(Crash):
        await release_emergency_stop(env.sessions, crashing, account_id=env.account, audit_id=audit_id, host_id=HOST)
    active = await load_active_run(env.sessions, env.account)
    assert active is not None
    assert active.status == "COMPLETED"
    result = await release_emergency_stop(
        env.sessions, env.fake, account_id=env.account, audit_id=audit_id, host_id=HOST
    )
    assert result.stopped == (env.bot,)
    assert result.left == ()
    assert await load_active_run(env.sessions, env.account) is None
    assert run_id == result.run_id
    await _recovered(
        env.sessions,
        env.fake,
        account_id=env.account,
        bot_id=env.bot,
        clock=fake_clock,
        expect_bot="STOPPED",
        entries_blocked=True,
        block_reason="bot_not_running",
    )


async def test_kill_after_release_commit_recovers_only_by_stopping_bots(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Коміт `RELEASED` уже є, процес помер до `stop_released_bots`: повторний вихід — `no_active_run`."""
    env = await make_emergency_env(engine, fake_clock)
    await completed_run(env)
    await mark_reconciled(env)
    audit_id = await release_audit(env, engine)
    killer = _KillAfterRelease(env.sessions, env.account)
    with pytest.raises(Crash):
        await release_emergency_stop(
            cast(async_sessionmaker[AsyncSession], killer),
            env.fake,
            account_id=env.account,
            audit_id=audit_id,
            host_id=HOST,
        )
    assert killer.committed is True
    assert await load_active_run(env.sessions, env.account) is None
    async with env.sessions() as session:
        status = (await session.execute(select(Bot.status).where(Bot.id == env.bot))).scalar_one()
    assert status == "EMERGENCY_STOP"
    with pytest.raises(EmergencyReleaseRefused) as refused:
        await release_emergency_stop(env.sessions, env.fake, account_id=env.account, audit_id=audit_id, host_id=HOST)
    assert refused.value.problem == "no_active_run"
    stopped, left = await stop_released_bots(env.sessions, env.account)
    assert stopped == (env.bot,)
    assert left == ()
    await _recovered(
        env.sessions,
        env.fake,
        account_id=env.account,
        bot_id=env.bot,
        clock=fake_clock,
        expect_bot="STOPPED",
        entries_blocked=True,
        block_reason="bot_not_running",
    )


class _ReleaseRace:
    """Після коміту `RELEASED` наступна сесія (`stop_released_bots`) уже бачить новий запуск."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], account_id: uuid.UUID) -> None:
        self._sessions = sessions
        self.account_id = account_id
        self.released = False
        self.started = False

    def __call__(self) -> _ReleaseRaceSession:
        return _ReleaseRaceSession(self)


class _ReleaseRaceSession:
    def __init__(self, owner: _ReleaseRace) -> None:
        self._owner = owner
        self._inner: AsyncIterator[AsyncSession] | None = None

    async def __aenter__(self) -> AsyncSession:
        if self._owner.released and not self._owner.started:
            self._owner.started = True
            await request_emergency_stop(
                self._owner._sessions, account_id=self._owner.account_id, trigger="UI", reason="chaos_new_run"
            )
        context = self._owner._sessions()
        self._inner = context  # type: ignore[assignment]
        return await context.__aenter__()

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        context = self._inner
        assert context is not None
        await context.__aexit__(exc_type, exc, tb)  # type: ignore[attr-defined]
        if exc_type is not None or self._owner.released:
            return
        async with self._owner._sessions() as session:
            linked = await session.scalar(
                select(SystemState.emergency_run_id).where(SystemState.account_id == self._owner.account_id)
            )
            status = await session.scalar(
                select(EmergencyRun.status)
                .where(EmergencyRun.account_id == self._owner.account_id)
                .order_by(EmergencyRun.started_at_ms.desc())
                .limit(1)
            )
        if linked is None and status == "RELEASED":
            self._owner.released = True


async def test_new_run_between_release_and_stopping_bots_leaves_them_stopped_for_the_new_run(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await make_emergency_env(engine, fake_clock)
    await completed_run(env)
    await mark_reconciled(env)
    audit_id = await release_audit(env, engine)
    race = _ReleaseRace(env.sessions, env.account)
    with capture_logs() as logs:
        result = await release_emergency_stop(
            cast(async_sessionmaker[AsyncSession], race),
            env.fake,
            account_id=env.account,
            audit_id=audit_id,
            host_id=HOST,  # type: ignore[arg-type]
        )
    assert race.started is True
    assert result.stopped == ()
    assert result.left == (env.bot,)
    assert any(
        entry["event"] == "emergency_release_new_run_started" and entry["log_level"] == "critical" for entry in logs
    )
    active = await load_active_run(env.sessions, env.account)
    assert active is not None
    assert active.status == "RUNNING"
    async with env.sessions() as session:
        status = (await session.execute(select(Bot.status).where(Bot.id == env.bot))).scalar_one()
    assert status == "EMERGENCY_STOP"
    await _recovered(
        env.sessions,
        env.fake,
        account_id=env.account,
        bot_id=env.bot,
        clock=fake_clock,
        expect_bot="EMERGENCY_STOP",
        entries_blocked=True,
        block_reason="bot_not_running",
        logs=logs,
        notifications=(("emergency_release_new_run_started", "critical"),),
    )


async def test_halted_release_then_release_halted_returns_normal(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Вихід з Emergency Stop при `HALTED` лишає просадку; `release_halted` знімає її лише після `RELEASED`."""
    env = await make_emergency_env(engine, fake_clock)
    await completed_run(env)
    await mark_reconciled(env)
    async with env.sessions() as session, session.begin():
        await session.execute(
            update(SystemState)
            .where(SystemState.account_id == env.account)
            .values(risk_status="HALTED", risk_status_changed_at_ms=fake_clock.now_ms())
        )
    result = await release_emergency_stop(
        env.sessions, env.fake, account_id=env.account, audit_id=await release_audit(env, engine), host_id=HOST
    )
    assert result.stopped == (env.bot,)
    async with env.sessions() as session:
        state = (await session.execute(select(SystemState).where(SystemState.account_id == env.account))).scalar_one()
    assert state.risk_status == "HALTED"
    assert state.emergency_run_id is None
    async with engine.begin() as conn:
        halt_audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=env.account)
    fake_clock.advance(1)
    await release_halted(env.sessions, env.fake, account_id=env.account, audit_id=halt_audit)
    async with env.sessions() as session:
        status = (
            await session.execute(select(SystemState.risk_status).where(SystemState.account_id == env.account))
        ).scalar_one()
    assert status == "NORMAL"
    await _recovered(
        env.sessions,
        env.fake,
        account_id=env.account,
        bot_id=env.bot,
        clock=fake_clock,
        expect_bot="STOPPED",
        entries_blocked=True,
        block_reason="bot_not_running",
    )


def _race_state(item: object) -> str | None:
    """Стан, який корутина реально записала. `ALREADY_RESOLVED` і конфлікт стану не змінюють."""
    if isinstance(item, SubmitResult):
        if item.outcome is SubmitOutcome.ALREADY_RESOLVED:
            return None
        assert item.outcome is SubmitOutcome.NOT_SENT
        return item.order.state
    if isinstance(item, OrderRef):
        return item.state
    assert isinstance(item, OrderConflict | ValueError)
    return None


async def test_abandon_and_begin_submission_leave_a_single_outcome(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Гонка `abandon_created` і `begin_submission`: один стан, на біржу ордер не потрапляє."""
    h = await make_harness(engine, fake_clock)
    ref, _permit = await created_order(h.world, side="SELL", qty="0.010", reduce_only=True)
    fake_clock.advance(20_000)

    async def abandon() -> object:
        try:
            return await abandon_created(
                h.world.sessions, ref.id, created_before_ms=fake_clock.now_ms(), reason="chaos_race"
            )
        except (OrderConflict, ValueError) as exc:
            return exc

    async def begin() -> object:
        try:
            return await begin_submission(h.world.sessions, ref)
        except (OrderConflict, ValueError) as exc:
            return exc

    left, right = await asyncio.gather(abandon(), begin())
    row = await _order_row(h.world.sessions, ref.id)
    applied = [state for state in (_race_state(left), _race_state(right)) if state is not None]
    assert applied == [row.state]
    assert (
        await h.fake.fetch_order_by_client_id(
            priority=RequestPriority.RECONCILE, symbol=SYMBOL, client_order_id=row.client_order_id or ""
        )
        is None
    )
    await _recovered(
        h.world.sessions,
        h.fake,
        account_id=h.world.account,
        bot_id=h.world.bot,
        clock=fake_clock,
        expect_bot="RUNNING",
        entries_blocked=row.state == "SUBMITTING",
        block_reason="unresolved_order" if row.state == "SUBMITTING" else None,
    )


# --- 8. годинник і 429 ---


async def test_clock_jump_blocks_entries_until_reconcile_and_logs_the_alert(fake_clock: FakeClock) -> None:
    """Telegram ще немає (T5.6). Контракт сповіщення — warning `clock_jump_detected`."""
    fake = make_fake()
    guard = ClockGuard(fake)  # type: ignore[arg-type]
    scope = "account:chaos"
    assert (await guard.check_drift()).entries_allowed is True
    fake_clock.advance(JUMP_CHECK_INTERVAL_MS)
    fake_clock.jump_wall(-(CLOCK_JUMP_LIMIT_MS + 1))
    fake.server_time_offset_ms = CLOCK_JUMP_LIMIT_MS + 1
    with capture_logs() as logs:
        assert guard.tick() is not None
    blocked = guard.state(scope)
    assert blocked.entries_allowed is False
    assert ClockBlockReason.JUMP_UNRECONCILED in blocked.block_reasons
    assert next(entry["log_level"] for entry in logs if entry["event"] == "clock_jump_detected") == "warning"
    fake_clock.jump_wall(CLOCK_JUMP_LIMIT_MS + 1)
    fake.server_time_offset_ms = 0
    guard.tick()
    assert (await guard.check_drift()).entries_allowed is False
    guard.confirm_reconciled(guard.begin_reconcile(scope))
    assert guard.state(scope).entries_allowed is True
    assert guard.state(scope).block_reasons == ()


async def test_rate_limit_on_entry_does_not_leave_a_position(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    h = await make_harness(engine, fake_clock)
    ref, permit = await created_order(h.world, side="BUY", qty="0.010", reduce_only=False, sl="59000")
    h.fake.fail_next("place_order", Fault.rate_limited(retry_after_ms=1_000))

    async def reconcile(_reason: str) -> None:
        return None

    result = await submit_order(
        h.world.sessions,
        h.fake,
        ref,
        priority=RequestPriority.RECONCILE,
        policy=SUBMISSION,
        sleeper=_tick(fake_clock),
        host_id=HOST,
        permit=permit,
        reconcile=reconcile,
    )
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert len(h.fake.calls_to("place_order")) == 1
    await _recovered(
        h.world.sessions,
        h.fake,
        account_id=h.world.account,
        bot_id=h.world.bot,
        clock=fake_clock,
        expect_bot="RUNNING",
        entries_blocked=False,
    )


async def _settles(task: asyncio.Task[object]) -> None:
    """Виклик завершується за кілька тіків циклу: він не стоїть у паузі лімітера."""
    for _ in range(30):
        await asyncio.sleep(0)
        if task.done():
            return
    assert task.done() is True


async def test_one_account_rate_limit_does_not_delay_another_accounts_protection(fake_clock: FakeClock) -> None:
    """429 одного акаунта не затримує SL іншого і не затримує SL свого. Звірка свого паузу чекає."""
    account = uuid.UUID("00000000-0000-4000-8000-00000000000a")
    sleeper = ParkedSleeper(fake_clock)
    async with opened_limiter(sleeper) as limiter:
        paused = account_lane(limiter, account)
        other = account_lane(limiter, ACCOUNT_B)
        paused.penalize(retry_after_ms=30_000)
        waiting = asyncio.create_task(
            paused.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME)
        )
        await wait_until_parked(sleeper)
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms > TIMEOUT_MS
        same = asyncio.create_task(
            paused.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await _settles(same)
        await same
        another = asyncio.create_task(
            other.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await _settles(another)
        await another
        assert waiting.done() is False
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting


async def test_same_account_rate_limit_does_not_hold_protection_past_the_stop_timeout(
    fake_clock: FakeClock,
) -> None:
    """429 того самого акаунта не тримає SL (`retry=True`) і наступне закриття (`retry=False`, як `place_order`).

    Звірка цього акаунта паузу чекає довше за `protection_timeout_s` (T4.8, рішення 0042).
    """
    account = uuid.UUID("00000000-0000-4000-8000-00000000000a")
    breach = limit_breach_from_response(http_status=429, retry_after_ms=30_000)
    assert isinstance(breach, RateLimited)
    sleeper = ParkedSleeper(fake_clock)
    async with opened_limiter(sleeper) as limiter:
        lane = account_lane(limiter, account)
        attempts = 0

        async def set_stop() -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise breach

        sl = asyncio.create_task(
            lane.call(
                priority=RequestPriority.PROTECTION,
                group=EndpointGroup.TRADING_STOP,
                operation=set_stop,
                retry=True,
            )
        )
        await _settles(sl)
        assert sleeper.pending_ms is None or sleeper.pending_ms <= TIMEOUT_MS
        await sl
        assert attempts == 2

        reconcile = asyncio.create_task(
            lane.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME)
        )
        await wait_until_parked(sleeper)
        assert reconcile.done() is False
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms > TIMEOUT_MS

        async def close_once() -> None:
            raise breach

        close = asyncio.create_task(
            lane.call(
                priority=RequestPriority.PROTECTION,
                group=EndpointGroup.ORDER_CREATE,
                operation=close_once,
                retry=False,
            )
        )
        await _settles(close)
        with pytest.raises(RateLimited):
            await close
        nxt = asyncio.create_task(lane.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.ORDER_CREATE))
        await _settles(nxt)
        await nxt
        assert reconcile.done() is False
        await wait_until_parked(sleeper)
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms > TIMEOUT_MS
        reconcile.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reconcile
