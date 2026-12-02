"""Періодична звірка і розрив приватного WS (ТЗ §11.2, §11.4, §6.1; T4.5 частина 2/3; документ блоку Б1 §6.3).

`FakeExchangeAdapter` (обгортка зі `test_startup`) + справжня тестова БД + підмінний годинник. Потік — або підмінний
(`_PStream`: покоління, квитки, `reconcile_requested`), або справжній `AccountStream` на Fake (сценарій розриву WS,
5 кроків ТЗ §11.2, і тести рев'ю T4.0). Очікування — умова стану, не `sleep`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, MutableMapping
from dataclasses import dataclass, field
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.clock import FakeClock
from app.core.config import Settings
from app.exchange.accounts import TradingBlock, run_startup_key_checks
from app.exchange.errors import AdapterConfigError, ExchangeUnavailable
from app.exchange.fake import Fault
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order as ExchangeOrder
from app.exchange.types import OrderType, PlaceOrderRequest, PositionSide, Side, new_client_order_id
from app.protection.emergency import REOPENED, load_active_run, request_emergency_stop
from app.reconcile.common import Anomaly, ReconcileFailure
from app.reconcile.periodic import CREATED_ENTRY_MAX_AGE_MS, FAILED_TRIGGER_REASON, PeriodicReconcile, PeriodicReport
from app.reconcile.stream import FILL_BACKFILL_OVERLAP_MS, FIRST_BACKFILL_LOOKBACK_MS, AccountStream, ReconcileToken
from app.risk.models import EmergencyRun, EmergencyStep
from app.trading.bot_status import mark_process_start
from app.trading.models import Bot, Fill, Order, Position
from app.trading.order_state import NewOrder, OrderRef, begin_submission, create_order, transition_order
from app.trading.submission import NOT_SENT_CODE
from tests.db.factories import HOUR_MS, make_bot, make_model, make_order, make_signal
from tests.exchange.factories import FAKE_NOW_MS, OTHER_SYMBOL, SYMBOL, limit, make_fake, market
from tests.permits import permit_for
from tests.reconcile import test_startup as _startup
from tests.reconcile.test_startup import (
    HOST,
    D,
    _Clock,
    _ConfigCheck,
    _events,
    _Exchange,
    _key_sources,
    _Protection,
    _settings,
    engine,
    logs,
)

# Помічники стартових тестів беруть `World` стартової звірки за duck typing (ті самі поля: `sessions`, `engine`,
# `account`, `bot`, `fake`, `process_started_at_ms`): тут — без статичної прив'язки до того класу.
_bot: Any = _startup._bot
_bot_position: Any = _startup._bot_position
_known: Any = _startup._known
_last_reconcile: Any = _startup._last_reconcile
_place: Any = _startup._place
_state: Any = _startup._state

__all__ = ["engine", "logs"]  # фікстури зі `test_startup`

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


class _PExchange(_Exchange):
    """Fake зі `test_startup` + гачки: дія посеред проходу, приховані fills (лаг журналу виконань), вікна запитів."""

    on_open_orders: list[Callable[[], Awaitable[None]]]
    hide_fills: bool  # журнал виконань біржі ще не віддає fills
    hide_account_fills: bool  # лише запит акаунта (`symbol=None`) не бачить fills
    execution_starts: list[tuple[int, str | None]]

    async def fetch_open_orders(self, *, priority: RequestPriority, symbol: str | None = None) -> list[ExchangeOrder]:
        orders = await super().fetch_open_orders(priority=priority, symbol=symbol)
        for hook in self.on_open_orders:
            await hook()
        return orders

    async def fetch_executions(
        self, *, priority: RequestPriority, start_ms: int, end_ms: int | None = None, symbol: str | None = None
    ) -> list[ExchangeFill]:
        self.execution_starts.append((start_ms, symbol))
        fills = await super().fetch_executions(priority=priority, start_ms=start_ms, end_ms=end_ms, symbol=symbol)
        if self.hide_fills or (self.hide_account_fills and symbol is None):
            return []
        return fills


def _exchange() -> _PExchange:
    fake = make_fake()
    fake.__class__ = _PExchange
    exchange: _PExchange = fake  # type: ignore[assignment]
    exchange.extra_open = []
    exchange.extra_fills = []
    exchange.extra_by_client_id = {}
    exchange.position_overrides = {}
    exchange.positions_error = None
    exchange.snapshot_hidden = set()
    exchange.reread_hidden = set()
    exchange.on_reread = []
    exchange.on_open_orders = []
    exchange.hide_fills = False
    exchange.hide_account_fills = False
    exchange.execution_starts = []
    return exchange


class _PStream:
    """Частина `AccountStream`: покоління, підтвердження (те саме правило: покоління не змінилось і потік
    підключений), `reconcile_requested`, тригер. `bump_at` — номер читання `generation`, на якому покоління росте
    (тригер посеред виходу ботів зі звірки)."""

    def __init__(self, account_id: uuid.UUID) -> None:
        self._account_id = account_id
        self.connected_at_ms: int | None = FAKE_NOW_MS
        self._generation = 2
        self.confirmed_generation = 1
        self.reconcile_requested = asyncio.Event()
        self.reconcile_requested.set()
        self.triggers: list[str] = []
        self.reads = 0
        self.bump_at: int | None = None

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    @property
    def generation(self) -> int:
        self.reads += 1
        if self.bump_at is not None and self.reads == self.bump_at:
            self._generation += 1
        return self._generation

    def begin_reconcile(self) -> ReconcileToken:
        return ReconcileToken(generation=self._generation, started_at_ms=FAKE_NOW_MS, started_mono_ms=0)

    def confirm_reconciled(self, token: ReconcileToken) -> bool:
        if token.generation != self._generation or self.connected_at_ms is None:
            return False
        self.confirmed_generation = max(self.confirmed_generation, token.generation)
        return True

    def confirm_current(self) -> None:
        """Покоління підтверджене (боти `RUNNING`, входи дозволені)."""
        self.confirmed_generation = self._generation

    async def trigger(self, reason: str) -> None:
        self.triggers.append(reason)
        self._generation += 1
        self.reconcile_requested.set()


@dataclass
class World:
    sessions: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    account: uuid.UUID
    bot: uuid.UUID
    model: str
    fake: _PExchange
    clock: FakeClock
    settings: Settings
    process_started_at_ms: int
    events: list[str] = field(default_factory=list)
    protection: _Protection = field(default_factory=_Protection)
    sleeps: list[int] = field(default_factory=list)
    hold: asyncio.Event | None = None  # заданий і не встановлений — сон звірки чекає (розв'язання «в польоті»)

    def __post_init__(self) -> None:
        self.check = _ConfigCheck(self.events)
        self.guard = _Clock(self.events)
        self.stream = _PStream(self.account)

    async def sleep(self, ms: int) -> None:
        self.sleeps.append(ms)
        if self.hold is not None:
            await self.hold.wait()
        self.clock.advance(ms)

    def reconcile(self, *, stream: Any = None, waiter: Any = None, emergency: Any = None) -> PeriodicReconcile:
        return PeriodicReconcile(
            self.sessions,
            self.fake,
            account_id=self.account,
            settings=self.settings,
            account_check=self.check,
            clock=self.guard,
            stream=self.stream if stream is None else stream,
            process_started_at_ms=self.process_started_at_ms,
            protection=self.protection,
            sleeper=self.sleep,
            waiter=waiter,
            emergency=emergency,
        )


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> World:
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
        # Бот після тригера звірки (розрив WS, `SUBMISSION_UNKNOWN`): `RECONCILING`, покоління не підтверджене.
        bot = await make_bot(conn, account, model_version=model, status="RECONCILING")
    settings = _settings()
    started = fake_clock.now_ms()
    await run_startup_key_checks(sessions, settings, source_factory=_key_sources)
    return World(
        sessions=sessions,
        engine=engine,
        account=account,
        bot=bot,
        model=model,
        fake=_exchange(),
        clock=fake_clock,
        settings=settings,
        process_started_at_ms=started,
    )


# --- допоміжне ---


async def _set_bot(world: World, status: str, reasons: list[str] | None = None, bot: uuid.UUID | None = None) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(
            update(Bot).where(Bot.id == (bot or world.bot)).values(status=status, pause_reasons=reasons or [])
        )


async def _other_bot(world: World, status: str, reasons: list[str] | None = None) -> uuid.UUID:
    async with world.engine.begin() as conn:
        return await make_bot(
            conn,
            world.account,
            model_version=world.model,
            symbol=OTHER_SYMBOL,
            status=status,
            pause_reasons=reasons or [],
        )


def _entry(world: World, *, reduce_only: bool = False, side: str = "BUY") -> NewOrder:
    return NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=world.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side=side,
        order_type="MARKET",
        reduce_only=reduce_only,
        qty=D("0.010"),
    )


async def _created(world: World, *, reduce_only: bool = False, age_ms: int = 0) -> OrderRef:
    order = _entry(world, reduce_only=reduce_only, side="SELL" if reduce_only else "BUY")
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=None if reduce_only else permit_for(order))
        await session.commit()
    async with world.engine.begin() as conn:
        await conn.execute(update(Order).where(Order.id == ref.id).values(created_at_ms=world.clock.now_ms() - age_ms))
    return ref


async def _submitting(world: World, *, reduce_only: bool = False, side: str = "BUY") -> OrderRef:
    """Ордер цього процесу в `SUBMITTING` (write-ahead закомічено, `place_order` — у польоті)."""
    order = _entry(world, reduce_only=reduce_only, side=side)
    permit = None if reduce_only else permit_for(order)
    status, reasons = await _bot(world)
    await _set_bot(world, "RUNNING")
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    submitting = await begin_submission(world.sessions, ref, permit=permit)
    await _set_bot(world, status, reasons)
    return submitting


async def _unknown(world: World, *, reduce_only: bool = False, side: str = "BUY") -> OrderRef:
    """`SUBMISSION_UNKNOWN`: таймаут відправки, а задачу-власника скасовано (розв'язує саме звірка, T3.3)."""
    ref = await _submitting(world, reduce_only=reduce_only, side=side)
    async with world.sessions() as session:
        unknown = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
        await session.commit()
    return unknown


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


# --- прохід: підтвердження і вихід із `RECONCILING` ---


async def test_successful_pass_confirms_and_returns_the_bots_to_their_previous_status(world: World) -> None:
    """ТЗ §11.2 п. 4, рішення 0031: без причин паузи — `RUNNING`, з причинами — `PAUSED`."""
    other = await _other_bot(world, "RECONCILING", ["DAILY_LOSS"])
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert report.ok
    assert report.confirmed
    assert report.stream_connected
    assert set(report.resumed) == {world.bot, other}
    assert await _bot(world) == ("RUNNING", [])
    assert await _bot(world, other) == ("PAUSED", ["DAILY_LOSS"])
    assert world.stream.confirmed_generation == world.stream.generation
    assert await _last_reconcile(world) == world.clock.now_ms()
    assert world.guard.confirmed
    assert world.guard.scopes == [str(world.account)]
    assert not world.stream.reconcile_requested.is_set()


async def test_trigger_during_the_pass_asks_for_another_pass(world: World) -> None:
    """Прапорець знімається перед проходом: тригер посеред проходу не губиться, а прохід не підтверджується."""

    async def trigger() -> None:
        await world.stream.trigger("private_stream_lost")

    world.fake.on_open_orders.append(trigger)
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert not report.confirmed
    assert report.resumed == ()
    assert world.stream.reconcile_requested.is_set()
    assert await _bot(world) == ("RECONCILING", [])
    world.fake.on_open_orders.clear()
    report = await reconcile.run_pass()
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


async def test_pass_without_a_connected_stream_reconciles_but_confirms_nothing(world: World) -> None:
    """ТЗ §11.2 п. 3: REST-звірка йде паралельно з реконектом; підтвердити її без потоку не можна."""
    order_id, cid, _ = await _known(world)
    await world.fake.cancel_order(priority=RequestPriority.RECONCILE, symbol=SYMBOL, client_order_id=cid)
    world.stream.connected_at_ms = None
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert await _state(world, order_id) == ("CANCELED", D("0"))
    assert report.known_orders == (order_id,)
    assert not report.stream_connected
    assert not report.confirmed
    assert await _bot(world) == ("RECONCILING", [])
    assert await _last_reconcile(world) is None
    world.stream.connected_at_ms = FAKE_NOW_MS
    report = await reconcile.run_pass()
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


async def test_clock_blocking_entries_keeps_the_bots_reconciling(world: World) -> None:
    from app.data.time_sync import ClockBlockReason

    world.guard.blocked = (ClockBlockReason.DRIFT,)
    report = await world.reconcile().run_pass()
    assert report.confirmed
    assert report.resumed == ()
    assert await _bot(world) == ("RECONCILING", [])


async def test_trigger_between_the_check_and_the_write_returns_the_bot_to_reconciling(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Рев'ю T4.0: тригер між перевіркою покоління й записом виходу. Його запис статусів міг пройти, поки бот ще
    `RECONCILING`, тож звірка сама повертає бота в `RECONCILING`."""
    world.stream.bump_at = 2  # 1 — перевірка перед записом, 2 — після коміту
    report = await world.reconcile().run_pass()
    assert report.resumed == ()
    assert await _bot(world) == ("RECONCILING", [])
    assert _events(logs, "periodic_resume_undone")


async def test_starting_bot_leaves_only_after_the_account_config_check(world: World) -> None:
    """Бот у `STARTING` (стартова звірка не підтвердилась, старт бота) виходить і періодичною звіркою (T4.4), але лише
    після перевірки конфігурації акаунта (рішення 0033); решта ботів від неї не залежить."""
    await _set_bot(world, "STARTING")
    other = await _other_bot(world, "RECONCILING")
    world.check.error = AdapterConfigError("isolated margin required")
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert report.confirmed
    assert not report.starting_config_ok
    assert report.resumed == (other,)
    assert await _bot(world) == ("STARTING", [])
    assert world.check.symbols == [sorted([SYMBOL, OTHER_SYMBOL])]
    world.check.error = None
    report = await reconcile.run_pass()
    assert report.resumed == (world.bot,)
    assert await _bot(world) == ("RUNNING", [])


async def test_account_config_is_not_checked_without_starting_bots(world: World) -> None:
    await world.reconcile().run_pass()
    assert world.check.symbols == []


async def test_blocked_account_is_not_reconciled(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    """Крок 0, як у стартовій: `HOST_ID` ≠ `allowed_host_id` — біржа не опитується; CRITICAL раз на серію."""
    world.settings = Settings(_env_file=None, host_id="zz")  # type: ignore[call-arg]
    reconcile = world.reconcile()
    first = await reconcile.run_pass()
    second = await reconcile.run_pass()
    assert first.blocked is TradingBlock.HOST_ID_MISMATCH
    assert not first.admitted
    assert not second.admitted
    assert world.fake.calls == []
    assert len(_events(logs, "periodic_reconcile_blocked", "critical")) == 1


# --- невдалий прохід: тригер, збої, ескалація ---


async def test_anomaly_while_entries_are_allowed_triggers_the_reconcile(world: World) -> None:
    """ТЗ §11.4: розбіжність — звірка невдала, нові входи заблоковані. Покоління ще підтверджене (боти `RUNNING`) —
    прохід сам ставить тригер; наступний невдалий прохід — уже ні (входи вже заблоковані)."""
    await _set_bot(world, "RUNNING")
    world.stream.confirm_current()
    await _known(world, exchange=False)  # біржа ордера не знає
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert report.anomalies == (Anomaly.KNOWN_ORDER_MISSING,)
    assert report.triggered
    assert world.stream.triggers == [FAILED_TRIGGER_REASON]
    assert world.stream.confirmed_generation < world.stream.generation
    report = await reconcile.run_pass()
    assert not report.triggered
    assert world.stream.triggers == [FAILED_TRIGGER_REASON]


async def test_expected_failure_keeps_the_bots_reconciling(world: World) -> None:
    world.fake.fail_next("fetch_open_orders", Fault.unavailable())
    report = await world.reconcile().run_pass()
    assert report.failure is ReconcileFailure.EXPECTED
    assert report.error_type == "ExchangeUnavailable"
    assert await _bot(world) == ("RECONCILING", [])


async def test_unexpected_failure_puts_the_account_bots_in_error(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    world.fake.positions_error = RuntimeError("bug")
    report = await world.reconcile().run_pass()
    assert report.failure is ReconcileFailure.UNEXPECTED
    assert report.errored_bots == (world.bot,)
    assert await _bot(world) == ("ERROR", [])
    assert _events(logs, "periodic_reconcile_crashed", "critical")


async def test_reconcile_failing_longer_than_the_escalation_is_critical_once_per_series(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """ТЗ §11.2 п. 5: невдача довше `reconcile_escalation_s` — CRITICAL; раз на серію, успіх серію скидає."""
    escalation_ms = world.settings.reconcile_escalation_s * 1_000
    world.fake.positions_error = ExchangeUnavailable("down")
    reconcile = world.reconcile()
    assert not (await reconcile.run_pass()).escalated
    world.clock.advance(escalation_ms - 1)
    assert not (await reconcile.run_pass()).escalated
    world.clock.advance(1)
    assert (await reconcile.run_pass()).escalated
    world.clock.advance(escalation_ms)
    assert not (await reconcile.run_pass()).escalated
    assert len(_events(logs, "reconcile_escalated", "critical")) == 1
    world.fake.positions_error = None
    assert (await reconcile.run_pass()).ok
    world.fake.positions_error = ExchangeUnavailable("down")
    await reconcile.run_pass()
    world.clock.advance(escalation_ms)
    assert (await reconcile.run_pass()).escalated
    assert len(_events(logs, "reconcile_escalated", "critical")) == 2


# --- крок 4: невизначені й невідправлені ордери ---


async def test_old_created_entry_becomes_not_sent(world: World) -> None:
    """Б1 §6.3: `CREATED`-вхід старший за 15 с → `NOT_SENT` (інакше Emergency Stop чекав би його вічно); свіжий вхід —
    gate ще може відправити; `CREATED`-вихід — PPM."""
    old = await _created(world, age_ms=CREATED_ENTRY_MAX_AGE_MS + 1)
    young = await _created(world, age_ms=CREATED_ENTRY_MAX_AGE_MS - 1)
    exit_ = await _created(world, reduce_only=True, age_ms=CREATED_ENTRY_MAX_AGE_MS + 1)
    report = await world.reconcile().run_pass()
    assert report.not_sent == (old.id,)
    async with world.sessions() as session:
        rows = {
            row.id: (row.state, row.reject_code)
            for row in await session.scalars(select(Order).where(Order.account_id == world.account))
        }
    assert rows[old.id] == ("REJECTED", NOT_SENT_CODE)
    assert rows[young.id] == ("CREATED", None)
    assert rows[exit_.id] == ("CREATED", None)
    assert world.fake.calls_to("place_order") == []


async def test_submitting_is_left_alone_and_a_stuck_one_is_critical_once(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """`SUBMITTING` живого процесу не чіпаємо (відправка в польоті); завис — CRITICAL раз на ордер; бот із ним зі
    звірки не виходить (Б1 §4)."""
    ref = await _submitting(world)
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert report.stuck_submitting == ()
    world.clock.advance(world.settings.unknown_escalation_s * 1_000 + 1)
    report = await reconcile.run_pass()
    assert report.stuck_submitting == (ref.id,)
    await reconcile.run_pass()
    assert len(_events(logs, "periodic_submitting_stuck", "critical")) == 1
    assert await _state(world, ref.id) == ("SUBMITTING", D("0"))
    assert world.fake.calls_to("fetch_order_by_client_id") == []
    assert report.resolving == ()
    assert await _bot(world) == ("RECONCILING", [])


async def test_unknown_order_is_resolved_in_the_background_and_the_bot_leaves_on_the_next_pass(world: World) -> None:
    """`SUBMISSION_UNKNOWN` → `resolve_unknown` без `process_restarted` фоновою задачею: прохід її не чекає; бот з
    невизначеним ордером лишається `RECONCILING`; розв'язано — новий прохід його випускає."""
    ref = await _unknown(world)
    await _place(world, limit(Side.BUY, "0.010", "50000", client_order_id=ref.client_order_id))
    world.hold = asyncio.Event()
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert report.resolving == (ref.id,)
    assert reconcile.resolving == {ref.id}
    assert report.resumed == ()
    assert await _bot(world) == ("RECONCILING", [])
    assert not world.stream.reconcile_requested.is_set()
    # Другий прохід, поки розв'язання в польоті: друга задача на той самий ордер не стартує.
    report = await reconcile.run_pass()
    assert report.resolving == ()
    world.hold.set()
    await reconcile.settle()
    assert reconcile.resolving == frozenset()
    assert (await _state(world, ref.id))[0] == "OPEN"
    assert world.stream.reconcile_requested.is_set()
    report = await reconcile.run_pass()
    assert report.resumed == (world.bot,)


async def test_missing_exit_is_retried_by_the_reconcile(world: World) -> None:
    """ТЗ §7.2 крок 5: `Resolution.retry` виконує звірка — новий `reduceOnly` з новим `clientOrderId`, `PROTECTION`."""
    await _place(world, market(Side.BUY, "0.010", client_order_id=new_client_order_id(HOST)))
    exit_ref = await _unknown(world, reduce_only=True, side="SELL")
    reconcile = world.reconcile()
    await reconcile.run_pass()
    await reconcile.settle()
    assert (await _state(world, exit_ref.id))[0] == "REJECTED"
    placed = world.fake.calls_to("place_order")[1:]
    assert len(placed) == 1
    request = placed[0].args["request"]
    assert isinstance(request, PlaceOrderRequest)
    assert request.reduce_only
    assert request.client_order_id != exit_ref.client_order_id
    assert placed[0].priority is RequestPriority.PROTECTION
    assert world.stream.reconcile_requested.is_set()


async def test_escalated_resolution_waits_for_the_next_regular_pass(world: World) -> None:
    """Ескальоване розв'язання (біржа недоступна довше `unknown_escalation_s`) не будить новий прохід одразу: інакше
    кожне повторне розв'язання давало б новий CRITICAL у циклі без паузи."""
    ref = await _unknown(world)
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable(), times=1_000)
    reconcile = world.reconcile()
    await reconcile.run_pass()
    await reconcile.settle()
    assert (await _state(world, ref.id))[0] == "SUBMISSION_UNKNOWN"
    assert await _bot(world) == ("ERROR", [])
    assert not world.stream.reconcile_requested.is_set()


# --- крок 5: fills від REST-горизонту ---


async def test_fills_are_backfilled_from_the_rest_horizon_with_overlap(world: World) -> None:
    reconcile = world.reconcile()
    first_at = world.clock.now_ms()
    await reconcile.run_pass()
    world.clock.advance(20_000)
    await reconcile.run_pass()
    account_windows = [start for start, symbol in world.fake.execution_starts if symbol is None]
    assert account_windows == [
        first_at - FIRST_BACKFILL_LOOKBACK_MS - FILL_BACKFILL_OVERLAP_MS,
        first_at - FILL_BACKFILL_OVERLAP_MS,
    ]


async def test_failed_backfill_keeps_the_horizon(world: World) -> None:
    reconcile = world.reconcile()
    first_at = world.clock.now_ms()
    await reconcile.run_pass()
    world.clock.advance(20_000)
    world.fake.fail_next("fetch_executions", Fault.unavailable())
    assert (await reconcile.run_pass()).failure is ReconcileFailure.EXPECTED
    world.clock.advance(20_000)
    await reconcile.run_pass()
    account_windows = [start for start, symbol in world.fake.execution_starts if symbol is None]
    assert account_windows[1:] == [first_at - FILL_BACKFILL_OVERLAP_MS] * 2


async def test_first_backfill_ignores_fills_recorded_by_this_process(world: World) -> None:
    """Рішення власника (питання (б) рев'ю T5.1 2/3): поки свого REST-горизонту немає, перше вікно — як у стартової,
    від останнього fill попереднього процесу. Fill, записаний потоком цього процесу, не зсуває вікно повз простій
    (аномалія стартової `FILL_INGEST_FAILED` передає акаунт періодичній з діркою простою)."""
    async with world.engine.begin() as conn:
        order_id = await make_order(conn, world.account, "demo", world.bot, state="OPEN", exchange_order_id="ex-1")
        # `exec_id` унікальний на всю БД воркера, а БД між тестами не чиститься: літерал збігався з тестом-близнюком
        # іншого файлу на тому самому воркері (`uq_fills_exec_id`, нестабільний тест з T5.2 1/5).
        suffix = uuid.uuid4().hex[:8]
        for exec_id, ts, created in (
            (f"e-old-{suffix}", FAKE_NOW_MS - 7_200_000, world.process_started_at_ms - 1),
            (f"e-new-{suffix}", FAKE_NOW_MS + 60_000, world.process_started_at_ms + 10),
        ):
            await conn.execute(
                insert(Fill).values(
                    exec_id=exec_id,
                    order_id=order_id,
                    account_id=world.account,
                    mode="demo",
                    symbol=SYMBOL,
                    side="BUY",
                    price=D("60000"),
                    qty=D("0.001"),
                    fee=D("0"),
                    fee_currency="USDT",
                    is_maker=False,
                    ts_ms=ts,
                    created_at_ms=created,
                )
            )
    reconcile = world.reconcile()
    await reconcile.run_pass()
    account_windows = [start for start, symbol in world.fake.execution_starts if symbol is None]
    assert account_windows[0] == FAKE_NOW_MS - 7_200_000 - FILL_BACKFILL_OVERLAP_MS


# --- крок 6: позиція живого входу ---


async def test_position_of_an_entry_in_flight_is_not_an_unknown_position(world: World) -> None:
    """Fill входу ще не дійшов до БД (журнал виконань відстає), а біржа позицію вже показує: це гонка з живим входом,
    а не невідома позиція — без паузи `UNKNOWN_POSITION` (лише вручну), звірка лише не підтверджується."""
    ref = await _submitting(world)
    await world.fake.place_order(
        market(Side.BUY, "0.010", stop_loss="55000", client_order_id=ref.client_order_id),
        priority=RequestPriority.RECONCILE,
    )
    world.fake.hide_fills = True
    report = await world.reconcile().run_pass()
    assert report.anomalies == (Anomaly.POSITION_ENTRY_IN_FLIGHT,)
    assert report.entries_in_flight == (SYMBOL,)
    assert report.unknown_positions == ()
    assert await _bot(world) == ("RECONCILING", [])
    assert (SYMBOL, "periodic_entry_in_flight") in world.protection.checks


async def test_position_of_an_entry_in_flight_is_adopted_when_its_fills_arrive(world: World) -> None:
    """Fills символу дійшли між дозавантаженням акаунта і читанням позицій: вхід усиновлюється, позиція звіряється."""
    ref = await _submitting(world)
    await world.fake.place_order(
        market(Side.BUY, "0.010", stop_loss="55000", client_order_id=ref.client_order_id),
        priority=RequestPriority.RECONCILE,
    )
    world.fake.hide_account_fills = True
    report = await world.reconcile().run_pass()
    assert report.anomalies == ()
    assert report.unknown_positions == ()
    # Fill записано — вхід уже не невизначений, бот виходить без паузи `UNKNOWN_POSITION`.
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])
    async with world.sessions() as session:
        order = (await session.execute(select(Order).where(Order.id == ref.id))).scalar_one()
    assert order.position_id is not None


async def test_position_without_an_entry_in_flight_is_still_unknown(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.010"))
    report = await world.reconcile().run_pass()
    assert report.unknown_positions == (SYMBOL,)
    # Невідома позиція звірку не зупиняє: бот виходить у `PAUSED` з причиною «лише вручну».
    assert await _bot(world) == ("PAUSED", ["UNKNOWN_POSITION"])


# --- крок 7: `LEVERAGE_MISMATCH` ---


async def test_fixed_leverage_clears_the_mismatch_of_a_reconciling_bot(world: World) -> None:
    await world.fake.set_leverage(priority=RequestPriority.RECONCILE, symbol=SYMBOL, leverage=D("5"))
    await _bot_position(world, trade_leverage="2")
    await _set_bot(world, "RECONCILING", ["LEVERAGE_MISMATCH"])
    report = await world.reconcile().run_pass()
    assert report.leverage_lowered == (SYMBOL,)
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


async def test_mismatch_of_a_paused_bot_is_cleared_only_by_a_confirmed_pass(world: World) -> None:
    """`PAUSED` без інших причин після зняття `LEVERAGE_MISMATCH` стає `RUNNING`: лише за підтвердженим проходом."""
    await _bot_position(world, trade_leverage="2")
    await _set_bot(world, "PAUSED", ["LEVERAGE_MISMATCH"])
    world.stream.connected_at_ms = None
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    assert not report.confirmed
    assert await _bot(world) == ("PAUSED", ["LEVERAGE_MISMATCH"])
    world.stream.connected_at_ms = FAKE_NOW_MS
    report = await reconcile.run_pass()
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


# --- time-stop: повторне закриття позиції, старшої за `max_hold_bars` (ТЗ §6.6, §11.4; T4.5 частина 3/3) ---


async def _aged_position(
    world: World,
    *,
    age_bars: int,
    max_hold_bars: int = 2,
    signal: bool = True,
    opened_offset_ms: int = 0,
    side: str = "BUY",
) -> uuid.UUID:
    """Позиція бота (1h), чия свічка входу відкрилась `age_bars` барів тому. Без сигналу відлік — від
    `opened_at_ms` (зсунутого на `opened_offset_ms` від відкриття свічки), округленого вниз до бару."""
    position_id = await _bot_position(world, side=side, stop_loss="55000" if side == "BUY" else "65000")
    entry_ms = world.clock.now_ms() - world.clock.now_ms() % HOUR_MS - age_bars * HOUR_MS
    values: dict[str, Any] = {"max_hold_bars": max_hold_bars, "opened_at_ms": entry_ms + opened_offset_ms}
    async with world.engine.begin() as conn:
        if signal:
            values["signal_id"] = await make_signal(conn, world.bot, world.model, entry_ms=entry_ms)
        await conn.execute(update(Position).where(Position.id == position_id).values(**values))
    await _set_bot(world, "RECONCILING")
    return position_id


def _closes(world: World, since: int = 0) -> list[tuple[PlaceOrderRequest, RequestPriority | None]]:
    """Відправлені `reduceOnly`-ордери (запит і пріоритет), починаючи з виклику `since`."""
    out: list[tuple[PlaceOrderRequest, RequestPriority | None]] = []
    for call in world.fake.calls_to("place_order")[since:]:
        request = call.args["request"]
        assert isinstance(request, PlaceOrderRequest)
        if request.reduce_only:
            out.append((request, call.priority))
    return out


async def _exchange_qty(world: World) -> D:
    positions = await world.fake.fetch_positions(priority=RequestPriority.RECONCILE)
    return sum((position.qty for position in positions if position.symbol == SYMBOL), D("0"))


async def test_position_past_its_time_stop_is_closed_by_a_reduce_only_market_order(world: World) -> None:
    """Вік позиції ≥ `max_hold_bars` (від свічки входу сигналу), позиція на біржі є, виходу в дорозі немає →
    `reduceOnly` market на розмір позиції біржі, новий `clientOrderId`, пріоритет `PROTECTION`."""
    position_id = await _aged_position(world, age_bars=2)
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert report.ok  # закриття — захисна дія, а не умова звірки
    assert report.resumed == (world.bot,)
    closes = _closes(world)
    assert len(closes) == 1
    request, priority = closes[0]
    assert (request.side, request.order_type, request.qty) == (Side.SELL, OrderType.MARKET, D("0.010"))
    assert priority is RequestPriority.PROTECTION
    assert report.time_stops == (position_id,)
    assert await _exchange_qty(world) == D("0")
    async with world.sessions() as session:
        order = (
            await session.execute(select(Order).where(Order.client_order_id == request.client_order_id))
        ).scalar_one()
    assert (order.origin, order.reduce_only, order.position_id, order.bot_id) == ("BOT", True, position_id, world.bot)


async def test_position_younger_than_its_time_stop_is_left_alone(world: World) -> None:
    await _aged_position(world, age_bars=1)
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert _closes(world) == []
    assert report.time_stops == ()
    assert await _exchange_qty(world) == D("0.010")


@pytest.mark.parametrize(("age_bars", "closed"), [(2, True), (1, False)], ids=["due", "not-due"])
async def test_time_stop_without_a_signal_counts_from_the_bar_of_opening(
    world: World, age_bars: int, closed: bool
) -> None:
    """Без сигналу — `opened_at_ms`, округлений вниз до таймфрейму бота: fill через 10 хв після відкриття свічки не
    зсуває межу на 10 хв (інакше time-stop запізнився б на бар, ТЗ §5.2.1)."""
    await _aged_position(world, age_bars=age_bars, signal=False, opened_offset_ms=10 * 60_000)
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert bool(_closes(world)) is closed
    assert bool(report.time_stops) is closed


async def test_time_stop_waits_for_an_exit_already_in_flight(world: World) -> None:
    """Вихід бота в дорозі (`SUBMITTING`: відправка може бути в польоті) — нового не відправляємо: його долю вирішить
    відправка або розв'язання; повтор — коли вихід стане термінальним без закриття позиції."""
    await _aged_position(world, age_bars=3)
    exit_ref = await _submitting(world, reduce_only=True, side="SELL")
    before = len(world.fake.calls_to("place_order"))
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert _closes(world, before) == []
    assert report.time_stops == ()
    assert (await _state(world, exit_ref.id))[0] == "SUBMITTING"


async def test_rejected_time_stop_close_is_repeated_with_a_new_client_order_id(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """ТЗ §6.6: закриття за time-stop, що стало `REJECTED`, повторюється наступним проходом новим ордером."""
    await _aged_position(world, age_bars=2)
    world.fake.fail_next("place_order", Fault.rejected(code="110017", reason="injected"))
    reconcile = world.reconcile()
    await reconcile.run_pass()
    await reconcile.settle()
    first = _closes(world)
    assert len(first) == 1
    assert await _exchange_qty(world) == D("0.010")
    assert len(_events(logs, "periodic_time_stop_rejected", "critical")) == 1
    await reconcile.run_pass()
    await reconcile.settle()
    second = _closes(world)
    assert len(second) == 2
    assert second[1][0].client_order_id != first[0][0].client_order_id
    assert await _exchange_qty(world) == D("0")


async def test_time_stop_is_left_to_an_active_emergency_stop(world: World) -> None:
    """Активний Emergency Stop закриває позиції сам (протокол T4.6): звірка не шле паралельного закриття."""
    await _aged_position(world, age_bars=5)
    await request_emergency_stop(world.sessions, account_id=world.account, trigger="UI", reason="test")
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert _closes(world) == []
    assert report.time_stops == ()
    assert await _exchange_qty(world) == D("0.010")


async def test_position_without_max_hold_bars_has_no_time_stop(world: World) -> None:
    position_id = await _bot_position(world)
    async with world.engine.begin() as conn:
        await conn.execute(update(Position).where(Position.id == position_id).values(opened_at_ms=0))
    await _set_bot(world, "RECONCILING")
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert _closes(world) == []
    assert report.time_stops == ()


async def test_short_position_past_its_time_stop_is_closed_by_a_buy(world: World) -> None:
    position_id = await _aged_position(world, age_bars=2, side="SELL")
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    closes = _closes(world)
    assert [(request.side, request.qty) for request, _ in closes] == [(Side.BUY, D("0.010"))]
    assert report.time_stops == (position_id,)


@pytest.mark.parametrize(
    ("age_ms", "closed"), [(CREATED_ENTRY_MAX_AGE_MS + 1, True), (1_000, False)], ids=["stale", "fresh"]
)
async def test_created_exit_waits_only_while_it_is_fresh(
    world: World, logs: list[MutableMapping[str, Any]], age_ms: int, closed: bool
) -> None:
    """`CREATED`-вихід, старший за `CREATED_ENTRY_MAX_AGE_MS`, не відправлений і нічий (відправку обірвано до
    write-ahead): time-stop його не чекає (інакше вимкнувся б назавжди), про нього — CRITICAL раз на ордер."""
    await _aged_position(world, age_bars=2)
    await _created(world, reduce_only=True, age_ms=age_ms)
    reconcile = world.reconcile()
    await reconcile.run_pass()
    await reconcile.settle()
    await reconcile.run_pass()
    await reconcile.settle()
    assert len(_closes(world)) == (1 if closed else 0)
    assert len(_events(logs, "periodic_created_exit_stale", "critical")) == (1 if closed else 0)


async def test_time_stop_does_not_close_a_position_closed_after_the_snapshot(world: World) -> None:
    """Позицію закрили (і відкрили нову) між знімком проходу й відправкою: стару перечитуємо після читання біржі —
    закриття не відправляється, нову позицію не зачеплено."""
    position_id = await _aged_position(world, age_bars=2)

    async def close_in_db() -> None:
        async with world.engine.begin() as conn:
            await conn.execute(
                update(Position)
                .where(Position.id == position_id)
                .values(status="CLOSED", closed_at_ms=world.clock.now_ms(), realized_pnl=D("0"))
            )

    world.fake.on_reread.append(close_in_db)
    reconcile = world.reconcile()
    await reconcile.run_pass()
    await reconcile.settle()
    assert _closes(world) == []
    assert await _exchange_qty(world) == D("0.010")


async def test_time_stop_skips_a_size_mismatch(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    """Розмір біржі ≠ розміру з fills (крок 6, `POSITION_SIZE_MISMATCH`): чужу частину позиції не закриваємо."""
    await _aged_position(world, age_bars=2)
    world.fake.position_overrides[SYMBOL] = {"qty": D("0.015")}  # на біржі більше, ніж у fills (ручна доливка)
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert Anomaly.POSITION_SIZE_MISMATCH in report.anomalies
    assert _closes(world) == []
    assert _events(logs, "periodic_time_stop_size_mismatch", "warning")
    assert await _exchange_qty(world) == D("0.015")


async def test_failed_time_stop_close_does_not_fail_the_pass(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Збій закриття (біржа недоступна на свіжому читанні) — у фоновій задачі: прохід підтверджено, боти виходять,
    закриття повторить наступний прохід."""
    await _aged_position(world, age_bars=2)

    async def unavailable() -> None:
        raise ExchangeUnavailable("injected")

    world.fake.on_reread.append(unavailable)
    reconcile = world.reconcile()
    report = await reconcile.run_pass()
    await reconcile.settle()
    assert report.ok
    assert _events(logs, "periodic_time_stop_failed", "warning")
    assert _closes(world) == []
    world.fake.on_reread.clear()
    await reconcile.run_pass()
    await reconcile.settle()
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


async def test_future_entry_candle_is_critical_once(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    """`check_time_stop` → `ValueError` (свічка входу в майбутньому): не «не закривати назавжди», а CRITICAL раз на
    позицію й повтор."""
    position_id = await _aged_position(world, age_bars=2, signal=False)
    async with world.engine.begin() as conn:
        await conn.execute(
            update(Position).where(Position.id == position_id).values(opened_at_ms=world.clock.now_ms() + 2 * HOUR_MS)
        )
    reconcile = world.reconcile()
    await reconcile.run_pass()
    await reconcile.run_pass()
    assert len(_events(logs, "periodic_time_stop_check_failed", "critical")) == 1
    assert len(_events(logs, "periodic_time_stop_check_failed", "warning")) == 1


# --- run(): інтервал, прапорець, зупинка ---


async def test_run_passes_on_the_interval_or_request_and_cancels_resolutions_on_stop(world: World) -> None:
    ref = await _unknown(world)
    world.hold = asyncio.Event()  # розв'язання висить, доки задачу не скасують
    waits: list[int] = []

    async def waiter(event: asyncio.Event, timeout_ms: int) -> None:
        waits.append(timeout_ms)
        if len(waits) == 2:
            raise asyncio.CancelledError

    reconcile = world.reconcile(waiter=waiter)
    with pytest.raises(asyncio.CancelledError):
        await reconcile.run()
    assert waits == [world.settings.reconcile_interval_s * 1_000] * 2
    assert len(world.fake.calls_to("fetch_open_orders")) == 2
    assert reconcile.resolving == frozenset()
    assert (await _state(world, ref.id))[0] == "SUBMISSION_UNKNOWN"


# --- сценарій розриву приватного WS на справжньому супервізорі (ТЗ §11.2, 5 кроків) ---


class _Recheck:
    def __init__(self) -> None:
        self.rechecks: list[str] = []

    def request_recheck(self, *, reason: str) -> None:
        self.rechecks.append(reason)


class _Equity:
    def request(self) -> None:
        return None

    async def run(self) -> None:
        await asyncio.Event().wait()


@dataclass
class Live:
    world: World
    stream: AccountStream
    reconcile: PeriodicReconcile
    gate: asyncio.Event  # закритий — реконект чекає (розрив триває)


@pytest_asyncio.fixture
async def live(world: World) -> AsyncIterator[Live]:
    gate = asyncio.Event()
    gate.set()

    async def stream_sleep(ms: int) -> None:
        await gate.wait()
        await asyncio.sleep(0)

    stream = AccountStream(
        world.sessions,
        world.fake,
        account_id=world.account,
        clock=_Recheck(),
        equity=_Equity(),
        protection=world.protection,
        sleep=stream_sleep,
        jitter=lambda: 0.5,
    )
    task = asyncio.create_task(stream.run())
    try:
        await _until(lambda: stream.connected_at_ms is not None, "підключення")
        await _until(lambda: stream.idle and all(n == 0 for n in world.fake.pending_stream_events()), "обробка подій")
        yield Live(world=world, stream=stream, reconcile=world.reconcile(stream=stream), gate=gate)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def _bot_is(world: World, expected: tuple[str, list[str]], bot: uuid.UUID | None = None) -> None:
    async def check() -> bool:
        return await _bot(world, bot) == expected

    await _until(check, f"бот {expected}")


async def test_ws_break_scenario(live: Live) -> None:
    """ТЗ §11.2, розрив приватного WS: (1) розрив виявлено → (2) боти акаунта `RECONCILING` → (3) REST-звірка без
    потоку (ордери, fills), не підтверджена → (4) після реконекту — звірка, боти в попередній статус."""
    world, stream, reconcile = live.world, live.stream, live.reconcile
    paused = await _other_bot(world, "RECONCILING", ["DAILY_LOSS"])
    assert (await reconcile.run_pass()).ok
    assert await _bot(world) == ("RUNNING", [])
    assert await _bot(world, paused) == ("PAUSED", ["DAILY_LOSS"])
    assert stream.entries_confirmed
    order_id, cid, _ = await _known(world)

    # (1) розрив: потік не підключений, покоління росте, прапорець звірки стоїть.
    live.gate.clear()
    generation = stream.generation
    world.fake.ws_disconnect()
    await _until(lambda: stream.connected_at_ms is None, "розрив")
    assert stream.generation > generation
    assert not stream.entries_confirmed
    assert stream.reconcile_requested.is_set()
    # (2) усі боти акаунта → `RECONCILING`, причини паузи лишаються.
    await _bot_is(world, ("RECONCILING", []))
    await _bot_is(world, ("RECONCILING", ["DAILY_LOSS"]), paused)

    # (3) поки потоку немає: ордер скасовано на біржі (кадр WS нікому не дійде) — REST-звірка це бачить.
    await world.fake.cancel_order(priority=RequestPriority.RECONCILE, symbol=SYMBOL, client_order_id=cid)
    report = await reconcile.run_pass()
    assert not report.stream_connected
    assert report.known_orders == (order_id,)
    assert await _state(world, order_id) == ("CANCELED", D("0"))
    assert not report.confirmed
    assert await _bot(world) == ("RECONCILING", [])
    assert not stream.reconcile_requested.is_set()

    # (4) реконект: `StreamConnected` — тригер, новий прохід підтверджує, боти — у попередній статус.
    live.gate.set()
    await _until(lambda: stream.connected_at_ms is not None, "реконект")
    assert stream.reconcile_requested.is_set()
    await _until(lambda: stream.idle, "диспетчер")
    report = await reconcile.run_pass()
    assert report.ok, report
    assert await _bot(world) == ("RUNNING", [])
    assert await _bot(world, paused) == ("PAUSED", ["DAILY_LOSS"])
    assert stream.entries_confirmed


async def test_ws_break_longer_than_the_escalation_is_critical(
    live: Live, logs: list[MutableMapping[str, Any]]
) -> None:
    """ТЗ §11.2 п. 5: звірка не вдається довше `reconcile_escalation_s` — CRITICAL (позиція весь час під SL)."""
    world, stream, reconcile = live.world, live.stream, live.reconcile
    live.gate.clear()
    world.fake.ws_disconnect()
    await _until(lambda: stream.connected_at_ms is None, "розрив")
    interval_ms = world.settings.reconcile_interval_s * 1_000
    reports: list[PeriodicReport] = []
    for _ in range(world.settings.reconcile_escalation_s * 1_000 // interval_ms + 1):
        reports.append(await reconcile.run_pass())
        world.clock.advance(interval_ms)
    assert [report.escalated for report in reports].count(True) == 1
    assert len(_events(logs, "reconcile_escalated", "critical")) == 1
    assert not any(report.confirmed for report in reports)
    live.gate.set()
    await _until(lambda: stream.connected_at_ms is not None, "реконект")
    await _until(lambda: stream.idle, "диспетчер")
    assert (await reconcile.run_pass()).ok
    assert _events(logs, "reconcile_recovered")


async def test_pass_started_before_the_stream_connected_is_not_confirmed(live: Live) -> None:
    """Рев'ю T4.0: звірка, що почалась до `StreamConnected`, покоління не підтверджує; підключення — тригер, і новий
    прохід підтверджує."""
    world, stream, reconcile = live.world, live.stream, live.reconcile
    live.gate.clear()
    world.fake.ws_disconnect()
    await _until(lambda: stream.connected_at_ms is None, "розрив")

    async def reconnect_mid_pass() -> None:
        live.gate.set()
        await _until(lambda: stream.connected_at_ms is not None, "реконект посеред проходу")
        await _until(lambda: stream.idle, "диспетчер")

    world.fake.on_open_orders.append(reconnect_mid_pass)
    report = await reconcile.run_pass()
    assert not report.confirmed
    assert await _bot(world) == ("RECONCILING", [])
    assert stream.reconcile_requested.is_set()
    world.fake.on_open_orders.clear()
    assert (await reconcile.run_pass()).ok
    assert await _bot(world) == ("RUNNING", [])


async def test_trigger_while_starting_keeps_the_bot_starting(live: Live) -> None:
    """Рев'ю T4.0: тригер під час `STARTING` — бот лишається `STARTING` (покоління росте); вихід — наступним
    підтвердженим проходом."""
    world, stream, reconcile = live.world, live.stream, live.reconcile
    await _set_bot(world, "RUNNING")
    async with world.sessions() as session, session.begin():
        await mark_process_start(session, world.account)
    assert await _bot(world) == ("STARTING", [])

    async def trigger() -> None:
        await stream.trigger("fill_anomaly")

    world.fake.on_open_orders.append(trigger)
    report = await reconcile.run_pass()
    assert not report.confirmed
    assert await _bot(world) == ("STARTING", [])
    world.fake.on_open_orders.clear()
    report = await reconcile.run_pass()
    assert report.ok
    assert report.resumed == (world.bot,)
    assert await _bot(world) == ("RUNNING", [])


# --- крок 2а: Emergency Stop `COMPLETED` → крок 2 (T4.6, 3/3; Б1 §6.3) ---


class _Waker:
    def __init__(self) -> None:
        self.calls: list[tuple[uuid.UUID, uuid.UUID]] = []

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        self.calls.append((account_id, run_id))


async def _completed_run(world: World) -> uuid.UUID:
    run_id = await request_emergency_stop(world.sessions, account_id=world.account, trigger="UI", reason="test")
    async with world.engine.begin() as conn:
        await conn.execute(
            update(EmergencyRun)
            .where(EmergencyRun.id == run_id)
            .values(status="COMPLETED", completed_at_ms=world.clock.now_ms(), current_step=6)
        )
    return run_id


async def test_completed_run_with_a_position_again_returns_to_step_2_and_wakes_the_protocol(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    run_id = await _completed_run(world)
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    waker = _Waker()

    report = await world.reconcile(emergency=waker).run_pass()

    assert report.emergency_reopened == run_id
    assert waker.calls == [(world.account, run_id)]
    run = await load_active_run(world.sessions, world.account)
    assert run is not None
    assert (run.id, run.status, run.current_step, run.completed_at_ms) == (run_id, "RUNNING", 2, None)
    async with world.sessions() as session:
        step = (
            await session.execute(
                select(EmergencyStep).where(EmergencyStep.run_id == run_id, EmergencyStep.error == REOPENED)
            )
        ).scalar_one()
    assert step.details is not None
    assert step.details["positions"] == [f"{SYMBOL}:LONG:0.01"]
    assert [e["log_level"] for e in logs if e["event"] == "emergency_stop_reopened"] == ["critical"]
    # Звірка сама нічого не закриває: закриття — протокол (крок 7а теж чекає, Б1 §6.3).
    assert world.fake.calls_to("place_order") == []


async def test_completed_run_with_a_manual_order_again_returns_to_step_2(world: World) -> None:
    run_id = await _completed_run(world)
    world.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("40000"))

    report = await world.reconcile(emergency=_Waker()).run_pass()

    assert report.emergency_reopened == run_id


async def test_completed_run_stays_completed_when_only_foreign_orders_remain(world: World) -> None:
    run_id = await _completed_run(world)
    world.fake.place_external_order(
        symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("40000"), client_order_id="tbzz" + "0" * 32
    )
    waker = _Waker()

    report = await world.reconcile(emergency=waker).run_pass()

    assert report.emergency_reopened is None
    assert waker.calls == []
    run = await load_active_run(world.sessions, world.account)
    assert run is not None
    assert (run.id, run.status) == (run_id, "COMPLETED")


async def test_running_run_is_not_touched_by_the_reconcile(world: World) -> None:
    run_id = await request_emergency_stop(world.sessions, account_id=world.account, trigger="UI", reason="test")
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    waker = _Waker()

    report = await world.reconcile(emergency=waker).run_pass()

    assert report.emergency_reopened is None
    # Активний запуск — лише пробудження задачі (рев'ю 3/3, п. 5: загублений `wake` не лишає запуск без протоколу).
    assert waker.calls == [(world.account, run_id)]
    run = await load_active_run(world.sessions, world.account)
    assert run is not None
    assert (run.id, run.status, run.current_step) == (run_id, "RUNNING", 1)


async def test_failed_emergency_check_does_not_break_the_pass_and_is_retried(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    run_id = await _completed_run(world)
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    fetch_open_orders = world.fake.fetch_open_orders
    failed: list[str] = []

    async def fail_symbol_read(*, priority: RequestPriority, symbol: str | None = None) -> list[ExchangeOrder]:
        # Читання за символом — лише крок 2а (крок 3 читає весь акаунт): перше — збій біржі.
        if symbol is not None and not failed:
            failed.append(symbol)
            raise ExchangeUnavailable("injected")
        return await fetch_open_orders(priority=priority, symbol=symbol)

    world.fake.fetch_open_orders = fail_symbol_read  # type: ignore[method-assign]
    waker = _Waker()
    reconcile = world.reconcile(emergency=waker)

    report = await reconcile.run_pass()

    assert report.emergency_reopened is None
    assert report.failure is None
    assert [e["log_level"] for e in logs if e["event"] == "periodic_emergency_check_failed"] == ["warning"]
    assert (await reconcile.run_pass()).emergency_reopened == run_id
    assert waker.calls == [(world.account, run_id)]


async def test_without_a_waker_the_reopen_is_reported_critical(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    run_id = await _completed_run(world)
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    logs.clear()

    report = await world.reconcile().run_pass()

    assert report.emergency_reopened == run_id
    requested = [e for e in logs if e["event"] == "emergency_stop_requested"]
    assert [(e["log_level"], e["run_id"], e["trigger"]) for e in requested] == [("critical", str(run_id), "UI")]


async def test_emergency_check_runs_after_a_failed_pass_and_wake_failure_is_critical(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Крок 2а — за будь-якого результату проходу (після допуску); збій `wake` — CRITICAL, запуск уже `RUNNING`."""
    run_id = await _completed_run(world)
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    world.fake.fail_next("fetch_executions", Fault.unavailable())

    class _Broken:
        def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
            raise RuntimeError("boom")

    report = await world.reconcile(emergency=_Broken()).run_pass()

    assert report.emergency_reopened == run_id
    assert [e["log_level"] for e in logs if e["event"] == "emergency_wake_failed"] == ["critical"]
    run = await load_active_run(world.sessions, world.account)
    assert run is not None
    assert run.status == "RUNNING"
