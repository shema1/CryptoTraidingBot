"""Стартова звірка акаунта, кроки 0–5 (ТЗ §11.1, §11.4, §6.4; T4.4 частина 2/3; документ блоку Б1 §6.3).

`FakeExchangeAdapter` (ордери, fills, збої) + справжня тестова БД + підмінний годинник. Межа біржі — адаптер: ордери,
яких Fake поставити не може (ручні, неточного формату, статус `UNKNOWN`), підкладаються обгорткою над його методами.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterator, MutableMapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy import insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.core.config import Settings
from app.data.time_sync import ClockBlockReason, ClockState, ReconcileTicket
from app.exchange.accounts import TradingBlock, run_startup_key_checks
from app.exchange.bybit import ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.errors import AdapterConfigError, ExchangeTimeout, ExchangeUnavailable
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.key_check import ApiKeyInfo
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    ExchangeOrderStatus,
    ExecType,
    OrderType,
    PlaceOrderRequest,
    PositionSide,
    PositionUpdate,
    Side,
    StopOrderType,
    TimeInForce,
    new_client_order_id,
)
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order as ExchangeOrder
from app.exchange.types import Position as ExchangePosition
from app.protection.positions import apply_fill, mark_protected
from app.reconcile.startup import (
    EXECUTIONS_LAG_MS,
    Anomaly,
    StartupBlock,
    StartupFailure,
    StartupReconcile,
    StartupReport,
)
from app.reconcile.stream import FILL_BACKFILL_OVERLAP_MS, FIRST_BACKFILL_LOOKBACK_MS, ReconcileToken
from app.risk.models import SystemState
from app.risk.permit import EntryPermit, issue_entry_permit
from app.trading.bot_status import add_pause_reason, mark_process_start
from app.trading.fills import FillOutcome, FillResult, ingest_fill
from app.trading.models import Bot, DecisionLog, Fill, Order, OrderEvent, Position, Signal
from app.trading.order_state import NewOrder, OrderRef, begin_submission, create_order, transition_order
from app.trading.submission import NOT_SENT_CODE, ResolutionOutcome
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_bot, make_model, make_order, make_signal, ok, position_values
from tests.exchange.factories import FAKE_NOW_MS, OTHER_SYMBOL, SYMBOL, limit, make_fake, market
from tests.permits import permit_for

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
HOST = "aa"
KEY = "AAkeyForStartupTest01"
SECRET = "AAsecretForStartupTest0123456789"  # noqa: S105 — вигаданий рядок


def _settings() -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        host_id=HOST,
        bybit_demo_api_key=SecretStr(KEY),
        bybit_demo_api_secret=SecretStr(SECRET),
    )


def _key_info() -> ApiKeyInfo:
    return ApiKeyInfo(
        read_only=False,
        permissions={"ContractTrade": ("Order", "Position"), "Derivatives": ("DerivativesTrade",)},
        ip_bound=True,
        is_master=False,
        deadline_day=None,
        expired_at=None,
        uta=1,
    )


class _KeySource:
    async def fetch_api_key_info(self) -> ApiKeyInfo:
        return _key_info()


@asynccontextmanager
async def _key_sources(
    account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials
) -> AsyncIterator[_KeySource]:
    yield _KeySource()


class _ConfigCheck:
    """`verify_account_config` адаптера Bybit: записує виклики (і порядок відносно квитків), може падати."""

    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.symbols: list[list[str]] = []
        self.error: BaseException | None = None

    async def verify_account_config(self, symbols: Collection[str]) -> None:
        self.events.append("verify_account_config")
        self.symbols.append(list(symbols))
        if self.error is not None:
            raise self.error


class _Clock:
    """Частина `ClockGuard`: квитки, вимір дрейфу, підтвердження; `blocked` — причини блоку входів області."""

    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.scopes: list[str] = []
        self.confirmed: list[ReconcileTicket] = []
        self.blocked: tuple[ClockBlockReason, ...] = ()

    def begin_reconcile(self, scope: str) -> ReconcileTicket:
        self.events.append("clock.begin_reconcile")
        self.scopes.append(scope)
        return ReconcileTicket(scope=scope, epoch=0)

    async def check_drift(self) -> ClockState:
        self.events.append("clock.check_drift")
        return self.state(None)

    def confirm_reconciled(self, ticket: ReconcileTicket) -> None:
        self.events.append("clock.confirm_reconciled")
        self.confirmed.append(ticket)

    def state(self, scope: str | None = None) -> ClockState:
        return ClockState(
            block_reasons=self.blocked,
            offset_ms=0,
            uncertainty_ms=5,
            drift_bound_ms=0,
            sample_age_ms=0,
            jump_epoch=0,
            scope=scope,
            reconciled_epoch=0,
        )


class _Stream:
    def __init__(self, account_id: uuid.UUID, events: list[str]) -> None:
        self._account_id = account_id
        self.events = events
        self.connected_at_ms: int | None = FAKE_NOW_MS
        self.accept = True
        self.confirmed: list[ReconcileToken] = []
        self.triggers: list[str] = []

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    def begin_reconcile(self) -> ReconcileToken:
        self.events.append("stream.begin_reconcile")
        return ReconcileToken(generation=1, started_at_ms=FAKE_NOW_MS, started_mono_ms=0)

    def confirm_reconciled(self, token: ReconcileToken) -> bool:
        """`AccountStream.confirm_reconciled`: `accept = False` — покоління змінилось під час звірки."""
        self.events.append("stream.confirm_reconciled")
        if self.accept:
            self.confirmed.append(token)
        return self.accept

    async def trigger(self, reason: str) -> None:
        """`AccountStream.trigger`: тригер звірки (напр. `SUBMISSION_UNKNOWN` повтору виходу, T4.5)."""
        self.triggers.append(reason)


class _Protection:
    def __init__(self) -> None:
        self.fills: list[tuple[str, FillOutcome]] = []
        self.checks: list[tuple[str, str]] = []

    def check_symbol(self, symbol: str, *, reason: str) -> None:
        self.checks.append((symbol, reason))

    def fill_recorded(self, *, account_id: uuid.UUID, fill: ExchangeFill, result: FillResult) -> None:
        self.fills.append((fill.exec_id, result.outcome))

    def position_updated(self, *, account_id: uuid.UUID, update: PositionUpdate) -> None:
        return None


class _Exchange(FakeExchangeAdapter):
    """Fake з ордерами й fills, яких він сам поставити не може (ручні, `tb` неточного формату, статус `UNKNOWN`)."""

    extra_open: list[ExchangeOrder]
    extra_fills: list[ExchangeFill]
    extra_by_client_id: dict[str, ExchangeOrder | None]
    # Позиція біржі символу: `None` — біржа її не бачить; словник — поля, що відрізняються від позиції Fake.
    position_overrides: dict[str, dict[str, Any] | None]
    positions_error: BaseException | None
    # Позиції, яких не видно лише в повному знімку (`symbols=None`) або лише в точковому перечитуванні символу.
    snapshot_hidden: set[str]
    reread_hidden: set[str]
    on_reread: list[Callable[[], Awaitable[None]]]

    async def fetch_positions(
        self, *, priority: RequestPriority, symbols: Collection[str] | None = None
    ) -> list[ExchangePosition]:
        if self.positions_error is not None:
            raise self.positions_error
        if symbols is not None:
            for hook in self.on_reread:
                await hook()
        positions = await super().fetch_positions(priority=priority, symbols=symbols)
        hidden = self.snapshot_hidden if symbols is None else self.reread_hidden
        result: list[ExchangePosition] = []
        for position in positions:
            if position.symbol in hidden:
                continue
            if position.symbol not in self.position_overrides:
                result.append(position)
                continue
            override = self.position_overrides[position.symbol]
            if override is not None:
                result.append(position.model_copy(update=override))
        return result

    async def fetch_open_orders(self, *, priority: RequestPriority, symbol: str | None = None) -> list[ExchangeOrder]:
        orders = await super().fetch_open_orders(priority=priority, symbol=symbol)
        return orders + [order for order in self.extra_open if symbol is None or order.symbol == symbol]

    async def fetch_executions(
        self, *, priority: RequestPriority, start_ms: int, end_ms: int | None = None, symbol: str | None = None
    ) -> list[ExchangeFill]:
        fills = await super().fetch_executions(priority=priority, start_ms=start_ms, end_ms=end_ms, symbol=symbol)
        extra = [
            fill for fill in self.extra_fills if fill.ts_ms >= start_ms and (symbol is None or fill.symbol == symbol)
        ]
        return sorted(fills + extra, key=lambda fill: (fill.ts_ms, fill.exec_id))

    async def fetch_order_by_client_id(
        self, *, priority: RequestPriority, symbol: str, client_order_id: str
    ) -> ExchangeOrder | None:
        if client_order_id in self.extra_by_client_id:
            return self.extra_by_client_id[client_order_id]
        return await super().fetch_order_by_client_id(priority=priority, symbol=symbol, client_order_id=client_order_id)


def _exchange() -> _Exchange:
    fake = make_fake()
    fake.__class__ = _Exchange
    exchange: _Exchange = fake  # type: ignore[assignment]
    exchange.extra_open = []
    exchange.extra_fills = []
    exchange.extra_by_client_id = {}
    exchange.position_overrides = {}
    exchange.positions_error = None
    exchange.snapshot_hidden = set()
    exchange.reread_hidden = set()
    exchange.on_reread = []
    return exchange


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
    model: str
    fake: _Exchange
    clock: FakeClock
    settings: Settings
    process_started_at_ms: int
    events: list[str] = field(default_factory=list)
    protection: _Protection = field(default_factory=_Protection)
    sleeps: list[int] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.check = _ConfigCheck(self.events)
        self.guard = _Clock(self.events)
        self.stream = _Stream(self.account, self.events)

    async def sleep(self, ms: int) -> None:
        self.sleeps.append(ms)
        self.clock.advance(ms)

    def reconcile(self) -> StartupReconcile:
        return StartupReconcile(
            self.sessions,
            self.fake,
            account_id=self.account,
            settings=self.settings,
            account_check=self.check,
            clock=self.guard,
            stream=self.stream,
            process_started_at_ms=self.process_started_at_ms,
            protection=self.protection,
            sleeper=self.sleep,
        )

    async def run(self) -> StartupReport:
        return await self.reconcile().run()


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> World:
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        # Набір ключів режиму — `BYBIT_DEMO` (`account_trading_block`), а він унікальний: акаунт попереднього тесту
        # цього воркера отримує інший набір (і втрачає допуск, `KEY_SET_MISMATCH`).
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
    settings = _settings()
    started = fake_clock.now_ms()
    await run_startup_key_checks(sessions, settings, source_factory=_key_sources)
    async with sessions() as session, session.begin():
        await mark_process_start(session, account)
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


async def _orders(world: World) -> list[Order]:
    async with world.sessions() as session:
        rows = await session.scalars(
            select(Order).where(Order.account_id == world.account).order_by(Order.created_at_ms)
        )
        return list(rows)


async def _order_by_cid(world: World, client_order_id: str) -> Order | None:
    async with world.sessions() as session:
        return (
            await session.execute(select(Order).where(Order.client_order_id == client_order_id))
        ).scalar_one_or_none()


async def _bot(world: World, bot_id: uuid.UUID | None = None) -> tuple[str, list[str]]:
    async with world.sessions() as session:
        bot = (await session.execute(select(Bot).where(Bot.id == (bot_id or world.bot)))).scalar_one()
        return bot.status, list(bot.pause_reasons)


async def _fills(world: World) -> list[Fill]:
    async with world.sessions() as session:
        return list(await session.scalars(select(Fill).where(Fill.account_id == world.account)))


async def _place(world: World, request: Any) -> ExchangeOrder:
    ack = await world.fake.place_order(request, priority=RequestPriority.RECONCILE)
    found = await world.fake.fetch_order_by_client_id(
        priority=RequestPriority.RECONCILE, symbol=request.symbol, client_order_id=request.client_order_id
    )
    assert found is not None
    assert found.exchange_order_id == ack.exchange_order_id
    return found


def _order(**overrides: Any) -> ExchangeOrder:
    fields: dict[str, Any] = {
        "symbol": SYMBOL,
        "exchange_order_id": f"ex-{uuid.uuid4().hex}",
        "client_order_id": None,
        "side": Side.BUY,
        "order_type": OrderType.LIMIT,
        "status": ExchangeOrderStatus.NEW,
        "qty": D("0.010"),
        "filled_qty": D("0"),
        "avg_fill_price": None,
        "price": D("50000"),
        "time_in_force": TimeInForce.GTC,
        "reduce_only": False,
        "created_at_ms": FAKE_NOW_MS,
        "updated_at_ms": FAKE_NOW_MS,
    }
    fields.update(overrides)
    return ExchangeOrder(**fields)


def _fill(**overrides: Any) -> ExchangeFill:
    fields: dict[str, Any] = {
        "exec_id": f"e-{uuid.uuid4().hex}",
        "symbol": SYMBOL,
        "exchange_order_id": f"ex-{uuid.uuid4().hex}",
        "client_order_id": None,
        "side": Side.BUY,
        "price": D("60000"),
        "qty": D("0.010"),
        "fee": D("0.33"),
        "fee_currency": "USDT",
        "is_maker": False,
        "exec_type": ExecType.TRADE,
        "ts_ms": FAKE_NOW_MS,
    }
    fields.update(overrides)
    return ExchangeFill(**fields)


async def _from_previous_process(world: World, order_id: uuid.UUID) -> None:
    """Ордер записав попередній процес: `created_at_ms` раніше за старт цього (крок 4 бере лише такі)."""
    async with world.engine.begin() as conn:
        await conn.execute(
            update(Order).where(Order.id == order_id).values(created_at_ms=world.process_started_at_ms - 1)
        )


async def _db_entry(world: World, *, state_path: tuple[str, ...] = ()) -> OrderRef:
    """Вхід бота (ручний тест Demo) у `CREATED`, далі за `state_path` (локальні/біржові переходи)."""
    order = NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=world.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="BUY",
        order_type="MARKET",
        reduce_only=False,
        qty=D("0.010"),
    )
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit_for(order))
        await session.commit()
    await _from_previous_process(world, ref.id)
    return ref


async def _submitting(world: World, *, reduce_only: bool = False, side: str = "BUY") -> OrderRef:
    """Ордер у `SUBMITTING` попереднього процесу: write-ahead закомічено, а що сталося далі — невідомо."""
    order = NewOrder(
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
    permit = None if reduce_only else permit_for(order)
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status="RUNNING", pause_reasons=[]))
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    submitting = await begin_submission(world.sessions, ref, permit=permit)
    await _from_previous_process(world, ref.id)
    async with world.sessions() as session, session.begin():
        await mark_process_start(session, world.account)
    return submitting


@pytest.fixture
def logs() -> Iterator[list[MutableMapping[str, Any]]]:
    with capture_logs() as captured:
        yield captured


def _events(
    logs: list[MutableMapping[str, Any]], name: str, level: str | None = None
) -> list[MutableMapping[str, Any]]:
    return [item for item in logs if item["event"] == name and (level is None or item["log_level"] == level)]


# --- крок 0: допуск ---


async def test_account_without_a_key_check_by_this_process_is_not_reconciled(world: World) -> None:
    """T3.6: ключ, перевірений попереднім процесом, — не допуск; біржу не опитуємо, боти лишаються `STARTING`."""
    world.process_started_at_ms = world.clock.now_ms() + 1
    report = await world.run()
    assert (report.blocked, report.trading_block) == (StartupBlock.TRADING_BLOCKED, TradingBlock.KEY_NOT_CHECKED)
    assert not report.ok
    assert world.fake.calls == []
    assert world.events == []
    assert await _bot(world) == ("STARTING", [])


async def test_reconcile_waits_for_the_private_stream(world: World) -> None:
    """Б1 §6.3: звірка стартує не раніше `connected_at_ms` — без підключеного потоку біржа не опитується."""
    world.stream.connected_at_ms = None
    report = await world.run()
    assert report.blocked is StartupBlock.STREAM_NOT_CONNECTED
    assert world.fake.calls == []
    assert world.events == []


async def test_stream_of_another_account_is_refused(world: World) -> None:
    world.stream = _Stream(uuid.uuid4(), world.events)
    with pytest.raises(ValueError, match="іншого акаунта"):
        world.reconcile()


# --- кроки 1–2: квитки й конфігурація ---


async def test_tickets_are_taken_before_the_first_exchange_request(world: World) -> None:
    report = await world.run()
    assert report.ok
    assert world.events[:3] == ["clock.begin_reconcile", "stream.begin_reconcile", "verify_account_config"]
    assert world.guard.scopes == [str(world.account)]  # область gate — `str(account_id)` (рішення 0036)
    assert report.clock_ticket == ReconcileTicket(scope=str(world.account), epoch=0)
    assert report.stream_token is not None
    assert report.stream_token.generation == 1


@pytest.mark.parametrize(
    "error",
    [AdapterConfigError("positionIdx 1: hedge mode"), ExchangeUnavailable("demo probe failed")],
    ids=["config", "probe-failure"],
)
async def test_any_account_config_failure_stops_the_bots(
    world: World, error: BaseException, logs: list[MutableMapping[str, Any]]
) -> None:
    """T3.6, рішення 0033: будь-який виняток `verify_account_config` — боти акаунта не стартують."""
    world.check.error = error
    report = await world.run()
    assert report.blocked is StartupBlock.ACCOUNT_CONFIG
    assert not report.ok
    assert world.fake.calls == []
    assert _events(logs, "account_config_invalid", "critical")
    assert await _bot(world) == ("STARTING", [])


async def test_config_is_checked_for_bot_and_open_position_symbols(world: World) -> None:
    async with world.engine.begin() as conn:
        await make_bot(conn, world.account, symbol=OTHER_SYMBOL, status="STOPPED", model_version=world.model)
    await world.run()
    assert world.check.symbols == [[SYMBOL]]  # `STOPPED`-бот не торгує; позицій у БД немає


# --- крок 3: відкриті ордери ---


async def test_open_order_of_this_host_missing_in_db_is_imported_as_orphan_of_the_symbol_bot(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """ТЗ §11.4 рядок 1, рішення 0039: сирота з нашим `HOST_ID` — `ORPHAN` активного бота символу, CRITICAL."""
    request = limit(Side.BUY, "0.010", "50000")
    placed = await _place(world, request)
    report = await world.run()
    row = await _order_by_cid(world, request.client_order_id)
    assert row is not None
    assert (row.origin, row.state, row.bot_id, row.exchange_order_id) == (
        "ORPHAN",
        "OPEN",
        world.bot,
        placed.exchange_order_id,
    )
    assert report.orphans == (request.client_order_id,)
    assert report.ok
    imported = _events(logs, "orphan_order_imported", "critical")
    assert imported
    assert imported[0]["bot_id"] == str(world.bot)
    assert world.fake.calls_to("cancel_order") == []  # сироту не скасовуємо


async def test_orphan_without_an_active_symbol_bot_has_no_bot(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    request = limit(Side.BUY, "0.10", "2000", symbol=OTHER_SYMBOL)
    await _place(world, request)
    await world.run()
    row = await _order_by_cid(world, request.client_order_id)
    assert row is not None
    assert (row.origin, row.bot_id) == ("ORPHAN", None)
    assert "людини" in _events(logs, "orphan_order_imported", "critical")[0]["hint"]


async def test_partially_filled_orphan_gets_its_older_fills_and_goes_to_protection(world: World) -> None:
    """Fills сироти могли бути старші за вікно акаунта: символ дозавантажується від створення сироти. SL сироти на
    біржі є — її позиція (усиновлена звіркою, рішення 0039) захищена, звірка проходить."""
    request = limit(Side.BUY, "0.010", "59000", stop_loss="55000")
    await _place(world, request)
    partial = world.fake.fill_order(client_order_id=request.client_order_id, qty=D("0.004"))
    # Новіший fill попереднього процесу ставить горизонт акаунта пізніше за fill сироти.
    world.clock.advance(3 * 3_600_000)
    async with world.engine.begin() as conn:
        # Вихід (`reduceOnly`) іншого символу: горизонт акаунта зсуває, а позицій не відкриває й не змінює.
        known = await make_order(
            conn,
            world.account,
            "demo",
            world.bot,
            # Виконаний (термінальний): активний у БД ордер, якого біржа не знає, — аномалія кроку 3 (T4.5).
            state="FILLED",
            exchange_order_id="ex-known",
            reduce_only=True,
            side="SELL",
            symbol=OTHER_SYMBOL,
        )
        await conn.execute(
            insert(Fill).values(
                exec_id="e-known",
                order_id=known,
                account_id=world.account,
                mode="demo",
                symbol=OTHER_SYMBOL,
                side="SELL",
                price=D("60000"),
                qty=D("0.001"),
                fee=D("0"),
                fee_currency="USDT",
                is_maker=False,
                ts_ms=world.clock.now_ms(),
                created_at_ms=world.process_started_at_ms - 1,
            )
        )
    report = await world.run()
    row = await _order_by_cid(world, request.client_order_id)
    assert row is not None
    assert (row.state, row.filled_qty) == ("PARTIALLY_FILLED", D("0.004"))
    assert (partial.exec_id, FillOutcome.RECORDED) in world.protection.fills
    assert report.ok
    assert (SYMBOL, "startup_entry_adopted") in world.protection.checks


@pytest.mark.parametrize("malformed", [False, True], ids=["foreign-host", "malformed-prefix"])
async def test_order_of_another_host_pauses_every_account_bot_and_is_left_alone(
    world: World, malformed: bool, logs: list[MutableMapping[str, Any]]
) -> None:
    """ТЗ §11.4 рядок 2, T1.1: чужий `HOST_ID` або `tb` неточного формату — усі боти акаунта `FOREIGN_HOST_ORDERS`,
    CRITICAL; ордер не чіпається. `STOPPED`-бота тригер не змінює."""
    async with world.engine.begin() as conn:
        other = await make_bot(conn, world.account, symbol=OTHER_SYMBOL, status="RUNNING", model_version=world.model)
        stopped_account_bot = await make_bot(
            conn, world.account, symbol="SOL/USDT:USDT", status="STOPPED", model_version=world.model
        )
    if malformed:
        cid = "TBaa-manual-" + uuid.uuid4().hex[:8]
        world.fake.extra_open.append(_order(client_order_id=cid))
    else:
        cid = new_client_order_id("zz")
        await _place(world, limit(Side.BUY, "0.010", "50000", client_order_id=cid))
    report = await world.run()
    assert report.foreign_orders == (cid,)
    # Звірка пройшла: бот виходить зі `STARTING` у `PAUSED` — причину знімає лише людина (ТЗ §6.1).
    assert await _bot(world) == ("PAUSED", ["FOREIGN_HOST_ORDERS"])
    assert await _bot(world, other) == ("PAUSED", ["FOREIGN_HOST_ORDERS"])
    assert await _bot(world, stopped_account_bot) == ("STOPPED", [])
    assert await _order_by_cid(world, cid) is None
    assert world.fake.calls_to("cancel_order") == []
    assert len(_events(logs, "foreign_host_orders", "critical")) == 1
    assert report.ok  # пауза — рішення людини, звірку вона не зупиняє


async def test_manual_order_and_exchange_tp_sl_are_not_touched(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """ТЗ §11.4 рядок 3: ручний ордер — сповіщення; TP/SL позиції біржі (умовні, без id) — не сироти й не ручні."""
    manual = _order(client_order_id="my-own-id")
    manual_no_id = _order()
    tp_sl = _order(
        order_type=OrderType.MARKET,
        price=None,
        time_in_force=None,
        side=Side.SELL,
        status=ExchangeOrderStatus.UNTRIGGERED,
        stop_order_type=StopOrderType.STOP_LOSS,
        trigger_price=D("55000"),
        reduce_only=True,
        qty=D("0"),
    )
    world.fake.extra_open += [manual, manual_no_id, tp_sl]
    report = await world.run()
    assert report.manual_orders == (manual.exchange_order_id, manual_no_id.exchange_order_id)
    assert report.ok
    assert report.orphans == ()
    assert report.foreign_orders == ()
    assert await _orders(world) == []
    warned = _events(logs, "startup_manual_order", "warning")
    assert [item["bot_symbol"] for item in warned] == [True, True]
    assert await _bot(world) == ("RUNNING", [])  # звірку пройдено, причин паузи немає


async def test_bot_order_with_unknown_exchange_status_is_an_anomaly(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """T1.1: статус `UNKNOWN` — CRITICAL; стан не визначити, тож сирота не імпортується, а звірка не підтверджується."""
    cid = new_client_order_id(HOST)
    world.fake.extra_open.append(_order(client_order_id=cid, status=ExchangeOrderStatus.UNKNOWN))
    report = await world.run()
    assert report.anomalies == (Anomaly.ORDER_UNKNOWN_STATUS,)
    assert not report.ok
    assert await _order_by_cid(world, cid) is None
    assert _events(logs, "startup_orphan_unknown_status", "critical")


async def test_exchange_has_an_order_the_db_rejected(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    """Ордер «не знайдено → REJECTED», а біржа його має: можлива подвійна позиція — CRITICAL, звірка невдала."""
    cid = new_client_order_id(HOST)
    async with world.engine.begin() as conn:
        await make_order(
            conn, world.account, "demo", world.bot, client_order_id=cid, state="REJECTED", reject_reason="NOT_FOUND"
        )
    await _place(world, limit(Side.BUY, "0.010", "50000", client_order_id=cid))
    report = await world.run()
    assert Anomaly.ORDER_CONTRADICTS_STATE in report.anomalies
    assert _events(logs, "startup_order_contradicts_state", "critical")


# --- крок 3: стан відомих ордерів (REST-звірка, T4.5) ---


async def _known(
    world: World,
    *,
    side: str = "BUY",
    reduce_only: bool = False,
    qty: str = "0.010",
    price: str = "50000",
    exchange: bool = True,
    stop_loss: str | None = None,
) -> tuple[uuid.UUID, str, str]:
    """Ордер попереднього процесу, у БД `OPEN` з id біржі. `exchange=True` — Fake має його (limit); інакше id вигаданий.
    Повертає (id у БД, `clientOrderId`, id біржі)."""
    cid = new_client_order_id(HOST)
    if exchange:
        placed = await _place(
            world,
            limit(Side(side), qty, price, client_order_id=cid, reduce_only=reduce_only, stop_loss=stop_loss),
        )
        exchange_id = placed.exchange_order_id
    else:
        exchange_id = f"ex-{uuid.uuid4().hex}"
    async with world.engine.begin() as conn:
        order_id = await make_order(
            conn,
            world.account,
            "demo",
            world.bot,
            client_order_id=cid,
            state="OPEN",
            exchange_order_id=exchange_id,
            side=side,
            reduce_only=reduce_only,
            order_type="LIMIT",
            qty=D(qty),
            price=D(price),
            time_in_force="GTC",
            created_at_ms=world.process_started_at_ms - 1,
        )
    return order_id, cid, exchange_id


async def _state(world: World, order_id: uuid.UUID) -> tuple[str, Decimal]:
    async with world.sessions() as session:
        row = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()
        return row.state, row.filled_qty


async def test_known_order_canceled_on_the_exchange_is_closed_by_the_rest_reconcile(world: World) -> None:
    """Б1 §6.3 крок 3 (T4.5): ордер активний у БД, а біржа його вже скасувала (кадр WS загубився) — той самий перехід,
    що дав би `OrderUpdate`, джерело `REST`. Інакше ордер лишався б «в дорозі» (gate, Emergency Stop крок 6)."""
    order_id, cid, _ = await _known(world)
    await world.fake.cancel_order(priority=RequestPriority.RECONCILE, symbol=SYMBOL, client_order_id=cid)
    report = await world.run()
    assert await _state(world, order_id) == ("CANCELED", D("0"))
    async with world.sessions() as session:
        last = (
            await session.execute(
                select(OrderEvent.from_state, OrderEvent.to_state, OrderEvent.source)
                .where(OrderEvent.order_id == order_id)
                .order_by(OrderEvent.id.desc())
                .limit(1)
            )
        ).one()
    assert tuple(last) == ("OPEN", "CANCELED", "REST")
    assert report.ok
    assert report.known_orders == (order_id,)


async def test_known_order_still_open_on_the_exchange_is_not_requested_again(world: World) -> None:
    order_id, _, _ = await _known(world)
    before = len(world.fake.calls_to("fetch_order_by_client_id"))  # `_place` сам перевіряє ордер на біржі
    report = await world.run()
    assert len(world.fake.calls_to("fetch_order_by_client_id")) == before
    assert await _state(world, order_id) == ("OPEN", D("0"))
    assert report.ok
    assert report.known_orders == ()


async def test_truncated_exit_whose_frame_was_lost_becomes_filled(world: World) -> None:
    """Рішення 0035 (пункт T3.10): reduceOnly-вихід, урізаний біржею до позиції, `Filled` з `qty` біржі < `qty` наміру.
    Fills ніколи не дійдуть до наміру — REST-звірка застосовує те саме правило `truncated_exit_filled`, що потік."""
    order_id, cid, exchange_id = await _known(world, side="SELL", reduce_only=True, exchange=False)
    world.fake.extra_by_client_id[cid] = _order(
        client_order_id=cid,
        exchange_order_id=exchange_id,
        side=Side.SELL,
        reduce_only=True,
        status=ExchangeOrderStatus.FILLED,
        qty=D("0.006"),
        filled_qty=D("0.006"),
        avg_fill_price=D("50000"),
    )
    world.fake.extra_fills.append(
        _fill(client_order_id=cid, exchange_order_id=exchange_id, side=Side.SELL, qty=D("0.006"), price=D("50000"))
    )
    report = await world.run()
    assert await _state(world, order_id) == ("FILLED", D("0.006"))
    assert report.ok


async def test_known_order_filled_on_the_exchange_gets_its_fills(world: World) -> None:
    """Біржа показує більше виконаного, ніж fills у БД: адресне дозавантаження символу (як `OrderUpdate`), стан веде
    fills. SL позиції на біржі є — звірка проходить."""
    order_id, cid, _ = await _known(world, stop_loss="45000")
    world.fake.fill_order(client_order_id=cid)
    report = await world.run()
    assert await _state(world, order_id) == ("FILLED", D("0.010"))
    assert report.ok


async def test_known_order_fills_that_do_not_arrive_fail_the_reconcile(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Біржа: виконано, а fills немає й після дозавантаження (журнал виконань відстає) — звірка невдала, повтор."""
    order_id, cid, exchange_id = await _known(world, exchange=False)
    world.fake.extra_by_client_id[cid] = _order(
        client_order_id=cid,
        exchange_order_id=exchange_id,
        status=ExchangeOrderStatus.FILLED,
        filled_qty=D("0.010"),
        avg_fill_price=D("50000"),
    )
    report = await world.run()
    assert Anomaly.ORDER_FILLS_LAG in report.anomalies
    assert await _state(world, order_id) == ("OPEN", D("0"))
    assert _events(logs, "startup_known_order_fills_lag", "critical")
    assert await _bot(world) == ("STARTING", [])


async def test_known_order_the_exchange_does_not_know_fails_the_reconcile(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Ордер з id біржі, а біржа не знаходить його за `clientOrderId`: факт суперечить БД — CRITICAL, звірка невдала;
    стан ордера не змінюється (рішення людини)."""
    order_id, _, _ = await _known(world, exchange=False)
    report = await world.run()
    assert Anomaly.KNOWN_ORDER_MISSING in report.anomalies
    assert await _state(world, order_id) == ("OPEN", D("0"))
    assert _events(logs, "startup_known_order_missing", "critical")


@pytest.mark.parametrize(
    ("override", "anomaly"),
    [
        ({"side": Side.SELL}, Anomaly.KNOWN_ORDER_MISMATCH),
        ({"status": ExchangeOrderStatus.UNKNOWN}, Anomaly.ORDER_UNKNOWN_STATUS),
    ],
    ids=["side-mismatch", "unknown-status"],
)
async def test_known_order_contradicting_the_db_fails_the_reconcile(
    world: World, override: dict[str, Any], anomaly: Anomaly
) -> None:
    order_id, cid, exchange_id = await _known(world, exchange=False)
    fields: dict[str, Any] = {"status": ExchangeOrderStatus.CANCELED} | override
    world.fake.extra_by_client_id[cid] = _order(client_order_id=cid, exchange_order_id=exchange_id, **fields)
    report = await world.run()
    assert anomaly in report.anomalies
    assert await _state(world, order_id) == ("OPEN", D("0"))


async def test_known_order_check_failure_is_an_expected_failure(world: World) -> None:
    """Збій перевірки ордера на біржі — передбачений збій (Б1 §6.3): стан не змінюється, боти лишаються `STARTING`."""
    order_id, _, _ = await _known(world, exchange=False)
    world.fake.fail_next("fetch_order_by_client_id", Fault.timeout())
    report = await world.run()
    assert report.failure is StartupFailure.EXPECTED
    assert await _state(world, order_id) == ("OPEN", D("0"))
    assert await _bot(world) == ("STARTING", [])


async def test_open_orders_failure_leaves_the_bots_starting(world: World) -> None:
    """Передбачений збій біржі (Б1 §6.3): боти лишаються `STARTING`, покоління не підтверджене, повтор — викликача."""
    world.fake.fail_next("fetch_open_orders", Fault.unavailable())
    report = await world.run()
    assert report.failure is StartupFailure.EXPECTED
    assert report.error_type == ExchangeUnavailable.__name__
    assert not report.ok
    assert not report.confirmed
    assert world.stream.confirmed == []
    assert await _bot(world) == ("STARTING", [])


# --- крок 4: невизначені й невідправлені ---


async def test_created_entry_becomes_not_sent_and_created_exit_is_left(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Рішення 0036: допуск попереднього процесу не пережив рестарт — `CREATED`-вхід `NOT_SENT`, без відправки."""
    entry = await _db_entry(world)
    async with world.engine.begin() as conn:
        exit_id = await make_order(
            conn,
            world.account,
            "demo",
            world.bot,
            side="SELL",
            reduce_only=True,
            created_at_ms=world.process_started_at_ms - 1,
        )
    report = await world.run()
    rows = {row.id: row for row in await _orders(world)}
    assert (rows[entry.id].state, rows[entry.id].reject_code) == ("REJECTED", NOT_SENT_CODE)
    assert rows[exit_id].state == "CREATED"
    assert report.not_sent == (entry.id,)
    assert world.fake.calls_to("place_order") == []
    assert _events(logs, "startup_created_exit_left", "warning")
    assert report.ok


async def test_submitting_order_found_on_the_exchange_is_resolved_open(world: World) -> None:
    """T3.3: `SUBMITTING` розв'язує лише стартова звірка (`process_restarted=True`)."""
    ref = await _submitting(world)
    assert ref.client_order_id is not None
    await _place(world, limit(Side.BUY, "0.010", "50000", client_order_id=ref.client_order_id))
    report = await world.run()
    row = await _order_by_cid(world, ref.client_order_id)
    assert row is not None
    assert row.state == "OPEN"
    assert [item.outcome for item in report.resolutions] == [ResolutionOutcome.FOUND]
    assert report.ok


async def test_submitting_entry_missing_on_the_exchange_is_rejected_not_repeated(world: World) -> None:
    ref = await _submitting(world)
    report = await world.run()
    async with world.sessions() as session:
        row = (await session.execute(select(Order).where(Order.id == ref.id))).scalar_one()
    assert row.state == "REJECTED"
    assert [item.outcome for item in report.resolutions] == [ResolutionOutcome.NOT_FOUND]
    assert world.fake.calls_to("place_order") == []  # вхід не повторюється ніколи
    assert world.sleeps  # пауза між перевірками — через sleeper, не реальний час


async def test_missing_exit_with_an_open_position_is_retried_by_the_reconcile(world: World) -> None:
    """ТЗ §7.2 крок 5: `Resolution.retry` виконує звірка — новий `reduceOnly` з новим `clientOrderId`."""
    entry_cid = new_client_order_id(HOST)
    await _place(world, market(Side.BUY, "0.010", client_order_id=entry_cid))
    exit_ref = await _submitting(world, reduce_only=True, side="SELL")
    report = await world.run()
    resolution = report.resolutions[0]
    assert resolution.outcome is ResolutionOutcome.NOT_FOUND
    assert resolution.retry is not None
    placed = world.fake.calls_to("place_order")[1:]  # перший — вхід, поставлений тестом
    assert len(placed) == 1
    request = placed[0].args["request"]
    assert isinstance(request, PlaceOrderRequest)
    assert request.reduce_only
    assert request.client_order_id != exit_ref.client_order_id
    assert placed[0].priority is RequestPriority.PROTECTION
    positions = await world.fake.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[SYMBOL])
    assert positions == []


async def test_orders_of_this_process_are_left_to_their_owner(world: World) -> None:
    """Рев'ю T4.4: `process_restarted=True` — лише для ордерів попереднього процесу. `SUBMITTING`/`CREATED`, записані
    вже цим процесом (PPM стартує до звірки), розв'язує й відправляє їхній власник — інакше другий вихід."""
    entry_cid = new_client_order_id(HOST)
    await _place(world, market(Side.BUY, "0.010", client_order_id=entry_cid, stop_loss="55000"))
    exit_ref = await _submitting(world, reduce_only=True, side="SELL")
    async with world.engine.begin() as conn:
        await conn.execute(
            update(Order).where(Order.id == exit_ref.id).values(created_at_ms=world.process_started_at_ms)
        )
        created_exit = await make_order(
            conn,
            world.account,
            "demo",
            world.bot,
            side="SELL",
            reduce_only=True,
            created_at_ms=world.process_started_at_ms,
        )
    report = await world.run()
    assert report.resolutions == ()
    assert report.not_sent == ()
    rows = {row.id: row.state for row in await _orders(world)}
    assert (rows[exit_ref.id], rows[created_exit]) == ("SUBMITTING", "CREATED")
    assert len(world.fake.calls_to("place_order")) == 1  # лише вхід, поставлений тестом
    assert report.resumed == ()  # бот з `SUBMITTING` не виходить зі `STARTING` (Б1 §4)
    assert await _bot(world) == ("STARTING", [])


async def test_escalated_resolution_is_an_anomaly(world: World) -> None:
    """Біржа недоступна довше `unknown_escalation_s` — ескалація (бот `ERROR` робить `submission`), звірка невдала."""
    await _submitting(world)
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable(), times=100)
    report = await world.run()
    assert Anomaly.RESOLUTION_ESCALATED in report.anomalies
    assert (await _bot(world))[0] == "ERROR"


# --- крок 5: fills ---


async def test_orphan_found_only_by_its_fill_is_imported_and_its_fills_recorded(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """T3.4: fill з нашим `clientOrderId` без ордера (`UNKNOWN_ORDER`) — `fetch_order_by_client_id` → імпорт `ORPHAN`
    → повторне дозавантаження: fills записані й пішли в PPM."""
    request = market(Side.BUY, "0.010", stop_loss="55000")
    await _place(world, request)
    report = await world.run()
    row = await _order_by_cid(world, request.client_order_id)
    assert row is not None
    assert (row.origin, row.state, row.filled_qty, row.bot_id) == (
        "ORPHAN",
        "FILLED",
        D("0.010"),
        world.bot,
    )
    assert [outcome for _exec, outcome in world.protection.fills] == [FillOutcome.RECORDED]
    assert report.orphans == (request.client_order_id,)
    assert report.ok
    assert _events(logs, "orphan_order_imported", "critical")[0]["reason"] == "startup_unknown_order_fill"


async def test_fill_of_another_host_pauses_the_bots(world: World) -> None:
    cid = new_client_order_id("zz")
    await _place(world, market(Side.BUY, "0.010", client_order_id=cid))
    report = await world.run()
    assert report.foreign_orders == (cid,)
    # Позиція іншого комп'ютера на символі бота — ще й невідома позиція (ТЗ §11.4, рядок 4).
    assert report.unknown_positions == (SYMBOL,)
    assert await _bot(world) == ("PAUSED", ["FOREIGN_HOST_ORDERS", "UNKNOWN_POSITION"])
    assert await _order_by_cid(world, cid) is None
    assert await _fills(world) == []


async def test_manual_fill_is_reported_not_recorded(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    fill = _fill(client_order_id="my-own-id", ts_ms=FAKE_NOW_MS - 1_000)
    world.fake.extra_fills.append(fill)
    report = await world.run()
    assert report.manual_orders == (fill.exchange_order_id,)
    assert report.ok
    assert _events(logs, "startup_manual_fill", "warning")
    assert world.fake.calls_to("fetch_order_by_client_id") == []


async def test_our_fill_without_an_order_on_the_exchange_is_an_anomaly(world: World) -> None:
    cid = new_client_order_id(HOST)
    world.fake.extra_fills.append(_fill(client_order_id=cid, ts_ms=FAKE_NOW_MS - 1_000))
    world.fake.extra_by_client_id[cid] = None
    report = await world.run()
    assert report.anomalies == (Anomaly.ORPHAN_FILL_WITHOUT_ORDER,)


async def test_fill_of_a_rejected_order_is_recorded_and_fails_the_reconcile(world: World) -> None:
    """T0.4: ордер, знайдений після `REJECTED`, — лише через fills; позиція могла відкритися — звірка невдала."""
    cid = new_client_order_id(HOST)
    async with world.engine.begin() as conn:
        await make_order(
            conn, world.account, "demo", world.bot, client_order_id=cid, state="REJECTED", reject_reason="NOT_FOUND"
        )
    await _place(world, market(Side.BUY, "0.010", client_order_id=cid))
    report = await world.run()
    row = await _order_by_cid(world, cid)
    assert row is not None
    assert row.state == "REJECTED"
    assert len(await _fills(world)) == 1
    assert Anomaly.FILL_CONTRADICTS_ORDER in report.anomalies


async def test_backfill_window_ignores_fills_recorded_by_this_process(world: World) -> None:
    """Fill, записаний уже потоком цього процесу, новіший за простій, не зсуває вікно повз простій (T3.5)."""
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
    await world.run()
    first = world.fake.calls_to("fetch_executions")[0]
    assert first.args["start_ms"] == FAKE_NOW_MS - 7_200_000 - FILL_BACKFILL_OVERLAP_MS
    assert first.args["symbol"] is None


async def test_first_backfill_without_fills_looks_back_a_day(world: World) -> None:
    await world.run()
    first = world.fake.calls_to("fetch_executions")[0]
    assert first.args["start_ms"] == FAKE_NOW_MS - FIRST_BACKFILL_LOOKBACK_MS - FILL_BACKFILL_OVERLAP_MS


async def test_backfill_failure_leaves_the_bots_starting(world: World) -> None:
    world.fake.fail_next("fetch_executions", Fault.timeout())
    report = await world.run()
    assert report.failure is StartupFailure.EXPECTED
    assert report.error_type == ExchangeTimeout.__name__
    assert world.stream.confirmed == []
    assert await _bot(world) == ("STARTING", [])


# --- ідемпотентність ---


async def test_second_reconcile_duplicates_nothing(world: World) -> None:
    """Повторна звірка (наступна спроба після збою) не дублює сирот і fills: `client_order_id UNIQUE`, `exec_id`."""
    resting = limit(Side.BUY, "0.010", "50000")
    filled = market(Side.BUY, "0.010", stop_loss="55000")
    await _place(world, resting)
    await _place(world, filled)
    first = await world.run()
    orders, fills = len(await _orders(world)), len(await _fills(world))
    second = await world.run()
    assert first.ok
    assert second.ok
    assert sorted(first.orphans) == sorted([resting.client_order_id, filled.client_order_id])
    assert second.orphans == ()
    assert (len(await _orders(world)), len(await _fills(world))) == (orders, fills)


async def test_db_order_known_to_the_exchange_is_not_an_orphan(world: World) -> None:
    """Ордер, що є в БД (`OPEN`), — не сирота: звірка його не імпортує й не вважає аномалією."""
    cid = new_client_order_id(HOST)
    async with world.engine.begin() as conn:
        await make_order(
            conn, world.account, "demo", world.bot, client_order_id=cid, state="OPEN", exchange_order_id="x"
        )
    world.fake.extra_open.append(_order(client_order_id=cid, exchange_order_id="x"))
    report = await world.run()
    assert report.ok
    assert report.orphans == ()
    assert len(await _orders(world)) == 1


# --- кроки 6–10: позиції (ТЗ §11.4), плече, сигнали, підтвердження, вихід зі `STARTING` ---


def _permit(order: NewOrder, leverage: Decimal) -> EntryPermit:
    """Допуск `permit_for` з іншим плечем угоди (`decision_log` `RISK`/`APPROVE` `details.leverage`)."""
    return issue_entry_permit(
        account_id=order.account_id,
        bot_id=order.bot_id,
        signal_id=order.signal_id,
        symbol=order.symbol,
        side=PositionSide.LONG if order.side == "BUY" else PositionSide.SHORT,
        qty=order.qty,
        entry_price=D("60000"),
        stop_price=order.sl_price,
        take_profit_price=order.tp_price,
        leverage=leverage,
        liq_price=D(1),
        risk_usd=D(1),
        loss_per_unit=D(1),
        risk_config_version=1,
        decided_at_ms=FAKE_NOW_MS,
        release=lambda: None,
    )


async def _bot_position(
    world: World,
    *,
    qty: str = "0.010",
    stop_loss: str | None = "55000",
    trade_leverage: str = "1",
    protected: bool = True,
    bot: uuid.UUID | None = None,
    stop_bot: bool = False,
    side: str = "BUY",
) -> uuid.UUID:
    """Позиція бота від попереднього процесу: вхід через машину станів, виконаний на Fake, fills у БД, позиція з fills
    (як після PPM) і, якщо `protected`, підтверджений SL. `stop_bot` — бота зупинено до позиції, а fill входу дійшов
    пізніше (T0.4: тригер БД не дає зупинити бота з відкритою позицією, а пізній fill — дозволяє). Повертає id."""
    bot_id = world.bot if bot is None else bot
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == bot_id).values(status="RUNNING", pause_reasons=[]))
    order = NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=bot_id,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side=side,
        order_type="MARKET",
        reduce_only=False,
        qty=D(qty),
        sl_price=None if stop_loss is None else D(stop_loss),
    )
    permit = _permit(order, D(trade_leverage))
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    ref = await begin_submission(world.sessions, ref, permit=permit)
    ack = await world.fake.place_order(
        market(Side(side), qty, stop_loss=stop_loss, client_order_id=ref.client_order_id),
        priority=RequestPriority.RECONCILE,
    )
    async with world.sessions() as session:
        await transition_order(session, ref, "OPEN", source="REST", exchange_order_id=ack.exchange_order_id)
        await session.commit()
    for fill in await world.fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0):
        await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="REST")
    if stop_bot:
        async with world.engine.begin() as conn:
            await conn.execute(update(Bot).where(Bot.id == bot_id).values(status="STOPPED", pause_reasons=[]))
    async with world.sessions() as session, session.begin():
        change = await apply_fill(session, account_id=world.account, order_id=ref.id)
        assert change is not None
        if protected and stop_loss is not None:
            await mark_protected(session, position_id=change.position_id, stop_loss=D(stop_loss), take_profit=None)
    async with world.sessions() as session, session.begin():
        await mark_process_start(session, world.account)
    return change.position_id


async def _position(world: World, position_id: uuid.UUID) -> Position:
    async with world.sessions() as session:
        return (await session.execute(select(Position).where(Position.id == position_id))).scalar_one()


async def _positions(world: World) -> list[Position]:
    async with world.sessions() as session:
        return list(await session.scalars(select(Position).where(Position.account_id == world.account)))


async def _last_reconcile(world: World) -> int | None:
    async with world.sessions() as session:
        return (
            await session.execute(
                select(SystemState.last_reconcile_at_ms).where(SystemState.account_id == world.account)
            )
        ).scalar_one()


async def test_matching_protected_position_passes_and_the_bot_runs(world: World) -> None:
    """Позиція БД = позиція біржі (сторона, розмір з fills, SL): звірка підтверджена, бот `RUNNING`."""
    position_id = await _bot_position(world)
    report = await world.run()
    assert report.ok
    assert report.confirmed
    assert report.resumed == (world.bot,)
    assert await _bot(world) == ("RUNNING", [])
    assert (await _position(world, position_id)).status == "OPEN"
    assert world.protection.checks == []
    assert world.fake.calls_to("set_leverage") == []


# ТЗ §11.4, рядок 4: позиція на біржі, якої немає в БД.


async def test_unknown_position_on_the_bot_symbol_pauses_the_bot_and_is_not_adopted(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.010"))
    report = await world.run()
    assert report.unknown_positions == (SYMBOL,)
    assert await _positions(world) == []  # не усиновлюється (ТЗ §11.3)
    assert report.ok  # пауза — рішення людини, звірку вона не зупиняє
    assert await _bot(world) == ("PAUSED", ["UNKNOWN_POSITION"])
    assert _events(logs, "unknown_position", "critical")[0]["bot_id"] == str(world.bot)


@pytest.mark.parametrize("stopped_bot", [True, False], ids=["stopped-bot-symbol", "no-bot-symbol"])
async def test_unknown_position_without_an_active_bot_is_reported_only(
    world: World, stopped_bot: bool, logs: list[MutableMapping[str, Any]]
) -> None:
    """Без активного бота символу паузити нікого: символ (колишнього) бота — CRITICAL, символ без ботів — ручна
    торгівля, `warning`. Активний бот іншого символу не зачеплений."""
    if stopped_bot:
        async with world.engine.begin() as conn:
            await make_bot(conn, world.account, symbol=OTHER_SYMBOL, status="STOPPED", model_version=world.model)
    world.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.SHORT, qty=D("0.10"))
    report = await world.run()
    assert report.unknown_positions == (OTHER_SYMBOL,)
    assert await _bot(world) == ("RUNNING", [])
    if stopped_bot:
        assert _events(logs, "unknown_position", "critical")
    else:
        assert not _events(logs, "unknown_position", "critical")
        assert _events(logs, "startup_manual_position", "warning")


async def test_filled_orphan_without_a_symbol_bot_is_an_unknown_position(world: World) -> None:
    """Рішення 0039: сирота без активного бота символу позиції не отримує — експозиція невідома, рішення людини."""
    request = market(Side.BUY, "0.10", symbol=OTHER_SYMBOL, stop_loss="2500")
    await _place(world, request)
    report = await world.run()
    row = await _order_by_cid(world, request.client_order_id)
    assert row is not None
    assert (row.origin, row.bot_id, row.position_id) == ("ORPHAN", None, None)
    assert report.unknown_positions == (OTHER_SYMBOL,)
    assert await _positions(world) == []


async def test_orphan_of_the_symbol_bot_gets_a_position_and_goes_to_protection(world: World) -> None:
    """Рішення 0039: сирота з активним ботом символу — позиція з її fills; SL на біржі є, PPM його підтверджує."""
    request = market(Side.BUY, "0.010", stop_loss="55000")
    await _place(world, request)
    report = await world.run()
    [position] = await _positions(world)
    assert (position.bot_id, position.qty, position.status) == (world.bot, D("0.010"), "OPEN")
    assert report.unknown_positions == ()
    assert (SYMBOL, "startup_entry_adopted") in world.protection.checks
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


# ТЗ §11.4, рядок 5: позиція в БД, на біржі немає.


async def test_position_closed_by_an_exchange_stop_is_closed_from_fills(world: World) -> None:
    """SL спрацював, поки процесу не було: fill ордера біржі дозавантажується — `CLOSED`, PnL з fills, без паузи
    на лаг журналу виконань."""
    position_id = await _bot_position(world)
    world.fake.set_price(SYMBOL, last=D("59000"), mark=D("59000"))
    world.fake.close_position_externally(SYMBOL)
    report = await world.run()
    closed = await _position(world, position_id)
    assert (closed.status, closed.close_reason) == ("CLOSED", "EXCHANGE")
    # (59000 − 60000) × 0.010 − комісії двох fills (taker 0,055%: 0,33 + 0,3245).
    assert closed.realized_pnl == D("-10") - D("0.33") - D("0.3245")
    assert report.closed_positions == (position_id,)
    # T4.3: перевірка порожнього символу знімає «захист погіршений» PPM.
    assert world.protection.checks == [(SYMBOL, "startup_position_closed")]
    assert EXECUTIONS_LAG_MS not in world.sleeps
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


async def test_position_missing_on_the_exchange_without_closing_fills_is_closed_externally(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Fills не закривають позицію навіть після паузи на лаг журналу виконань: `CLOSED_EXTERNALLY`, PnL — із
    завантажених fills (тут лише комісія входу), CRITICAL."""
    position_id = await _bot_position(world)
    world.fake.position_overrides[SYMBOL] = None
    report = await world.run()
    closed = await _position(world, position_id)
    assert (closed.status, closed.close_reason, closed.qty) == ("CLOSED_EXTERNALLY", "EXTERNAL", D("0.010"))
    assert closed.realized_pnl == D("-0.33")
    assert closed.closed_at_ms is not None
    assert world.sleeps.count(EXECUTIONS_LAG_MS) == 1
    assert report.closed_externally == (position_id,)
    assert world.protection.checks == [(SYMBOL, "startup_position_closed")]
    assert _events(logs, "position_closed_externally", "critical")
    assert report.ok


async def test_closing_fill_that_arrives_within_the_lag_closes_the_position(world: World) -> None:
    """Журнал виконань біржі відстає (T3.7): fill виходу з'являється за час паузи — позиція `CLOSED`, не зовнішня."""
    position_id = await _bot_position(world)
    world.fake.position_overrides[SYMBOL] = None
    late_exit = _fill(side=Side.SELL, qty=D("0.010"), price=D("61000"), ts_ms=FAKE_NOW_MS + 1)
    original = world.sleep

    async def sleep(ms: int) -> None:
        await original(ms)
        if ms == EXECUTIONS_LAG_MS:
            world.fake.extra_fills.append(late_exit)

    world.sleep = sleep  # type: ignore[method-assign]
    report = await world.run()
    closed = await _position(world, position_id)
    assert (closed.status, closed.close_reason) == ("CLOSED", "EXCHANGE")
    assert report.closed_positions == (position_id,)
    assert report.closed_externally == ()


# ТЗ §11.4, рядок 6: розмір позиції відрізняється.


async def test_size_difference_fixed_by_backfill_passes(world: World) -> None:
    """Fill, якого БД ще не мала, дозавантажується — розмір з fills = розміру біржі, звірка проходить."""
    position_id = await _bot_position(world, qty="0.004")
    # Ще один вхід на біржі (вручну ним не вважається — fills нашого ордера), але БД fills ще не бачила.
    extra = market(Side.BUY, "0.003", stop_loss="55000")
    await world.fake.place_order(extra, priority=RequestPriority.RECONCILE)
    report = await world.run()
    position = await _position(world, position_id)
    assert position.qty == D("0.007")
    assert report.ok, report.anomalies


async def test_size_difference_that_stays_fails_the_reconcile(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Рішення 0039: розмір у БД — лише з fills; біржу не «приймаємо»: CRITICAL, PPM, звірка невдала (`STARTING`)."""
    position_id = await _bot_position(world)
    world.fake.position_overrides[SYMBOL] = {"qty": D("0.020")}
    report = await world.run()
    assert report.anomalies == (Anomaly.POSITION_SIZE_MISMATCH,)
    assert (await _position(world, position_id)).qty == D("0.010")
    assert (SYMBOL, "startup_size_mismatch") in world.protection.checks
    assert _events(logs, "startup_position_size_mismatch", "critical")
    assert not report.confirmed
    assert world.stream.confirmed == []
    assert await _bot(world) == ("STARTING", [])


async def test_side_difference_fails_the_reconcile(world: World) -> None:
    await _bot_position(world)
    world.fake.position_overrides[SYMBOL] = {"side": PositionSide.SHORT}
    report = await world.run()
    assert report.anomalies == (Anomaly.POSITION_SIDE_MISMATCH,)
    assert (SYMBOL, "startup_side_mismatch") in world.protection.checks
    assert await _bot(world) == ("STARTING", [])


# ТЗ §11.4, рядок 7: на позиції немає SL.


async def test_position_without_a_stop_loss_goes_to_protection_and_fails_the_reconcile(world: World) -> None:
    """«Негайно виставити» — PPM (`check_symbol`); до підтвердженого SL бот не виходить зі `STARTING`
    (ТЗ §11.1 п. 4)."""
    await _bot_position(world)
    world.fake.clear_position_protection(SYMBOL)
    report = await world.run()
    assert report.anomalies == (Anomaly.POSITION_WITHOUT_SL,)
    assert world.protection.checks == [(SYMBOL, "startup_no_stop_loss")]
    assert await _bot(world) == ("STARTING", [])


async def test_stop_loss_on_the_exchange_unconfirmed_in_db_goes_to_protection(world: World) -> None:
    await _bot_position(world, protected=False)
    report = await world.run()
    assert report.ok
    assert world.protection.checks == [(SYMBOL, "startup_protection_unconfirmed")]


# ТЗ §11.4, рядок 8: плече.


async def test_exchange_leverage_above_the_trade_is_lowered(world: World) -> None:
    await world.fake.set_leverage(priority=RequestPriority.RECONCILE, symbol=SYMBOL, leverage=D("5"))
    await _bot_position(world, trade_leverage="2")
    report = await world.run()
    [call] = world.fake.calls_to("set_leverage")[-1:]
    assert call.args["leverage"] == D("2")
    assert report.leverage_lowered == (SYMBOL,)
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


async def test_exchange_leverage_below_the_trade_is_left(world: World) -> None:
    """Підняти плече = збільшити ризик (рішення 0039): лише лог."""
    await world.fake.set_leverage(priority=RequestPriority.RECONCILE, symbol=SYMBOL, leverage=D("1"))
    calls = len(world.fake.calls_to("set_leverage"))
    await _bot_position(world, trade_leverage="3")
    report = await world.run()
    assert len(world.fake.calls_to("set_leverage")) == calls
    assert report.leverage_lowered == ()
    assert report.ok


async def test_leverage_that_cannot_be_lowered_pauses_the_bot(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    await world.fake.set_leverage(priority=RequestPriority.RECONCILE, symbol=SYMBOL, leverage=D("5"))
    await _bot_position(world, trade_leverage="2")
    world.fake.fail_next("set_leverage", Fault.rejected(code="110013"))
    report = await world.run()
    assert report.leverage_mismatch == (SYMBOL,)
    assert _events(logs, "leverage_mismatch", "critical")
    assert report.ok
    assert await _bot(world) == ("PAUSED", ["LEVERAGE_MISMATCH"])


async def test_fixed_leverage_clears_the_previous_mismatch_pause(world: World) -> None:
    """`LEVERAGE_MISMATCH` знімається автоматично після успішного виправлення (ТЗ §6.1)."""
    await world.fake.set_leverage(priority=RequestPriority.RECONCILE, symbol=SYMBOL, leverage=D("5"))
    await _bot_position(world, trade_leverage="2")
    async with world.sessions() as session, session.begin():
        await add_pause_reason(session, world.bot, "LEVERAGE_MISMATCH")
    report = await world.run()
    assert report.leverage_lowered == (SYMBOL,)
    assert await _bot(world) == ("RUNNING", [])


async def test_orphan_position_without_a_trade_leverage_is_not_touched(world: World) -> None:
    await world.fake.set_leverage(priority=RequestPriority.RECONCILE, symbol=SYMBOL, leverage=D("5"))
    calls = len(world.fake.calls_to("set_leverage"))
    await _place(world, market(Side.BUY, "0.010", stop_loss="55000"))
    report = await world.run()
    assert len(world.fake.calls_to("set_leverage")) == calls
    assert report.ok


# `OPEN`-позиція `STOPPED`-бота (T0.4).


async def test_open_position_of_a_stopped_bot_without_an_active_bot_puts_it_in_error(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    await world.fake.set_leverage(priority=RequestPriority.RECONCILE, symbol=SYMBOL, leverage=D("5"))
    position_id = await _bot_position(world, stop_bot=True, trade_leverage="2")
    report = await world.run()
    assert report.stopped_bot_positions == (position_id,)
    assert await _bot(world) == ("ERROR", [])
    assert _events(logs, "stopped_bot_position", "critical")
    assert (SYMBOL, "startup_stopped_bot_position") in world.protection.checks
    # Знизити плече — лише менший ризик: і для бота в `ERROR` (рев'ю T4.4).
    assert report.leverage_lowered == (SYMBOL,)


async def test_open_position_of_a_stopped_bot_pauses_the_active_bot_of_the_symbol(world: World) -> None:
    position_id = await _bot_position(world, stop_bot=True)
    async with world.engine.begin() as conn:
        active = await make_bot(conn, world.account, status="STARTING", model_version=world.model)
    report = await world.run()
    assert report.stopped_bot_positions == (position_id,)
    assert await _bot(world) == ("STOPPED", [])
    assert await _bot(world, active) == ("PAUSED", ["UNKNOWN_POSITION"])


# Крок 8: незавершені сигнали (ТЗ §6.3).


async def _signal(world: World, *, entry_ms: int, order_state: str | None, filled: str = "0") -> uuid.UUID:
    async with world.engine.begin() as conn:
        signal = await make_signal(conn, world.bot, world.model, entry_ms=entry_ms)
        position = None
        if D(filled) > 0:
            # Виконаний вхід уже має закриту позицію (fills ведуть позицію — тут лише її рядок).
            position = await ok(
                conn,
                insert(Position)
                .values(
                    position_values(
                        world.bot,
                        world.account,
                        status="CLOSED",
                        closed_at_ms=entry_ms + 1,
                        opened_at_ms=entry_ms,
                        realized_pnl=D("1"),
                    )
                )
                .returning(Position.id),
            )
        if order_state is not None:
            await make_order(
                conn,
                world.account,
                "demo",
                world.bot,
                signal_id=signal,
                state=order_state,
                filled_qty=D(filled),
                exchange_order_id=f"ex-{uuid.uuid4().hex}",
                position_id=position,
            )
    return signal


async def _signal_row(world: World, signal_id: uuid.UUID) -> tuple[str, list[tuple[str, str | None]]]:
    async with world.sessions() as session:
        status = (await session.execute(select(Signal.status).where(Signal.id == signal_id))).scalar_one()
        log = (
            await session.execute(
                select(DecisionLog.decision, DecisionLog.reason_code).where(DecisionLog.signal_id == signal_id)
            )
        ).all()
    return status, [tuple(row) for row in log]


async def test_unfinished_signals_after_restart(world: World) -> None:
    """ТЗ §6.3: ордер у `REJECTED`/`EXPIRED`/`CANCELED` без виконання — `EXPIRED_UNEXECUTED` + `decision_log`;
    виконаний — `DONE`; живий ордер — за його станом; без ордера: stale — `EXPIRED_UNEXECUTED`, свіжий — циклу бота."""
    hour = 3_600_000
    rejected = await _signal(world, entry_ms=FAKE_NOW_MS - 5 * hour, order_state="REJECTED")
    canceled = await _signal(world, entry_ms=FAKE_NOW_MS - 4 * hour, order_state="CANCELED")
    filled = await _signal(world, entry_ms=FAKE_NOW_MS - 3 * hour, order_state="FILLED", filled="0.010")
    stale = await _signal(world, entry_ms=FAKE_NOW_MS - 2 * hour, order_state=None)
    fresh = await _signal(world, entry_ms=FAKE_NOW_MS - 1_000, order_state=None)
    report = await world.run()
    assert await _signal_row(world, rejected) == (
        "EXPIRED_UNEXECUTED",
        [("EXPIRED_UNEXECUTED", "STARTUP_ORDER_REJECTED")],
    )
    assert await _signal_row(world, canceled) == (
        "EXPIRED_UNEXECUTED",
        [("EXPIRED_UNEXECUTED", "STARTUP_ORDER_CANCELED")],
    )
    assert await _signal_row(world, filled) == ("DONE", [])
    assert await _signal_row(world, stale) == ("EXPIRED_UNEXECUTED", [("EXPIRED_UNEXECUTED", "STARTUP_SIGNAL_STALE")])
    assert await _signal_row(world, fresh) == ("NEW", [])
    assert sorted(report.expired_signals) == sorted([rejected, canceled, stale])
    assert report.done_signals == (filled,)


async def test_signal_of_a_live_order_follows_the_order(world: World) -> None:
    """Сигнал живого ордера не чіпається: обробка продовжується за станом ордера (ТЗ §6.3 п. 1)."""
    request = limit(Side.BUY, "0.010", "50000")
    await _place(world, request)
    async with world.engine.begin() as conn:
        signal = await make_signal(conn, world.bot, world.model, entry_ms=FAKE_NOW_MS - 3_600_000)
        await make_order(
            conn,
            world.account,
            "demo",
            world.bot,
            signal_id=signal,
            state="OPEN",
            client_order_id=request.client_order_id,
            exchange_order_id=world.fake.all_orders()[-1].exchange_order_id,
            order_type="LIMIT",
            price=D("50000"),
        )
    await world.run()
    assert await _signal_row(world, signal) == ("NEW", [])


# Кроки 9–10: підтвердження й вихід зі `STARTING` (Б1 §4).


async def test_successful_reconcile_confirms_and_resumes_the_bots(world: World) -> None:
    """Крок 9 пише в `system_state` лише `last_reconcile_at_ms` (не `risk_status`, власник — монітор лімітів)."""
    async with world.sessions() as session:
        state_before = (
            await session.execute(select(SystemState).where(SystemState.account_id == world.account))
        ).scalar_one()
    async with world.engine.begin() as conn:
        paused = await make_bot(
            conn,
            world.account,
            symbol=OTHER_SYMBOL,
            status="PAUSED",
            pause_reasons=["MANUAL"],
            model_version=world.model,
        )
        errored = await make_bot(conn, world.account, symbol="SOL/USDT:USDT", status="ERROR", model_version=world.model)
    async with world.sessions() as session, session.begin():
        await mark_process_start(session, world.account)
    report = await world.run()
    assert report.ok
    assert report.confirmed
    assert world.events[-3:] == ["clock.check_drift", "clock.confirm_reconciled", "stream.confirm_reconciled"]
    assert world.guard.confirmed == [report.clock_ticket]
    assert world.stream.confirmed == [report.stream_token]
    assert await _last_reconcile(world) == world.clock.now_ms()
    async with world.sessions() as session:
        state_after = (
            await session.execute(select(SystemState).where(SystemState.account_id == world.account))
        ).scalar_one()
    assert (state_after.risk_status, state_after.version, state_after.emergency_run_id) == (
        state_before.risk_status,
        state_before.version,
        state_before.emergency_run_id,
    )
    assert sorted(report.resumed) == sorted([world.bot, paused])
    assert await _bot(world) == ("RUNNING", [])
    assert await _bot(world, paused) == ("PAUSED", ["MANUAL"])
    assert await _bot(world, errored) == ("ERROR", [])


async def test_last_reconcile_time_only_moves_forward(world: World) -> None:
    later = world.clock.now_ms() + 60_000
    async with world.engine.begin() as conn:
        await conn.execute(
            update(SystemState).where(SystemState.account_id == world.account).values(last_reconcile_at_ms=later)
        )
    await world.run()
    assert await _last_reconcile(world) == later


async def test_generation_changed_during_the_reconcile_keeps_the_bots_starting(world: World) -> None:
    world.stream.accept = False
    report = await world.run()
    assert report.ok
    assert not report.confirmed
    assert report.resumed == ()
    assert await _last_reconcile(world) is None
    assert await _bot(world) == ("STARTING", [])


async def test_clock_blocking_entries_keeps_the_bots_starting(world: World) -> None:
    world.guard.blocked = (ClockBlockReason.DRIFT,)
    report = await world.run()
    assert report.confirmed
    assert report.resumed == ()
    assert await _bot(world) == ("STARTING", [])


async def test_anomaly_confirms_nothing(world: World) -> None:
    world.fake.extra_open.append(_order(client_order_id=new_client_order_id(HOST), status=ExchangeOrderStatus.UNKNOWN))
    report = await world.run()
    assert report.anomalies == (Anomaly.ORDER_UNKNOWN_STATUS,)
    assert "clock.check_drift" not in world.events
    assert world.guard.confirmed == []
    assert world.stream.confirmed == []
    assert await _last_reconcile(world) is None


async def test_unexpected_failure_puts_the_account_bots_in_error(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Непередбачений виняток (Б1 §6.3): CRITICAL і активні боти акаунта `ERROR`; `STOPPED` не змінюється."""
    async with world.engine.begin() as conn:
        stopped = await make_bot(conn, world.account, symbol=OTHER_SYMBOL, status="STOPPED", model_version=world.model)
    world.fake.positions_error = RuntimeError("дефект")
    report = await world.run()
    assert (report.failure, report.error_type) == (StartupFailure.UNEXPECTED, "RuntimeError")
    assert report.errored_bots == (world.bot,)
    assert await _bot(world) == ("ERROR", [])
    assert await _bot(world, stopped) == ("STOPPED", [])
    assert _events(logs, "startup_reconcile_crashed", "critical")
    assert world.stream.confirmed == []


async def test_positions_read_failure_is_expected(world: World) -> None:
    world.fake.fail_next("fetch_positions", Fault.unavailable())
    report = await world.run()
    assert report.failure is StartupFailure.EXPECTED
    assert await _bot(world) == ("STARTING", [])


# Виправлення за рев'ю T4.4.


async def test_position_missing_only_in_the_snapshot_is_compared_not_closed(world: World) -> None:
    """Рішення «закрити запис» не спирається на знімок до дозавантаження й паузи: свіже читання символу бачить
    позицію — її звіряють, а не закривають як `CLOSED_EXTERNALLY`."""
    position_id = await _bot_position(world)
    world.fake.snapshot_hidden.add(SYMBOL)
    report = await world.run()
    assert (await _position(world, position_id)).status == "OPEN"
    assert report.closed_externally == ()
    assert report.ok
    assert await _bot(world) == ("RUNNING", [])


async def test_unknown_position_gone_on_reread_pauses_nobody(world: World) -> None:
    """Позицію закрили (SL біржі) після знімка: паузи `UNKNOWN_POSITION` (знімає лише людина) не потрібно."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.010"))
    world.fake.reread_hidden.add(SYMBOL)
    report = await world.run()
    assert report.unknown_positions == ()
    assert await _bot(world) == ("RUNNING", [])


async def test_exit_fill_recorded_just_before_the_external_close_closes_from_fills(world: World) -> None:
    """Потік записав fill виходу між останнім перерахунком і закриттям: під тим самим блокуванням позицію закривають
    fills (`CLOSED`), а не `CLOSED_EXTERNALLY` і не непередбачений збій (рев'ю T4.4)."""
    position_id = await _bot_position(world)
    world.fake.position_overrides[SYMBOL] = None
    exit_fill = _fill(side=Side.SELL, qty=D("0.010"), price=D("60500"), ts_ms=FAKE_NOW_MS + 1)

    async def stream_records_exit() -> None:
        await ingest_fill(world.sessions, account_id=world.account, fill=exit_fill, source="WS")

    world.fake.on_reread.append(stream_records_exit)
    report = await world.run()
    closed = await _position(world, position_id)
    assert (closed.status, closed.close_reason) == ("CLOSED", "EXCHANGE")
    assert report.closed_positions == (position_id,)
    assert report.closed_externally == ()
    assert report.failure is None


async def test_position_is_left_open_when_fills_failed_to_record(world: World) -> None:
    """Fill міг не записатись саме на виході: `CLOSED_EXTERNALLY` зафіксував би неповний PnL назавжди — позиція
    лишається `OPEN`, звірка невдала."""
    position_id = await _bot_position(world)
    world.fake.position_overrides[SYMBOL] = None
    [entry] = [order for order in await _orders(world) if not order.reduce_only]
    # Fill нашого входу з іншою стороною — `FillMismatch` → `FillIngestError`.
    world.fake.extra_fills.append(
        _fill(
            client_order_id=entry.client_order_id,
            exchange_order_id=entry.exchange_order_id,
            side=Side.SELL,
            ts_ms=FAKE_NOW_MS + 1,
        )
    )
    report = await world.run()
    assert (await _position(world, position_id)).status == "OPEN"
    assert Anomaly.FILL_INGEST_FAILED in report.anomalies
    assert Anomaly.POSITION_LEFT_OPEN in report.anomalies
    assert report.closed_externally == ()


async def test_terminal_db_order_open_on_the_exchange_is_an_anomaly(world: World) -> None:
    """Рев'ю T4.4: ордер, термінальний у БД (`FILLED`/`CANCELED`/`EXPIRED`), а на біржі відкритий — суперечність:
    gate не рахує його «в дорозі»."""
    cid = new_client_order_id(HOST)
    async with world.engine.begin() as conn:
        await make_order(conn, world.account, "demo", world.bot, client_order_id=cid, state="CANCELED")
    await _place(world, limit(Side.BUY, "0.010", "50000", client_order_id=cid))
    report = await world.run()
    assert report.anomalies == (Anomaly.ORDER_CONTRADICTS_STATE,)
    assert await _bot(world) == ("STARTING", [])


async def test_missing_protection_manager_is_reported(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    """Без PPM «негайно виставити SL» нікому: CRITICAL раз на прохід, звірка не підтверджується."""
    await _bot_position(world)
    world.fake.clear_position_protection(SYMBOL)
    reconcile = StartupReconcile(
        world.sessions,
        world.fake,
        account_id=world.account,
        settings=world.settings,
        account_check=world.check,
        clock=world.guard,
        stream=world.stream,
        process_started_at_ms=world.process_started_at_ms,
        protection=None,
        sleeper=world.sleep,
    )
    report = await reconcile.run()
    assert report.anomalies == (Anomaly.POSITION_WITHOUT_SL,)
    assert len(_events(logs, "startup_protection_not_connected", "critical")) == 1


async def test_reconcile_touches_only_its_own_account(world: World) -> None:
    """Ризик окремо для кожного акаунта: звірка акаунта A не змінює ботів, сигналів, позицій і `system_state` B."""
    async with world.engine.begin() as conn:
        other = await make_account(conn)
        other_bot = await make_bot(conn, other, status="STARTING", model_version=world.model)
        other_signal = await make_signal(conn, other_bot, world.model, entry_ms=FAKE_NOW_MS - 3_600_000)
        await conn.execute(
            insert(Position).values(
                position_values(
                    other_bot, other, protection_status="ENTRY_FILLED_UNPROTECTED", unprotected_since_ms=FAKE_NOW_MS
                )
            )
        )
    report = await world.run()
    assert report.ok
    assert await _bot(world, other_bot) == ("STARTING", [])
    assert await _signal_row(world, other_signal) == ("NEW", [])
    async with world.sessions() as session:
        other_positions = list(await session.scalars(select(Position).where(Position.account_id == other)))
        other_reconciled = (
            await session.execute(select(SystemState.last_reconcile_at_ms).where(SystemState.account_id == other))
        ).scalar_one_or_none()
    assert [(row.status, row.version) for row in other_positions] == [("OPEN", 1)]
    assert other_reconciled is None
    assert report.unknown_positions == ()
    assert report.closed_externally == ()
