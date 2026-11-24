"""Стартова звірка акаунта, кроки 0–5 (ТЗ §11.1, §11.4, §6.4; T4.4 частина 2/3; документ блоку Б1 §6.3).

`FakeExchangeAdapter` (ордери, fills, збої) + справжня тестова БД + підмінний годинник. Межа біржі — адаптер: ордери,
яких Fake поставити не може (ручні, неточного формату, статус `UNKNOWN`), підкладаються обгорткою над його методами.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Collection, Iterator, MutableMapping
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
from app.data.time_sync import ReconcileTicket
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
    PositionUpdate,
    Side,
    StopOrderType,
    TimeInForce,
    new_client_order_id,
)
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order as ExchangeOrder
from app.reconcile.startup import (
    Anomaly,
    StartupBlock,
    StartupReconcile,
    StartupReport,
)
from app.reconcile.stream import FILL_BACKFILL_OVERLAP_MS, FIRST_BACKFILL_LOOKBACK_MS, ReconcileToken
from app.trading.bot_status import mark_process_start
from app.trading.fills import FillOutcome, FillResult
from app.trading.models import Bot, Fill, Order
from app.trading.order_state import NewOrder, OrderRef, begin_submission, create_order
from app.trading.submission import NOT_SENT_CODE, ResolutionOutcome
from tests.db.dbutil import make_engine
from tests.db.factories import make_bot, make_model, make_order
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
    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.scopes: list[str] = []

    def begin_reconcile(self, scope: str) -> ReconcileTicket:
        self.events.append("clock.begin_reconcile")
        self.scopes.append(scope)
        return ReconcileTicket(scope=scope, epoch=0)


class _Stream:
    def __init__(self, account_id: uuid.UUID, events: list[str]) -> None:
        self._account_id = account_id
        self.events = events
        self.connected_at_ms: int | None = FAKE_NOW_MS

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    def begin_reconcile(self) -> ReconcileToken:
        self.events.append("stream.begin_reconcile")
        return ReconcileToken(generation=1, started_at_ms=FAKE_NOW_MS, started_mono_ms=0)


class _Protection:
    def __init__(self) -> None:
        self.fills: list[tuple[str, FillOutcome]] = []

    def fill_recorded(self, *, account_id: uuid.UUID, fill: ExchangeFill, result: FillResult) -> None:
        self.fills.append((fill.exec_id, result.outcome))

    def position_updated(self, *, account_id: uuid.UUID, update: PositionUpdate) -> None:
        return None


class _Exchange(FakeExchangeAdapter):
    """Fake з ордерами й fills, яких він сам поставити не може (ручні, `tb` неточного формату, статус `UNKNOWN`)."""

    extra_open: list[ExchangeOrder]
    extra_fills: list[ExchangeFill]
    extra_by_client_id: dict[str, ExchangeOrder | None]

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
    """Fills сироти могли бути старші за вікно акаунта: символ дозавантажується від створення сироти."""
    request = limit(Side.BUY, "0.010", "59000")
    await _place(world, request)
    partial = world.fake.fill_order(client_order_id=request.client_order_id, qty=D("0.004"))
    # Новіший fill попереднього процесу ставить горизонт акаунта пізніше за fill сироти.
    world.clock.advance(3 * 3_600_000)
    async with world.engine.begin() as conn:
        known = await make_order(conn, world.account, "demo", world.bot, state="OPEN", exchange_order_id="ex-known")
        await conn.execute(
            insert(Fill).values(
                exec_id="e-known",
                order_id=known,
                account_id=world.account,
                mode="demo",
                symbol=SYMBOL,
                side="BUY",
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
    assert await _bot(world) == ("STARTING", ["FOREIGN_HOST_ORDERS"])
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
    assert await _bot(world) == ("STARTING", [])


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


async def test_open_orders_failure_is_raised_for_the_caller(world: World) -> None:
    """Передбачений збій біржі — виняток далі: частина 3/3 лишає ботів `STARTING` і повторює."""
    world.fake.fail_next("fetch_open_orders", Fault.unavailable())
    with pytest.raises(ExchangeUnavailable):
        await world.run()
    assert await _bot(world) == ("STARTING", [])


# --- крок 4: невизначені й невідправлені ---


async def test_created_entry_becomes_not_sent_and_created_exit_is_left(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Рішення 0036: допуск попереднього процесу не пережив рестарт — `CREATED`-вхід `NOT_SENT`, без відправки."""
    entry = await _db_entry(world)
    async with world.engine.begin() as conn:
        exit_id = await make_order(conn, world.account, "demo", world.bot, side="SELL", reduce_only=True)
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
    request = market(Side.BUY, "0.010")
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
    assert await _bot(world) == ("STARTING", ["FOREIGN_HOST_ORDERS"])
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
        for exec_id, ts, created in (
            ("e-old", FAKE_NOW_MS - 7_200_000, world.process_started_at_ms - 1),
            ("e-new", FAKE_NOW_MS + 60_000, world.process_started_at_ms + 10),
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


async def test_backfill_failure_is_raised_for_the_caller(world: World) -> None:
    world.fake.fail_next("fetch_executions", Fault.timeout())
    with pytest.raises(ExchangeTimeout):
        await world.run()


# --- ідемпотентність ---


async def test_second_reconcile_duplicates_nothing(world: World) -> None:
    """Повторна звірка (наступна спроба після збою) не дублює сирот і fills: `client_order_id UNIQUE`, `exec_id`."""
    resting = limit(Side.BUY, "0.010", "50000")
    filled = market(Side.BUY, "0.010")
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
