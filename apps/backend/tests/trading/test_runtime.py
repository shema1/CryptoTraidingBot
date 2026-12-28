"""Збирання торгового процесу (T5.1, частина 2/3; `docs/architecture/b2-bot.md`, розділ 4).

Справжня тестова БД, `FakeExchangeAdapter` на межі біржі, справжній `RateLimiter` процесу. Перевіряється проводка:
той самий `EmergencyStop` у монітора, PPM і звірок; черга акаунта того самого лімітера; непорожній допуск
(`KEY_CHECK`) не скасовує захист і не випускає ботів у `RUNNING` (рішення 0043); повтор `CHECK_FAILED`; чужий
`HOST_ID`, акаунт без ключа і чужий набір ключів не чіпаються; пауза інструмента не обходить звірку; смерть задачі
акаунта блокує входи лише цього акаунта.

Тест чекає станів у БД реальним часом (з межею); годинник процесу — підмінний (`fake_clock`).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any, cast

import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy import insert, pool, select, text, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.core.config import APP_DB_ROLE, Settings
from app.data.backfill import MarketDataSync
from app.exchange.accounts import run_startup_key_checks
from app.exchange.bybit import PRIVATE_HOSTS, ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.errors import ExchangeUnavailable
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.instruments import _LOCK_NAMESPACE as INSTRUMENT_LOCK_NAMESPACE
from app.exchange.instruments import InstrumentCache
from app.exchange.key_check import ApiKeyInfo
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import AccountRateLimiter, ProcessRole, PublicRateLimiter, RateLimiter, RequestPriority
from app.exchange.types import Order, PositionProtection, PositionSide, Side
from app.exchange.types import Position as ExchangePosition
from app.notify.catalog import alert_for
from app.protection.emergency import request_emergency_stop
from app.reconcile.startup import StartupBlock
from app.risk.config import save_risk_limits
from app.risk.models import EmergencyRun
from app.trading.bot_control import BotControlRefused, start_bot
from app.trading.bot_loop import BotContext
from app.trading.instrument_status import INSTRUMENT_NOT_TRADING
from app.trading.liveness import BOT_START_LIMIT_MS
from app.trading.models import Bot, OrderEvent, Position
from app.trading.models import Order as OrderRow
from app.trading.order_state import begin_submission
from app.trading.runtime import (
    BOT_SCAN_MS,
    INSTRUMENT_REFRESH_ATTEMPTS,
    INSTRUMENT_REJECTION_MIN_INTERVAL_MS,
    INSTRUMENT_REJECTION_RETRY_BASE_MS,
    INSTRUMENT_REJECTION_TICK_MS,
    KEY_CHECK_RETRY_BASE_MS,
    MARKET_DATA_TICK_MS,
    RECONCILE_RETRY_BASE_MS,
    TASK_RESTART_BASE_MS,
    AccountAdapter,
    BotLocks,
    PublicAdapter,
    TradingRuntime,
)
from app.trading.time_stop import TIME_STOP_EXIT_REASON
from tests.db.dbutil import make_engine, owner_begin
from tests.db.factories import HOUR_MS, make_account, make_bot, make_model, make_order
from tests.exchange.factories import SYMBOL, make_fake, market
from tests.protection.world import World as EntryWorld
from tests.protection.world import created_order
from tests.risk.gate_world import risk_limits

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOST = "aa"
FOREIGN_HOST = "zz"
KEY = "AAkeyForRuntimeTest001"
SECRET = "AAsecretForRuntimeTest0123456789"  # noqa: S105 — вигаданий рядок
WAIT_S = 15.0


def _settings(*modes: str) -> Settings:
    # `heartbeat_url` явно: `_env_file=None` прибирає лише файл, а змінна оболонки зробила б машину релізною (T5.17).
    values: dict[str, Any] = {"host_id": HOST, "heartbeat_url": None}
    for mode in modes:
        values[f"bybit_{mode}_api_key"] = SecretStr(KEY)
        values[f"bybit_{mode}_api_secret"] = SecretStr(SECRET)
    return Settings(_env_file=None, **values)  # type: ignore[arg-type]


def _key_info(*, read_only: bool = False, contract: tuple[str, ...] = ("Order", "Position")) -> ApiKeyInfo:
    return ApiKeyInfo(
        read_only=read_only,
        permissions={"ContractTrade": contract, "Derivatives": ("DerivativesTrade",)},
        ip_bound=True,
        is_master=False,
        deadline_day=None,
        expired_at=None,
        uta=1,
    )


class _Exchange(FakeExchangeAdapter):
    """Fake з `verify_account_config` і `aclose` (`BybitAdapter` має обидва)."""

    closed: bool
    config_checks: int
    # Виняток наступної перевірки конфігурації акаунта (крок 1 звірки); `None` — конфігурація в порядку.
    config_error: BaseException | None
    # Виняток наступного читання відкритих ордерів (кроку 3 звірки); `None` — звичайна відповідь Fake.
    open_orders_error: BaseException | None

    async def verify_account_config(self, symbols: Collection[str]) -> None:
        self.config_checks += 1
        error, self.config_error = self.config_error, None
        if error is not None:
            raise error

    async def fetch_open_orders(self, *, priority: RequestPriority, symbol: str | None = None) -> list[Order]:
        error, self.open_orders_error = self.open_orders_error, None
        if error is not None:
            raise error
        return await super().fetch_open_orders(priority=priority, symbol=symbol)

    async def aclose(self) -> None:
        self.closed = True


def _exchange() -> _Exchange:
    fake = make_fake()
    fake.__class__ = _Exchange
    exchange: _Exchange = fake  # type: ignore[assignment]
    exchange.closed = False
    exchange.config_checks = 0
    exchange.open_orders_error = None
    exchange.config_error = None
    return exchange


# Поведінка джерела дозволів на кожен виклик: `ApiKeyInfo`, виняток або `"hang"` (перевірка не закінчується).
KeyPlan = list[ApiKeyInfo | BaseException | str]


@dataclass
class World:
    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    clock: FakeClock
    limiter: RateLimiter
    exchanges: dict[uuid.UUID, _Exchange] = field(default_factory=dict)
    lanes: dict[uuid.UUID, AccountRateLimiter] = field(default_factory=dict)
    publics: dict[ExchangeMode, _Exchange] = field(default_factory=dict)
    key_plans: dict[uuid.UUID, KeyPlan] = field(default_factory=dict)
    key_calls: list[uuid.UUID] = field(default_factory=list)
    sleeps: list[int] = field(default_factory=list)
    # Акаунти, для яких фабрика адаптера падає (збій збирання одного акаунта).
    broken: set[uuid.UUID] = field(default_factory=set)
    # Підготовка біржі акаунта одразу після створення адаптера (збої звірки).
    prepare: dict[uuid.UUID, Callable[[_Exchange], None]] = field(default_factory=dict)

    def adapter_factory(
        self, account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials, lane: AccountRateLimiter
    ) -> AccountAdapter:
        if account_id in self.broken:
            raise ValueError("adapter config")
        assert account_id not in self.exchanges, "другий адаптер того самого акаунта"
        exchange = _exchange()
        if account_id in self.prepare:
            self.prepare[account_id](exchange)
        self.exchanges[account_id] = exchange
        self.lanes[account_id] = lane
        return exchange

    def public_factory(self, mode: ExchangeMode, lane: PublicRateLimiter) -> PublicAdapter:
        exchange = _exchange()
        self.publics[mode] = exchange
        # Fake не має годин деривативів (`MarketSource`): задачі ботів тут — заглушки `bot_runner`, дані не читаються.
        return exchange  # type: ignore[return-value]

    @asynccontextmanager
    async def key_sources(
        self, account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials
    ) -> AsyncIterator[Any]:
        self.key_calls.append(account_id)
        plan = self.key_plans.get(account_id, [])
        step: ApiKeyInfo | BaseException | str = plan.pop(0) if plan else _key_info()
        connected = self._stream_connected if self.key_check_after_stream else None

        class _Source:
            async def fetch_api_key_info(self) -> ApiKeyInfo:
                if connected is not None:
                    await connected(account_id)
                if step == "hang":
                    await asyncio.Event().wait()
                if isinstance(step, BaseException):
                    raise step
                assert isinstance(step, ApiKeyInfo)
                return step

        yield _Source()

    # Біржа відповідає на перевірку ключа лише після підключення приватного потоку акаунта. Стартова звірка чекає
    # перевірки ключа, тож її перша спроба не впирається в `STREAM_NOT_CONNECTED`: повторів через повільне підключення
    # немає, і тест рахує лише ті, які спричинив сам (T0.16).
    key_check_after_stream: bool = False
    # Останній зібраний `runtime()`.
    trading: TradingRuntime | None = None

    async def _stream_connected(self, account_id: uuid.UUID) -> None:
        def connected() -> bool:
            wired = None if self.trading is None else self.trading.accounts.get(account_id)
            return wired is not None and wired.stream.connected_at_ms is not None

        await _until(connected, "приватний потік підключено до перевірки ключа")

    # Сон рухає підмінний годинник (тести ескалації за `reconcile_escalation_s`).
    advance_clock: bool = False

    # Дія на кожну паузу (до її кінця): напр., почати зупинку, поки нагляд чекає перезапуску.
    on_sleep: Callable[[int], None] | None = None
    # Паузи цієї тривалості чекають, доки подію не встановлять (перезапуск, що «висить» у backoff).
    # Пауза задачі даних ринку тримається, доки тест її не відпустить: інакше фейковий сон (5 мс) крутив би прохід
    # без кінця, і зупинка процесу заставала б його посеред запиту до БД.
    # Так само пошук ботів акаунта: перший прохід одразу, далі — коли тест відпустить паузу.
    held_sleeps: dict[int, asyncio.Event] = field(
        default_factory=lambda: {
            MARKET_DATA_TICK_MS: asyncio.Event(),
            BOT_SCAN_MS: asyncio.Event(),
            INSTRUMENT_REJECTION_TICK_MS: asyncio.Event(),
        }
    )
    # Задачі ботів (`bot_runner`): контексти запусків і сценарій задачі на бота (за замовчуванням — чекає зупинки).
    bot_contexts: list[BotContext] = field(default_factory=list)
    bot_plans: dict[uuid.UUID, Callable[[BotContext], Awaitable[None]]] = field(default_factory=dict)

    async def bot_runner(self, context: BotContext) -> None:
        self.bot_contexts.append(context)
        plan = self.bot_plans.get(context.bot_id)
        if plan is not None:
            await plan(context)
            return
        await asyncio.Event().wait()

    async def sleep(self, ms: int) -> None:
        self.sleeps.append(ms)
        if self.advance_clock:
            self.clock.advance(ms)
        gate = self.held_sleeps.get(ms)
        if gate is not None:
            await gate.wait()
        if self.on_sleep is not None:
            self.on_sleep(ms)
        await asyncio.sleep(0.005)

    def runtime(self, settings: Settings) -> TradingRuntime:
        self.trading = TradingRuntime(
            settings,
            sessions=self.sessions,
            limiter=self.limiter,
            instance_lock=_Lock(),
            process_started_at_ms=self.clock.now_ms(),
            key_sources=self.key_sources,
            adapter_factory=self.adapter_factory,
            public_factory=self.public_factory,
            bot_runner=self.bot_runner,
            sleep=self.sleep,
            jitter=lambda: 1.0,
        )
        return self.trading

    async def status(self, bot_id: uuid.UUID) -> tuple[str, list[str]]:
        async with self.sessions() as session:
            row = (await session.execute(select(Bot.status, Bot.pause_reasons).where(Bot.id == bot_id))).one()
        return row.status, list(row.pause_reasons)


class _Lock:
    def ensure_held(self) -> None:
        return None


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> AsyncIterator[World]:
    async with engine.begin() as conn:
        # Акаунти попередніх тестів цього воркера стають чужими (інший `HOST_ID`, інший набір ключів): процес
        # збирає лише акаунти свого комп'ютера, а набір `BYBIT_<MODE>` унікальний.
        await conn.execute(
            text(
                "UPDATE exchange_accounts SET allowed_host_id = :foreign, "
                "env_key_set = 'BYBIT_X' || upper(replace(id::text, '-', ''))"
            ),
            {"foreign": FOREIGN_HOST},
        )
    limiter = RateLimiter.from_settings(_settings(), role=ProcessRole.TRADING)
    try:
        yield World(
            engine=engine,
            sessions=async_sessionmaker(engine, expire_on_commit=False),
            clock=fake_clock,
            limiter=limiter,
        )
    finally:
        await limiter.aclose()


async def _own_account(
    world: World, mode: str, *, bot_status: str = "RUNNING", risk_config: bool = True, **bot: Any
) -> tuple[uuid.UUID, uuid.UUID]:
    async with world.engine.begin() as conn:
        account = await make_account(conn, mode, host_id=HOST)
        await conn.execute(
            update(ExchangeAccount).where(ExchangeAccount.id == account).values(env_key_set=f"BYBIT_{mode.upper()}")
        )
        model = await make_model(conn)
        bot_id = await make_bot(conn, account, mode, status=bot_status, model_version=model, **bot)
    # Без `risk_config` монітор лімітів блокує входи акаунта (fail-closed) і звірка не підтверджується.
    if risk_config:
        async with world.sessions() as session, session.begin():
            await save_risk_limits(session, account, risk_limits())
    return account, bot_id


@asynccontextmanager
async def _running(runtime: TradingRuntime) -> AsyncIterator[asyncio.Task[None]]:
    task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(runtime.wait_assembled(), WAIT_S)
        yield task
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


def _events(logs: Sequence[Mapping[str, Any]], event: str) -> int:
    return sum(1 for entry in logs if entry["event"] == event)


def _confirmed(runtime: TradingRuntime, account_id: uuid.UUID) -> Callable[[], bool]:
    return lambda: runtime.accounts[account_id].stream.entries_confirmed


async def _until(cond: Callable[[], Awaitable[bool] | bool], what: str) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + WAIT_S
    while True:
        value = cond()
        if not isinstance(value, bool):
            value = await value
        if value:
            return
        if loop.time() > deadline:
            pytest.fail(f"не дочекались: {what}")
        await asyncio.sleep(0.01)


# --- проводка ---


async def test_each_account_gets_one_wired_set_and_its_bots_run_after_the_reconcile(world: World) -> None:
    demo, demo_bot = await _own_account(world, "demo")
    testnet, testnet_bot = await _own_account(world, "testnet")
    runtime = world.runtime(_settings("demo", "testnet"))
    async with _running(runtime):
        assert runtime.assembled == frozenset({demo, testnet})
        for account_id, mode in ((demo, ExchangeMode.DEMO), (testnet, ExchangeMode.TESTNET)):
            wired = runtime.accounts[account_id]
            assert wired.mode is mode
            # Реєстр «акаунт → адаптер» — єдине джерело; адаптер — на черзі акаунта того самого лімітера.
            assert runtime.adapter(account_id) is wired.adapter is world.exchanges[account_id]
            lane = world.lanes[account_id]
            assert lane.account_id == account_id
            assert lane.host is PRIVATE_HOSTS[mode]
            assert lane._core is world.limiter
            # Той самий Emergency Stop у монітора, PPM і періодичної звірки (не `LogOnlyEmergency`).
            assert wired.monitor._emergency is wired.emergency
            assert wired.protection._emergency is wired.emergency
            assert wired.periodic._emergency is wired.emergency
            # Виконавець time-stop акаунта (T5.3 2/3): адаптер і тригер звірки цього акаунта, той самий об'єкт будить
            # крок 7а періодичної звірки; задача — під наглядом акаунта.
            assert wired.periodic._time_stop is wired.time_stop
            # T5.12 (варіант A): стартова звірка повтор time-stop-виходу віддає тому самому виконавцю.
            assert wired.startup._time_stop is wired.time_stop
            assert wired.time_stop._adapter is wired.adapter
            assert wired.time_stop._reconcile.__self__.stream is wired.stream  # type: ignore[attr-defined]
            assert not wired.tasks["time_stop"].done()
            task = wired.emergency._task
            assert task is not None
            assert not task.done()
            # Потік: цей монітор (знімки капіталу з оцінкою лімітів) і цей PPM; PPM будить той самий `EquityRecorder`.
            assert wired.stream._protection is wired.protection
            assert wired.stream.equity._monitor is wired.monitor  # type: ignore[attr-defined]
            assert wired.protection._equity._bound().equity is wired.stream.equity  # type: ignore[union-attr]
            # Тригер звірки ES і PPM — цей потік.
            assert wired.emergency._reconcile.__self__.stream is wired.stream  # type: ignore[union-attr]
            # Gate: той самий адаптер, потік (лок входів акаунта) і PPM; один контроль годинника на процес.
            assert wired.gate._adapter is wired.adapter
            assert wired.gate._stream is wired.stream
            assert wired.gate._protection is wired.protection
            assert wired.stream._clock is runtime.clock_guard
            # Другий читач того самого потоку не з'являється.
            with pytest.raises(RuntimeError, match="уже працює"):
                await wired.stream.run()
        with pytest.raises(KeyError):
            runtime.adapter(uuid.uuid4())

        async def running() -> bool:
            return (await world.status(demo_bot))[0] == "RUNNING" and (await world.status(testnet_bot))[0] == "RUNNING"

        await _until(running, "боти обох акаунтів вийшли зі STARTING після стартової звірки")
        for account_id in (demo, testnet):
            await _until(_confirmed(runtime, account_id), "покоління підтверджено")
            assert world.exchanges[account_id].config_checks >= 1
    for account_id in (demo, testnet):
        assert world.exchanges[account_id].closed is True
    assert all(public.closed for public in world.publics.values())


async def test_request_reconcile_bumps_the_generation_of_that_account_only(world: World) -> None:
    """API-запит звірки (T6.1): тригер потоку цього акаунта; не зібраний акаунт — `KeyError`."""
    demo, demo_bot = await _own_account(world, "demo")
    testnet, _ = await _own_account(world, "testnet")
    runtime = world.runtime(_settings("demo", "testnet"))
    async with _running(runtime):
        await _until(_confirmed(runtime, demo), "стартова звірка demo підтверджена")
        await _until(_confirmed(runtime, testnet), "стартова звірка testnet підтверджена")
        before = {a: runtime.accounts[a].stream.generation for a in (demo, testnet)}
        await runtime.request_reconcile(demo, "api_request")
        assert runtime.accounts[demo].stream.generation == before[demo] + 1
        assert runtime.accounts[testnet].stream.generation == before[testnet]
        with pytest.raises(KeyError):
            await runtime.request_reconcile(uuid.uuid4(), "api_request")

        async def running_again() -> bool:
            return (await world.status(demo_bot))[0] == "RUNNING"

        # Звірку підтверджено знову — бот повертається в `RUNNING` (входи відкриває лише підтверджена звірка).
        await _until(_confirmed(runtime, demo), "нову звірку demo підтверджено")
        await _until(running_again, "бот demo знову RUNNING")


async def test_bots_go_to_starting_before_the_stream_and_the_reconcile(world: World) -> None:
    """Крок 1: `mark_process_start` — раніше за перевірку ключів і звірку. Звірка, що не може піти (ключ ще
    перевіряється), лишає ботів `STARTING`."""
    account, bot = await _own_account(world, "demo", bot_status="PAUSED", pause_reasons=["MANUAL"])
    world.key_plans[account] = ["hang"]
    runtime = world.runtime(_settings("demo"))
    async with _running(runtime):
        assert await world.status(bot) == ("STARTING", ["MANUAL"])
        await _until(lambda: world.key_calls == [account], "перевірка ключа почалась")
        assert runtime.accounts[account].startup_report is None
        assert await world.status(bot) == ("STARTING", ["MANUAL"])


# --- допуск і захист (рішення 0043) ---


async def test_key_check_block_keeps_protection_assembled_and_bots_starting(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    async with world.engine.begin() as conn:
        stopped = await make_bot(
            conn, account, "demo", status="STOPPED", symbol="ETH/USDT:USDT", model_version=await make_model(conn)
        )
    world.key_plans[account] = [_key_info(read_only=True)]
    settings = _settings("demo")
    runtime = world.runtime(settings)
    with capture_logs() as logs:
        await _key_check_blocked_case(world, runtime, settings, account, bot, stopped, logs)


async def _key_check_blocked_case(
    world: World,
    runtime: TradingRuntime,
    settings: Settings,
    account: uuid.UUID,
    bot: uuid.UUID,
    stopped: uuid.UUID,
    logs: Sequence[Mapping[str, Any]],
) -> None:
    async with _running(runtime):
        wired = runtime.accounts[account]
        assert runtime.assembled == frozenset({account})

        def blocked() -> bool:
            report = wired.startup_report
            return report is not None and report.blocked is StartupBlock.TRADING_BLOCKED

        await _until(blocked, "стартова звірка відмовила через допуск")
        # Захист зібраний і живий: Emergency Stop, потік, PPM; звірка біржу не опитала.
        emergency_task = wired.emergency._task
        assert emergency_task is not None
        assert not emergency_task.done()
        assert not wired.tasks["stream"].done()
        assert world.exchanges[account].config_checks == 0
        assert await world.status(bot) == ("STARTING", [])
        assert wired.stream.entries_confirmed is False
        # Новий старт бота відмовляє: допуск непорожній.
        with pytest.raises(BotControlRefused) as refused:
            await start_bot(
                world.sessions,
                stopped,
                settings=settings,
                checked_since_ms=runtime.process_started_at_ms,
                assembled=runtime.assembled,
            )
        assert refused.value.reason == "trading_blocked"
        # Повтор звірки з backoff, а не одна спроба (перевірка ключа не повторюється: результат відомий).
        await _until(lambda: _events(logs, "startup_reconcile_retry_scheduled") >= 2, "стартову звірку повторено")
        retry = next(entry for entry in logs if entry["event"] == "startup_reconcile_retry_scheduled")
        assert retry["blocked"] == StartupBlock.TRADING_BLOCKED.value
        assert retry["delay_ms"] == RECONCILE_RETRY_BASE_MS
        assert world.key_calls == [account]
        assert await world.status(bot) == ("STARTING", [])
        # Періодична не стартує, поки стартова не дійшла до кінця.
        assert _events(logs, "periodic_reconcile_started") == 0


async def _key_result(world: World, account: uuid.UUID) -> str | None:
    async with world.sessions() as session:
        return await session.scalar(select(ExchangeAccount.key_check_result).where(ExchangeAccount.id == account))


async def test_missing_trade_permission_keeps_protection_assembled_and_bots_starting(world: World) -> None:
    """T3.12: ключ без «Позицій» — боти стоять, як за `READ_ONLY`, а захист зібраний (рішення 0043)."""
    account, bot = await _own_account(world, "demo")
    async with world.engine.begin() as conn:
        stopped = await make_bot(
            conn, account, "demo", status="STOPPED", symbol="ETH/USDT:USDT", model_version=await make_model(conn)
        )
    world.key_plans[account] = [_key_info(contract=("Order",))]
    settings = _settings("demo")
    runtime = world.runtime(settings)
    with capture_logs() as logs:
        await _key_check_blocked_case(world, runtime, settings, account, bot, stopped, logs)
    assert await _key_result(world, account) == "TRADE_PERMISSION_MISSING"


async def _exchange_position(world: World, account: uuid.UUID) -> ExchangePosition | None:
    rows = await world.exchanges[account].fetch_positions(priority=RequestPriority.RECONCILE)
    return next((row for row in rows if row.symbol == SYMBOL), None)


async def test_missing_trade_permission_does_not_stop_the_stop_loss_and_the_time_stop(world: World) -> None:
    """Вхід, відправлений до рестарту, виконався, а в ключа вже немає «Позицій»: PPM ставить біржовий SL, time-stop
    закриває позицію, хоча допуск непорожній (інваріант 6, рішення 0043). Чи прийме справжня біржа `trading-stop` від
    такого ключа, тут не перевіряється: Fake дозволів не моделює."""
    account, bot = await _own_account(world, "demo")
    entry_world = EntryWorld(sessions=world.sessions, engine=world.engine, account=account, bot=bot)
    entry, permit = await created_order(entry_world, side="BUY", qty="0.010", reduce_only=False, sl="55000")
    entry = await begin_submission(world.sessions, entry, permit=permit)
    world.key_plans[account] = [_key_info(contract=("Order",))]
    runtime = world.runtime(_settings("demo"))
    async with _running(runtime):
        exchange = world.exchanges[account]
        await _until(lambda: len(exchange.calls_to("subscribe_private_stream")) == 1, "приватний потік підключено")
        # Без SL у самому ордері: біржовий SL має поставити саме PPM.
        await exchange.place_order(
            market(Side.BUY, "0.010", client_order_id=entry.client_order_id), priority=RequestPriority.RECONCILE
        )

        async def protected() -> bool:
            async with world.sessions() as session:
                status = await session.scalar(select(Position.protection_status).where(Position.account_id == account))
            position = await _exchange_position(world, account)
            return (
                status == "PROTECTED"
                and position is not None
                and position.stop_loss == Decimal("55000")
                and not runtime.accounts[account].protection.degraded(account)
            )

        def stop_losses() -> list[Decimal | None]:
            calls = exchange.calls_to("set_position_protection")
            return [cast(PositionProtection, call.args["request"]).stop_loss for call in calls]

        # Кадр позиції після fill знято ще до SL, а PPM обробляє його вже після підтвердження: свіже читання показує SL,
        # тож другої постановки немає (T4.10, рішення 0072).
        await _until(protected, "PPM поставив і підтвердив SL")
        assert stop_losses() == [Decimal("55000")]

        async def key_refused() -> bool:
            return await _key_result(world, account) == "TRADE_PERMISSION_MISSING"

        await _until(key_refused, "ключ перевірено")  # окрема задача: PPM її не чекає
        assert (await world.status(bot))[0] == "STARTING"
        assert runtime.accounts[account].stream.entries_confirmed is False
        # Час позиції вийшов: виконавець time-stop закриває її `reduceOnly`.
        async with world.engine.begin() as conn:
            await conn.execute(
                update(Position)
                .where(Position.account_id == account)
                .values(max_hold_bars=1, opened_at_ms=world.clock.now_ms() - 3 * HOUR_MS)
            )

        # Без пробудження виконавець прийшов би сам — за інтервалом у реальному часі.
        runtime.accounts[account].time_stop.wake("test")

        async def flat() -> bool:
            return await _exchange_position(world, account) is None

        await _until(flat, "time-stop закрив позицію")
        assert stop_losses() == [Decimal("55000")]
        assert (await world.status(bot))[0] == "STARTING"
    async with world.sessions() as session:
        exits = (
            await session.scalars(
                select(OrderRow.exit_reason).where(OrderRow.account_id == account, OrderRow.reduce_only.is_(True))
            )
        ).all()
    assert list(exits) == [TIME_STOP_EXIT_REASON]


async def test_missing_trade_permission_does_not_stop_the_emergency_stop(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    world.prepare[account] = lambda exchange: exchange.open_external_position(
        symbol=SYMBOL, side=PositionSide.LONG, qty=Decimal("0.010")
    )
    world.key_plans[account] = [_key_info(contract=("Order",))]
    runtime = world.runtime(_settings("demo"))
    async with _running(runtime):

        async def refused() -> bool:
            return await _key_result(world, account) == "TRADE_PERMISSION_MISSING"

        await _until(refused, "ключ перевірено")
        run_id = await request_emergency_stop(
            world.sessions, account_id=account, trigger="UI", reason="test", waker=runtime.accounts[account].emergency
        )

        async def completed() -> bool:
            async with world.sessions() as session:
                status = await session.scalar(select(EmergencyRun.status).where(EmergencyRun.id == run_id))
            return status == "COMPLETED"

        await _until(completed, "Emergency Stop закрив позицію")
        assert await _exchange_position(world, account) is None
    assert (await world.status(bot))[0] == "EMERGENCY_STOP"


async def test_check_failed_key_is_retried_with_backoff_and_then_bots_run(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    world.key_plans[account] = [ExchangeUnavailable("5xx"), ExchangeUnavailable("5xx")]
    world.key_check_after_stream = True
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: len(world.key_calls) == 3, "перевірку ключа повторено двічі")

            async def running() -> bool:
                return (await world.status(bot))[0] == "RUNNING"

            await _until(running, "бот вийшов зі STARTING після успішної перевірки")
    retries = [entry for entry in logs if entry["event"] == "key_check_retry_scheduled"]
    assert [entry["delay_ms"] for entry in retries] == [KEY_CHECK_RETRY_BASE_MS, 2 * KEY_CHECK_RETRY_BASE_MS]
    assert all(entry["account_id"] == str(account) for entry in retries)
    # Поки ключ перевірявся повторно, стартова звірка чекала раунду перевірки, а не backoff.
    assert not [entry for entry in logs if entry["event"] == "startup_reconcile_retry_scheduled"]


async def test_check_failed_retry_rechecks_only_the_failed_account(world: World) -> None:
    demo, _ = await _own_account(world, "demo")
    testnet, _ = await _own_account(world, "testnet")
    world.key_plans[testnet] = [ExchangeUnavailable("5xx")]
    runtime = world.runtime(_settings("demo", "testnet"))
    async with _running(runtime):
        await _until(lambda: len(world.key_calls) == 3, "повтор перевірки")
        await asyncio.sleep(0.05)
    assert sorted(world.key_calls[:2]) == sorted([demo, testnet])
    assert world.key_calls[2:] == [testnet]


# --- акаунти, яких процес не збирає ---


async def test_foreign_keyless_and_mismatched_accounts_are_not_assembled(world: World) -> None:
    own, own_bot = await _own_account(world, "demo")
    keyless, keyless_bot = await _own_account(world, "testnet")
    async with world.engine.begin() as conn:
        foreign = await make_account(conn, "demo", host_id=FOREIGN_HOST)
        foreign_bot = await make_bot(conn, foreign, "demo", status="RUNNING")
        mismatched = await make_account(conn, "demo", host_id=HOST)
        mismatched_bot = await make_bot(conn, mismatched, "demo", status="RUNNING", symbol="ETH/USDT:USDT")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):

            async def own_running() -> bool:
                return (await world.status(own_bot))[0] == "RUNNING"

            await _until(own_running, "свій бот вийшов зі STARTING")
            assert runtime.assembled == frozenset({own})
            assert set(world.exchanges) == {own}
            # Без ключа: статус переведено (крок 1), адаптера немає, бот лишається STARTING.
            assert await world.status(keyless_bot) == ("STARTING", [])
            # Чужий `HOST_ID` і чужий набір ключів — не чіпаються зовсім.
            assert await world.status(foreign_bot) == ("RUNNING", [])
            assert await world.status(mismatched_bot) == ("RUNNING", [])
            assert foreign not in world.key_calls
            assert mismatched not in world.key_calls
    critical = [entry for entry in logs if entry["event"] == "account_key_not_configured"]
    assert [entry["account_id"] for entry in critical] == [str(keyless)]
    assert critical[0]["log_level"] == "critical"


# --- інструменти (крок 11) ---


async def test_instrument_snapshot_cannot_release_a_bot_past_the_reconcile(world: World) -> None:
    """Пауза інструмента знімається, але бот лишається `STARTING`, доки звірка не пройшла; бот чужого акаунта
    знімок не чіпає."""
    account, bot = await _own_account(world, "demo", bot_status="PAUSED", pause_reasons=[INSTRUMENT_NOT_TRADING])
    async with world.engine.begin() as conn:
        foreign = await make_account(conn, "demo", host_id=FOREIGN_HOST)
        foreign_bot = await make_bot(conn, foreign, "demo", status="PAUSED", pause_reasons=[INSTRUMENT_NOT_TRADING])
    world.key_plans[account] = ["hang"]
    runtime = world.runtime(_settings("demo"))
    async with _running(runtime):

        async def lifted() -> bool:
            return await world.status(bot) == ("STARTING", [])

        await _until(lifted, "знімок зняв паузу інструмента")
        assert await world.status(foreign_bot) == ("PAUSED", [INSTRUMENT_NOT_TRADING])
        assert ExchangeMode.DEMO in world.publics
        assert world.publics[ExchangeMode.DEMO].calls_to("fetch_instruments") != []
        await asyncio.sleep(0.05)
        assert await world.status(bot) == ("STARTING", [])


# --- дані ринку (b2 §5 крок 5) ---

RESEARCH = "SOL/USDT:USDT"


async def test_market_data_backfills_mainnet_bots_and_research_only(world: World) -> None:
    """Свічки й funding — лише публічний mainnet: символ бота Demo і `RESEARCH_SYMBOLS`; символ Testnet-бота в
    `candles` не потрапляє (рішення 0044). Інструменти — до backfill, кожен режим своїм хостом."""
    await _own_account(world, "demo")
    await _own_account(world, "testnet", symbol="ETH/USDT:USDT")
    settings = _settings("demo", "testnet").model_copy(update={"research_symbols": (RESEARCH,)})
    runtime = world.runtime(settings)
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "прохід backfill")
            await _until(_rules_read(logs, "testnet"), "правила Testnet — своїм хостом")
    synced = next(entry for entry in logs if entry["event"] == "market_data_synced")
    assert synced["symbols"] == ["BTC/USDT:USDT", RESEARCH]
    # Порожня БД — довга історія: її бере воркер (задача `backfill_candles`), а не торговий процес. Таблицю `jobs` тест
    # не читає: задачі інших тестів воркера закомічені й несуть свої символи.
    assert synced["job_symbols"] == ["BTC/USDT:USDT", RESEARCH]
    testnet = world.publics[ExchangeMode.TESTNET]
    assert testnet.calls_to("fetch_candles") == []
    assert testnet.calls_to("fetch_funding_history") == []
    events = [(entry["event"], entry.get("mode")) for entry in logs]
    assert events.index(("instruments_refreshed", "demo")) < events.index(("market_data_synced", None))


async def test_a_failed_market_data_pass_does_not_kill_the_task(world: World) -> None:
    """Збій БД чи біржі в проході — error і наступний тік, а не смерть задачі процесу."""
    await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    tick = world.held_sleeps[MARKET_DATA_TICK_MS]
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "перший прохід")
            world.publics[ExchangeMode.DEMO].fail_next("fetch_instruments", Fault.unavailable())
            # Свіжість кешу інструментів минула: наступний прохід піде по знімок і впаде.
            world.clock.advance(25 * 60 * 60 * 1000)
            tick.set()
            await _until(lambda: _events(logs, "instruments_refresh_failed") >= 1, "прохід зі збоєм")
            failed = next(entry for entry in logs if entry["event"] == "instruments_refresh_failed")
            assert failed["error_type"] == "ExchangeUnavailable"
            task = runtime._process_tasks["market_data"]
            assert not task.done()
            assert not runtime._process_tasks["instruments:demo"].done()
    assert _events(logs, "runtime_task_died") == 0


async def test_a_failed_candle_pass_is_repeated_on_the_next_tick(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Збій самого проходу свічок (не під час зупинки) — `market_data_pass_failed` і наступний тік."""
    await _own_account(world, "demo")
    real = MarketDataSync.run_if_due
    failures = [ConnectionError("db is gone")]

    async def fails_once(sync: MarketDataSync) -> Any:
        if failures:
            raise failures.pop()
        return await real(sync)

    monkeypatch.setattr(MarketDataSync, "run_if_due", fails_once)
    with capture_logs() as logs:
        async with _running(world.runtime(_settings("demo"))):
            await _until(lambda: _events(logs, "market_data_pass_failed") == 1, "збій проходу")
            world.held_sleeps[MARKET_DATA_TICK_MS].set()
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "повтор")
    failed = next(entry for entry in logs if entry["event"] == "market_data_pass_failed")
    assert failed["error_type"] == "ConnectionError"
    assert _events(logs, "runtime_task_died") == 0


async def test_failed_startup_rules_are_repeated_and_then_left_to_the_schedule(world: World) -> None:
    """Стартовий знімок не вдався за всі спроби: свічки йдуть, а правила перечитує розклад тієї самої задачі."""
    await _own_account(world, "demo")
    factory = world.public_factory

    def failing(mode: ExchangeMode, lane: PublicRateLimiter) -> PublicAdapter:
        adapter = factory(mode, lane)
        world.publics[mode].fail_next("fetch_instruments", Fault.unavailable(), times=INSTRUMENT_REFRESH_ATTEMPTS)
        return adapter

    world.public_factory = failing  # type: ignore[method-assign]
    with capture_logs() as logs:
        async with _running(world.runtime(_settings("demo"))):
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "свічки після невдалих спроб")
            world.clock.advance(25 * HOUR_MS)
            world.held_sleeps[MARKET_DATA_TICK_MS].set()
            await _until(_rules_read(logs, "demo"), "правила за розкладом")
    failed = [entry for entry in logs if entry["event"] == "startup_instruments_refresh_failed"]
    assert [(entry["mode"], entry["attempt"]) for entry in failed] == [
        ("demo", attempt) for attempt in range(1, INSTRUMENT_REFRESH_ATTEMPTS + 1)
    ]


async def test_scheduled_rules_cover_research_symbols_only_on_mainnet(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Розклад правил Demo/Live стежить і за `RESEARCH_SYMBOLS` (їхні свічки качає процес); Testnet — лише за ботами."""
    await _own_account(world, "demo")
    await _own_account(world, "testnet", symbol="ETH/USDT:USDT")
    asked: dict[str, tuple[str, ...]] = {}

    async def spy(cache: InstrumentCache) -> None:
        asked[cache._mode] = tuple(cache._symbols)

    monkeypatch.setattr(InstrumentCache, "refresh_if_due", spy)
    settings = _settings("demo", "testnet").model_copy(update={"research_symbols": (RESEARCH,)})
    async with _running(world.runtime(settings)):
        await _until(lambda: len(asked) == 2, "розклад обох режимів")
    assert asked == {"demo": ("BTC/USDT:USDT", RESEARCH), "testnet": ("ETH/USDT:USDT",)}


def _rules_read(logs: Sequence[Mapping[str, Any]], mode: str) -> Callable[[], bool]:
    """Знімок правил режиму записано хоч раз."""
    return lambda: any(entry["event"] == "instruments_refreshed" and entry["mode"] == mode for entry in logs)


def _hang_rules(world: World, hung_mode: ExchangeMode, hung: asyncio.Event, *, from_start: bool = False) -> None:
    """Хост режиму під баном: запит правил не падає, а висить. `from_start` — уже з першого запиту процесу."""

    async def never(*, symbols: Collection[str] | None = None) -> Any:
        hung.set()
        await asyncio.Event().wait()

    if not from_start:
        world.publics[hung_mode].fetch_instruments = never  # type: ignore[method-assign]
        return
    factory = world.public_factory

    def patched(mode: ExchangeMode, lane: PublicRateLimiter) -> PublicAdapter:
        adapter = factory(mode, lane)
        if mode is hung_mode:
            world.publics[hung_mode].fetch_instruments = never  # type: ignore[method-assign]
        return adapter

    world.public_factory = patched  # type: ignore[method-assign]


# Режим, чий хост висить, і режим, який має працювати далі: Testnet останній за порядком обходу, Demo — перший.
_HUNG_MODES = [("testnet", "demo"), ("demo", "live")]


@pytest.mark.parametrize(("stuck", "healthy"), _HUNG_MODES)
async def test_a_mode_hung_at_startup_does_not_hold_candles_and_rules_of_another(
    world: World, stuck: str, healthy: str
) -> None:
    """GEN-359, ТЗ §8.1: хост одного режиму висить уже на старті — правила іншого й свічки mainnet ідуть своїм ходом."""
    await _own_account(world, stuck)
    await _own_account(world, healthy)
    hung = asyncio.Event()
    _hang_rules(world, ExchangeMode(stuck), hung, from_start=True)
    with capture_logs() as logs:
        async with _running(world.runtime(_settings(stuck, healthy))):
            await asyncio.wait_for(hung.wait(), WAIT_S)
            await _until(_rules_read(logs, healthy), "правила здорового режиму")
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "свічки mainnet")
            assert not _rules_read(logs, stuck)()


@pytest.mark.parametrize(("stuck", "healthy"), _HUNG_MODES)
async def test_a_mode_hung_on_the_daily_refresh_does_not_hold_another(world: World, stuck: str, healthy: str) -> None:
    """GEN-359: добове оновлення одного режиму висить — наступне оновлення іншого й наступний прохід свічок ідуть."""
    await _own_account(world, stuck)
    await _own_account(world, healthy)
    hung = asyncio.Event()
    with capture_logs() as logs:
        async with _running(world.runtime(_settings(stuck, healthy))):
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "перший прохід свічок")
            await _until(_rules_read(logs, stuck), "стартові правила режиму, що зависне")
            await _until(_rules_read(logs, healthy), "стартові правила здорового режиму")
            _hang_rules(world, ExchangeMode(stuck), hung)
            world.clock.advance(25 * HOUR_MS)
            world.held_sleeps[MARKET_DATA_TICK_MS].set()
            await asyncio.wait_for(hung.wait(), WAIT_S)
            source = world.publics[ExchangeMode(healthy)]
            for _day in range(2):
                reads = len(source.calls_to("fetch_instruments"))
                passes = _events(logs, "market_data_synced")
                world.clock.advance(25 * HOUR_MS)
                await _until(lambda n=reads: len(source.calls_to("fetch_instruments")) > n, "добові правила")  # type: ignore[misc]
                await _until(lambda n=passes: _events(logs, "market_data_synced") > n, "прохід свічок")  # type: ignore[misc]


async def test_a_dead_daily_rules_task_of_one_mode_is_reported_and_others_go_on(world: World) -> None:
    """GEN-359: смерть задачі правил одного режиму — CRITICAL з режимом і причина liveness; інші задачі живі."""
    await _own_account(world, "demo")
    await _own_account(world, "testnet")
    runtime = world.runtime(_settings("demo", "testnet"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(_rules_read(logs, "testnet"), "стартові правила Testnet")
            assert "task_down:instruments" not in runtime.liveness_problems()
            runtime._process_tasks["instruments:testnet"].cancel()
            await _until(lambda: _events(logs, "runtime_task_died") == 1, "смерть задачі в лозі")
            assert "task_down:instruments" in runtime.liveness_problems()
            assert not runtime._process_tasks["instruments:demo"].done()
            assert not runtime._process_tasks["market_data"].done()
    [died] = [entry for entry in logs if entry["event"] == "runtime_task_died"]
    assert (died["task"], died["log_level"]) == ("instruments:testnet", "critical")
    assert "входи акаунта заблоковано" not in died["hint"], "задача процесу входів не блокує"


async def test_candles_wait_for_mainnet_rules_but_not_for_a_dead_task(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GEN-359: свічки чекають перших правил саме mainnet (правил Testnet мало), але не мертвої задачі: інакше ряд
    мовчки перестав би рости. Без очікування задача свічок спитала б символи ще до першого запиту правил."""
    await _own_account(world, "demo")
    await _own_account(world, "testnet")
    hung = asyncio.Event()
    _hang_rules(world, ExchangeMode.DEMO, hung, from_start=True)
    passes: list[None] = []
    real = TradingRuntime._market_symbols

    async def counted(runtime: TradingRuntime) -> tuple[str, ...]:
        passes.append(None)
        return await real(runtime)

    monkeypatch.setattr(TradingRuntime, "_market_symbols", counted)
    runtime = world.runtime(_settings("demo", "testnet"))
    with capture_logs() as logs:
        async with _running(runtime):
            await asyncio.wait_for(hung.wait(), WAIT_S)
            await _until(_rules_read(logs, "testnet"), "правила Testnet")
            # Задача Testnet дійшла до паузи між проходами: подію, якби її ставив будь-який режим, уже поставлено.
            await _until(lambda: MARKET_DATA_TICK_MS in world.sleeps, "пауза задачі Testnet")
            await asyncio.sleep(0.05)
            assert passes == [], "свічки — після перших правил mainnet"
            runtime._process_tasks["instruments:demo"].cancel()
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "свічки без задачі правил")
    assert _events(logs, "runtime_task_died") == 1


@pytest.mark.parametrize("stage", ["startup", "scheduled"])
async def test_shutdown_ends_when_the_connection_of_a_hung_read_is_lost(world: World, stage: str) -> None:
    """GEN-359: з'єднання, що тримає advisory lock, обірвано, поки біржа мовчить. Зняття lock кидає помилку драйвера
    замість `CancelledError`; зупинка однаково завершується і не будить власника."""
    await _own_account(world, "demo")
    hung = asyncio.Event()
    if stage == "startup":
        _hang_rules(world, ExchangeMode.DEMO, hung, from_start=True)
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        task = asyncio.create_task(runtime.run())
        await asyncio.wait_for(runtime.wait_assembled(), WAIT_S)
        if stage == "scheduled":
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "перший прохід")
            _hang_rules(world, ExchangeMode.DEMO, hung)
            world.clock.advance(25 * HOUR_MS)
        world.held_sleeps[MARKET_DATA_TICK_MS].set()
        await asyncio.wait_for(hung.wait(), WAIT_S)
        async with world.engine.connect() as conn:
            killed = await conn.scalar(
                text(
                    "SELECT count(pg_terminate_backend(pid)) FROM pg_locks WHERE locktype = 'advisory' "
                    "AND classid = :namespace "
                    "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
                ),
                {"namespace": INSTRUMENT_LOCK_NAMESPACE},
            )
        assert killed == 1
        await _stops(runtime, task)
    assert _events(logs, "runtime_task_died") == 0, "звичайна зупинка — не тривога власнику"


async def test_shutdown_ends_when_an_interrupted_candle_pass_cannot_clean_up(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GEN-359: те саме посеред проходу свічок (`market_data`)."""
    await _own_account(world, "demo")
    hung = asyncio.Event()

    async def broken_cleanup(_sync: MarketDataSync) -> None:
        first = not hung.is_set()
        hung.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if first:  # лише перше скасування: інакше на зламаному коді задачу не добити й прогін тестів висів би
                raise ConnectionError("db is gone") from None
            raise

    monkeypatch.setattr(MarketDataSync, "run_if_due", broken_cleanup)
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        task = asyncio.create_task(runtime.run())
        await asyncio.wait_for(runtime.wait_assembled(), WAIT_S)
        await asyncio.wait_for(hung.wait(), WAIT_S)
        world.held_sleeps[MARKET_DATA_TICK_MS].set()
        await _stops(runtime, task)
    assert _events(logs, "runtime_task_died") == 0


async def test_shutdown_ends_when_the_interrupted_key_check_cannot_close_its_source(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GEN-359: зупинка застала перевірку ключа, а закриття адаптера впало й підмінило скасування. `CHECK_FAILED`
    такого раунду — не привід для паузи й нового запиту до біржі: процес зупиняється."""
    account, _bot = await _own_account(world, "demo")
    hung = asyncio.Event()

    @asynccontextmanager
    async def broken_close(_id: uuid.UUID, _mode: ExchangeMode, _keys: BybitCredentials) -> AsyncIterator[Any]:
        world.key_calls.append(_id)

        class _Source:
            async def fetch_api_key_info(self) -> ApiKeyInfo:
                hung.set()
                await asyncio.Event().wait()
                raise AssertionError("недосяжно")

        try:
            yield _Source()
        finally:
            if len(world.key_calls) == 1:
                raise ConnectionError("session close failed")

    monkeypatch.setattr(world, "key_sources", broken_close)
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        task = asyncio.create_task(runtime.run())
        await asyncio.wait_for(runtime.wait_assembled(), WAIT_S)
        await asyncio.wait_for(hung.wait(), WAIT_S)
        await _stops(runtime, task)
    assert world.key_calls == [account], "нової перевірки після початку зупинки немає"
    assert _events(logs, "runtime_task_died") == 0
    assert _events(logs, "key_check_retry_scheduled") == 0


@pytest.mark.parametrize("place", ["key_check", "bots"])
async def test_shutdown_ends_when_the_database_error_replaces_the_cancellation(
    world: World, monkeypatch: pytest.MonkeyPatch, place: str
) -> None:
    """GEN-359: перевірка ключа й пошук ботів — ті самі правила зупинки, що в задач правил і свічок."""
    await _own_account(world, "demo")
    hung = asyncio.Event()

    async def broken_cleanup(*_args: Any, **_kwargs: Any) -> Any:
        first = not hung.is_set()
        hung.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if first:  # лише перше скасування: інакше на зламаному коді задачу не добити
                raise ConnectionError("db is gone") from None
            raise

    if place == "key_check":
        monkeypatch.setattr("app.trading.runtime.run_startup_key_checks", broken_cleanup)
    else:
        monkeypatch.setattr(TradingRuntime, "_active_bots", broken_cleanup)
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        task = asyncio.create_task(runtime.run())
        await asyncio.wait_for(runtime.wait_assembled(), WAIT_S)
        await asyncio.wait_for(hung.wait(), WAIT_S)
        world.held_sleeps[BOT_SCAN_MS].set()
        await _stops(runtime, task)
    assert _events(logs, "runtime_task_died") == 0
    assert _events(logs, "startup_key_check_failed") == 0
    assert _events(logs, "bot_scan_failed") == 0


@pytest.mark.parametrize("place", ["key_check", "bots"])
async def test_a_database_error_outside_shutdown_is_retried(
    world: World, monkeypatch: pytest.MonkeyPatch, place: str
) -> None:
    """Поза зупинкою збій БД у перевірці ключа чи пошуку ботів — error і повтор, а не смерть задачі."""
    _account, bot = await _own_account(world, "demo")
    failures = [ConnectionError("db is gone")]
    real_check, real_bots = run_startup_key_checks, TradingRuntime._active_bots

    async def check(*args: Any, **kwargs: Any) -> Any:
        if failures:
            raise failures.pop()
        return await real_check(*args, **kwargs)

    async def bots(runtime: TradingRuntime, account_id: uuid.UUID) -> list[uuid.UUID]:
        if failures:
            raise failures.pop()
        return await real_bots(runtime, account_id)

    if place == "key_check":
        monkeypatch.setattr("app.trading.runtime.run_startup_key_checks", check)
    else:
        monkeypatch.setattr(TradingRuntime, "_active_bots", bots)
    failed = {"key_check": "startup_key_check_failed", "bots": "bot_scan_failed"}[place]
    world.held_sleeps[BOT_SCAN_MS].set()
    with capture_logs() as logs:
        async with _running(world.runtime(_settings("demo"))):
            await _until(lambda: _events(logs, "startup_key_check_done") == 1, "ключ перевірено")
            await _until(lambda: [context.bot_id for context in world.bot_contexts] == [bot], "задачу бота запущено")
    assert _events(logs, failed) == 1
    assert _events(logs, "runtime_task_died") == 0


async def _stops(runtime: TradingRuntime, task: asyncio.Task[None]) -> None:
    """Скасування завершує `run()`. Якщо ні — задачі добиваються, щоб збій одного тесту не ламав наступні."""
    task.cancel()
    done, _pending = await asyncio.wait([task], timeout=WAIT_S)
    alive = [name for name, item in runtime._process_tasks.items() if not item.done()]
    if not done:
        for item in runtime._process_tasks.values():
            item.cancel()
        await asyncio.wait([task], timeout=WAIT_S)
    assert done == {task}, f"зупинка зависла: {alive}"


async def _rejected_order(world: World, account: uuid.UUID, bot: uuid.UUID, *, mode: str = "demo") -> None:
    """Вихід, який біржа відхилила через правила `SYMBOL` зараз."""
    async with world.engine.begin() as conn:
        order_id = await make_order(
            conn, account, mode, bot, origin="BOT", reduce_only=True, state="REJECTED", reject_code="10001"
        )
        await conn.execute(
            insert(OrderEvent).values(
                order_id=order_id,
                from_state="SUBMITTING",
                to_state="REJECTED",
                source="REST",
                ts_ms=world.clock.now_ms(),
            )
        )


async def test_rules_are_read_again_after_a_rejection_with_a_growing_pause(world: World) -> None:
    """T3.14: відмова біржі перечитує правила одразу; збій — пауза, що росте; успіх — не частіше мінімуму."""
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    tick = world.held_sleeps[INSTRUMENT_REJECTION_TICK_MS]

    def reads() -> int:
        return len(world.publics[ExchangeMode.DEMO].calls_to("fetch_instruments"))

    async def ticks(count: int = 3) -> None:
        """Дочекатися кількох проходів задачі (паузу відпущено, годинник стоїть)."""
        seen = world.sleeps.count(INSTRUMENT_REJECTION_TICK_MS)
        await _until(lambda: world.sleeps.count(INSTRUMENT_REJECTION_TICK_MS) >= seen + count, "проходи задачі")

    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "стартовий знімок і перший прохід")
            tick.set()
            await ticks()
            started = reads()
            world.clock.advance(1_000)
            world.publics[ExchangeMode.DEMO].fail_next("fetch_instruments", Fault.unavailable(), times=2)
            await _rejected_order(world, account, bot)

            await _until(lambda: _events(logs, "instrument_rejection_refresh_failed") == 1, "перший збій")
            await ticks()
            assert reads() == started + 1  # пауза триває: годинник стоїть
            world.clock.advance(INSTRUMENT_REJECTION_RETRY_BASE_MS)
            await _until(lambda: _events(logs, "instrument_rejection_refresh_failed") == 2, "другий збій")
            pauses = [e["retry_in_ms"] for e in logs if e["event"] == "instrument_rejection_refresh_failed"]
            assert pauses[1] > pauses[0]

            world.clock.advance(2 * INSTRUMENT_REJECTION_RETRY_BASE_MS)
            await _until(lambda: reads() == started + 3, "правила перечитано")
            await ticks()
            # Нова відмова одразу після знімка чекає мінімального інтервалу.
            await _rejected_order(world, account, bot)
            await ticks()
            assert reads() == started + 3
            world.clock.advance(INSTRUMENT_REJECTION_MIN_INTERVAL_MS)
            await _until(lambda: reads() == started + 4, "знімок після інтервалу")
            await ticks()
            assert reads() == started + 4
            assert not runtime._process_tasks["instrument_rejections:demo"].done()
    assert _events(logs, "runtime_task_died") == 0


async def test_a_hung_read_of_one_mode_does_not_hold_the_rules_of_another(world: World) -> None:
    """Рев'ю T3.14: хост Testnet під баном тримає запит без кінця — правила Demo перечитуються як завжди (ТЗ §8.1),
    а зупинка процесу посеред такого читання не зависає і звільняє advisory lock."""
    demo, demo_bot = await _own_account(world, "demo")
    testnet, testnet_bot = await _own_account(world, "testnet")
    runtime = world.runtime(_settings("demo", "testnet"))
    hung = asyncio.Event()

    async def never(*, symbols: Collection[str] | None = None) -> Any:
        hung.set()
        await asyncio.Event().wait()

    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: _events(logs, "market_data_synced") >= 1, "стартовий знімок і перший прохід")
            await _until(_rules_read(logs, "testnet"), "стартові правила Testnet")
            world.clock.advance(1_000)
            world.publics[ExchangeMode.TESTNET].fetch_instruments = never  # type: ignore[method-assign]
            await _rejected_order(world, testnet, testnet_bot, mode="testnet")
            world.held_sleeps[INSTRUMENT_REJECTION_TICK_MS].set()
            await asyncio.wait_for(hung.wait(), WAIT_S)
            started = len(world.publics[ExchangeMode.DEMO].calls_to("fetch_instruments"))
            await _rejected_order(world, demo, demo_bot)
            await _until(
                lambda: len(world.publics[ExchangeMode.DEMO].calls_to("fetch_instruments")) == started + 1,
                "правила Demo перечитано, поки Testnet висить",
            )
    async with world.engine.connect() as conn:
        held = await conn.scalar(
            text(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = :namespace "
                "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
            ),
            {"namespace": INSTRUMENT_LOCK_NAMESPACE},
        )
    assert held == 0


async def test_a_dead_rules_task_of_one_mode_is_reported_and_others_go_on(world: World) -> None:
    """Рев'ю T3.14: скасування циклу одного режиму не зникає мовчки, а циклу іншого режиму не зупиняє."""
    await _own_account(world, "demo")
    await _own_account(world, "testnet")
    runtime = world.runtime(_settings("demo", "testnet"))
    with capture_logs() as logs:
        async with _running(runtime):
            runtime._process_tasks["instrument_rejections:testnet"].cancel()
            await _until(lambda: _events(logs, "runtime_task_died") == 1, "смерть задачі в лозі")
            assert "task_down:instrument_rejections" in runtime.liveness_problems()
            assert not runtime._process_tasks["instrument_rejections:demo"].done()
    [died] = [entry for entry in logs if entry["event"] == "runtime_task_died"]
    assert (died["task"], died["log_level"]) == ("instrument_rejections:testnet", "critical")


async def test_shutdown_ends_when_the_interrupted_read_cannot_clean_up(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю T3.14: БД зникла, поки читання висить, — прибирання підміняє скасування винятком, зупинка не зависає."""
    await _own_account(world, "demo")
    hung = asyncio.Event()

    async def broken_cleanup(_cache: InstrumentCache) -> None:
        hung.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise ConnectionError("db is gone") from None

    monkeypatch.setattr(InstrumentCache, "refresh_after_rejection", broken_cleanup)
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        task = asyncio.create_task(runtime.run())
        await asyncio.wait_for(runtime.wait_assembled(), WAIT_S)
        await asyncio.wait_for(hung.wait(), WAIT_S)
        world.held_sleeps[INSTRUMENT_REJECTION_TICK_MS].set()
        task.cancel()
        done, _pending = await asyncio.wait([task], timeout=WAIT_S)
    assert done == {task}
    assert _events(logs, "runtime_task_died") == 0, "звичайна зупинка — не тривога власнику"


# --- задачі акаунта ---


async def _both_running(world: World, runtime: TradingRuntime, pairs: Sequence[tuple[uuid.UUID, uuid.UUID]]) -> None:
    for account_id, bot_id in pairs:
        await _until(_confirmed(runtime, account_id), "звірку підтверджено")
        await _until(_status_is(world, bot_id, "RUNNING"), "бот вийшов зі STARTING")


def _status_is(world: World, bot_id: uuid.UUID, status: str) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        return (await world.status(bot_id))[0] == status

    return check


def _held(runtime: TradingRuntime, account_id: uuid.UUID) -> Callable[[], bool]:
    return lambda: bool(runtime.accounts[account_id].stream.entries_held)


@pytest.mark.parametrize("name", ["reconcile", "stream", "time_stop"])
async def test_dead_account_task_blocks_that_account_and_is_restarted(world: World, name: str) -> None:
    """Смерть задачі акаунта (b2 §4 «Ізоляція»): CRITICAL, знімний блок входів лише цього акаунта, боти →
    `RECONCILING`, перезапуск з backoff; входи відкриває нова підтверджена звірка. Захист і інший акаунт — далі."""
    demo, demo_bot = await _own_account(world, "demo")
    testnet, testnet_bot = await _own_account(world, "testnet")
    runtime = world.runtime(_settings("demo", "testnet"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(demo, demo_bot), (testnet, testnet_bot)])
            dead = runtime.accounts[demo]
            first = dead.tasks[name]
            emergency_task = dead.emergency._task
            first.cancel()
            await _until(lambda: not dead.stream.entries_confirmed, "входи акаунта заблоковано")
            await _until(lambda: dead.tasks[name] is not first, "задачу перезапущено")
            assert not dead.tasks[name].done()
            await _until(lambda: not dead.stream.entries_held, "знімний блок знято після перезапуску")
            await _until(_confirmed(runtime, demo), "нова звірка підтвердила покоління")
            await _until(_status_is(world, demo_bot, "RUNNING"), "бот знову RUNNING після звірки")
            alive = runtime.accounts[testnet]
            assert alive.stream.entries_confirmed is True
            assert not alive.tasks["reconcile"].done()
            # Захист акаунта з мертвою задачею весь час працював.
            assert dead.emergency._task is emergency_task
            assert emergency_task is not None
            assert not emergency_task.done()
    died = [entry for entry in logs if entry["event"] == "runtime_task_died"]
    assert [(entry["task"], entry["account_id"], entry["log_level"]) for entry in died] == [
        (name, str(demo), "critical")
    ]
    # Між смертю і звіркою після зняття боти мертвого акаунта були `RECONCILING` (тригер), інший акаунт — ні.
    changed = [
        (entry["bot_id"], entry["status"], entry["reason"])
        for entry in logs
        if entry["event"] == "bot_status_changed" and entry["reason"].startswith(("task_died", "entries_released"))
    ]
    assert (str(demo_bot), "RECONCILING", f"task_died:{name}") in changed
    assert all(bot_id == str(demo_bot) for bot_id, _status, _reason in changed)
    scheduled = [entry for entry in logs if entry["event"] == "runtime_task_restart_scheduled"]
    assert [(entry["task"], entry["delay_ms"]) for entry in scheduled] == [(name, TASK_RESTART_BASE_MS)]
    assert _events(logs, "runtime_task_restarted") == 1


async def test_a_restarted_reconcile_task_goes_straight_to_the_periodic(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
            account_runtime = runtime.accounts[account]
            # Бот стає `RUNNING` ще всередині стартової звірки: смерть до її кінця законно повторила б стартову.
            await _until(lambda: account_runtime.startup_settled, "стартову позначено пройденою")
            first = account_runtime.tasks["reconcile"]
            first.cancel()
            await _until(lambda: account_runtime.tasks["reconcile"] is not first, "задачу звірок перезапущено")
            await _until(_confirmed(runtime, account), "періодична підтвердила звірку")
    # Стартова не повторюється: покоління після зняття блоку підтверджує періодична.
    assert _events(logs, "startup_reconcile_started") == 1
    assert _events(logs, "periodic_reconcile_started") >= 1


async def test_released_hold_does_not_open_entries_without_a_confirmed_reconcile(world: World) -> None:
    """Перезапуск задачі знімає блок, але звірка, що падає, входів не відкриває (b2 §4: знятий блок після
    перезапуску задачі акаунта не відкриває входи без підтвердженої звірки)."""
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:

        def failed_after_release() -> bool:
            # Прохід, що почався після зняття блоку з підключеним потоком, упав: входи тримає саме непідтверджена
            # звірка. Числа невдач замало: тригери зливаються в один прохід, а падіння до зняття нічого не доводять.
            released = started = False
            for entry in logs:
                released = released or entry["event"] == "entries_released"
                if released and entry["event"] == "periodic_reconcile_started" and entry["stream_connected"]:
                    started = True
                elif started and entry["event"] == "periodic_reconcile_failed":
                    return True
            return False

        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
            dead = runtime.accounts[account]
            exchange = world.exchanges[account]
            exchange.fail_next("fetch_open_orders", Fault.unavailable(), times=1_000)
            first = dead.tasks["stream"]
            first.cancel()
            await _until(lambda: _events(logs, "runtime_task_restarted") == 1, "задачу перезапущено")
            await _until(lambda: not dead.stream.entries_held, "блок знято")
            await _until(failed_after_release, "звірка після зняття впала")
            # Впалий прохід сам скасовує підтвердження новим тригером, тож `entries_confirmed` нижче залежить від миті
            # читання. Підтверджене покоління лише росте: покоління зняття не мало бути підтверджене взагалі.
            (released_generation,) = [
                entry["generation"]
                for entry in logs
                if entry["event"] == "reconcile_triggered" and entry["reason"].startswith("entries_released:")
            ]
            assert dead.stream.confirmed_generation < released_generation
            assert not dead.stream.entries_confirmed
            assert (await world.status(bot))[0] == "RECONCILING"


async def test_repeated_deaths_back_off(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
            dead = runtime.accounts[account]
            for count in (1, 2, 3):
                current = dead.tasks["stream"]
                current.cancel()

                def replaced(c: asyncio.Task[None] = current) -> bool:
                    return dead.tasks["stream"] is not c

                def recorded(n: int = count) -> bool:
                    return _events(logs, "runtime_task_restarted") == n

                await _until(replaced, "задачу перезапущено")
                await _until(recorded, "перезапуск записано")
    scheduled = [entry["delay_ms"] for entry in logs if entry["event"] == "runtime_task_restart_scheduled"]
    assert scheduled == [TASK_RESTART_BASE_MS, 2 * TASK_RESTART_BASE_MS, 4 * TASK_RESTART_BASE_MS]


async def test_dead_emergency_stop_task_blocks_entries_and_is_restarted(world: World) -> None:
    """Мертва задача Emergency Stop не лишає входи відкритими (`HALTED` будив би мертву задачу): блок лише цього
    акаунта, перезапуск `start()` з backoff, входи — після нової підтвердженої звірки."""
    demo, demo_bot = await _own_account(world, "demo")
    testnet, testnet_bot = await _own_account(world, "testnet")
    runtime = world.runtime(_settings("demo", "testnet"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(demo, demo_bot), (testnet, testnet_bot)])
            dead = runtime.accounts[demo]
            first = dead.emergency._task
            assert first is not None
            first.cancel()
            await _until(lambda: not dead.stream.entries_confirmed, "входи акаунта заблоковано")
            await _until(lambda: dead.emergency._task not in (None, first), "задачу Emergency Stop перезапущено")
            await _until(lambda: not dead.stream.entries_held, "блок знято")
            await _until(_confirmed(runtime, demo), "нова звірка")
            await _until(_status_is(world, demo_bot, "RUNNING"), "бот знову RUNNING")
            assert runtime.accounts[testnet].stream.entries_confirmed is True
    died = [(entry["task"], entry["account_id"]) for entry in logs if entry["event"] == "runtime_task_died"]
    assert died == [("emergency", str(demo))]
    assert _events(logs, "emergency_stop_task_died") == 1


async def test_dead_protection_worker_blocks_entries_and_is_restarted(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
            dead = runtime.accounts[account]
            dead.protection.check_symbol("BTCUSDT", reason="test")
            worker = dead.protection._symbols["BTCUSDT"].task
            assert worker is not None
            worker.cancel()
            await _until(_held(runtime, account), "входи акаунта заблоковано")
            assert not dead.stream.entries_confirmed
            await _until(lambda: not dead.stream.entries_held, "блок знято після перезапуску")
            await _until(_confirmed(runtime, account), "нова звірка")
            state = dead.protection._symbols["BTCUSDT"]
            assert state.task is not worker
    died = [(entry["task"], entry["account_id"]) for entry in logs if entry["event"] == "runtime_task_died"]
    assert died == [("protection:BTCUSDT", str(account))]
    assert _events(logs, "protection_worker_died") == 1


async def test_a_backoff_ending_during_shutdown_does_not_restart_the_task(world: World) -> None:
    """Рев'ю T5.1 3/3 (1): пауза нагляду закінчилась, коли зупинка вже почалась — задачу не перезапускати, блок не
    знімати, статуси не писати."""
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))

    def shutting_down(ms: int) -> None:
        # Зупинка почалась посеред паузи саме нагляду потоку. Тривалості замало: `guard_clock` щосекунди спить ті самі
        # 1000 мс і міг увімкнути зупинку між блоком входів і пробудженням нагляду — смерть тоді не записана (T0.15).
        if asyncio.current_task() is runtime.accounts[account].supervisors["stream"]:
            assert ms == TASK_RESTART_BASE_MS
            runtime._stopping = True

    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
            dead = runtime.accounts[account]
            first = dead.tasks["stream"]
            world.on_sleep = shutting_down
            first.cancel()
            await _until(lambda: dead.supervisors["stream"].done(), "нагляд вийшов без перезапуску")
            assert dead.tasks["stream"] is first
            assert dead.stream.entries_held == frozenset({"task_died:stream"})
    assert _events(logs, "runtime_task_restarted") == 0
    assert _events(logs, "entries_released") == 0
    assert [entry["task"] for entry in logs if entry["event"] == "runtime_task_died"] == ["stream"]


async def test_a_component_restart_pending_at_shutdown_is_cancelled(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
            # Після старту: повтор стартової звірки спить стільки ж і завис би тут назавжди.
            gate = world.held_sleeps[TASK_RESTART_BASE_MS] = asyncio.Event()
            dead = runtime.accounts[account]
            first = dead.emergency._task
            assert first is not None
            first.cancel()
            await _until(lambda: "emergency" in dead.restarts, "перезапуск чекає паузи")
            pending = dead.restarts["emergency"]
        assert pending.cancelled()
    gate.set()
    assert _events(logs, "runtime_task_restarted") == 0
    assert [entry["task"] for entry in logs if entry["event"] == "runtime_task_died"] == ["emergency"]


async def test_a_repeated_component_death_keeps_the_hold_and_grows_the_backoff(world: World) -> None:
    """Повторна смерть, поки перезапуск чекає: старий перезапуск скасовано, блок не знято, пауза довша."""
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
            # Після старту: повтор стартової звірки спить стільки ж і завис би тут назавжди.
            gate = world.held_sleeps[TASK_RESTART_BASE_MS] = asyncio.Event()
            dead = runtime.accounts[account]
            dead.protection.check_symbol("BTCUSDT", reason="test")
            state = dead.protection._symbols["BTCUSDT"]
            worker = state.task
            assert worker is not None
            worker.cancel()
            await _until(lambda: "protection:BTCUSDT" in dead.restarts, "перший перезапуск чекає паузи")
            first_restart = dead.restarts["protection:BTCUSDT"]
            # PPM сам відновив воркер (`_retry`); він знову помирає, поки нагляд чекає.
            await _until(lambda: state.task is not None and state.task is not worker, "PPM відновив воркер")
            second = state.task
            assert second is not None
            second.cancel()
            await _until(lambda: first_restart.done(), "перший перезапуск скасовано")
            assert first_restart.cancelled()
            assert dead.stream.entries_held == frozenset({"task_died:protection:BTCUSDT"})
            assert not dead.stream.entries_confirmed
            await _until(lambda: not dead.stream.entries_held, "другий перезапуск зняв блок")
            await _until(_confirmed(runtime, account), "нова звірка")
            gate.set()
    # Перша пауза могла скасуватися ще до запису (повторна смерть посеред тригера); друга — довша.
    scheduled = [
        (entry["deaths"], entry["delay_ms"]) for entry in logs if entry["event"] == "runtime_task_restart_scheduled"
    ]
    assert scheduled[-1] == (2, 2 * TASK_RESTART_BASE_MS)
    assert _events(logs, "runtime_task_restarted") == 1


async def test_a_reconcile_task_dying_before_the_startup_settles_restarts_the_startup(world: World) -> None:
    account, bot = await _own_account(world, "demo")

    def failing(exchange: _Exchange) -> None:
        exchange.fail_next("fetch_open_orders", Fault.unavailable(), times=1_000)

    world.prepare[account] = failing
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:

        def failed_on_exchange() -> bool:
            # Повтор через ще не підключений потік (`STREAM_NOT_CONNECTED`) не рахується: та спроба й не починалась.
            return any(
                entry["event"] == "startup_reconcile_retry_scheduled" and entry["failure"] == "EXPECTED"
                for entry in logs
            )

        async with _running(runtime):
            await _until(failed_on_exchange, "стартова почалась, впала й повторюється")
            account_runtime = runtime.accounts[account]
            assert account_runtime.startup_settled is False
            first = account_runtime.tasks["reconcile"]
            first.cancel()
            await _until(lambda: account_runtime.tasks["reconcile"] is not first, "задачу звірок перезапущено")
            world.exchanges[account].clear_faults()
            await _until(_status_is(world, bot, "RUNNING"), "стартова пройшла після перезапуску")
            # Бот стає `RUNNING` ще всередині стартової звірки, а `startup_settled` — після її повернення (T0.15).
            await _until(lambda: account_runtime.startup_settled, "стартову позначено пройденою")
            await _until(lambda: _events(logs, "periodic_reconcile_started") >= 1, "далі — періодична")
    events = [entry["event"] for entry in logs]
    starts = [event for event in events if event.endswith("reconcile_started")]
    # Після перезапуску — знову стартова (кроки 3–8 ще не пройдено), періодична — лише після неї.
    assert "startup_reconcile_started" in events[events.index("runtime_task_restarted") :]
    assert starts.count("startup_reconcile_started") >= 2
    assert starts.index("periodic_reconcile_started") > len(starts) - 1 - starts[::-1].index(
        "startup_reconcile_started"
    )


async def test_stopping_the_runtime_is_not_a_task_death(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _both_running(world, runtime, [(account, bot)])
    assert _events(logs, "runtime_task_died") == 0
    assert _events(logs, "emergency_stop_task_died") == 0
    assert _events(logs, "protection_worker_died") == 0
    assert (await world.status(bot))[0] == "RUNNING"


async def test_runtime_runs_once(world: World) -> None:
    runtime = world.runtime(_settings("demo"))
    async with _running(runtime):
        with pytest.raises(RuntimeError, match="уже викликали"):
            await runtime.run()


async def test_assembly_failure_of_one_account_does_not_stop_the_others(world: World) -> None:
    broken, broken_bot = await _own_account(world, "demo")
    healthy, healthy_bot = await _own_account(world, "testnet")
    world.broken.add(broken)
    runtime = world.runtime(_settings("demo", "testnet"))
    with capture_logs() as logs:
        async with _running(runtime):

            async def healthy_running() -> bool:
                return (await world.status(healthy_bot))[0] == "RUNNING"

            await _until(healthy_running, "бот здорового акаунта вийшов зі STARTING")
            assert runtime.assembled == frozenset({healthy})
            assert await world.status(broken_bot) == ("STARTING", [])
    failed = [entry for entry in logs if entry["event"] == "account_assembly_failed"]
    assert [(entry["account_id"], entry["log_level"]) for entry in failed] == [(str(broken), "critical")]


async def test_hanging_key_check_of_one_account_does_not_hold_another(world: World) -> None:
    """Перевірка ключа — окремо на акаунт: зависла черга Testnet не тримає Demo у `STARTING`."""
    _demo, demo_bot = await _own_account(world, "demo")
    testnet, testnet_bot = await _own_account(world, "testnet")
    world.key_plans[testnet] = ["hang"]
    runtime = world.runtime(_settings("demo", "testnet"))
    async with _running(runtime):

        async def demo_running() -> bool:
            return (await world.status(demo_bot))[0] == "RUNNING"

        await _until(demo_running, "Demo вийшов зі STARTING, поки ключ Testnet перевіряється")
        assert await world.status(testnet_bot) == ("STARTING", [])
        assert testnet in world.key_calls


async def test_blocked_entries_hand_the_account_to_the_periodic_reconcile(world: World) -> None:
    """Без `risk_config` монітор блокує входи: стартова звірка доходить до кінця без підтвердження. Повторювати її
    безглуздо — далі веде періодична (крок 2а, time-stop, розв'язання), боти лишаються `STARTING`."""
    account, bot = await _own_account(world, "demo", risk_config=False)
    world.key_check_after_stream = True
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: _events(logs, "periodic_reconcile_started") >= 1, "періодична звірка стартувала")
            report = runtime.accounts[account].startup_report
            assert report is not None
            assert report.ok is True
            assert report.confirmed is False
            assert await world.status(bot) == ("STARTING", [])
    assert _events(logs, "startup_reconcile_started") == 1
    assert _events(logs, "startup_reconcile_retry_scheduled") == 0


async def test_expected_reconcile_failure_is_retried(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    world.prepare[account] = lambda exchange: setattr(exchange, "open_orders_error", ExchangeUnavailable("5xx"))
    world.key_check_after_stream = True
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):

            async def running() -> bool:
                return (await world.status(bot))[0] == "RUNNING"

            await _until(running, "бот вийшов зі STARTING після повтору стартової звірки")
    retries = [entry for entry in logs if entry["event"] == "startup_reconcile_retry_scheduled"]
    assert [(entry["failure"], entry["delay_ms"]) for entry in retries] == [("EXPECTED", RECONCILE_RETRY_BASE_MS)]


async def test_unexpected_reconcile_failure_is_not_retried_and_the_periodic_runs(world: World) -> None:
    account, bot = await _own_account(world, "demo")
    world.prepare[account] = lambda exchange: setattr(exchange, "open_orders_error", RuntimeError("bug"))
    world.key_check_after_stream = True
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: _events(logs, "periodic_reconcile_started") >= 1, "періодична звірка стартувала")
            assert (await world.status(bot))[0] == "ERROR"
    assert _events(logs, "startup_reconcile_started") == 1
    assert _events(logs, "startup_reconcile_retry_scheduled") == 0


async def test_bot_locks_give_one_lock_per_bot() -> None:
    locks = BotLocks()
    first, second = uuid.uuid4(), uuid.uuid4()
    assert locks.lock(first) is locks.lock(first)
    assert locks.lock(first) is not locks.lock(second)
    with pytest.raises(TypeError):
        locks.lock(str(first))  # type: ignore[arg-type]


async def test_account_config_failure_retries_the_startup_reconcile(world: World) -> None:
    """Крок 1 (конфігурація) — до кроків 3–8: акаунт не йде в періодичну, стартова повторюється."""
    account, bot = await _own_account(world, "demo")
    world.prepare[account] = lambda exchange: setattr(exchange, "config_error", ExchangeUnavailable("probe 5xx"))
    world.key_check_after_stream = True
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):

            async def running() -> bool:
                return (await world.status(bot))[0] == "RUNNING"

            await _until(running, "бот вийшов зі STARTING після повтору стартової звірки")
    retries = [entry for entry in logs if entry["event"] == "startup_reconcile_retry_scheduled"]
    assert [entry["blocked"] for entry in retries] == [StartupBlock.ACCOUNT_CONFIG.value]
    assert _events(logs, "startup_reconcile_started") == 2
    started = [entry["event"] for entry in logs if entry["event"].endswith("reconcile_started")]
    # Періодична — лише після стартової, що дійшла до кінця.
    assert started[:2] == ["startup_reconcile_started", "startup_reconcile_started"]


async def test_long_failing_startup_reconcile_escalates_once(world: World) -> None:
    account, bot = await _own_account(world, "demo")

    def always_failing(exchange: _Exchange) -> None:
        exchange.fail_next("fetch_open_orders", Fault.unavailable(), times=100)

    world.prepare[account] = always_failing
    world.advance_clock = True
    settings = _settings("demo")
    runtime = world.runtime(settings)
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(
                lambda: _events(logs, "startup_reconcile_retry_scheduled") >= 8, "серія невдалих стартових звірок"
            )
            assert (await world.status(bot))[0] == "STARTING"
    escalated = [entry for entry in logs if entry["event"] == "startup_reconcile_escalated"]
    assert len(escalated) == 1
    assert escalated[0]["log_level"] == "critical"
    assert escalated[0]["failing_ms"] >= settings.reconcile_escalation_s * 1_000
    assert _events(logs, "periodic_reconcile_started") == 0


# --- задачі ботів (T5.2 4/5; b2 §4 «Ізоляція», §5) ---


async def test_active_bots_get_one_task_with_their_own_account_objects(world: World) -> None:
    demo, demo_bot = await _own_account(world, "demo", bot_status="STARTING")
    testnet, testnet_bot = await _own_account(world, "testnet", bot_status="PAUSED", pause_reasons=["MANUAL"])
    _stopped_account, stopped_bot = await _own_account(world, "live", bot_status="STOPPED")
    async with world.engine.begin() as conn:
        error_bot = await make_bot(conn, demo, "demo", status="ERROR", symbol="ETH/USDT:USDT")
    runtime = world.runtime(_settings("demo", "testnet", "live"))
    async with _running(runtime):
        await _until(lambda: len(world.bot_contexts) == 2, "задачі обох активних ботів")
        by_bot = {context.bot_id: context for context in world.bot_contexts}
        assert set(by_bot) == {demo_bot, testnet_bot}
        for account_id, bot_id, mode in (
            (demo, demo_bot, ExchangeMode.DEMO),
            (testnet, testnet_bot, ExchangeMode.TESTNET),
        ):
            context = by_bot[bot_id]
            wired = runtime.accounts[account_id]
            assert (context.account_id, context.mode) == (account_id, mode)
            assert context.adapter is wired.adapter
            assert context.gate is wired.gate
            assert context.stream is wired.stream
            assert context.market is cast(object, world.publics[mode])
            assert context.bot_lock is runtime.bot_locks.lock(bot_id)
            assert context.time_stop is wired.time_stop
            assert context.clock is runtime.clock_guard
            assert not wired.bots[bot_id].done()
        # Повторний прохід пошуку не запускає другу задачу живому боту.
        world.held_sleeps[BOT_SCAN_MS].set()
        await _until(lambda: world.sleeps.count(BOT_SCAN_MS) >= 6, "кілька проходів пошуку")
        assert len(world.bot_contexts) == 2
    assert stopped_bot not in by_bot
    assert error_bot not in by_bot


async def test_dead_bot_task_marks_the_bot_error_and_is_not_restarted(world: World) -> None:
    account, bot_id = await _own_account(world, "demo")

    async def crash(_context: BotContext) -> None:
        raise ValueError("model files")

    world.bot_plans[bot_id] = crash
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(_status_is(world, bot_id, "ERROR"), "бот ERROR після смерті задачі")
            world.held_sleeps[BOT_SCAN_MS].set()
            await _until(lambda: world.sleeps.count(BOT_SCAN_MS) >= 4, "кілька проходів пошуку")
            assert len(world.bot_contexts) == 1
            # Захист і звірки акаунта живі; блоку входів акаунта смерть бота не ставить.
            wired = runtime.accounts[account]
            assert not wired.tasks["reconcile"].done()
            assert not wired.stream.entries_held
    died = [entry for entry in logs if entry["event"] == "bot_task_died"]
    assert [(entry["bot_id"], entry["error_type"], entry["log_level"]) for entry in died] == [
        (str(bot_id), "ValueError", "critical")
    ]
    assert _events(logs, "runtime_task_died") == 0


async def test_dead_bot_whose_error_was_not_recorded_is_not_restarted_and_error_is_retried(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Рев'ю T5.2: запис `ERROR` не вдався — бот лишився `RUNNING`, і прохід пошуку перезапустив би мертву задачу.
    _account, bot_id = await _own_account(world, "demo")
    from app.trading.bot_status import mark_error as real_mark_error

    failures = {"left": 1}

    async def flaky_mark_error(session: AsyncSession, bot: uuid.UUID) -> Any:
        if failures["left"] > 0:
            failures["left"] -= 1
            raise RuntimeError("db blip")
        return await real_mark_error(session, bot)

    monkeypatch.setattr("app.trading.runtime.mark_error", flaky_mark_error)

    async def crash(_context: BotContext) -> None:
        raise ValueError("model files")

    world.bot_plans[bot_id] = crash
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: _events(logs, "bot_error_not_recorded") == 1, "запис ERROR не вдався")
            assert (await world.status(bot_id))[0] in ("STARTING", "RUNNING")  # бот активний, задачі немає
            world.held_sleeps[BOT_SCAN_MS].set()
            await _until(_status_is(world, bot_id, "ERROR"), "ERROR записано повторним проходом пошуку")
            await _until(lambda: world.sleeps.count(BOT_SCAN_MS) >= 4, "кілька проходів пошуку")
            assert len(world.bot_contexts) == 1  # мертвій задачі нової не запущено
            assert bot_id not in runtime.accounts[_account].dead_bots  # бот уже не активний — запис знято
    assert _events(logs, "bot_task_died") == 1


async def test_bot_task_that_ends_by_itself_is_not_a_death(world: World) -> None:
    _account, bot_id = await _own_account(world, "demo", bot_status="STARTING")
    finished = asyncio.Event()

    async def stop(_context: BotContext) -> None:
        finished.set()

    world.bot_plans[bot_id] = stop
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await asyncio.wait_for(finished.wait(), WAIT_S)
            await _until(lambda: _events(logs, "bot_task_finished") == 1, "задача бота завершилась")
    assert _events(logs, "bot_task_died") == 0
    assert (await world.status(bot_id))[0] != "ERROR"


async def test_stopping_the_runtime_cancels_bot_tasks_without_marking_errors(world: World) -> None:
    _account, bot_id = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: len(world.bot_contexts) == 1, "задача бота")
            task = runtime.accounts[_account].bots[bot_id]
        assert task.cancelled()
    assert _events(logs, "bot_task_died") == 0
    assert (await world.status(bot_id))[0] != "ERROR"


# --- dead-man's switch: живість торгового процесу (T5.7) ---


async def test_liveness_needs_progress_of_every_account_loop_and_bot(world: World) -> None:
    account, bot_id = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    assert runtime.liveness_problems() == ("runtime_not_assembled",)
    # Паузу звірки й виконавця time-stop тест не тримає: фейковий сон 5 мс, проходи йдуть самі.
    async with _running(runtime):
        await _until(lambda: runtime.liveness_problems() == (), "живий торговий цикл")
        await _until(lambda: bot_id in runtime.accounts[account].bots, "задача бота")
        # Бот ще не повідомив про поступ: після межі старту — завислий.
        world.clock.advance(BOT_START_LIMIT_MS + 1)
        assert f"bot_stalled:{bot_id}" in runtime.liveness_problems()
        context = world.bot_contexts[-1]
        assert context.progress is not None
        context.progress(3_600_000)
        assert f"bot_stalled:{bot_id}" not in runtime.liveness_problems()
    assert runtime.liveness_problems() == ("runtime_not_assembled",)


async def test_port_exposes_the_same_states_the_gate_reads(world: World) -> None:
    """T6.17: «Потребує уваги» читає з пам'яті процесу те саме, що `RiskGate`: PPM, звірку й годинник."""
    account, _ = await _own_account(world, "demo")
    runtime = world.runtime(_settings("demo"))
    assert not runtime.ready
    assert runtime.clock_block_reasons(account) is None
    with pytest.raises(KeyError):
        runtime.protection_degraded(account)
    with pytest.raises(KeyError):
        runtime.reconcile_confirmed(account)
    async with _running(runtime):
        await _until(lambda: runtime.ready and account in runtime.accounts, "зібраний акаунт")
        await _until(lambda: runtime.reconcile_confirmed(account), "підтверджена звірка")
        assembled = runtime.accounts[account]
        assert not runtime.protection_degraded(account)
        assembled.protection._degraded.add("BTC/USDT:USDT")
        assert runtime.protection_degraded(account)
        assembled.protection._degraded.clear()
        assembled.stream.block_entries("test")
        assert not runtime.reconcile_confirmed(account)
        assert runtime.clock_block_reasons(account) is not None
    assert not runtime.ready


async def test_liveness_reports_a_dead_account_task_and_a_missing_account(world: World) -> None:
    account, _ = await _own_account(world, "demo")
    broken, _ = await _own_account(world, "testnet")
    world.broken.add(broken)
    # Пауза перезапуску тримається: померла задача лишається мертвою.
    world.held_sleeps[TASK_RESTART_BASE_MS] = asyncio.Event()
    runtime = world.runtime(_settings("demo", "testnet"))
    async with _running(runtime):
        missing = f"account_not_assembled:{broken}"
        await _until(lambda: runtime.liveness_problems() == (missing,), "живий акаунт і незібраний")
        runtime.accounts[account].tasks["stream"].cancel()
        await _until(lambda: f"task_down:stream:{account}" in runtime.liveness_problems(), "мертва задача")
        # Компонент Б1, що тримає задачі сам (Emergency Stop), чекає перезапуску — теж не живий.
        runtime._emergency_died(account)
        assert f"task_down:emergency:{account}" in runtime.liveness_problems()


# --- dead-man's switch: акаунти, яких процес не збирає (T5.16) ---


async def _accounts_in_db(world: World) -> int:
    async with world.sessions() as session:
        return int((await session.execute(text("SELECT count(*) FROM exchange_accounts"))).scalar_one())


HEARTBEAT_URL = SecretStr("https://hc-ping.com/runtime-test")


def _release(settings: Settings) -> Settings:
    """Налаштування релізного комп'ютера: заданий `HEARTBEAT_URL` (T5.17, ТЗ §6.4)."""
    return settings.model_copy(update={"heartbeat_url": HEARTBEAT_URL})


@asynccontextmanager
async def _isolated_accounts(world: World) -> AsyncIterator[tuple[World, AsyncEngine]]:
    """Власна порожня копія `exchange_accounts` в окремій схемі (`search_path` «схема, public»).

    Спільну БД воркера не спорожнити (FK, append-only тригери), а акаунти попередніх тестів у ній — будь-яких режимів
    (фікстура `world` робить їх лише чужими). Повертає світ, чий процес читає копію, і рушій для вставки рядків у неї.
    """
    schema = f"accounts_{uuid.uuid4().hex[:12]}"
    async with owner_begin(world.engine) as conn:
        await conn.execute(text(f"CREATE SCHEMA {schema}"))
        await conn.execute(
            text(f"CREATE TABLE {schema}.exchange_accounts (LIKE public.exchange_accounts INCLUDING ALL)")
        )
        await conn.execute(text(f"GRANT USAGE ON SCHEMA {schema} TO {APP_DB_ROLE}"))
        await conn.execute(text(f"GRANT SELECT, INSERT, UPDATE ON {schema}.exchange_accounts TO {APP_DB_ROLE}"))
    isolated = create_async_engine(
        world.engine.url, poolclass=pool.NullPool, connect_args={"server_settings": {"search_path": f"{schema},public"}}
    )
    try:
        yield replace(world, sessions=async_sessionmaker(isolated, expire_on_commit=False)), isolated
    finally:
        await isolated.dispose()
        async with owner_begin(world.engine) as conn:
            await conn.execute(text(f"DROP SCHEMA {schema} CASCADE"))


def _no_own_accounts(logs: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
    (entry,) = [entry for entry in logs if entry["event"] == "no_own_accounts"]
    return entry


async def test_only_foreign_accounts_are_an_escalating_reason_with_a_warning(world: World) -> None:
    # T5.16 (б): помилка `HOST_ID` або БД з іншого комп'ютера — не «немає акаунтів» (`no_accounts` — лише порожня
    # таблиця), а ескалююча причина; і одне зведене warning при старті (рішення власника 2026-12-15).
    async with world.engine.begin() as conn:
        foreign = await make_account(conn, "demo", host_id=FOREIGN_HOST)
        await make_bot(conn, foreign, "demo", status="RUNNING")
    total = await _accounts_in_db(world)
    # Релізний комп'ютер (`HEARTBEAT_URL`): warning за будь-яких режимів чужих акаунтів (T5.17). Без нього рівень
    # залежав би від режимів акаунтів попередніх тестів у спільній БД — це перевіряють тести на ізольованій таблиці.
    runtime = world.runtime(_release(_settings("demo")))
    with capture_logs() as logs:
        async with _running(runtime):
            await runtime.wait_assembled()
            assert runtime.liveness_problems() == ("no_own_accounts",)
    warning = _no_own_accounts(logs)
    assert warning["log_level"] == "warning"
    assert warning["host_id"] == HOST
    assert warning["accounts"] == total


async def test_empty_accounts_table_is_the_only_quiet_reason(world: World) -> None:
    # T5.16 (а): `no_accounts` — лише коли в `exchange_accounts` немає жодного рядка, і без warning. Спільну БД воркера
    # не спорожнити (FK, append-only тригери), тож процес читає порожню копію таблиці в окремій схемі (`search_path`).
    async with _isolated_accounts(world) as (isolated, _):
        runtime = isolated.runtime(_release(_settings("demo")))
        with capture_logs() as logs:
            async with _running(runtime):
                await runtime.wait_assembled()
                assert runtime.liveness_problems() == ("no_accounts",)
        assert _events(logs, "no_own_accounts") == 0


async def test_foreign_test_accounts_on_a_development_computer_stay_in_the_log(world: World) -> None:
    # T5.17 (рішення власника 2026-12-15): без `HEARTBEAT_URL` — машина розробки; копія БД іншого комп'ютера лише з
    # Demo/Testnet — запис info, у Telegram нічого. Причина liveness та сама: без `HEARTBEAT_URL` heartbeat не працює.
    async with _isolated_accounts(world) as (isolated, engine):
        async with engine.begin() as conn:
            await make_account(conn, "demo", host_id=FOREIGN_HOST)
            await make_account(conn, "testnet", host_id=FOREIGN_HOST)
        runtime = isolated.runtime(_settings("demo"))
        with capture_logs() as logs:
            async with _running(runtime):
                await runtime.wait_assembled()
                assert runtime.liveness_problems() == ("no_own_accounts",)
    entry = _no_own_accounts(logs)
    assert entry["log_level"] == "info"
    assert (entry["accounts"], entry["non_test_accounts"], entry["release_host"]) == (2, 0, False)
    assert alert_for(entry["log_level"], entry) is None


async def test_foreign_live_account_warns_even_on_a_development_computer(world: World) -> None:
    # T5.17, запобіжник: акаунт з реальними грошима без нагляду мовчки не лишається.
    async with _isolated_accounts(world) as (isolated, engine):
        async with engine.begin() as conn:
            await make_account(conn, "demo", host_id=FOREIGN_HOST)
            await make_account(conn, ExchangeMode.LIVE.value, host_id=FOREIGN_HOST)
        runtime = isolated.runtime(_settings("demo"))
        with capture_logs() as logs:
            async with _running(runtime):
                await runtime.wait_assembled()
                assert runtime.liveness_problems() == ("no_own_accounts",)
    entry = _no_own_accounts(logs)
    assert entry["log_level"] == "warning"
    assert (entry["accounts"], entry["non_test_accounts"], entry["release_host"]) == (2, 1, False)
    assert alert_for(entry["log_level"], entry) is not None


async def test_foreign_test_accounts_on_the_release_computer_warn(world: World) -> None:
    # T5.17: релізний комп'ютер — той, де задано `HEARTBEAT_URL`; там помилка `HOST_ID` чи чужа БД — завжди warning.
    async with _isolated_accounts(world) as (isolated, engine):
        async with engine.begin() as conn:
            await make_account(conn, "demo", host_id=FOREIGN_HOST)
        runtime = isolated.runtime(_release(_settings("demo")))
        with capture_logs() as logs:
            async with _running(runtime):
                await runtime.wait_assembled()
                assert runtime.liveness_problems() == ("no_own_accounts",)
    entry = _no_own_accounts(logs)
    assert entry["log_level"] == "warning"
    assert (entry["accounts"], entry["non_test_accounts"], entry["release_host"]) == (1, 0, True)
    assert alert_for(entry["log_level"], entry) is not None


def _live_without_heartbeat(logs: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    return [entry for entry in logs if entry["event"] == "live_account_without_heartbeat"]


async def test_own_live_account_on_a_development_computer_warns(world: World) -> None:
    # T5.17, рішення власника 2026-12-15: свій Live-акаунт на комп'ютері без `HEARTBEAT_URL` збирається й торгує, але
    # без dead-man's switch — WARNING у Telegram при кожному старті. Торгівлю це не блокує.
    live = ExchangeMode.LIVE.value
    account, _ = await _own_account(world, live, bot_status="STOPPED")
    runtime = world.runtime(_settings(live))
    with capture_logs() as logs:
        async with _running(runtime):
            await runtime.wait_assembled()
            assert account in runtime.assembled
    (entry,) = _live_without_heartbeat(logs)
    assert entry["log_level"] == "warning"
    assert (entry["account_id"], entry["mode"]) == (str(account), live)
    alert = alert_for(entry["log_level"], entry)
    assert alert is not None
    assert str(account) in alert.text


async def test_own_live_account_without_a_key_still_warns_next_to_demo(world: World) -> None:
    # Попередження — для кожного свого Live-акаунта, і до збирання: без ключа акаунт не зібраний (CRITICAL
    # `account_key_not_configured`), але про відсутній dead-man's switch процес однаково нагадує. Свій Demo поруч — ні.
    # Двох своїх Live-акаунтів не буває: свій акаунт має набір `BYBIT_LIVE`, а `env_key_set` унікальний.
    live = ExchangeMode.LIVE.value
    demo, _ = await _own_account(world, "demo", bot_status="STOPPED")
    keyless, _ = await _own_account(world, live, bot_status="STOPPED")
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await runtime.wait_assembled()
            assert runtime.assembled == {demo}
    (entry,) = _live_without_heartbeat(logs)
    assert (entry["log_level"], entry["account_id"]) == ("warning", str(keyless))
    assert any(log["event"] == "account_key_not_configured" and log["account_id"] == str(keyless) for log in logs)


async def test_own_live_account_on_the_release_computer_is_quiet(world: World) -> None:
    # З `HEARTBEAT_URL` dead-man's switch працює — попереджати нема про що.
    live = ExchangeMode.LIVE.value
    await _own_account(world, live, bot_status="STOPPED")
    runtime = world.runtime(_release(_settings(live)))
    with capture_logs() as logs:
        async with _running(runtime):
            await runtime.wait_assembled()
    assert _live_without_heartbeat(logs) == []


async def test_own_test_accounts_on_a_development_computer_are_quiet(world: World) -> None:
    # Demo/Testnet на машині розробки без `HEARTBEAT_URL` — звичайна розробка, без попередження.
    await _own_account(world, "demo", bot_status="STOPPED")
    await _own_account(world, "testnet", bot_status="STOPPED")
    runtime = world.runtime(_settings("demo", "testnet"))
    with capture_logs() as logs:
        async with _running(runtime):
            await runtime.wait_assembled()
    assert _live_without_heartbeat(logs) == []


async def test_own_account_with_a_foreign_key_set_is_its_own_reason(world: World) -> None:
    # T5.16 (в): акаунт цього `HOST_ID`, який процес не збирає, — окремий код, а не «чужі акаунти», навіть коли решта
    # акаунтів чужі; зведеного warning `no_own_accounts` немає — про такий акаунт уже є CRITICAL.
    async with world.engine.begin() as conn:
        mismatched = await make_account(conn, "demo", host_id=HOST)
        await make_account(conn, "demo", host_id=FOREIGN_HOST)
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await runtime.wait_assembled()
            assert runtime.liveness_problems() == (f"account_key_set_mismatch:{mismatched}",)
    assert _events(logs, "no_own_accounts") == 0


async def test_refused_own_account_is_reported_next_to_a_working_one(world: World) -> None:
    # Рішення власника 2026-12-15: свій акаунт без захисту з цього процесу — цикл не живий, навіть поруч із робочим.
    await _own_account(world, "demo")
    async with world.engine.begin() as conn:
        mismatched = await make_account(conn, "demo", host_id=HOST)
    runtime = world.runtime(_settings("demo"))
    async with _running(runtime):
        code = f"account_key_set_mismatch:{mismatched}"
        await _until(lambda: runtime.liveness_problems() == (code,), "живий свій акаунт і відхилений")


async def test_foreign_account_next_to_an_own_one_does_not_disturb_liveness(world: World) -> None:
    # Акаунт, перенесений на інший комп'ютер (ТЗ §6.4), — не проблема, поки свої акаунти працюють.
    await _own_account(world, "demo")
    async with world.engine.begin() as conn:
        await make_account(conn, "demo", host_id=FOREIGN_HOST)
    runtime = world.runtime(_settings("demo"))
    with capture_logs() as logs:
        async with _running(runtime):
            await _until(lambda: runtime.liveness_problems() == (), "живий торговий цикл")
    assert _events(logs, "no_own_accounts") == 0
