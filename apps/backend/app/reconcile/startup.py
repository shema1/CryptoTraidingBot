"""Стартова звірка акаунта (ТЗ §11.1, §11.4, §6.4; T4.4). Документ блоку — `docs/architecture/b1-trading-loop.md`,
розділ 6.3 «Старт процесу».

Одна процедура на акаунт торгового процесу, після `bot_status.mark_process_start` (боти → `STARTING`) і після
підключення приватного потоку (`AccountStream.connected_at_ms`). Кроки (частина 2/3 — 0–5; 6–10 — частина 3/3):

0. **Допуск акаунта** — `account_trading_block(...) is None` (ключ перевірено цим процесом, саме ключ із `.env`,
   `HOST_ID` = `allowed_host_id`, T3.6). Інакше — нічого не робиться, боти лишаються `STARTING`. Потік не
   підключений — так само (звірка має стартувати не раніше `connected_at_ms`).
2. **Квитки** `ClockGuard.begin_reconcile(str(account_id))` і `AccountStream.begin_reconcile()` — до **першого**
   запиту до біржі (тобто й до кроку 1): тригер чи стрибок годинника під час будь-якого кроку не загубиться.
1. **Конфігурація акаунта** — `verify_account_config(symbols)` (символи ботів не `STOPPED` і `OPEN`-позицій).
   **Будь-який** виняток (`AdapterConfigError`, а на Demo й збій проби, рішення 0033) — CRITICAL і далі не йдемо:
   боти акаунта не стартують.
3. **Відкриті ордери** (`fetch_open_orders`, `RECONCILE`), класифікація за `client_order_id_origin`:
   - наш формат і наш `HOST_ID`, у БД немає → `ORPHAN` (`import_orphan_order`, подія `REST`, `bot_id` — активний бот
     символу або `None`, рішення 0039), CRITICAL `orphan_order_imported`; його fills — крок 5;
   - наш, але в БД ордер у `CREATED`/`REJECTED` (біржа має ордер, якого «не було») — CRITICAL, аномалія;
   - чужий `HOST_ID` або `BOT_PREFIX_MALFORMED` → усі боти акаунта (крім `STOPPED`) `PAUSED` (`FOREIGN_HOST_ORDERS`),
     CRITICAL `foreign_host_orders`; ордер не чіпається;
   - без префікса `tb` (ручний) → не чіпається, сповіщення (`warning`); умовні TP/SL позиції біржі (без id,
     `stop_order_type`) — не сироти й не ручні;
   - статус `UNKNOWN` (ордер бота) — CRITICAL, аномалія.
4. **Невизначені ордери:** `CREATED`-входи → `NOT_SENT` (`submit_order` без допуску: допуск попереднього процесу не
   пережив рестарт, рішення 0036); `CREATED`-виходи не чіпаються (рішення звірки/PPM — частина 3/3, лог `warning`);
   `SUBMITTING`/`SUBMISSION_UNKNOWN` → `resolve_unknown(process_restarted=True)` (паралельно — кожен ордер
   незалежний), `Resolution.retry` виконує звірка (`create_order` + `submit_order`, `PROTECTION`). Ескалація —
   аномалія (CRITICAL і бот `ERROR` уже зробив `submission`); `seen_then_missing`/`intent_mismatch` — runbook.
5. **Fills** (`backfill_fills`, `REST`): від останнього fill акаунта, записаного **до старту процесу**
   (`fills.created_at_ms < process_started_at_ms`; fill, записаний уже потоком цього процесу, не зсуває вікно повз
   простій), мінус `FILL_BACKFILL_OVERLAP_MS`; без fills — `FIRST_BACKFILL_LOOKBACK_MS`. Новий fill → PPM символу
   (`ProtectionHooks.fill_recorded`). Fill `UNKNOWN_ORDER` (наш `clientOrderId`, ордера в БД немає) →
   `fetch_order_by_client_id` → імпорт `ORPHAN` → повторне дозавантаження символу від найранішого з (створення
   сироти, fill) з перекриттям; до `ORPHAN_BACKFILL_ROUNDS` раундів, далі — аномалія. Fill чужого `HOST_ID` — пауза
   `FOREIGN_HOST_ORDERS`; ручного ордера з власним id — сповіщення (його позицію звіряє крок 6). Fill, що не
   записався (`FillIngestError`), чи fill, що суперечить стану ордера (ордер, знайдений після `REJECTED`, — лише
   через fills), — аномалія, але не обрив звірки.

**Результат** — `StartupReport`: `blocked` (кроки 0–1 не пройдено — боти не стартують), `anomalies` (звірку не можна
підтвердити — боти лишаються `STARTING`), квитки для кроку 9. Винятки біржі (`ExchangeError`) і будь-які інші
летять далі: частина 3/3 відрізняє передбачений збій (лишається `STARTING`, повтор) від непередбаченого (`ERROR`).
Кожен крок ідемпотентний: повторна звірка нічого не дублює (`client_order_id UNIQUE`, `exec_id UNIQUE`).

Мережевий виклик ніколи не йде у відкритій транзакції. Статуси ботів — окремими транзакціями (модуль статусів),
`system_state` не береться (Б1 §8).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final, Protocol

from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.data.time_sync import ReconcileTicket
from app.exchange.accounts import TradingBlock, account_trading_block
from app.exchange.adapter import ExchangeAdapter
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import ClientOrderIdOrigin, client_order_host_id, client_order_id_origin
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order as ExchangeOrder
from app.reconcile.stream import (
    FILL_BACKFILL_OVERLAP_MS,
    FIRST_BACKFILL_LOOKBACK_MS,
    ProtectionHooks,
    ReconcileToken,
)
from app.trading.bot_status import BotStatusChange, BotStatusConflict, add_pause_reason
from app.trading.fills import FillIngestError, FillResult, backfill_fills
from app.trading.models import Bot, Fill, Order, Position
from app.trading.order_state import (
    OrderRef,
    OrphanOrderImport,
    create_order,
    exchange_target,
    import_orphan_order,
)
from app.trading.submission import (
    Resolution,
    ResolutionOutcome,
    Sleep,
    SubmissionPolicy,
    SubmitOutcome,
    resolve_unknown,
    submit_order,
)

__all__ = [
    "ORPHAN_BACKFILL_ROUNDS",
    "AccountConfigCheck",
    "Anomaly",
    "ReconcileClock",
    "ReconcileStream",
    "StartupBlock",
    "StartupReconcile",
    "StartupReport",
]

_LOG = get_logger(__name__)

# Скільки разів поспіль звірка імпортує сирот, знайдених за fills, і дозавантажує їхні символи. Кожен раунд іде
# далі в минуле лише тоді, коли знайшлась нова сирота зі старішими fills; більше — аномалія, а не цикл.
ORPHAN_BACKFILL_ROUNDS: Final = 3
_PAUSE_WRITE_ATTEMPTS: Final = 3
_RETRYABLE_SQLSTATES: Final = frozenset({"40P01", "40001", "55P03"})
# Ордер у цих станах біржа мати не може: `CREATED` — не відправлено, `REJECTED` — «не знайдено» / відхилено.
_NEVER_ON_EXCHANGE: Final = frozenset({"CREATED", "REJECTED"})
_UNRESOLVED: Final = ("SUBMITTING", "SUBMISSION_UNKNOWN")
_FOREIGN_REASON: Final = "FOREIGN_HOST_ORDERS"


class AccountConfigCheck(Protocol):
    """Перевірка налаштувань акаунта біржі (`BybitAdapter.verify_account_config`, T3.6): UTA 2.0, isolated, one-way."""

    async def verify_account_config(self, symbols: Collection[str]) -> None: ...


class ReconcileClock(Protocol):
    """Частина `ClockGuard`, яку бере звірка."""

    def begin_reconcile(self, scope: str) -> ReconcileTicket: ...


class ReconcileStream(Protocol):
    """Частина `AccountStream`, яку бере звірка."""

    @property
    def account_id(self) -> uuid.UUID: ...

    @property
    def connected_at_ms(self) -> int | None: ...

    def begin_reconcile(self) -> ReconcileToken: ...


class StartupBlock(StrEnum):
    """Чому стартова звірка не пішла далі допуску й конфігурації: боти акаунта не стартують."""

    TRADING_BLOCKED = "TRADING_BLOCKED"  # `account_trading_block` не `None` (T3.6)
    STREAM_NOT_CONNECTED = "STREAM_NOT_CONNECTED"  # звірка не раніше `connected_at_ms`
    ACCOUNT_CONFIG = "ACCOUNT_CONFIG"  # `verify_account_config` кинув виняток


class Anomaly(StrEnum):
    """Знахідка, з якою звірку не можна підтвердити (боти лишаються `STARTING`, кожна — CRITICAL у лозі)."""

    ORDER_UNKNOWN_STATUS = "ORDER_UNKNOWN_STATUS"  # ордер бота зі статусом біржі `UNKNOWN`
    ORDER_CONTRADICTS_STATE = "ORDER_CONTRADICTS_STATE"  # біржа має ордер, що в БД `CREATED`/`REJECTED`
    ORDER_OTHER_ACCOUNT = "ORDER_OTHER_ACCOUNT"  # наш `clientOrderId` записано в іншому акаунті
    RESOLUTION_ESCALATED = "RESOLUTION_ESCALATED"  # `resolve_unknown` ескалював (бот `ERROR`)
    EXIT_RETRY_ESCALATED = "EXIT_RETRY_ESCALATED"  # повтор виходу після розв'язання ескалював
    CREATED_ENTRY_NOT_CLOSED = "CREATED_ENTRY_NOT_CLOSED"  # `CREATED`-вхід не став `NOT_SENT`
    FILL_INGEST_FAILED = "FILL_INGEST_FAILED"  # частина fills не записалась (`FillIngestError`)
    FILL_CONTRADICTS_ORDER = "FILL_CONTRADICTS_ORDER"  # fill ордера `CREATED`/`REJECTED` чи понад `qty`
    ORPHAN_FILL_WITHOUT_ORDER = "ORPHAN_FILL_WITHOUT_ORDER"  # fill нашого ордера, якого біржа не знаходить
    ORPHAN_FILLS_UNRESOLVED = "ORPHAN_FILLS_UNRESOLVED"  # після раундів лишились fills без ордера


@dataclass(frozen=True, slots=True)
class StartupReport:
    """Підсумок кроків 0–5. `ok` — звірку цих кроків пройдено (кроки 6–10 — частина 3/3)."""

    account_id: uuid.UUID
    blocked: StartupBlock | None = None
    trading_block: TradingBlock | None = None
    clock_ticket: ReconcileTicket | None = None
    stream_token: ReconcileToken | None = None
    orphans: tuple[str, ...] = ()  # `clientOrderId` імпортованих сирот
    foreign_orders: tuple[str, ...] = ()  # `clientOrderId` ордерів / fills іншого комп'ютера
    manual_orders: tuple[str, ...] = ()  # id біржі ручних ордерів і ордерів ручних fills
    not_sent: tuple[uuid.UUID, ...] = ()  # `CREATED`-входи, закриті `NOT_SENT`
    resolutions: tuple[Resolution, ...] = ()
    anomalies: tuple[Anomaly, ...] = ()

    @property
    def ok(self) -> bool:
        return self.blocked is None and not self.anomalies


@dataclass(slots=True)
class _Run:
    """Накопичувач одного проходу."""

    host_id: str
    mode: str
    orphans: list[str] = field(default_factory=list)
    foreign: list[str] = field(default_factory=list)
    manual: list[str] = field(default_factory=list)
    not_sent: list[uuid.UUID] = field(default_factory=list)
    resolutions: list[Resolution] = field(default_factory=list)
    foreign_paused: int = 0
    anomalies: list[Anomaly] = field(default_factory=list)
    # Символ → найраніший час, від якого треба дозавантажити fills сирот (до перекриття).
    orphan_since: dict[str, int] = field(default_factory=dict)

    def anomaly(self, anomaly: Anomaly) -> None:
        if anomaly not in self.anomalies:
            self.anomalies.append(anomaly)

    def orphan_window(self, symbol: str, since_ms: int) -> None:
        current = self.orphan_since.get(symbol)
        self.orphan_since[symbol] = since_ms if current is None else min(current, since_ms)


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


class StartupReconcile:
    """Стартова звірка одного акаунта. Див. docstring модуля.

    `adapter` — адаптер **цього** акаунта (`credentials_for(settings, mode)` його режиму, рішення 0032);
    `account_check` — той самий `BybitAdapter` (метод не входить у `ExchangeAdapter`). `process_started_at_ms` — час
    старту процесу, той самий, що `checked_since_ms` перевірки ключів (T3.6): fills, записані раніше, — попередній
    процес.
    """

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        settings: Settings,
        account_check: AccountConfigCheck,
        clock: ReconcileClock,
        stream: ReconcileStream,
        process_started_at_ms: int,
        protection: ProtectionHooks | None = None,
        sleeper: Sleep | None = None,
    ) -> None:
        if not isinstance(account_id, uuid.UUID):
            raise TypeError("account_id має бути UUID")
        if stream.account_id != account_id:
            raise ValueError("потік іншого акаунта")
        if type(process_started_at_ms) is not int or process_started_at_ms < 0:
            raise ValueError("process_started_at_ms має бути int мс ≥ 0")
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._settings = settings
        self._account_check = account_check
        self._clock = clock
        self._stream = stream
        self._process_started_at_ms = process_started_at_ms
        self._protection = protection
        self._sleeper: Sleep = sleeper if sleeper is not None else _sleep_ms
        self._policy = SubmissionPolicy.from_settings(settings)

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    async def run(self) -> StartupReport:
        """Кроки 0–5. Виняток біржі чи БД — далі (класифікує викликач, частина 3/3)."""
        log = {"account_id": str(self._account_id)}
        # --- крок 0: допуск акаунта (без мережі) ---
        async with self._sessions() as session:
            block = await account_trading_block(
                session, self._account_id, settings=self._settings, checked_since_ms=self._process_started_at_ms
            )
            account = (
                await session.execute(select(ExchangeAccount).where(ExchangeAccount.id == self._account_id))
            ).scalar_one_or_none()
        if block is not None or account is None or self._settings.host_id is None:
            _LOG.critical("startup_reconcile_blocked", reason=StartupBlock.TRADING_BLOCKED, trading_block=block, **log)
            return StartupReport(self._account_id, blocked=StartupBlock.TRADING_BLOCKED, trading_block=block)
        if self._stream.connected_at_ms is None:
            _LOG.warning("startup_reconcile_blocked", reason=StartupBlock.STREAM_NOT_CONNECTED, **log)
            return StartupReport(self._account_id, blocked=StartupBlock.STREAM_NOT_CONNECTED)
        run = _Run(host_id=self._settings.host_id, mode=account.mode)

        # --- крок 2: квитки — до першого запиту до біржі ---
        clock_ticket = self._clock.begin_reconcile(str(self._account_id))
        stream_token = self._stream.begin_reconcile()
        _LOG.info("startup_reconcile_started", generation=stream_token.generation, **log)

        # --- крок 1: конфігурація акаунта ---
        symbols = await self._account_symbols()
        try:
            await self._account_check.verify_account_config(symbols)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — будь-який виняток: боти акаунта не стартують (рішення 0033)
            _LOG.critical(
                "account_config_invalid",
                symbols=symbols,
                error_type=type(exc).__name__,
                error=str(exc),
                hint="боти акаунта не стартують; виправте налаштування акаунта біржі (UTA 2.0, isolated, one-way)",
                **log,
            )
            return StartupReport(
                self._account_id,
                blocked=StartupBlock.ACCOUNT_CONFIG,
                clock_ticket=clock_ticket,
                stream_token=stream_token,
            )

        # --- крок 3: відкриті ордери ---
        open_orders = await self._adapter.fetch_open_orders(priority=RequestPriority.RECONCILE)
        bot_symbols = set(symbols)
        for order in open_orders:
            await self._classify_open_order(run, order, bot_symbols=bot_symbols)
        await self._pause_for_foreign(run)

        # --- крок 4: невизначені й невідправлені ордери ---
        await self._close_created_entries(run)
        await self._resolve_unknown(run)

        # --- крок 5: fills ---
        await self._backfill(run)
        await self._pause_for_foreign(run)

        report = StartupReport(
            self._account_id,
            clock_ticket=clock_ticket,
            stream_token=stream_token,
            orphans=tuple(run.orphans),
            foreign_orders=tuple(run.foreign),
            manual_orders=tuple(run.manual),
            not_sent=tuple(run.not_sent),
            resolutions=tuple(run.resolutions),
            anomalies=tuple(run.anomalies),
        )
        _LOG.info(
            "startup_reconcile_orders_done",
            orphans=len(report.orphans),
            foreign_orders=len(report.foreign_orders),
            manual_orders=len(report.manual_orders),
            not_sent=len(report.not_sent),
            resolutions=len(report.resolutions),
            anomalies=[str(item) for item in report.anomalies],
            **log,
        )
        return report

    # --- крок 1 ---

    async def _account_symbols(self) -> list[str]:
        """Символи, на яких акаунт торгує або має позицію в БД."""
        async with self._sessions() as session:
            bots = await session.scalars(
                select(Bot.symbol).where(Bot.account_id == self._account_id, Bot.status != "STOPPED")
            )
            positions = await session.scalars(
                select(Position.symbol).where(Position.account_id == self._account_id, Position.status == "OPEN")
            )
            return sorted({*bots, *positions})

    # --- крок 3 ---

    async def _classify_open_order(self, run: _Run, order: ExchangeOrder, *, bot_symbols: set[str]) -> None:
        log = {"account_id": str(self._account_id), **_order_log(order)}
        client_order_id = order.client_order_id
        origin = client_order_id_origin(client_order_id)
        if client_order_id is None and order.stop_order_type is not None:
            # TP/SL позиції Bybit показує умовними ордерами біржі (T3.7, рішення 0035): це не сироти й не ручні.
            _LOG.debug("startup_exchange_conditional_order", **log)
            return
        if client_order_id is None or origin is ClientOrderIdOrigin.NOT_BOT:
            run.manual.append(order.exchange_order_id)
            # ТЗ §11.4 рядок 3: не чіпати, сповіщення (Telegram — T5.6).
            _LOG.warning("startup_manual_order", bot_symbol=order.symbol in bot_symbols, **log)
            return
        if origin is ClientOrderIdOrigin.BOT_PREFIX_MALFORMED or client_order_host_id(client_order_id) != run.host_id:
            self._foreign(run, client_order_id, log)
            return
        async with self._sessions() as session:
            row = (
                await session.execute(
                    select(Order.id, Order.account_id, Order.state).where(Order.client_order_id == client_order_id)
                )
            ).one_or_none()
        if row is not None:
            if row.account_id != self._account_id:
                _LOG.critical("startup_order_other_account", order_id=str(row.id), **log)
                run.anomaly(Anomaly.ORDER_OTHER_ACCOUNT)
            elif row.state in _NEVER_ON_EXCHANGE:
                # «Не відправлено» / «не знайдено → REJECTED», а біржа ордер має: можлива подвійна позиція.
                _LOG.critical("startup_order_contradicts_state", order_id=str(row.id), state=row.state, **log)
                run.anomaly(Anomaly.ORDER_CONTRADICTS_STATE)
            elif exchange_target(order.status) is None:
                _LOG.critical("startup_order_unknown_status", order_id=str(row.id), state=row.state, **log)
                run.anomaly(Anomaly.ORDER_UNKNOWN_STATUS)
            return
        if exchange_target(order.status) is None:
            _LOG.critical("startup_orphan_unknown_status", **log)
            run.anomaly(Anomaly.ORDER_UNKNOWN_STATUS)
            return
        await self._import_orphan(run, order, client_order_id, reason="startup_open_order")

    def _foreign(self, run: _Run, client_order_id: str, log: Mapping[str, object]) -> None:
        if client_order_id not in run.foreign:
            run.foreign.append(client_order_id)
        # ТЗ §11.4 рядок 2: акаунт торгується з іншого комп'ютера; ордер не чіпати. CRITICAL — один на прохід
        # (`foreign_host_orders`, разом із паузою ботів).
        _LOG.warning("foreign_host_order", host_id=run.host_id, **log)

    async def _import_orphan(self, run: _Run, order: ExchangeOrder, client_order_id: str, *, reason: str) -> bool:
        """Імпорт `ORPHAN` окремою транзакцією. `False` — ордер уже записав хтось інший (гонка, повтор)."""
        async with self._sessions() as session:
            bot_id = (
                await session.execute(
                    select(Bot.id).where(
                        Bot.account_id == self._account_id, Bot.symbol == order.symbol, Bot.status != "STOPPED"
                    )
                )
            ).scalar_one_or_none()
        orphan = OrphanOrderImport(account_id=self._account_id, mode=run.mode, bot_id=bot_id, order=order)
        try:
            async with self._sessions() as session, session.begin():
                ref = await import_orphan_order(session, orphan, host_id=run.host_id, source="REST", reason=reason)
        except IntegrityError:
            # `client_order_id UNIQUE`: ордер уже записано (інший обробник, попередній прохід) — не аномалія.
            _LOG.warning("startup_orphan_already_recorded", account_id=str(self._account_id), **_order_log(order))
            return False
        run.orphans.append(client_order_id)
        run.orphan_window(order.symbol, order.created_at_ms)
        # ТЗ §11.4 рядок 1: сповіщення. CRITICAL — і з ботом (рішення 0039): ордер, якого бот не пам'ятає.
        _LOG.critical(
            "orphan_order_imported",
            account_id=str(self._account_id),
            order_id=str(ref.id),
            state=ref.state,
            bot_id=None if bot_id is None else str(bot_id),
            hint=(
                "сирота прив'язана до активного бота символу: PPM захищає її позицію"
                if bot_id is not None
                else "активного бота символу немає: позиція сироти — невідома, потрібне рішення людини"
            ),
            reason=reason,
            **_order_log(order),
        )
        return True

    async def _pause_for_foreign(self, run: _Run) -> None:
        """Ордери іншого комп'ютера → усі боти акаунта (крім `STOPPED`) `PAUSED` (`FOREIGN_HOST_ORDERS`)."""
        if len(run.foreign) == run.foreign_paused:
            return  # нових ордерів іншого комп'ютера немає: пауза вже записана в цьому проході
        changes: list[BotStatusChange | None] = []
        for attempt in range(1, _PAUSE_WRITE_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    bot_ids = (
                        await session.scalars(
                            select(Bot.id).where(Bot.account_id == self._account_id, Bot.status != "STOPPED")
                        )
                    ).all()
                    changes = [await add_pause_reason(session, bot_id, _FOREIGN_REASON) for bot_id in sorted(bot_ids)]
                break
            except (BotStatusConflict, DBAPIError) as exc:
                retryable = isinstance(exc, BotStatusConflict) or (
                    getattr(exc.orig, "sqlstate", None) in _RETRYABLE_SQLSTATES
                )
                if not retryable or attempt == _PAUSE_WRITE_ATTEMPTS:
                    raise
        _LOG.critical(
            "foreign_host_orders",
            account_id=str(self._account_id),
            client_order_ids=list(run.foreign),
            paused_bots=[str(change.bot_id) for change in changes if change is not None],
            hint="акаунт торгується з іншого комп'ютера (allowed_host_id); ордери не чіпаються, зняти паузу — вручну",
        )
        run.foreign_paused = len(run.foreign)

    # --- крок 4 ---

    async def _close_created_entries(self, run: _Run) -> None:
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Order.id, Order.client_order_id, Order.state, Order.version, Order.reduce_only, Order.symbol)
                    .where(Order.account_id == self._account_id, Order.state == "CREATED")
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        for row in rows:
            log = {"account_id": str(self._account_id), "order_id": str(row.id), "symbol": row.symbol}
            if row.reduce_only:
                # Вихід без допуску: рішення звірки (крок 6) або PPM, не автоматична відправка намірів попереднього
                # процесу.
                _LOG.warning("startup_created_exit_left", client_order_id=row.client_order_id, **log)
                continue
            ref = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
            result = await submit_order(
                self._sessions,
                self._adapter,
                ref,
                priority=RequestPriority.RECONCILE,
                policy=self._policy,
                sleeper=self._sleeper,
                host_id=run.host_id,
                permit=None,
            )
            if result.outcome is SubmitOutcome.NOT_SENT:
                run.not_sent.append(row.id)
                _LOG.warning("startup_created_entry_not_sent", client_order_id=row.client_order_id, **log)
            elif result.outcome is not SubmitOutcome.ALREADY_RESOLVED:
                # Без допуску `begin_submission` вхід не відправляє (рішення 0036): інший результат — дефект.
                _LOG.critical(
                    "startup_created_entry_not_closed",
                    client_order_id=row.client_order_id,
                    outcome=result.outcome,
                    **log,
                )
                run.anomaly(Anomaly.CREATED_ENTRY_NOT_CLOSED)

    async def _resolve_unknown(self, run: _Run) -> None:
        async with self._sessions() as session:
            order_ids = (
                await session.scalars(
                    select(Order.id)
                    .where(Order.account_id == self._account_id, Order.state.in_(_UNRESOLVED))
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        if not order_ids:
            return
        # Кожен ордер незалежний; розв'язання одного (до `unknown_escalation_s`) не затримує інших.
        results = await asyncio.gather(
            *(self._resolve_one(run, order_id) for order_id in order_ids), return_exceptions=True
        )
        errors = [item for item in results if isinstance(item, BaseException)]
        for error in errors:
            if isinstance(error, asyncio.CancelledError):
                raise error
        if errors:
            # CRITICAL і бот `ERROR` уже зробив `resolve_unknown`/`submit_order`; непередбачений збій — далі.
            raise errors[0]

    async def _resolve_one(self, run: _Run, order_id: uuid.UUID) -> None:
        resolution = await resolve_unknown(
            self._sessions,
            self._adapter,
            order_id,
            policy=self._policy,
            sleeper=self._sleeper,
            priority=RequestPriority.RECONCILE,
            process_restarted=True,
        )
        run.resolutions.append(resolution)
        log = {"account_id": str(self._account_id), "order_id": str(order_id), "outcome": resolution.outcome}
        if resolution.outcome is ResolutionOutcome.ESCALATED:
            # `seen_then_missing` / `intent_mismatch` / біржа недоступна: рішення людини (runbook), бот уже `ERROR`.
            _LOG.critical("startup_resolution_escalated", **log)
            run.anomaly(Anomaly.RESOLUTION_ESCALATED)
        if resolution.retry is None:
            return
        retry = resolution.retry
        async with self._sessions() as session:
            ref = await create_order(session, retry, host_id=run.host_id)
            await session.commit()
        _LOG.warning("startup_exit_retried", retry_order_id=str(ref.id), symbol=retry.symbol, **log)
        result = await submit_order(
            self._sessions,
            self._adapter,
            ref,
            priority=RequestPriority.PROTECTION,
            policy=self._policy,
            sleeper=self._sleeper,
            host_id=run.host_id,
        )
        if result.outcome is SubmitOutcome.ESCALATED:
            _LOG.critical("startup_exit_retry_escalated", retry_order_id=str(result.order.id), **log)
            run.anomaly(Anomaly.EXIT_RETRY_ESCALATED)

    # --- крок 5 ---

    async def _backfill(self, run: _Run) -> None:
        async with self._sessions() as session:
            horizon = (
                await session.execute(
                    select(func.max(Fill.ts_ms)).where(
                        Fill.account_id == self._account_id, Fill.created_at_ms < self._process_started_at_ms
                    )
                )
            ).scalar_one_or_none()
        if horizon is None:
            horizon = now_ms() - FIRST_BACKFILL_LOOKBACK_MS
        unknown = await self._backfill_window(run, start_ms=max(0, horizon - FILL_BACKFILL_OVERLAP_MS), symbol=None)
        for _round in range(ORPHAN_BACKFILL_ROUNDS):
            await self._settle_unknown(run, unknown)
            windows = dict(run.orphan_since)
            run.orphan_since.clear()
            if not windows:
                return
            unknown = []
            for symbol, since in sorted(windows.items()):
                unknown += await self._backfill_window(
                    run, start_ms=max(0, since - FILL_BACKFILL_OVERLAP_MS), symbol=symbol
                )
        # Раунди вичерпано, а нові сироти все ще знаходяться: далі — рішення людини, не цикл.
        await self._settle_unknown(run, unknown)
        if run.orphan_since or any(self._ours(fill) for fill in unknown):
            _LOG.critical(
                "startup_orphan_fills_unresolved",
                account_id=str(self._account_id),
                symbols=sorted(run.orphan_since),
                rounds=ORPHAN_BACKFILL_ROUNDS,
            )
            run.anomaly(Anomaly.ORPHAN_FILLS_UNRESOLVED)

    async def _backfill_window(self, run: _Run, *, start_ms: int, symbol: str | None) -> list[ExchangeFill]:
        """Одне дозавантаження; повертає fills `UNKNOWN_ORDER`. Збій біржі — далі (передбачений збій звірки)."""
        unknown: list[ExchangeFill] = []
        try:
            result = await backfill_fills(
                self._sessions,
                self._adapter,
                account_id=self._account_id,
                start_ms=start_ms,
                symbol=symbol,
                priority=RequestPriority.RECONCILE,
                on_result=self._fill_recorded,
                on_unknown=unknown.append,
            )
        except FillIngestError as exc:
            # Кожен fill уже CRITICAL у `fills`; решту записано. Звірка йде далі, але не підтверджується.
            _LOG.critical(
                "startup_fills_not_recorded",
                account_id=str(self._account_id),
                symbol=symbol,
                failed=list(exc.failed),
            )
            run.anomaly(Anomaly.FILL_INGEST_FAILED)
            return unknown
        if result.contradictions:
            # Ордер, знайдений після `REJECTED` (чи `CREATED`), — лише через fills: позиція могла відкритися.
            _LOG.critical(
                "startup_fills_contradict_orders",
                account_id=str(self._account_id),
                symbol=symbol,
                contradictions=result.contradictions,
            )
            run.anomaly(Anomaly.FILL_CONTRADICTS_ORDER)
        _LOG.info(
            "startup_fills_backfilled",
            account_id=str(self._account_id),
            symbol=symbol,
            start_ms=start_ms,
            recorded=result.recorded,
            duplicates=result.duplicates,
            unknown_orders=result.unknown_orders,
        )
        return unknown

    def _fill_recorded(self, fill: ExchangeFill, result: FillResult) -> None:
        if self._protection is not None:
            self._protection.fill_recorded(account_id=self._account_id, fill=fill, result=result)

    def _ours(self, fill: ExchangeFill) -> bool:
        host = self._settings.host_id
        return (
            client_order_id_origin(fill.client_order_id) is ClientOrderIdOrigin.BOT
            and client_order_host_id(fill.client_order_id) == host
        )

    async def _settle_unknown(self, run: _Run, fills: Iterable[ExchangeFill]) -> None:
        """Fills без ордера в БД: наш ордер — знайти на біржі й імпортувати; чужий — пауза; ручний — сповіщення."""
        by_order: dict[str, ExchangeFill] = {}
        for fill in fills:
            client_order_id = fill.client_order_id
            if client_order_id is None:  # pragma: no cover — fill без id імпортує `fills` (ордер біржі)
                continue
            earliest = by_order.get(client_order_id)
            if earliest is None or fill.ts_ms < earliest.ts_ms:
                by_order[client_order_id] = fill
        for client_order_id, fill in sorted(by_order.items()):
            log = {"account_id": str(self._account_id), "client_order_id": client_order_id, "symbol": fill.symbol}
            origin = client_order_id_origin(client_order_id)
            if origin is ClientOrderIdOrigin.NOT_BOT:
                if fill.exchange_order_id not in run.manual:
                    run.manual.append(fill.exchange_order_id)
                    _LOG.warning("startup_manual_fill", exchange_order_id=fill.exchange_order_id, **log)
                continue
            if not self._ours(fill):
                self._foreign(run, client_order_id, log)
                continue
            found = await self._adapter.fetch_order_by_client_id(
                priority=RequestPriority.RECONCILE, symbol=fill.symbol, client_order_id=client_order_id
            )
            if found is None:
                # Біржа віддала виконання, але не ордер (історія відрізана?): позицію звірить крок 6, факт — людині.
                _LOG.critical("startup_orphan_fill_without_order", exec_id=fill.exec_id, **log)
                run.anomaly(Anomaly.ORPHAN_FILL_WITHOUT_ORDER)
                continue
            if exchange_target(found.status) is None:
                _LOG.critical("startup_orphan_unknown_status", **_order_log(found), account_id=str(self._account_id))
                run.anomaly(Anomaly.ORDER_UNKNOWN_STATUS)
                continue
            if await self._import_orphan(run, found, client_order_id, reason="startup_unknown_order_fill"):
                run.orphan_window(found.symbol, min(found.created_at_ms, fill.ts_ms))
            else:
                # Ордер з'явився в БД між дозавантаженням і імпортом — його fills треба дописати ще раз.
                run.orphan_window(fill.symbol, fill.ts_ms)


def _order_log(order: ExchangeOrder) -> dict[str, object]:
    return {
        "symbol": order.symbol,
        "exchange_order_id": order.exchange_order_id,
        "client_order_id": order.client_order_id,
        "exchange_status": order.status.value,
        "reduce_only": order.reduce_only,
    }
