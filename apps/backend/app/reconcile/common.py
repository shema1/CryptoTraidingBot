"""Спільні кроки звірки акаунта: стартової (T4.4, `startup.py`) і періодичної (T4.5, `periodic.py`). ТЗ §11.1, §11.2,
§11.4; документ блоку — `docs/architecture/b1-trading-loop.md`, розділ 6.3.

`AccountReconcile` — база обох звірок: одна процедура на акаунт, той самий код кроків (а не копія):
- **крок 3 — ордери біржі.** Відкриті ордери (`fetch_open_orders`, `RECONCILE`) за `client_order_id_origin`: наш
  `HOST_ID` без запису → `ORPHAN` (`import_orphan_order`, бот символу — рішення 0039); чужий / `BOT_PREFIX_MALFORMED` →
  усі боти акаунта (крім `STOPPED`) `PAUSED` (`FOREIGN_HOST_ORDERS`); ручні — сповіщення; умовні TP/SL позиції біржі —
  пропуск; `UNKNOWN`, ордер, якого біржа мати не може (у БД `CREATED`/`REJECTED`/термінальний), — аномалія.
  **Стан відомих ордерів** (T4.5): ордер, активний у БД (`OPEN`/`PARTIALLY_FILLED`/`PENDING_CANCEL`, створений до
  знімка), якого немає серед відкритих, — `fetch_order_by_client_id` і те саме правило, що `OrderUpdate` потоку
  (`reconcile/orders.apply_exchange_order`, джерело `REST`, з `truncated_exit_filled`). Біржа показує більше
  виконаного, ніж fills у БД, — адресне дозавантаження символу (і для урізаного виходу — ще одне застосування);
  лаг лишився — аномалія `ORDER_FILLS_LAG`. Біржа ордера не знає — `KNOWN_ORDER_MISSING`; суперечність — аномалія;
- **крок 4 (спільне)** — `CREATED`-входи, створені до межі викликача, → `NOT_SENT` (`submit_order` без допуску, рішення
  0036): стартова — наміри попереднього процесу, періодична — старші за `CREATED_ENTRY_MAX_AGE_MS`;
- **крок 5 (допоміжне)** — дозавантаження fills за вікном (`backfill_fills`, `REST`), сироти, знайдені за fills
  (`UNKNOWN_ORDER` → `fetch_order_by_client_id` → `ORPHAN`, до `ORPHAN_BACKFILL_ROUNDS` раундів);
- **крок 6 — позиції** за ТЗ §11.4 (невідома, зникла → `CLOSED`/`CLOSED_EXTERNALLY`, сторона, розмір лише з fills, SL →
  PPM `check_symbol`, `OPEN`-позиція `STOPPED`-бота);
- **крок 7 — плече** (лише знизити до плеча угоди; не вдалося — `LEVERAGE_MISMATCH`);
- **крок 9** — `system_state.last_reconcile_at_ms` (лише вперед); **крок 10** — вихід ботів зі `STARTING` /
  `RECONCILING` за умовами Б1 §4 (`_resume`; з квитком — ще й «покоління не змінилось» до і після запису кожного
  бота: тригер посеред виходу повертає бота в `RECONCILING`).

Назви подій логу й причини `check_symbol` мають префікс виду звірки (`startup_…` / `periodic_…`, `_ev`). Мережевий
виклик ніколи не йде у відкритій транзакції; статуси ботів — окремими транзакціями (модуль статусів); позиції — у
порядку блокувань PPM (`positions` `FOR UPDATE` → `orders`), з `version + 1`.
"""

from __future__ import annotations

import asyncio
import functools
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import ClassVar, Final, Protocol, TypeVar

from sqlalchemy import func, select, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.data.time_sync import ClockState, ReconcileTicket
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import ExchangeError
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import ClientOrderIdOrigin, ExchangeOrderStatus, client_order_host_id, client_order_id_origin
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order as ExchangeOrder
from app.exchange.types import Position as ExchangePosition
from app.protection.positions import (
    PROTECTED,
    PositionAnomaly,
    PositionChange,
    apply_fill,
    close_externally,
    lock_position,
    refresh_position,
    unlinked_entries,
)
from app.reconcile.orders import OrderApplyOutcome, apply_exchange_order, order_log
from app.reconcile.stream import (
    FILL_BACKFILL_OVERLAP_MS,
    ProtectionHooks,
    ReconcileToken,
)
from app.risk.models import SystemState
from app.trading.bot_status import (
    BotStatusChange,
    BotStatusConflict,
    add_pause_reason,
    mark_error,
    mark_reconciling,
    mark_stopped_position_error,
    remove_pause_reason,
    resume_from_reconcile,
)
from app.trading.fills import FillIngestError, FillResult, backfill_fills
from app.trading.models import Bot, DecisionLog, Order, Position
from app.trading.order_state import (
    NewOrder,
    OrderConflict,
    OrderRef,
    OrphanOrderImport,
    create_order,
    exchange_target,
    import_orphan_order,
    is_time_stop_conflict,
)
from app.trading.submission import (
    Resolution,
    Sleep,
    SubmissionPolicy,
    SubmitOutcome,
    submit_order,
)

__all__ = [
    "EXECUTIONS_LAG_MS",
    "ORPHAN_BACKFILL_ROUNDS",
    "AccountConfigCheck",
    "AccountReconcile",
    "Anomaly",
    "PassState",
    "ReconcileClock",
    "ReconcileFailure",
    "ReconcileProtection",
    "ReconcileStream",
    "expected_failure",
]

_T = TypeVar("_T")

_LOG = get_logger(__name__)

# Скільки разів поспіль звірка імпортує сирот, знайдених за fills, і дозавантажує їхні символи. Кожен раунд іде
# далі в минуле лише тоді, коли знайшлась нова сирота зі старішими fills; більше — аномалія, а не цикл.
ORPHAN_BACKFILL_ROUNDS: Final = 3
# Журнал виконань Bybit відстає від угоди: Demo `execution/list` — 5–9 с (T3.7, `docs/bybit-assumptions.md`, розділи
# 5–6). Позиція, якої біржа вже не бачить, а fills ще не закрили, закривається як `CLOSED_EXTERNALLY` лише після
# паузи на цей лаг і повторного дозавантаження.
EXECUTIONS_LAG_MS: Final = 10_000
_PAUSE_WRITE_ATTEMPTS: Final = 3
_TX_ATTEMPTS: Final = 3
_RETRYABLE_SQLSTATES: Final = frozenset({"40P01", "40001", "55P03"})
# Транзакції позицій ще й на `23505`: PPM міг створити позицію символу між читанням і вставкою (Б1 §6.2).
_POSITION_RETRYABLE_SQLSTATES: Final = _RETRYABLE_SQLSTATES | {"23505"}
_ACTIVE_BOT: Final = ("STARTING", "RUNNING", "PAUSED", "RECONCILING")
# Ордер у цих станах біржа мати не може: `CREATED` — не відправлено, `REJECTED` — «не знайдено» / відхилено.
# Термінальний у БД (`FILLED`/`CANCELED`/`EXPIRED` — лише з фактів біржі) ордер серед відкритих на біржі — теж
# суперечність: gate не рахує його «в дорозі», а позиція могла рости (рев'ю T4.4). Гонка зі свіжою подією WS дає
# хибну аномалію — це fail-closed (бот лишається `STARTING` до наступної звірки).
_NEVER_ON_EXCHANGE: Final = frozenset({"CREATED", "REJECTED", "FILLED", "CANCELED", "EXPIRED"})
_UNRESOLVED: Final = ("SUBMITTING", "SUBMISSION_UNKNOWN")
_FOREIGN_REASON: Final = "FOREIGN_HOST_ORDERS"
_UNKNOWN_POSITION_REASON: Final = "UNKNOWN_POSITION"
_LEVERAGE_REASON: Final = "LEVERAGE_MISMATCH"
# Ордер, який біржа має знати як живий (крок 3, стан відомих ордерів): прийнятий біржею й ще не термінальний.
_KNOWN_ACTIVE: Final = ("OPEN", "PARTIALLY_FILLED", "PENDING_CANCEL")
_ORDER_APPLY_ATTEMPTS: Final = 3


class ReconcileClock(Protocol):
    """Частина `ClockGuard`, яку бере звірка."""

    def begin_reconcile(self, scope: str) -> ReconcileTicket: ...

    async def check_drift(self) -> ClockState: ...

    def confirm_reconciled(self, ticket: ReconcileTicket) -> None: ...

    def state(self, scope: str | None = None) -> ClockState: ...


class ReconcileStream(Protocol):
    """Частина `AccountStream`, яку бере звірка."""

    @property
    def account_id(self) -> uuid.UUID: ...

    @property
    def connected_at_ms(self) -> int | None: ...

    def begin_reconcile(self) -> ReconcileToken: ...

    def confirm_reconciled(self, token: ReconcileToken) -> bool: ...

    async def trigger(self, reason: str) -> None: ...


class AccountConfigCheck(Protocol):
    """Перевірка налаштувань акаунта біржі (`BybitAdapter.verify_account_config`, T3.6): UTA 2.0, isolated, one-way."""

    async def verify_account_config(self, symbols: Collection[str]) -> None: ...


class ReconcileFailure(StrEnum):
    """Звірка обірвалась винятком (Б1 §6.3, останній пункт «Періодична»)."""

    EXPECTED = "EXPECTED"  # біржа, гонка OCC, таймаут, `40P01`: боти лишаються `STARTING`/`RECONCILING`, повтор
    UNEXPECTED = "UNEXPECTED"  # будь-що інше: CRITICAL і боти акаунта `ERROR`


class ReconcileProtection(ProtectionHooks, Protocol):
    """PPM акаунта (`ProtectionManager`, T4.3): задачі символу й «PPM негайно» для позиції без SL."""

    def check_symbol(self, symbol: str, *, reason: str) -> None: ...


class Anomaly(StrEnum):
    """Знахідка, з якою звірку не можна підтвердити (боти лишаються `STARTING` / `RECONCILING`, кожна — CRITICAL у
    лозі). Виняток — `POSITION_ENTRY_IN_FLIGHT` (`warning`: звичайна гонка знімка з fill живого входу); якщо вона
    тримається, CRITICAL дає ескалація серії невдалих проходів (`reconcile_escalated`) або `periodic_submitting_stuck` /
    `submission_unknown_escalated` самого входу."""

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
    ENTRY_WITHOUT_POSITION = "ENTRY_WITHOUT_POSITION"  # вхід бота з fills не вкладається в позицію (`PositionAnomaly`)
    POSITION_FILLS_INCONSISTENT = "POSITION_FILLS_INCONSISTENT"  # виходи за fills більші за входи
    POSITION_SIDE_MISMATCH = "POSITION_SIDE_MISMATCH"  # сторона біржі ≠ стороні позиції в БД
    POSITION_SIZE_MISMATCH = "POSITION_SIZE_MISMATCH"  # розмір біржі ≠ розміру з fills після дозавантаження
    POSITION_WITHOUT_SL = "POSITION_WITHOUT_SL"  # на біржі немає SL позиції (PPM ставить)
    STOPPED_BOT_POSITION_UNRESOLVED = "STOPPED_BOT_POSITION_UNRESOLVED"  # `STOPPED → ERROR` не записався
    POSITION_LEFT_OPEN = "POSITION_LEFT_OPEN"  # біржа позиції не бачить, але частина fills не записалась
    NO_SYSTEM_STATE = "NO_SYSTEM_STATE"  # немає рядка `system_state` акаунта — `last_reconcile_at_ms` нікуди писати
    KNOWN_ORDER_MISSING = "KNOWN_ORDER_MISSING"  # активний у БД ордер з id біржі, якого біржа не знаходить
    KNOWN_ORDER_MISMATCH = "KNOWN_ORDER_MISMATCH"  # ордер біржі не збігається з записом (символ, сторона, id, …)
    ORDER_FILLS_LAG = "ORDER_FILLS_LAG"  # біржа показує більше виконаного, ніж fills у БД, і після дозавантаження
    # Позиція біржі без позиції в БД, а на символі є вхід бота в дорозі (fill ще не записано): періодична звірка не
    # ставить паузу «лише вручну» `UNKNOWN_POSITION` на гонці з живим входом — лише не підтверджується (T4.5).
    POSITION_ENTRY_IN_FLIGHT = "POSITION_ENTRY_IN_FLIGHT"


@dataclass(slots=True)
class PassState:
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
    unknown_positions: list[str] = field(default_factory=list)
    closed: list[uuid.UUID] = field(default_factory=list)
    closed_externally: list[uuid.UUID] = field(default_factory=list)
    stopped_bot_positions: list[uuid.UUID] = field(default_factory=list)
    checks: list[str] = field(default_factory=list)
    # Позиції, що збіглися з біржею стороною (для кроку 7): (позиція, бот, символ, плече біржі).
    matched: list[tuple[uuid.UUID, uuid.UUID, str, Decimal]] = field(default_factory=list)
    entry_anomalies: set[uuid.UUID] = field(default_factory=set)
    protection_missing_logged: bool = False
    leverage_lowered: list[str] = field(default_factory=list)
    leverage_mismatch: list[str] = field(default_factory=list)
    done_signals: list[uuid.UUID] = field(default_factory=list)
    expired_signals: list[uuid.UUID] = field(default_factory=list)
    known_orders: list[uuid.UUID] = field(default_factory=list)  # відомі ордери, чий стан звірка змінила (крок 3)
    # Боти, чия позиція має плече не вище за угоду (або плече виправлено) — крок 7, зняття `LEVERAGE_MISMATCH`.
    leverage_fixed: set[uuid.UUID] = field(default_factory=set)
    resolving: list[uuid.UUID] = field(default_factory=list)  # `SUBMISSION_UNKNOWN`, розв'язання яких почато (T4.5)
    stuck_submitting: list[uuid.UUID] = field(default_factory=list)  # `SUBMITTING`, що завис (T4.5)
    entries_in_flight: list[str] = field(default_factory=list)  # символи `POSITION_ENTRY_IN_FLIGHT`
    time_stops: list[uuid.UUID] = field(default_factory=list)  # позиції, закриття за time-stop яких запущено

    def anomaly(self, anomaly: Anomaly) -> None:
        if anomaly not in self.anomalies:
            self.anomalies.append(anomaly)

    def orphan_window(self, symbol: str, since_ms: int) -> None:
        current = self.orphan_since.get(symbol)
        self.orphan_since[symbol] = since_ms if current is None else min(current, since_ms)


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


class AccountReconcile:
    """База звірки акаунта (див. docstring модуля). `_kind` — вид звірки: префікс подій логу й причин `check_symbol`.

    `adapter` — адаптер **цього** акаунта (`credentials_for(settings, mode)` його режиму, рішення 0032).
    """

    _kind: ClassVar[str] = "reconcile"
    # Статуси, у яких крок 7 знімає `LEVERAGE_MISMATCH` одразу після виправлення: вихід із них — лише за підтвердженим
    # проходом (крок 10), тож зняття причини не відкриває входів раніше. `PAUSED` → `RUNNING` — лише після
    # підтвердження (періодична звірка, T4.5).
    _leverage_clear_statuses: ClassVar[tuple[str, ...]] = ("STARTING",)

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        settings: Settings,
        clock: ReconcileClock,
        stream: ReconcileStream,
        protection: ReconcileProtection | None = None,
        sleeper: Sleep | None = None,
    ) -> None:
        if not isinstance(account_id, uuid.UUID):
            raise TypeError("account_id має бути UUID")
        if stream.account_id != account_id:
            raise ValueError("потік іншого акаунта")
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._settings = settings
        self._clock = clock
        self._stream = stream
        self._protection = protection
        self._sleeper: Sleep = sleeper if sleeper is not None else _sleep_ms
        self._policy = SubmissionPolicy.from_settings(settings)

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    def _ev(self, name: str) -> str:
        """Назва події логу / причина перевірки PPM з префіксом виду звірки."""
        return f"{self._kind}_{name}"

    async def _bots_to_error(self) -> tuple[uuid.UUID, ...]:
        """Непередбачений збій: активні боти акаунта → `ERROR` (окремими OCC-записами модуля статусів)."""
        try:
            async with self._sessions() as session, session.begin():
                bot_ids = (
                    await session.scalars(
                        select(Bot.id).where(Bot.account_id == self._account_id, Bot.status.in_(_ACTIVE_BOT))
                    )
                ).all()
                changes = [await mark_error(session, bot_id) for bot_id in sorted(bot_ids)]
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — входи вже заблоковані (`STARTING`, покоління не підтверджене)
            _LOG.critical(
                self._ev("reconcile_error_not_recorded"),
                account_id=str(self._account_id),
                error_type=type(exc).__name__,
            )
            return ()
        return tuple(change.bot_id for change in changes if change is not None)

    # --- символи акаунта ---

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

    async def _classify_open_order(self, run: PassState, order: ExchangeOrder, *, bot_symbols: set[str]) -> None:
        log = {"account_id": str(self._account_id), **order_log(order)}
        client_order_id = order.client_order_id
        origin = client_order_id_origin(client_order_id)
        if client_order_id is None and order.stop_order_type is not None:
            # TP/SL позиції Bybit показує умовними ордерами біржі (T3.7, рішення 0035): це не сироти й не ручні.
            _LOG.debug(self._ev("exchange_conditional_order"), **log)
            return
        if client_order_id is None or origin is ClientOrderIdOrigin.NOT_BOT:
            run.manual.append(order.exchange_order_id)
            # ТЗ §11.4 рядок 3: не чіпати, сповіщення (CRITICAL іде в Telegram, `app/notify/`).
            _LOG.warning(self._ev("manual_order"), bot_symbol=order.symbol in bot_symbols, **log)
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
                _LOG.critical(self._ev("order_other_account"), order_id=str(row.id), **log)
                run.anomaly(Anomaly.ORDER_OTHER_ACCOUNT)
            elif row.state in _NEVER_ON_EXCHANGE:
                # «Не відправлено» / «не знайдено → REJECTED», а біржа ордер має: можлива подвійна позиція.
                _LOG.critical(self._ev("order_contradicts_state"), order_id=str(row.id), state=row.state, **log)
                run.anomaly(Anomaly.ORDER_CONTRADICTS_STATE)
            elif exchange_target(order.status) is None:
                _LOG.critical(self._ev("order_unknown_status"), order_id=str(row.id), state=row.state, **log)
                run.anomaly(Anomaly.ORDER_UNKNOWN_STATUS)
            return
        if exchange_target(order.status) is None:
            _LOG.critical(self._ev("orphan_unknown_status"), **log)
            run.anomaly(Anomaly.ORDER_UNKNOWN_STATUS)
            return
        await self._import_orphan(run, order, client_order_id, reason=self._ev("open_order"))

    def _foreign(self, run: PassState, client_order_id: str, log: Mapping[str, object]) -> None:
        if client_order_id not in run.foreign:
            run.foreign.append(client_order_id)
        # ТЗ §11.4 рядок 2: акаунт торгується з іншого комп'ютера; ордер не чіпати. CRITICAL — один на прохід
        # (`foreign_host_orders`, разом із паузою ботів).
        _LOG.warning("foreign_host_order", host_id=run.host_id, **log)

    async def _import_orphan(self, run: PassState, order: ExchangeOrder, client_order_id: str, *, reason: str) -> bool:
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
            _LOG.warning(self._ev("orphan_already_recorded"), account_id=str(self._account_id), **order_log(order))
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
            **order_log(order),
        )
        return True

    async def _pause_for_foreign(self, run: PassState) -> None:
        """Ордери іншого комп'ютера → усі боти акаунта (крім `STOPPED`) `PAUSED` (`FOREIGN_HOST_ORDERS`)."""
        if len(run.foreign) == run.foreign_paused:
            return  # нових ордерів іншого комп'ютера немає: пауза вже записана в цьому проході
        changes = await self._add_reason(_FOREIGN_REASON, bot=None)
        _LOG.critical(
            "foreign_host_orders",
            account_id=str(self._account_id),
            client_order_ids=list(run.foreign),
            paused_bots=[str(change.bot_id) for change in changes],
            hint="акаунт торгується з іншого комп'ютера (allowed_host_id); ордери не чіпаються, зняти паузу — вручну",
        )
        run.foreign_paused = len(run.foreign)

    async def _add_reason(self, reason: str, *, bot: uuid.UUID | None) -> list[BotStatusChange]:
        """Причина паузи боту `bot` або (`None`) усім ботам акаунта, крім `STOPPED`; окрема транзакція, повтор гонки."""
        for attempt in range(1, _PAUSE_WRITE_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    if bot is None:
                        bot_ids = list(
                            (
                                await session.scalars(
                                    select(Bot.id).where(Bot.account_id == self._account_id, Bot.status != "STOPPED")
                                )
                            ).all()
                        )
                    else:
                        bot_ids = [bot]
                    changes = [await add_pause_reason(session, bot_id, reason) for bot_id in sorted(bot_ids)]
                return [change for change in changes if change is not None]
            except (BotStatusConflict, DBAPIError) as exc:
                if not _retryable(exc, _RETRYABLE_SQLSTATES) or attempt == _PAUSE_WRITE_ATTEMPTS:
                    raise
        raise AssertionError("недосяжно")  # pragma: no cover

    async def _tx(self, work: Callable[[AsyncSession], Awaitable[_T]]) -> _T:
        """Транзакція запису позиції: повтор при `40P01`/`40001`/`55P03`/`23505` (гонка з PPM)."""
        for attempt in range(1, _TX_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    return await work(session)
            except DBAPIError as exc:
                if not _retryable(exc, _POSITION_RETRYABLE_SQLSTATES) or attempt == _TX_ATTEMPTS:
                    raise
                _LOG.warning(
                    self._ev("tx_retry"), account_id=str(self._account_id), sqlstate=getattr(exc.orig, "sqlstate", None)
                )
        raise AssertionError("недосяжно")  # pragma: no cover

    async def _open_orders(self, run: PassState, *, bot_symbols: set[str]) -> None:
        """Крок 3: відкриті ордери біржі, потім стан відомих ордерів, яких серед відкритих немає."""
        snapshot_ms = now_ms()
        open_orders = await self._adapter.fetch_open_orders(priority=RequestPriority.RECONCILE)
        for order in open_orders:
            await self._classify_open_order(run, order, bot_symbols=bot_symbols)
        await self._pause_for_foreign(run)
        await self._known_orders(run, open_orders, snapshot_ms=snapshot_ms)

    async def _known_orders(self, run: PassState, open_orders: Iterable[ExchangeOrder], *, snapshot_ms: int) -> None:
        """Стан відомих ордерів (T4.5): ордер, активний у БД, а серед відкритих на біржі його немає (кадр WS загубився).
        Лише ордери, створені до знімка відкритих: новіший біржа могла ще не показати."""
        open_ids = {order.exchange_order_id for order in open_orders}
        open_cids = {order.client_order_id for order in open_orders if order.client_order_id is not None}
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Order.id, Order.client_order_id, Order.exchange_order_id, Order.symbol)
                    .where(
                        Order.account_id == self._account_id,
                        Order.state.in_(_KNOWN_ACTIVE),
                        Order.client_order_id.is_not(None),
                        Order.created_at_ms < snapshot_ms,
                    )
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        for order_id, client_order_id, exchange_order_id, symbol in rows:
            if exchange_order_id in open_ids or client_order_id in open_cids:
                continue
            await self._known_order(run, order_id, client_order_id=client_order_id, symbol=symbol)

    async def _known_order(self, run: PassState, order_id: uuid.UUID, *, client_order_id: str, symbol: str) -> None:
        log = {"account_id": str(self._account_id), "order_id": str(order_id), "client_order_id": client_order_id}
        found = await self._adapter.fetch_order_by_client_id(
            priority=RequestPriority.RECONCILE, symbol=symbol, client_order_id=client_order_id
        )
        if found is None:
            # Ордер прийнятий біржею (є id біржі), а тепер вона його не знає: факт суперечить БД — рішення людини.
            _LOG.critical(self._ev("known_order_missing"), symbol=symbol, **log)
            run.anomaly(Anomaly.KNOWN_ORDER_MISSING)
            return
        if not await self._apply_known(run, order_id, found):
            return
        if found.filled_qty <= await self._filled_qty(order_id):
            return
        # Біржа показує більше виконаного, ніж fills у БД: адресне дозавантаження символу (як для `OrderUpdate`).
        await self._backfill_from(run, start_ms=max(0, found.created_at_ms - FILL_BACKFILL_OVERLAP_MS), symbol=symbol)
        if found.status is ExchangeOrderStatus.FILLED and found.reduce_only:
            # Урізаний вихід закриває сам статус, коли fills досягли `qty` біржі (рішення 0035).
            await self._apply_known(run, order_id, found)
        recorded = await self._filled_qty(order_id)
        if found.filled_qty > recorded:
            _LOG.critical(
                self._ev("known_order_fills_lag"),
                filled_qty=str(recorded),
                exchange_filled_qty=str(found.filled_qty),
                **(order_log(found) | log),
            )
            run.anomaly(Anomaly.ORDER_FILLS_LAG)

    async def _apply_known(self, run: PassState, order_id: uuid.UUID, found: ExchangeOrder) -> bool:
        """Факт біржі про відомий ордер — правилом `OrderUpdate` (`REST`). `False` — аномалія (звірка невдала)."""
        for attempt in range(1, _ORDER_APPLY_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    outcome = await apply_exchange_order(
                        session,
                        account_id=self._account_id,
                        order=found,
                        source="REST",
                        reason=self._ev("order_reconcile"),
                    )
                break
            except OrderConflict:
                if attempt == _ORDER_APPLY_ATTEMPTS:
                    raise
        if outcome is OrderApplyOutcome.ANOMALY:
            run.anomaly(
                Anomaly.ORDER_UNKNOWN_STATUS if exchange_target(found.status) is None else Anomaly.KNOWN_ORDER_MISMATCH
            )
            return False
        if outcome is OrderApplyOutcome.APPLIED and order_id not in run.known_orders:
            run.known_orders.append(order_id)
        return True

    async def _filled_qty(self, order_id: uuid.UUID) -> Decimal:
        async with self._sessions() as session:
            return (await session.execute(select(Order.filled_qty).where(Order.id == order_id))).scalar_one()

    # --- крок 4 (спільне: невідправлені входи) ---

    async def _close_created_entries(self, run: PassState, *, created_before_ms: int, exits: bool) -> None:
        """`CREATED`-входи, створені раніше за `created_before_ms`, → `NOT_SENT` (`submit_order` без допуску: допуск
        живе лише в пам'яті процесу й секунди, рішення 0036). `exits` — `CREATED`-виходи лише логуються (рішення звірки
        чи PPM, не автоматична відправка); без нього виходи не вибираються."""
        query = select(
            Order.id, Order.client_order_id, Order.state, Order.version, Order.reduce_only, Order.symbol
        ).where(
            Order.account_id == self._account_id,
            Order.state == "CREATED",
            Order.created_at_ms < created_before_ms,
        )
        if not exits:
            query = query.where(Order.reduce_only.is_(False))
        async with self._sessions() as session:
            rows = (await session.execute(query.order_by(Order.created_at_ms, Order.id))).all()
        for row in rows:
            log = {"account_id": str(self._account_id), "order_id": str(row.id), "symbol": row.symbol}
            if row.reduce_only:
                # Вихід без допуску: рішення звірки (крок 6) або PPM, не автоматична відправка намірів попереднього
                # процесу.
                _LOG.warning(self._ev("created_exit_left"), client_order_id=row.client_order_id, **log)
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
                reconcile=self._stream.trigger,
            )
            if result.outcome is SubmitOutcome.NOT_SENT:
                run.not_sent.append(row.id)
                _LOG.warning(self._ev("created_entry_not_sent"), client_order_id=row.client_order_id, **log)
            elif result.outcome is not SubmitOutcome.ALREADY_RESOLVED:
                # Без допуску `begin_submission` вхід не відправляє (рішення 0036): інший результат — дефект.
                _LOG.critical(
                    self._ev("created_entry_not_closed"),
                    client_order_id=row.client_order_id,
                    outcome=result.outcome,
                    **log,
                )
                run.anomaly(Anomaly.CREATED_ENTRY_NOT_CLOSED)

    # --- крок 5 (спільне: дозавантаження за вікном і сироти, знайдені за fills) ---

    async def _backfill_from(self, run: PassState, *, start_ms: int, symbol: str | None) -> None:
        """Дозавантаження від `start_ms` (акаунт чи символ) і раунди сирот, знайдених за fills."""
        unknown = await self._backfill_window(run, start_ms=start_ms, symbol=symbol)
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
                self._ev("orphan_fills_unresolved"),
                account_id=str(self._account_id),
                symbols=sorted(run.orphan_since),
                rounds=ORPHAN_BACKFILL_ROUNDS,
            )
            run.anomaly(Anomaly.ORPHAN_FILLS_UNRESOLVED)

    async def _backfill_window(self, run: PassState, *, start_ms: int, symbol: str | None) -> list[ExchangeFill]:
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
                self._ev("fills_not_recorded"),
                account_id=str(self._account_id),
                symbol=symbol,
                failed=list(exc.failed),
            )
            run.anomaly(Anomaly.FILL_INGEST_FAILED)
            return unknown
        if result.contradictions:
            # Ордер, знайдений після `REJECTED` (чи `CREATED`), — лише через fills: позиція могла відкритися.
            _LOG.critical(
                self._ev("fills_contradict_orders"),
                account_id=str(self._account_id),
                symbol=symbol,
                contradictions=result.contradictions,
            )
            run.anomaly(Anomaly.FILL_CONTRADICTS_ORDER)
        _LOG.info(
            self._ev("fills_backfilled"),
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

    async def _settle_unknown(self, run: PassState, fills: Iterable[ExchangeFill]) -> None:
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
                    _LOG.warning(self._ev("manual_fill"), exchange_order_id=fill.exchange_order_id, **log)
                continue
            if not self._ours(fill):
                self._foreign(run, client_order_id, log)
                continue
            found = await self._adapter.fetch_order_by_client_id(
                priority=RequestPriority.RECONCILE, symbol=fill.symbol, client_order_id=client_order_id
            )
            if found is None:
                # Біржа віддала виконання, але не ордер (історія відрізана?): позицію звірить крок 6, факт — людині.
                _LOG.critical(self._ev("orphan_fill_without_order"), exec_id=fill.exec_id, **log)
                run.anomaly(Anomaly.ORPHAN_FILL_WITHOUT_ORDER)
                continue
            if exchange_target(found.status) is None:
                _LOG.critical(self._ev("orphan_unknown_status"), **order_log(found), account_id=str(self._account_id))
                run.anomaly(Anomaly.ORDER_UNKNOWN_STATUS)
                continue
            if await self._import_orphan(run, found, client_order_id, reason=self._ev("unknown_order_fill")):
                run.orphan_window(found.symbol, min(found.created_at_ms, fill.ts_ms))
            else:
                # Ордер з'явився в БД між дозавантаженням і імпортом — його fills треба дописати ще раз.
                run.orphan_window(fill.symbol, fill.ts_ms)

    # --- крок 6 ---

    async def _positions(self, run: PassState) -> None:
        await self._adopt_unlinked(run, symbol=None)
        exchange = {
            position.symbol: position
            for position in await self._adapter.fetch_positions(priority=RequestPriority.RECONCILE)
        }
        async with self._sessions() as session:
            db_open = list(
                await session.scalars(
                    select(Position)
                    .where(Position.account_id == self._account_id, Position.status == "OPEN")
                    .order_by(Position.symbol)
                )
            )
        matched: dict[str, Position] = {}
        for position in db_open:
            if position.symbol in exchange:
                matched[position.symbol] = position
            else:
                await self._close_missing(run, position)
        for symbol in sorted(exchange):
            current = matched.get(symbol)
            if current is None:
                await self._unknown_position(run, exchange[symbol])
            else:
                await self._compare_position(run, current, exchange[symbol])
        await self._stopped_bot_positions(run)

    def _check(self, run: PassState, symbol: str, *, reason: str) -> None:
        """«PPM негайно» (ТЗ §11.4): перевірка/постановка SL символу в черзі PPM."""
        if symbol not in run.checks:
            run.checks.append(symbol)
        if self._protection is not None:
            self._protection.check_symbol(symbol, reason=reason)
        elif not run.protection_missing_logged:
            # Без PPM «негайно виставити SL» (ТЗ §11.4, рядок 7) нікому: дефект підключення (T5.1), не мовчати.
            run.protection_missing_logged = True
            _LOG.critical(
                self._ev("protection_not_connected"),
                account_id=str(self._account_id),
                symbol=symbol,
                reason=reason,
                hint="PPM акаунта не передано звірці: SL позицій ніхто не ставить",
            )

    async def _adopt_unlinked(self, run: PassState, *, symbol: str | None) -> None:
        """Входи з fills без позиції (`unlinked_entries`, той самий предикат, що в PPM і `RiskGate`) → позиція з fills
        (`apply_fill`, як `ProtectionManager._adopt_entries`). Сирота без бота — `PositionAnomaly`: CRITICAL, її
        позиція на біржі далі — невідома."""
        query = unlinked_entries(self._account_id).with_only_columns(Order.id, Order.symbol, Order.bot_id)
        if symbol is not None:
            query = query.where(Order.symbol == symbol)
        async with self._sessions() as session:
            rows = (await session.execute(query.order_by(Order.created_at_ms, Order.id))).all()
        for order_id, order_symbol, bot_id in rows:
            log = {"account_id": str(self._account_id), "symbol": order_symbol, "order_id": str(order_id)}
            try:
                change = await self._tx(functools.partial(self._apply_entry, order_id=order_id))
            except PositionAnomaly as exc:
                if order_id in run.entry_anomalies:
                    continue
                run.entry_anomalies.add(order_id)
                _LOG.critical(self._ev("entry_without_position"), problem=str(exc), bot_id=_str(bot_id), **log)
                if bot_id is not None:
                    # Вхід бота, що не вкладається в позицію бота: розмір позиції не з'ясований.
                    run.anomaly(Anomaly.ENTRY_WITHOUT_POSITION)
                continue
            if change is None:
                continue
            _LOG.warning(self._ev("entry_position_created"), position_id=str(change.position_id), **log)
            if change.needs_backfill:
                _LOG.critical(self._ev("position_fills_inconsistent"), position_id=str(change.position_id), **log)
                run.anomaly(Anomaly.POSITION_FILLS_INCONSISTENT)
            if not change.closed:
                self._check(run, order_symbol, reason=self._ev("entry_adopted"))

    async def _apply_entry(self, session: AsyncSession, *, order_id: uuid.UUID) -> PositionChange | None:
        return await apply_fill(session, account_id=self._account_id, order_id=order_id)

    async def _refresh(
        self, session: AsyncSession, position_id: uuid.UUID, *, finalize_flip: bool = False
    ) -> PositionChange | None:
        position = await lock_position(session, position_id)
        if position.status != "OPEN":
            return None
        return await refresh_position(session, position, finalize_flip=finalize_flip)

    async def _close_externally(
        self, session: AsyncSession, position_id: uuid.UUID
    ) -> tuple[PositionChange, bool] | None:
        """`(зміна, зовнішнє)`: потік міг записати fill виходу після останнього перерахунку — тоді, під тим самим
        блокуванням, позицію закривають fills (`False`), а не `CLOSED_EXTERNALLY`."""
        position = await lock_position(session, position_id)
        if position.status != "OPEN":
            return None
        change = await refresh_position(session, position, finalize_flip=True)
        if change.closed:
            return change, False
        position = await lock_position(session, position_id)
        return await close_externally(session, position, closed_at_ms=now_ms()), True

    async def _exchange_position(self, symbol: str) -> ExchangePosition | None:
        """Свіже читання позиції символу: рішення «закрити запис» чи «невідома позиція» не спирається на знімок, взятий
        до дозавантаження й пауз (рев'ю T4.4)."""
        positions = await self._adapter.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[symbol])
        return next((position for position in positions if position.symbol == symbol), None)

    async def _close_missing(self, run: PassState, position: Position) -> None:
        """Позиція в БД, на біржі немає (ТЗ §11.4): закрити з fills; fills не закривають — `CLOSED_EXTERNALLY`."""
        symbol = position.symbol
        log = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(position.id)}
        start = max(0, position.opened_at_ms - FILL_BACKFILL_OVERLAP_MS)
        await self._backfill_from(run, start_ms=start, symbol=symbol)
        change = await self._tx(lambda session: self._refresh(session, position.id))
        if change is not None and not change.closed:
            # Журнал виконань біржі відстає від угоди (T3.7): чекаємо лаг і дозавантажуємо ще раз, а розворот (виходи
            # більші за входи) фіналізуємо лише після цього дозавантаження.
            _LOG.warning(self._ev("position_flat_on_exchange_open_by_fills"), lag_ms=EXECUTIONS_LAG_MS, **log)
            await self._sleeper(EXECUTIONS_LAG_MS)
            await self._backfill_from(run, start_ms=start, symbol=symbol)
            change = await self._tx(lambda session: self._refresh(session, position.id, finalize_flip=True))
        if change is None:
            _LOG.info(self._ev("position_closed_meanwhile"), **log)
            return
        if change.closed:
            self._closed_by_fills(run, change, log)
            return
        fresh = await self._exchange_position(symbol)
        if fresh is not None:
            # Позиція з'явилась на біржі після знімка (вхід виконався, знімок неповний): звіряти, а не закривати.
            _LOG.warning(self._ev("position_reappeared_on_exchange"), **log)
            await self._compare_position(run, await self._load_position(position.id), fresh)
            return
        if Anomaly.FILL_INGEST_FAILED in run.anomalies:
            # Fill виходу міг не записатись: `CLOSED_EXTERNALLY` назавжди зафіксував би неповний PnL. Лишаємо `OPEN`
            # (PPM повторює дозавантаження), звірка невдала.
            _LOG.critical(self._ev("position_left_open_fills_not_recorded"), **log)
            run.anomaly(Anomaly.POSITION_LEFT_OPEN)
            return
        result = await self._tx(lambda session: self._close_externally(session, position.id))
        if result is None:
            _LOG.info(self._ev("position_closed_meanwhile"), **log)
            return
        closed, external = result
        if not external:
            self._closed_by_fills(run, closed, log)
            return
        run.closed_externally.append(position.id)
        self._check(run, symbol, reason=self._ev("position_closed"))
        closed_row = await self._load_position(position.id)
        _LOG.critical(
            "position_closed_externally",
            bot_id=str(position.bot_id),
            realized_pnl=None if closed_row.realized_pnl is None else str(closed_row.realized_pnl),
            qty=str(closed_row.qty),
            hint="біржа позиції не бачить, а fills її не закривають: PnL — лише з завантажених fills; перевірте "
            "історію угод на біржі",
            **log,
        )

    def _closed_by_fills(self, run: PassState, change: PositionChange, log: Mapping[str, object]) -> None:
        run.closed.append(change.position_id)
        # PPM міг тримати «захист погіршений» символу (T4.3): перевірка порожнього символу його знімає.
        self._check(run, change.symbol, reason=self._ev("position_closed"))
        _LOG.info(self._ev("position_closed_by_fills"), flipped=change.flipped, closed_at_ms=change.closed_at_ms, **log)
        if change.flipped:
            # Біржа позиції не бачить, а fills показують розворот: бракує fills (входу) — облік неузгоджений.
            _LOG.critical(self._ev("position_flipped"), **log)
            run.anomaly(Anomaly.POSITION_FILLS_INCONSISTENT)

    async def _load_position(self, position_id: uuid.UUID) -> Position:
        async with self._sessions() as session:
            return (await session.execute(select(Position).where(Position.id == position_id))).scalar_one()

    async def _unknown_position(self, run: PassState, exchange: ExchangePosition) -> None:
        """Позиція на біржі, якої немає в БД (ТЗ §11.4): не усиновлюється; символ ботів — пауза й рішення людини."""
        symbol = exchange.symbol
        # PPM чи вхід без позиції могли щойно дати позицію символу: спершу усиновити входи й перечитати.
        await self._adopt_unlinked(run, symbol=symbol)
        async with self._sessions() as session:
            current = (
                await session.execute(
                    select(Position).where(
                        Position.account_id == self._account_id, Position.symbol == symbol, Position.status == "OPEN"
                    )
                )
            ).scalar_one_or_none()
            bots = (
                await session.execute(
                    select(Bot.id, Bot.status).where(Bot.account_id == self._account_id, Bot.symbol == symbol)
                )
            ).all()
        if current is not None:
            await self._compare_position(run, current, exchange)
            return
        fresh = await self._exchange_position(symbol)
        if fresh is None:
            # Позицію закрили (SL біржі, PPM) після знімка: паузи `UNKNOWN_POSITION` (лише вручну) не потрібно.
            _LOG.info(self._ev("unknown_position_gone"), account_id=str(self._account_id), symbol=symbol)
            return
        exchange = fresh
        run.unknown_positions.append(symbol)
        log = {
            "account_id": str(self._account_id),
            "symbol": symbol,
            "side": exchange.side.value,
            "qty": str(exchange.qty),
            "stop_loss": None if exchange.stop_loss is None else str(exchange.stop_loss),
        }
        active = [bot_id for bot_id, status in bots if status != "STOPPED"]
        if active:
            changes = await self._add_reason(_UNKNOWN_POSITION_REASON, bot=active[0])
            _LOG.critical(
                "unknown_position",
                paused_bots=[str(change.bot_id) for change in changes],
                bot_id=str(active[0]),
                hint="позиція на біржі, якої бот не відкривав: не усиновлюється; рішення людини (UI — T6.2)",
                **log,
            )
        elif bots:
            _LOG.critical(
                "unknown_position",
                hint="позиція на символі зупиненого бота, якої немає в БД: рішення людини",
                **log,
            )
        else:
            _LOG.warning(self._ev("manual_position"), **log)

    async def _compare_position(self, run: PassState, current: Position, exchange: ExchangePosition) -> None:
        """Позиція є і в БД, і на біржі: сторона, розмір (лише з fills), SL (ТЗ §11.4)."""
        symbol = current.symbol
        log = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(current.id)}
        if exchange.side.value != current.side:
            _LOG.critical(
                self._ev("position_side_mismatch"), db_side=current.side, exchange_side=exchange.side.value, **log
            )
            run.anomaly(Anomaly.POSITION_SIDE_MISMATCH)
            self._check(run, symbol, reason=self._ev("side_mismatch"))
            return
        run.matched.append((current.id, current.bot_id, symbol, exchange.leverage))
        if exchange.qty != current.qty:
            await self._backfill_from(
                run, start_ms=max(0, current.opened_at_ms - FILL_BACKFILL_OVERLAP_MS), symbol=symbol
            )
            change = await self._tx(lambda session: self._refresh(session, current.id))
            db_qty = None if change is None or change.closed or change.needs_backfill else change.qty
            if db_qty != exchange.qty:
                # Рішення 0039: розмір у БД — лише з fills; біржу не «приймаємо». SL перевіряє PPM.
                _LOG.critical(
                    self._ev("position_size_mismatch"),
                    db_qty=None if db_qty is None else str(db_qty),
                    exchange_qty=str(exchange.qty),
                    **log,
                )
                run.anomaly(Anomaly.POSITION_SIZE_MISMATCH)
                self._check(run, symbol, reason=self._ev("size_mismatch"))
                return
            _LOG.info(self._ev("position_size_fixed_by_fills"), qty=str(db_qty), **log)
        if exchange.stop_loss is None:
            _LOG.critical(self._ev("position_without_stop_loss"), **log)
            run.anomaly(Anomaly.POSITION_WITHOUT_SL)
            self._check(run, symbol, reason=self._ev("no_stop_loss"))
            return
        if current.protection_status != PROTECTED:
            self._check(run, symbol, reason=self._ev("protection_unconfirmed"))

    async def _stopped_bot_positions(self, run: PassState) -> None:
        """`OPEN`-позиція `STOPPED`-бота (T0.4: пізній fill БД дозволяє) — CRITICAL; активний бот символу —
        `UNKNOWN_POSITION`, без нього бот позиції → `ERROR`."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Position.id, Position.symbol, Position.bot_id)
                    .join(Bot, Bot.id == Position.bot_id)
                    .where(Position.account_id == self._account_id, Position.status == "OPEN", Bot.status == "STOPPED")
                    .order_by(Position.symbol)
                )
            ).all()
        for position_id, symbol, bot_id in rows:
            run.stopped_bot_positions.append(position_id)
            log = {
                "account_id": str(self._account_id),
                "symbol": symbol,
                "position_id": str(position_id),
                "bot_id": str(bot_id),
            }
            async with self._sessions() as session:
                active = (
                    await session.execute(
                        select(Bot.id).where(
                            Bot.account_id == self._account_id, Bot.symbol == symbol, Bot.status != "STOPPED"
                        )
                    )
                ).scalar_one_or_none()
            if active is not None:
                await self._add_reason(_UNKNOWN_POSITION_REASON, bot=active)
                _LOG.critical(
                    "stopped_bot_position",
                    active_bot_id=str(active),
                    hint="позиція зупиненого бота на символі активного: активний бот на паузі, рішення людини",
                    **log,
                )
            else:
                try:
                    async with self._sessions() as session, session.begin():
                        await mark_stopped_position_error(session, bot_id)
                except IntegrityError:
                    # Між перевіркою й записом на символі з'явився активний бот (`uq_bots_account_id_symbol_active`).
                    _LOG.critical("stopped_bot_position_unresolved", **log)
                    run.anomaly(Anomaly.STOPPED_BOT_POSITION_UNRESOLVED)
                    self._check(run, symbol, reason=self._ev("stopped_bot_position"))
                    continue
                _LOG.critical(
                    "stopped_bot_position",
                    hint="позиція зупиненого бота: бот ERROR, вихід — вручну після аналізу",
                    **log,
                )
            self._check(run, symbol, reason=self._ev("stopped_bot_position"))

    # --- крок 7 ---

    async def _leverage(self, run: PassState) -> None:
        fixed: set[uuid.UUID] = set()
        for position_id, bot_id, symbol, exchange_leverage in run.matched:
            log = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(position_id)}
            async with self._sessions() as session:
                bot_status = (await session.execute(select(Bot.status).where(Bot.id == bot_id))).scalar_one()
            # Знизити плече — лише менший ризик: і для бота в `ERROR`/`EMERGENCY_STOP` (рев'ю T4.4); паузу пишемо
            # лише активному боту.
            trade = await self._trade_leverage(position_id)
            if trade is None:
                _LOG.warning(self._ev("leverage_unknown"), exchange_leverage=str(exchange_leverage), **log)
                continue
            if exchange_leverage <= trade:
                if exchange_leverage < trade:
                    # Підняти = збільшити ризик (рішення 0039): лише лог.
                    _LOG.info(
                        self._ev("leverage_below_trade"),
                        exchange_leverage=str(exchange_leverage),
                        trade=str(trade),
                        **log,
                    )
                fixed.add(bot_id)
                continue
            try:
                await self._adapter.set_leverage(priority=RequestPriority.RECONCILE, symbol=symbol, leverage=trade)
            except ExchangeError as exc:
                run.leverage_mismatch.append(symbol)
                if bot_status in _ACTIVE_BOT:
                    await self._add_reason(_LEVERAGE_REASON, bot=bot_id)
                _LOG.critical(
                    "leverage_mismatch",
                    exchange_leverage=str(exchange_leverage),
                    trade=str(trade),
                    error_type=type(exc).__name__,
                    bot_id=str(bot_id),
                    bot_status=bot_status,
                    hint="плече біржі вище за плече угоди, знизити не вдалося: активний бот PAUSED (LEVERAGE_MISMATCH)",
                    **log,
                )
                continue
            run.leverage_lowered.append(symbol)
            fixed.add(bot_id)
            _LOG.warning(
                self._ev("leverage_lowered"), exchange_leverage=str(exchange_leverage), trade=str(trade), **log
            )
        run.leverage_fixed |= fixed
        await self._clear_leverage_reason(fixed, statuses=self._leverage_clear_statuses)

    async def _trade_leverage(self, position_id: uuid.UUID) -> Decimal | None:
        """Плече угоди: найменше `details.leverage` допусків `RiskGate` (`decision_log` `RISK`/`APPROVE`) входів позиції
        (T2.2: розмір міг знизити плече заради відстані до ліквідації). Немає (сирота) — `None`."""
        async with self._sessions() as session:
            details = (
                await session.scalars(
                    select(DecisionLog.details)
                    .join(Order, Order.id == DecisionLog.order_id)
                    .where(
                        Order.position_id == position_id,
                        Order.reduce_only.is_(False),
                        DecisionLog.stage == "RISK",
                        DecisionLog.decision == "APPROVE",
                    )
                )
            ).all()
        values: list[Decimal] = []
        for item in details:
            raw = None if item is None else item.get("leverage")
            try:
                value = Decimal(str(raw))
            except InvalidOperation:
                continue
            if value.is_finite() and value > 0:
                values.append(value)
        return min(values) if values else None

    async def _clear_leverage_reason(self, fixed: set[uuid.UUID], *, statuses: tuple[str, ...]) -> None:
        """`LEVERAGE_MISMATCH` знімається автоматично після успішного виправлення (ТЗ §6.1): у бота позиція з плечем
        не вище за угоду або позиції немає. `statuses` — лише боти в цих статусах: `PAUSED` → `RUNNING` не можна
        повертати в проході, який ще може не підтвердитись (`_leverage_clear_statuses`)."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Bot.id, Bot.symbol).where(
                        Bot.account_id == self._account_id,
                        Bot.status.in_(statuses),
                        Bot.pause_reasons.contains([_LEVERAGE_REASON]),
                    )
                )
            ).all()
            open_bots = set(
                (
                    await session.scalars(
                        select(Position.bot_id).where(
                            Position.account_id == self._account_id, Position.status == "OPEN"
                        )
                    )
                ).all()
            )
        for bot_id, symbol in rows:
            if bot_id in open_bots and bot_id not in fixed:
                continue
            async with self._sessions() as session, session.begin():
                change = await remove_pause_reason(session, bot_id, _LEVERAGE_REASON)
            if change is not None:
                _LOG.info(
                    self._ev("leverage_mismatch_cleared"),
                    account_id=str(self._account_id),
                    bot_id=str(bot_id),
                    symbol=symbol,
                )

    # --- кроки 9–10 ---

    async def _record_reconcile_time(self) -> bool:
        """`system_state.last_reconcile_at_ms` (лише вперед; `RiskGate` п. 6). Інші поля, зокрема `risk_status`, не
        змінюються. `False` — рядка `system_state` немає (CRITICAL)."""
        now = now_ms()
        async with self._sessions() as session, session.begin():
            written = (
                await session.execute(
                    update(SystemState)
                    .where(SystemState.account_id == self._account_id)
                    .values(last_reconcile_at_ms=func.greatest(func.coalesce(SystemState.last_reconcile_at_ms, 0), now))
                    .returning(SystemState.account_id)
                )
            ).scalar_one_or_none()
        if written is None:
            _LOG.critical(self._ev("no_system_state"), account_id=str(self._account_id))
            return False
        return True

    async def _resume(
        self, statuses: tuple[str, ...], *, generation: Callable[[], bool] | None = None
    ) -> tuple[uuid.UUID, ...]:
        """Вихід ботів у `statuses` (`STARTING` / `RECONCILING`) за умовами Б1 §4: звірку підтверджено (викликач),
        годинник дозволяє входи акаунта, у бота немає `SUBMITTING`/`SUBMISSION_UNKNOWN`.

        `generation` — «покоління звірки досі те, яке підтвердив прохід» (Б1 §4, рев'ю T4.0). Перевіряється перед
        записом кожного бота (змінилось — далі нікого не випускаємо) і після коміту: тригер, що встиг між перевіркою й
        записом, міг не побачити бота (він ще `RECONCILING`), тож бот повертається в `RECONCILING` тут. Вікно між
        перевіркою й записом закриває ще й `RiskGate` (п. 1: підтверджене покоління = поточне)."""
        scope = str(self._account_id)
        clock = self._clock.state(scope)
        if not clock.entries_allowed:
            _LOG.warning(
                self._ev("clock_blocks_entries"),
                account_id=scope,
                reasons=[str(reason) for reason in clock.block_reasons],
                hint=f"боти лишаються {'/'.join(statuses)}, поки годинник не підтверджено",
            )
            return ()
        async with self._sessions() as session:
            bot_ids = (
                await session.scalars(
                    select(Bot.id).where(Bot.account_id == self._account_id, Bot.status.in_(statuses)).order_by(Bot.id)
                )
            ).all()
        resumed: list[uuid.UUID] = []
        for bot_id in bot_ids:
            if generation is not None and not generation():
                _LOG.warning(self._ev("resume_generation_changed"), account_id=scope, bot_id=str(bot_id))
                break
            async with self._sessions() as session, session.begin():
                unresolved = (
                    await session.execute(
                        select(func.count())
                        .select_from(Order)
                        .where(Order.bot_id == bot_id, Order.state.in_(_UNRESOLVED))
                    )
                ).scalar_one()
                if unresolved:
                    _LOG.warning(self._ev("bot_has_unresolved_orders"), account_id=scope, bot_id=str(bot_id))
                    continue
                change = await resume_from_reconcile(session, bot_id)
            if change is not None and generation is not None and not generation():
                # Тригер між перевіркою й комітом: його запис статусів міг пройти раніше за наш (бот ще був
                # `RECONCILING`), тож повертаємо бота сам.
                await self._back_to_reconciling(bot_id)
                break
            if change is not None:
                resumed.append(bot_id)
                _LOG.info(
                    f"bot_resumed_after_{self._kind}_reconcile",
                    account_id=scope,
                    bot_id=str(bot_id),
                    status=change.status_after,
                    pause_reasons=list(change.reasons_after),
                )
        return tuple(resumed)

    async def _back_to_reconciling(self, bot_id: uuid.UUID) -> None:
        for attempt in range(1, _PAUSE_WRITE_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    await mark_reconciling(session, bot_id)
            except (BotStatusConflict, DBAPIError) as exc:
                if not _retryable(exc, _RETRYABLE_SQLSTATES) or attempt == _PAUSE_WRITE_ATTEMPTS:
                    raise
                continue
            _LOG.warning(
                self._ev("resume_undone"),
                account_id=str(self._account_id),
                bot_id=str(bot_id),
                hint="покоління змінилось під час виходу зі звірки: бот знову RECONCILING до наступного проходу",
            )
            return


def _retryable(exc: BaseException, sqlstates: frozenset[str]) -> bool:
    if isinstance(exc, BotStatusConflict):
        return True
    return isinstance(exc, DBAPIError) and getattr(exc.orig, "sqlstate", None) in sqlstates


async def create_exit_retry(
    sessions: async_sessionmaker[AsyncSession], retry: NewOrder, *, host_id: str, log: Mapping[str, object]
) -> OrderRef | None:
    """Записати повтор виходу (`Resolution.retry`, ТЗ §7.2 крок 5) — новий ордер з новим `clientOrderId` і тією самою
    ознакою `exit_reason`. Повтор time-stop-виходу, що вперся в частковий UNIQUE (інший живий time-stop-вихід тієї
    самої позиції вже створив виконавець акаунта, T5.3), не потрібен: warning `exit_retry_superseded` і `None`.
    Інша помилка летить далі."""
    try:
        async with sessions() as session:
            ref = await create_order(session, retry, host_id=host_id)
            await session.commit()
    except IntegrityError as exc:
        if not is_time_stop_conflict(exc):
            raise
        _LOG.warning(
            "exit_retry_superseded",
            symbol=retry.symbol,
            position_id=None if retry.position_id is None else str(retry.position_id),
            **log,
        )
        return None
    return ref


def expected_failure(exc: BaseException) -> bool:
    """Передбачений збій звірки (Б1 §6.3): біржа, програна гонка, таймаут, конфлікт блокувань — повтор."""
    if isinstance(exc, ExchangeError | OrderConflict | BotStatusConflict | TimeoutError):
        return True
    return isinstance(exc, DBAPIError) and getattr(exc.orig, "sqlstate", None) in _RETRYABLE_SQLSTATES


def _str(value: object) -> str | None:
    return None if value is None else str(value)
