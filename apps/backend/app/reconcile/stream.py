"""Супервізор приватного потоку акаунта: підписка, реконект, диспетчер подій, покоління звірки (ТЗ §11.2; T3.5).

Документ блоку — `docs/architecture/b1-trading-loop.md`, розділи 2–4, 7. Один `AccountStream` на акаунт торгового
процесу. `run()` тримає чотири задачі до скасування; будь-яке завершення `run()` скидає підключеність і піднімає
покоління (потік ніхто не читає — входів немає):
- **читач** — `adapter.subscribe_private_stream()`. Підключеність (`connected_at_ms`, монотонний час підключення) і
  покоління змінює **сам і синхронно** — на `StreamConnected` і на обриві, не чекаючи черги диспетчера. Реконект —
  backoff з jitter (`RECONNECT_BASE_MS` … `RECONNECT_CAP_MS`); серія спроб скидається лише після з'єднання, що
  протрималось `STABLE_CONNECTION_MS` («мерехтливий» потік далі нарощує backoff). Недоступність довше
  `STREAM_DOWN_ALERT_MS` — CRITICAL `private_stream_down`, не частіше разу на цей проміжок;
- **диспетчер** — FIFO-черга подій акаунта, по одній. Обробник лише записує й ставить задачу (довгі дії — PPM,
  дозавантаження, звірка); обробник, що впав, — CRITICAL і тригер звірки, черга йде далі;
- **дозавантаження fills** — окрема черга REST (`backfill_fills`), щоб WS-fill не чекав на пагінацію;
- **знімки капіталу** — `EquityRecorder.run()` (ТЗ §15: щохвилини й після fill); з `risk_monitor` — монітор лімітів
  акаунта (T4.2) оцінює кожен узгоджений знімок.

**Покоління звірки** (у пам'яті, рішення 0031): кожен тригер — `generation + 1`, `reconcile_requested` і всі боти
акаунта `RUNNING`/`PAUSED` → `RECONCILING` (`bot_status.mark_account_reconciling`; гонка OCC, `40P01`, `40001`,
`55P03` — повтор). Тригери: старт процесу (покоління 1), обрив і кожне нове підключення, аномалія fills чи ордера,
лаг fills, що не зник після дозавантаження, збій обробника, невдале дозавантаження, стрибок годинника, зупинка
супервізора. Підтверджує покоління лише звірка (T4.4, T4.5): `begin_reconcile()` до її старту, `confirm_reconciled()`
після успіху — лише якщо покоління не змінилось, потік підключений і підключився не пізніше старту звірки за
монотонним часом. `entries_confirmed` — умова `RiskGate` (T4.1). Невдалий запис статусу в БД не знімає блок:
покоління вже не підтверджене. Збій контролю годинника (`guard_clock`) блокує входи акаунта до рестарту процесу.

**Події** (розділ 3 документа блоку):
- `StreamConnected` — статуси ботів, `ClockGuard.request_recheck(reason="private_ws_reconnect")`, дозавантаження
  fills акаунта (окрема задача). Старт вікна — найраніший ще не перевірений REST: після успіху — час попереднього
  запиту мінус `FILL_BACKFILL_OVERLAP_MS`; перший раз — останній fill акаунта в БД (без нього —
  `FIRST_BACKFILL_LOOKBACK_MS`) мінус перекриття, і цей старт тримається до першого успіху. Невдале дозавантаження —
  тригер і повтор з backoff;
- `FillUpdate` — `ingest_fill(source="WS")`; новий fill — знімок капіталу й PPM символу; `UNKNOWN_ORDER`,
  `contradicts_order_state`, будь-який збій запису — тригер (CRITICAL уже в `fills`);
- `OrderUpdate` — ордер акаунта за id біржі, далі за `clientOrderId`:
  - `OPEN`/`CANCELED` — `transition_order(WS)` з актуальним ref (на першому факті — той самий id біржі); `SUBMITTING`
    + «Cancelled» (IOC без виконання раніше за відповідь REST) — `SUBMITTING → OPEN → CANCELED`; програна гонка
    (`OrderConflict`) — перечитати рядок і повторити, застарілий статус — без переходу;
  - `FILLED`/`PARTIALLY_FILLED` стан не змінюють (його ведуть fills), крім `Filled` reduceOnly-виходу, урізаного
    біржею до позиції (`order_state.truncated_exit_filled`, рішення 0035): `→ FILLED`, коли fills у БД досягли
    урізаної `qty`; інакше статус застосовується ще раз після адресного дозавантаження; `REJECTED` лишається
    `submission`;
  - якщо біржа показує виконане, а fills у БД відстають (і для ордера біржі без `orderLinkId` — спрацювання SL/TP,
    ліквідація) — після вже чергових подій адресне дозавантаження за символом; лаг лишився — тригер;
  - невідомий ордер з префіксом `tb`, розбіжність символу/сторони/`reduceOnly`/id, статус `UNKNOWN`, факт біржі про
    ордер у `CREATED`/`REJECTED` — CRITICAL і тригер; ручний ордер з власним id — пропуск (звірка, §11.4);
- `PositionUpdate` — PPM символу (T4.3); `BalanceUpdate` — лише знімок капіталу (значення кадру wallet не
  використовується: кадр несе лише змінені монети — Demo 2026-11-19, T3.7).

`ProtectionHooks` реалізує `app/protection/manager.ProtectionManager` (T4.3); без переданого (тести, до T5.1) — нічого.
Звірку за тригером виконує T4.5.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Final, Protocol

from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import monotonic_ms, now_ms
from app.core.logging import get_logger
from app.data.time_sync import ClockJump
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import ExchangeError
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    BalanceUpdate,
    ClientOrderIdOrigin,
    ExchangeOrderStatus,
    FillUpdate,
    OrderUpdate,
    PositionUpdate,
    PrivateStreamEvent,
    StreamConnected,
    client_order_id_origin,
)
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order as ExchangeOrder
from app.risk.equity import EquityRecorder
from app.risk.monitor import RiskMonitor
from app.trading.bot_status import BotStatusChange, BotStatusConflict, mark_account_reconciling
from app.trading.fills import FillIngestError, FillOutcome, FillResult, backfill_fills, ingest_fill
from app.trading.models import Fill, Order
from app.trading.order_state import (
    EXCHANGE_ID_EDGES,
    TRANSITION_SOURCES,
    OrderConflict,
    OrderRef,
    exchange_target,
    transition_order,
    truncated_exit_filled,
)

__all__ = [
    "BACKFILL_ALERT_FAILURES",
    "FILL_BACKFILL_OVERLAP_MS",
    "FIRST_BACKFILL_LOOKBACK_MS",
    "RECONNECT_BASE_MS",
    "RECONNECT_CAP_MS",
    "STABLE_CONNECTION_MS",
    "STREAM_DOWN_ALERT_MS",
    "AccountStream",
    "ClockRecheck",
    "ClockRunner",
    "EquityRequests",
    "ProtectionHooks",
    "ReconcileToken",
    "clock_jump_handler",
    "guard_clock",
]

_LOG = get_logger(__name__)

RECONNECT_BASE_MS: Final = 1_000
RECONNECT_CAP_MS: Final = 30_000
# Перекриття дозавантаження: виконання з'являється в `execution/list` із затримкою, а REST-горизонт — це час запиту.
FILL_BACKFILL_OVERLAP_MS: Final = 60_000
# Перше дозавантаження акаунта без жодного fill у БД.
FIRST_BACKFILL_LOOKBACK_MS: Final = 24 * 3_600_000
STREAM_DOWN_ALERT_MS: Final = 60_000
# З'єднання, що протрималось менше, — «мерехтливе»: обрив продовжує серію спроб (backoff і CRITICAL не скидаються).
STABLE_CONNECTION_MS: Final = 60_000
_ORDER_UPDATE_ATTEMPTS: Final = 3
# Кожні стільки невдалих повних дозавантажень поспіль — CRITICAL `fills_backfill_failing`.
BACKFILL_ALERT_FAILURES: Final = 5
# Ордер у цих станах біржа мати не може: `CREATED` — ще не відправлено, `REJECTED` — «не знайдено»/відхилено.
_NEVER_ON_EXCHANGE: Final = frozenset({"CREATED", "REJECTED"})
_RETRYABLE_SQLSTATES: Final = frozenset({"40P01", "40001", "55P03"})
_TRIGGER_WRITE_ATTEMPTS: Final = 3
_CLOCK_RECHECK_REASON: Final = "private_ws_reconnect"

SleepMs = Callable[[int], Awaitable[None]]
Jitter = Callable[[], float]


class EquityRequests(Protocol):
    """Знімки капіталу акаунта (`EquityRecorder`)."""

    def request(self) -> None: ...

    async def run(self) -> None: ...


class ClockRecheck(Protocol):
    """Частина `ClockGuard`, яку кличе супервізор."""

    def request_recheck(self, *, reason: str) -> None: ...


class ClockRunner(Protocol):
    async def run(
        self,
        *,
        on_jump: Callable[[ClockJump], Awaitable[None]] | None = None,
        sleep: SleepMs | None = None,
    ) -> None: ...


class ProtectionHooks(Protocol):
    """Задачі PPM символу (T4.3). Синхронні: лише ставлять задачу, диспетчер на захист не чекає."""

    def fill_recorded(self, *, account_id: uuid.UUID, fill: ExchangeFill, result: FillResult) -> None: ...

    def position_updated(self, *, account_id: uuid.UUID, update: PositionUpdate) -> None: ...


class _NoProtection:
    """PPM не передано (тести; торговий процес підключає `ProtectionManager` у T5.1): подій нікому обробляти."""

    def fill_recorded(self, *, account_id: uuid.UUID, fill: ExchangeFill, result: FillResult) -> None:
        return None

    def position_updated(self, *, account_id: uuid.UUID, update: PositionUpdate) -> None:
        return None


@dataclass(frozen=True, slots=True)
class ReconcileToken:
    """Квиток звірки: покоління й час старту (мс UTC — для логу; монотонний — для порівняння з підключенням)."""

    generation: int
    started_at_ms: int
    started_mono_ms: int


@dataclass(frozen=True, slots=True)
class _Lost:
    """Обрив, уже зафіксований читачем (покоління `generation`); диспетчер лише записує статуси ботів."""

    reason: str
    generation: int


@dataclass(frozen=True, slots=True)
class _Connected:
    """`StreamConnected`, уже зафіксований читачем (покоління `generation`)."""

    event: StreamConnected
    generation: int


@dataclass(frozen=True, slots=True)
class _FillCheck:
    """`OrderUpdate` показав більше виконаного, ніж fills у БД. Перевіряє диспетчер (після вже чергових подій)."""

    exchange_order_id: str
    symbol: str
    exchange_filled_qty: Decimal
    since_ms: int
    # `Filled` reduceOnly-виходу: біржа могла урізати його `qty` до позиції (T3.10). Коли fills у БД наздоженуть
    # біржу, статус застосовується ще раз — тоді він закриває ордер (`order_state.truncated_exit_filled`).
    reapply: ExchangeOrder | None = None


@dataclass(frozen=True, slots=True)
class _FullBackfill:
    pass


@dataclass(frozen=True, slots=True)
class _SymbolBackfill:
    check: _FillCheck


@dataclass(frozen=True, slots=True)
class _Backfilled:
    """Підсумок дозавантаження: `reached` — REST відповів; `failed_from_ms` — найраніший невдалий fill (його вікно
    треба повторити)."""

    reached: bool
    failed_from_ms: int | None = None


class _OrderOutcome(StrEnum):
    APPLIED = "APPLIED"
    UNCHANGED = "UNCHANGED"
    NOT_OURS = "NOT_OURS"
    ANOMALY = "ANOMALY"


_QueueItem = PrivateStreamEvent | _Connected | _Lost | _FillCheck
_BackfillItem = _FullBackfill | _SymbolBackfill


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


class AccountStream:
    """Приватний потік одного акаунта. Див. docstring модуля."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        clock: ClockRecheck,
        equity: EquityRequests | None = None,
        risk_monitor: RiskMonitor | None = None,
        protection: ProtectionHooks | None = None,
        sleep: SleepMs | None = None,
        jitter: Jitter | None = None,
    ) -> None:
        if not isinstance(account_id, uuid.UUID):
            raise TypeError("account_id має бути UUID")
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._clock = clock
        if risk_monitor is not None:
            if equity is not None:
                raise ValueError("risk_monitor підключається до власного EquityRecorder: не передавайте equity")
            if risk_monitor.account_id != account_id:
                raise ValueError("risk_monitor іншого акаунта")
            # Збій оцінки лімітів (зіпсований конфіг чи якорі) блокує входи акаунта до рестарту (Б1 §6.1).
            risk_monitor.bind_entry_block(self.block_entries)
        self._equity: EquityRequests = (
            equity
            if equity is not None
            else EquityRecorder(sessions, adapter, account_id=account_id, monitor=risk_monitor)
        )
        if equity is None and risk_monitor is None:
            # Без монітора просадка не дасть HALTED і Emergency Stop (Б1 §6.1); у торговому процесі він обов'язковий.
            _LOG.warning("risk_monitor_absent", account_id=str(account_id))
        self._protection: ProtectionHooks = protection if protection is not None else _NoProtection()
        self._sleep = sleep if sleep is not None else _sleep_ms
        self._jitter = jitter if jitter is not None else random.random
        self._queue: asyncio.Queue[_QueueItem] = asyncio.Queue()
        self._backfills: asyncio.Queue[_BackfillItem] = asyncio.Queue()
        self._busy = False
        self._backfill_busy = False
        self._full_backfill_queued = False
        self._backfill_failures = 0
        self._timers: set[asyncio.Task[None]] = set()
        self._running = False
        # Старт процесу — тригер звірки: до першої успішної звірки цього процесу входів немає.
        self._generation = 1
        self._confirmed = 0
        self._connected_at_ms: int | None = None
        self._connected_mono_ms: int | None = None
        self._rest_horizon_ms: int | None = None
        self._unverified_start_ms: int | None = None
        self._entries_blocked: str | None = None
        self.reconcile_requested = asyncio.Event()
        self.reconcile_requested.set()
        # Лок входів акаунта (`RiskGate`, Б1 §5): один на акаунт, бо супервізор — один на акаунт у процесі.
        self._entry_lock = asyncio.Lock()

    # --- стан для звірки і RiskGate ---

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    @property
    def generation(self) -> int:
        return self._generation

    @property
    def confirmed_generation(self) -> int:
        return self._confirmed

    @property
    def connected_at_ms(self) -> int | None:
        return self._connected_at_ms

    @property
    def entry_lock(self) -> asyncio.Lock:
        """Лок входів акаунта для `RiskGate`: від читання біржі до коміту write-ahead. Захист його не бере."""
        return self._entry_lock

    @property
    def idle(self) -> bool:
        """Черги порожні, диспетчер і дозавантаження нічого не обробляють."""
        return self._queue.empty() and self._backfills.empty() and not self._busy and not self._backfill_busy

    @property
    def entries_confirmed(self) -> bool:
        """Покоління звірки підтверджене цим процесом, супервізор працює, потік підключений, контроль годинника
        живий (`RiskGate` п. 1)."""
        return (
            self._running
            and self._entries_blocked is None
            and self._connected_at_ms is not None
            and self._confirmed == self._generation
        )

    def begin_reconcile(self) -> ReconcileToken:
        """Квиток звірки — до першого запиту до біржі."""
        return ReconcileToken(generation=self._generation, started_at_ms=now_ms(), started_mono_ms=monotonic_ms())

    def confirm_reconciled(self, token: ReconcileToken) -> bool:
        """Звірка за квитком успішна. Покоління підтверджується, лише якщо воно не змінилось, потік підключений і
        підключився не пізніше старту звірки за монотонним часом (стрибок системного годинника не впливає; документ
        блоку, розділ 4). Інакше — `False` і нічого не змінюється."""
        if type(token) is not ReconcileToken:
            raise TypeError("token має бути ReconcileToken")
        connected = self._connected_mono_ms
        if (
            self._entries_blocked is not None
            or token.generation != self._generation
            or self._connected_at_ms is None
            or connected is None
            or connected > token.started_mono_ms
        ):
            return False
        self._confirmed = max(self._confirmed, token.generation)
        return True

    def block_entries(self, reason: str) -> None:
        """Входи акаунта заблоковано до рестарту процесу (напр., зупинився контроль годинника)."""
        self._entries_blocked = reason

    async def trigger(self, reason: str) -> None:
        """Тригер звірки: нове покоління, `reconcile_requested`, боти акаунта → `RECONCILING`. Не кидає винятків, крім
        скасування: збій запису статусу — CRITICAL, а входи вже заблоковані непідтвердженим поколінням."""
        self._bump(reason)
        await self._record(reason)

    def _bump(self, reason: str) -> None:
        """Синхронна частина тригера: покоління й прапорець звірки — до будь-якого `await`."""
        self._generation += 1
        self.reconcile_requested.set()
        _LOG.warning(
            "reconcile_triggered", account_id=str(self._account_id), reason=reason, generation=self._generation
        )

    async def _record(self, reason: str, *, generation: int | None = None) -> None:
        """Боти акаунта → `RECONCILING`. Гонка OCC, `40P01`, `40001`, `55P03` — повтор; інша помилка — CRITICAL.

        `generation` — покоління, яке підняв читач. Якщо звірка вже його підтвердила (диспетчер запізнився за
        чергою), запис пропускається: інакше боти, щойно випущені звіркою, знову стали б `RECONCILING` без нової
        звірки.
        """
        if generation is not None and self._confirmed >= generation:
            _LOG.info("reconcile_status_write_skipped", account_id=str(self._account_id), reason=reason)
            return
        changes: tuple[BotStatusChange, ...] = ()
        for attempt in range(1, _TRIGGER_WRITE_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    changes = await mark_account_reconciling(session, self._account_id)
                break
            except asyncio.CancelledError:
                raise
            except (BotStatusConflict, DBAPIError) as exc:
                retryable = isinstance(exc, BotStatusConflict) or (
                    getattr(exc.orig, "sqlstate", None) in _RETRYABLE_SQLSTATES
                )
                if not retryable or attempt == _TRIGGER_WRITE_ATTEMPTS:
                    self._trigger_not_recorded(reason, type(exc).__name__)
                    return
            except Exception as exc:  # noqa: BLE001 — БД недоступна: блок уже в пам'яті, лише CRITICAL
                self._trigger_not_recorded(reason, type(exc).__name__)
                return
        for change in changes:
            _LOG.warning(
                "bot_status_changed",
                bot_id=str(change.bot_id),
                account_id=str(change.account_id),
                symbol=change.symbol,
                status_before=change.status_before,
                status=change.status_after,
                pause_reasons=list(change.reasons_after),
                reason=reason,
            )

    def _trigger_not_recorded(self, reason: str, error_type: str) -> None:
        _LOG.critical(
            "reconcile_trigger_not_recorded",
            account_id=str(self._account_id),
            reason=reason,
            error_type=error_type,
            hint="боти в БД могли лишитися RUNNING; входи однаково заблоковано непідтвердженим поколінням",
        )

    # --- задачі ---

    async def run(self) -> None:
        """Читач, диспетчер, дозавантаження і знімки капіталу — до скасування.

        Будь-яке завершення (скасування, збій задачі) — потік ніхто не читає: підключеність скидається й покоління
        росте синхронно, тож `entries_confirmed` = `False`, доки новий `run()` не підключиться й звірка не підтвердить.
        """
        if self._running:
            raise RuntimeError("AccountStream.run() уже працює: один читач на акаунт")
        self._running = True
        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(self._equity.run(), name=f"equity-{self._account_id}")
                tasks.create_task(self._read(), name=f"private-stream-{self._account_id}")
                tasks.create_task(self._dispatch(), name=f"private-dispatch-{self._account_id}")
                tasks.create_task(self._backfill_worker(), name=f"fills-backfill-{self._account_id}")
        finally:
            for timer in self._timers:
                timer.cancel()
            self._timers.clear()
            self._full_backfill_queued = False
            self._running = False
            self._connected_at_ms = None
            self._connected_mono_ms = None
            # Статуси ботів у БД тут не пишуться (процес може завершуватись): входи блокує покоління; T5.1, що
            # зупиняє супервізор без завершення процесу, сам переводить ботів акаунта.
            self._bump("supervisor_stopped")

    async def _read(self) -> None:
        """Читач. Підключеність і покоління змінює **сам і синхронно**: черга диспетчера може стояти за довгою
        обробкою, а розрив мусить блокувати входи одразу. Диспетчер лише записує статуси ботів."""
        failures = 0
        down_since: int | None = None
        last_alert: int | None = None
        while True:
            reason = "ended"
            try:
                async with contextlib.aclosing(self._adapter.subscribe_private_stream()) as events:
                    async for event in events:
                        if isinstance(event, StreamConnected):
                            self._connected_at_ms = event.connected_at_ms
                            self._connected_mono_ms = monotonic_ms()
                            self._bump("private_stream_connected")
                            self._recheck_clock()
                            self._queue.put_nowait(_Connected(event=event, generation=self._generation))
                        else:
                            self._queue.put_nowait(event)
            except asyncio.CancelledError:
                raise
            except ExchangeError as exc:
                reason = type(exc).__name__
            except Exception as exc:  # noqa: BLE001 — потік без нагляду неприпустимий: CRITICAL і реконект
                reason = type(exc).__name__
                _LOG.critical("private_stream_failed", account_id=str(self._account_id), error_type=reason)
            current = monotonic_ms()
            connected_mono = self._connected_mono_ms
            if self._connected_at_ms is not None:
                self._connected_at_ms = None
                self._connected_mono_ms = None
                self._bump("private_stream_lost")
                self._queue.put_nowait(_Lost(reason=reason, generation=self._generation))
            if connected_mono is not None and current - connected_mono >= STABLE_CONNECTION_MS:
                # Стабільне з'єднання обірвалось: нова серія спроб. «Мерехтливе» (коротше) — продовжує стару серію,
                # тож backoff росте і `private_stream_down` спрацьовує.
                failures, down_since, last_alert = 0, None, None
            failures += 1
            down_since = current if down_since is None else down_since
            if current - down_since >= STREAM_DOWN_ALERT_MS and (
                last_alert is None or current - last_alert >= STREAM_DOWN_ALERT_MS
            ):
                last_alert = current
                _LOG.critical(
                    "private_stream_down",
                    account_id=str(self._account_id),
                    down_ms=current - down_since,
                    attempts=failures,
                    reason=reason,
                )
            await self._sleep(self._backoff_ms(failures))

    def _backoff_ms(self, failures: int) -> int:
        """Експоненційний backoff з jitter: половина вікна гарантована, друга половина — випадкова."""
        window = min(RECONNECT_CAP_MS, RECONNECT_BASE_MS << min(failures - 1, 16))
        half = window // 2
        return half + int(min(max(self._jitter(), 0.0), 1.0) * (window - half))

    async def _dispatch(self) -> None:
        while True:
            item = await self._queue.get()
            self._busy = True
            try:
                await self.handle(item)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — подія не губиться мовчки: CRITICAL і звірка
                _LOG.critical(
                    "private_event_handler_failed",
                    account_id=str(self._account_id),
                    event_type=type(item).__name__,
                    error_type=type(exc).__name__,
                )
                await self.trigger("handler_failed")
            finally:
                self._busy = False

    async def _backfill_worker(self) -> None:
        """REST-дозавантаження fills — окремо від диспетчера: WS-fill іншого символу не чекає на пагінацію."""
        while True:
            item = await self._backfills.get()
            self._backfill_busy = True
            try:
                if isinstance(item, _FullBackfill):
                    self._full_backfill_queued = False
                    if await self._full_backfill():
                        self._backfill_failures = 0
                    else:
                        self._retry_full_backfill()
                else:
                    await self._symbol_backfill(item.check)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — дозавантаження не вдалось непередбачено: CRITICAL і звірка
                _LOG.critical("fills_backfill_crashed", account_id=str(self._account_id), error_type=type(exc).__name__)
                await self.trigger("backfill_failed")
            finally:
                self._backfill_busy = False

    def _retry_full_backfill(self) -> None:
        """Повтор повного дозавантаження після backoff — окремим таймером, щоб адресні дозавантаження не стояли за
        паузою. Кожні `BACKFILL_ALERT_FAILURES` невдач поспіль — CRITICAL."""
        self._backfill_failures += 1
        if self._backfill_failures % BACKFILL_ALERT_FAILURES == 0:
            _LOG.critical(
                "fills_backfill_failing",
                account_id=str(self._account_id),
                failures=self._backfill_failures,
                hint="пропущені fills не дозавантажуються; входи акаунта заблоковано до успішної звірки",
            )

        async def later(delay_ms: int) -> None:
            await self._sleep(delay_ms)
            self._queue_full_backfill()

        timer = asyncio.create_task(later(self._backoff_ms(self._backfill_failures)))
        self._timers.add(timer)
        timer.add_done_callback(self._timers.discard)

    def _queue_full_backfill(self) -> None:
        if not self._full_backfill_queued:
            self._full_backfill_queued = True
            self._backfills.put_nowait(_FullBackfill())

    # --- обробники ---

    async def handle(self, item: _QueueItem) -> None:
        """Обробити одну подію (диспетчер кличе по черзі; тести — напряму)."""
        if isinstance(item, _Connected):
            await self._connected(item)
        elif isinstance(item, _Lost):
            _LOG.warning("private_stream_lost", account_id=str(self._account_id), reason=item.reason)
            await self._record("private_stream_lost", generation=item.generation)
        elif isinstance(item, StreamConnected):  # pragma: no cover — читач загортає його в `_Connected`
            raise TypeError("StreamConnected має прийти від читача (_Connected)")
        elif isinstance(item, FillUpdate):
            await self._fill(item.fill)
        elif isinstance(item, OrderUpdate):
            await self._order(item.order)
        elif isinstance(item, PositionUpdate):
            self._protection.position_updated(account_id=self._account_id, update=item)
        elif isinstance(item, BalanceUpdate):
            self._equity.request()
        elif isinstance(item, _FillCheck):
            if await self._fills_lag(item):
                self._backfills.put_nowait(_SymbolBackfill(item))
            elif item.reapply is not None:
                await self._apply_order_retrying(item.reapply)
        else:  # pragma: no cover — тип черги закритий
            raise TypeError(f"невідома подія потоку: {type(item).__name__}")

    async def _connected(self, item: _Connected) -> None:
        _LOG.info(
            "private_stream_connected", account_id=str(self._account_id), connected_at_ms=item.event.connected_at_ms
        )
        await self._record("private_stream_connected", generation=item.generation)
        self._queue_full_backfill()

    def _recheck_clock(self) -> None:
        """У читача, синхронно: звірка не встигне підтвердити покоління раніше, ніж годинник поставлено під сумнів."""
        try:
            self._clock.request_recheck(reason=_CLOCK_RECHECK_REASON)
        except Exception as exc:  # noqa: BLE001 — годинник під сумнівом і без цього; лише лог
            _LOG.error("clock_recheck_failed", account_id=str(self._account_id), error_type=type(exc).__name__)

    async def _full_backfill(self) -> bool:
        """Дозавантаження акаунта від найранішого неперевіреного старту. `True` — REST бачив усе до моменту запиту."""
        start = self._unverified_start_ms
        if start is None:
            horizon: int | None = self._rest_horizon_ms
            if horizon is None:
                async with self._sessions() as session:
                    horizon = (
                        await session.execute(select(func.max(Fill.ts_ms)).where(Fill.account_id == self._account_id))
                    ).scalar_one_or_none()
            if horizon is None:
                horizon = now_ms() - FIRST_BACKFILL_LOOKBACK_MS
            start = max(0, horizon - FILL_BACKFILL_OVERLAP_MS)
            # До першого успіху старт не зсувається: fills, що WS запише тим часом, не «перекриють» простій.
            self._unverified_start_ms = start
        requested_at = now_ms()
        done = await self._backfill(start_ms=start, symbol=None)
        if not done.reached:
            return False
        if done.failed_from_ms is not None:
            # Частина fills не записалась (CRITICAL у `fills`, тригер уже є): горизонт не зсувається повз них —
            # наступне підключення повторить вікно від найранішого невдалого fill (не в циклі backoff: зламаний
            # назавжди fill не має крутити REST).
            self._unverified_start_ms = max(0, done.failed_from_ms - FILL_BACKFILL_OVERLAP_MS)
            return True
        # Горизонт, до якого REST бачив усі виконання акаунта: наступне вікно — від нього з перекриттям.
        self._rest_horizon_ms = requested_at
        self._unverified_start_ms = None
        return True

    async def _symbol_backfill(self, check: _FillCheck) -> None:
        start = max(0, check.since_ms - FILL_BACKFILL_OVERLAP_MS)
        reached = (await self._backfill(start_ms=start, symbol=check.symbol)).reached
        lagging = await self._fills_lag(check)
        if not lagging and check.reapply is not None:
            # Fills наздогнали (з REST чи з WS, поки REST падав): статус застосовує диспетчер (по черзі з подіями
            # потоку), а не задача дозавантаження. Рев'ю T3.10, №1.
            self._queue.put_nowait(check)
        if not reached:
            return  # тригер `backfill_failed` уже зроблено
        if lagging:
            # REST ще не віддає виконання (або його немає): fail-closed — звірка, а не тихий warning.
            _LOG.error(
                "fills_lag_unresolved",
                account_id=str(self._account_id),
                symbol=check.symbol,
                exchange_order_id=check.exchange_order_id,
                exchange_filled_qty=str(check.exchange_filled_qty),
            )
            await self.trigger("fills_lag")

    async def _backfill(self, *, start_ms: int, symbol: str | None) -> _Backfilled:
        """`backfill_fills` з обробкою наслідків; будь-яка невдача — тригер уже зроблено."""
        try:
            result = await backfill_fills(
                self._sessions,
                self._adapter,
                account_id=self._account_id,
                start_ms=start_ms,
                symbol=symbol,
                priority=RequestPriority.RECONCILE,
                on_recorded=self._equity.request,
                on_result=self._fill_recorded,
            )
        except FillIngestError as exc:
            await self.trigger("fill_anomaly")
            return _Backfilled(reached=True, failed_from_ms=exc.earliest_ts_ms)
        except ExchangeError as exc:
            _LOG.warning(
                "fills_backfill_failed", account_id=str(self._account_id), symbol=symbol, error_type=type(exc).__name__
            )
            await self.trigger("backfill_failed")
            return _Backfilled(reached=False)
        if result.unknown_orders or result.contradictions:
            await self.trigger("fill_anomaly")
        return _Backfilled(reached=True)

    async def _fills_lag(self, check: _FillCheck) -> bool:
        """Fills у БД за цим ордером біржі менші за `filled_qty` біржі."""
        async with self._sessions() as session:
            recorded = (
                await session.execute(
                    select(Order.filled_qty).where(
                        Order.account_id == self._account_id, Order.exchange_order_id == check.exchange_order_id
                    )
                )
            ).scalar_one_or_none()
        lagging = (recorded or Decimal(0)) < check.exchange_filled_qty
        if lagging:
            _LOG.warning(
                "fills_lag_order_update",
                account_id=str(self._account_id),
                symbol=check.symbol,
                exchange_order_id=check.exchange_order_id,
                filled_qty=str(recorded or Decimal(0)),
                exchange_filled_qty=str(check.exchange_filled_qty),
            )
        return lagging

    def _fill_recorded(self, fill: ExchangeFill, result: FillResult) -> None:
        self._protection.fill_recorded(account_id=self._account_id, fill=fill, result=result)

    async def _fill(self, fill: ExchangeFill) -> None:
        try:
            result = await ingest_fill(self._sessions, account_id=self._account_id, fill=fill, source="WS")
        except Exception:  # noqa: BLE001 — `ingest_fill` уже залогував CRITICAL; аномалія — звірка
            await self.trigger("fill_anomaly")
            return
        if result.outcome is FillOutcome.RECORDED:
            self._equity.request()
            self._fill_recorded(fill, result)
        if result.outcome is FillOutcome.UNKNOWN_ORDER or result.contradicts_order_state:
            await self.trigger("fill_anomaly")

    async def _order(self, order: ExchangeOrder) -> None:
        outcome = await self._apply_order_retrying(order)
        if outcome is not _OrderOutcome.NOT_OURS and order.filled_qty > 0:
            # І для аномалії: fills ордера, який вважали «не знайденим», — найцінніше для звірки.
            # Після подій, що вже в черзі: FillUpdate цього ж пакета зазвичай іде поруч.
            reapply = order if order.status is ExchangeOrderStatus.FILLED and order.reduce_only else None
            self._queue.put_nowait(
                _FillCheck(
                    exchange_order_id=order.exchange_order_id,
                    symbol=order.symbol,
                    exchange_filled_qty=order.filled_qty,
                    since_ms=order.created_at_ms,
                    reapply=None if outcome is _OrderOutcome.ANOMALY else reapply,
                )
            )

    async def _apply_order_retrying(self, order: ExchangeOrder) -> _OrderOutcome:
        """`_apply_order` з повтором програної гонки; аномалія — тригер звірки."""
        outcome = _OrderOutcome.UNCHANGED
        for _attempt in range(_ORDER_UPDATE_ATTEMPTS):
            try:
                outcome = await self._apply_order(order)
                break
            except OrderConflict:
                continue  # стан змінив інший обробник: перечитати рядок і застосувати подію до свіжого стану
        else:
            _LOG.error("order_update_conflict", account_id=str(self._account_id), **_order_log(order))
            outcome = _OrderOutcome.ANOMALY
        if outcome is _OrderOutcome.ANOMALY:
            await self.trigger("order_anomaly")
        return outcome

    async def _apply_order(self, order: ExchangeOrder) -> _OrderOutcome:
        """Одна спроба застосувати `OrderUpdate`. Програна гонка — `OrderConflict` (викликач повторює)."""
        log = {"account_id": str(self._account_id), **_order_log(order)}
        async with self._sessions() as session, session.begin():
            row = await self._find_order(session, order)
            if row is None:
                if order.client_order_id is None:
                    # Ордер біржі (спрацювання SL/TP, ліквідація, ADL): fills імпортують його (`fills`).
                    return _OrderOutcome.UNCHANGED
                if client_order_id_origin(order.client_order_id) is ClientOrderIdOrigin.NOT_BOT:
                    return _OrderOutcome.NOT_OURS  # ручний ордер з власним id — звірка (§11.4)
                _LOG.critical("order_update_unknown_order", **log)
                return _OrderOutcome.ANOMALY
            if (
                row.symbol != order.symbol
                or row.side != order.side.value
                # Ордер біржі імпортують fills з `reduce_only` лише для ліквідації/ADL (T3.4) — для нього не порівнюємо.
                or (row.origin != "EXCHANGE" and row.reduce_only != order.reduce_only)
                or (row.exchange_order_id is not None and row.exchange_order_id != order.exchange_order_id)
                or (
                    row.client_order_id is not None
                    and order.client_order_id is not None
                    and row.client_order_id != order.client_order_id
                )
            ):
                _LOG.critical("order_update_mismatch", order_id=str(row.id), state=row.state, **log)
                return _OrderOutcome.ANOMALY
            target = exchange_target(order.status)
            if target is None:
                _LOG.critical("order_update_unknown_status", order_id=str(row.id), state=row.state, **log)
                return _OrderOutcome.ANOMALY
            if row.state in _NEVER_ON_EXCHANGE and target != "REJECTED":
                # Ордер «не відправлено» / «не знайдено → REJECTED», а біржа його має: можлива подвійна позиція.
                _LOG.critical("order_update_contradicts_state", order_id=str(row.id), state=row.state, **log)
                return _OrderOutcome.ANOMALY
            truncated = target == "FILLED" and truncated_exit_filled(row, order)
            if target not in ("OPEN", "CANCELED") and not truncated:
                # FILLED / PARTIALLY_FILLED ведуть fills (крім урізаного виходу, рішення 0035); REJECTED — `submission`.
                return _OrderOutcome.UNCHANGED
            path = [target]
            if row.state == "SUBMITTING" and target == "CANCELED":
                # IOC без виконання: «Cancelled» прийшов раніше за відповідь REST. Обидва ребра — факти біржі.
                path = ["OPEN", "CANCELED"]
            ref = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
            known_id = row.exchange_order_id
            for step in path:
                sources = TRANSITION_SOURCES.get((ref.state, step))
                if sources is None or "WS" not in sources:
                    return _OrderOutcome.UNCHANGED  # застарілий чи той самий статус
                first_fact = known_id is None or (ref.state, step) in EXCHANGE_ID_EDGES
                ref = await transition_order(
                    session,
                    ref,
                    step,
                    source="WS",
                    reason="ws_order_update",
                    exchange_order_id=order.exchange_order_id if first_fact else None,
                    payload={"exchange_status": order.status.value, "filled_qty": order.filled_qty}
                    | ({"exchange_qty": order.qty} if truncated else {}),
                )
                known_id = order.exchange_order_id
        _LOG.info("order_update_applied", order_id=str(row.id), state=ref.state, **log)
        return _OrderOutcome.APPLIED

    async def _find_order(self, session: AsyncSession, order: ExchangeOrder) -> Order | None:
        found = (
            await session.execute(
                select(Order).where(
                    Order.account_id == self._account_id, Order.exchange_order_id == order.exchange_order_id
                )
            )
        ).scalar_one_or_none()
        if found is not None or order.client_order_id is None:
            return found
        return (
            await session.execute(
                select(Order).where(
                    Order.account_id == self._account_id, Order.client_order_id == order.client_order_id
                )
            )
        ).scalar_one_or_none()


def _order_log(order: ExchangeOrder) -> dict[str, object]:
    return {
        "symbol": order.symbol,
        "exchange_order_id": order.exchange_order_id,
        "client_order_id": order.client_order_id,
        "exchange_status": order.status.value,
    }


def clock_jump_handler(streams: Sequence[AccountStream]) -> Callable[[ClockJump], Awaitable[None]]:
    """`ClockGuard.run(on_jump=...)`: стрибок годинника — тригер звірки кожного акаунта процесу (ТЗ §4.3)."""
    accounts = tuple(streams)

    async def on_jump(jump: ClockJump) -> None:
        for stream in accounts:
            await stream.trigger("clock_jump")

    return on_jump


async def guard_clock(clock: ClockRunner, streams: Sequence[AccountStream], *, sleep: SleepMs | None = None) -> None:
    """Контроль годинника торгового процесу з тригерами звірки. Якщо `ClockGuard.run` завершився не скасуванням —
    CRITICAL, тригер і блок входів кожного акаунта до рестарту, далі виняток викликачу (T5.1)."""
    accounts = tuple(streams)
    error: BaseException | None = None
    try:
        await clock.run(on_jump=clock_jump_handler(accounts), sleep=sleep)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — далі прокидається; спершу блок входів
        error = exc
    _LOG.critical("clock_guard_stopped", error_type=None if error is None else type(error).__name__)
    for stream in accounts:
        stream.block_entries("clock_guard_stopped")
        await stream.trigger("clock_guard_stopped")
    if error is not None:
        raise error
