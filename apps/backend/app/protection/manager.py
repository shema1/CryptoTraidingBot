"""Position Protection Manager (ТЗ §9; документ блоку Б1 §6.2; T4.3).

Один менеджер на акаунт біржі. Він отримує події від супервізора потоку (`ProtectionHooks`: кожен **новий** fill — з
WS і з дозавантаження — і кожен `PositionUpdate`), тримає по одній черзі задач на символ і гарантує інваріант:

    позиція без підтвердженого біржового SL існує не довше `protection_timeout_s` від першого fill (ТЗ §9.2).

Черга символу виконує задачі строго по одній (це і є «лок символу» Б1 §6.2): трейлінг, відновлення, перевірка
розміру й захист нової позиції не перетинаються, а довга задача одного символу не затримує інший. Хуки синхронні:
лише ставлять задачу, диспетчер потоку на захист не чекає.

**Нова позиція** (`ENTRY_FILLED_UNPROTECTED`, `positions.py`). Задача `_protect_new` — це і таймер дедлайну: вона
стартує з першим fill входу (або при `start()` для позицій, що лишилися з минулого запуску) і не чекає подій.
1. Читання позиції (REST, `PROTECTION`): ненульовий `stop_loss` → `PROTECTED` (нативний SL входу, ТЗ §9.1).
2. Немає — fallback `set_position_protection` з `orders.sl_price` входу; до `SL_RETRIES` повторів з backoff, кожен
   виклик обмежений залишком вікна; `RequestRejected(ZERO_POSITION)` — лише перечитати позицію (REST ще не бачить її
   одразу після fill); підтвердження — лише з позиції.
3. Mark-ціна вже за SL — закриття одразу.
4. За `DEADLINE_READ_MS` до дедлайну поточна спроба скасовується; одне REST-читання (SL є → `PROTECTED`); немає SL або
   читання не вдалося → примусове закриття `reduceOnly` market (`submit_order(priority=PROTECTION)`) — відправляється
   **не пізніше дедлайну**. Біржа вже не бачить позиції → спершу дозавантаження fills: позиція закрилась (SL/TP
   спрацював) — без закриття й без `ERROR`.

**Примусове закриття** (`_force_close`): бот → `ERROR` і CRITICAL одразу після першої відправки; `ACCEPTED`/`FOUND`
не означає «закрито» — позицію PPM читає сам; ще є → повтор новим `clientOrderId` кожні `protection_retry_s`, усього
до `1 + CLOSE_RETRIES` спроб; далі — Emergency Stop акаунта `CRITICAL_ERROR` (`emergency.request_emergency_stop`),
захист погіршений і повтори відновлення SL.

**Захищена позиція.** Кожен fill і кожен `PositionUpdate` звіряють розмір і SL: SL зник → «захист погіршений»
(`degraded` — `RiskGate` блокує нові входи акаунта, п. 3), відновлення з останнього **підтвердженого**
`positions.sl_price` кожні `protection_retry_s`, CRITICAL; розмір біржі ≠ розміру з fills → дозавантаження fills
символу; не зійшлося — тригер звірки.

**Рух SL** (`tighten_stop_loss`) — лише в бік зменшення ризику (LONG — вгору, SHORT — вниз), перевірка до виклику
біржі з поточним SL позиції біржі; під активним Emergency Stop — відмова (рішення 0031 п. 5: лише постановка й
відновлення). Невдача → «захист погіршений», повтори кожні `protection_retry_s` до підтвердження.

**Позицію закрито** (`PositionUpdate` без позиції, REST 0): дозавантаження fills символу і фіналізація з fills
(`CLOSED` лише коли виходи = входам), знімок капіталу (`EquityRecorder.request()`, `COOLDOWN` без чекання хвилини),
далі — скасування залишкових умовних ордерів символу, якщо на ньому вже немає позиції ні на біржі, ні в БД.

Транзакції PPM не оновлюють `bots` разом із позицією чи ордером (статус бота — окремо, модулем статусів); повтор при
`40P01`/`40001`/`23505`. Лок входів акаунта PPM не бере. Мережевий виклик — ніколи у відкритій транзакції.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Final, Protocol, TypeVar

from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import ZERO_POSITION_CODE, ExchangeError, OrderNotActive, RequestRejected
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Position as ExchangePosition
from app.exchange.types import PositionProtection, PositionSide, PositionUpdate
from app.protection.emergency import EmergencyWaker, request_emergency_stop
from app.protection.positions import (
    PROTECTED,
    UNPROTECTED,
    PositionAnomaly,
    PositionChange,
    apply_fill,
    lock_position,
    mark_protected,
    open_position,
    refresh_position,
)
from app.risk.models import SystemState
from app.trading.bot_status import mark_error
from app.trading.fills import FillResult, backfill_fills
from app.trading.models import Order, Position
from app.trading.order_state import NewOrder, create_order
from app.trading.submission import Sleep, SubmissionPolicy, SubmitOutcome, submit_order

_LOG = get_logger("app.protection.manager")
_T = TypeVar("_T")

# До 3 повторів `set_position_protection` у вікні `protection_timeout_s` (ТЗ §9.2 п. 1) — разом 1 + 3 виклики.
SL_RETRIES: Final = 3
# Перша пауза між спробами SL; далі подвоюється (250, 500, 1000 мс) і не виходить за вікно.
SL_BACKOFF_MS: Final = 250
# За скільки до дедлайну починається останнє читання позиції: читання обмежене цим бюджетом, тож закриття
# відправляється не пізніше дедлайну (Б1 §6.2, рев'ю T4.0).
DEADLINE_READ_MS: Final = 1_000
# Повтори примусового закриття новим ордером після першої відправки; далі — Emergency Stop (ТЗ §9.2 п. 2).
CLOSE_RETRIES: Final = 3
# Перекриття дозавантаження fills символу назад від початку позиції (як у супервізора потоку, Б1 §3).
BACKFILL_OVERLAP_MS: Final = 60_000
# Скільки разів поспіль позиція в БД може розходитися з біржею (розмір, «закрита на біржі, відкрита в БД») після
# дозавантаження, перш ніж PPM попросить звірку.
MISMATCH_RECHECKS: Final = 3
_TX_ATTEMPTS: Final = 3
_RETRYABLE_SQLSTATES: Final = frozenset({"40P01", "40001", "23505"})
_CLOSE_SIDE: Final = {"LONG": "SELL", "SHORT": "BUY"}


class EquityRequester(Protocol):
    """`EquityRecorder.request()` — позачерговий знімок капіталу (T3.4)."""

    def request(self) -> None: ...


ReconcileTrigger = Callable[[str], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class ProtectionPolicy:
    """Часові параметри PPM, мс. `from_settings` — з `protection_timeout_s` / `protection_retry_s`."""

    timeout_ms: int
    retry_ms: int
    deadline_read_ms: int = DEADLINE_READ_MS
    sl_retries: int = SL_RETRIES
    sl_backoff_ms: int = SL_BACKOFF_MS
    close_retries: int = CLOSE_RETRIES

    def __post_init__(self) -> None:
        for name in ("timeout_ms", "retry_ms", "deadline_read_ms", "sl_retries", "sl_backoff_ms", "close_retries"):
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} має бути невід'ємний int")
        if self.timeout_ms <= 0 or self.retry_ms <= 0 or self.deadline_read_ms <= 0:
            raise ValueError("timeout_ms, retry_ms і deadline_read_ms мають бути > 0")
        if self.deadline_read_ms >= self.timeout_ms:
            raise ValueError("deadline_read_ms має бути меншим за timeout_ms: інакше на SL не лишається часу")

    @classmethod
    def from_settings(cls, settings: Settings) -> ProtectionPolicy:
        return cls(timeout_ms=settings.protection_timeout_s * 1_000, retry_ms=settings.protection_retry_s * 1_000)


# --- задачі черги символу ---


@dataclass(frozen=True, slots=True)
class _FillJob:
    fill: ExchangeFill
    result: FillResult


@dataclass(frozen=True, slots=True)
class _PositionJob:
    update: PositionUpdate


@dataclass(frozen=True, slots=True)
class _CheckJob:
    reason: str


@dataclass(frozen=True, slots=True)
class _TightenJob:
    stop_loss: Decimal
    done: asyncio.Future[bool]


_Job = _FillJob | _PositionJob | _CheckJob | _TightenJob


@dataclass
class _Symbol:
    queue: asyncio.Queue[_Job] = field(default_factory=asyncio.Queue)
    task: asyncio.Task[None] | None = None
    recheck: asyncio.Task[None] | None = None
    # SL, до якого PPM підтягує стоп, але біржа ще не підтвердила (рух не вдався, §9.4).
    pending_sl: Decimal | None = None
    mismatches: int = 0


class _Unknown:
    """Читання позиції не вдалося (виняток біржі чи вичерпаний бюджет): «SL не підтверджено»."""


_UNKNOWN: Final = _Unknown()
_Read = ExchangePosition | None | _Unknown


class ProtectionManager:
    """PPM одного акаунта: `ProtectionHooks` для супервізора потоку і `ProtectionState` для `RiskGate`."""

    def __init__(
        self,
        *,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        account_id: uuid.UUID,
        policy: ProtectionPolicy,
        submission_policy: SubmissionPolicy,
        host_id: str,
        sleeper: Sleep | None = None,
        equity: EquityRequester | None = None,
        reconcile: ReconcileTrigger | None = None,
        emergency: EmergencyWaker | None = None,
    ) -> None:
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._policy = policy
        self._submission_policy = submission_policy
        self._host_id = host_id
        self._sleep: Sleep = sleeper if sleeper is not None else _sleep_ms
        self._equity = equity
        self._reconcile = reconcile
        self._emergency = emergency
        self._symbols: dict[str, _Symbol] = {}
        self._degraded: set[str] = set()
        self._closed = False

    # --- життєвий цикл ---

    async def start(self) -> None:
        """Перевірити всі `OPEN`-позиції акаунта з БД (рестарт: незахищені — одразу за своїм дедлайном)."""
        async with self._sessions() as session:
            symbols = (
                await session.execute(
                    select(Position.symbol).where(Position.account_id == self._account_id, Position.status == "OPEN")
                )
            ).scalars()
            for symbol in sorted(set(symbols)):
                self._enqueue(symbol, _CheckJob("start"))

    async def stop(self) -> None:
        """Зупинити черги (процес завершується; SL лишається на біржі)."""
        self._closed = True
        tasks = [t for state in self._symbols.values() for t in (state.task, state.recheck) if t is not None]
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def idle(self) -> None:
        """Дочекатися, поки всі черги символів порожні (тести, акуратна зупинка)."""
        for state in list(self._symbols.values()):
            await state.queue.join()

    # --- ProtectionHooks (синхронні: лише ставлять задачу) ---

    def fill_recorded(self, *, account_id: uuid.UUID, fill: ExchangeFill, result: FillResult) -> None:
        if self._foreign(account_id, "fill_recorded"):
            return
        self._enqueue(fill.symbol, _FillJob(fill, result))

    def position_updated(self, *, account_id: uuid.UUID, update: PositionUpdate) -> None:
        if self._foreign(account_id, "position_updated"):
            return
        self._enqueue(update.symbol, _PositionJob(update))

    def check_symbol(self, symbol: str, *, reason: str) -> None:
        """Перевірити захист символу (звірка T4.4/T4.5: «немає SL → PPM негайно»)."""
        self._enqueue(symbol, _CheckJob(reason))

    # --- ProtectionState для RiskGate ---

    def degraded(self, account_id: uuid.UUID) -> bool:
        """«Захист погіршений» на якомусь символі акаунта (§9.4): нові входи акаунта заблоковано."""
        return account_id == self._account_id and bool(self._degraded)

    # --- рух SL ---

    async def tighten_stop_loss(self, symbol: str, stop_loss: Decimal) -> bool:
        """Підтягнути SL відкритої позиції в бік зменшення ризику. `True` — біржа підтвердила новий SL.

        Віддалення SL, SL з того боку від mark-ціни, відсутність позиції чи активний Emergency Stop — `False` без
        виклику біржі. Невдача запису — «захист погіршений» і повтори кожні `protection_retry_s` (§9.4)."""
        if type(stop_loss) is not Decimal or not stop_loss.is_finite() or stop_loss <= 0:
            raise ValueError("stop_loss має бути додатний скінченний Decimal")
        done: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
        self._enqueue(symbol, _TightenJob(stop_loss, done))
        return await done

    # --- черга символу ---

    def _foreign(self, account_id: uuid.UUID, hook: str) -> bool:
        if account_id != self._account_id:
            _LOG.error("protection_foreign_account", hook=hook, account_id=str(account_id), own=str(self._account_id))
            return True
        return False

    def _enqueue(self, symbol: str, job: _Job) -> None:
        if self._closed:
            if isinstance(job, _TightenJob) and not job.done.done():
                job.done.set_result(False)
            return
        state = self._symbols.get(symbol)
        if state is None:
            state = self._symbols[symbol] = _Symbol()
        state.queue.put_nowait(job)
        if state.task is None or state.task.done():
            state.task = asyncio.create_task(self._worker(symbol, state), name=f"ppm:{symbol}")

    async def _worker(self, symbol: str, state: _Symbol) -> None:
        while True:
            job = await state.queue.get()
            try:
                await self._run(symbol, job)
            except asyncio.CancelledError:
                if isinstance(job, _TightenJob) and not job.done.done():
                    job.done.set_result(False)
                raise
            except Exception as exc:  # noqa: BLE001 — захист не має права мовчки зупинитися: CRITICAL і повтор
                _LOG.critical(
                    "protection_job_failed",
                    account_id=str(self._account_id),
                    symbol=symbol,
                    job=type(job).__name__,
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
                if isinstance(job, _TightenJob) and not job.done.done():
                    job.done.set_result(False)
                self._degrade(symbol, "job_failed")
                await self._trigger_reconcile("protection_job_failed")
            finally:
                state.queue.task_done()

    def _schedule_check(self, symbol: str, reason: str) -> None:
        """Перевірка символу через `protection_retry_s` (одна відкладена на символ)."""
        state = self._symbols.setdefault(symbol, _Symbol())
        if self._closed or (state.recheck is not None and not state.recheck.done()):
            return

        async def later() -> None:
            await self._sleep(self._policy.retry_ms)
            self._enqueue(symbol, _CheckJob(reason))

        state.recheck = asyncio.create_task(later(), name=f"ppm-recheck:{symbol}")

    async def _run(self, symbol: str, job: _Job) -> None:
        if isinstance(job, _FillJob):
            await self._on_fill(symbol, job)
        elif isinstance(job, _PositionJob):
            await self._on_position(symbol, job.update)
        elif isinstance(job, _CheckJob):
            await self._check(symbol, reason=job.reason)
        else:
            job.done.set_result(await self._tighten(symbol, job.stop_loss))

    # --- обробники ---

    async def _on_fill(self, symbol: str, job: _FillJob) -> None:
        order_id = job.result.order_id
        if order_id is None:  # UNKNOWN_ORDER не потрапляє сюди (лише RECORDED), але не довіряємо
            return
        try:
            change = await self._tx(lambda s: apply_fill(s, account_id=self._account_id, order_id=order_id))
            if change is not None and change.needs_backfill:
                await self._backfill(symbol, since_ms=job.fill.ts_ms)
                change = await self._tx(
                    lambda s: apply_fill(s, account_id=self._account_id, order_id=order_id, finalize_flip=True)
                )
        except PositionAnomaly as exc:
            _LOG.critical(
                "protection_position_anomaly",
                account_id=str(self._account_id),
                symbol=symbol,
                exec_id=job.fill.exec_id,
                order_id=str(order_id),
                problem=str(exc),
            )
            await self._trigger_reconcile("position_anomaly")
            return
        if change is None:
            return
        await self._after_change(symbol, change, reason="fill")

    async def _after_change(self, symbol: str, change: PositionChange, *, reason: str) -> None:
        if change.closed:
            await self._after_close(symbol, change)
        elif change.protection_status == UNPROTECTED:
            await self._protect_new(symbol, change.position_id)
        else:
            await self._check(symbol, reason=reason)

    async def _on_position(self, symbol: str, update: PositionUpdate) -> None:
        current = await self._load_open(symbol)
        if current is None:
            return  # позиції бота немає: невідому експозицію веде звірка (ТЗ §11.4), fill входу створить свою
        exchange = update.position
        if exchange is None:
            await self._closed_on_exchange(symbol, current)
            return
        if exchange.side.value != current.side:
            await self._side_mismatch(symbol, current, exchange)
            return
        if current.protection_status == UNPROTECTED:
            if exchange.stop_loss is not None:
                await self._confirm(symbol, current.id, exchange)
            else:
                await self._protect_new(symbol, current.id)
            return
        await self._verify(symbol, current, exchange)

    async def _check(self, symbol: str, *, reason: str) -> None:
        current = await self._load_open(symbol)
        if current is None:
            self._degraded.discard(symbol)
            return
        if current.protection_status == UNPROTECTED:
            await self._protect_new(symbol, current.id)
            return
        read = await self._read(symbol, budget_ms=None)
        if isinstance(read, _Unknown):
            self._degrade(symbol, "position_unreadable")
            self._schedule_check(symbol, "position_unreadable")
            return
        if read is None:
            await self._closed_on_exchange(symbol, current)
            return
        if read.side.value != current.side:
            await self._side_mismatch(symbol, current, read)
            return
        await self._verify(symbol, current, read)
        _LOG.debug("protection_checked", account_id=str(self._account_id), symbol=symbol, reason=reason)

    async def _verify(self, symbol: str, current: Position, exchange: ExchangePosition) -> None:
        """Захищена позиція: SL є, розмір збігається з fills; інакше — відновлення / дозавантаження / звірка."""
        state = self._symbols.setdefault(symbol, _Symbol())
        if exchange.stop_loss is None:
            await self._restore(symbol, current, exchange)
            return
        target = state.pending_sl
        if target is not None and _reduces_risk(current.side, current=exchange.stop_loss, new=target):
            await self._apply_sl(symbol, current, exchange, target, reason="tighten_retry")
            return
        await self._confirm(symbol, current.id, exchange)
        if exchange.qty != current.qty:
            await self._size_mismatch(symbol, current, exchange)
        else:
            state.mismatches = 0

    # --- нова позиція: дедлайн ---

    async def _protect_new(self, symbol: str, position_id: uuid.UUID) -> None:
        current = await self._load(position_id)
        if current.status != "OPEN" or current.protection_status != UNPROTECTED:
            return
        if current.unprotected_since_ms is None:  # pragma: no cover — CHECK `unprotected_has_since`
            raise RuntimeError("незахищена позиція без unprotected_since_ms")
        deadline = current.unprotected_since_ms + self._policy.timeout_ms
        read_at = deadline - self._policy.deadline_read_ms
        sl_price, tp_price = await self._entry_protection(current)
        context = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(position_id)}
        attempts = 0
        close_now = False
        while now_ms() < read_at:
            read = await self._read(symbol, budget_ms=read_at - now_ms())
            if isinstance(read, ExchangePosition) and read.side.value == current.side:
                if read.stop_loss is not None:
                    await self._confirm(symbol, position_id, read)
                    return
                if sl_price is None:
                    _LOG.critical("protection_no_stop_price", **context)
                    close_now = True
                    break
                if _beyond_stop(current.side, mark=read.mark_price, stop=sl_price):
                    _LOG.critical("protection_mark_beyond_stop", mark=str(read.mark_price), sl=str(sl_price), **context)
                    close_now = True
                    break
                if attempts > self._policy.sl_retries:
                    _LOG.error("protection_sl_retries_exhausted", attempts=attempts, **context)
                    close_now = True
                    break
                attempts += 1
                accepted = await self._set_protection(
                    symbol, current.side, sl_price, tp_price, budget_ms=read_at - now_ms()
                )
                if not accepted and now_ms() >= read_at:
                    break
            elif isinstance(read, ExchangePosition):
                _LOG.critical("protection_side_mismatch", exchange_side=read.side.value, **context)
            pause = min(self._policy.sl_backoff_ms * 2 ** max(attempts - 1, 0), read_at - now_ms())
            if pause > 0:
                await self._sleep(pause)
        final = await self._read(symbol, budget_ms=max(deadline - now_ms(), 1))
        if isinstance(final, ExchangePosition) and final.side.value == current.side and final.stop_loss is not None:
            await self._confirm(symbol, position_id, final)
            return
        if final is None and not close_now:
            # Біржа не бачить позиції: найімовірніше, її вже закрив SL/TP — дозавантажити fills і перевірити.
            await self._backfill(symbol, since_ms=current.opened_at_ms)
            after = await self._tx(lambda s: self._refresh(s, position_id))
            if after is None or after.closed:
                if after is not None:
                    await self._after_close(symbol, after)
                return
        _LOG.critical(
            "protection_deadline_unprotected",
            deadline_ms=deadline,
            now_ms=now_ms(),
            attempts=attempts,
            read="unknown" if isinstance(final, _Unknown) else ("flat" if final is None else "no_stop"),
            **context,
        )
        await self._force_close(symbol, current, final, reason="protection_timeout")

    async def _entry_protection(self, position: Position) -> tuple[Decimal | None, Decimal | None]:
        """SL і TP першої постановки: SL — `orders.sl_price` входу, TP — позиції чи входу (Б1 §6.2)."""
        async with self._sessions() as session:
            row = (
                await session.execute(
                    select(Order.sl_price, Order.tp_price)
                    .where(
                        Order.position_id == position.id,
                        Order.reduce_only.is_(False),
                        Order.origin != "EXCHANGE",
                    )
                    .order_by(Order.created_at_ms, Order.id)
                    .limit(1)
                )
            ).one_or_none()
        if row is None:
            return position.sl_price, position.tp_price
        return row.sl_price, position.tp_price if position.tp_price is not None else row.tp_price

    async def _set_protection(
        self, symbol: str, side: str, stop_loss: Decimal, take_profit: Decimal | None, *, budget_ms: int | None
    ) -> bool:
        """Один виклик `set_position_protection`. `True` — біржа прийняла (підтвердження — лише читанням)."""
        if take_profit is not None and not _tp_on_profit_side(side, stop=stop_loss, take_profit=take_profit):
            take_profit = None
        request = PositionProtection(
            symbol=symbol, position_side=PositionSide(side), stop_loss=stop_loss, take_profit=take_profit
        )
        context = {"account_id": str(self._account_id), "symbol": symbol, "sl": str(stop_loss)}
        try:
            await self._bounded(self._adapter.set_position_protection(request), budget_ms)
        except TimeoutError:
            _LOG.warning("protection_set_timeout", **context)
            return False
        except RequestRejected as exc:
            level = _LOG.warning if exc.code == ZERO_POSITION_CODE else _LOG.error
            level("protection_set_rejected", code=exc.code, **context)
            return False
        except ExchangeError as exc:
            _LOG.warning("protection_set_failed", error_type=type(exc).__name__, **context)
            return False
        _LOG.info("protection_set_accepted", **context)
        return True

    # --- примусове закриття ---

    async def _force_close(self, symbol: str, position: Position, read: _Read, *, reason: str) -> None:
        context = {
            "account_id": str(self._account_id),
            "symbol": symbol,
            "position_id": str(position.id),
            "bot_id": str(position.bot_id),
            "reason": reason,
        }
        _LOG.critical("protection_force_close", **context)
        bot_marked = False
        for attempt in range(1 + self._policy.close_retries):
            qty = read.qty if isinstance(read, ExchangePosition) else await self._db_qty(position.id)
            if qty is None or qty <= 0:
                break
            outcome = await self._send_close(position, qty, attempt=attempt, context=context)
            if not bot_marked:
                bot_marked = True
                await self._bot_error(position.bot_id, reason=reason)
            read = await self._read(symbol, budget_ms=None)
            if read is not None and outcome in (SubmitOutcome.ACCEPTED, SubmitOutcome.FOUND):
                # Market-ордер прийнято, а позиція ще є: дати біржі час виконати, потім читати знову.
                await self._sleep(self._policy.retry_ms)
                read = await self._read(symbol, budget_ms=None)
            if read is None:
                _LOG.warning("protection_force_close_flat", attempt=attempt, **context)
                await self._sync_closed(symbol, position.id)
                return
            if attempt < self._policy.close_retries:
                await self._sleep(self._policy.retry_ms)
                read = await self._read(symbol, budget_ms=None)
                if read is None:
                    await self._sync_closed(symbol, position.id)
                    return
        _LOG.critical("protection_force_close_failed", attempts=1 + self._policy.close_retries, **context)
        self._degrade(symbol, "force_close_failed")
        try:
            await request_emergency_stop(
                self._sessions,
                account_id=self._account_id,
                trigger="CRITICAL_ERROR",
                reason="protection_force_close_failed",
                waker=self._emergency,
            )
        except Exception as exc:  # noqa: BLE001 — запуск не записано: CRITICAL, захист повторюється далі
            _LOG.critical("protection_emergency_request_failed", error_type=type(exc).__name__, **context)
        self._schedule_check(symbol, "force_close_failed")

    async def _send_close(
        self, position: Position, qty: Decimal, *, attempt: int, context: dict[str, str]
    ) -> SubmitOutcome | None:
        order = NewOrder(
            account_id=position.account_id,
            mode=position.mode,
            bot_id=position.bot_id,
            origin="BOT",
            symbol=position.symbol,
            side=_CLOSE_SIDE[position.side],
            order_type="MARKET",
            reduce_only=True,
            qty=qty,
            position_id=position.id,
        )
        try:
            async with self._sessions() as session:
                ref = await create_order(session, order, host_id=self._host_id)
                await session.commit()
            result = await submit_order(
                self._sessions,
                self._adapter,
                ref,
                priority=RequestPriority.PROTECTION,
                policy=self._submission_policy,
                sleeper=self._sleep,
                host_id=self._host_id,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — закриття не вдалося: повтор новим ордером, далі Emergency Stop
            _LOG.critical(
                "protection_close_submit_failed",
                attempt=attempt,
                error_type=type(exc).__name__,
                error=str(exc),
                **context,
            )
            return None
        _LOG.warning(
            "protection_close_sent",
            attempt=attempt,
            outcome=result.outcome.value,
            client_order_id=result.order.client_order_id,
            qty=str(qty),
            **context,
        )
        return result.outcome

    # --- захищена позиція: відновлення й рух SL ---

    async def _restore(self, symbol: str, current: Position, exchange: ExchangePosition) -> None:
        """SL позиції зник (§9.4): відновити з останнього підтвердженого `positions.sl_price`."""
        self._degrade(symbol, "stop_loss_missing")
        target = current.sl_price
        if target is None:
            target, _ = await self._entry_protection(current)
        if target is None:
            _LOG.critical("protection_no_stop_price", account_id=str(self._account_id), symbol=symbol)
            await self._force_close(symbol, current, exchange, reason="no_stop_price")
            return
        pending = self._symbols.setdefault(symbol, _Symbol()).pending_sl
        if pending is not None and _reduces_risk(current.side, current=target, new=pending):
            target = pending
        await self._apply_sl(symbol, current, exchange, target, reason="restore")

    async def _apply_sl(
        self, symbol: str, current: Position, exchange: ExchangePosition, target: Decimal, *, reason: str
    ) -> bool:
        context = {"account_id": str(self._account_id), "symbol": symbol, "sl": str(target), "reason": reason}
        if _beyond_stop(current.side, mark=exchange.mark_price, stop=target):
            if exchange.stop_loss is None:
                _LOG.critical("protection_mark_beyond_stop", mark=str(exchange.mark_price), **context)
                await self._force_close(symbol, current, exchange, reason="mark_beyond_stop")
            else:
                _LOG.error("protection_tighten_beyond_mark", mark=str(exchange.mark_price), **context)
                self._symbols.setdefault(symbol, _Symbol()).pending_sl = None
                self._degraded.discard(symbol)
            return False
        accepted = await self._set_protection(symbol, current.side, target, None, budget_ms=None)
        read = await self._read(symbol, budget_ms=None) if accepted else _UNKNOWN
        if isinstance(read, ExchangePosition) and read.stop_loss == target:
            state = self._symbols.setdefault(symbol, _Symbol())
            if state.pending_sl is not None and not _reduces_risk(current.side, current=target, new=state.pending_sl):
                state.pending_sl = None  # підтверджений SL не гірший за той, до якого підтягували
            await self._confirm(symbol, current.id, read)
            return True
        _LOG.critical("protection_sl_not_confirmed", **context)
        self._degrade(symbol, reason)
        self._schedule_check(symbol, reason)
        return False

    async def _tighten(self, symbol: str, stop_loss: Decimal) -> bool:
        context = {"account_id": str(self._account_id), "symbol": symbol, "sl": str(stop_loss)}
        if await self._emergency_active():
            _LOG.warning("protection_tighten_refused_emergency", **context)
            return False
        current = await self._load_open(symbol)
        if current is None or current.protection_status != PROTECTED:
            _LOG.warning("protection_tighten_no_protected_position", **context)
            return False
        read = await self._read(symbol, budget_ms=None)
        if not isinstance(read, ExchangePosition) or read.side.value != current.side:
            _LOG.warning("protection_tighten_position_unreadable", **context)
            return False
        reference = read.stop_loss if read.stop_loss is not None else current.sl_price
        if reference is None or not _reduces_risk(current.side, current=reference, new=stop_loss):
            _LOG.error(
                "protection_tighten_refused_direction",
                side=current.side,
                current_sl=None if reference is None else str(reference),
                **context,
            )
            return False
        state = self._symbols.setdefault(symbol, _Symbol())
        state.pending_sl = stop_loss
        if await self._apply_sl(symbol, current, read, stop_loss, reason="tighten"):
            state.pending_sl = None
            return True
        return False

    # --- закриття позиції ---

    async def _closed_on_exchange(self, symbol: str, current: Position) -> None:
        await self._backfill(symbol, since_ms=current.opened_at_ms)
        change = await self._tx(lambda s: self._refresh(s, current.id))
        if change is not None and change.needs_backfill:
            change = await self._tx(lambda s: self._refresh(s, current.id, finalize_flip=True))
        if change is None or change.closed:
            if change is not None:
                await self._after_close(symbol, change)
            return
        state = self._symbols.setdefault(symbol, _Symbol())
        state.mismatches += 1
        _LOG.warning(
            "protection_flat_on_exchange_open_in_db",
            account_id=str(self._account_id),
            symbol=symbol,
            position_id=str(current.id),
            attempt=state.mismatches,
        )
        if state.mismatches >= MISMATCH_RECHECKS:
            state.mismatches = 0
            await self._trigger_reconcile("position_flat_on_exchange")
        else:
            self._schedule_check(symbol, "flat_on_exchange")

    async def _sync_closed(self, symbol: str, position_id: uuid.UUID) -> None:
        current = await self._load(position_id)
        if current.status == "OPEN":
            await self._closed_on_exchange(symbol, current)

    async def _after_close(self, symbol: str, change: PositionChange) -> None:
        state = self._symbols.setdefault(symbol, _Symbol())
        state.pending_sl = None
        state.mismatches = 0
        self._degraded.discard(symbol)
        if self._equity is not None:
            self._equity.request()
        await self._cancel_leftovers(symbol)

    async def _cancel_leftovers(self, symbol: str) -> None:
        """§9.4: після закриття — скасувати залишкові умовні ордери символу (TP/SL позиції Bybit деактивує сам,
        рішення 0035; тут — лише те, що лишилось активним). Не чіпаємо нічого, поки на символі є позиція (нова позиція
        має власні TP/SL з тим самим виглядом)."""
        context = {"account_id": str(self._account_id), "symbol": symbol}
        if await self._load_open(symbol) is not None:
            return
        try:
            positions = await self._adapter.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[symbol])
            if any(p.symbol == symbol for p in positions):
                return
            orders = await self._adapter.fetch_open_orders(priority=RequestPriority.RECONCILE, symbol=symbol)
        except ExchangeError as exc:
            _LOG.warning("protection_leftovers_unreadable", error_type=type(exc).__name__, **context)
            return
        for order in orders:
            if order.stop_order_type is None or order.symbol != symbol:
                continue
            try:
                await self._adapter.cancel_order(
                    priority=RequestPriority.RECONCILE, symbol=symbol, exchange_order_id=order.exchange_order_id
                )
                _LOG.warning("protection_leftover_canceled", exchange_order_id=order.exchange_order_id, **context)
            except OrderNotActive:
                continue
            except ExchangeError as exc:
                _LOG.error("protection_leftover_cancel_failed", error_type=type(exc).__name__, **context)

    # --- розбіжності ---

    async def _size_mismatch(self, symbol: str, current: Position, exchange: ExchangePosition) -> None:
        state = self._symbols.setdefault(symbol, _Symbol())
        await self._backfill(symbol, since_ms=current.opened_at_ms)
        change = await self._tx(lambda s: self._refresh(s, current.id))
        if change is not None and (change.closed or change.qty == exchange.qty):
            state.mismatches = 0
            if change.closed:
                await self._after_close(symbol, change)
            return
        state.mismatches += 1
        _LOG.warning(
            "protection_size_mismatch",
            account_id=str(self._account_id),
            symbol=symbol,
            db_qty=None if change is None else str(change.qty),
            exchange_qty=str(exchange.qty),
            attempt=state.mismatches,
        )
        if state.mismatches >= MISMATCH_RECHECKS:
            state.mismatches = 0
            await self._trigger_reconcile("position_size_mismatch")
        else:
            self._schedule_check(symbol, "size_mismatch")

    async def _side_mismatch(self, symbol: str, current: Position, exchange: ExchangePosition) -> None:
        _LOG.critical(
            "protection_side_mismatch",
            account_id=str(self._account_id),
            symbol=symbol,
            position_id=str(current.id),
            db_side=current.side,
            exchange_side=exchange.side.value,
        )
        self._degrade(symbol, "side_mismatch")
        await self._trigger_reconcile("position_side_mismatch")

    # --- допоміжне: біржа ---

    async def _read(self, symbol: str, *, budget_ms: int | None) -> _Read:
        """Позиція символу з REST (`PROTECTION`): `None` — біржа підтвердила, що позиції немає; `_UNKNOWN` — збій чи
        вичерпаний бюджет (= «SL не підтверджено»)."""
        try:
            positions = await self._bounded(
                self._adapter.fetch_positions(priority=RequestPriority.PROTECTION, symbols=[symbol]), budget_ms
            )
        except TimeoutError:
            return _UNKNOWN
        except ExchangeError as exc:
            _LOG.warning(
                "protection_read_failed", account_id=str(self._account_id), symbol=symbol, error_type=type(exc).__name__
            )
            return _UNKNOWN
        return next((p for p in positions if p.symbol == symbol), None)

    async def _bounded(self, call: Coroutine[Any, Any, _T], budget_ms: int | None) -> _T:
        """Виклик біржі, обмежений `budget_ms` (час — через `sleeper`, у тестах — віртуальний); прострочений —
        скасовується, `TimeoutError`. `None` — без межі (таймаути адаптера)."""
        if budget_ms is None:
            return await call
        if budget_ms <= 0:
            call.close()
            raise TimeoutError
        task = asyncio.ensure_future(call)
        timer = asyncio.ensure_future(self._sleep(budget_ms))
        try:
            await asyncio.wait({task, timer}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            timer.cancel()
            if not task.done():
                task.cancel()
            for pending in (task, timer):
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await pending
        if task.cancelled():
            raise TimeoutError
        return task.result()

    async def _backfill(self, symbol: str, *, since_ms: int) -> None:
        try:
            await backfill_fills(
                self._sessions,
                self._adapter,
                account_id=self._account_id,
                start_ms=max(since_ms - BACKFILL_OVERLAP_MS, 0),
                symbol=symbol,
                priority=RequestPriority.RECONCILE,
                on_recorded=None if self._equity is None else self._equity.request,
            )
        except Exception as exc:  # noqa: BLE001 — дозавантаження не вдалося: позиція лишається як є, повтор пізніше
            _LOG.warning(
                "protection_backfill_failed",
                account_id=str(self._account_id),
                symbol=symbol,
                error_type=type(exc).__name__,
            )

    # --- допоміжне: БД ---

    async def _tx(self, work: Callable[[AsyncSession], Awaitable[_T]]) -> _T:
        for attempt in range(1, _TX_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    return await work(session)
            except DBAPIError as exc:
                sqlstate = getattr(exc.orig, "sqlstate", None)
                if sqlstate in _RETRYABLE_SQLSTATES and attempt < _TX_ATTEMPTS:
                    _LOG.warning("protection_tx_retry", account_id=str(self._account_id), sqlstate=sqlstate)
                    continue
                raise
        raise AssertionError("недосяжно")  # pragma: no cover

    async def _refresh(
        self, session: AsyncSession, position_id: uuid.UUID, *, finalize_flip: bool = False
    ) -> PositionChange | None:
        position = await lock_position(session, position_id)
        if position.status != "OPEN":
            return None
        return await refresh_position(session, position, finalize_flip=finalize_flip)

    async def _confirm(self, symbol: str, position_id: uuid.UUID, exchange: ExchangePosition) -> None:
        if exchange.stop_loss is None:  # pragma: no cover — викликачі перевіряють
            raise ValueError("підтвердження без SL")
        stop_loss = exchange.stop_loss
        await self._tx(
            lambda s: mark_protected(s, position_id=position_id, stop_loss=stop_loss, take_profit=exchange.take_profit)
        )
        if self._symbols.setdefault(symbol, _Symbol()).pending_sl is None:
            self._degraded.discard(symbol)

    async def _load(self, position_id: uuid.UUID) -> Position:
        async with self._sessions() as session:
            return (await session.execute(select(Position).where(Position.id == position_id))).scalar_one()

    async def _load_open(self, symbol: str) -> Position | None:
        async with self._sessions() as session, session.begin():
            return await open_position(session, account_id=self._account_id, symbol=symbol)

    async def _db_qty(self, position_id: uuid.UUID) -> Decimal | None:
        position = await self._load(position_id)
        return position.qty if position.status == "OPEN" else None

    async def _emergency_active(self) -> bool:
        async with self._sessions() as session:
            run = await session.scalar(
                select(SystemState.emergency_run_id).where(SystemState.account_id == self._account_id)
            )
        return run is not None

    async def _bot_error(self, bot_id: uuid.UUID, *, reason: str) -> None:
        """Бот → `ERROR` окремою транзакцією (не разом з ордером чи позицією; модуль статусів сам повторює OCC)."""
        try:
            change = await self._tx(lambda s: mark_error(s, bot_id))
        except Exception as exc:  # noqa: BLE001 — статус не записано: входи вже блокує позиція/RiskGate; CRITICAL
            _LOG.critical(
                "protection_bot_error_not_recorded",
                bot_id=str(bot_id),
                account_id=str(self._account_id),
                error_type=type(exc).__name__,
            )
            return
        _LOG.critical(
            "protection_bot_error",
            bot_id=str(bot_id),
            account_id=str(self._account_id),
            reason=reason,
            status_before=None if change is None else change.status_before,
        )

    def _degrade(self, symbol: str, reason: str) -> None:
        if symbol not in self._degraded:
            _LOG.critical("protection_degraded", account_id=str(self._account_id), symbol=symbol, reason=reason)
        self._degraded.add(symbol)

    async def _trigger_reconcile(self, reason: str) -> None:
        if self._reconcile is None:
            _LOG.critical("protection_reconcile_needed", account_id=str(self._account_id), reason=reason)
            return
        try:
            await self._reconcile(reason)
        except Exception as exc:  # noqa: BLE001 — тригер не мав би кидати; захист продовжується
            _LOG.critical("protection_reconcile_trigger_failed", reason=reason, error_type=type(exc).__name__)


# --- чисті правила ---


def _reduces_risk(side: str, *, current: Decimal, new: Decimal) -> bool:
    """Новий SL ближчий до ціни, ніж поточний: LONG — вище, SHORT — нижче (ТЗ §9.4: лише в бік зменшення ризику)."""
    return new > current if side == "LONG" else new < current


def _beyond_stop(side: str, *, mark: Decimal, stop: Decimal) -> bool:
    """Mark-ціна вже на або за SL: ставити такий SL безглуздо (біржа відхилить) — закривати."""
    return mark <= stop if side == "LONG" else mark >= stop


def _tp_on_profit_side(side: str, *, stop: Decimal, take_profit: Decimal) -> bool:
    return take_profit > stop if side == "LONG" else take_profit < stop


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(max(ms, 0) / 1_000)
