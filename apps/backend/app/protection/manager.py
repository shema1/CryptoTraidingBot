"""Position Protection Manager (ТЗ §9; документ блоку Б1 §6.2; T4.3).

Один менеджер на акаунт біржі. Він отримує події від супервізора потоку (`ProtectionHooks`: кожен **новий** fill — з
WS і з дозавантаження — і кожен `PositionUpdate`), тримає по одній черзі задач на символ і гарантує інваріант:

    позиція без підтвердженого біржового SL існує не довше `protection_timeout_s` від першого fill (ТЗ §9.2).

Черга символу виконує задачі строго по одній (це і є «лок символу» Б1 §6.2): трейлінг, відновлення, перевірка
розміру й захист нової позиції не перетинаються, а довга задача одного символу не затримує інший. Хуки синхронні:
лише ставлять задачу, диспетчер потоку на захист не чекає. Прибирання після закриття (залишкові умовні ордери) іде
окремою задачею поза чергою, щоб не затримати захист наступної позиції символу. Задача, що впала з винятком, — CRITICAL,
«захист погіршений» і повторна перевірка символу через `SL_BACKOFF_MS` (захист не зупиняється мовчки).

**Нова позиція** (`ENTRY_FILLED_UNPROTECTED`, `positions.py`). Задача `_protect_new` — це і таймер дедлайну: вона
стартує з першим fill входу (або при `start()` / перевірці символу — для позицій і виконаних входів без позиції, що
лишилися з минулого запуску чи після збою) і не чекає подій.
1. Читання позиції (REST, `PROTECTION`): ненульовий `stop_loss` → `PROTECTED` (нативний SL входу, ТЗ §9.1).
2. Немає — fallback `set_position_protection` з `orders.sl_price` входу (TP — лише поки біржа його не відхилила); до
   `SL_RETRIES` повторів з backoff, кожен виклик обмежений залишком вікна; `RequestRejected(ZERO_POSITION)` — лише
   перечитати позицію (REST ще не бачить її одразу після fill); підтвердження — лише з позиції.
3. Mark-ціна вже за SL — закриття одразу.
4. Вікно спроб закінчується за `DEADLINE_READ_MS + SEND_MARGIN_MS` до дедлайну: поточна спроба скасовується; одне
   REST-читання з бюджетом `DEADLINE_READ_MS` (SL є → `PROTECTED`); немає SL або читання не вдалося → примусове
   закриття `reduceOnly` market (`submit_order(priority=PROTECTION)`), на запис і чергу лімітера лишається
   `SEND_MARGIN_MS` — відправка не пізніше дедлайну. Дедлайн уже минув (рестарт, запізнілий fill) — читання все одно
   з повним бюджетом: позицію з нативним SL не закриваємо через короткий таймаут. Біржа вже не бачить позиції →
   спершу дозавантаження fills: позиція закрилась (SL/TP спрацював) — без закриття й без `ERROR`.

**Примусове закриття** (`_force_close`): бот → `ERROR` і CRITICAL одразу після першої відправки; `ACCEPTED`/`FOUND`
не означає «закрито» — позицію PPM читає сам; ще є → повтор новим `clientOrderId` через `protection_retry_s`, усього
`1 + CLOSE_RETRIES` відправок; далі — Emergency Stop акаунта `CRITICAL_ERROR` (`emergency.request_emergency_stop`),
«захист погіршений» і повтори постановки SL (без нових закриттів: закриває протокол Emergency Stop, рішення 0031 п. 5).
Позиція біржі протилежної сторони — нічого не відправляємо: CRITICAL і звірка.

**Захищена позиція.** Кожен fill і кожен `PositionUpdate` звіряють розмір і SL: SL зник → «захист погіршений»
(`degraded` — `RiskGate` блокує нові входи акаунта, п. 3), відновлення з останнього **підтвердженого**
`positions.sl_price` кожні `protection_retry_s`, CRITICAL; SL біржі далі за підтверджений (ручне віддалення чи
застарілий кадр) — не записується, SL повертається до підтвердженого; розмір біржі ≠ розміру з fills →
дозавантаження fills символу; не зійшлося — тригер звірки.

Кадр WS **без SL** сам нічого не доводить: він міг бути знятий ще до підтвердження SL. Тому SL, mark-ціну, сторону й
розмір бере свіже REST-читання (той самий `_check`): SL немає — «SL зник», як вище; не прочиталося — «захист
погіршений» і повтор, без сліпої постановки SL; SL є — без деградації, але через `STOP_RECHECK_MS` від останнього
такого кадру ще одне читання, бо REST міг відставати від WS (рішення 0072).

**Рух SL** (`tighten_stop_loss`) — лише в бік зменшення ризику (LONG — вгору, SHORT — вниз), перевірка до виклику
біржі з поточним SL позиції біржі; ціну викликач округлює до `tickSize` у бік меншого ризику; підтвердженим вважається
SL біржі, не гірший за цільовий. Під активним Emergency Stop — відмова (рішення 0031 п. 5). Невдача → «захист
погіршений», повтори кожні `protection_retry_s` до підтвердження.

**Позицію закрито** (`PositionUpdate` без позиції, REST 0): дозавантаження fills символу і фіналізація з fills
(`CLOSED` лише коли виходи = входам; `FLIPPED` — лише якщо дозавантаження вдалося, і тоді звірка), знімок капіталу
(`EquityRecorder.request()`, `COOLDOWN` без чекання хвилини), далі — скасування залишкових умовних ордерів біржі
(`client_order_id` порожній), створених не пізніше закриття, якщо символ порожній і на біржі, і в БД.

Транзакції PPM не оновлюють `bots` разом із позицією чи ордером (статус бота — окремо, модулем статусів); повтор при
`40P01`/`40001`/`23505`. Лок входів акаунта PPM не бере. Мережевий виклик — ніколи у відкритій транзакції.
Залишковий ризик: дедлайн рахується від часу fill біржі за локальним годинником (розсинхрон до 1 с — `ClockGuard`)
і `SEND_MARGIN_MS` покриває його разом із записом write-ahead; довша черга лімітера `PROTECTION` (хвиля запитів кількох
акаунтів, T3.8) може відсунути саму відправку.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Any, Final, Protocol, TypeVar

from sqlalchemy import func, select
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
    unlinked_entries,
)
from app.risk.models import SystemState
from app.trading.bot_status import mark_error
from app.trading.fills import FillOutcome, FillResult, ingest_fill
from app.trading.models import Fill, Order, Position
from app.trading.order_state import NewOrder, create_order
from app.trading.submission import ReconcileTrigger, Sleep, SubmissionPolicy, SubmitOutcome, submit_order

_LOG = get_logger("app.protection.manager")
_T = TypeVar("_T")

# До 3 повторів `set_position_protection` у вікні `protection_timeout_s` (ТЗ §9.2 п. 1) — разом 1 + 3 виклики.
SL_RETRIES: Final = 3
# Перша пауза між спробами SL; далі подвоюється (250, 500, 1000 мс) і не виходить за вікно. Та сама пауза — перед
# повторною перевіркою символу після задачі, що впала.
SL_BACKOFF_MS: Final = 250
# Бюджет останнього читання позиції перед закриттям (Б1 §6.2, рев'ю T4.0).
DEADLINE_READ_MS: Final = 1_000
# Запас між кінцем останнього читання і дедлайном: write-ahead ордера закриття (два коміти), черга лімітера
# `PROTECTION` і розсинхрон годинника з біржею до 1 с (`CLOCK_DRIFT_LIMIT_MS`, ТЗ §4.3).
SEND_MARGIN_MS: Final = 1_500
# Межа для викликів біржі в черзі символу поза вікном дедлайну (перевірка, відновлення/рух SL, читання при закритті,
# мережева частина дозавантаження fills): задача символу не тримає чергу довше, ніж треба, — позаду може стояти
# fill нової позиції (рев'ю T4.3). Не вклалося — «не підтверджено» і повтор.
CALL_BUDGET_MS: Final = 2_000
# Кадр WS без SL, а REST-читання SL показує: кадр або застарів (знятий до постановки SL), або REST відстає від WS і SL
# справді зник. Через стільки від останнього такого кадру — ще одне читання. Менше за найменший
# `protection_timeout_s` (3 с), щоб зникнення SL, якого REST ще не бачив, не чекало звірки (рішення 0072).
STOP_RECHECK_MS: Final = 2_000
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
# Причини `_check` після кадру без SL: одразу за кадром і відкладена.
_FRAME_WITHOUT_STOP: Final = "frame_without_stop"
_STOP_RECHECK: Final = "stop_recheck"


class EquityRequester(Protocol):
    """`EquityRecorder.request()` — позачерговий знімок капіталу (T3.4)."""

    def request(self) -> None: ...


@dataclass(frozen=True, slots=True)
class ProtectionPolicy:
    """Часові параметри PPM, мс. `from_settings` — з `protection_timeout_s` / `protection_retry_s`.

    Вікно спроб SL = `timeout_ms − deadline_read_ms − send_margin_ms` (за замовчуванням 5000 − 1000 − 1500 = 2500 мс;
    за найменшого `protection_timeout_s` = 3 с — 500 мс): воно має бути додатним."""

    timeout_ms: int
    retry_ms: int
    deadline_read_ms: int = DEADLINE_READ_MS
    send_margin_ms: int = SEND_MARGIN_MS
    sl_retries: int = SL_RETRIES
    sl_backoff_ms: int = SL_BACKOFF_MS
    close_retries: int = CLOSE_RETRIES

    def __post_init__(self) -> None:
        names = (
            "timeout_ms",
            "retry_ms",
            "deadline_read_ms",
            "send_margin_ms",
            "sl_retries",
            "sl_backoff_ms",
            "close_retries",
        )
        for name in names:
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} має бути невід'ємний int")
        if self.timeout_ms <= 0 or self.retry_ms <= 0 or self.deadline_read_ms <= 0 or self.sl_backoff_ms <= 0:
            raise ValueError("timeout_ms, retry_ms, deadline_read_ms і sl_backoff_ms мають бути > 0")
        if self.deadline_read_ms + self.send_margin_ms >= self.timeout_ms:
            raise ValueError("deadline_read_ms + send_margin_ms має бути меншим за timeout_ms: інакше на SL немає часу")

    @property
    def window_ms(self) -> int:
        """Скільки від першого fill триває вікно спроб SL."""
        return self.timeout_ms - self.deadline_read_ms - self.send_margin_ms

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
    recheck_due_ms: int | None = None
    # Останній кадр WS без SL + `STOP_RECHECK_MS`: SL має підтвердити REST-читання, почате не раніше цього часу.
    stop_recheck_ms: int | None = None
    # SL, до якого PPM підтягує стоп, але біржа ще не підтвердила (рух не вдався, §9.4).
    pending_sl: Decimal | None = None
    mismatches: int = 0
    # Серія проблемних повторних перевірок символу (збій задачі, біржа не бачить позиції, протилежна сторона, …):
    # пауза росте від `sl_backoff_ms` до `retry_ms`, CRITICAL і звірка — раз на серію. Скидається, лише коли символ
    # знову здоровий (SL підтверджено, позицію закрито, позиції немає).
    streak: int = 0
    reconcile_sent: bool = False


class _Unknown:
    """Читання позиції не вдалося (виняток біржі чи вичерпаний бюджет): «SL не підтверджено»."""


_UNKNOWN: Final = _Unknown()
_Read = ExchangePosition | None | _Unknown


class _SetResult(Enum):
    ACCEPTED = "ACCEPTED"
    ZERO_POSITION = "ZERO_POSITION"  # REST ще не бачить позицію — лише перечитати
    REJECTED = "REJECTED"  # біржа відмовила (напр. ціна TP вже пройдена)
    FAILED = "FAILED"  # таймаут, 5xx, бюджет вичерпано — результат невідомий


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
        on_worker_died: Callable[[str], None] | None = None,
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
        # Нагляд акаунта (T5.1): воркер символу помер — блок входів акаунта до перезапуску й нової звірки.
        self._on_worker_died = on_worker_died
        self._symbols: dict[str, _Symbol] = {}
        self._degraded: set[str] = set()
        # Позиції, для яких примусове закриття не вдалося (запущено Emergency Stop): далі — лише постановка SL.
        self._close_failed: set[uuid.UUID] = set()
        self._background: set[asyncio.Task[None]] = set()
        # Ордери, fills яких не вкладаються в позицію бота (`PositionAnomaly`): CRITICAL і звірка — один раз на ордер.
        self._anomalies: set[uuid.UUID] = set()
        self._closed = False

    # --- життєвий цикл ---

    async def start(self) -> None:
        """Перевірити кожен символ акаунта з `OPEN`-позицією або виконаним входом без позиції (рестарт, збій між
        записом fill і позиції): незахищені — одразу за своїм дедлайном."""
        async with self._sessions() as session:
            positions = (
                await session.execute(
                    select(Position.symbol).where(Position.account_id == self._account_id, Position.status == "OPEN")
                )
            ).scalars()
            entries = (
                await session.execute(unlinked_entries(self._account_id).with_only_columns(Order.symbol))
            ).scalars()
            symbols = sorted(set(positions) | set(entries))
        for symbol in symbols:
            self._enqueue(symbol, _CheckJob("start"))

    async def stop(self) -> None:
        """Зупинити черги (процес завершується; SL лишається на біржі). Очікувачі `tighten_stop_loss` — `False`."""
        self._closed = True
        tasks = [t for state in self._symbols.values() for t in (state.task, state.recheck) if t is not None]
        tasks += list(self._background)
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        for state in self._symbols.values():
            while not state.queue.empty():
                job = state.queue.get_nowait()
                if isinstance(job, _TightenJob):
                    _resolve(job.done, False)
                state.queue.task_done()

    async def idle(self) -> None:
        """Дочекатися, поки всі черги символів порожні й фонове прибирання завершене (тести, акуратна зупинка)."""
        for state in list(self._symbols.values()):
            await state.queue.join()
        while self._background:
            await asyncio.gather(*list(self._background), return_exceptions=True)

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
        """Підтягнути SL відкритої позиції в бік зменшення ризику. `True` — біржа підтвердила SL, не гірший за цей.

        Ціну округлює до `tickSize` викликач (у бік меншого ризику). Віддалення SL, SL з того боку від mark-ціни,
        відсутність захищеної позиції чи активний Emergency Stop — `False` без запису на біржу. Невдача запису —
        «захист погіршений» і повтори кожні `protection_retry_s` (§9.4)."""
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
            if isinstance(job, _TightenJob):
                _resolve(job.done, False)
            return
        state = self._symbols.get(symbol)
        if state is None:
            state = self._symbols[symbol] = _Symbol()
        state.queue.put_nowait(job)
        if state.task is None or state.task.done():
            state.task = asyncio.create_task(self._worker(symbol, state), name=f"ppm:{symbol}")
            state.task.add_done_callback(functools.partial(self._worker_done, symbol))

    def _worker_done(self, symbol: str, task: asyncio.Task[None]) -> None:
        """Воркер символу нескінченний: завершення не через `stop()` — смерть. CRITICAL, новий воркер тієї самої
        черги з паузою, що росте (`_retry`: незахищена позиція не чекає); спершу — хук нагляду акаунта (блок входів)."""
        if self._closed:
            return
        error = None if task.cancelled() else task.exception()
        _LOG.critical(
            "protection_worker_died",
            account_id=str(self._account_id),
            symbol=symbol,
            cancelled=task.cancelled(),
            error_type=None if error is None else type(error).__name__,
        )
        try:
            # Спершу блок входів (fail-closed), потім повтор черги символу.
            if self._on_worker_died is not None:
                self._on_worker_died(symbol)
        except Exception as exc:  # noqa: BLE001 — колбек задачі: збій нагляду лише CRITICAL
            _LOG.critical(
                "protection_worker_hook_failed",
                account_id=str(self._account_id),
                symbol=symbol,
                error_type=type(exc).__name__,
            )
        finally:
            self._retry(symbol, "worker_died")

    async def _worker(self, symbol: str, state: _Symbol) -> None:
        while True:
            job = await state.queue.get()
            try:
                await self._run(symbol, job)
            except asyncio.CancelledError:
                if isinstance(job, _TightenJob):
                    _resolve(job.done, False)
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
                if isinstance(job, _TightenJob):
                    _resolve(job.done, False)
                self._degrade(symbol, "job_failed")
                # Незахищена позиція чекати `protection_retry_s` не може: перший повтор майже одразу (дедлайн той
                # самий), далі пауза подвоюється до `protection_retry_s` — детермінований збій не крутить цикл.
                self._retry(symbol, "job_failed")
                await self._reconcile_once(symbol, "protection_job_failed")
            finally:
                state.queue.task_done()

    def _schedule_check(self, symbol: str, reason: str, *, delay_ms: int | None = None) -> None:
        """Перевірка символу через `delay_ms` (за замовчуванням `protection_retry_s`). На символ — одна відкладена;
        раніша заміняє пізнішу."""
        delay = self._policy.retry_ms if delay_ms is None else delay_ms
        state = self._symbols.setdefault(symbol, _Symbol())
        due = now_ms() + delay
        if self._closed:
            return
        if state.recheck is not None and not state.recheck.done():
            if state.recheck_due_ms is not None and state.recheck_due_ms <= due:
                return
            state.recheck.cancel()

        async def later() -> None:
            await self._sleep(delay)
            state.recheck_due_ms = None
            self._enqueue(symbol, _CheckJob(reason))

        state.recheck_due_ms = due
        state.recheck = asyncio.create_task(later(), name=f"ppm-recheck:{symbol}")

    def _retry(self, symbol: str, reason: str) -> None:
        """Повторна перевірка проблемного символу з паузою, що росте: `sl_backoff_ms` → … → `retry_ms`."""
        state = self._symbols.setdefault(symbol, _Symbol())
        state.streak += 1
        delay = min(self._policy.sl_backoff_ms * 2 ** min(state.streak - 1, 16), self._policy.retry_ms)
        self._schedule_check(symbol, reason, delay_ms=delay)

    def _healthy(self, symbol: str) -> None:
        """Символ знову здоровий: серія повторів і «звірку вже просили» скидаються."""
        state = self._symbols.setdefault(symbol, _Symbol())
        state.streak = 0
        state.reconcile_sent = False

    async def _reconcile_once(self, symbol: str, reason: str) -> bool:
        """Тригер звірки — раз на серію проблем символу. `True` — це перший у серії (викликач пише CRITICAL)."""
        state = self._symbols.setdefault(symbol, _Symbol())
        if state.reconcile_sent:
            return False
        state.reconcile_sent = True
        await self._trigger_reconcile(reason)
        return True

    def _spawn(self, work: Coroutine[Any, Any, None], name: str) -> None:
        """Фонова задача поза чергою символу (прибирання після закриття)."""
        if self._closed:
            work.close()
            return
        task = asyncio.create_task(work, name=name)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    async def _run(self, symbol: str, job: _Job) -> None:
        if isinstance(job, _FillJob):
            await self._on_fill(symbol, job)
        elif isinstance(job, _PositionJob):
            await self._on_position(symbol, job.update)
        elif isinstance(job, _CheckJob):
            await self._check(symbol, reason=job.reason)
        else:
            _resolve(job.done, await self._tighten(symbol, job.stop_loss))

    # --- обробники ---

    async def _on_fill(self, symbol: str, job: _FillJob) -> None:
        order_id = job.result.order_id
        if order_id is None:  # UNKNOWN_ORDER не потрапляє сюди (лише RECORDED), але не довіряємо
            return
        change = await self._apply(symbol, order_id, since_ms=job.fill.ts_ms)
        if change is not None:
            await self._after_change(symbol, change, reason="fill")

    async def _apply(self, symbol: str, order_id: uuid.UUID, *, since_ms: int) -> PositionChange | None:
        """`apply_fill` у власній транзакції; виходи більші за входи — дозавантаження і, лише якщо воно вдалося,
        фіналізація розвороту. Аномалія — CRITICAL і звірка."""
        try:
            change = await self._tx(lambda s: apply_fill(s, account_id=self._account_id, order_id=order_id))
            if change is not None and change.needs_backfill:
                if not await self._backfill(symbol, since_ms=since_ms):
                    self._retry(symbol, "backfill_failed")
                    return change
                change = await self._tx(
                    lambda s: apply_fill(s, account_id=self._account_id, order_id=order_id, finalize_flip=True)
                )
        except PositionAnomaly as exc:
            first = order_id not in self._anomalies
            self._anomalies.add(order_id)
            (_LOG.critical if first else _LOG.debug)(
                "protection_position_anomaly",
                account_id=str(self._account_id),
                symbol=symbol,
                order_id=str(order_id),
                problem=str(exc),
            )
            if first:
                await self._trigger_reconcile("position_anomaly")
            return None
        return change

    async def _after_change(self, symbol: str, change: PositionChange, *, reason: str) -> None:
        if change.closed:
            if change.newly_closed:
                await self._after_close(symbol, change)
        elif change.needs_backfill:
            return  # чекає на fills (повторна перевірка вже запланована)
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
                if await self._confirm(symbol, current, exchange):
                    self._healthy(symbol)  # нова позиція захищена: попередня серія проблем символу завершена
            else:
                await self._protect_new(symbol, current.id)
            return
        if exchange.stop_loss is None:
            # Кадр міг бути знятий ще до підтвердження SL: ні CRITICAL, ні постановки SL, ні закриття за його
            # mark-ціною — усе вирішує свіже читання (рішення 0072).
            # Кожен такий кадр починає паузу заново: SL міг зникнути саме перед ним.
            self._symbols.setdefault(symbol, _Symbol()).stop_recheck_ms = now_ms() + STOP_RECHECK_MS
            await self._check(symbol, reason=_FRAME_WITHOUT_STOP)
            return
        await self._verify(symbol, current, exchange)

    def _after_stop_read(self, symbol: str, read: ExchangePosition, *, read_at_ms: int) -> None:
        """Кадр без SL: читання теж без SL — питання вирішено (далі `_restore`); SL є — потрібне ще одне читання, почате
        не раніше ніж через `STOP_RECHECK_MS` від останнього такого кадру (REST може відставати від WS). Без деградації.

        Відкладена перевірка на символ одна, раніша заміняє пізнішу, тож будь-яка перевірка до кінця паузи планує її
        решту знову: інакше вона могла б прочитати ще застарілий REST і скасувати потрібну. `min` — системний годинник
        відступив назад: пауза починається від цього читання, а не триває стільки, на скільки він відступив."""
        state = self._symbols.setdefault(symbol, _Symbol())
        due = state.stop_recheck_ms
        if due is None:
            return
        if read.stop_loss is None or read_at_ms >= due:
            state.stop_recheck_ms = None
            return
        state.stop_recheck_ms = due = min(due, read_at_ms + STOP_RECHECK_MS)
        self._schedule_check(symbol, _STOP_RECHECK, delay_ms=min(max(due - now_ms(), 0), STOP_RECHECK_MS))

    async def _check(self, symbol: str, *, reason: str) -> None:
        adopted = await self._adopt_entries(symbol)
        current = await self._load_open(symbol)
        if current is None:
            if adopted:
                self._recovered(symbol)
                self._healthy(symbol)
            return
        if current.protection_status == UNPROTECTED:
            await self._protect_new(symbol, current.id)
            return
        read_at_ms = now_ms()
        read = await self._read(symbol, budget_ms=CALL_BUDGET_MS)
        if reason in (_FRAME_WITHOUT_STOP, _STOP_RECHECK):
            _LOG.info(
                "protection_frame_without_stop",
                account_id=str(self._account_id),
                symbol=symbol,
                check=reason,
                outcome=_read_outcome(read, current.side),
            )
        if isinstance(read, _Unknown):
            self._degrade(symbol, "position_unreadable")
            self._retry(symbol, "position_unreadable")
            return
        if read is None:
            await self._closed_on_exchange(symbol, current)
            return
        if read.side.value != current.side:
            await self._side_mismatch(symbol, current, read)
            return
        self._after_stop_read(symbol, read, read_at_ms=read_at_ms)
        await self._verify(symbol, current, read, adopted=adopted)
        _LOG.debug("protection_checked", account_id=str(self._account_id), symbol=symbol, reason=reason)

    async def _adopt_entries(self, symbol: str) -> bool:
        """Виконані входи символу без позиції (`filled_qty > 0`, `position_id IS NULL` — той самий предикат, що в
        `RiskGate`): fill записано, а позицію — ні (збій чи рестарт між транзакціями). Створити позицію зараз."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    unlinked_entries(self._account_id)
                    .where(Order.symbol == symbol)
                    .with_only_columns(
                        Order.id, select(func.min(Fill.ts_ms)).where(Fill.order_id == Order.id).scalar_subquery()
                    )
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        adopted = True
        for order_id, first_fill_ms in rows:
            if order_id in self._anomalies:
                continue
            _LOG.warning(
                "protection_entry_without_position",
                account_id=str(self._account_id),
                symbol=symbol,
                order_id=str(order_id),
            )
            try:
                change = await self._apply(symbol, order_id, since_ms=first_fill_ms or now_ms())
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — збій одного входу не блокує захист відкритої позиції символу
                adopted = False
                first = self._symbols.setdefault(symbol, _Symbol()).streak == 0
                (_LOG.critical if first else _LOG.warning)(
                    "protection_adopt_failed",
                    account_id=str(self._account_id),
                    symbol=symbol,
                    order_id=str(order_id),
                    error_type=type(exc).__name__,
                )
                self._degrade(symbol, "adopt_failed")
                self._retry(symbol, "adopt_failed")
                continue
            if change is not None and change.newly_closed:
                await self._after_close(symbol, change)
        return adopted

    async def _verify(
        self, symbol: str, current: Position, exchange: ExchangePosition, *, adopted: bool = True
    ) -> None:
        """Захищена позиція: SL є, розмір збігається з fills; інакше — відновлення / дозавантаження / звірка.

        Серія повторів символу скидається лише тут і лише після повної перевірки: SL підтверджено, цілі
        підтягування немає, розмір збігається, усиновлення входів не впало (`adopted`)."""
        state = self._symbols.setdefault(symbol, _Symbol())
        if exchange.stop_loss is None:
            await self._restore(symbol, current, exchange)
            return
        target = state.pending_sl
        if target is not None and _reduces_risk(current.side, current=exchange.stop_loss, new=target):
            await self._apply_sl(symbol, current, exchange, target, reason="tighten_retry")
            return
        if not await self._confirm(symbol, current, exchange):
            return
        if exchange.qty != current.qty:
            await self._size_mismatch(symbol, current, exchange)
            return
        state.mismatches = 0
        if adopted and state.pending_sl is None:
            self._healthy(symbol)

    # --- нова позиція: дедлайн ---

    async def _protect_new(self, symbol: str, position_id: uuid.UUID) -> None:
        current = await self._load(position_id)
        if current.status != "OPEN" or current.protection_status != UNPROTECTED:
            return
        if current.unprotected_since_ms is None:  # pragma: no cover — CHECK `unprotected_has_since`
            raise RuntimeError("незахищена позиція без unprotected_since_ms")
        if position_id in self._close_failed:
            await self._repair_after_failed_close(symbol, current)
            return
        deadline = current.unprotected_since_ms + self._policy.timeout_ms
        window_end = current.unprotected_since_ms + self._policy.window_ms
        sl_price, tp_price = await self._entry_protection(current)
        context = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(position_id)}
        attempts = 0
        while now_ms() < window_end:
            read = await self._read(symbol, budget_ms=window_end - now_ms())
            if isinstance(read, ExchangePosition) and read.side.value == current.side:
                if read.stop_loss is not None:
                    if await self._confirm(symbol, current, read):
                        self._healthy(symbol)
                    return
                if sl_price is None:
                    _LOG.critical("protection_no_stop_price", **context)
                    break
                if _beyond_stop(current.side, mark=read.mark_price, stop=sl_price):
                    _LOG.critical("protection_mark_beyond_stop", mark=str(read.mark_price), sl=str(sl_price), **context)
                    break
                if attempts > self._policy.sl_retries:
                    _LOG.error("protection_sl_retries_exhausted", attempts=attempts, **context)
                    break
                attempts += 1
                result = await self._set_protection(
                    symbol, current.side, sl_price, tp_price, budget_ms=window_end - now_ms()
                )
                if result is _SetResult.REJECTED and tp_price is not None:
                    _LOG.warning("protection_retry_without_take_profit", **context)
                    tp_price = None  # можливо, ціна вже пройшла TP: SL важливіший
            elif isinstance(read, ExchangePosition):
                # Одне читання протилежної сторони (застарілий стан попередньої позиції?) не зупиняє таймер:
                # опитування триває до кінця вікна, рішення — на останньому читанні.
                _LOG.warning("protection_side_mismatch_read", exchange_side=read.side.value, **context)
            pause = min(self._policy.sl_backoff_ms * 2 ** max(attempts - 1, 0), window_end - now_ms())
            if pause > 0:
                await self._sleep(pause)
        # Повний бюджет і тоді, коли дедлайн уже минув: позицію з SL не закриваємо через короткий таймаут читання.
        final = await self._read(symbol, budget_ms=self._policy.deadline_read_ms)
        if isinstance(final, ExchangePosition) and final.side.value != current.side:
            await self._side_mismatch(symbol, current, final)
            return
        if isinstance(final, ExchangePosition) and final.stop_loss is not None:
            if await self._confirm(symbol, current, final):
                self._healthy(symbol)
            return
        if final is None:
            # Біржа підтвердила, що позиції немає: закривати нічого (reduceOnly біржа відхилить). Найімовірніше, її
            # закрив SL/TP — дозавантажити fills і фіналізувати; не вийшло — швидка повторна перевірка.
            _LOG.warning("protection_deadline_flat", deadline_ms=deadline, attempts=attempts, **context)
            await self._closed_on_exchange(symbol, current)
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

    async def _repair_after_failed_close(self, symbol: str, current: Position) -> None:
        """Закриття не вдалося, Emergency Stop запущено: PPM лише ставить SL (рішення 0031 п. 5), повтори кожні
        `protection_retry_s` до підтвердження."""
        context = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(current.id)}
        self._degrade(symbol, "force_close_failed")
        sl_price, _ = await self._entry_protection(current)
        read = await self._read(symbol, budget_ms=self._policy.deadline_read_ms)
        if read is None:
            await self._closed_on_exchange(symbol, current)
            return
        if isinstance(read, ExchangePosition) and read.side.value == current.side:
            if read.stop_loss is not None:
                await self._confirm(symbol, current, read)
                return
            if sl_price is not None and not _beyond_stop(current.side, mark=read.mark_price, stop=sl_price):
                await self._set_protection(
                    symbol, current.side, sl_price, None, budget_ms=self._policy.deadline_read_ms
                )
                after = await self._read(symbol, budget_ms=self._policy.deadline_read_ms)
                if isinstance(after, ExchangePosition) and after.stop_loss is not None:
                    await self._confirm(symbol, current, after)
                    return
        _LOG.critical("protection_unprotected_after_failed_close", **context)
        self._schedule_check(symbol, "unprotected_after_failed_close")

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
    ) -> _SetResult:
        """Один виклик `set_position_protection` (підтвердження — лише читанням позиції)."""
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
            return _SetResult.FAILED
        except RequestRejected as exc:
            if exc.code == ZERO_POSITION_CODE:
                _LOG.warning("protection_set_rejected", code=exc.code, **context)
                return _SetResult.ZERO_POSITION
            _LOG.error("protection_set_rejected", code=exc.code, **context)
            return _SetResult.REJECTED
        except ExchangeError as exc:
            _LOG.warning("protection_set_failed", error_type=type(exc).__name__, **context)
            return _SetResult.FAILED
        _LOG.info("protection_set_accepted", **context)
        return _SetResult.ACCEPTED

    # --- примусове закриття ---

    async def _force_close(self, symbol: str, position: Position, read: _Read, *, reason: str) -> None:
        context = {
            "account_id": str(self._account_id),
            "symbol": symbol,
            "position_id": str(position.id),
            "bot_id": str(position.bot_id),
            "reason": reason,
        }
        if position.id in self._close_failed:
            # Emergency Stop уже запущено через невдале закриття: закриває протокол, PPM — лише SL (рішення 0031 п. 5).
            _LOG.warning("protection_force_close_skipped_emergency", **context)
            self._degrade(symbol, "force_close_failed")
            self._schedule_check(symbol, "force_close_failed")
            return
        _LOG.critical("protection_force_close", **context)
        bot_marked = False
        for attempt in range(1 + self._policy.close_retries):
            if attempt > 0:
                await self._sleep(self._policy.retry_ms)
                read = await self._read(symbol, budget_ms=CALL_BUDGET_MS)
            if read is None:
                _LOG.warning("protection_force_close_flat", attempt=attempt, **context)
                await self._sync_closed(symbol, position.id)
                return
            if isinstance(read, ExchangePosition) and read.side.value != position.side:
                await self._side_mismatch(symbol, position, read)
                return
            qty = read.qty if isinstance(read, ExchangePosition) else await self._db_qty(position.id)
            if qty is None:
                _LOG.info("protection_force_close_position_closed_in_db", attempt=attempt, **context)
                return
            outcome = await self._send_close(position, qty, attempt=attempt, context=context)
            if not bot_marked:
                bot_marked = True
                await self._bot_error(position.bot_id, reason=reason)
            if outcome in (SubmitOutcome.ACCEPTED, SubmitOutcome.FOUND):
                read = await self._read(symbol, budget_ms=CALL_BUDGET_MS)
                if read is None:
                    await self._sync_closed(symbol, position.id)
                    return
        read = await self._read(symbol, budget_ms=CALL_BUDGET_MS)
        if read is None:
            await self._sync_closed(symbol, position.id)
            return
        _LOG.critical("protection_force_close_failed", attempts=1 + self._policy.close_retries, **context)
        self._close_failed.add(position.id)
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
                reconcile=self._reconcile,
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
            if exchange.stop_loss is None or reason == "stop_loosened":
                # SL немає, або підтверджений SL уже пройдено, а на біржі ширший: ризик більший за розрахований.
                _LOG.critical("protection_mark_beyond_stop", mark=str(exchange.mark_price), **context)
                await self._force_close(symbol, current, exchange, reason="mark_beyond_stop")
            else:
                # Підтягування запізнилося (ціна вже за цільовим SL): ціль знято, наявний SL перевірить повтор.
                _LOG.error("protection_tighten_beyond_mark", mark=str(exchange.mark_price), **context)
                self._symbols.setdefault(symbol, _Symbol()).pending_sl = None
                self._retry(symbol, reason)
            return False
        accepted = await self._set_protection(symbol, current.side, target, None, budget_ms=CALL_BUDGET_MS)
        read = await self._read(symbol, budget_ms=CALL_BUDGET_MS) if accepted is _SetResult.ACCEPTED else _UNKNOWN
        if (
            isinstance(read, ExchangePosition)
            and read.stop_loss is not None
            and not _reduces_risk(current.side, current=read.stop_loss, new=target)
        ):
            state = self._symbols.setdefault(symbol, _Symbol())
            if state.pending_sl is not None and not _reduces_risk(
                current.side, current=read.stop_loss, new=state.pending_sl
            ):
                state.pending_sl = None  # підтверджений SL не гірший за той, до якого підтягували
            await self._confirm(symbol, current, read)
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
        read = await self._read(symbol, budget_ms=CALL_BUDGET_MS)
        if not isinstance(read, ExchangePosition) or read.side.value != current.side:
            _LOG.warning("protection_tighten_position_unreadable", **context)
            return False
        references = [p for p in (read.stop_loss, current.sl_price) if p is not None]
        if not references or not all(_reduces_risk(current.side, current=ref, new=stop_loss) for ref in references):
            _LOG.error(
                "protection_tighten_refused_direction",
                side=current.side,
                exchange_sl=None if read.stop_loss is None else str(read.stop_loss),
                confirmed_sl=None if current.sl_price is None else str(current.sl_price),
                **context,
            )
            return False
        state = self._symbols.setdefault(symbol, _Symbol())
        state.pending_sl = stop_loss
        return await self._apply_sl(symbol, current, read, stop_loss, reason="tighten")

    # --- закриття позиції ---

    async def _closed_on_exchange(self, symbol: str, current: Position) -> None:
        backfilled = await self._backfill(symbol, since_ms=current.opened_at_ms)
        change = await self._tx(lambda s: self._refresh(s, current.id))
        if change is not None and change.needs_backfill and backfilled:
            change = await self._tx(lambda s: self._refresh(s, current.id, finalize_flip=True))
        if change is None or change.closed:
            if change is not None and change.newly_closed:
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
            await self._reconcile_once(symbol, "position_flat_on_exchange")
        # Біржа вже підтвердила, що позиції немає: поспішати нікуди, пауза росте до `protection_retry_s`.
        self._retry(symbol, "flat_on_exchange")

    async def _sync_closed(self, symbol: str, position_id: uuid.UUID) -> None:
        current = await self._load(position_id)
        if current.status == "OPEN":
            await self._closed_on_exchange(symbol, current)

    async def _after_close(self, symbol: str, change: PositionChange) -> None:
        state = self._symbols.setdefault(symbol, _Symbol())
        state.pending_sl = None
        state.stop_recheck_ms = None
        state.mismatches = 0
        self._close_failed.discard(change.position_id)
        self._recovered(symbol)
        self._healthy(symbol)
        if self._equity is not None:
            self._equity.request()
        if change.flipped:
            await self._trigger_reconcile("position_flipped")
        if change.closed_at_ms is not None:
            self._spawn(self._cancel_leftovers(symbol, closed_at_ms=change.closed_at_ms), f"ppm-leftovers:{symbol}")

    async def _cancel_leftovers(self, symbol: str, *, closed_at_ms: int) -> None:
        """§9.4: після закриття — скасувати залишкові умовні ордери біржі (TP/SL позиції Bybit деактивує сам,
        рішення 0035; тут — лише те, що лишилось активним). Не чіпаємо нічого, поки на символі є позиція, і лише ордери,
        створені не пізніше закриття: TP/SL нової позиції мають той самий вигляд, але з'являються після її входу."""
        context = {"account_id": str(self._account_id), "symbol": symbol}
        try:
            if await self._load_open(symbol) is not None:
                return
            positions = await self._adapter.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[symbol])
            if any(p.symbol == symbol for p in positions):
                return
            orders = await self._adapter.fetch_open_orders(priority=RequestPriority.RECONCILE, symbol=symbol)
            leftovers = [
                order
                for order in orders
                if order.symbol == symbol
                and order.stop_order_type is not None
                and order.client_order_id is None
                and order.created_at_ms <= closed_at_ms
            ]
            if not leftovers:
                return
            positions = await self._adapter.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[symbol])
            if any(p.symbol == symbol for p in positions) or await self._load_open(symbol) is not None:
                return
        except ExchangeError as exc:
            _LOG.warning("protection_leftovers_unreadable", error_type=type(exc).__name__, **context)
            return
        except Exception as exc:  # noqa: BLE001 — фонове прибирання: збій не зачіпає захист
            _LOG.error("protection_leftovers_failed", error_type=type(exc).__name__, **context)
            return
        for order in leftovers:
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
            if change.newly_closed:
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
            await self._reconcile_once(symbol, "position_size_mismatch")
        self._retry(symbol, "size_mismatch")

    async def _side_mismatch(self, symbol: str, current: Position, exchange: ExchangePosition) -> None:
        """Сторона біржі ≠ стороні позиції в БД: reduceOnly-закриття не має сенсу (біржа відхилить чи збільшить
        ризик) — нічого не відправляємо. CRITICAL і звірка — раз на серію; повторна перевірка зі зростаючою паузою
        (перша — швидко: разове застаріле читання не має відсунути захист на `protection_retry_s`)."""
        self._degrade(symbol, "side_mismatch")
        first = await self._reconcile_once(symbol, "position_side_mismatch")
        (_LOG.critical if first else _LOG.warning)(
            "protection_side_mismatch",
            account_id=str(self._account_id),
            symbol=symbol,
            position_id=str(current.id),
            db_side=current.side,
            exchange_side=exchange.side.value,
        )
        self._retry(symbol, "side_mismatch")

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
            # Не `suppress(CancelledError)`: скасування самої задачі символу (зупинка PPM) має пройти далі, інакше
            # задача житиме після `stop()`, а `stop()` чекатиме її вічно. Винятки дочірніх — у результаті gather.
            await asyncio.gather(task, timer, return_exceptions=True)
        if task.cancelled():
            raise TimeoutError
        return task.result()

    async def _backfill(self, symbol: str, *, since_ms: int) -> bool:
        """Дозавантажити fills символу: мережева частина обмежена `CALL_BUDGET_MS` (черга символу не тримається
        повільною біржею), запис — `fills.ingest_fill` по одному. `False` — не вдалося (повтор пізніше, без
        фіналізації)."""
        context = {"account_id": str(self._account_id), "symbol": symbol}
        try:
            fills = await self._bounded(
                self._adapter.fetch_executions(
                    priority=RequestPriority.RECONCILE, start_ms=max(since_ms - BACKFILL_OVERLAP_MS, 0), symbol=symbol
                ),
                CALL_BUDGET_MS,
            )
        except (TimeoutError, ExchangeError) as exc:
            _LOG.warning("protection_backfill_failed", error_type=type(exc).__name__, **context)
            return False
        ok = True
        recorded = False
        for fill in fills:
            try:
                result = await ingest_fill(self._sessions, account_id=self._account_id, fill=fill, source="REST")
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 — `ingest_fill` уже CRITICAL; решта fills записується
                ok = False
                continue
            recorded = recorded or result.outcome is FillOutcome.RECORDED
        if recorded:
            if self._equity is not None:
                self._equity.request()
            # Записані тут fills у `_on_fill` не потрапляють (потік потім бачить `DUPLICATE` без хука): перевірка
            # символу підхопить вхід без позиції (`_adopt_entries`).
            self._schedule_check(symbol, "backfill_recorded", delay_ms=self._policy.sl_backoff_ms)
        return ok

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

    async def _confirm(
        self, symbol: str, current: Position, exchange: ExchangePosition, *, fresh: bool = False
    ) -> bool:
        """Записати підтверджений біржею SL. SL біржі далі за останній підтверджений (ручне віддалення, застарілий
        кадр WS) не записується (ТЗ §9.4): рішення — за свіжим REST-читанням (кадр міг застаріти, і за його mark-ціною
        закривати не можна); віддалення підтвердилось — SL повертається до підтвердженого. `True` — записано."""
        stop_loss = exchange.stop_loss
        if stop_loss is None:  # pragma: no cover — викликачі перевіряють
            raise ValueError("підтвердження без SL")
        confirmed = current.sl_price
        if (
            current.protection_status == PROTECTED
            and confirmed is not None
            and _reduces_risk(current.side, current=stop_loss, new=confirmed)
        ):
            if not fresh:
                read = await self._read(symbol, budget_ms=CALL_BUDGET_MS)
                if (
                    isinstance(read, ExchangePosition)
                    and read.side.value == current.side
                    and read.stop_loss is not None
                ):
                    return await self._confirm(symbol, current, read, fresh=True)
                _LOG.warning(
                    "protection_stop_behind_confirmed_unverified", account_id=str(self._account_id), symbol=symbol
                )
                self._retry(symbol, "stop_behind_confirmed")
                return False
            _LOG.error(
                "protection_stop_behind_confirmed",
                account_id=str(self._account_id),
                symbol=symbol,
                exchange_sl=str(stop_loss),
                confirmed_sl=str(confirmed),
            )
            self._degrade(symbol, "stop_loss_loosened")
            await self._apply_sl(symbol, current, exchange, confirmed, reason="stop_loosened")
            return False
        await self._tx(
            lambda s: mark_protected(s, position_id=current.id, stop_loss=stop_loss, take_profit=exchange.take_profit)
        )
        if self._symbols.setdefault(symbol, _Symbol()).pending_sl is None:
            self._recovered(symbol)
        return True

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

    def _recovered(self, symbol: str) -> None:
        """Єдиний вихід символу з деградації. Подія знімає сповіщення `protection_degraded` (T5.6)."""
        if symbol in self._degraded:
            self._degraded.discard(symbol)
            _LOG.info("protection_recovered", account_id=str(self._account_id), symbol=symbol)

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


def _resolve(done: asyncio.Future[bool], value: bool) -> None:
    """Віддати результат `tighten_stop_loss`, якщо очікувач ще чекає (скасований — ігнор)."""
    if not done.done():
        done.set_result(value)


def _read_outcome(read: _Read, side: str) -> str:
    """Чим закінчилося читання після кадру без SL (для логу)."""
    if isinstance(read, _Unknown):
        return "unreadable"
    if read is None:
        return "flat"
    if read.side.value != side:
        return "side_mismatch"
    return "stop_missing" if read.stop_loss is None else "stop_present"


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
