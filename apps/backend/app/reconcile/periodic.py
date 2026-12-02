"""Періодична звірка акаунта і розрив приватного WS (ТЗ §11.2, §11.4, §6.1; T4.5). Документ блоку —
`docs/architecture/b1-trading-loop.md`, розділ 6.3 «Періодична».

Одна задача на акаунт торгового процесу (`run()`; запускає `app/trading/runtime.py` після стартової, T5.1): прохід кожні
`reconcile_interval_s` і одразу, коли `AccountStream.reconcile_requested` (ставить кожен тригер: розрив і нове
підключення потоку, `SUBMISSION_UNKNOWN`, аномалія fills, стрибок годинника). Прапорець знімається **перед** стартом
проходу: тригер посеред проходу дає ще один прохід. Прохід (`run_pass()`):

0. **Допуск акаунта** — `account_trading_block(...) is None` (як у стартовій): інакше біржа не опитується, прохід
   невдалий.
2. **Квитки** `ClockGuard.begin_reconcile(str(account_id))` і `AccountStream.begin_reconcile()` — до першого запиту до
   біржі. Прохід іде й без підключеного потоку (ТЗ §11.2 п. 3: REST-звірка паралельно з реконектом), але
   підтвердити його не можна: після `StreamConnected` (новий тригер) — новий прохід.
1. **Конфігурація акаунта** — лише коли в акаунті є боти `STARTING` (старт бота чи стартова звірка, що не
   підтвердилась): `verify_account_config(symbols)`; не пройшла — ці боти зі `STARTING` не виходять (рішення 0033),
   решта проходу йде.
3. **Ордери біржі й стан відомих ордерів** — спільний крок (`common.AccountReconcile._open_orders`).
4. **Невизначені ордери живого процесу:**
   - `CREATED`-входи, старші за `CREATED_ENTRY_MAX_AGE_MS`, → `NOT_SENT` (той самий шлях, що в `submit_order`:
     допуск давно прострочений), інакше Emergency Stop чекав би їх вічно; `CREATED`-виходи — PPM;
   - `SUBMITTING` не чіпається (відправка цього процесу може бути ще в польоті, `resolve_unknown` без
     `process_restarted`); старший за `unknown_escalation_s` — CRITICAL `periodic_submitting_stuck` раз на ордер;
   - `SUBMISSION_UNKNOWN` → `resolve_unknown` без `process_restarted` — **фонова задача на ордер** (одна на ордер:
     дедуплікація між проходами; прохід її не чекає). `Resolution.retry` виконує задача (`create_order` +
     `submit_order(PROTECTION, reconcile=stream.trigger)`). Розв'язано — `reconcile_requested` (новий прохід
     випустить ботів без невизначених ордерів); ескальовано — ні (наступний прохід за інтервалом розв'язує знову,
     кожен раз новий CRITICAL `submission_unknown_escalated` — дедуплікація T5.6).
5. **Fills** від REST-горизонту (час попереднього повного дозавантаження цього процесу; перший раз — як у стартової:
   останній fill акаунта, записаний до `process_started_at_ms`, без нього — `FIRST_BACKFILL_LOOKBACK_MS`) з перекриттям
   `FILL_BACKFILL_OVERLAP_MS`. Fill, записаний потоком цього процесу, перше вікно повз простій не зсуває (аномалія
   стартової `FILL_INGEST_FAILED` передає акаунт сюди з діркою простою; рев'ю T5.1). Fill, що не записався,
   горизонт не зсуває.
6. **Позиції** — спільний крок. Відмінність від стартової: позиція біржі без позиції в БД на символі, де є вхід бота в
   дорозі (`CREATED`…`PENDING_CANCEL`), — не `UNKNOWN_POSITION` (пауза лише вручну), а дозавантаження fills символу,
   усиновлення входу й, якщо позиції в БД досі немає, аномалія `POSITION_ENTRY_IN_FLIGHT` (fill ще не дійшов).
7. **Плече** — спільний крок; `LEVERAGE_MISMATCH` знімається одразу в `STARTING`/`RECONCILING`, а в `PAUSED` — лише
   після підтвердженого проходу (інакше бот повернувся б у `RUNNING` за невдалого проходу).
7а. **Time-stop** (ТЗ §6.6, §11.4 «додаткове правило»): `OPEN`-позиція з `max_hold_bars`, чий вік за `check_time_stop`
   дійшов до межі (відлік — від відкриття свічки входу сигналу; без сигналу — `opened_at_ms`, округлений вниз до
   таймфрейму бота), → **фонова задача на позицію** (одна між проходами; прохід її не чекає, її збій прохід не
   обриває): свіже читання символу, перечитування позиції (закрита — нічого: нову позицію символу не зачепити);
   позиції біржі немає чи інша сторона — нічого (крок 6); розмір біржі ≠ розміру з fills — нічого (крок 6,
   `POSITION_SIZE_MISMATCH`); інакше `reduceOnly` market на розмір позиції, новий `clientOrderId`,
   `submit_order(PROTECTION, reconcile=stream.trigger)`. Не запускається, коли вихід бота на символі ще в дорозі
   (`SUBMITTING`…`PENDING_CANCEL` або `CREATED` молодший за `CREATED_ENTRY_MAX_AGE_MS`: його долю вирішить
   відправка, розв'язання чи PPM; став `REJECTED`/`EXPIRED`/`CANCELED` без закриття — наступний прохід шле новий;
   старший `CREATED`-вихід не відправлений і нічий — CRITICAL `periodic_created_exit_stale` раз на ордер, time-stop
   його не чекає) і коли в акаунта активний Emergency Stop (закриває протокол, T4.6). Відмова біржі — CRITICAL
   `periodic_time_stop_rejected`, повтор наступним проходом; невизначеність — ордер `SUBMISSION_UNKNOWN`, далі крок 4.
   Збій задачі: передбачений — `warning`, повтор; непередбачений — CRITICAL і боти акаунта `ERROR`. Крок не впливає
   на підтвердження проходу: закриття — захисна дія, а не умова звірки. Поле `positions.max_hold_bars` заповнює
   `protection.positions._create` із сигналу входу бота (T5.3, рішення 0046); позицію без нього крок не закриває.
9. **Підтвердження** — лише без аномалій: `check_drift()`, `ClockGuard.confirm_reconciled(ticket)`,
   `AccountStream.confirm_reconciled(token)`, `system_state.last_reconcile_at_ms`.
10. **Вихід** зі `RECONCILING` (і зі `STARTING`, якщо крок 1 пройшов) за умовами Б1 §4 (`_resume`, з перевіркою
   покоління до й після запису кожного бота).

**Невдалий прохід** (аномалія, збій, покоління змінилось, потік не підключений, допуск): боти лишаються
`RECONCILING`, входи заблоковані, захист працює. Якщо покоління на кінець проходу ще підтверджене (боти `RUNNING`:
звичайний прохід знайшов розбіжність) — `AccountStream.trigger("periodic_reconcile_failed")`, тобто боти →
`RECONCILING` (ТЗ §11.4: «звірка невдала — нові входи заблоковані»). Збій: **передбачений**
(`common.expected_failure`) — повтор наступним проходом; **непередбачений** — CRITICAL і активні боти акаунта
`ERROR`. Серія невдалих проходів довше `reconcile_escalation_s` — CRITICAL `reconcile_escalated` раз на серію (ТЗ
§11.2 п. 5); підтверджений прохід серію скидає.

2а. **Emergency Stop** (Б1 §6.3, §6.4; T4.6) — після решти проходу (не затримує перевірок SL) і за будь-якого його
   результату, якщо прохід пройшов допуск (крок 0): запуск акаунта `COMPLETED`, а свіже читання біржі на символах
   цілі (`emergency.target_activity`, `RECONCILE`) бачить позицію чи ордер (крім чужого `HOST_ID`), — той самий запуск
   повертається на крок 2 (`emergency.reopen_completed_run`) і задача протоколу акаунта прокидається
   (`emergency.wake`; не передано — CRITICAL `emergency_stop_requested`). Запуск `RUNNING` — лише `wake` на кожному
   проході (загублене пробудження не лишає запуск без протоколу; прохід протоколу йде під локом, повтор нічого не
   дублює). Другої задачі звірка не запускає. Збій перевірки прохід не обриває (повтор наступним проходом):
   передбачений — `warning`, інший — CRITICAL.

Чого тут немає: запуску й перезапуску в процесі (`app/trading/runtime.py`, T5.1), основного закриття за time-stop на
свічці в циклі бота (T5.3: звірка — страховка того самого правила)."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from typing import ClassVar, Final, Protocol

from sqlalchemy import exists, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import monotonic_ms, now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.data.time_sync import ReconcileTicket
from app.exchange.accounts import TradingBlock, account_trading_block
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import AdapterConfigError
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Position as ExchangePosition
from app.exchange.types import Timeframe
from app.protection.emergency import (
    EmergencyWaker,
    LogOnlyEmergency,
    load_active_run,
    reopen_completed_run,
    target_activity,
    target_symbols,
)
from app.reconcile.common import (
    AccountConfigCheck,
    AccountReconcile,
    Anomaly,
    PassState,
    ReconcileClock,
    ReconcileFailure,
    ReconcileProtection,
    ReconcileStream,
    expected_failure,
)
from app.reconcile.stream import FILL_BACKFILL_OVERLAP_MS, FIRST_BACKFILL_LOOKBACK_MS, ReconcileToken
from app.risk.limits import check_time_stop
from app.risk.models import SystemState
from app.trading.models import Bot, Fill, Order, Position, Signal
from app.trading.order_state import NewOrder, create_order
from app.trading.submission import ResolutionOutcome, Sleep, SubmitOutcome, resolve_unknown, submit_order

__all__ = [
    "CREATED_ENTRY_MAX_AGE_MS",
    "PeriodicReconcile",
    "PeriodicReport",
    "PeriodicStream",
    "ReconcileWaiter",
]

_LOG = get_logger(__name__)

# Вхід у `CREATED` старший за це — не «щойно створений gate-ом» (допуск живе `RISK_PERMIT_TTL_MS` = 5 с, рішення 0036):
# закривається `NOT_SENT`, інакше Emergency Stop крок 6 чекав би його вічно (Б1 §6.3).
CREATED_ENTRY_MAX_AGE_MS: Final = 15_000
FAILED_TRIGGER_REASON: Final = "periodic_reconcile_failed"
# Ордер «у дорозі»: ще може змінити позицію (вхід бота — крок 6; вихід бота — крок 7а, time-stop його чекає).
_IN_FLIGHT: Final = ("CREATED", "SUBMITTING", "SUBMISSION_UNKNOWN", "OPEN", "PARTIALLY_FILLED", "PENDING_CANCEL")
_CLOSE_SIDE: Final = {"LONG": "SELL", "SHORT": "BUY"}

# Очікування до наступного проходу: подія або тайм-аут у мс (підміняється в тестах).
ReconcileWaiter = Callable[[asyncio.Event, int], Awaitable[None]]


async def _wait_event(event: asyncio.Event, timeout_ms: int) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(event.wait(), timeout_ms / 1000)


class PeriodicStream(ReconcileStream, Protocol):
    """Частина `AccountStream`, яку бере періодична звірка."""

    reconcile_requested: asyncio.Event

    @property
    def generation(self) -> int: ...

    @property
    def confirmed_generation(self) -> int: ...


@dataclass(frozen=True, slots=True)
class PeriodicReport:
    """Підсумок одного проходу. `confirmed` — покоління підтверджено (крок 9); `resumed` — боти, що вийшли зі
    `STARTING`/`RECONCILING`; `triggered` — прохід сам поставив тригер (невдача при підтвердженому поколінні)."""

    account_id: uuid.UUID
    blocked: TradingBlock | None = None
    admitted: bool = True
    stream_connected: bool = False
    starting_config_ok: bool = True
    clock_ticket: ReconcileTicket | None = None
    stream_token: ReconcileToken | None = None
    orphans: tuple[str, ...] = ()
    foreign_orders: tuple[str, ...] = ()
    manual_orders: tuple[str, ...] = ()
    not_sent: tuple[uuid.UUID, ...] = ()
    known_orders: tuple[uuid.UUID, ...] = ()
    resolving: tuple[uuid.UUID, ...] = ()
    stuck_submitting: tuple[uuid.UUID, ...] = ()
    anomalies: tuple[Anomaly, ...] = ()
    failure: ReconcileFailure | None = None
    error_type: str | None = None
    errored_bots: tuple[uuid.UUID, ...] = ()
    unknown_positions: tuple[str, ...] = ()
    entries_in_flight: tuple[str, ...] = ()
    time_stops: tuple[uuid.UUID, ...] = ()
    closed_positions: tuple[uuid.UUID, ...] = ()
    closed_externally: tuple[uuid.UUID, ...] = ()
    stopped_bot_positions: tuple[uuid.UUID, ...] = ()
    protection_checks: tuple[str, ...] = ()
    leverage_lowered: tuple[str, ...] = ()
    leverage_mismatch: tuple[str, ...] = ()
    confirmed: bool = False
    resumed: tuple[uuid.UUID, ...] = ()
    triggered: bool = False
    escalated: bool = False
    # Запуск Emergency Stop, який прохід повернув із `COMPLETED` на крок 2 (крок 2а).
    emergency_reopened: uuid.UUID | None = None

    @property
    def ok(self) -> bool:
        return self.admitted and self.failure is None and not self.anomalies and self.confirmed


class PeriodicReconcile(AccountReconcile):
    """Періодична звірка одного акаунта. Див. docstring модуля; спільні кроки — `reconcile/common.AccountReconcile`.

    `adapter` — адаптер **цього** акаунта; `account_check` — той самий `BybitAdapter` (`verify_account_config`);
    `process_started_at_ms` — той самий, що в стартовій звірці (`checked_since_ms` перевірки ключів, T3.6).
    """

    _kind: ClassVar[str] = "periodic"
    _leverage_clear_statuses: ClassVar[tuple[str, ...]] = ("STARTING", "RECONCILING")

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        settings: Settings,
        account_check: AccountConfigCheck,
        clock: ReconcileClock,
        stream: PeriodicStream,
        process_started_at_ms: int,
        protection: ReconcileProtection | None = None,
        sleeper: Sleep | None = None,
        waiter: ReconcileWaiter | None = None,
        emergency: EmergencyWaker | None = None,
    ) -> None:
        super().__init__(
            sessions,
            adapter,
            account_id=account_id,
            settings=settings,
            clock=clock,
            stream=stream,
            protection=protection,
            sleeper=sleeper,
        )
        if type(process_started_at_ms) is not int or process_started_at_ms < 0:
            raise ValueError("process_started_at_ms має бути int мс ≥ 0")
        self._periodic_stream = stream
        self._account_check = account_check
        self._process_started_at_ms = process_started_at_ms
        self._waiter: ReconcileWaiter = waiter if waiter is not None else _wait_event
        # Задача Emergency Stop акаунта (T4.6): будиться після повернення `COMPLETED`-запуску на крок 2 (крок 2а).
        # Не передано (тести; торговий процес передає задачу акаунта, T5.1) — CRITICAL `emergency_stop_requested` з
        # тригером запуску (`LogOnlyEmergency`).
        self._emergency = emergency
        self._interval_ms = settings.reconcile_interval_s * 1_000
        self._escalation_ms = settings.reconcile_escalation_s * 1_000
        # REST-горизонт fills: до нього REST бачив усі виконання акаунта (крок 5).
        self._rest_horizon_ms: int | None = None
        # Фонові розв'язання `SUBMISSION_UNKNOWN`: одна задача на ордер.
        self._resolving: dict[uuid.UUID, asyncio.Task[None]] = {}
        self._stuck_reported: set[uuid.UUID] = set()
        # Фонові закриття за time-stop (крок 7а): одна задача на позицію; про що вже було CRITICAL.
        self._closing: dict[uuid.UUID, asyncio.Task[None]] = {}
        self._stale_exits_reported: set[uuid.UUID] = set()
        self._time_stop_check_failed: set[uuid.UUID] = set()
        # Серія невдалих проходів (монотонний час першого) і чи вже було CRITICAL ескалації.
        self._failing_since_mono: int | None = None
        self._escalated = False
        self._blocked_reported = False
        # `HOST_ID` проходу, що пройшов допуск (крок 0): лише тоді крок 2а читає біржу.
        self._admitted_host: str | None = None

    @property
    def resolving(self) -> frozenset[uuid.UUID]:
        """Ордери `SUBMISSION_UNKNOWN`, які зараз розв'язує фонова задача."""
        return frozenset(self._resolving)

    async def run(self) -> None:
        """Проходи до скасування: одразу при старті, далі кожні `reconcile_interval_s` або за `reconcile_requested`.
        Скасування зупиняє й фонові розв'язання та закриття за time-stop (ордер розв'язання лишається
        `SUBMISSION_UNKNOWN` — розв'яже наступний запуск або стартова звірка)."""
        try:
            while True:
                await self.run_pass()
                await self._waiter(self._periodic_stream.reconcile_requested, self._interval_ms)
        finally:
            await self.close()

    async def settle(self) -> None:
        """Дочекатись фонових розв'язань і закриттів за time-stop, запущених до цього моменту."""
        tasks = [*self._resolving.values(), *self._closing.values()]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self) -> None:
        """Скасувати фонові розв'язання й закриття за time-stop."""
        tasks = [*self._resolving.values(), *self._closing.values()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._resolving.clear()
        self._closing.clear()

    async def run_pass(self) -> PeriodicReport:
        """Один прохід (див. docstring модуля). Виняток не летить далі (крім скасування)."""
        log = {"account_id": str(self._account_id)}
        self._periodic_stream.reconcile_requested.clear()
        started_mono = monotonic_ms()
        self._admitted_host = None
        try:
            report = await self._pass()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — класифікація збою звірки (Б1 §6.3): переведення в безпечний стан
            if expected_failure(exc):
                _LOG.warning(
                    "periodic_reconcile_failed",
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                    hint="боти лишаються RECONCILING (нові входи заблоковано, захист працює); прохід буде повторено",
                    **log,
                )
                report = PeriodicReport(
                    self._account_id, failure=ReconcileFailure.EXPECTED, error_type=type(exc).__name__
                )
            else:
                _LOG.critical(
                    "periodic_reconcile_crashed",
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                    hint="непередбачений збій звірки: боти акаунта ERROR, вихід — вручну після аналізу",
                    **log,
                )
                errored = await self._bots_to_error()
                report = PeriodicReport(
                    self._account_id,
                    failure=ReconcileFailure.UNEXPECTED,
                    error_type=type(exc).__name__,
                    errored_bots=errored,
                )
        if self._admitted_host is not None:
            # Крок 2а — після решти проходу (не затримує перевірок SL) і за будь-якого його результату.
            reopened = await self._emergency_reopen(self._admitted_host)
            if reopened is not None:
                report = replace(report, emergency_reopened=reopened)
        return await self._after_pass(report, started_mono=started_mono)

    async def _after_pass(self, report: PeriodicReport, *, started_mono: int) -> PeriodicReport:
        """Тригер при невдачі з підтвердженим поколінням і ескалація серії невдач."""
        log = {"account_id": str(self._account_id)}
        if report.ok:
            if self._escalated:
                _LOG.warning("reconcile_recovered", **log)
            self._failing_since_mono = None
            self._escalated = False
            return report
        triggered = False
        stream = self._periodic_stream
        if stream.confirmed_generation == stream.generation:
            # Входи акаунта ще дозволені поколінням (боти `RUNNING`), а звірка невдала: ТЗ §11.4 — входи заблокувати.
            await stream.trigger(FAILED_TRIGGER_REASON)
            triggered = True
        now_mono = monotonic_ms()
        if self._failing_since_mono is None:
            self._failing_since_mono = started_mono
        escalated = False
        failing_ms = now_mono - self._failing_since_mono
        if not self._escalated and failing_ms >= self._escalation_ms:
            self._escalated = escalated = True
            _LOG.critical(
                "reconcile_escalated",
                failing_ms=failing_ms,
                reconcile_escalation_s=self._escalation_ms // 1_000,
                anomalies=[str(item) for item in report.anomalies],
                failure=report.failure,
                stream_connected=report.stream_connected,
                hint="звірка не вдається довше reconcile_escalation_s: нові входи заблоковано, позиції під біржовим SL",
                **log,
            )
        if not (triggered or escalated):
            return report
        return replace(report, triggered=triggered, escalated=escalated)

    async def _pass(self) -> PeriodicReport:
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
            if not self._blocked_reported:
                self._blocked_reported = True
                _LOG.critical("periodic_reconcile_blocked", trading_block=block, **log)
            return PeriodicReport(self._account_id, blocked=block, admitted=False)
        self._blocked_reported = False
        run = PassState(host_id=self._settings.host_id, mode=account.mode)

        # --- крок 2: квитки — до першого запиту до біржі ---
        clock_ticket = self._clock.begin_reconcile(str(self._account_id))
        stream_token = self._stream.begin_reconcile()
        connected = self._stream.connected_at_ms is not None
        _LOG.info("periodic_reconcile_started", generation=stream_token.generation, stream_connected=connected, **log)
        self._admitted_host = run.host_id

        # --- крок 1: конфігурація акаунта — лише для ботів у `STARTING` ---
        symbols = await self._account_symbols()
        starting_ok = await self._verify_starting(symbols)

        # --- крок 3: ордери біржі й стан відомих ордерів ---
        await self._open_orders(run, bot_symbols=set(symbols))

        # --- крок 4: невизначені й невідправлені ордери ---
        await self._close_created_entries(run, created_before_ms=now_ms() - CREATED_ENTRY_MAX_AGE_MS, exits=False)
        await self._report_stuck_submitting(run)
        await self._start_resolutions(run)

        # --- крок 5: fills ---
        await self._backfill(run)
        await self._pause_for_foreign(run)

        # --- кроки 6–7: позиції й плече ---
        await self._positions(run)
        await self._leverage(run)

        # --- крок 7а: повторне закриття за time-stop ---
        await self._time_stops(run)

        def report(*, confirmed: bool = False, resumed: tuple[uuid.UUID, ...] = ()) -> PeriodicReport:
            return PeriodicReport(
                self._account_id,
                stream_connected=connected,
                starting_config_ok=starting_ok,
                clock_ticket=clock_ticket,
                stream_token=stream_token,
                orphans=tuple(run.orphans),
                foreign_orders=tuple(run.foreign),
                manual_orders=tuple(run.manual),
                not_sent=tuple(run.not_sent),
                known_orders=tuple(run.known_orders),
                resolving=tuple(run.resolving),
                stuck_submitting=tuple(run.stuck_submitting),
                anomalies=tuple(run.anomalies),
                unknown_positions=tuple(run.unknown_positions),
                entries_in_flight=tuple(run.entries_in_flight),
                time_stops=tuple(run.time_stops),
                closed_positions=tuple(run.closed),
                closed_externally=tuple(run.closed_externally),
                stopped_bot_positions=tuple(run.stopped_bot_positions),
                protection_checks=tuple(run.checks),
                leverage_lowered=tuple(run.leverage_lowered),
                leverage_mismatch=tuple(run.leverage_mismatch),
                confirmed=confirmed,
                resumed=resumed,
            )

        if run.anomalies:
            # Кожна аномалія вже CRITICAL у лозі; боти лишаються `RECONCILING`, входи заблоковані.
            _LOG.warning(
                "periodic_reconcile_not_confirmed",
                anomalies=[str(item) for item in run.anomalies],
                **log,
            )
            return report()

        # --- крок 9: годинник і підтвердження покоління ---
        await self._clock.check_drift()
        self._clock.confirm_reconciled(clock_ticket)
        if not self._stream.confirm_reconciled(stream_token):
            # Покоління змінилось під час проходу, потік не підключений або підключився пізніше за старт проходу.
            _LOG.info(
                "periodic_reconcile_generation_changed",
                generation=stream_token.generation,
                stream_connected=self._stream.connected_at_ms is not None,
                **log,
            )
            return report()
        if not await self._record_reconcile_time():
            run.anomaly(Anomaly.NO_SYSTEM_STATE)
            return report(confirmed=True)
        # Прохід підтверджено: тепер можна зняти `LEVERAGE_MISMATCH` і в `PAUSED` (без інших причин — `RUNNING`).
        await self._clear_leverage_reason(run.leverage_fixed, statuses=("PAUSED",))

        # --- крок 10: вихід із `RECONCILING` (і зі `STARTING`, якщо конфігурацію акаунта перевірено) ---
        statuses = ("STARTING", "RECONCILING") if starting_ok else ("RECONCILING",)
        generation = stream_token.generation
        resumed = await self._resume(statuses, generation=lambda: self._periodic_stream.generation == generation)
        if resumed:
            _LOG.info("periodic_reconcile_resumed", resumed=[str(bot_id) for bot_id in resumed], **log)
        return report(confirmed=True, resumed=resumed)

    # --- крок 2а ---

    async def _emergency_reopen(self, host_id: str) -> uuid.UUID | None:
        """`COMPLETED`-запуск Emergency Stop акаунта і свіже читання біржі на символах цілі не порожнє → той самий
        запуск на крок 2 і `wake` задачі протоколу. Запуск `RUNNING` — лише `wake` (ідемпотентно: загублене
        пробудження після рестарту чи збою не лишає запуск без протоколу). Збій не обриває прохід: повтор наступним
        проходом. Повертає id запуску, повернутого на крок 2."""
        log = {"account_id": str(self._account_id)}
        try:
            active = await load_active_run(self._sessions, self._account_id)
            if active is None or active.status not in ("RUNNING", "COMPLETED"):
                return None
            if active.status == "RUNNING":
                self._wake(active.id, active.trigger)
                return None
            async with self._sessions() as session:
                symbols = await target_symbols(session, self._account_id)
            activity = await target_activity(
                self._adapter, symbols, host_id=host_id, priority=RequestPriority.RECONCILE
            )
            if not activity["positions"] and not activity["orders"]:
                return None
            if not await reopen_completed_run(
                self._sessions,
                account_id=self._account_id,
                run_id=active.id,
                reason="periodic_reconcile_target_activity",
                details=activity,
            ):
                return None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — перевірка повториться наступним проходом; прохід іде далі
            (_LOG.warning if expected_failure(exc) else _LOG.critical)(
                "periodic_emergency_check_failed", error_type=type(exc).__name__, error=str(exc)[:200], **log
            )
            return None
        self._wake(active.id, active.trigger)
        return active.id

    def _wake(self, run_id: uuid.UUID, trigger: str) -> None:
        try:
            waker = self._emergency if self._emergency is not None else LogOnlyEmergency(trigger)
            waker.wake(account_id=self._account_id, run_id=run_id)
        except Exception as exc:  # noqa: BLE001 — запуск уже RUNNING: наступний прохід розбудить задачу ще раз
            _LOG.critical(
                "emergency_wake_failed",
                account_id=str(self._account_id),
                run_id=str(run_id),
                error_type=type(exc).__name__,
            )

    # --- крок 1 ---

    async def _verify_starting(self, symbols: list[str]) -> bool:
        """Конфігурація акаунта для ботів у `STARTING` (рішення 0033): без неї вони зі `STARTING` не виходять."""
        async with self._sessions() as session:
            has_starting = (
                await session.execute(
                    select(exists().where(Bot.account_id == self._account_id, Bot.status == "STARTING"))
                )
            ).scalar_one()
        if not has_starting:
            return True
        try:
            await self._account_check.verify_account_config(symbols)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — будь-який виняток: боти `STARTING` не стартують (рішення 0033)
            log_method = _LOG.critical if isinstance(exc, AdapterConfigError) else _LOG.warning
            log_method(
                "periodic_account_config_invalid",
                account_id=str(self._account_id),
                symbols=symbols,
                error_type=type(exc).__name__,
                error=str(exc)[:200],
                hint="боти STARTING лишаються STARTING; виправте налаштування акаунта (UTA 2.0, isolated, one-way)",
            )
            return False
        return True

    # --- крок 4 ---

    async def _report_stuck_submitting(self, run: PassState) -> None:
        """`SUBMITTING` не чіпаємо (відправка може бути в польоті); завис довше `unknown_escalation_s` — CRITICAL раз на
        ордер. Бот із таким ордером зі звірки не виходить (Б1 §4), входи акаунта блокує `RiskGate` п. 5."""
        cutoff = now_ms() - self._policy.escalation_ms
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Order.id, Order.client_order_id, Order.bot_id, Order.symbol, Order.reduce_only)
                    .where(
                        Order.account_id == self._account_id,
                        Order.state == "SUBMITTING",
                        Order.updated_at_ms < cutoff,
                    )
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        for order_id, client_order_id, bot_id, symbol, reduce_only in rows:
            run.stuck_submitting.append(order_id)
            if order_id in self._stuck_reported:
                continue
            self._stuck_reported.add(order_id)
            _LOG.critical(
                "periodic_submitting_stuck",
                account_id=str(self._account_id),
                order_id=str(order_id),
                client_order_id=client_order_id,
                bot_id=None if bot_id is None else str(bot_id),
                symbol=symbol,
                reduce_only=reduce_only,
                hint="ордер завис у SUBMITTING: живий процес його не розв'язує (відправка могла бути в польоті); "
                "ордер попереднього процесу розв'язує стартова звірка, інакше — рішення людини",
            )

    async def _start_resolutions(self, run: PassState) -> None:
        async with self._sessions() as session:
            order_ids = (
                await session.scalars(
                    select(Order.id)
                    .where(Order.account_id == self._account_id, Order.state == "SUBMISSION_UNKNOWN")
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        for order_id in order_ids:
            if order_id in self._resolving:
                continue  # уже розв'язується з попереднього проходу
            run.resolving.append(order_id)
            self._resolving[order_id] = asyncio.create_task(
                self._resolve_task(order_id, host_id=run.host_id), name=f"periodic-resolve-{order_id}"
            )

    async def _resolve_task(self, order_id: uuid.UUID, *, host_id: str) -> None:
        log = {"account_id": str(self._account_id), "order_id": str(order_id)}
        try:
            resolution = await resolve_unknown(
                self._sessions,
                self._adapter,
                order_id,
                policy=self._policy,
                sleeper=self._sleeper,
                priority=RequestPriority.RECONCILE,
            )
            if resolution.retry is not None:
                retry = resolution.retry
                async with self._sessions() as session:
                    ref = await create_order(session, retry, host_id=host_id)
                    await session.commit()
                _LOG.warning("periodic_exit_retried", retry_order_id=str(ref.id), symbol=retry.symbol, **log)
                result = await submit_order(
                    self._sessions,
                    self._adapter,
                    ref,
                    priority=RequestPriority.PROTECTION,
                    policy=self._policy,
                    sleeper=self._sleeper,
                    host_id=host_id,
                    reconcile=self._stream.trigger,
                )
                if result.outcome is SubmitOutcome.ESCALATED:
                    _LOG.critical("periodic_exit_retry_escalated", retry_order_id=str(result.order.id), **log)
            if resolution.outcome is ResolutionOutcome.ESCALATED:
                # CRITICAL і бот `ERROR` уже зробив `resolve_unknown`; повтор — наступним проходом за інтервалом.
                _LOG.warning("periodic_resolution_escalated", **log)
                return
            # Ордер розв'язано: новий прохід випустить ботів без невизначених ордерів.
            self._periodic_stream.reconcile_requested.set()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — фонова задача: класифікація збою, як для проходу
            if expected_failure(exc):
                _LOG.warning("periodic_resolution_failed", error_type=type(exc).__name__, **log)
                return
            # `resolve_unknown` уже CRITICAL і бот ордера `ERROR`; непередбачений збій — боти акаунта `ERROR`.
            _LOG.critical("periodic_resolution_crashed", error_type=type(exc).__name__, **log)
            await self._bots_to_error()
        finally:
            self._resolving.pop(order_id, None)

    # --- крок 5 ---

    async def _backfill(self, run: PassState) -> None:
        horizon = self._rest_horizon_ms
        if horizon is None:
            # Свого горизонту ще немає — вікно як у стартової: від останнього fill попереднього процесу. Fill, який уже
            # записав потік цього процесу, новіший за простій і зсунув би вікно повз нього (аномалія стартової
            # `FILL_INGEST_FAILED` передає акаунт сюди з діркою простою; рішення власника, рев'ю T5.1 2/3).
            async with self._sessions() as session:
                horizon = (
                    await session.execute(
                        select(func.max(Fill.ts_ms)).where(
                            Fill.account_id == self._account_id,
                            Fill.created_at_ms < self._process_started_at_ms,
                        )
                    )
                ).scalar_one_or_none()
            if horizon is None:
                horizon = now_ms() - FIRST_BACKFILL_LOOKBACK_MS
        requested_at = now_ms()
        await self._backfill_from(run, start_ms=max(0, horizon - FILL_BACKFILL_OVERLAP_MS), symbol=None)
        if Anomaly.FILL_INGEST_FAILED not in run.anomalies:
            # REST бачив усі виконання до моменту запиту; fill, що не записався, горизонт не зсуває.
            self._rest_horizon_ms = requested_at

    # --- крок 6 ---

    async def _unknown_position(self, run: PassState, exchange: ExchangePosition) -> None:
        """Позиція біржі без позиції в БД. Вхід бота символу ще в дорозі (fill не дійшов до БД) — це гонка з живим
        входом, а не невідома позиція: дозавантажити fills символу, усиновити вхід; не вийшло — аномалія без паузи
        `UNKNOWN_POSITION` (знімається лише вручну)."""
        symbol = exchange.symbol
        async with self._sessions() as session:
            since = (
                await session.execute(
                    select(func.min(Order.created_at_ms)).where(
                        Order.account_id == self._account_id,
                        Order.symbol == symbol,
                        Order.reduce_only.is_(False),
                        Order.bot_id.is_not(None),
                        Order.state.in_(_IN_FLIGHT),
                    )
                )
            ).scalar_one_or_none()
        if since is None:
            await super()._unknown_position(run, exchange)
            return
        await self._backfill_from(run, start_ms=max(0, since - FILL_BACKFILL_OVERLAP_MS), symbol=symbol)
        await self._adopt_unlinked(run, symbol=symbol)
        async with self._sessions() as session:
            current = (
                await session.execute(
                    select(Position).where(
                        Position.account_id == self._account_id, Position.symbol == symbol, Position.status == "OPEN"
                    )
                )
            ).scalar_one_or_none()
        if current is not None:
            await self._compare_position(run, current, exchange)
            return
        run.entries_in_flight.append(symbol)
        run.anomaly(Anomaly.POSITION_ENTRY_IN_FLIGHT)
        self._check(run, symbol, reason=self._ev("entry_in_flight"))
        _LOG.warning(
            self._ev("position_of_entry_in_flight"),
            account_id=str(self._account_id),
            symbol=symbol,
            side=exchange.side.value,
            qty=str(exchange.qty),
            hint="позиція біржі, а fill входу бота ще не записано: звірка не підтверджена, повтор наступним проходом",
        )

    # --- крок 7а ---

    async def _time_stops(self, run: PassState) -> None:
        """Позиції, чий вік дійшов до `max_hold_bars` (ТЗ §6.6, §11.4), закриваються `reduceOnly` market — фоновою
        задачею на позицію (прохід мережевої відправки не чекає; збій закриття прохід не обриває)."""
        now = now_ms()
        async with self._sessions() as session:
            emergency_run = await session.scalar(
                select(SystemState.emergency_run_id).where(SystemState.account_id == self._account_id)
            )
            rows = (
                await session.execute(
                    select(Position, Bot.timeframe, Signal.entry_candle_open_time_ms)
                    .join(Bot, Bot.id == Position.bot_id)
                    .outerjoin(Signal, Signal.id == Position.signal_id)
                    .where(
                        Position.account_id == self._account_id,
                        Position.status == "OPEN",
                        Position.max_hold_bars.is_not(None),
                    )
                    .order_by(Position.symbol)
                )
            ).all()
        due: list[Position] = []
        for position, timeframe, entry_open_ms in rows:
            if position.max_hold_bars is None:  # pragma: no cover — відсіяно запитом
                continue
            bar_ms = Timeframe(timeframe).duration_ms
            # Межа — від відкриття свічки входу, не від fill (інакше time-stop запізнився б на бар, `check_time_stop`).
            opened_ms = (
                entry_open_ms if entry_open_ms is not None else position.opened_at_ms - position.opened_at_ms % bar_ms
            )
            try:
                decision = check_time_stop(
                    opened_at_ms=opened_ms, now_ms=now, max_hold_bars=position.max_hold_bars, bar_ms=bar_ms
                )
            except ValueError as exc:
                # Не «не закривати назавжди»: перевірка повториться наступним проходом (інваріант 6); CRITICAL — раз на
                # позицію (свічка входу в майбутньому — збій годинника чи даних, сам не мине).
                log_method = _LOG.warning if position.id in self._time_stop_check_failed else _LOG.critical
                self._time_stop_check_failed.add(position.id)
                log_method(
                    "periodic_time_stop_check_failed",
                    account_id=str(self._account_id),
                    position_id=str(position.id),
                    symbol=position.symbol,
                    error=str(exc)[:200],
                )
                continue
            if decision.close:
                due.append(position)
        if not due:
            return
        if emergency_run is not None:
            _LOG.warning(
                "periodic_time_stop_left_to_emergency",
                account_id=str(self._account_id),
                emergency_run_id=str(emergency_run),
                positions=[str(position.id) for position in due],
            )
            return
        for position in due:
            if position.id in self._closing:
                continue  # закриття з попереднього проходу ще йде
            if await self._exit_in_flight(position):
                continue
            run.time_stops.append(position.id)
            self._closing[position.id] = asyncio.create_task(
                self._time_stop_task(position, host_id=run.host_id), name=f"periodic-time-stop-{position.id}"
            )

    async def _exit_in_flight(self, position: Position) -> bool:
        """Вихід бота на символі ще може змінити позицію — новий не шлемо. `CREATED`-вихід, старший за
        `CREATED_ENTRY_MAX_AGE_MS`, «у дорозі» не вважається: без write-ahead він не відправлений, а закрити його
        нікому (задачу-власника обірвано), тож інакше time-stop символу вимкнувся б назавжди; про такий — CRITICAL
        раз на ордер."""
        stale_before = now_ms() - CREATED_ENTRY_MAX_AGE_MS
        exits = (
            Order.account_id == self._account_id,
            Order.symbol == position.symbol,
            Order.reduce_only.is_(True),
            Order.client_order_id.is_not(None),
        )
        async with self._sessions() as session:
            in_flight = (
                await session.execute(
                    select(
                        exists().where(
                            *exits,
                            Order.state.in_(_IN_FLIGHT),
                            (Order.state != "CREATED") | (Order.created_at_ms >= stale_before),
                        )
                    )
                )
            ).scalar_one()
            stale = (
                await session.execute(
                    select(Order.id, Order.client_order_id).where(
                        *exits, Order.state == "CREATED", Order.created_at_ms < stale_before
                    )
                )
            ).all()
        log = {"account_id": str(self._account_id), "symbol": position.symbol, "position_id": str(position.id)}
        for order_id, client_order_id in stale:
            if order_id in self._stale_exits_reported:
                continue
            self._stale_exits_reported.add(order_id)
            _LOG.critical(
                "periodic_created_exit_stale",
                order_id=str(order_id),
                client_order_id=client_order_id,
                hint="вихід лишився CREATED (відправку обірвано до write-ahead): на біржу не пішов; time-stop не чекає",
                **log,
            )
        if in_flight:
            _LOG.info("periodic_time_stop_exit_in_flight", **log)
        return bool(in_flight)

    async def _time_stop_task(self, position: Position, *, host_id: str) -> None:
        symbol = position.symbol
        log = {
            "account_id": str(self._account_id),
            "symbol": symbol,
            "position_id": str(position.id),
            "bot_id": str(position.bot_id),
        }
        try:
            if await self._exit_in_flight(position):
                return
            exchange = await self._exchange_position(symbol)
            # Позицію перечитуємо **після** читання біржі: за цей час її могли закрити й відкрити нову (тієї самої
            # сторони) — закриття старої не має зачепити нову.
            async with self._sessions() as session:
                current = (
                    await session.execute(select(Position).where(Position.id == position.id))
                ).scalar_one_or_none()
            if current is None or current.status != "OPEN":
                _LOG.info("periodic_time_stop_position_closed", **log)
                return
            if exchange is None or exchange.side.value != current.side:
                # Позиції на біржі немає або інша сторона: це крок 6 (закриття запису / аномалія), не time-stop.
                _LOG.info(
                    "periodic_time_stop_no_exchange_position",
                    exchange_side=None if exchange is None else exchange.side.value,
                    **log,
                )
                return
            if exchange.qty != current.qty:
                # Розмір біржі ≠ розміру з fills: це крок 6 (`POSITION_SIZE_MISMATCH`, CRITICAL, рішення людини) — не
                # закривати разом із чужою (ручною) частиною; повтор наступним проходом.
                _LOG.warning(
                    "periodic_time_stop_size_mismatch",
                    db_qty=str(current.qty),
                    exchange_qty=str(exchange.qty),
                    **log,
                )
                return
            order = NewOrder(
                account_id=current.account_id,
                mode=current.mode,
                bot_id=current.bot_id,
                origin="BOT",
                symbol=symbol,
                side=_CLOSE_SIDE[current.side],
                order_type="MARKET",
                reduce_only=True,
                qty=exchange.qty,
                position_id=current.id,
            )
            async with self._sessions() as session:
                ref = await create_order(session, order, host_id=host_id)
                await session.commit()
            _LOG.warning(
                "periodic_time_stop_close",
                client_order_id=ref.client_order_id,
                qty=str(exchange.qty),
                max_hold_bars=current.max_hold_bars,
                **log,
            )
            result = await submit_order(
                self._sessions,
                self._adapter,
                ref,
                priority=RequestPriority.PROTECTION,
                policy=self._policy,
                sleeper=self._sleeper,
                host_id=host_id,
                reconcile=self._stream.trigger,
            )
            if result.outcome is SubmitOutcome.REJECTED:
                _LOG.critical(
                    "periodic_time_stop_rejected",
                    client_order_id=result.order.client_order_id,
                    hint="біржа відхилила закриття за time-stop: повтор наступним проходом новим ордером; під SL",
                    **log,
                )
            elif result.outcome is SubmitOutcome.ESCALATED:
                # Ордер лишився `SUBMISSION_UNKNOWN`: його розв'язує крок 4 (фонова задача), повтор виходу — там.
                _LOG.critical("periodic_time_stop_escalated", client_order_id=result.order.client_order_id, **log)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — фонова задача: класифікація збою, як для проходу
            if expected_failure(exc):
                _LOG.warning("periodic_time_stop_failed", error_type=type(exc).__name__, error=str(exc)[:200], **log)
                return
            _LOG.critical("periodic_time_stop_crashed", error_type=type(exc).__name__, error=str(exc)[:200], **log)
            await self._bots_to_error()
        finally:
            self._closing.pop(position.id, None)
