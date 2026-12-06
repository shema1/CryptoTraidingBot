"""Виконавець time-stop акаунта (ТЗ §6.6, §7.2, §11.4 «додаткове правило»; T5.3 частина 2/3).

Контракт — `docs/architecture/b2-bot.md` §6 «Один виконавець на акаунт», §9, §11; рішення 0046.

**Спільний предикат** «позиція на time-stop» (`scan_time_stops`) і перевірка «вихід на символі в дорозі»
(`symbol_exits`) — одні для виконавця і кроку 7а періодичної звірки (`app/reconcile/periodic.py`): цикл бота й
звірка не рахують межу кожен по-своєму. Межа — `check_time_stop` від `open` свічки входу сигналу (сигнал читається за
будь-якого статусу, рев'ю T5.2); без сигналу — `opened_at_ms`, округлений вниз до таймфрейму бота. `ValueError`
(свічка входу в майбутньому) — не «не закривати назавжди»: CRITICAL раз на позицію і повтор на наступному проході.

**Один виконавець на акаунт** (`TimeStopExecutor`) — окрема задача акаунта під наглядом `TradingRuntime` (смерть —
CRITICAL `runtime_task_died`, знімний блок входів акаунта, тригер звірки, перезапуск з backoff; ботів у `ERROR` не
переводить). Не залежить від звірки: прохід, що впав (кроки 3–7) чи зупинився на кроці 0 (непорожній допуск, рішення
0043), time-stop не скасовує. Будять його закриття свічки бота (`BotLoop._time_stop_hook`, синхронний `wake`, без локу
бота на час відправки) і крок 7а звірки; сам він прокидається ще й кожні `TIME_STOP_TICK_MS`.

**Прохід** (`run_pass`): активний Emergency Stop акаунта — нічого (закриття веде протокол T4.6, і розв'язання своїх
виходів теж лишається звірці). Інакше задача на кожну позицію, якій пора, і на кожну позицію з власним невизначеним
time-stop-виходом. Задача на `position_id` реєструється **синхронно**, без `await` між перевіркою і записом: друге
пробудження в ту саму мить бачить її і виходить.

**Задача позиції:**
1. Власний нетермінальний time-stop-вихід позиції (не більше одного — частковий UNIQUE):
   - `CREATED`, старший за `CREATED_EXIT_MAX_AGE_MS`, — відправку обірвано до write-ahead, відправити його нікому:
     `abandon_created` (`NOT_SENT`) і CRITICAL, далі — як без виходу (інакше UNIQUE заблокував би символ навічно);
     встиг у `SUBMITTING` (`ALREADY_RESOLVED`) — у дорозі, без CRITICAL;
     молодший — у дорозі;
   - `SUBMITTING` попереднього процесу (`created_at_ms` < старту) — `resolve_unknown(process_restarted=True)`; цього
     процесу — у дорозі (відправка може бути ще в польоті), але лише до `unknown_escalation_s` від події
     `→ SUBMITTING`: далі — так само, як після рестарту (T5.12, рішення 0052). Time-stop-ордери шле лише виконавець
     (крок 4 звірок повтор лише будить його — `leave_retry_to_executor`), задача, що сама відправляє вихід, живе в
     `_tasks`, і прохід поруч із нею задачу позиції не запускає, тож розв'язується лише вихід без власника
     (напр. `submission_record_failed` після `place_order`);
   - `SUBMISSION_UNKNOWN` попереднього процесу — одразу; цього процесу — лише коли від переходу в невизначений минуло
     `unknown_escalation_s` (до того його розв'язують `submit_order` і крок 4 звірки, дубль розв'язання гасить OCC);
   - `OPEN` / `PARTIALLY_FILLED` / `PENDING_CANCEL` — у дорозі.
   `Resolution.retry` — новий вихід з тією самою ознакою, але лише поки позиція в БД `OPEN` (закриття старої не має
   зачепити нову позицію тієї самої сторони). Після розв'язання задача завершується: наступний прохід вирішить знову.
2. Позиція в БД не `OPEN` або вже не на time-stop — нічого.
3. Інший вихід на символі в дорозі (`SUBMITTING`…`PENDING_CANCEL` або `CREATED`, молодший за межу: PPM, Emergency Stop,
   time-stop іншої позиції) — не слати. Застарілий `CREATED`-вихід без ознаки — CRITICAL раз на ордер, у дорозі не
   вважається; чужий ордер виконавець не знімає.
4. Свіже читання позиції біржі (`PROTECTION`: пауза 429 / `10006` акаунта time-stop не тримає, рішення 0042), потім
   перечитування позиції в БД. Закрита — нічого; на біржі немає чи інша сторона — нічого (крок 6 звірки); розмір біржі
   ≠ розміру з fills — нічого (`POSITION_SIZE_MISMATCH`, рішення людини).
5. `create_order` (`reduce_only`, market, розмір позиції, `exit_reason = TIME_STOP`, новий `clientOrderId`) і
   `submit_order(PROTECTION, reconcile=AccountStream.trigger)`. Друга вставка живого time-stop-виходу —
   `IntegrityError` частковим UNIQUE: не слати. `REJECTED` (пряма відмова біржі) — повтор новим ордером після паузи
   backoff (нижче); невизначеність, що ескалувала, — CRITICAL, ордер розв'язує наступний прохід (п. 1) або звірка.

**Backoff після прямої відмови біржі** (T5.12, рев'ю T5.3; рішення власника 2026-12-05). Запити time-stop ідуть із
`PROTECTION`, що не чекає паузи 429 / `10006` акаунта (рішення 0042), тож без паузи стабільна відмова давала б новий
ордер на кожному проході (кожні 15 с, на кожній свічці й кроці 7а). Серія відмов — на позицію, у пам'яті виконавця:
пауза `REJECT_BACKOFF_MIN_MS` × 2ⁿ до `REJECT_BACKOFF_MAX_MS`, jitter ±`REJECT_BACKOFF_JITTER`; поки вона не минула,
прохід задачу позиції не запускає, хоч би що його розбудило (власний невизначений вихід позиції розв'язується без
паузи). CRITICAL `time_stop_rejected` — перша відмова серії, далі warning `time_stop_rejected_again`. Серія
закінчується, коли біржа прийняла вихід (`ACCEPTED` / `FOUND` зі станом `OPEN`…`FILLED`; знайдений відхиленим чи
скасованим — ні) або позиція вже не на time-stop (закрита, межу подовжено, межу не порахувати). Серія живе в об'єкті
виконавця: нагляд після збою перезапускає `run()` того самого об'єкта, і серія лишається; заново (ще один CRITICAL)
вона починається лише після рестарту процесу. Весь цей час позиція під біржовим SL.

**Час межі** (T5.12, рев'ю T5.3). Межа time-stop рахується за часом біржі, а не лише локальним годинником: цикл бота
кличе `wake("candle", exchange_ms=T)` з межею закритої свічки (кінець свічки `t-1` за часом біржі) **до** кроку даних
`on_closed`. Прохід бере `max(now_ms(), min(T, now_ms() + CLOCK_DRIFT_LIMIT_MS))`: WS `confirm` може прийти, коли
локальний годинник ще до межі (дрейф < 1 с), і позиція, чия межа — ця свічка, закривається на ній, а не через тік до
15 с. Межа, що випереджає локальний годинник більше ніж на `CLOCK_DRIFT_LIMIT_MS`, — збій годинника (його ловить
`ClockGuard`): warning `time_stop_exchange_time_ignored`, рахунок за локальним часом. Віки ордерів (`CREATED`,
ескалація) — за локальним годинником, як `created_at_ms`.

Збій задачі: передбачений (біржа, програна гонка, таймаут, конфлікт блокувань) — warning і повтор на наступному
проході; непередбачений — CRITICAL `time_stop_crashed` і виняток з `run()` (нагляд перезапускає виконавця) — після
того, як дійдуть до кінця задачі інших позицій: збій однієї позиції не скасовує закриття сусідніх (рев'ю T5.3).
Зупинка (`run()` скасовано) скасовує задачі позицій: перерваний вихід лишається `SUBMISSION_UNKNOWN` і розв'язується.

Закриття PPM (`ProtectionManager._send_close`) і Emergency Stop (`EmergencyStop._close`) перевірки «у дорозі» не
роблять і частковий UNIQUE не зачіпають (b2 §6: ширший індекс заборонений, інваріант 6).
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import random
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Final, Protocol

from sqlalchemy import exists, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import CLOCK_DRIFT_LIMIT_MS, monotonic_ms, now_ms
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Position as ExchangePosition
from app.exchange.types import Timeframe
from app.reconcile.common import expected_failure
from app.risk.limits import check_time_stop
from app.risk.models import SystemState
from app.trading.models import Bot, Order, OrderEvent, Position, Signal
from app.trading.order_state import NewOrder, OrderRef, create_order, is_time_stop_conflict
from app.trading.submission import (
    ReconcileTrigger,
    Sleep,
    SubmissionPolicy,
    SubmitOutcome,
    abandon_created,
    create_exit_retry,
    resolve_unknown,
    submit_order,
)

__all__ = [
    "CREATED_EXIT_MAX_AGE_MS",
    "RECONCILE_RETRY_WAKE",
    "REJECT_BACKOFF_JITTER",
    "REJECT_BACKOFF_MAX_MS",
    "REJECT_BACKOFF_MIN_MS",
    "TIME_STOP_EXIT_REASON",
    "TIME_STOP_TICK_MS",
    "SymbolExits",
    "TimeStopExecutor",
    "TimeStopPass",
    "TimeStopScan",
    "TimeStopWaker",
    "leave_retry_to_executor",
    "reject_backoff_ms",
    "scan_time_stops",
    "symbol_exits",
    "time_stop_start_ms",
]

_LOG = get_logger(__name__)

# Ознака виходу за часом на ордері (`orders.exit_reason`, міграція 0013, рішення 0046).
TIME_STOP_EXIT_REASON: Final = "TIME_STOP"
# Власний інтервал виконавця: страховка, якщо пробудження від свічки й звірки не було (головне — свічка бота).
TIME_STOP_TICK_MS: Final = 15_000
# `CREATED`-вихід, старший за це, не відправлений і нічий: write-ahead іде одразу після `create_order`, а допуск входу
# живе 5 с — та сама межа, що `CREATED_ENTRY_MAX_AGE_MS` звірки (тест на рівність).
CREATED_EXIT_MAX_AGE_MS: Final = 15_000
# Backoff після прямої відмови біржі (T5.12, рішення власника 2026-12-05): 15 с × 2ⁿ до 5 хв, jitter ±20 %. Позиція
# весь цей час під біржовим SL; межа 5 хв обмежує запізнення закриття, коли відмова мине.
REJECT_BACKOFF_MIN_MS: Final = 15_000
REJECT_BACKOFF_MAX_MS: Final = 300_000
REJECT_BACKOFF_JITTER: Final = 0.2
# Показник степеня обмежено: далі пауза однаково впирається в `REJECT_BACKOFF_MAX_MS`.
_REJECT_BACKOFF_MAX_SHIFT: Final = 16
# Стан ордера, що означає «біржа прийняла вихід» (кінець серії відмов).
_ACCEPTED: Final = frozenset({"OPEN", "PARTIALLY_FILLED", "FILLED", "PENDING_CANCEL"})
# Ордер «у дорозі»: ще може змінити позицію.
_IN_FLIGHT: Final = ("CREATED", "SUBMITTING", "SUBMISSION_UNKNOWN", "OPEN", "PARTIALLY_FILLED", "PENDING_CANCEL")
_CLOSE_SIDE: Final = {"LONG": "SELL", "SHORT": "BUY"}

# Очікування до наступного проходу: подія або тайм-аут у мс (підміняється в тестах).
TimeStopWaiter = Callable[[asyncio.Event, int], Awaitable[None]]


class TimeStopWaker(Protocol):
    """Що бачать цикл бота й звірка: розбудити виконавця акаунта (синхронно, без мережі). `exchange_ms` — час біржі,
    до якого вже дійшла свічка (межа закритої свічки бота, T5.12); звірка його не передає."""

    def wake(self, reason: str, *, exchange_ms: int | None = None) -> None: ...


# Причина пробудження виконавця, коли звірка віддала йому повтор time-stop-виходу.
RECONCILE_RETRY_WAKE: Final = "reconcile_retry"


def leave_retry_to_executor(
    retry: NewOrder | None, executor: TimeStopWaker | None, *, event: str, log: Mapping[str, Any]
) -> bool:
    """Повтор time-stop-виходу звірки (`Resolution.retry` кроку 4 періодичної і стартової звірки) звірка не пише й не
    шле: time-stop-ордери відправляє лише виконавець (рішення власника 2026-12-05, варіант A рев'ю T5.12; рішення
    0052). Тоді реєстр задач виконавця — повний список відправок time-stop живого процесу, і завислий `SUBMITTING`
    (розділ «Задача позиції», п. 1) він ніколи не розв'язує з-під чужої живої відправки. `True` — повтор віддано
    виконавцю: info `event`, пробудження (`RECONCILE_RETRY_WAKE`); без виконавця позицію підхопить його власний тік
    (`TIME_STOP_TICK_MS`). Повтори інших виходів — `False`, звірка шле їх сама."""
    if retry is None or retry.exit_reason != TIME_STOP_EXIT_REASON:
        return False
    # Без виконавця — дефект збирання (`runtime.py` передає його обом звіркам): warning, а не тихе info.
    (_LOG.info if executor is not None else _LOG.warning)(
        event,
        **{
            **log,
            "symbol": retry.symbol,
            "bot_id": None if retry.bot_id is None else str(retry.bot_id),
            "position_id": None if retry.position_id is None else str(retry.position_id),
            "executor_woken": executor is not None,
        },
    )
    if executor is not None:
        executor.wake(RECONCILE_RETRY_WAKE)
    return True


def _jitter(delay_ms: int) -> int:
    factor = random.uniform(1 - REJECT_BACKOFF_JITTER, 1 + REJECT_BACKOFF_JITTER)  # noqa: S311 — jitter паузи
    return max(0, round(delay_ms * factor))


def reject_backoff_ms(attempt: int) -> int:
    """Номінальна пауза після `attempt`-ї відмови серії (1, 2, …): 15 с × 2^(attempt−1), не більше 5 хв."""
    if type(attempt) is not int or attempt < 1:
        raise ValueError("attempt має бути int ≥ 1")
    return min(REJECT_BACKOFF_MIN_MS << min(attempt - 1, _REJECT_BACKOFF_MAX_SHIFT), REJECT_BACKOFF_MAX_MS)


async def _wait_event(event: asyncio.Event, timeout_ms: int) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(event.wait(), timeout_ms / 1000)


# --- спільний предикат ---


@dataclass(frozen=True, slots=True)
class TimeStopScan:
    """Позиції акаунта на time-stop (`due`) і ті, чию межу порахувати не вдалося (`failed`: позиція, помилка)."""

    due: tuple[Position, ...] = ()
    failed: tuple[tuple[Position, str], ...] = ()


def time_stop_start_ms(*, entry_open_ms: int | None, opened_at_ms: int, bar_ms: int) -> int:
    """Початок відліку time-stop: `open` свічки входу сигналу; без сигналу — `opened_at_ms`, округлений вниз до бару
    (b2 §6). Межа — `початок + max_hold_bars · bar_ms` (`check_time_stop`); її ж бере slippage time-stop-виходу."""
    return entry_open_ms if entry_open_ms is not None else opened_at_ms - opened_at_ms % bar_ms


async def scan_time_stops(
    session: AsyncSession, account_id: uuid.UUID, *, now: int, position_id: uuid.UUID | None = None
) -> TimeStopScan:
    """`OPEN`-позиції акаунта з `max_hold_bars`, чий вік дійшов до межі (`check_time_stop`). Відлік — від `open`
    свічки входу сигналу (будь-якого статусу), без сигналу — від `opened_at_ms`, округленого вниз до таймфрейму бота
    (не від fill: інакше time-stop запізнився б на бар). `position_id` — лише ця позиція."""
    query = (
        select(Position, Bot.timeframe, Signal.entry_candle_open_time_ms)
        .join(Bot, Bot.id == Position.bot_id)
        .outerjoin(Signal, Signal.id == Position.signal_id)
        .where(
            Position.account_id == account_id,
            Position.status == "OPEN",
            Position.max_hold_bars.is_not(None),
        )
        .order_by(Position.symbol, Position.id)
    )
    if position_id is not None:
        query = query.where(Position.id == position_id)
    rows = (await session.execute(query)).all()
    due: list[Position] = []
    failed: list[tuple[Position, str]] = []
    for position, timeframe, entry_open_ms in rows:
        if position.max_hold_bars is None:  # pragma: no cover — відсіяно запитом
            continue
        try:
            # Таймфрейм бота, якого немає в `Timeframe` (CHECK БД пропускає, напр. `2w`), — та сама «межу не
            # порахувати», а не збій усього проходу виконавця й звірки (T5.12, рев'ю T5.3).
            bar_ms = Timeframe(timeframe).duration_ms
            opened_ms = time_stop_start_ms(
                entry_open_ms=entry_open_ms, opened_at_ms=position.opened_at_ms, bar_ms=bar_ms
            )
            decision = check_time_stop(
                opened_at_ms=opened_ms, now_ms=now, max_hold_bars=position.max_hold_bars, bar_ms=bar_ms
            )
        except ValueError as exc:
            failed.append((position, str(exc)[:200]))
            continue
        if decision.close:
            due.append(position)
    return TimeStopScan(due=tuple(due), failed=tuple(failed))


@dataclass(frozen=True, slots=True)
class SymbolExits:
    """Виходи на символі: чи є вихід у дорозі; застарілі `CREATED`-виходи (id, `clientOrderId`, `exit_reason`)."""

    in_flight: bool
    stale_created: tuple[tuple[uuid.UUID, str | None, str | None], ...] = ()


async def symbol_exits(session: AsyncSession, account_id: uuid.UUID, symbol: str, *, now: int) -> SymbolExits:
    """Вихід (`reduce_only`) на символі ще може змінити позицію — новий time-stop не шлемо. `CREATED`-вихід, старший
    за `CREATED_EXIT_MAX_AGE_MS`, у дорозі не вважається (без write-ahead він не відправлений, задачу-власника
    обірвано), інакше time-stop символу вимкнувся б назавжди."""
    stale_before = now - CREATED_EXIT_MAX_AGE_MS
    exits = (
        Order.account_id == account_id,
        Order.symbol == symbol,
        Order.reduce_only.is_(True),
        Order.client_order_id.is_not(None),
    )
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
            select(Order.id, Order.client_order_id, Order.exit_reason)
            .where(*exits, Order.state == "CREATED", Order.created_at_ms < stale_before)
            .order_by(Order.created_at_ms, Order.id)
        )
    ).all()
    return SymbolExits(
        in_flight=bool(in_flight),
        stale_created=tuple((row.id, row.client_order_id, row.exit_reason) for row in stale),
    )


# --- виконавець ---


@dataclass(frozen=True, slots=True)
class TimeStopPass:
    """Підсумок проходу: позиції на time-stop, задачі, запущені цим проходом, позиції, що чекають паузи backoff після
    відмови біржі, активний Emergency Stop акаунта."""

    account_id: uuid.UUID
    due: tuple[uuid.UUID, ...] = ()
    started: tuple[uuid.UUID, ...] = ()
    backoff: tuple[uuid.UUID, ...] = ()
    emergency_run_id: uuid.UUID | None = None


@dataclass(slots=True)
class _RejectSeries:
    """Серія прямих відмов біржі на закриття позиції: номер відмови й монотонний час, раніше якого не слати."""

    attempts: int
    retry_at_mono_ms: int


class TimeStopExecutor:
    """Виконавець time-stop одного акаунта (див. docstring модуля). `adapter` — адаптер **цього** акаунта;
    `reconcile` — `AccountStream.trigger` (невизначена відправка переводить ботів у `RECONCILING`);
    `process_started_at_ms` — той самий, що у звірок: ордер, створений раніше, — попереднього процесу."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        host_id: str,
        policy: SubmissionPolicy,
        sleeper: Sleep,
        reconcile: ReconcileTrigger,
        process_started_at_ms: int,
        tick_ms: int = TIME_STOP_TICK_MS,
        waiter: TimeStopWaiter | None = None,
        jitter: Callable[[int], int] = _jitter,
    ) -> None:
        if type(host_id) is not str or not host_id:
            raise ValueError("host_id має бути непорожнім рядком")
        if type(process_started_at_ms) is not int or process_started_at_ms < 0:
            raise ValueError("process_started_at_ms має бути int мс ≥ 0")
        if type(tick_ms) is not int or tick_ms <= 0:
            raise ValueError("tick_ms має бути int > 0")
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._host_id = host_id
        self._policy = policy
        self._sleeper = sleeper
        self._reconcile = reconcile
        self._process_started_at_ms = process_started_at_ms
        self._tick_ms = tick_ms
        self._waiter: TimeStopWaiter = waiter if waiter is not None else _wait_event
        self._jitter = jitter
        self._event = asyncio.Event()
        # Серії прямих відмов біржі на позицію (backoff, T5.12) і найпізніша межа свічки за часом біржі з `wake`.
        self._rejects: dict[uuid.UUID, _RejectSeries] = {}
        self._exchange_ms: int | None = None
        # Задача на позицію: реєструється синхронно (без `await` між перевіркою й записом).
        self._tasks: dict[uuid.UUID, asyncio.Task[None]] = {}
        # Позиції, чию задачу прохід пропустив, бо попередня ще йшла: щойно вона завершиться — ще один прохід (інакше
        # пробудження, напр. повтор, відданий звіркою, чекало б тіку до `tick_ms`; рев'ю T5.12).
        self._rerun: set[uuid.UUID] = set()
        # Про що вже було CRITICAL: межу не порахувати (позиція), застарілий чужий `CREATED`-вихід (ордер).
        self._check_failed: set[uuid.UUID] = set()
        self._stale_reported: set[uuid.UUID] = set()
        # Непередбачений збій задачі позиції: `run()` кидає його далі (нагляд перезапускає виконавця).
        self._failure: BaseException | None = None
        # Монотонний час кінця останнього проходу `run()` — ознака живості для dead-man's switch (T5.7).
        self.last_pass_mono_ms: int | None = None
        self._log = _LOG.bind(account_id=str(account_id))

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    @property
    def closing(self) -> frozenset[uuid.UUID]:
        """Позиції, чия задача закриття чи розв'язання зараз іде."""
        return frozenset(self._tasks)

    @property
    def wake_pending(self) -> bool:
        """Чи чекає пробудження, яке ще не обробив прохід."""
        return self._event.is_set()

    @property
    def backing_off(self) -> frozenset[uuid.UUID]:
        """Позиції з незакінченою серією прямих відмов біржі (backoff)."""
        return frozenset(self._rejects)

    def wake(self, reason: str, *, exchange_ms: int | None = None) -> None:
        """Розбудити виконавця (свічка бота, крок 7а). Синхронно: лок бота не тримається на час відправки.
        `exchange_ms` — межа закритої свічки за часом біржі (див. docstring модуля, «Час межі»)."""
        self._log.debug("time_stop_wake", reason=reason, exchange_ms=exchange_ms)
        if exchange_ms is not None:
            local = now_ms()
            if type(exchange_ms) is not int or exchange_ms > local + CLOCK_DRIFT_LIMIT_MS:
                self._log.warning(
                    "time_stop_exchange_time_ignored",
                    reason=reason,
                    exchange_ms=exchange_ms,
                    local_ms=local,
                    hint="межа свічки випереджає локальний годинник більше за допуск: рахунок за локальним часом",
                )
            elif self._exchange_ms is None or exchange_ms > self._exchange_ms:
                self._exchange_ms = exchange_ms
        self._event.set()

    def _time_now(self) -> int:
        """Час для межі time-stop: локальний, але не раніше межі свічки біржі з `wake` — у межах допуску годинника
        від **поточного** локального часу (стрибок годинника назад після `wake` час уперед не тягне)."""
        local = now_ms()
        if self._exchange_ms is None:
            return local
        return max(local, min(self._exchange_ms, local + CLOCK_DRIFT_LIMIT_MS))

    async def run(self) -> None:
        """Проходи до скасування: одразу при старті, далі за пробудженням або кожні `tick_ms`. Непередбачений збій
        задачі позиції — виняток (смерть задачі акаунта), але лише після того, як дійдуть до кінця задачі інших позицій
        (рев'ю T5.3: позиція, що стабільно падає, не скасовує time-stop сусідів на кожному перезапуску). Скасування
        ззовні (зупинка) скасовує задачі позицій."""
        self._failure = None
        try:
            while True:
                self._event.clear()
                await self.run_pass()
                self.last_pass_mono_ms = monotonic_ms()
                await self._raise_failure()
                await self._waiter(self._event, self._tick_ms)
                await self._raise_failure()
        finally:
            await self.close()

    async def _raise_failure(self) -> None:
        if self._failure is None:
            return
        # Нових проходів немає; задачі, що вже йдуть (відправка, розв'язання), закінчуються, а не скасовуються.
        await self.settle()
        failure, self._failure = self._failure, None
        if failure is not None:
            raise failure

    async def settle(self) -> None:
        """Дочекатись задач позицій, запущених до цього моменту."""
        tasks = list(self._tasks.values())
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self) -> None:
        """Скасувати задачі позицій (перерваний вихід лишається `SUBMISSION_UNKNOWN` і розв'язується)."""
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

    async def run_pass(self) -> TimeStopPass:
        """Один прохід (див. docstring модуля). Мережі не чекає: закриття й розв'язання — у задачах позицій."""
        now = self._time_now()
        async with self._sessions() as session:
            emergency_run = await session.scalar(
                select(SystemState.emergency_run_id).where(SystemState.account_id == self._account_id)
            )
            scan = await scan_time_stops(session, self._account_id, now=now)
            pending = (
                await session.scalars(
                    select(Order.position_id)
                    .where(
                        Order.account_id == self._account_id,
                        Order.exit_reason == TIME_STOP_EXIT_REASON,
                        Order.state.in_(("CREATED", "SUBMITTING", "SUBMISSION_UNKNOWN")),
                    )
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        for position, error in scan.failed:
            # Свічка входу в майбутньому — збій годинника чи даних, сам не мине: CRITICAL раз на позицію, далі warning.
            log_method = self._log.warning if position.id in self._check_failed else self._log.critical
            self._check_failed.add(position.id)
            log_method(
                "time_stop_check_failed",
                position_id=str(position.id),
                symbol=position.symbol,
                error=error,
                hint="межу time-stop не порахувати: перевірка повториться на наступному проході; позиція під SL",
            )
        due = tuple(position.id for position in scan.due)
        for position_id in [pid for pid in self._rejects if pid not in due]:
            # Позиція вже не на time-stop (закрита, межу подовжено, межу не порахувати): серію відмов закінчено.
            series = self._rejects.pop(position_id)
            self._log.info("time_stop_reject_series_ended", position_id=str(position_id), attempts=series.attempts)
        if emergency_run is not None:
            if due or pending:
                self._log.warning(
                    "time_stop_left_to_emergency",
                    emergency_run_id=str(emergency_run),
                    positions=[str(position_id) for position_id in due],
                )
            return TimeStopPass(self._account_id, due=due, emergency_run_id=emergency_run)
        own_pending = {pid for pid in pending if pid is not None}
        candidates = list(dict.fromkeys([*due, *own_pending]))
        started: list[uuid.UUID] = []
        backoff: list[uuid.UUID] = []
        mono = monotonic_ms()
        for position_id in candidates:
            if position_id in self._tasks:
                # Задача цієї позиції ще йде (друге пробудження, попередній прохід): після неї — ще один прохід.
                self._rerun.add(position_id)
                continue
            pause = self._rejects.get(position_id)
            if pause is not None and mono < pause.retry_at_mono_ms and position_id not in own_pending:
                # Пауза після прямої відмови біржі: пробудження (свічка, крок 7а, інтервал) її не обходить.
                backoff.append(position_id)
                continue
            task = asyncio.ensure_future(self._position_task(position_id))
            task.set_name(f"time-stop-{position_id}")
            self._tasks[position_id] = task  # синхронно, до першого `await`
            task.add_done_callback(functools.partial(self._task_done, position_id))
            started.append(position_id)
        return TimeStopPass(self._account_id, due=due, started=tuple(started), backoff=tuple(backoff))

    def _task_done(self, position_id: uuid.UUID, task: asyncio.Task[None]) -> None:
        if self._tasks.get(position_id) is task:
            del self._tasks[position_id]
        if position_id in self._rerun:
            # Пробудження прийшло, поки задача йшла: один прохід одразу (обмежено — одна позначка на пропуск).
            self._rerun.discard(position_id)
            self._event.set()

    async def _position_task(self, position_id: uuid.UUID) -> None:
        log = {"position_id": str(position_id)}
        try:
            await self._close(position_id, log)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — задача позиції: класифікація збою, як у звірці
            if expected_failure(exc):
                self._log.warning("time_stop_failed", error_type=type(exc).__name__, error=str(exc)[:200], **log)
                return
            self._log.critical(
                "time_stop_crashed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
                hint="непередбачений збій виконавця time-stop: входи акаунта заблоковано, виконавця перезапустить "
                "нагляд; позиція під біржовим SL",
                **log,
            )
            self._failure = exc
            self._event.set()

    async def _close(self, position_id: uuid.UUID, log: dict[str, Any]) -> None:
        now = now_ms()
        async with self._sessions() as session:
            own = (
                await session.execute(
                    select(Order)
                    .where(
                        Order.position_id == position_id,
                        Order.exit_reason == TIME_STOP_EXIT_REASON,
                        Order.state.in_(_IN_FLIGHT),
                    )
                    .order_by(Order.created_at_ms.desc(), Order.id)
                    .limit(1)
                )
            ).scalar_one_or_none()
            state_since = None
            if own is not None and own.state in ("SUBMITTING", "SUBMISSION_UNKNOWN"):
                # Вік невизначеності — від останнього переходу в поточний стан (`order_events`), а не від створення:
                # давно створений ордер, що щойно пішов у write-ahead, ще в дорозі.
                state_since = await session.scalar(
                    select(func.max(OrderEvent.ts_ms)).where(
                        OrderEvent.order_id == own.id, OrderEvent.to_state == own.state
                    )
                )
        if own is not None and await self._own_exit(own, state_since=state_since, now=now, log=log):
            return  # власний вихід у дорозі або щойно розв'язаний: наступний прохід вирішить знову
        async with self._sessions() as session:
            scan = await scan_time_stops(session, self._account_id, now=self._time_now(), position_id=position_id)
        if not scan.due:
            return  # позиція закрита, не на time-stop або межу не порахувати (про це пише прохід)
        position = scan.due[0]
        log = {**log, "symbol": position.symbol, "bot_id": str(position.bot_id)}
        async with self._sessions() as session:
            exits = await symbol_exits(session, self._account_id, position.symbol, now=now_ms())
        for order_id, client_order_id, exit_reason in exits.stale_created:
            if exit_reason == TIME_STOP_EXIT_REASON or order_id in self._stale_reported:
                continue  # свій застарілий `CREATED` знімає задача його позиції
            self._stale_reported.add(order_id)
            self._log.critical(
                "time_stop_created_exit_stale",
                order_id=str(order_id),
                client_order_id=client_order_id,
                hint="вихід лишився CREATED (відправку обірвано до write-ahead): на біржу не пішов; time-stop не чекає",
                **log,
            )
        if exits.in_flight:
            self._log.info("time_stop_exit_in_flight", **log)
            return
        exchange = await self._exchange_position(position.symbol)
        # Позицію перечитуємо **після** читання біржі: за цей час її могли закрити й відкрити нову (тієї самої
        # сторони) — закриття старої не має зачепити нову.
        current = await self._open_position(position_id)
        if current is None:
            self._log.info("time_stop_position_closed", **log)
            return
        if exchange is None or exchange.side.value != current.side:
            # Позиції на біржі немає або інша сторона: це крок 6 звірки (закриття запису / аномалія), не time-stop.
            self._log.info(
                "time_stop_no_exchange_position",
                exchange_side=None if exchange is None else exchange.side.value,
                **log,
            )
            return
        if exchange.qty != current.qty:
            # Розмір біржі ≠ розміру з fills: крок 6 звірки (`POSITION_SIZE_MISMATCH`, рішення людини) — не закривати
            # разом із чужою (ручною) частиною; повтор на наступному проході.
            self._log.warning("time_stop_size_mismatch", db_qty=str(current.qty), exchange_qty=str(exchange.qty), **log)
            return
        order = NewOrder(
            account_id=current.account_id,
            mode=current.mode,
            bot_id=current.bot_id,
            origin="BOT",
            symbol=current.symbol,
            side=_CLOSE_SIDE[current.side],
            order_type="MARKET",
            reduce_only=True,
            qty=exchange.qty,
            position_id=current.id,
            exit_reason=TIME_STOP_EXIT_REASON,
        )
        await self._send(order, max_hold_bars=current.max_hold_bars, log=log)

    async def _own_exit(self, own: Order, *, state_since: int | None, now: int, log: Mapping[str, Any]) -> bool:
        """Власний нетермінальний time-stop-вихід позиції. `True` — далі нічого (у дорозі або розв'язано);
        `False` — застарілий `CREATED` знято, можна слати новий. `state_since` — час останньої події переходу в
        поточний стан (`SUBMITTING` / `SUBMISSION_UNKNOWN`)."""
        base = dict(log)
        log = {**base, "order_id": str(own.id), "client_order_id": own.client_order_id, "state": own.state}
        previous_process = own.created_at_ms < self._process_started_at_ms
        # Невизначеність живого процесу старша за вікно ескалації: без задачі-власника її ніхто не розв'яже.
        late = state_since is not None and now - state_since >= self._policy.escalation_ms
        if own.state == "CREATED":
            created_before = now - CREATED_EXIT_MAX_AGE_MS
            if own.created_at_ms >= created_before:
                self._log.info("time_stop_exit_in_flight", **log)
                return True
            result = await abandon_created(
                self._sessions, own.id, created_before_ms=created_before, reason="time_stop_created_stale"
            )
            if result.outcome is not SubmitOutcome.NOT_SENT:
                # Стан уже змінив інший обробник (write-ahead встиг): нічого не знято, ордер у дорозі (рев'ю T5.3).
                self._log.info("time_stop_exit_in_flight", outcome=result.outcome.value, **log)
                return True
            self._log.critical(
                "time_stop_created_exit_abandoned",
                outcome=result.outcome.value,
                hint="time-stop-вихід лишився CREATED (відправку обірвано до write-ahead): знято NOT_SENT, шлемо новий",
                **log,
            )
            return False
        if own.state not in ("SUBMITTING", "SUBMISSION_UNKNOWN") or not (previous_process or late):
            # `OPEN` / `PARTIALLY_FILLED` / `PENDING_CANCEL`; невизначений цього процесу молодший за вікно — його ще
            # веде `submit_order` (відправка в черзі лімітера, перевірки) чи крок 4 звірки.
            self._log.info("time_stop_exit_in_flight", **log)
            return True
        # `SUBMITTING` живого процесу старший за `unknown_escalation_s` від write-ahead (T5.12, рішення 0052): задачі
        # цієї позиції в пам'яті виконавця немає (прохід її не запустив би), а інших відправників time-stop-ордерів
        # немає (`leave_retry_to_executor`), тож відправку обірвано без запису результату (`submission_record_failed`)
        # — розв'язати, як після рестарту.
        stale_submitting = own.state == "SUBMITTING" and not previous_process
        self._log.warning(
            "time_stop_resolving_exit", previous_process=previous_process, stale_submitting=stale_submitting, **log
        )
        resolution = await resolve_unknown(
            self._sessions,
            self._adapter,
            own.id,
            policy=self._policy,
            sleeper=self._sleeper,
            priority=RequestPriority.PROTECTION,
            process_restarted=own.state == "SUBMITTING",
        )
        self._log.info("time_stop_exit_resolved", outcome=resolution.outcome.value, **log)
        retry = resolution.retry
        if retry is None:
            return True
        retry_log = {**base, "previous_order_id": str(own.id)}
        # Спільний помічник повтору (як `submit_order` і крок 4 звірок, T5.12): позиція в БД не `OPEN` — на біржі вже
        # інша позиція тієї самої сторони, повтор не пишеться (`exit_retry_skipped_position_closed`); частковий UNIQUE —
        # `exit_retry_superseded`.
        ref = await create_exit_retry(self._sessions, retry, host_id=self._host_id, log=retry_log)
        if ref is not None:
            await self._submit(ref, retry, max_hold_bars=None, log=retry_log)
        return True

    async def _send(self, order: NewOrder, *, max_hold_bars: int | None, log: Mapping[str, Any]) -> None:
        try:
            async with self._sessions() as session:
                ref = await create_order(session, order, host_id=self._host_id)
                await session.commit()
        except IntegrityError as exc:
            if not is_time_stop_conflict(exc):
                raise
            # Живий time-stop-вихід цієї позиції вже є (гонка поза пам'яттю процесу): частковий UNIQUE — не слати.
            self._log.info("time_stop_exit_exists", **log)
            return
        await self._submit(ref, order, max_hold_bars=max_hold_bars, log=log)

    async def _submit(
        self, ref: OrderRef, order: NewOrder, *, max_hold_bars: int | None, log: Mapping[str, Any]
    ) -> None:
        self._log.warning(
            "time_stop_close",
            client_order_id=ref.client_order_id,
            qty=str(order.qty),
            max_hold_bars=max_hold_bars,
            **log,
        )
        result = await submit_order(
            self._sessions,
            self._adapter,
            ref,
            priority=RequestPriority.PROTECTION,
            policy=self._policy,
            sleeper=self._sleeper,
            host_id=self._host_id,
            reconcile=self._reconcile,
        )
        if result.outcome is SubmitOutcome.REJECTED:
            self._rejected(order.position_id, result.order.client_order_id, log)
        elif result.outcome in (SubmitOutcome.ACCEPTED, SubmitOutcome.FOUND) and result.order.state in _ACCEPTED:
            # Біржа прийняла вихід: серію відмов закінчено (наступна відмова — нова серія і знову CRITICAL). `FOUND`
            # ордера, знайденого відхиленим чи скасованим (повтор пропущено), серію не закінчує (рев'ю T5.12).
            if order.position_id is not None and self._rejects.pop(order.position_id, None) is not None:
                self._log.info("time_stop_reject_series_ended", outcome=result.outcome.value, **log)
        elif result.outcome is SubmitOutcome.ESCALATED:
            # Ордер лишився `SUBMISSION_UNKNOWN`: його розв'язує наступний прохід (власний вихід) або звірка.
            self._log.critical("time_stop_escalated", client_order_id=result.order.client_order_id, **log)

    def _rejected(self, position_id: uuid.UUID | None, client_order_id: str | None, log: Mapping[str, Any]) -> None:
        """Пряма відмова біржі на закриття: наступна спроба — після паузи backoff серії; CRITICAL — раз на серію."""
        if position_id is None:  # pragma: no cover — вихід time-stop завжди має позицію (`_close`, `Resolution.retry`)
            self._log.critical("time_stop_rejected", client_order_id=client_order_id, **log)
            return
        series = self._rejects.get(position_id)
        attempt = 1 if series is None else series.attempts + 1
        retry_in_ms = self._jitter(reject_backoff_ms(attempt))
        self._rejects[position_id] = _RejectSeries(attempt, monotonic_ms() + retry_in_ms)
        if attempt == 1:
            self._log.critical(
                "time_stop_rejected",
                client_order_id=client_order_id,
                attempt=attempt,
                retry_in_ms=retry_in_ms,
                hint="біржа відхилила закриття за time-stop: повтор новим ордером після паузи (backoff до 5 хв); "
                "позиція під біржовим SL",
                **log,
            )
        else:
            self._log.warning(
                "time_stop_rejected_again",
                client_order_id=client_order_id,
                attempt=attempt,
                retry_in_ms=retry_in_ms,
                **log,
            )

    async def _exchange_position(self, symbol: str) -> ExchangePosition | None:
        positions = await self._adapter.fetch_positions(priority=RequestPriority.PROTECTION, symbols=[symbol])
        return next((position for position in positions if position.symbol == symbol), None)

    async def _open_position(self, position_id: uuid.UUID) -> Position | None:
        async with self._sessions() as session:
            current = (await session.execute(select(Position).where(Position.id == position_id))).scalar_one_or_none()
        if current is None or current.status != "OPEN":
            return None
        return current
