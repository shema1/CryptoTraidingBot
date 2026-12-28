"""Збирання торгового процесу: акаунти цього `HOST_ID`, супервізори Б1, реєстр «акаунт → адаптер», нагляд задач (T5.1).

Контракт — `docs/architecture/b2-bot.md`, розділ 4 «Збирання торгового процесу». `TradingRuntime.run()` запускає
`_work` (`app/__main__.py`) паралельно з API; завершується лише скасуванням. Падіння збирання (БД недоступна на
кроці 1, помилка в коді) летить назовні — процес завершується, новий старт іде через звірку (рішення власника
2026-11-27). Збій збирання **одного** акаунта — CRITICAL, акаунт не зібраний, решта працює.

**Які акаунти.** Лише `allowed_host_id = HOST_ID` і набір ключів свого режиму (`expected_key_set`). Чужий `HOST_ID`,
`KEY_SET_MISMATCH`, невідомий режим — процес акаунт не чіпає: ні статусів, ні адаптера, ні паузи інструмента. Вибір —
`scan_accounts` без звернення до БД (T5.16): свій акаунт, який процес не збирає (`KEY_SET_MISMATCH`, невідомий
режим), — CRITICAL і причина liveness `account_<причина>:<id>`; акаунти є, але жоден не цього `HOST_ID` — причина
`no_own_accounts` і зведений запис `no_own_accounts`: warning (сповіщення) на релізному комп'ютері (заданий
`HEARTBEAT_URL`) або коли серед чужих є не тестовий акаунт (поза `TEST_ACCOUNT_MODES`), інакше — info на
машині розробки (T5.17, ТЗ §6.4, рішення 0062); тиха `no_accounts` — лише порожня `exchange_accounts`
(`app/trading/liveness.py`). Свій акаунт поза `TEST_ACCOUNT_MODES` (Live) на комп'ютері без `HEARTBEAT_URL` —
warning `live_account_without_heartbeat` на кожному старті; збирається й торгує як завжди (T5.17).

**Порядок** (b2 §4, кроки 1–11):

1. `bot_status.mark_process_start` для кожного свого акаунта — до потоку, звірок і до завершення перевірки ключів;
   і для акаунта без ключа в `.env` (його боти лишаються `STARTING`, CRITICAL `account_key_not_configured`).
2. Адаптер на `limiter.for_account(id, host=PRIVATE_HOSTS[mode])` **того самого** лімітера, що створив `_work`;
   `ws_stale_ms = Settings.ws_stale_s × 1000`. Реєстр `accounts` / `adapter()` — єдине джерело адаптера акаунта.
3–5. `EmergencyStop` (`host_id` процесу, політики з `Settings`, `reconcile = AccountStream.trigger`), `RiskMonitor`
   (`emergency=` цей `EmergencyStop`), `ProtectionManager` (`emergency=`, `reconcile=`, `equity=` — `EquityRecorder`
   потоку), `AccountStream` (`clock_guard`, монітор, PPM). Коло «ES/PPM → тригер потоку → потік → PPM» розриває
   пізнє зв'язування (`_StreamLink`): до запуску задач тригер ніхто не кличе.
   `EmergencyStop.start()` — одразу, не чекаючи підключення WS (продовження активного запуску з `current_step`).
6. Задача потоку, потім `ProtectionManager.start()` — до стартової звірки.
7. Один `guard_clock(clock_guard, streams)` на процес. `ClockGuard` бере час з публічного mainnet
   (`PUBLIC_HOSTS[demo]`, без ключів, рішення власника 2026-11-27).
8. Стартова звірка — після першого раунду перевірки ключа цього акаунта. Повтор із backoff
   (`RECONCILE_RETRY_BASE_MS` … `RECONCILE_RETRY_CAP_MS`), лише коли звірка не дійшла до кінця: `failure = EXPECTED`,
   `blocked = TRADING_BLOCKED` (поки ключ перевіряється повторно — чекає наступного раунду перевірки, а не backoff),
   `STREAM_NOT_CONNECTED`, `ACCOUNT_CONFIG` (крок 1 — до кроків 3–8). Серія невдач довше `reconcile_escalation_s` —
   CRITICAL `startup_reconcile_escalated` раз на серію. Далі — періодична: після `UNEXPECTED` (боти вже `ERROR`),
   аномалій і успіху з підтвердженням або без нього (кроки 3–8 пройдено; підтвердження й вихід зі `STARTING` бере
   періодична — повтор стартової не дав би нічого, якщо входи акаунта заблоковано, а без періодичної немає кроку 2а,
   time-stop 7а і фонових розв'язань).
9. Далі в тій самій задачі — `PeriodicReconcile(emergency=` той самий `EmergencyStop` `).run()` до зупинки.
10. `RiskGate` того самого адаптера й потоку, з `protection=` цього PPM (цикл бота — T5.2).
11. Задача правил `instruments:<режим>` — своя на кожен режим своїх акаунтів (T3.15): хост одного режиму, що висить
   (IP-бан — щонайменше 10 хв), не тримає правил іншого й свічок (ТЗ §8.1). Після кроку 1 — стартовий
   `InstrumentCache.refresh(reason="startup")` для символів ботів своїх акаунтів, паузи — лише ботам своїх акаунтів
   (`account_ids`); не вдалося за `INSTRUMENT_REFRESH_ATTEMPTS` — `error`. Далі кожні `MARKET_DATA_TICK_MS` —
   `refresh_if_due` (для режимів mainnet ще й `RESEARCH_SYMBOLS`).
12. Задача даних ринку `market_data` (b2 §5 крок 5, T5.2 3/5): кожні `MARKET_DATA_TICK_MS` —
   `MarketDataSync.run_if_due` лише ринку mainnet (символи ботів Demo/Live своїх акаунтів і `RESEARCH_SYMBOLS`;
   Testnet у `candles` не пише, рішення 0044). Перший прохід — після першого читання правил хоча б одного режиму
   mainnet; Testnet вона не чекає ніколи. Збій проходу обох задач — error і наступний тік. Поруч — задачі
   `instrument_rejections:<режим>` (T3.14): кожні `INSTRUMENT_REJECTION_TICK_MS` шукає в журналі ордерів відмову через
   правила й перечитує їх.
13. Задачі ботів (b2 §4 «Ізоляція», §5; T5.2 4/5): задача акаунта `bots` (під наглядом, як потік і звірки) одразу і
   далі кожні `BOT_SCAN_MS` знаходить ботів акаунта в `ACTIVE_BOT_STATUSES` без живої задачі й запускає
   `bot_runner` (`bot_loop.run_bot`) з адаптером, gate і потоком **цього** акаунта, публічним адаптером режиму бота
   і локом бота (`BotLocks`). Задача бота завершується сама, коли бот `STOPPED`. Смерть (виняток або скасування
   ззовні, не під час зупинки) — CRITICAL `bot_task_died` і бот `ERROR` (`mark_error`, своя транзакція); без
   перезапуску: вихід з `ERROR` — лише людина. Захист акаунта це не зупиняє. Збій одного проходу пошуку — error і
   наступний прохід.

**Перевірка ключів** (`run_startup_key_checks`, T3.6) — окрема задача на акаунт, паралельно з API (пауза черги
одного акаунта не затримує інші). `CHECK_FAILED` і збій раунду — повтор з backoff (`KEY_CHECK_RETRY_BASE_MS` …
`KEY_CHECK_RETRY_CAP_MS`), доки немає результату. Поки повтор іде, входів немає (допуск `KEY_CHECK`), захист
зібраний (рішення 0043): звірки на кроці 0 біржу не опитують, боти лишаються `STARTING`.

**Нагляд задач акаунта** (b2 §4 «Ізоляція»; спільного `TaskGroup` немає — смерть задачі одного акаунта не зупиняє
захист цього акаунта й інші акаунти). Потік, задача звірок і виконавець time-stop (`time_stop`, T5.3 2/3:
`TimeStopExecutor` того самого адаптера, тригер звірки — потік акаунта; той самий об'єкт будять крок 7а
`PeriodicReconcile(time_stop=)` і свічки ботів через `BotContext.time_stop`; запускається одразу після потоку, не
чекаючи звірки) — під циклом нагляду (`_supervise`); Emergency Stop і
воркер символу PPM тримають задачі самі й повідомляють смерть хуками (`on_task_died`, `on_worker_died`). Смерть (не під
час зупинки; скасування ззовні — теж смерть): CRITICAL `runtime_task_died`, знімний блок входів акаунта
(`AccountStream.hold_entries("task_died:<назва>")`, синхронно), тригер звірки (боти → `RECONCILING`), пауза
`TASK_RESTART_BASE_MS` … `TASK_RESTART_CAP_MS` (серія скидається, якщо задача прожила `TASK_HEALTHY_MS`), перезапуск і
`release_entries`. Зняття — новий тригер: входи відкриває лише звірка, підтверджена після нього. Задача звірок
перезапускається зі стартової, якщо та не дійшла до кінця, інакше одразу з періодичної. Смерть самого нагляду
(дефект) — незнімний `block_entries` до рестарту процесу. PPM після смерті воркера ще й сам ставить повторну
перевірку символу (`_retry`): незахищена позиція не чекає паузи нагляду.

**Зупинка** (скасування `run()`): перезапуски, що чекають → звірки → виконавець time-stop → пошук і задачі ботів →
перевірка ключів, правила й дані ринку → `guard_clock` → потоки → задачі тригерів звірки → PPM → Emergency Stop →
адаптери. Під час зупинки смерть задач не обробляється (хуки й нагляд бачать `_stopping`). Статуси ботів не
пишуться: наступний старт процесу почне з кроку 1. Якщо посеред проходу зникла БД чи не закрився адаптер, прибирання
підміняє `CancelledError` своїм винятком; `_raise_if_stopping` у циклах правил, даних ринку, перевірки ключа й пошуку
ботів повертає скасування, і зупинка не зависає.

`BotLocks` — `asyncio.Lock` на бота (ТЗ §6.4): команди життєвого циклу й цикл свічки (T5.2) одного бота не йдуть
паралельно. Лок створюється синхронно, без `await` між перевіркою й записом.
"""

from __future__ import annotations

import asyncio
import functools
import random
import uuid
from collections.abc import Awaitable, Callable, Collection, Coroutine, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from types import MappingProxyType
from typing import Any, Final, Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import monotonic_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.data.backfill import MarketDataSync
from app.data.time_sync import ClockGuard
from app.exchange.accounts import (
    TEST_ACCOUNT_MODES,
    SourceFactory,
    bybit_source_factory,
    credentials_for,
    expected_key_set,
    run_startup_key_checks,
)
from app.exchange.adapter import ExchangeAdapter
from app.exchange.bybit import PRIVATE_HOSTS, PUBLIC_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.instruments import InstrumentCache
from app.exchange.key_check import KeyCheckResult
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import AccountRateLimiter, PublicRateLimiter, RateLimiter
from app.exchange.types import Candle, FundingRate, Instrument, PositionSide, Timeframe
from app.protection.emergency import EmergencyPolicy, EmergencyStop, EmergencyWaker
from app.protection.manager import ProtectionManager, ProtectionPolicy
from app.reconcile.common import AccountConfigCheck, ReconcileFailure
from app.reconcile.periodic import PeriodicReconcile
from app.reconcile.startup import StartupBlock, StartupReconcile, StartupReport
from app.reconcile.stream import AccountStream, MarkObserver, guard_clock
from app.risk.gate import ProcessLock, RiskGate
from app.risk.monitor import RiskMonitor
from app.trading.bot_data import stores_candles
from app.trading.bot_loop import ACTIVE_BOT_STATUSES, BotContext, MarketSource, run_bot
from app.trading.bot_status import mark_error, mark_process_start
from app.trading.liveness import AccountPulse, BotPulse, RefusedAccount, liveness_problems
from app.trading.manual import ManualOrderResult
from app.trading.manual import close_position as close_manual_position
from app.trading.manual import place_manual_test as place_manual_test_order
from app.trading.models import Bot
from app.trading.submission import SubmissionPolicy
from app.trading.time_stop import TimeStopExecutor

__all__ = [
    "BOT_SCAN_MS",
    "INSTRUMENT_REFRESH_ATTEMPTS",
    "INSTRUMENT_REJECTION_MIN_INTERVAL_MS",
    "INSTRUMENT_REJECTION_RETRY_BASE_MS",
    "INSTRUMENT_REJECTION_RETRY_CAP_MS",
    "INSTRUMENT_REJECTION_TICK_MS",
    "KEY_CHECK_RETRY_BASE_MS",
    "KEY_CHECK_RETRY_CAP_MS",
    "MARKET_DATA_TICK_MS",
    "RECONCILE_RETRY_BASE_MS",
    "RECONCILE_RETRY_CAP_MS",
    "TASK_HEALTHY_MS",
    "TASK_RESTART_BASE_MS",
    "TASK_RESTART_CAP_MS",
    "AccountAdapter",
    "AccountAdapterFactory",
    "AccountRuntime",
    "AccountScan",
    "BotLocks",
    "BotRunner",
    "PublicAdapter",
    "PublicAdapterFactory",
    "TradingRuntime",
    "bybit_account_adapter",
    "bybit_public_adapter",
    "scan_accounts",
]

_LOG = get_logger(__name__)

# Повтор перевірки ключа після `CHECK_FAILED` / збою раунду (b2 §4 «Два різні допуски»).
KEY_CHECK_RETRY_BASE_MS: Final = 5_000
KEY_CHECK_RETRY_CAP_MS: Final = 300_000
# Повтор стартової звірки (b2 §4 крок 8). Межа — щоб CRITICAL `startup_reconcile_blocked` не йшов частіше хвилини.
RECONCILE_RETRY_BASE_MS: Final = 1_000
RECONCILE_RETRY_CAP_MS: Final = 60_000
# Перезапуск задачі акаунта, що впала (потік, звірки, Emergency Stop, воркер PPM; b2 §4 «Ізоляція»). Задача, що
# прожила `TASK_HEALTHY_MS`, починає серію заново.
TASK_RESTART_BASE_MS: Final = 1_000
TASK_RESTART_CAP_MS: Final = 60_000
TASK_HEALTHY_MS: Final = 60_000
# Спроби стартового знімка правил інструментів (крок 11); далі — `refresh_if_due` тієї самої задачі режиму.
INSTRUMENT_REFRESH_ATTEMPTS: Final = 3
# Задачі акаунта під наглядом (`_spawn_supervised`): мертва хоч одна — торговий цикл не живий (T5.7).
_SUPERVISED_TASKS: Final = ("stream", "reconcile", "time_stop", "bots")
# Нескінченні задачі процесу: мертва — так само (перезапуску вони не мають). Назва задачі — цей код або `код:режим`.
_PROCESS_LOOPS: Final = ("guard_clock", "instruments", "market_data", "instrument_rejections")
_INSTRUMENT_RETRY_MS: Final = 5_000
# Як часто задачі правил і даних ринку питають розклад (`refresh_if_due`, `run_if_due` самі вирішують, чи пора).
# Інтервал backfill — `BACKFILL_INTERVAL_S`, свіжість інструментів — `INSTRUMENT_MAX_AGE_MS`.
MARKET_DATA_TICK_MS: Final = 30_000
# Перечитування правил після відмови біржі (T3.14, рішення 0081): як часто задача процесу питає журнал ордерів; пауза
# режиму після збою (росте) і після успіху — відмова з іншої причини з кодом `10001` не має читати біржу щотіку.
INSTRUMENT_REJECTION_TICK_MS: Final = 3_000
INSTRUMENT_REJECTION_RETRY_BASE_MS: Final = 5_000
INSTRUMENT_REJECTION_RETRY_CAP_MS: Final = 300_000
INSTRUMENT_REJECTION_MIN_INTERVAL_MS: Final = 30_000
# Як часто задача акаунта `bots` шукає активних ботів без задачі (старт людиною, рестарт процесу).
BOT_SCAN_MS: Final = 15_000
# Ринок спільних таблиць `candles` / `funding_rates` — публічний mainnet (рішення 0044): той самий хост у Demo і Live.
_MARKET_MODE: Final = ExchangeMode.DEMO
_EXCHANGE: Final = "bybit"
# Хост часу біржі для `ClockGuard` процесу: публічний mainnet (рішення власника 2026-11-27).
_CLOCK_MODE: Final = ExchangeMode.DEMO

SleepMs = Callable[[int], Awaitable[None]]
Jitter = Callable[[], float]


class AccountAdapter(ExchangeAdapter, AccountConfigCheck, Protocol):
    """Адаптер акаунта: торгівля, потік, `verify_account_config` для звірок (`BybitAdapter`)."""

    async def aclose(self) -> None: ...


class PublicAdapter(MarketSource, Protocol):
    """Публічні дані режиму: час біржі (`ClockGuard`), правила інструментів (`InstrumentCache`), свічки й funding
    (`MarketDataSync`, лише mainnet), дані й потік свічок ботів режиму (`MarketSource`: `BotMarketData`,
    `CandleFeed`)."""

    async def fetch_time(self) -> int: ...

    async def fetch_instruments(self, *, symbols: Collection[str] | None = None) -> list[Instrument]: ...

    async def fetch_candles(
        self,
        *,
        symbol: str,
        timeframe: Timeframe,
        start_ms: int,
        end_ms: int | None = None,
        limit: int | None = None,
    ) -> list[Candle]: ...

    async def fetch_funding_history(
        self, *, symbol: str, start_ms: int, end_ms: int | None = None
    ) -> list[FundingRate]: ...

    async def aclose(self) -> None: ...


# (акаунт, режим, ключ, черга акаунта лімітера процесу) → адаптер.
AccountAdapterFactory = Callable[[uuid.UUID, ExchangeMode, BybitCredentials, AccountRateLimiter], AccountAdapter]
# (режим, публічна черга хоста режиму) → публічний адаптер.
PublicAdapterFactory = Callable[[ExchangeMode, PublicRateLimiter], PublicAdapter]
# Задача одного бота (`bot_loop.run_bot`; у тестах — заглушка).
BotRunner = Callable[[BotContext], Coroutine[Any, Any, None]]


class MarkTap(Protocol):
    """Mark відкритої позиції для каналу `prices` (T6.3). Режим — акаунта, з якого прийшов кадр."""

    def __call__(self, *, mode: str, symbol: str, mark: Decimal, ts_ms: int) -> None: ...


def bybit_account_adapter(settings: Settings) -> AccountAdapterFactory:
    """`BybitAdapter` акаунта: черга акаунта, ключ режиму, `recv_window_ms`, `ws_stale_ms` з `Settings`."""

    def factory(
        account_id: uuid.UUID, mode: ExchangeMode, credentials: BybitCredentials, lane: AccountRateLimiter
    ) -> AccountAdapter:
        return BybitAdapter(
            mode=mode,
            limiter=lane,
            credentials=credentials,
            recv_window_ms=settings.recv_window_ms,
            ws_stale_ms=settings.ws_stale_s * 1_000,
        )

    return factory


def bybit_public_adapter(mode: ExchangeMode, lane: PublicRateLimiter) -> PublicAdapter:
    """Публічний `BybitAdapter` режиму без ключів."""
    return BybitAdapter(mode=mode, limiter=lane)


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1_000)


def _backoff_ms(failures: int, *, base_ms: int, cap_ms: int, jitter: float) -> int:
    """Експоненційна пауза з «рівним» jitter: від половини до повної ступені, не більше `cap_ms`."""
    step = min(cap_ms, base_ms * 2 ** max(0, min(failures - 1, 30)))
    return int(step / 2 + step / 2 * jitter)


class BotLocks:
    """`asyncio.Lock` на бота (ТЗ §6.4). Один екземпляр на процес — у `TradingRuntime`."""

    def __init__(self) -> None:
        self._locks: dict[uuid.UUID, asyncio.Lock] = {}

    def lock(self, bot_id: uuid.UUID) -> asyncio.Lock:
        """Лок бота; той самий об'єкт на кожен виклик. Створюється синхронно (без гонки двох `await`)."""
        if not isinstance(bot_id, uuid.UUID):
            raise TypeError("bot_id має бути UUID")
        found = self._locks.get(bot_id)
        if found is None:
            found = self._locks[bot_id] = asyncio.Lock()
        return found


class _StreamLink:
    """Пізнє зв'язування потоку акаунта для ES і PPM (їх збирають раніше за потік, а потік бере PPM)."""

    def __init__(self) -> None:
        self.stream: AccountStream | None = None

    def _bound(self) -> AccountStream:
        if self.stream is None:
            raise RuntimeError("потік акаунта ще не зібраний")
        return self.stream

    async def trigger(self, reason: str) -> None:
        await self._bound().trigger(reason)

    def request(self) -> None:
        self._bound().equity.request()


@dataclass(eq=False)
class AccountRuntime:
    """Зібраний акаунт: усе, що процес тримає на акаунт (b2 §4). Об'єкти Б1 — ті самі, що в задачах."""

    account_id: uuid.UUID
    mode: ExchangeMode
    adapter: AccountAdapter
    stream: AccountStream
    monitor: RiskMonitor
    emergency: EmergencyStop
    protection: ProtectionManager
    gate: RiskGate
    startup: StartupReconcile
    periodic: PeriodicReconcile
    # Виконавець time-stop акаунта (T5.3 2/3): окрема задача під наглядом, будять свічки ботів і крок 7а звірки.
    time_stop: TimeStopExecutor
    # Поточні задачі акаунта (`stream`, `reconcile`, `time_stop`): після перезапуску — новий об'єкт задачі.
    tasks: dict[str, asyncio.Task[None]] = field(default_factory=dict)
    # Задачі ботів акаунта (b2 §5): бот → задача циклу.
    bots: dict[uuid.UUID, asyncio.Task[None]] = field(default_factory=dict)
    # Боти, чия задача в цьому процесі вмерла (b2 §4: перезапуску немає). Поки бот активний у БД (`ERROR` не записано
    # або прохід пошуку прочитав статус до смерті), нова задача йому не запускається, а запис `ERROR` повторюється.
    # Бот зник з активних (`ERROR`, `STOPPED`) — запис знімається: новий старт людиною знову дасть задачу.
    dead_bots: set[uuid.UUID] = field(default_factory=set)
    # Нагляд за `tasks` (цикл перезапуску) і перезапуски Emergency Stop / воркерів PPM, що чекають backoff.
    supervisors: dict[str, asyncio.Task[None]] = field(default_factory=dict)
    restarts: dict[str, asyncio.Task[None]] = field(default_factory=dict)
    # Серія смертей задачі: кількість і монотонний час останнього (пере)запуску.
    deaths: dict[str, int] = field(default_factory=dict)
    started_mono_ms: dict[str, int] = field(default_factory=dict)
    startup_report: StartupReport | None = None
    # Dead-man's switch (T5.7): кінець останньої спроби стартової звірки й поступ задач ботів (монотонний час).
    startup_pass_mono_ms: int | None = None
    bot_pulses: dict[uuid.UUID, BotPulse] = field(default_factory=dict)
    # Стартова звірка дійшла до кінця (крок 8): перезапуск задачі звірок іде одразу в періодичну.
    startup_settled: bool = False


class _KeyWatch:
    """Раунди перевірки ключа акаунта: стартова звірка чекає першого, а під час повтору `CHECK_FAILED` — наступного."""

    def __init__(self) -> None:
        self.rounds = 0
        self.retrying = True
        self._event = asyncio.Event()

    def finished(self, *, retrying: bool) -> None:
        self.rounds += 1
        self.retrying = retrying
        event, self._event = self._event, asyncio.Event()
        event.set()

    async def wait_round(self, after: int) -> None:
        while self.rounds <= after:
            await self._event.wait()


@dataclass(frozen=True, slots=True)
class _OwnAccount:
    account_id: uuid.UUID
    mode: ExchangeMode


@dataclass(frozen=True, slots=True)
class AccountScan:
    """Акаунти БД очима цього комп'ютера: `own` — процес збирає, `refused` — свій `HOST_ID`, але процес не збирає,
    решта з `total` — чужі; з них `foreign_non_test` — режиму поза `TEST_ACCOUNT_MODES` (Live чи невідомий,
    T5.17). Знімок на момент збирання: акаунт, доданий пізніше (API), процес бачить лише після перезапуску."""

    own: tuple[_OwnAccount, ...]
    refused: tuple[RefusedAccount, ...]
    total: int
    foreign_non_test: int


def scan_accounts(rows: Sequence[ExchangeAccount], host_id: str) -> AccountScan:
    """Розібрати рядки `exchange_accounts` (b2 §4, T5.16). Чужий `HOST_ID` — info: акаунт, свідомо перенесений на інший
    комп'ютер, не шумить на кожному старті; лічильник не тестових чужих (T5.17) рахується тут, рішення про сповіщення —
    у `TradingRuntime`. Свій, але не зібраний — CRITICAL: захисту з цього процесу в нього немає."""
    own: list[_OwnAccount] = []
    refused: list[RefusedAccount] = []
    foreign_non_test = 0
    for row in rows:
        if row.allowed_host_id != host_id:
            if row.mode not in TEST_ACCOUNT_MODES:
                foreign_non_test += 1
            _LOG.info(
                "account_skipped_foreign_host",
                account_id=str(row.id),
                allowed_host_id=row.allowed_host_id,
                host_id=host_id,
            )
            continue
        try:
            mode = ExchangeMode(row.mode)
        except ValueError:
            _LOG.critical(
                "account_skipped_unknown_mode",
                account_id=str(row.id),
                mode=row.mode,
                hint="режим акаунта невідомий цій версії коду: акаунт не збирається, захисту з цього процесу немає",
            )
            refused.append(RefusedAccount(row.id, "unknown_mode"))
            continue
        if row.env_key_set != expected_key_set(mode):
            _LOG.critical(
                "account_skipped_key_set_mismatch",
                account_id=str(row.id),
                mode=mode.value,
                env_key_set=row.env_key_set,
                expected=expected_key_set(mode),
                hint="акаунт не збирається: захисту з цього процесу немає, статуси ботів не змінюються",
            )
            refused.append(RefusedAccount(row.id, "key_set_mismatch"))
            continue
        own.append(_OwnAccount(account_id=row.id, mode=mode))
    return AccountScan(own=tuple(own), refused=tuple(refused), total=len(rows), foreign_non_test=foreign_non_test)


class TradingRuntime:
    """Торговий процес поверх API: акаунти цього `HOST_ID`. Див. docstring модуля."""

    def __init__(
        self,
        settings: Settings,
        *,
        sessions: async_sessionmaker[AsyncSession],
        limiter: RateLimiter,
        instance_lock: ProcessLock,
        process_started_at_ms: int,
        key_sources: SourceFactory | None = None,
        adapter_factory: AccountAdapterFactory | None = None,
        public_factory: PublicAdapterFactory | None = None,
        bot_runner: BotRunner | None = None,
        sleep: SleepMs | None = None,
        jitter: Jitter | None = None,
        on_mark: MarkTap | None = None,
    ) -> None:
        if settings.host_id is None:
            raise ValueError("HOST_ID не задано: торговий процес не збирається (ТЗ §6.4)")
        if type(process_started_at_ms) is not int or process_started_at_ms < 0:
            raise ValueError("process_started_at_ms має бути int мс ≥ 0")
        self._settings = settings
        self._host_id: str = settings.host_id
        self._sessions = sessions
        self._limiter = limiter
        self._instance_lock = instance_lock
        self._process_started_at_ms = process_started_at_ms
        self._key_sources = key_sources if key_sources is not None else bybit_source_factory(limiter, settings)
        self._adapter_factory = adapter_factory if adapter_factory is not None else bybit_account_adapter(settings)
        self._public_factory = public_factory if public_factory is not None else bybit_public_adapter
        self._bot_runner = bot_runner if bot_runner is not None else run_bot
        self._submission = SubmissionPolicy.from_settings(settings)
        self._sleep = sleep if sleep is not None else _sleep_ms
        self._jitter = jitter if jitter is not None else random.random
        self._on_mark = on_mark
        self._accounts: dict[uuid.UUID, AccountRuntime] = {}
        self._own: dict[uuid.UUID, _OwnAccount] = {}
        self._scan = AccountScan(own=(), refused=(), total=0, foreign_non_test=0)
        self._keys: dict[uuid.UUID, _KeyWatch] = {}
        self._public: dict[ExchangeMode, PublicAdapter] = {}
        self._process_tasks: dict[str, asyncio.Task[None]] = {}
        # Правила хоча б одного режиму mainnet уже читали (вдало чи ні): можна качати свічки.
        self._market_rules_tried = asyncio.Event()
        self._triggers: set[asyncio.Task[None]] = set()
        self._clock: ClockGuard | None = None
        self._bot_locks = BotLocks()
        self._started = False
        self._stopping = False
        self._assembled = asyncio.Event()

    # --- реєстр ---

    @property
    def accounts(self) -> Mapping[uuid.UUID, AccountRuntime]:
        """Зібрані акаунти (реєстр «акаунт → адаптер» і супервізори Б1)."""
        return MappingProxyType(self._accounts)

    @property
    def assembled(self) -> frozenset[uuid.UUID]:
        """Акаунти, які процес зібрав (`bot_control.start_bot(assembled=)`)."""
        return frozenset(self._accounts)

    @property
    def bot_locks(self) -> BotLocks:
        return self._bot_locks

    @property
    def clock_guard(self) -> ClockGuard | None:
        return self._clock

    @property
    def process_started_at_ms(self) -> int:
        return self._process_started_at_ms

    def adapter(self, account_id: uuid.UUID) -> AccountAdapter:
        """Адаптер зібраного акаунта. Не зібраний — `KeyError` (адаптера іншого акаунта чи режиму не підставляємо)."""
        return self._accounts[account_id].adapter

    @property
    def ready(self) -> bool:
        """Збирання закінчено, і процес не зупиняється (та сама умова, що в `liveness_problems`)."""
        return self._assembled.is_set() and not self._stopping

    def clock_block_reasons(self, account_id: uuid.UUID) -> tuple[str, ...] | None:
        """Причини блоку входів годинником в області акаунта, як у `RiskGate`; `None` — `ClockGuard` ще немає."""
        if self._clock is None:
            return None
        return tuple(str(reason) for reason in self._clock.state(str(account_id)).block_reasons)

    def protection_degraded(self, account_id: uuid.UUID) -> bool:
        """«Захист погіршений» зібраного акаунта (стан PPM, який читає `RiskGate`). Не зібраний — `KeyError`."""
        return self._accounts[account_id].protection.degraded(account_id)

    def reconcile_confirmed(self, account_id: uuid.UUID) -> bool:
        """Покоління звірки зібраного акаунта підтверджене цим процесом. Не зібраний — `KeyError`."""
        return self._accounts[account_id].stream.entries_confirmed

    def emergency_waker(self, account_id: uuid.UUID) -> EmergencyWaker | None:
        """Задача Emergency Stop зібраного акаунта; не зібраний — `None` (API пише запуск і будить, коли задача є)."""
        runtime = self._accounts.get(account_id)
        return None if runtime is None else runtime.emergency

    async def place_manual_test(
        self,
        *,
        account_id: uuid.UUID,
        bot_id: uuid.UUID,
        side: PositionSide,
        sl_pct: Decimal,
        confirm_audit_id: int,
    ) -> ManualOrderResult:
        """Ручний тестовий вхід зібраного акаунта (gate і адаптер саме його). Не зібраний — `KeyError`."""
        runtime = self._accounts[account_id]
        return await place_manual_test_order(
            self._sessions,
            runtime.gate,
            runtime.adapter,
            reconcile=runtime.stream.trigger,
            host_id=self._host_id,
            policy=SubmissionPolicy.from_settings(self._settings),
            sleeper=self._sleep,
            bot_id=bot_id,
            side=side,
            sl_pct=sl_pct,
            confirm_audit_id=confirm_audit_id,
        )

    async def close_position(
        self, *, account_id: uuid.UUID, position_id: uuid.UUID, confirm_audit_id: int
    ) -> ManualOrderResult:
        """Закриття позиції адаптером зібраного акаунта. Не зібраний — `KeyError`."""
        runtime = self._accounts[account_id]
        return await close_manual_position(
            self._sessions,
            runtime.adapter,
            reconcile=runtime.stream.trigger,
            host_id=self._host_id,
            policy=SubmissionPolicy.from_settings(self._settings),
            sleeper=self._sleep,
            position_id=position_id,
            confirm_audit_id=confirm_audit_id,
        )

    def liveness_problems(self) -> tuple[str, ...]:
        """Чому торговий цикл не вважається живим (dead-man's switch, T5.7); порожньо — живий. Правила —
        `app/trading/liveness.py`. Мертвий бот (`ERROR`) задачі не має й не враховується: про нього є CRITICAL."""
        return liveness_problems(
            now_mono_ms=monotonic_ms(),
            assembled=self.ready,
            own_accounts=tuple(self._own),
            accounts=[_account_pulse(runtime) for runtime in self._accounts.values()],
            any_accounts=self._scan.total > 0,
            refused_accounts=self._scan.refused,
            down_process_tasks=[
                loop
                for loop in _PROCESS_LOOPS
                if any(task.done() for name, task in self._process_tasks.items() if name.partition(":")[0] == loop)
            ],
        )

    async def request_reconcile(self, account_id: uuid.UUID, reason: str) -> None:
        """Тригер звірки зібраного акаунта за запитом людини (API, T6.1): `AccountStream.trigger`. Не зібраний —
        `KeyError` (чужого акаунта, акаунта без пройденої перевірки ключа чи якого немає не чіпаємо)."""
        await self._accounts[account_id].stream.trigger(reason)

    async def wait_assembled(self) -> None:
        """Дочекатися кінця збирання (кроки 1–7 запущені; звірки й перевірка ключів ідуть далі задачами)."""
        await self._assembled.wait()

    # --- життєвий цикл ---

    async def run(self) -> None:
        """Зібрати акаунти й тримати їхні задачі до скасування. Збій збирання — виняток назовні (процес зупиняється)."""
        if self._started:
            raise RuntimeError("TradingRuntime.run() уже викликали: один runtime на процес")
        self._started = True
        try:
            await self._assemble()
            self._assembled.set()
            await asyncio.Event().wait()
        finally:
            self._stopping = True
            await self._shutdown()

    async def _assemble(self) -> None:
        scan = await self._scan_accounts()
        self._scan = scan
        own = list(scan.own)
        # Релізний комп'ютер — той, де задано `HEARTBEAT_URL` (ТЗ §6.4, рішення 0062).
        release_host = self._settings.heartbeat_url is not None
        if scan.total and not own and not scan.refused:
            # T5.16 (б): помилка `HOST_ID` або БД з іншого комп'ютера; причина liveness `no_own_accounts` — завжди.
            # T5.17 (рішення 0062): зведене сповіщення — на релізному комп'ютері (`HEARTBEAT_URL`; там і CRITICAL від
            # heartbeat через 5 хв тиші) або коли серед чужих є не тестовий акаунт; на машині розробки — лише лог.
            log = _LOG.warning if release_host or scan.foreign_non_test else _LOG.info
            log(
                "no_own_accounts",
                host_id=self._host_id,
                accounts=scan.total,
                non_test_accounts=scan.foreign_non_test,
                release_host=release_host,
                hint="у БД є акаунти, але жоден не прив'язаний до HOST_ID цього комп'ютера: позиції звідси ніхто не "
                "захищає — перевірте HOST_ID у .env і чи БД не з іншого комп'ютера",
            )
        if not release_host:
            # T5.17 (рішення власника 2026-12-15): Live без dead-man's switch — вимкнення ПК чи зависання процесу ніхто
            # не помітить. Попередження на кожному старті; торгівлю не блокує (pre-live чекліст — T8.1).
            for account in own:
                if account.mode.value not in TEST_ACCOUNT_MODES:
                    _LOG.warning(
                        "live_account_without_heartbeat",
                        account_id=str(account.account_id),
                        mode=account.mode.value,
                        hint="Live-акаунт цього комп'ютера без HEARTBEAT_URL: якщо ПК вимкнеться чи процес зависне, "
                        "тривоги не буде — задайте HEARTBEAT_URL у .env (getting-started, «Dead-man's switch») або "
                        "торгуйте цим акаунтом лише на релізному комп'ютері",
                    )
        # Крок 1: до потоку, звірок і до кінця перевірки ключів — і для акаунта без ключа.
        for account in own:
            await self._mark_process_start(account.account_id)
        self._own = {account.account_id: account for account in own}
        self._keys = {account.account_id: _KeyWatch() for account in own}
        for account in own:
            self._spawn_process_task(
                f"key_check:{account.account_id}", self._key_check(account.account_id), finite=True
            )
        if own:
            # Задача на режим: запит до хоста під IP-баном не падає, а чекає щонайменше 10 хв, і Testnet не має тримати
            # правил, свічок і входів Live (ТЗ §8.1). Смерть однієї — CRITICAL з її режимом, решта працює.
            for mode in sorted({account.mode for account in own}):
                # Крок 11: після кроку 1 (інакше `PAUSED` з єдиною причиною інструмента став би `RUNNING` повз звірку).
                self._spawn_process_task(f"instruments:{mode.value}", self._instruments(mode), finite=False)
                # Окремо від добового оновлення: воно чекає тік, а вхід символу тим часом заблоковано (T3.14).
                self._spawn_process_task(
                    f"instrument_rejections:{mode.value}", self._instrument_rejections(mode), finite=False
                )
            # b2 §5 крок 5: свічки й funding mainnet — після першого читання правил.
            self._spawn_process_task("market_data", self._market_data(), finite=False)
        for account in own:
            credentials, reason = credentials_for(self._settings, account.mode)
            if credentials is None:
                _LOG.critical(
                    "account_key_not_configured",
                    account_id=str(account.account_id),
                    mode=account.mode.value,
                    reason=reason,
                    hint="ключа режиму немає в .env: боти акаунта лишаються STARTING, позицію звідси не закрити",
                )
                continue
            await self._assemble_account(account, credentials)
        streams = [runtime.stream for runtime in self._accounts.values()]
        if streams:
            # Крок 7: один контроль годинника на процес, з тригерами звірки всіх потоків.
            self._spawn_process_task(
                "guard_clock", guard_clock(self._clock_guard(), streams, sleep=self._sleep), finite=False
            )
        for runtime in self._accounts.values():
            self._spawn_supervised(runtime, "reconcile", functools.partial(self._reconcile_account, runtime))
            # Крок 13: задачі ботів акаунта (b2 §5).
            self._spawn_supervised(runtime, "bots", functools.partial(self._bots, runtime))
        _LOG.info(
            "trading_runtime_assembled",
            host_id=self._host_id,
            own_accounts=[str(account.account_id) for account in own],
            assembled=[str(account_id) for account_id in self._accounts],
        )

    async def _scan_accounts(self) -> AccountScan:
        async with self._sessions() as session:
            rows = list((await session.execute(select(ExchangeAccount).order_by(ExchangeAccount.name))).scalars())
        return scan_accounts(rows, self._host_id)

    async def _mark_process_start(self, account_id: uuid.UUID) -> None:
        async with self._sessions() as session, session.begin():
            changes = await mark_process_start(session, account_id)
        for change in changes:
            _LOG.warning(
                "bot_status_changed",
                bot_id=str(change.bot_id),
                account_id=str(change.account_id),
                symbol=change.symbol,
                status_before=change.status_before,
                status=change.status_after,
                pause_reasons=list(change.reasons_after),
                reason="process_start",
            )

    async def _assemble_account(self, account: _OwnAccount, credentials: BybitCredentials) -> None:
        """Кроки 2–6 одного акаунта. Збій побудови — CRITICAL, акаунт не зібраний (інші акаунти від цього не
        залежать). Акаунт стає в реєстр до запуску задач: скасування посеред збирання зупинить і їх."""
        account_id = account.account_id
        adapter: AccountAdapter | None = None
        try:
            lane = self._limiter.for_account(account_id, host=PRIVATE_HOSTS[account.mode])
            adapter = self._adapter_factory(account_id, account.mode, credentials, lane)
            runtime = self._build(account, adapter)
        except Exception as exc:  # noqa: BLE001 — ізоляція акаунтів: решта збирається далі
            _LOG.critical(
                "account_assembly_failed",
                account_id=str(account_id),
                mode=account.mode.value,
                error_type=type(exc).__name__,
                hint="акаунт не зібраний: боти лишаються STARTING, захисту з цього процесу немає",
            )
            if adapter is not None:
                await self._close_adapter(account_id, adapter)
            return
        self._accounts[account_id] = runtime
        # Крок 4: Emergency Stop — одразу, не чекаючи WS (протокол іде через REST).
        runtime.emergency.start()
        # Кроки 5–6: потік, потім PPM — до стартової звірки (вона кличе `check_symbol`).
        self._spawn_supervised(runtime, "stream", runtime.stream.run)
        # Виконавець time-stop (b2 §6): не чекає звірки — йому досить адаптера, що підписує запити (рішення 0043).
        self._spawn_supervised(runtime, "time_stop", runtime.time_stop.run)
        try:
            await runtime.protection.start()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — PPM-події йдуть далі; символи перевірить стартова звірка (крок 6)
            _LOG.critical("protection_start_failed", account_id=str(account_id), error_type=type(exc).__name__)
            runtime.stream.block_entries("protection_start_failed")

    def _mark_observer(self, mode: ExchangeMode) -> MarkObserver | None:
        """Замикає режим акаунта: потік знає символ і mark, не режим."""
        tap = self._on_mark
        if tap is None:
            return None
        mode_name = mode.value

        def observe(symbol: str, mark: Decimal, ts_ms: int) -> None:
            tap(mode=mode_name, symbol=symbol, mark=mark, ts_ms=ts_ms)

        return observe

    def _build(self, account: _OwnAccount, adapter: AccountAdapter) -> AccountRuntime:
        settings = self._settings
        account_id = account.account_id
        link = _StreamLink()
        submission = SubmissionPolicy.from_settings(settings)
        emergency = EmergencyStop(
            self._sessions,
            adapter,
            account_id=account_id,
            host_id=self._host_id,
            policy=EmergencyPolicy.from_settings(settings),
            submission_policy=submission,
            sleeper=self._sleep,
            reconcile=link.trigger,
            on_task_died=functools.partial(self._emergency_died, account_id),
        )
        monitor = RiskMonitor(self._sessions, account_id=account_id, emergency=emergency)
        protection = ProtectionManager(
            sessions=self._sessions,
            adapter=adapter,
            account_id=account_id,
            policy=ProtectionPolicy.from_settings(settings),
            submission_policy=submission,
            host_id=self._host_id,
            sleeper=self._sleep,
            equity=link,
            reconcile=link.trigger,
            emergency=emergency,
            on_worker_died=functools.partial(self._protection_worker_died, account_id),
        )
        clock = self._clock_guard()
        stream = AccountStream(
            self._sessions,
            adapter,
            account_id=account_id,
            clock=clock,
            risk_monitor=monitor,
            protection=protection,
            sleep=self._sleep,
            jitter=self._jitter,
            on_mark=self._mark_observer(account.mode),
        )
        link.stream = stream
        gate = RiskGate(
            sessions=self._sessions,
            adapter=adapter,
            account_id=account_id,
            stream=stream,
            clock=clock,
            instance_lock=self._instance_lock,
            protection=protection,
            host_id=self._host_id,
            max_reconcile_age_s=settings.max_reconcile_age_s,
            equity_snapshot_max_age_s=settings.equity_snapshot_max_age_s,
        )
        time_stop = TimeStopExecutor(
            self._sessions,
            adapter,
            account_id=account_id,
            host_id=self._host_id,
            policy=submission,
            sleeper=self._sleep,
            reconcile=link.trigger,
            process_started_at_ms=self._process_started_at_ms,
        )
        startup = StartupReconcile(
            self._sessions,
            adapter,
            account_id=account_id,
            settings=settings,
            account_check=adapter,
            clock=clock,
            stream=stream,
            process_started_at_ms=self._process_started_at_ms,
            protection=protection,
            sleeper=self._sleep,
            time_stop=time_stop,
        )
        periodic = PeriodicReconcile(
            self._sessions,
            adapter,
            account_id=account_id,
            settings=settings,
            account_check=adapter,
            clock=clock,
            stream=stream,
            process_started_at_ms=self._process_started_at_ms,
            protection=protection,
            sleeper=self._sleep,
            emergency=emergency,
            time_stop=time_stop,
        )
        return AccountRuntime(
            account_id=account_id,
            mode=account.mode,
            adapter=adapter,
            stream=stream,
            monitor=monitor,
            emergency=emergency,
            protection=protection,
            gate=gate,
            startup=startup,
            periodic=periodic,
            time_stop=time_stop,
        )

    def _clock_guard(self) -> ClockGuard:
        if self._clock is None:
            self._clock = ClockGuard(self._public_adapter(_CLOCK_MODE))
        return self._clock

    def _public_adapter(self, mode: ExchangeMode) -> PublicAdapter:
        found = self._public.get(mode)
        if found is None:
            found = self._public[mode] = self._public_factory(mode, self._limiter.for_public(PUBLIC_HOSTS[mode]))
        return found

    # --- задачі ---

    def _spawn_process_task(self, name: str, coro: Awaitable[None], *, finite: bool) -> None:
        task = asyncio.ensure_future(coro)
        task.set_name(f"runtime-{name}")
        self._process_tasks[name] = task
        task.add_done_callback(lambda done: self._task_done(done, name=name, runtime=None, finite=finite))

    def _spawn_supervised(
        self, runtime: AccountRuntime, name: str, factory: Callable[[], Coroutine[Any, Any, None]]
    ) -> None:
        """Задача акаунта під наглядом (`_supervise`). Смерть самого нагляду (дефект) — незнімний блок входів."""
        supervisor = asyncio.ensure_future(self._supervise(runtime, name, factory))
        supervisor.set_name(f"runtime-supervisor-{name}-{runtime.account_id}")
        runtime.supervisors[name] = supervisor

        def done(finished: asyncio.Task[None]) -> None:
            if self._stopping:
                return  # зупинка процесу — не смерть нагляду
            self._task_done(finished, name=f"supervisor:{name}", runtime=runtime, finite=False)

        supervisor.add_done_callback(done)

    async def _supervise(
        self, runtime: AccountRuntime, name: str, factory: Callable[[], Coroutine[Any, Any, None]]
    ) -> None:
        """Тримати задачу акаунта живою до зупинки процесу (b2 §4 «Ізоляція»). Задача нескінченна, тож будь-яке її
        завершення не під час зупинки (виняток, скасування ззовні) — смерть: CRITICAL `runtime_task_died`, знімний
        блок входів акаунта (`hold_entries`) і тригер звірки (боти → `RECONCILING`), перезапуск з backoff. Блок
        знімається одразу після перезапуску, але зняття — новий тригер: входи відкриває лише звірка, підтверджена
        після нього (`AccountStream.release_entries`). Скасування самого нагляду (зупинка) скасовує й задачу."""
        hold: str | None = None
        while True:
            runtime.started_mono_ms[name] = monotonic_ms()
            task = asyncio.ensure_future(factory())
            task.set_name(f"runtime-{name}-{runtime.account_id}")
            runtime.tasks[name] = task
            # Блок — синхронно в момент смерті, до пробудження нагляду (b2 §4).
            task.add_done_callback(functools.partial(self._hold_on_death, runtime, name))
            if hold is not None:
                _LOG.warning("runtime_task_restarted", task=name, account_id=str(runtime.account_id))
                await runtime.stream.release_entries(hold)
            try:
                await asyncio.wait([task])
            except asyncio.CancelledError:
                task.cancel()
                await asyncio.wait([task])
                raise
            if self._stopping:
                return
            hold = f"task_died:{name}"
            await self._died(runtime, name, task, hold=hold)
            if self._stopping:
                return  # пауза скінчилась уже під час зупинки: не перезапускати й статуси не писати

    def _hold_on_death(self, runtime: AccountRuntime, name: str, task: asyncio.Task[None]) -> None:
        if not self._stopping:
            runtime.stream.hold_entries(f"task_died:{name}")

    async def _died(
        self,
        runtime: AccountRuntime,
        name: str,
        task: asyncio.Task[None] | None,
        *,
        hold: str,
        repeat: bool = False,
    ) -> None:
        """Смерть задачі акаунта: CRITICAL, знімний блок входів, тригер звірки, пауза перед перезапуском. `repeat` —
        задача знову померла, поки перезапуск чекав паузи: серія росте незалежно від часу з останнього старту.
        `error_type` задач Emergency Stop і PPM — у їхніх власних подіях (`emergency_stop_task_died`,
        `protection_worker_died`)."""
        error = None if task is None or task.cancelled() else task.exception()
        runtime.stream.hold_entries(hold)
        _LOG.critical(
            "runtime_task_died",
            task=name,
            account_id=str(runtime.account_id),
            cancelled=task is not None and task.cancelled(),
            error_type=None if error is None else type(error).__name__,
            hint="входи акаунта заблоковано до перезапуску задачі й нової підтвердженої звірки; захист працює",
        )
        # Серія — синхронно, до першого `await`: повторна смерть посеред тригера бачить уже збільшений лічильник.
        lived_ms = monotonic_ms() - runtime.started_mono_ms.get(name, monotonic_ms())
        deaths = 1 if lived_ms >= TASK_HEALTHY_MS and not repeat else runtime.deaths.get(name, 0) + 1
        runtime.deaths[name] = deaths
        await runtime.stream.trigger(hold)
        delay = _backoff_ms(deaths, base_ms=TASK_RESTART_BASE_MS, cap_ms=TASK_RESTART_CAP_MS, jitter=self._jitter())
        _LOG.warning(
            "runtime_task_restart_scheduled",
            task=name,
            account_id=str(runtime.account_id),
            deaths=deaths,
            delay_ms=delay,
        )
        await self._sleep(delay)

    def _emergency_died(self, account_id: uuid.UUID) -> None:
        """Хук `EmergencyStop(on_task_died=)`: мертва задача не має права мовчки лишити входи відкритими (`HALTED`
        будив би мертву задачу). Блок — синхронно, перезапуск `start()` — після backoff."""
        self._component_died(account_id, "emergency", lambda runtime: runtime.emergency.start())

    def _protection_worker_died(self, account_id: uuid.UUID, symbol: str) -> None:
        """Хук `ProtectionManager(on_worker_died=)`. PPM сам ставить повторну перевірку символу (`_retry`); нагляд
        блокує входи акаунта і після backoff ще раз будить чергу символу (новий воркер)."""
        self._component_died(
            account_id,
            f"protection:{symbol}",
            lambda runtime: runtime.protection.check_symbol(symbol, reason="worker_restarted"),
        )

    def _component_died(self, account_id: uuid.UUID, name: str, restart: Callable[[AccountRuntime], None]) -> None:
        """Смерть задачі, яку компонент Б1 тримає сам (Emergency Stop, воркер PPM). Синхронно: блок входів до
        будь-якого `await`. Повторна смерть, поки перезапуск чекає, — новий перезапуск із довшою паузою (старий
        скасовано, блок не знято)."""
        if self._stopping:
            return
        runtime = self._accounts.get(account_id)
        if runtime is None:
            _LOG.critical("runtime_task_died_unknown_account", task=name, account_id=str(account_id))
            return
        hold = f"task_died:{name}"
        runtime.stream.hold_entries(hold)
        pending = runtime.restarts.pop(name, None)
        if pending is not None:
            pending.cancel()
        task = asyncio.ensure_future(
            self._restart_component(runtime, name, restart, hold=hold, repeat=pending is not None)
        )
        task.set_name(f"runtime-restart-{name}-{account_id}")
        runtime.restarts[name] = task

        def done(finished: asyncio.Task[None]) -> None:
            if runtime.restarts.get(name) is finished:
                del runtime.restarts[name]
            if finished.cancelled():
                return  # повторна смерть замінила перезапуск або процес зупиняється
            self._task_done(finished, name=f"restart:{name}", runtime=runtime, finite=True)

        task.add_done_callback(done)

    async def _restart_component(
        self,
        runtime: AccountRuntime,
        name: str,
        restart: Callable[[AccountRuntime], None],
        *,
        hold: str,
        repeat: bool,
    ) -> None:
        """Пауза й перезапуск компонента. Збій самого перезапуску (дефект) — `_task_done`: незнімний блок входів."""
        await self._died(runtime, name, None, hold=hold, repeat=repeat)
        if self._stopping:
            return
        runtime.started_mono_ms[name] = monotonic_ms()
        restart(runtime)
        _LOG.warning("runtime_task_restarted", task=name, account_id=str(runtime.account_id))
        await runtime.stream.release_entries(hold)

    def _task_done(self, task: asyncio.Task[None], *, name: str, runtime: AccountRuntime | None, finite: bool) -> None:
        """Смерть задачі процесу (`guard_clock`, перевірка ключа, правила, дані ринку) або самого нагляду акаунта
        (дефект): CRITICAL; для акаунта — незнімний блок входів до рестарту процесу і тригер звірки."""
        if self._stopping and task.cancelled():
            return
        error = None if task.cancelled() else task.exception()
        if finite and error is None and not task.cancelled():
            return
        _LOG.critical(
            "runtime_task_died",
            task=name,
            account_id=None if runtime is None else str(runtime.account_id),
            cancelled=task.cancelled(),
            error_type=None if error is None else type(error).__name__,
            hint="ця частина процесу не працює до його рестарту; інші задачі працюють"
            if runtime is None
            else "входи акаунта заблоковано до рестарту процесу; захист інших задач працює",
        )
        if runtime is not None:
            reason = f"task_died:{name}"
            runtime.stream.block_entries(reason)
            if self._stopping:
                return  # процес зупиняється: статуси не пишемо (наступний старт — з кроку 1)
            # Боти акаунта в БД → `RECONCILING`: статус відповідає блоку входів (як у `guard_clock`).
            trigger = asyncio.ensure_future(runtime.stream.trigger(reason))
            self._triggers.add(trigger)
            trigger.add_done_callback(self._triggers.discard)

    async def _key_check(self, account_id: uuid.UUID) -> None:
        """Перевірка ключа одного акаунта (своя задача: пауза черги одного акаунта не затримує інші, b2 §4
        «Ізоляція»). `CHECK_FAILED` і збій раунду — повтор з backoff, доки немає результату. Задача, що впала, закриває
        раунд без повтору: стартова звірка не висить, а бачить `KEY_NOT_CHECKED` (входів немає) і повторюється."""
        done = False
        try:
            await self._key_check_rounds(account_id)
            done = True
        finally:
            if not done:
                self._keys[account_id].finished(retrying=False)

    async def _key_check_rounds(self, account_id: uuid.UUID) -> None:
        failures = 0
        while True:
            statuses = None
            try:
                statuses = await run_startup_key_checks(
                    self._sessions, self._settings, source_factory=self._key_sources, account_ids=(account_id,)
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — fail-closed: без результату допуску немає; повтор
                self._raise_if_stopping(exc)
                _LOG.critical("startup_key_check_failed", account_id=str(account_id), error_type=type(exc).__name__)
            retrying = statuses is None or any(
                status.key_check_result == KeyCheckResult.CHECK_FAILED for status in statuses
            )
            if retrying and self._stopping:
                # Збій закриття адаптера підмінив скасування ще всередині перевірки й став `CHECK_FAILED`: без повтору.
                raise asyncio.CancelledError
            self._keys[account_id].finished(retrying=retrying)
            if statuses is not None:
                _LOG.info(
                    "startup_key_check_done",
                    account_id=str(account_id),
                    blocked=[status.block.value for status in statuses if status.block is not None],
                    retrying=retrying,
                )
            if not retrying:
                return
            failures += 1
            delay = _backoff_ms(
                failures, base_ms=KEY_CHECK_RETRY_BASE_MS, cap_ms=KEY_CHECK_RETRY_CAP_MS, jitter=self._jitter()
            )
            _LOG.warning("key_check_retry_scheduled", account_id=str(account_id), delay_ms=delay)
            await self._sleep(delay)

    async def _reconcile_account(self, runtime: AccountRuntime) -> None:
        """Крок 8 (стартова звірка з повтором), потім крок 9 (періодична до зупинки). Перезапуск після смерті задачі:
        стартова не дійшла до кінця — з неї ж, інакше одразу періодична."""
        if not runtime.startup_settled:
            await self._startup_reconcile(runtime)
            runtime.startup_settled = True
        await runtime.periodic.run()

    async def _startup_reconcile(self, runtime: AccountRuntime) -> None:
        """Крок 8: стартова звірка з повтором, доки не дійде до кінця (`_startup_settled`)."""
        account_id = runtime.account_id
        keys = self._keys[account_id]
        await keys.wait_round(0)
        failures = 0
        failing_since: int | None = None
        escalated = False
        while True:
            report = await runtime.startup.run()
            runtime.startup_report = report
            runtime.startup_pass_mono_ms = monotonic_ms()
            if _startup_settled(report):
                break
            # Серія невдач довше `reconcile_escalation_s` — CRITICAL раз на серію (ТЗ §11.2 п. 5): боти стоять у
            # `STARTING`, періодична ще не стартувала.
            failing_since = monotonic_ms() if failing_since is None else failing_since
            if not escalated and monotonic_ms() - failing_since >= self._settings.reconcile_escalation_s * 1_000:
                escalated = True
                _LOG.critical(
                    "startup_reconcile_escalated",
                    account_id=str(account_id),
                    blocked=None if report.blocked is None else report.blocked.value,
                    failure=None if report.failure is None else report.failure.value,
                    failing_ms=monotonic_ms() - failing_since,
                    hint="стартова звірка не проходить: боти лишаються STARTING, входів немає, захист працює",
                )
            if report.blocked is StartupBlock.TRADING_BLOCKED and keys.retrying:
                # Ключ ще перевіряється повторно: наступна спроба — після наступного раунду перевірки (без backoff).
                await keys.wait_round(keys.rounds)
                continue
            failures += 1
            delay = _backoff_ms(
                failures, base_ms=RECONCILE_RETRY_BASE_MS, cap_ms=RECONCILE_RETRY_CAP_MS, jitter=self._jitter()
            )
            _LOG.warning(
                "startup_reconcile_retry_scheduled",
                account_id=str(account_id),
                blocked=None if report.blocked is None else report.blocked.value,
                failure=None if report.failure is None else report.failure.value,
                delay_ms=delay,
            )
            await self._sleep(delay)
        _LOG.info(
            "startup_reconcile_settled",
            account_id=str(account_id),
            confirmed=report.confirmed,
            blocked=None if report.blocked is None else report.blocked.value,
            failure=None if report.failure is None else report.failure.value,
            anomalies=[anomaly.value for anomaly in report.anomalies],
        )

    async def _bots(self, runtime: AccountRuntime) -> None:
        """Крок 13: активні боти акаунта без живої задачі — запустити задачу; бот, чия задача вмерла в цьому процесі, —
        не запускати, а повторити запис `ERROR` (`dead_bots`). Збій проходу — error і наступний."""
        while True:
            try:
                bot_ids = await self._active_bots(runtime.account_id)
                runtime.dead_bots &= set(bot_ids)
                for bot_id in bot_ids:
                    if bot_id in runtime.dead_bots:
                        self._schedule_mark_error(bot_id)
                        continue
                    current = runtime.bots.get(bot_id)
                    if current is None or current.done():
                        self._spawn_bot(runtime, bot_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — пошук повторить наступний прохід; захист від нього не залежить
                self._raise_if_stopping(exc)
                _LOG.error("bot_scan_failed", account_id=str(runtime.account_id), error_type=type(exc).__name__)
            await self._sleep(BOT_SCAN_MS)

    async def _active_bots(self, account_id: uuid.UUID) -> list[uuid.UUID]:
        async with self._sessions() as session:
            query = select(Bot.id).where(Bot.account_id == account_id, Bot.status.in_(ACTIVE_BOT_STATUSES))
            return list((await session.scalars(query.order_by(Bot.symbol))).all())

    def _spawn_bot(self, runtime: AccountRuntime, bot_id: uuid.UUID) -> None:
        """Задача циклу бота з об'єктами **цього** акаунта (адаптер, gate, потік) і публічним адаптером режиму бота
        (b2 §4 крок 2: адаптер, бот і акаунт — один режим; режим бота звіряє `run_bot`)."""
        context = BotContext(
            sessions=self._sessions,
            bot_id=bot_id,
            account_id=runtime.account_id,
            mode=runtime.mode,
            adapter=runtime.adapter,
            gate=runtime.gate,
            stream=runtime.stream,
            market=self._public_adapter(runtime.mode),
            clock=self._clock_guard(),
            instance_lock=self._instance_lock,
            bot_lock=self._bot_locks.lock(bot_id),
            host_id=self._host_id,
            policy=self._submission,
            sleeper=self._sleep,
            entry_timeout_s=self._settings.entry_timeout_s,
            time_stop=runtime.time_stop,
            progress=functools.partial(self._bot_progress, runtime, bot_id),
        )
        runtime.bot_pulses[bot_id] = BotPulse(bot_id, monotonic_ms(), None)
        task = asyncio.ensure_future(self._bot_runner(context))
        task.set_name(f"runtime-bot-{bot_id}")
        runtime.bots[bot_id] = task
        task.add_done_callback(functools.partial(self._bot_done, runtime, bot_id))
        _LOG.info("bot_task_started", bot_id=str(bot_id), account_id=str(runtime.account_id))

    def _bot_progress(self, runtime: AccountRuntime, bot_id: uuid.UUID, timeframe_ms: int) -> None:
        runtime.bot_pulses[bot_id] = BotPulse(bot_id, monotonic_ms(), timeframe_ms)

    def _bot_done(self, runtime: AccountRuntime, bot_id: uuid.UUID, task: asyncio.Task[None]) -> None:
        """Кінець задачі бота. Бот `STOPPED` — нормальне завершення. Виняток чи скасування ззовні (не зупинка процесу)
        — смерть: CRITICAL і бот `ERROR` (b2 §4 «Ізоляція»: захист акаунта працює далі, перезапуску немає)."""
        if self._stopping:
            if runtime.bots.get(bot_id) is task:
                del runtime.bots[bot_id]
            return
        error = None if task.cancelled() else task.exception()
        if error is not None or task.cancelled():
            # Синхронно, до звільнення слота: прохід пошуку, що вже прочитав `RUNNING`, другої задачі не запустить.
            runtime.dead_bots.add(bot_id)
        if runtime.bots.get(bot_id) is task:
            del runtime.bots[bot_id]
            runtime.bot_pulses.pop(bot_id, None)
        if error is None and not task.cancelled():
            _LOG.info("bot_task_finished", bot_id=str(bot_id), account_id=str(runtime.account_id))
            return
        _LOG.critical(
            "bot_task_died",
            bot_id=str(bot_id),
            account_id=str(runtime.account_id),
            cancelled=task.cancelled(),
            error_type=None if error is None else type(error).__name__,
            error=None if error is None else str(error)[:200],
            hint="бот ERROR: нових входів немає, захист і звірка акаунта працюють; вихід з ERROR — людина",
        )
        self._schedule_mark_error(bot_id)

    def _schedule_mark_error(self, bot_id: uuid.UUID) -> None:
        marker = asyncio.ensure_future(self._mark_bot_error(bot_id))
        self._triggers.add(marker)
        marker.add_done_callback(self._triggers.discard)

    async def _mark_bot_error(self, bot_id: uuid.UUID) -> None:
        try:
            async with self._sessions() as session, session.begin():
                change = await mark_error(session, bot_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — статус не записано: CRITICAL; входів однаково немає (задачі немає)
            _LOG.critical("bot_error_not_recorded", bot_id=str(bot_id), error_type=type(exc).__name__)
            return
        if change is not None:
            _LOG.warning(
                "bot_status_changed",
                bot_id=str(bot_id),
                account_id=str(change.account_id),
                symbol=change.symbol,
                status_before=change.status_before,
                status=change.status_after,
                pause_reasons=list(change.reasons_after),
                reason="bot_task_died",
            )

    def _raise_if_stopping(self, exc: Exception) -> None:
        """Зупинка застала задачу посеред роботи з БД, і прибирання без БД підмінило `CancelledError` своїм винятком:
        повернути скасування. Інакше цикл пішов би на новий прохід, а зупинка чекала б його без кінця."""
        if self._stopping:
            raise asyncio.CancelledError from exc

    async def _instruments(self, mode: ExchangeMode) -> None:
        """Правила інструментів одного режиму: крок 11 (стартовий знімок), далі кожні `MARKET_DATA_TICK_MS` —
        `refresh_if_due`. Збій — error і наступний тік: застарілі правила й так блокують входи (`entry_block`)."""
        accounts = self._mode_accounts(mode)
        try:
            await self._startup_rules(mode, accounts)
            await self._refresh_rules_if_due(mode, accounts)
        finally:
            # І після смерті задачі: свічки без нових правил кращі, ніж ряд, що мовчки перестав рости.
            if stores_candles(mode):
                self._market_rules_tried.set()
        while True:
            await self._sleep(MARKET_DATA_TICK_MS)
            await self._refresh_rules_if_due(mode, accounts)

    async def _startup_rules(self, mode: ExchangeMode, account_ids: list[uuid.UUID]) -> None:
        """Стартовий знімок правил режиму — лише символи й паузи ботів своїх акаунтів."""
        for attempt in range(1, INSTRUMENT_REFRESH_ATTEMPTS + 1):
            try:
                cache = await self._mode_cache(mode, account_ids)
                if cache is not None:
                    await cache.refresh(reason="startup")
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — далі кеш оновить `_refresh_rules_if_due`
                self._raise_if_stopping(exc)
                _LOG.error(
                    "startup_instruments_refresh_failed",
                    mode=mode.value,
                    attempt=attempt,
                    error_type=type(exc).__name__,
                )
                if attempt < INSTRUMENT_REFRESH_ATTEMPTS:
                    await self._sleep(_INSTRUMENT_RETRY_MS)

    async def _refresh_rules_if_due(self, mode: ExchangeMode, account_ids: list[uuid.UUID]) -> None:
        """Один прохід розкладу правил режиму: символи ботів, а для режимів mainnet ще й `RESEARCH_SYMBOLS`."""
        research = self._settings.research_symbols if stores_candles(mode) else ()
        try:
            cache = await self._mode_cache(mode, account_ids, extra=research)
            if cache is not None:
                await cache.refresh_if_due()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — повторить наступний тік; застарілі правила й так блокують входи
            self._raise_if_stopping(exc)
            _LOG.error("instruments_refresh_failed", mode=mode.value, error_type=type(exc).__name__)

    async def _market_data(self) -> None:
        """Свічки й funding mainnet за розкладом (b2 §5 крок 5): кожні `MARKET_DATA_TICK_MS` —
        `MarketDataSync.run_if_due`. Перший прохід — після першого читання правил режиму mainnet (до нього період до
        лістингу виглядав би діркою, доки її не закриє наступний прохід); Testnet не чекає. Збій проходу — error і
        наступний тік (повтор `MarketDataSync` після збою — його власний backoff); задача не вмирає від збою біржі
        чи БД."""
        if any(stores_candles(account.mode) for account in self._own.values()):
            await self._market_rules_tried.wait()
        sync: MarketDataSync | None = None
        synced: tuple[str, ...] = ()
        while True:
            try:
                symbols = await self._market_symbols()
                if not symbols:
                    sync, synced = None, ()
                elif symbols != synced or sync is None:
                    # Новий набір символів — новий розклад: перший прохід одразу (символу нового бота потрібні дані).
                    sync = MarketDataSync(
                        self._sessions,
                        self._public_adapter(_MARKET_MODE),
                        symbols=symbols,
                        start_ms=self._settings.backfill_start_ms,
                        interval_ms=self._settings.backfill_interval_s * 1_000,
                    )
                    synced = symbols
                result = None if sync is None else await sync.run_if_due()
                if result is not None:
                    _LOG.info(
                        "market_data_synced",
                        symbols=list(symbols),
                        candles_inserted=result.inline.candles_inserted,
                        funding_inserted=result.inline.funding_inserted,
                        job_symbols=list(result.job_symbols),
                        failed_symbols=list(result.failed_symbols),
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — дані ринку повторить наступний тік; захист від них не залежить
                self._raise_if_stopping(exc)
                _LOG.error("market_data_pass_failed", error_type=type(exc).__name__)
            await self._sleep(MARKET_DATA_TICK_MS)

    async def _instrument_rejections(self, mode: ExchangeMode) -> None:
        """Правила інструментів режиму після відмови біржі (T3.14, рішення 0081): кожні
        `INSTRUMENT_REJECTION_TICK_MS` — `InstrumentCache.refresh_after_rejection`. Після збою —
        пауза, що росте до `INSTRUMENT_REJECTION_RETRY_CAP_MS`, після знімка — `INSTRUMENT_REJECTION_MIN_INTERVAL_MS`.
        Увесь цей час входи символу закриває `entry_block`; виходів і захисту ні блок, ні цей цикл не стосуються."""
        accounts = self._mode_accounts(mode)
        failures = 0
        next_at_mono_ms = 0
        while True:
            if monotonic_ms() >= next_at_mono_ms:
                try:
                    cache = await self._mode_cache(mode, accounts)
                    refreshed = None if cache is None else await cache.refresh_after_rejection()
                    failures = 0
                    if refreshed is not None:
                        next_at_mono_ms = monotonic_ms() + INSTRUMENT_REJECTION_MIN_INTERVAL_MS
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 — повтор після паузи; входи символу лишаються закритими
                    self._raise_if_stopping(exc)
                    failures += 1
                    pause_ms = _backoff_ms(
                        failures,
                        base_ms=INSTRUMENT_REJECTION_RETRY_BASE_MS,
                        cap_ms=INSTRUMENT_REJECTION_RETRY_CAP_MS,
                        jitter=self._jitter(),
                    )
                    next_at_mono_ms = monotonic_ms() + pause_ms
                    _LOG.error(
                        "instrument_rejection_refresh_failed",
                        mode=mode.value,
                        error_type=type(exc).__name__,
                        failures=failures,
                        retry_in_ms=pause_ms,
                    )
            await self._sleep(INSTRUMENT_REJECTION_TICK_MS)

    async def _market_symbols(self) -> tuple[str, ...]:
        """Символи mainnet для `MarketDataSync`: боти Demo/Live своїх акаунтів, потім `RESEARCH_SYMBOLS`."""
        accounts = [account.account_id for account in self._own.values() if stores_candles(account.mode)]
        bots = await self._bot_symbols(accounts)
        return tuple(dict.fromkeys((*bots, *self._settings.research_symbols)))

    def _mode_accounts(self, mode: ExchangeMode) -> list[uuid.UUID]:
        return [account.account_id for account in self._own.values() if account.mode is mode]

    async def _bot_symbols(self, account_ids: list[uuid.UUID]) -> list[str]:
        async with self._sessions() as session:
            return sorted(set((await session.scalars(select(Bot.symbol).where(Bot.account_id.in_(account_ids)))).all()))

    async def _mode_cache(
        self, mode: ExchangeMode, account_ids: list[uuid.UUID], *, extra: Iterable[str] = ()
    ) -> InstrumentCache | None:
        """Кеш правил режиму для символів ботів цих акаунтів і `extra`; `None` — символів немає."""
        symbols = sorted({*await self._bot_symbols(account_ids), *extra})
        if not symbols:
            return None
        return InstrumentCache(
            self._sessions,
            self._public_adapter(mode),
            exchange=_EXCHANGE,
            mode=mode.value,
            symbols=symbols,
            account_ids=account_ids,
        )

    # --- зупинка ---

    async def _shutdown(self) -> None:
        accounts = list(self._accounts.values())
        await _cancel(task for runtime in accounts for task in list(runtime.restarts.values()))
        await _cancel(_supervisor_tasks(accounts, "reconcile"))
        await _cancel(_supervisor_tasks(accounts, "time_stop"))
        await _cancel(_supervisor_tasks(accounts, "bots"))
        await _cancel(task for runtime in accounts for task in list(runtime.bots.values()))
        await _cancel(task for name, task in self._process_tasks.items() if name != "guard_clock")
        await _cancel(task for name, task in self._process_tasks.items() if name == "guard_clock")
        await _cancel(_supervisor_tasks(accounts, "stream"))
        await _cancel(list(self._triggers))
        for runtime in accounts:
            await _quietly("protection_stop_failed", runtime.account_id, runtime.protection.stop())
            await _quietly("emergency_stop_task_stop_failed", runtime.account_id, runtime.emergency.stop())
            await self._close_adapter(runtime.account_id, runtime.adapter)
        for mode, adapter in self._public.items():
            try:
                await adapter.aclose()
            except Exception as exc:  # noqa: BLE001 — зупинка процесу не переривається
                _LOG.warning("public_adapter_close_failed", mode=mode.value, error_type=type(exc).__name__)
        _LOG.info("trading_runtime_stopped", accounts=[str(runtime.account_id) for runtime in accounts])

    async def _close_adapter(self, account_id: uuid.UUID, adapter: AccountAdapter) -> None:
        await _quietly("account_adapter_close_failed", account_id, adapter.aclose())


def _supervisor_tasks(accounts: Iterable[AccountRuntime], name: str) -> list[asyncio.Task[None]]:
    """Нагляд і поточна задача `name` кожного акаунта (зупинка: скасування нагляду скасовує й задачу)."""
    found: list[asyncio.Task[None]] = []
    for runtime in accounts:
        for tasks in (runtime.supervisors, runtime.tasks):
            task = tasks.get(name)
            if task is not None:
                found.append(task)
    return found


def _account_pulse(runtime: AccountRuntime) -> AccountPulse:
    marks = [mark for mark in (runtime.periodic.last_pass_mono_ms, runtime.startup_pass_mono_ms) if mark is not None]
    down = [name for name in _SUPERVISED_TASKS if (task := runtime.tasks.get(name)) is None or task.done()]
    # Перезапуски, що чекають: задача Emergency Stop чи воркер PPM символу зараз мертві.
    down += [name for name, task in runtime.restarts.items() if not task.done()]
    return AccountPulse(
        account_id=runtime.account_id,
        reconcile_mono_ms=max(marks, default=None),
        time_stop_mono_ms=runtime.time_stop.last_pass_mono_ms,
        down_tasks=tuple(down),
        bots=tuple(pulse for bot_id in runtime.bots if (pulse := runtime.bot_pulses.get(bot_id)) is not None),
    )


def _startup_settled(report: StartupReport) -> bool:
    """Стартову звірку більше не повторювати (b2 §4 крок 8): далі — періодична. Повтор — лише коли звірка не дійшла
    до кінця: передбачений збій, допуск, потік не підключений, конфігурація акаунта (крок 1 — до кроків 3–8:
    періодична випустила б ботів зі `STARTING` без розв'язання ордерів попереднього процесу, fills простою і
    сигналів, ТЗ §11.1)."""
    if report.failure is ReconcileFailure.UNEXPECTED:
        return True
    if report.failure is ReconcileFailure.EXPECTED:
        return False
    # Аномалії — так само, як і успіх без підтвердження покоління: кроки 3–8 пройдено, підтвердження й вихід зі
    # `STARTING` бере періодична (її крок 1 повторює конфігурацію, поки є боти `STARTING`). Повтор стартової тут не
    # допоміг би: блок входів акаунта (немає `risk_config`, задача впала) не дає підтвердити жодну звірку, а
    # періодична ще й веде крок 2а, time-stop 7а і фонові розв'язання.
    return report.blocked is None


async def _cancel(tasks: Iterable[asyncio.Task[None]]) -> None:
    """Скасувати й дочекатися. `asyncio.wait` не кидає винятків задач, а повторне скасування самого runtime
    летить далі (його не ковтаємо)."""
    pending = [task for task in tasks if not task.done()]
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.wait(pending)


async def _quietly(event: str, account_id: uuid.UUID, action: Awaitable[None]) -> None:
    try:
        await action
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — зупинка процесу не переривається
        _LOG.warning(event, account_id=str(account_id), error_type=type(exc).__name__)
