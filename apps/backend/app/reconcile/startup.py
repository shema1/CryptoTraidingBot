"""Стартова звірка акаунта (ТЗ §11.1, §11.4, §6.4; T4.4). Документ блоку — `docs/architecture/b1-trading-loop.md`,
розділ 6.3 «Старт процесу».

Одна процедура на акаунт торгового процесу, після `bot_status.mark_process_start` (боти → `STARTING`) і після
підключення приватного потоку (`AccountStream.connected_at_ms`). Кроки:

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
   - наш, але в БД ордер у `CREATED`/`REJECTED` (біржа має ордер, якого «не було») чи термінальний
     (`FILLED`/`CANCELED`/`EXPIRED`) — CRITICAL, аномалія;
   - чужий `HOST_ID` або `BOT_PREFIX_MALFORMED` → усі боти акаунта (крім `STOPPED`) `PAUSED` (`FOREIGN_HOST_ORDERS`),
     CRITICAL `foreign_host_orders`; ордер не чіпається;
   - без префікса `tb` (ручний) → не чіпається, сповіщення (`warning`); умовні TP/SL позиції біржі (без id,
     `stop_order_type`) — не сироти й не ручні;
   - статус `UNKNOWN` (ордер бота) — CRITICAL, аномалія.
4. **Невизначені ордери попереднього процесу** (`created_at_ms < process_started_at_ms`; ордери цього процесу —
   справа їхнього власника, `submission`/PPM): `CREATED`-входи → `NOT_SENT` (`submit_order` без допуску: допуск
   попереднього процесу не пережив рестарт, рішення 0036); `CREATED`-виходи не чіпаються (рішення PPM, лог `warning`);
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
6. **Позиції** (ТЗ §11.4) — після кроків 4–5. Спершу входи з fills без позиції (`positions.unlinked_entries`) отримують
   позицію (`apply_fill`, як у PPM; сирота без бота — CRITICAL, її експозиція далі невідома), потім `fetch_positions`
   (`RECONCILE`) звіряється з `OPEN`-позиціями БД:
   - на біржі немає → дозавантаження fills символу від відкриття позиції; fills закрили — `CLOSED` (спрацював SL/TP,
     вихід; розворот при порожній біржі — аномалія); ні — пауза `EXECUTIONS_LAG_MS` (журнал виконань Bybit відстає від
     угоди), ще раз; ні — **свіже** читання позиції символу (знімок міг застаріти): є — звіряти, як нижче; частина
     fills не записалась — лишити `OPEN` (аномалія); інакше — `CLOSED_EXTERNALLY` з PnL із завантажених fills
     (`positions.close_externally`; fill виходу, записаний потоком щойно, закриває позицію fills), CRITICAL; після
     закриття — `check_symbol` (PPM знімає «захист погіршений» порожнього символу);
   - у БД немає (і входу без позиції символу немає) → свіже читання символу (зникла — нічого); є — невідома позиція,
     не усиновлюється: активний бот символу — `PAUSED` (`UNKNOWN_POSITION`), CRITICAL; без активного бота — CRITICAL
     (бот символу є) чи `warning` (символ без ботів — ручна торгівля);
   - інша сторона → CRITICAL, PPM, звірка невдала;
   - інший розмір → дозавантаження fills символу й перерахунок; лишився — CRITICAL, PPM (перевірка SL), звірка
     невдала (`positions.qty` лише з fills, рішення 0039);
   - немає SL на біржі → PPM негайно (`check_symbol`), звірка невдала (ТЗ §11.1 п. 4: SL до виходу зі `STARTING`);
     SL є, а в БД захист не підтверджено → PPM підтверджує;
   - `OPEN`-позиція `STOPPED`-бота → CRITICAL; активний бот символу — `UNKNOWN_POSITION`, без нього бот → `ERROR`
     (бот з'явився між перевіркою й записом — аномалія).
   Без PPM (`protection=None`) «PPM негайно» нікому — CRITICAL `startup_protection_not_connected` раз на прохід.
7. **Плече** позицій, що збіглися стороною (бот у будь-якому статусі — зниження лише зменшує ризик): плече угоди —
   найменше `details.leverage` записів `decision_log` `RISK`/`APPROVE` її входів. Біржа вище — `set_leverage` до
   плеча угоди; не вдалося (будь-який `ExchangeError`) — CRITICAL, активний бот `PAUSED` (`LEVERAGE_MISMATCH`). Нижче —
   не чіпати (підняти = більший ризик), лог. Плеча угоди немає (сирота) — `warning`. Причину `LEVERAGE_MISMATCH` бота
   в `STARTING` знімає успішне виправлення (рішення 0039).
8. **Незавершені сигнали** `NEW`/`EXECUTING` (ТЗ §6.3): вхідний ордер у термінальному стані з виконанням → `DONE`;
   без виконання (`REJECTED`/`EXPIRED`/`CANCELED`) → `EXPIRED_UNEXECUTED` + `decision_log`; активний ордер — за його
   станом; ордера немає: stale (ТЗ §5.5) → `EXPIRED_UNEXECUTED` + `decision_log`, свіжий — циклу бота (T5.2).
9. **Підтвердження** — лише без аномалій: `ClockGuard.check_drift()`, `ClockGuard.confirm_reconciled(ticket)`,
   `AccountStream.confirm_reconciled(token)` (покоління не змінилось, потік підключений); підтверджено —
   `system_state.last_reconcile_at_ms` (лише вперед).
10. **Вихід зі `STARTING`** (Б1 §4): звірку підтверджено, `ClockGuard.state(account).entries_allowed`, у бота немає
   `SUBMITTING`/`SUBMISSION_UNKNOWN` → `bot_status.resume_from_reconcile` (без причин — `RUNNING`, з причинами —
   `PAUSED`). Догрузка свічок (ТЗ §11.1 п. 5) — цикл бота (T5.2).

**Результат** — `StartupReport`: `blocked` (кроки 0–1 не пройдено — боти не стартують), `anomalies` (звірку не
підтверджено — боти лишаються `STARTING`), `failure` — виняток посеред звірки: **передбачений** (`ExchangeError`,
`OrderConflict`, `BotStatusConflict`, таймаут, `40P01`/`40001`/`55P03`) — боти лишаються `STARTING`, викликач
повторює; **непередбачений** (будь-який інший, зокрема `InvariantViolation`) — CRITICAL і боти акаунта `ERROR`
(Б1 §6.3). Кожен крок ідемпотентний: повторна звірка нічого не дублює (`client_order_id UNIQUE`, `exec_id UNIQUE`,
OCC позицій і статусів).

Мережевий виклик ніколи не йде у відкритій транзакції. Статуси ботів — окремими транзакціями (модуль статусів);
`system_state` — окремою транзакцією лише з `last_reconcile_at_ms` (не `risk_status`), без `bots` (Б1 §8). Позиції —
у порядку блокувань PPM (`positions` `FOR UPDATE` → `orders`), з `version + 1`.
"""

from __future__ import annotations

import asyncio
import functools
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Final, Protocol, TypeVar

from sqlalchemy import and_, func, insert, select, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.data.time_sync import ClockState, ReconcileTicket
from app.exchange.accounts import TradingBlock, account_trading_block
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import ExchangeError
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import ClientOrderIdOrigin, client_order_host_id, client_order_id_origin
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
from app.reconcile.stream import (
    FILL_BACKFILL_OVERLAP_MS,
    FIRST_BACKFILL_LOOKBACK_MS,
    ProtectionHooks,
    ReconcileToken,
)
from app.risk.costs import DEFAULT_MAX_SIGNAL_AGE_MS, entry_is_stale
from app.risk.models import SystemState
from app.trading.bot_status import (
    BotStatusChange,
    BotStatusConflict,
    add_pause_reason,
    mark_error,
    mark_stopped_position_error,
    remove_pause_reason,
    resume_from_reconcile,
)
from app.trading.fills import FillIngestError, FillResult, backfill_fills
from app.trading.models import ORDER_TERMINAL_STATES, Bot, DecisionLog, Fill, Order, Position, Signal
from app.trading.order_state import (
    OrderConflict,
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
    "EXECUTIONS_LAG_MS",
    "ORPHAN_BACKFILL_ROUNDS",
    "AccountConfigCheck",
    "Anomaly",
    "ReconcileClock",
    "ReconcileStream",
    "StartupBlock",
    "StartupFailure",
    "StartupProtection",
    "StartupReconcile",
    "StartupReport",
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
_SIGNAL_OPEN: Final = ("NEW", "EXECUTING")
# Ордер у цих станах біржа мати не може: `CREATED` — не відправлено, `REJECTED` — «не знайдено» / відхилено.
# Термінальний у БД (`FILLED`/`CANCELED`/`EXPIRED` — лише з фактів біржі) ордер серед відкритих на біржі — теж
# суперечність: gate не рахує його «в дорозі», а позиція могла рости (рев'ю T4.4). Гонка зі свіжою подією WS дає
# хибну аномалію — це fail-closed (бот лишається `STARTING` до наступної звірки).
_NEVER_ON_EXCHANGE: Final = frozenset({"CREATED", "REJECTED", "FILLED", "CANCELED", "EXPIRED"})
_UNRESOLVED: Final = ("SUBMITTING", "SUBMISSION_UNKNOWN")
_FOREIGN_REASON: Final = "FOREIGN_HOST_ORDERS"
_UNKNOWN_POSITION_REASON: Final = "UNKNOWN_POSITION"
_LEVERAGE_REASON: Final = "LEVERAGE_MISMATCH"


class AccountConfigCheck(Protocol):
    """Перевірка налаштувань акаунта біржі (`BybitAdapter.verify_account_config`, T3.6): UTA 2.0, isolated, one-way."""

    async def verify_account_config(self, symbols: Collection[str]) -> None: ...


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


class StartupProtection(ProtectionHooks, Protocol):
    """PPM акаунта (`ProtectionManager`, T4.3): задачі символу й «PPM негайно» для позиції без SL."""

    def check_symbol(self, symbol: str, *, reason: str) -> None: ...


class StartupBlock(StrEnum):
    """Чому стартова звірка не пішла далі допуску й конфігурації: боти акаунта не стартують."""

    TRADING_BLOCKED = "TRADING_BLOCKED"  # `account_trading_block` не `None` (T3.6)
    STREAM_NOT_CONNECTED = "STREAM_NOT_CONNECTED"  # звірка не раніше `connected_at_ms`
    ACCOUNT_CONFIG = "ACCOUNT_CONFIG"  # `verify_account_config` кинув виняток


class StartupFailure(StrEnum):
    """Звірка обірвалась винятком (Б1 §6.3, останній пункт «Періодична»)."""

    EXPECTED = "EXPECTED"  # біржа, гонка OCC, таймаут, `40P01`: боти лишаються `STARTING`, викликач повторює
    UNEXPECTED = "UNEXPECTED"  # будь-що інше: CRITICAL і боти акаунта `ERROR`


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
    ENTRY_WITHOUT_POSITION = "ENTRY_WITHOUT_POSITION"  # вхід бота з fills не вкладається в позицію (`PositionAnomaly`)
    POSITION_FILLS_INCONSISTENT = "POSITION_FILLS_INCONSISTENT"  # виходи за fills більші за входи
    POSITION_SIDE_MISMATCH = "POSITION_SIDE_MISMATCH"  # сторона біржі ≠ стороні позиції в БД
    POSITION_SIZE_MISMATCH = "POSITION_SIZE_MISMATCH"  # розмір біржі ≠ розміру з fills після дозавантаження
    POSITION_WITHOUT_SL = "POSITION_WITHOUT_SL"  # на біржі немає SL позиції (PPM ставить)
    STOPPED_BOT_POSITION_UNRESOLVED = "STOPPED_BOT_POSITION_UNRESOLVED"  # `STOPPED → ERROR` не записався
    POSITION_LEFT_OPEN = "POSITION_LEFT_OPEN"  # біржа позиції не бачить, але частина fills не записалась
    NO_SYSTEM_STATE = "NO_SYSTEM_STATE"  # немає рядка `system_state` акаунта — `last_reconcile_at_ms` нікуди писати


@dataclass(frozen=True, slots=True)
class StartupReport:
    """Підсумок стартової звірки. `ok` — звірку пройдено без аномалій і збоїв; `confirmed` — ще й покоління
    підтверджено (крок 9); `resumed` — боти, що вийшли зі `STARTING` (крок 10)."""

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
    failure: StartupFailure | None = None
    error_type: str | None = None
    errored_bots: tuple[uuid.UUID, ...] = ()  # боти, переведені в `ERROR` (непередбачений збій)
    unknown_positions: tuple[str, ...] = ()  # символи позицій біржі, яких немає в БД
    closed_positions: tuple[uuid.UUID, ...] = ()  # позиції, яких біржа не бачить, закриті fills
    closed_externally: tuple[uuid.UUID, ...] = ()  # позиції, закриті як `CLOSED_EXTERNALLY`
    stopped_bot_positions: tuple[uuid.UUID, ...] = ()  # `OPEN`-позиції `STOPPED`-ботів
    protection_checks: tuple[str, ...] = ()  # символи, передані PPM (`check_symbol`)
    leverage_lowered: tuple[str, ...] = ()
    leverage_mismatch: tuple[str, ...] = ()
    done_signals: tuple[uuid.UUID, ...] = ()
    expired_signals: tuple[uuid.UUID, ...] = ()
    confirmed: bool = False
    resumed: tuple[uuid.UUID, ...] = ()

    @property
    def ok(self) -> bool:
        return self.blocked is None and self.failure is None and not self.anomalies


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
        protection: StartupProtection | None = None,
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
        """Кроки 0–10. Виняток посеред звірки не летить далі (крім скасування): передбачений — боти лишаються
        `STARTING` (`failure = EXPECTED`, повтор за викликачем), непередбачений — CRITICAL і боти акаунта `ERROR`."""
        log = {"account_id": str(self._account_id)}
        try:
            return await self._run()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — класифікація збою звірки (Б1 §6.3): переведення в безпечний стан
            if _expected_failure(exc):
                _LOG.warning(
                    "startup_reconcile_failed",
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                    hint="боти лишаються STARTING (нові входи заблоковано, захист працює); звірку буде повторено",
                    **log,
                )
                return StartupReport(self._account_id, failure=StartupFailure.EXPECTED, error_type=type(exc).__name__)
            _LOG.critical(
                "startup_reconcile_crashed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
                hint="непередбачений збій звірки: боти акаунта ERROR, вихід — вручну після аналізу",
                **log,
            )
            errored = await self._bots_to_error()
            return StartupReport(
                self._account_id,
                failure=StartupFailure.UNEXPECTED,
                error_type=type(exc).__name__,
                errored_bots=errored,
            )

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
                "startup_reconcile_error_not_recorded",
                account_id=str(self._account_id),
                error_type=type(exc).__name__,
            )
            return ()
        return tuple(change.bot_id for change in changes if change is not None)

    async def _run(self) -> StartupReport:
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

        # --- крок 6: позиції (після розв'язання ордерів і дозавантаження fills) ---
        await self._positions(run)
        # --- крок 7: плече ---
        await self._leverage(run)
        # --- крок 8: незавершені сигнали ---
        await self._signals(run)

        def report(*, confirmed: bool = False, resumed: tuple[uuid.UUID, ...] = ()) -> StartupReport:
            return StartupReport(
                self._account_id,
                clock_ticket=clock_ticket,
                stream_token=stream_token,
                orphans=tuple(run.orphans),
                foreign_orders=tuple(run.foreign),
                manual_orders=tuple(run.manual),
                not_sent=tuple(run.not_sent),
                resolutions=tuple(run.resolutions),
                anomalies=tuple(run.anomalies),
                unknown_positions=tuple(run.unknown_positions),
                closed_positions=tuple(run.closed),
                closed_externally=tuple(run.closed_externally),
                stopped_bot_positions=tuple(run.stopped_bot_positions),
                protection_checks=tuple(run.checks),
                leverage_lowered=tuple(run.leverage_lowered),
                leverage_mismatch=tuple(run.leverage_mismatch),
                done_signals=tuple(run.done_signals),
                expired_signals=tuple(run.expired_signals),
                confirmed=confirmed,
                resumed=resumed,
            )

        summary = {
            "orphans": len(run.orphans),
            "foreign_orders": len(run.foreign),
            "manual_orders": len(run.manual),
            "not_sent": len(run.not_sent),
            "resolutions": len(run.resolutions),
            "unknown_positions": list(run.unknown_positions),
            "closed_externally": len(run.closed_externally),
            "leverage_mismatch": list(run.leverage_mismatch),
            "expired_signals": len(run.expired_signals),
        }
        if run.anomalies:
            # Боти лишаються `STARTING`: входи заблоковані, захист працює; кожна аномалія вже CRITICAL у лозі.
            _LOG.critical(
                "startup_reconcile_not_confirmed",
                anomalies=[str(item) for item in run.anomalies],
                hint="боти лишаються STARTING до успішної звірки; причини — у попередніх CRITICAL цього акаунта",
                **summary,
                **log,
            )
            return report()

        # --- крок 9: годинник і підтвердження покоління ---
        await self._clock.check_drift()
        self._clock.confirm_reconciled(clock_ticket)
        if not self._stream.confirm_reconciled(stream_token):
            # Покоління змінилось (тригер, розрив потоку) під час звірки: потрібна нова звірка.
            _LOG.warning("startup_reconcile_generation_changed", generation=stream_token.generation, **log)
            return report()
        if not await self._record_reconcile_time():
            run.anomaly(Anomaly.NO_SYSTEM_STATE)
            return report(confirmed=True)

        # --- крок 10: вихід зі `STARTING` ---
        resumed = await self._resume()
        _LOG.info("startup_reconcile_done", resumed=[str(bot_id) for bot_id in resumed], **summary, **log)
        return report(confirmed=True, resumed=resumed)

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
                    "startup_tx_retry", account_id=str(self._account_id), sqlstate=getattr(exc.orig, "sqlstate", None)
                )
        raise AssertionError("недосяжно")  # pragma: no cover

    # --- крок 4 ---

    async def _close_created_entries(self, run: _Run) -> None:
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Order.id, Order.client_order_id, Order.state, Order.version, Order.reduce_only, Order.symbol)
                    # Лише наміри попереднього процесу: `CREATED` цього процесу відправляє його власник (цикл, PPM).
                    .where(
                        Order.account_id == self._account_id,
                        Order.state == "CREATED",
                        Order.created_at_ms < self._process_started_at_ms,
                    )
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
                    # `process_restarted=True` — лише для ордерів попереднього процесу (контракт `resolve_unknown`):
                    # живу відправку цього процесу (PPM стартує до звірки) розв'язує `submission` сам, інакше —
                    # другий вихід.
                    .where(
                        Order.account_id == self._account_id,
                        Order.state.in_(_UNRESOLVED),
                        Order.created_at_ms < self._process_started_at_ms,
                    )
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
        await self._backfill_from(run, start_ms=max(0, horizon - FILL_BACKFILL_OVERLAP_MS), symbol=None)

    async def _backfill_from(self, run: _Run, *, start_ms: int, symbol: str | None) -> None:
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

    # --- крок 6 ---

    async def _positions(self, run: _Run) -> None:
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

    def _check(self, run: _Run, symbol: str, *, reason: str) -> None:
        """«PPM негайно» (ТЗ §11.4): перевірка/постановка SL символу в черзі PPM."""
        if symbol not in run.checks:
            run.checks.append(symbol)
        if self._protection is not None:
            self._protection.check_symbol(symbol, reason=reason)
        elif not run.protection_missing_logged:
            # Без PPM «негайно виставити SL» (ТЗ §11.4, рядок 7) нікому: дефект підключення (T5.1), не мовчати.
            run.protection_missing_logged = True
            _LOG.critical(
                "startup_protection_not_connected",
                account_id=str(self._account_id),
                symbol=symbol,
                reason=reason,
                hint="PPM акаунта не передано звірці: SL позицій ніхто не ставить",
            )

    async def _adopt_unlinked(self, run: _Run, *, symbol: str | None) -> None:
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
                _LOG.critical("startup_entry_without_position", problem=str(exc), bot_id=_str(bot_id), **log)
                if bot_id is not None:
                    # Вхід бота, що не вкладається в позицію бота: розмір позиції не з'ясований.
                    run.anomaly(Anomaly.ENTRY_WITHOUT_POSITION)
                continue
            if change is None:
                continue
            _LOG.warning("startup_entry_position_created", position_id=str(change.position_id), **log)
            if change.needs_backfill:
                _LOG.critical("startup_position_fills_inconsistent", position_id=str(change.position_id), **log)
                run.anomaly(Anomaly.POSITION_FILLS_INCONSISTENT)
            if not change.closed:
                self._check(run, order_symbol, reason="startup_entry_adopted")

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

    async def _close_missing(self, run: _Run, position: Position) -> None:
        """Позиція в БД, на біржі немає (ТЗ §11.4): закрити з fills; fills не закривають — `CLOSED_EXTERNALLY`."""
        symbol = position.symbol
        log = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(position.id)}
        start = max(0, position.opened_at_ms - FILL_BACKFILL_OVERLAP_MS)
        await self._backfill_from(run, start_ms=start, symbol=symbol)
        change = await self._tx(lambda session: self._refresh(session, position.id))
        if change is not None and not change.closed:
            # Журнал виконань біржі відстає від угоди (T3.7): чекаємо лаг і дозавантажуємо ще раз, а розворот (виходи
            # більші за входи) фіналізуємо лише після цього дозавантаження.
            _LOG.warning("startup_position_flat_on_exchange_open_by_fills", lag_ms=EXECUTIONS_LAG_MS, **log)
            await self._sleeper(EXECUTIONS_LAG_MS)
            await self._backfill_from(run, start_ms=start, symbol=symbol)
            change = await self._tx(lambda session: self._refresh(session, position.id, finalize_flip=True))
        if change is None:
            _LOG.info("startup_position_closed_meanwhile", **log)
            return
        if change.closed:
            self._closed_by_fills(run, change, log)
            return
        fresh = await self._exchange_position(symbol)
        if fresh is not None:
            # Позиція з'явилась на біржі після знімка (вхід виконався, знімок неповний): звіряти, а не закривати.
            _LOG.warning("startup_position_reappeared_on_exchange", **log)
            await self._compare_position(run, await self._load_position(position.id), fresh)
            return
        if Anomaly.FILL_INGEST_FAILED in run.anomalies:
            # Fill виходу міг не записатись: `CLOSED_EXTERNALLY` назавжди зафіксував би неповний PnL. Лишаємо `OPEN`
            # (PPM повторює дозавантаження), звірка невдала.
            _LOG.critical("startup_position_left_open_fills_not_recorded", **log)
            run.anomaly(Anomaly.POSITION_LEFT_OPEN)
            return
        result = await self._tx(lambda session: self._close_externally(session, position.id))
        if result is None:
            _LOG.info("startup_position_closed_meanwhile", **log)
            return
        closed, external = result
        if not external:
            self._closed_by_fills(run, closed, log)
            return
        run.closed_externally.append(position.id)
        self._check(run, symbol, reason="startup_position_closed")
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

    def _closed_by_fills(self, run: _Run, change: PositionChange, log: Mapping[str, object]) -> None:
        run.closed.append(change.position_id)
        # PPM міг тримати «захист погіршений» символу (T4.3): перевірка порожнього символу його знімає.
        self._check(run, change.symbol, reason="startup_position_closed")
        _LOG.info("startup_position_closed_by_fills", flipped=change.flipped, closed_at_ms=change.closed_at_ms, **log)
        if change.flipped:
            # Біржа позиції не бачить, а fills показують розворот: бракує fills (входу) — облік неузгоджений.
            _LOG.critical("startup_position_flipped", **log)
            run.anomaly(Anomaly.POSITION_FILLS_INCONSISTENT)

    async def _load_position(self, position_id: uuid.UUID) -> Position:
        async with self._sessions() as session:
            return (await session.execute(select(Position).where(Position.id == position_id))).scalar_one()

    async def _unknown_position(self, run: _Run, exchange: ExchangePosition) -> None:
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
            _LOG.info("startup_unknown_position_gone", account_id=str(self._account_id), symbol=symbol)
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
            _LOG.warning("startup_manual_position", **log)

    async def _compare_position(self, run: _Run, current: Position, exchange: ExchangePosition) -> None:
        """Позиція є і в БД, і на біржі: сторона, розмір (лише з fills), SL (ТЗ §11.4)."""
        symbol = current.symbol
        log = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(current.id)}
        if exchange.side.value != current.side:
            _LOG.critical(
                "startup_position_side_mismatch", db_side=current.side, exchange_side=exchange.side.value, **log
            )
            run.anomaly(Anomaly.POSITION_SIDE_MISMATCH)
            self._check(run, symbol, reason="startup_side_mismatch")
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
                    "startup_position_size_mismatch",
                    db_qty=None if db_qty is None else str(db_qty),
                    exchange_qty=str(exchange.qty),
                    **log,
                )
                run.anomaly(Anomaly.POSITION_SIZE_MISMATCH)
                self._check(run, symbol, reason="startup_size_mismatch")
                return
            _LOG.info("startup_position_size_fixed_by_fills", qty=str(db_qty), **log)
        if exchange.stop_loss is None:
            _LOG.critical("startup_position_without_stop_loss", **log)
            run.anomaly(Anomaly.POSITION_WITHOUT_SL)
            self._check(run, symbol, reason="startup_no_stop_loss")
            return
        if current.protection_status != PROTECTED:
            self._check(run, symbol, reason="startup_protection_unconfirmed")

    async def _stopped_bot_positions(self, run: _Run) -> None:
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
                    self._check(run, symbol, reason="startup_stopped_bot_position")
                    continue
                _LOG.critical(
                    "stopped_bot_position",
                    hint="позиція зупиненого бота: бот ERROR, вихід — вручну після аналізу",
                    **log,
                )
            self._check(run, symbol, reason="startup_stopped_bot_position")

    # --- крок 7 ---

    async def _leverage(self, run: _Run) -> None:
        fixed: set[uuid.UUID] = set()
        for position_id, bot_id, symbol, exchange_leverage in run.matched:
            log = {"account_id": str(self._account_id), "symbol": symbol, "position_id": str(position_id)}
            async with self._sessions() as session:
                bot_status = (await session.execute(select(Bot.status).where(Bot.id == bot_id))).scalar_one()
            # Знизити плече — лише менший ризик: і для бота в `ERROR`/`EMERGENCY_STOP` (рев'ю T4.4); паузу пишемо
            # лише активному боту.
            trade = await self._trade_leverage(position_id)
            if trade is None:
                _LOG.warning("startup_leverage_unknown", exchange_leverage=str(exchange_leverage), **log)
                continue
            if exchange_leverage <= trade:
                if exchange_leverage < trade:
                    # Підняти = збільшити ризик (рішення 0039): лише лог.
                    _LOG.info(
                        "startup_leverage_below_trade",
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
            _LOG.warning("startup_leverage_lowered", exchange_leverage=str(exchange_leverage), trade=str(trade), **log)
        await self._clear_leverage_reason(fixed)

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

    async def _clear_leverage_reason(self, fixed: set[uuid.UUID]) -> None:
        """`LEVERAGE_MISMATCH` знімається автоматично після успішного виправлення (ТЗ §6.1): у бота позиція з плечем
        не вище за угоду або позиції немає."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    # Лише `STARTING`: зняття причини не має повернути `PAUSED` → `RUNNING` у проході, який ще може не
                    # підтвердитись (вихід зі `STARTING` — крок 10).
                    select(Bot.id, Bot.symbol).where(
                        Bot.account_id == self._account_id,
                        Bot.status == "STARTING",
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
                    "startup_leverage_mismatch_cleared",
                    account_id=str(self._account_id),
                    bot_id=str(bot_id),
                    symbol=symbol,
                )

    # --- крок 8 ---

    async def _signals(self, run: _Run) -> None:
        """Сигнали `NEW`/`EXECUTING` ботів акаунта після рестарту (ТЗ §6.3, «Відновлення після падіння»)."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(
                        Signal.id,
                        Signal.bot_id,
                        Signal.computed_at_ms,
                        Signal.entry_candle_open_time_ms,
                        Order.id.label("order_id"),
                        Order.state,
                        Order.filled_qty,
                    )
                    .join(Bot, Bot.id == Signal.bot_id)
                    .outerjoin(Order, and_(Order.signal_id == Signal.id, Order.reduce_only.is_(False)))
                    .where(Bot.account_id == self._account_id, Signal.status.in_(_SIGNAL_OPEN))
                    .order_by(Signal.entry_candle_open_time_ms, Signal.id)
                )
            ).all()
        now = now_ms()
        for row in rows:
            if row.order_id is not None:
                if row.state not in ORDER_TERMINAL_STATES:
                    continue  # ордер ще живий: сигнал іде за його станом
                if row.filled_qty > 0:
                    await self._close_signal(run, row.id, row.bot_id, status="DONE", order_id=row.order_id)
                else:
                    await self._close_signal(
                        run,
                        row.id,
                        row.bot_id,
                        status="EXPIRED_UNEXECUTED",
                        order_id=row.order_id,
                        stage="ORDER",
                        reason_code=f"STARTUP_ORDER_{row.state}",
                        details={"order_state": row.state},
                    )
                continue
            stale = (
                entry_is_stale(
                    computed_at_ms=row.computed_at_ms,
                    entry_candle_open_time_ms=row.entry_candle_open_time_ms,
                    max_signal_age_ms=DEFAULT_MAX_SIGNAL_AGE_MS,
                )
                or now - row.entry_candle_open_time_ms > DEFAULT_MAX_SIGNAL_AGE_MS
            )
            if not stale:
                continue  # свіжий сигнал без ордера — рішення циклу бота (T5.2) через RiskGate
            await self._close_signal(
                run,
                row.id,
                row.bot_id,
                status="EXPIRED_UNEXECUTED",
                order_id=None,
                stage="SIGNAL",
                reason_code="STARTUP_SIGNAL_STALE",
                details={"entry_candle_open_time_ms": row.entry_candle_open_time_ms, "now_ms": now},
            )

    async def _close_signal(
        self,
        run: _Run,
        signal_id: uuid.UUID,
        bot_id: uuid.UUID,
        *,
        status: str,
        order_id: uuid.UUID | None,
        stage: str | None = None,
        reason_code: str | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        now = now_ms()
        async with self._sessions() as session, session.begin():
            changed = (
                await session.execute(
                    update(Signal)
                    .where(Signal.id == signal_id, Signal.status.in_(_SIGNAL_OPEN))
                    .values(status=status, updated_at_ms=now)
                    .returning(Signal.id)
                )
            ).scalar_one_or_none()
            if changed is None:
                return  # сигнал уже закрив інший писач
            if stage is not None:
                await session.execute(
                    insert(DecisionLog).values(
                        bot_id=bot_id,
                        signal_id=signal_id,
                        order_id=order_id,
                        stage=stage,
                        decision=status,
                        reason_code=reason_code,
                        details=details,
                        ts_ms=now,
                    )
                )
        (run.done_signals if status == "DONE" else run.expired_signals).append(signal_id)
        _LOG.info(
            "startup_signal_closed",
            account_id=str(self._account_id),
            signal_id=str(signal_id),
            bot_id=str(bot_id),
            status=status,
            reason_code=reason_code,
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
            _LOG.critical("startup_no_system_state", account_id=str(self._account_id))
            return False
        return True

    async def _resume(self) -> tuple[uuid.UUID, ...]:
        """Вихід зі `STARTING` за умовами Б1 §4: звірку підтверджено (викликач), годинник дозволяє входи акаунта, у
        бота немає `SUBMITTING`/`SUBMISSION_UNKNOWN`."""
        scope = str(self._account_id)
        clock = self._clock.state(scope)
        if not clock.entries_allowed:
            _LOG.warning(
                "startup_clock_blocks_entries",
                account_id=scope,
                reasons=[str(reason) for reason in clock.block_reasons],
                hint="боти лишаються STARTING, поки годинник не підтверджено",
            )
            return ()
        async with self._sessions() as session:
            bot_ids = (
                await session.scalars(
                    select(Bot.id).where(Bot.account_id == self._account_id, Bot.status == "STARTING").order_by(Bot.id)
                )
            ).all()
        resumed: list[uuid.UUID] = []
        for bot_id in bot_ids:
            async with self._sessions() as session, session.begin():
                unresolved = (
                    await session.execute(
                        select(func.count())
                        .select_from(Order)
                        .where(Order.bot_id == bot_id, Order.state.in_(_UNRESOLVED))
                    )
                ).scalar_one()
                if unresolved:
                    _LOG.warning("startup_bot_has_unresolved_orders", account_id=scope, bot_id=str(bot_id))
                    continue
                change = await resume_from_reconcile(session, bot_id)
            if change is not None:
                resumed.append(bot_id)
                _LOG.info(
                    "bot_resumed_after_startup_reconcile",
                    account_id=scope,
                    bot_id=str(bot_id),
                    status=change.status_after,
                    pause_reasons=list(change.reasons_after),
                )
        return tuple(resumed)


def _retryable(exc: BaseException, sqlstates: frozenset[str]) -> bool:
    if isinstance(exc, BotStatusConflict):
        return True
    return isinstance(exc, DBAPIError) and getattr(exc.orig, "sqlstate", None) in sqlstates


def _expected_failure(exc: BaseException) -> bool:
    """Передбачений збій звірки (Б1 §6.3): біржа, програна гонка, таймаут, конфлікт блокувань — повтор."""
    if isinstance(exc, ExchangeError | OrderConflict | BotStatusConflict | TimeoutError):
        return True
    return isinstance(exc, DBAPIError) and getattr(exc.orig, "sqlstate", None) in _RETRYABLE_SQLSTATES


def _str(value: object) -> str | None:
    return None if value is None else str(value)


def _order_log(order: ExchangeOrder) -> dict[str, object]:
    return {
        "symbol": order.symbol,
        "exchange_order_id": order.exchange_order_id,
        "client_order_id": order.client_order_id,
        "exchange_status": order.status.value,
        "reduce_only": order.reduce_only,
    }
