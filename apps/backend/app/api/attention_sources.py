"""Джерела «Потребує уваги» (b3-ui.md Е6, М8; T6.17, рішення 0075): кожне лише читає і повертає пункти.

Джерело або перевірене повністю (список пунктів, може бути порожній), або `SourceFailed` / інший виняток — тоді
`attention.py` показує його як «не вдалося перевірити»; частково зібраних пунктів не буває. Невідоме значення теж дає
пункт (`attention_catalog.UNKNOWN_SPEC`), а не зникає.

**Свої акаунти** (`Scope.own`) — єдиний фільтр: акаунт цього `HOST_ID`. Усе, що належить чужому акаунту, тут не
перевіряється: його стан у цій БД може бути старим, а керує ним інший комп'ютер (ТЗ §6.4). Чужий акаунт поза
`TEST_ACCOUNT_MODES` (Live) — один пункт у `keys`.

**Ті самі правила, що в `RiskGate`** (`app/risk/gate.py`): `entry_blocks`, `entry_gaps`, `positions` і `risk` беруть
спільні функції (`entry_block`, `blocking_entry_gap`, `unlinked_entries`, `load_risk_limits`), а межі віку звірки й
знімка капіталу — ті самі налаштування; однаковість перевіряє `tests/api/test_attention_db.py`.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field, replace
from typing import Final

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.attention_catalog import (
    COLLECTOR_NOT_RUNNING,
    DATA_DELAY,
    DATA_MISSING,
    EMERGENCY_STOP,
    ENTRY_NOT_CANCELLED,
    ENTRY_WITHOUT_POSITION,
    EQUITY_SNAPSHOT_STALE,
    HEARTBEAT_NOT_SENT,
    HEARTBEAT_NOT_STARTED,
    HEARTBEAT_UNREACHABLE,
    LIVE_WITHOUT_HEARTBEAT,
    LIVENESS_CHECK_FAILED,
    LOCK_NOT_HELD,
    MODEL_SWAP_OVERDUE,
    PROTECTION_DEGRADED,
    QUEUED_UNKNOWN_KIND,
    RECONCILE_NOT_CONFIRMED,
    RECONCILE_STALE,
    RISK_CONFIG,
    RISK_CONFIG_INVALID,
    STOPPED_BOT_REASONS,
    SYSTEM_STATE_MISSING,
    TIME_STOP_OVERDUE,
    TIME_STOP_UNKNOWN,
    WORKER_NOT_RUNNING,
    FailReason,
    Severity,
    SourceId,
)
from app.api.context import ApiContext
from app.api.control import TradingControl
from app.api.freshness import latest_open_times
from app.api.system import read_liveness
from app.core.config import DAY_MS
from app.core.heartbeat import HEARTBEAT_ESCALATION_MS, QUIET_PROBLEMS
from app.data.time_sync import ClockBlockReason
from app.exchange.accounts import TEST_ACCOUNT_MODES, TradingBlock
from app.exchange.bybit import ExchangeMode
from app.exchange.instruments import InstrumentEntryBlock, entry_block, rules_rejected_at_ms
from app.exchange.key_check import KeyCheckResult
from app.exchange.models import EXCHANGES, ExchangeAccount, Instrument
from app.exchange.types import Timeframe
from app.jobs.models import Job
from app.jobs.processes import load_processes, queued_unknown_kinds
from app.ml.models import ModelArtifact
from app.notify.catalog import RULES
from app.protection.positions import unlinked_entries
from app.risk.config import RiskConfigMissing, load_risk_limits
from app.risk.entry_gaps import blocking_entry_gap, entry_gap_windows
from app.risk.equity import utc_day_start_ms
from app.risk.models import EquitySnapshot, SystemState
from app.trading.bot_data import stores_candles
from app.trading.corridor import CORRIDOR_PENDING, has_unevaluated_trades
from app.trading.liveness import BOT_CANDLE_MARGIN_MS, BOT_START_LIMIT_MS
from app.trading.models import ORDER_TERMINAL_STATES, Bot, BotModelSwap, Order, OrderEvent, Position, Signal
from app.trading.time_stop import scan_time_stops

# Та сама біржа кешу інструментів, свічок і прогалин, що в gate (ТЗ §15): поки лише Bybit.
_EXCHANGE: Final = EXCHANGES[0]
_HOUR_MS: Final = Timeframe.H1.duration_ms
# Причини годинника, спільні для всього процесу: один пункт, а не по одному на акаунт.
_PROCESS_CLOCK_REASONS: Final = frozenset({str(ClockBlockReason.UNVERIFIED), str(ClockBlockReason.DRIFT)})
NO_ACCOUNTS: Final = "no_accounts"
_NO_OWN_ACCOUNTS: Final = "no_own_accounts"
# Скільки штатна дія (закриття за часом, скасування входу, оцінка угоди) може тривати після своєї межі, не стаючи
# пунктом. Менше за час, через який забувається підтверджений CRITICAL (`QUIET_INTERVALS` × найменший
# `critical_repeat_s`): пункт за станом з'являється раніше, ніж зникає сповіщення.
SETTLE_GRACE_MS: Final = 60_000


class SourceFailed(Exception):
    """Джерело не перевірено з відомої причини (`reason` іде у відповідь)."""

    def __init__(self, reason: FailReason) -> None:
        super().__init__(reason)
        self.reason: FailReason = reason


@dataclass(frozen=True, slots=True)
class Account:
    id: uuid.UUID
    name: str
    mode: str


@dataclass(frozen=True, slots=True)
class Accounts:
    """Акаунти БД зараз (не знімок старту процесу). `own` — цього `HOST_ID`."""

    known: Mapping[uuid.UUID, Account]
    own: Mapping[uuid.UUID, Account]
    # Бот → (акаунт, символ): підписати пункти, які з пам'яті знають лише id бота.
    bots: Mapping[uuid.UUID, tuple[uuid.UUID, str]]


@dataclass(frozen=True, slots=True)
class Found:
    """Пункт джерела. Назву й режим акаунта, важливість, текст і дії додає `attention.py`."""

    code: str
    kind: str
    id: str
    account_id: uuid.UUID | None = None
    # Своя назва об'єкта: вид задачі, роль процесу, таймфрейм ряду, задача торгового процесу.
    name: str | None = None
    symbol: str | None = None
    since_ms: int | None = None
    count: int = 1
    acknowledged: bool | None = None
    text: str | None = None
    # Лише коли важливість залежить не від коду (процес колектора, машина розробки).
    severity: Severity | None = None
    bot_id: uuid.UUID | None = None


def _account_item(code: str, account: uuid.UUID, since_ms: int | None = None) -> Found:
    return Found(code, "account", str(account), account_id=account, since_ms=since_ms)


@dataclass(slots=True)
class Scope:
    """Що бачить джерело. `accounts` заповнює `attention.py` перед джерелами БД."""

    ctx: ApiContext
    now_ms: int
    accounts: Accounts | None = None
    accounts_failure: FailReason = "unavailable"
    host_id: str | None = field(init=False)

    def __post_init__(self) -> None:
        self.host_id = self.ctx.settings.host_id

    @property
    def own(self) -> Mapping[uuid.UUID, Account]:
        """Свої акаунти. Без `HOST_ID` не відомо, які з них свої, — джерело `failed`, а не порожнє."""
        if self.host_id is None:
            raise SourceFailed("host_id_missing")
        if self.accounts is None:
            raise SourceFailed(self.accounts_failure)
        return self.accounts.own

    @property
    def trading(self) -> TradingControl:
        """Торговий процес, що закінчив збирання: до того порожній список акаунтів нічого не означає."""
        trading = self.ctx.trading
        if trading is None:
            raise SourceFailed("unavailable")
        if not trading.ready:
            raise SourceFailed("not_ready")
        return trading

    def session(self) -> AbstractAsyncContextManager[AsyncSession]:
        if self.ctx.sessions is None:
            raise SourceFailed("unavailable")
        return self.ctx.sessions()


Reader = Callable[[Scope], Awaitable[list[Found]]]


async def load_accounts(scope: Scope) -> Accounts:
    async with scope.session() as session:
        rows = (
            await session.execute(
                select(ExchangeAccount.id, ExchangeAccount.name, ExchangeAccount.mode, ExchangeAccount.allowed_host_id)
            )
        ).all()
        bots = (await session.execute(select(Bot.id, Bot.account_id, Bot.symbol))).all()
    known = {row.id: Account(row.id, row.name, row.mode) for row in rows}
    own = {row.id: known[row.id] for row in rows if scope.host_id is not None and row.allowed_host_id == scope.host_id}
    return Accounts(known=known, own=own, bots={row.id: (row.account_id, row.symbol) for row in bots})


# ------------------------------------------------------------------ пам'ять процесу


async def read_alerts(scope: Scope) -> list[Found]:
    """Активні CRITICAL центру сповіщень. Це пам'ять про події, а не стан: підтверджене сповіщення, що мовчить,
    зникає. Яке джерело тримає стан кожної події, що пишеться раз на серію, — таблиця в картці T6.17."""
    if scope.ctx.alerts is None:
        raise SourceFailed("unavailable")
    return [
        Found(
            alert.key.partition("|")[0],
            "alert",
            alert.alert_id,
            account_id=_alert_field(alert.key, "account_id"),
            bot_id=_alert_field(alert.key, "bot_id"),
            count=alert.occurrences,
            acknowledged=alert.acknowledged,
            text=alert.text,
        )
        for alert in scope.ctx.alerts.active_critical()
    ]


def _alert_field(key: str, name: str) -> uuid.UUID | None:
    """Ідентифікатор з ключа сповіщення (`app/notify/catalog.py`): за правилом події, а без нього — з `name=…`."""
    event, *parts = key.split("|")
    rule = RULES.get(event)
    if rule is None:
        value = next((part.removeprefix(f"{name}=") for part in parts if part.startswith(f"{name}=")), None)
    else:
        value = dict(zip(rule.key, parts, strict=False)).get(name)
    return _uuid(value)


def _uuid(value: str | None) -> uuid.UUID | None:
    if not value:
        return None
    try:
        return uuid.UUID(value)
    except ValueError:
        return None


async def read_liveness_items(scope: Scope) -> list[Found]:
    """Живість торгового циклу, dead-man's switch і lock процесу — усе з пам'яті."""
    ctx = scope.ctx
    problems = read_liveness(ctx.trading)
    if problems is None:
        raise SourceFailed("unavailable")
    items = [_liveness_item(problem) for problem in problems]
    if not ctx.lock.held:
        items.append(Found(LOCK_NOT_HELD, "process", "backend"))
    if ctx.heartbeat is None and ctx.settings.heartbeat_url is not None:
        # Адресу задано, а задача не стартувала (`heartbeat_start_failed`): про зупинку процесу ніхто не повідомить.
        items.append(Found(HEARTBEAT_NOT_STARTED, "system", "heartbeat"))
    if ctx.heartbeat is not None:
        last = ctx.heartbeat.last_delivered_at_ms
        since = ctx.started_ms if last is None else last
        if scope.now_ms - since >= HEARTBEAT_ESCALATION_MS and not (problems and set(problems) <= QUIET_PROBLEMS):
            # Цикл не живий — ping не надсилали; живий — надсилали, а сервіс не прийняв.
            code = HEARTBEAT_NOT_SENT if problems else HEARTBEAT_UNREACHABLE
            items.append(Found(code, "system", "heartbeat", since_ms=since))
    return items


def refine_liveness(scope: Scope, items: list[Found]) -> list[Found]:
    """Уточнити пункти живості акаунтами з БД (читаються пізніше за пам'ять). Акаунтів не прочитано — без змін."""
    accounts = scope.accounts
    if accounts is None:
        return items
    if not accounts.known:
        # Порожня БД — не проблема процесу; акаунт, доданий після старту, пункт лишає.
        items = [item for item in items if item.code != NO_ACCOUNTS]
    only_foreign_tests = not accounts.own and all(a.mode in TEST_ACCOUNT_MODES for a in accounts.known.values())
    if scope.ctx.settings.heartbeat_url is None and only_foreign_tests:
        # Машина розробки з чужими тестовими акаунтами (рішення 0062: сповіщення немає) — лише для відома. Свій акаунт,
        # доданий після старту, лишає `CRITICAL`: процес ним не керує.
        items = [replace(item, severity="INFO") if item.code == _NO_OWN_ACCOUNTS else item for item in items]
    return items


def _liveness_item(problem: str) -> Found:
    code, _, rest = problem.partition(":")
    subject = _uuid(rest.rpartition(":")[2])
    if code == LIVENESS_CHECK_FAILED:  # `rest` — клас винятку, а не об'єкт
        return Found(code, "process", "backend")
    if code == "bot_stalled":
        return Found(code, "bot", rest, bot_id=subject)
    if subject is not None:
        name = rest.rpartition(":")[0] or None
        return Found(code, "account", rest, account_id=subject, name=name)
    return Found(code, "process", f"backend:{rest}" if rest else "backend", name=rest or None)


async def read_clock(scope: Scope) -> list[Found]:
    """Годинник зібраних акаунтів — та сама область, що в gate. Зібраних немає — перевіряти нічого."""
    trading = scope.trading
    items: list[Found] = []
    process: set[str] = set()
    for account in sorted(trading.assembled):
        reasons = trading.clock_block_reasons(account)
        if reasons is None:
            raise SourceFailed("unavailable")
        for reason in reasons:
            if reason in _PROCESS_CLOCK_REASONS:
                process.add(reason)
            else:
                items.append(_account_item(reason, account))
    return [Found(reason, "system", "clock") for reason in sorted(process)] + items


async def read_protection(scope: Scope) -> list[Found]:
    """«Захист погіршений» — стан PPM у пам'яті: у БД позиція при цьому може бути `PROTECTED`."""
    trading = scope.trading
    return [
        _account_item(PROTECTION_DEGRADED, account)
        for account in sorted(trading.assembled)
        if trading.protection_degraded(account)
    ]


# ------------------------------------------------------------------ БД


async def read_positions(scope: Scope) -> list[Found]:
    own = scope.own
    items: list[Found] = []
    async with scope.session() as session:
        rows = (
            await session.execute(
                select(
                    Position.id,
                    Position.account_id,
                    Position.symbol,
                    Position.protection_status,
                    Position.unprotected_since_ms,
                ).where(
                    Position.account_id.in_(list(own)),
                    Position.status == "OPEN",
                    Position.protection_status.is_distinct_from("PROTECTED"),
                )
            )
        ).all()
        for row in rows:
            code = row.protection_status or "PROTECTION_UNKNOWN"
            items.append(
                Found(code, "position", str(row.id), row.account_id, None, row.symbol, row.unprotected_since_ms)
            )
        for account in own:
            unlinked = unlinked_entries(account).with_only_columns(Order.id, Order.symbol, Order.updated_at_ms)
            for order_id, symbol, updated in (await session.execute(unlinked)).all():
                items.append(Found(ENTRY_WITHOUT_POSITION, "order", str(order_id), account, None, symbol, updated))
            items += await _time_stop_items(session, account, scope.now_ms)
    return items


async def _time_stop_items(session: AsyncSession, account: uuid.UUID, now_ms: int) -> list[Found]:
    """Позиції, які вже мали закритися за часом або чию межу не порахувати, — предикат виконавця time-stop
    (`scan_time_stops`). Його CRITICAL пишеться раз на серію, а позиція далі відкрита (рішення 0075)."""

    def found(code: str, position: Position) -> Found:
        return Found(code, "position", str(position.id), account, None, position.symbol)

    scan = await scan_time_stops(session, account, now=now_ms)
    items = [found(TIME_STOP_UNKNOWN, position) for position, _error in scan.failed]
    if scan.due:
        # Штатне закриття теж починається після межі: пункт — коли вона минула давніше за `SETTLE_GRACE_MS`.
        late = await scan_time_stops(session, account, now=now_ms - SETTLE_GRACE_MS)
        items += [found(TIME_STOP_OVERDUE, position) for position in late.due]
    # Позиція із сигналом завжди має межу; `NULL` — її не прочитали з моделі (`position_max_hold_bars_unknown`).
    unlimited = await session.scalars(
        select(Position).where(
            Position.account_id == account,
            Position.status == "OPEN",
            Position.signal_id.is_not(None),
            Position.max_hold_bars.is_(None),
        )
    )
    return items + [found(TIME_STOP_UNKNOWN, position) for position in unlimited]


async def read_orders(scope: Scope) -> list[Found]:
    """`SUBMISSION_UNKNOWN` — одразу; `SUBMITTING` — довше за `unknown_escalation_s` (предикат періодичної звірки);
    вхід бота, живий на біржі довше за `entry_timeout_s`, — правило `EntryTimeouts` (`app/trading/entry_timeout.py`)."""
    own = scope.own
    settings = scope.ctx.settings
    cutoff = scope.now_ms - settings.unknown_escalation_s * 1000
    entry_cutoff = scope.now_ms - settings.entry_timeout_s * 1000 - SETTLE_GRACE_MS
    opened = (
        select(func.min(OrderEvent.ts_ms))
        .where(OrderEvent.order_id == Order.id, OrderEvent.to_state.in_(("OPEN", "PARTIALLY_FILLED")))
        .correlate(Order)
        .scalar_subquery()
    )
    async with scope.session() as session:
        entries = (
            await session.execute(
                select(
                    Order.id, Order.account_id, Order.symbol, func.coalesce(opened, Order.created_at_ms).label("at")
                ).where(
                    Order.account_id.in_(list(own)),
                    Order.bot_id.is_not(None),
                    Order.reduce_only.is_(False),
                    Order.state.in_(("OPEN", "PARTIALLY_FILLED", "PENDING_CANCEL")),
                    func.coalesce(opened, Order.created_at_ms) < entry_cutoff,
                )
            )
        ).all()
        rows = (
            await session.execute(
                select(Order.id, Order.account_id, Order.symbol, Order.state, Order.updated_at_ms).where(
                    Order.account_id.in_(list(own)),
                    # Зайва умова для відповіді, але вона вмикає частковий індекс нетермінальних ордерів.
                    Order.state.not_in(ORDER_TERMINAL_STATES),
                    (Order.state == "SUBMISSION_UNKNOWN")
                    | ((Order.state == "SUBMITTING") & (Order.updated_at_ms < cutoff)),
                )
            )
        ).all()
    items = [
        Found(row.state, "order", str(row.id), row.account_id, None, row.symbol, row.updated_at_ms) for row in rows
    ]
    return items + [
        Found(ENTRY_NOT_CANCELLED, "order", str(row.id), row.account_id, None, row.symbol, row.at) for row in entries
    ]


async def _states(session: AsyncSession, own: Mapping[uuid.UUID, Account]) -> dict[uuid.UUID, SystemState]:
    rows = await session.scalars(select(SystemState).where(SystemState.account_id.in_(list(own))))
    return {row.account_id: row for row in rows}


async def read_risk(scope: Scope) -> list[Found]:
    items: list[Found] = []
    async with scope.session() as session:
        states = await _states(session, scope.own)
        for account in scope.own:
            state = states.get(account)
            if state is None:
                items.append(_account_item(SYSTEM_STATE_MISSING, account))
            else:
                if state.emergency_run_id is not None:
                    items.append(_account_item(EMERGENCY_STOP, account))
                if state.risk_status != "NORMAL":
                    items.append(_account_item(state.risk_status, account, state.risk_status_changed_at_ms))
            try:
                await load_risk_limits(session, account)
            except RiskConfigMissing:
                items.append(_account_item(RISK_CONFIG, account))
            except ValueError:  # зіпсовані `params` — `ValidationError`, як у gate; виправляє екран «Ризики»
                items.append(_account_item(RISK_CONFIG_INVALID, account))
    return items


def reconcile_stale(last_reconcile_at_ms: int | None, now_ms: int, max_age_s: int) -> bool:
    """Правило `RiskGate` п. 6: звірки не було або вона старша за `max_reconcile_age_s`."""
    return last_reconcile_at_ms is None or now_ms - last_reconcile_at_ms > max_age_s * 1000


@dataclass(frozen=True, slots=True)
class BotRow:
    id: uuid.UUID
    account_id: uuid.UUID
    mode: str
    symbol: str
    timeframe: str
    status: str
    pause_reasons: tuple[str, ...]
    model_version: str | None
    updated_at_ms: int
    pending_model_version: str | None = None


async def _own_bots(session: AsyncSession, own: Mapping[uuid.UUID, Account]) -> list[BotRow]:
    rows = (
        await session.execute(
            select(
                Bot.id,
                Bot.account_id,
                Bot.mode,
                Bot.symbol,
                Bot.timeframe,
                Bot.status,
                Bot.pause_reasons,
                Bot.model_version,
                Bot.updated_at_ms,
                Bot.pending_model_version,
            )
            .where(Bot.account_id.in_(list(own)))
            .order_by(Bot.symbol, Bot.id)
        )
    ).all()
    return [
        BotRow(
            row.id,
            row.account_id,
            row.mode,
            row.symbol,
            row.timeframe,
            row.status,
            tuple(row.pause_reasons),
            row.model_version,
            row.updated_at_ms,
            row.pending_model_version,
        )
        for row in rows
    ]


def bot_items(
    bot: BotRow, *, now_ms: int, emergency_active: bool, last_reconcile_at_ms: int | None, max_reconcile_age_s: int
) -> list[Found]:
    """Пункти одного бота. Розібрано кожен `BOT_STATUSES`; невідомий статус теж дає пункт."""

    def found(code: str, since_ms: int | None = None) -> Found:
        return Found(code, "bot", str(bot.id), bot.account_id, None, bot.symbol, since_ms)

    if bot.status == "STOPPED":
        return [found(reason) for reason in bot.pause_reasons if reason in STOPPED_BOT_REASONS]
    items: list[Found] = []
    match bot.status:
        case "RUNNING" | "PAUSED":
            pass  # про паузу кажуть самі причини
        case "STARTING":
            if now_ms - bot.updated_at_ms > BOT_START_LIMIT_MS:
                items.append(found(bot.status, bot.updated_at_ms))
        case "RECONCILING":
            if reconcile_stale(last_reconcile_at_ms, now_ms, max_reconcile_age_s):
                items.append(found(bot.status, last_reconcile_at_ms))
        case "EMERGENCY_STOP":
            # Активний запуск акаунта вже є пунктом `risk`; без нього бот лишився зупиненим сам (рішення 0031 п. 9).
            if not emergency_active:
                items.append(found(bot.status, bot.updated_at_ms))
        case _:  # `ERROR` і будь-який статус, якого цей код не знає
            items.append(found(bot.status, bot.updated_at_ms))
    return items + [found(reason) for reason in bot.pause_reasons]


async def _swap_overdue(session: AsyncSession, bot: BotRow, *, now_ms: int, started_ms: int) -> Found | None:
    """Призначену модель не застосовано, хоча вже було коли (`model_swap_failed`, `model_swap_stuck` — раз на серію).

    Досить однієї з умов:

    1. Угода (відкрита чи закрита) за сигналом межі після запиту людини: `MODEL_SWAP` іде перед входом того самого
       проходу (`BotLoop._candle_steps`), тож заміну пропущено, а угода — на старій моделі. Межа сигналу, а не
       `opened_at_ms`: лімітний вхід, поставлений до запиту, виконується й пізніше. `requested_at_ms` — початок
       команди, а pending видно з її коміту, тож межа менш ніж за `SETTLE_GRACE_MS` після запиту не доказ.
    2. Бот вільний, а заміни немає: умови в БД — ті самі, що відкладають процедуру (`ModelSwap._db_blocker`,
       однаковість — тест). Відлік — від найпізнішого із запиту, закриття останньої угоди й старту цього процесу (без
       процесу міняти нікому); пункт — після двох закритих свічок і `SETTLE_GRACE_MS`.
    """
    if bot.pending_model_version is None or bot.status not in ("RUNNING", "PAUSED"):
        return None
    requested = await session.scalar(
        select(func.max(BotModelSwap.requested_at_ms)).where(BotModelSwap.bot_id == bot.id)
    )
    overdue = Found(MODEL_SWAP_OVERDUE, "bot", str(bot.id), bot.account_id, None, bot.symbol, requested)
    if requested is not None:
        traded = (
            select(Position.id)
            .join(Signal, Signal.id == Position.signal_id)
            .where(Position.bot_id == bot.id, Signal.entry_candle_open_time_ms > requested + SETTLE_GRACE_MS)
        )
        if await session.scalar(select(traded.exists())):
            return overdue
    in_position = select(Position.id).where(Position.bot_id == bot.id, Position.status == "OPEN")
    in_flight = select(Order.id).where(
        Order.bot_id == bot.id,
        Order.state.not_in(ORDER_TERMINAL_STATES)
        | (Order.reduce_only.is_(False) & (Order.filled_qty > 0) & Order.position_id.is_(None)),
    )
    if await session.scalar(select(in_position.exists() | in_flight.exists())):
        return None
    closed = await session.scalar(select(func.max(Position.closed_at_ms)).where(Position.bot_id == bot.id))
    bar = _duration_ms(bot.timeframe)
    if bar is not None:  # інакше межу не порахувати: краще зайвий пункт, ніж мовчання
        since = max(started_ms, requested or 0, closed or 0)
        if now_ms <= (since // bar + 2) * bar + SETTLE_GRACE_MS:
            return None
    return overdue


async def read_bots(scope: Scope) -> list[Found]:
    async with scope.session() as session:
        states = await _states(session, scope.own)
        bots = await _own_bots(session, scope.own)
        swaps = [
            await _swap_overdue(session, bot, now_ms=scope.now_ms, started_ms=scope.ctx.started_ms) for bot in bots
        ]
    items: list[Found] = [swap for swap in swaps if swap is not None]
    for bot in bots:
        state = states.get(bot.account_id)
        items += bot_items(
            bot,
            now_ms=scope.now_ms,
            emergency_active=state is not None and state.emergency_run_id is not None,
            last_reconcile_at_ms=None if state is None else state.last_reconcile_at_ms,
            max_reconcile_age_s=scope.ctx.settings.max_reconcile_age_s,
        )
    return items


async def read_entry_blocks(scope: Scope) -> list[Found]:
    """Що ще закрило б входи працюючих ботів: у gate — звірка, знімок капіталу, правила інструмента; у циклі бота —
    неоцінена угода (`CORRIDOR_PENDING`). Звірка перевіряється й там, де ботів уже немає, а позиція ще відкрита."""
    trading, settings, now = scope.trading, scope.ctx.settings, scope.now_ms
    items: list[Found] = []
    async with scope.session() as session:
        bots = [bot for bot in await _own_bots(session, scope.own) if bot.status != "STOPPED"]
        states = await _states(session, scope.own)
        with_bots = {bot.account_id for bot in bots}
        with_positions = set(
            await session.scalars(
                select(Position.account_id)
                .where(Position.account_id.in_(list(scope.own)), Position.status == "OPEN")
                .distinct()
            )
        )
        for account in sorted(with_bots | with_positions):
            state = states.get(account)
            last = None if state is None else state.last_reconcile_at_ms
            if account not in trading.assembled or not trading.reconcile_confirmed(account):
                items.append(_account_item(RECONCILE_NOT_CONFIRMED, account))
            if reconcile_stale(last, now, settings.max_reconcile_age_s):
                items.append(_account_item(RECONCILE_STALE, account, last))
            if account not in with_bots:
                continue  # знімок капіталу потрібен лише для нових входів
            snapshot = await session.scalar(
                select(EquitySnapshot)
                .where(EquitySnapshot.account_id == account)
                .order_by(EquitySnapshot.ts_ms.desc())
                .limit(1)
            )
            if equity_snapshot_stale(snapshot, now, settings.equity_snapshot_max_age_s):
                since = None if snapshot is None else snapshot.ts_ms
                items.append(_account_item(EQUITY_SNAPSHOT_STALE, account, since))
        for bot in bots:
            if await _corridor_pending(session, bot, now):
                items.append(Found(CORRIDOR_PENDING, "bot", str(bot.id), bot.account_id, None, bot.symbol))
            row = await session.get(Instrument, (_EXCHANGE, bot.mode, bot.symbol))
            block = entry_block(
                status=None if row is None else row.status,
                updated_at_ms=None if row is None else row.updated_at_ms,
                funding_interval_min=None if row is None else row.funding_interval_min,
                rejected_at_ms=await rules_rejected_at_ms(
                    session,
                    account_id=bot.account_id,
                    mode=bot.mode,
                    symbol=bot.symbol,
                    since_ms=None if row is None else row.updated_at_ms,
                ),
                now_ms_value=now,
            )
            if block is None or (block is InstrumentEntryBlock.NOT_TRADABLE and str(block) in bot.pause_reasons):
                continue
            items.append(Found(str(block), "bot", str(bot.id), bot.account_id, None, bot.symbol))
    return items


async def _corridor_pending(session: AsyncSession, bot: BotRow, now_ms: int) -> bool:
    """Чи цикл бота відмовив би у вході з `CORRIDOR_PENDING`, хоча угоду вже мали оцінити.

    Оцінка йде на першій закритій свічці після угоди, тож до неї (і ще `SETTLE_GRACE_MS`) неоцінена угода — штатний
    стан. Досить останньої закритої позиції: поки є неоцінена угода, нових входів бот не робить. `ERROR` і
    `EMERGENCY_STOP` — уже пункти самі, а свічок такий бот може не обробляти.
    """
    if bot.status in ("ERROR", "EMERGENCY_STOP") or not await has_unevaluated_trades(session, bot.id):
        return False
    closed = await session.scalar(select(func.max(Position.closed_at_ms)).where(Position.bot_id == bot.id))
    bar = _duration_ms(bot.timeframe)
    if closed is None or bar is None:
        return True  # коли мали оцінити, не порахувати
    next_close = -(-closed // bar) * bar
    return now_ms > next_close + SETTLE_GRACE_MS


def equity_snapshot_stale(snapshot: EquitySnapshot | None, now_ms: int, max_age_s: int) -> bool:
    """Правило `RiskGate` (`_snapshot` і п. 6): знімка немає, він учорашній чи старий або якорі не додатні."""
    return (
        snapshot is None
        or snapshot.ts_ms < utc_day_start_ms(now_ms)
        or snapshot.peak_equity <= 0
        or snapshot.day_start_equity <= 0
        or now_ms - snapshot.ts_ms > max_age_s * 1000
    )


async def read_entry_gaps(scope: Scope) -> list[Found]:
    """Прогалини, з якими gate не пустить вхід на наступній годинній свічці (T4.9): та сама функція й ті самі вікна.

    Моделі бота чи її рядка немає, вікно не порахувати — `gap_check_failed`: не знаємо, чи є прогалина. Функція
    повертає одну найстарішу прогалину бота, а не всі.
    """
    entry_open = scope.now_ms - scope.now_ms % _HOUR_MS + _HOUR_MS
    items: list[Found] = []
    async with scope.session() as session:
        bots = [bot for bot in await _own_bots(session, scope.own) if bot.status != "STOPPED"]
        versions = {bot.model_version for bot in bots if bot.model_version is not None}
        models = await session.execute(
            select(ModelArtifact.model_version, ModelArtifact.metadata_json).where(
                ModelArtifact.model_version.in_(list(versions))
            )
        )
        metadata = {row.model_version: row.metadata_json for row in models.all()}
        for bot in bots:
            if bot.model_version is None or bot.model_version not in metadata:
                raise SourceFailed("gap_check_failed")
            try:
                windows = entry_gap_windows(metadata[bot.model_version], entry_open)
            except ValueError as exc:
                raise SourceFailed("gap_check_failed") from exc
            gap = await blocking_entry_gap(session, exchange=_EXCHANGE, symbol=bot.symbol, windows=windows)
            if gap is not None:
                items.append(Found(gap[1], "bot", str(bot.id), bot.account_id, None, bot.symbol))
    return items


async def read_keys(scope: Scope) -> list[Found]:
    """Допуск ключів своїх акаунтів; чужий не тестовий акаунт — один пункт; свій Live без dead-man's switch."""
    if scope.host_id is None:
        raise SourceFailed("host_id_missing")
    items: list[Found] = []
    for status in await scope.ctx.key_statuses():
        account = status.account_id
        if status.allowed_host_id != scope.host_id:
            if status.mode not in TEST_ACCOUNT_MODES:
                items.append(_account_item(TradingBlock.HOST_ID_MISMATCH.value, account))
            continue
        if status.block is TradingBlock.KEY_CHECK and status.key_check_result not in (None, KeyCheckResult.OK):
            items.append(_account_item(str(status.key_check_result), account, status.key_check_at_ms))
        elif status.block is not None:
            items.append(_account_item(status.block.value, account))
        no_heartbeat = scope.ctx.heartbeat is None and scope.ctx.settings.heartbeat_url is None
        if status.mode not in TEST_ACCOUNT_MODES and no_heartbeat:
            items.append(_account_item(LIVE_WITHOUT_HEARTBEAT, account))
    return items


async def read_processes(scope: Scope) -> list[Found]:
    """Воркер — `WARNING`, колектор — `INFO`: без нього лише не пишуться ліквідації."""
    items: list[Found] = []
    async with scope.session() as session:
        for info in await load_processes(session):
            collector = info.role == "collector"
            if info.state == "NOT_RUNNING":
                code = COLLECTOR_NOT_RUNNING if collector else WORKER_NOT_RUNNING
                items.append(Found(code, "process", info.role, name=info.role))
            elif info.state != "RUNNING":
                items.append(
                    Found(
                        info.reason or info.state,
                        "process",
                        info.role,
                        name=info.role,
                        since_ms=info.since_ms,
                        severity="INFO" if collector else None,
                    )
                )
            elif info.job_kinds is not None:
                unknown = await queued_unknown_kinds(session, info.job_kinds)
                if unknown:
                    items.append(Found(QUEUED_UNKNOWN_KIND, "process", info.role, name=info.role, count=len(unknown)))
    return items


def candles_late(*, now_ms: int, last_open_ms: int, timeframe_ms: int, backfill_interval_s: int) -> bool:
    """Чи запізнилася перша **відсутня** свічка: від її закриття минуло більше за прохід докачування і запас.

    Відлік від закриття, а не від межі години: ряд, що стоїть кілька годин, лишається пунктом і на 0-й хвилині.
    """
    missing_closed_at = last_open_ms + 2 * timeframe_ms
    return now_ms - missing_closed_at > backfill_interval_s * 1000 + BOT_CANDLE_MARGIN_MS


async def read_data_delay(scope: Scope) -> list[Found]:
    """Свічки не зупинених ботів — лише ряди, які цей комп'ютер докачує (`TradingRuntime._refresh_instruments_if_due`:
    символи своїх ботів Demo/Live і `RESEARCH_SYMBOLS`); Testnet-символ поза ними не качається свідомо (0044)."""
    settings = scope.ctx.settings
    items: list[Found] = []
    async with scope.session() as session:
        bots = await _own_bots(session, scope.own)
        synced = {bot.symbol for bot in bots if stores_candles(ExchangeMode(bot.mode))} | set(settings.research_symbols)
        series = sorted({(b.symbol, b.timeframe) for b in bots if b.status != "STOPPED" and b.symbol in synced})
        stored = await latest_open_times(session, series)
    for symbol, timeframe in series:
        last = stored.get((symbol, timeframe))
        duration = _duration_ms(timeframe)
        item_id = f"{symbol}:{timeframe}"
        if last is None or duration is None:
            items.append(Found(DATA_MISSING, "series", item_id, name=timeframe, symbol=symbol))
        elif candles_late(
            now_ms=scope.now_ms,
            last_open_ms=last,
            timeframe_ms=duration,
            backfill_interval_s=settings.backfill_interval_s,
        ):
            since = last + 2 * duration
            items.append(Found(DATA_DELAY, "series", item_id, name=timeframe, symbol=symbol, since_ms=since))
    return items


def _duration_ms(timeframe: str) -> int | None:
    try:
        return Timeframe(timeframe).duration_ms
    except ValueError:
        return None


async def read_jobs(scope: Scope) -> list[Found]:
    """Зірвані за останню добу, разом за видом і помилкою. Пізніший успіх пункту не гасить: він міг бути іншим."""
    async with scope.session() as session:
        rows = (
            await session.execute(
                select(
                    Job.kind,
                    Job.error,
                    func.count().label("total"),
                    func.max(Job.finished_at_ms).label("last"),
                )
                .where(Job.status == "FAILED", Job.finished_at_ms >= scope.now_ms - DAY_MS)
                .group_by(Job.kind, Job.error)
            )
        ).all()
    return [
        Found(
            row.error or "UNKNOWN_ERROR",
            "job",
            f"{row.kind}:{row.error}",
            name=row.kind,
            since_ms=row.last,
            count=row.total,
        )
        for row in rows
    ]


# Спершу пам'ять процесу: зависла БД не ховає ні сповіщень, ні погіршеного захисту (рішення 0075 п. 2).
MEMORY_READERS: Final[dict[SourceId, Reader]] = {
    "alerts": read_alerts,
    "liveness": read_liveness_items,
    "clock": read_clock,
    "protection": read_protection,
}
# Послідовно, спершу гроші: повільні задачі не відбирають час у позицій.
DB_READERS: Final[dict[SourceId, Reader]] = {
    "positions": read_positions,
    "orders": read_orders,
    "risk": read_risk,
    "bots": read_bots,
    "entry_blocks": read_entry_blocks,
    "entry_gaps": read_entry_gaps,
    "keys": read_keys,
    "processes": read_processes,
    "data_delay": read_data_delay,
    "jobs": read_jobs,
}
