"""Команди людини над ботом: старт, пауза, зняття `MANUAL`, зупинка (T5.1), pending-модель (T5.4), ручне зняття причин
паузи «лише вручну» (T6.2). ТЗ §5.4.1, §6, §14.

Документ блоку — `docs/architecture/b2-bot.md` §3–4. HTTP — `app/api/bots.py` (T6.1), підтвердження Live людиною —
`app/api/confirm.py` (T6.2, рішення 0054); тут доменні операції, які кличе будь-хто (API, скрипт, тест) — тож
умови безпеки перевіряє сама операція, а не викликач. Статус пише лише `app/trading/bot_status.py` (OCC за
`bots.version`). Відмова — `BotControlRefused` з кодом причини: стан не змінено,
причина йде в лог і у відповідь.

**Старт** (`start_bot`, `STOPPED → STARTING`; далі в `RUNNING`/`PAUSED` бота виводить лише звірка) — усі умови:
1. бот `STOPPED`, `model_version` задано;
2. допуск акаунта порожній (`account_trading_block`: акаунт цього `HOST_ID`, ключ перевірено цим процесом, ТЗ §6.4,
   §14) і акаунт зібраний цим процесом (`assembled`: інакше `STARTING` ніколи не вийде зі звірки);
3. немає активного (не `RELEASED`) запуску Emergency Stop і `risk_status ≠ HALTED`;
4. модель придатна для режиму (`require_model_for_start`: Live — `APPROVED`, Demo/Testnet — ще `CANDIDATE` і
   механічний артефакт `MECHANICAL`, рішення 0065) і файли збігаються з БД (`load_registered_model`); збій — відмова
   лише цього бота. Символ і таймфрейм моделі — ті самі, що в бота (`require_model_market`, інакше
   `model_market_differs`, T5.19). Спробу моделі позначено недійсною — `trial_invalidated` (рішення 0077; так само для
   pending і відкату). Дані моделі мають бути на ринку режиму:
   поза mainnet модель на ліквідаціях не стартує (`liquidations_unavailable_for_mode`, рішення 0044 — колектор слухає
   лише mainnet, REST історії ліквідацій не віддає);
5. на символі немає іншого не-`STOPPED` бота (ТЗ §6.2; остаточно — `uq_bots_account_id_symbol_active`);
5а. модель не на паузі дрейфу: останній рядок `drift_checks` моделі не `paused` (`drift_paused`, рішення 0049 п. 12,
   T6.2; `app/trading/drift_guard.py`);
6. Live — `confirm_audit_id`: підтверджений запис `audit_log` `bot.start.live` цього бота (`bot_id`, той самий
   акаунт) і моделі (`target`), не старший `LIVE_START_CONFIRM_MAX_AGE_MS`, ще не використаний (`bot_starts`,
   `UNIQUE (confirmed_audit_id)`; удруге перевіряє тригер БД). Передане чуже підтвердження в Demo/Testnet — теж
   відмова (не мовчазне ігнорування).
Запис — одна транзакція в порядку Б1 §8 (рядок бота → `system_state`), перед яким — advisory lock дрейфу моделі
(`lock_model_drift`, першим, як у щоденній перевірці) і повторна перевірка п. 5а: рядок `bot_starts` (на верхньому рівні
транзакції) → OCC `STOPPED → STARTING` → повторні перевірки під блокуванням рядка бота (модель бота та сама, у бота
немає власної `OPEN`-позиції чи живого ордера, статус і ринок моделі) → `system_state FOR SHARE` (Emergency Stop і
`HALTED` могли з'явитися після першого читання) → `RESTRICTED` одразу дописує `DAILY_LOSS` (не чекати знімка; знімає
монітор, коли акаунт `NORMAL`). Блокування чекає не довше `COMMAND_LOCK_TIMEOUT_MS` (довше — `locked`).
**БД — другий рубіж:** гард `ctb_bot_start_guard` (міграція 0012) не випускає бота зі `STOPPED` в активний статус
без рядка `bot_starts` цієї самої транзакції, а тригер на `bot_starts` — Live без свіжого (за часом БД) одноразового
підтвердження цього бота й моделі. Час свіжості в коді — лише годинник процесу, не параметр викликача.

**Ручна пауза / зняття `MANUAL` / зупинка** — `pause_bot`, `resume_bot` (`PAUSED → RUNNING` лише при порожньому
допуску акаунта), `stop_bot` (не з `EMERGENCY_STOP`; з `ERROR` — не поки є `SUBMITTING`/`SUBMISSION_UNKNOWN`;
відкриту позицію чи живий ордер тримає тригер `ctb_bots_guard`, операція позицію не закриває).

**Pending-модель** (T5.4 1/3, ТЗ §5.4.1, рішення 0047) — `set_pending_model`, `rollback_model` (pending ←
`previous_model_version`), `clear_pending_model`. Модель бота змінює лише процедура `MODEL_SWAP` на межі свічки без
позиції (T5.4 2/3). Live — одноразове свіже підтвердження `bot.model.swap.live` цього бота й нової моделі
(`bot_model_swaps`); БД — другий рубіж (`ctb_bot_model_guard`, міграція 0014). Зупиненому боту pending не
призначається (`stopped`), а зупинка (`stop_bot`, як і будь-який перехід у `STOPPED`) його очищає: pending не
переживає новий старт (рішення власника 2026-12-03, доповнення 0047; CHECK `ck_bots_stopped_has_no_pending`, міграція
0015). Цільова модель на паузі дрейфу pending не стає (`drift_paused`; лок дрейфу цільової моделі — першим у записі,
рев'ю T6.2): інакше `MODEL_SWAP` обходив би п. 12 рішення 0049.

**Ручне зняття причини «лише вручну»** (T6.2) — `release_pause_reason`: `DRIFT`, `MODEL_UNDERPERFORMS`,
`UNKNOWN_POSITION`, `FOREIGN_HOST_ORDERS` (ТЗ §6.1). `DRIFT` — не поки модель на паузі дрейфу (той самий лок і та сама
перевірка, що в старті). Live — свіже підтвердження `bot.pause_reason.release.live` з `target` =
`<причина>@<bots.version>` (тригера БД немає; одноразовість дає `bots.version`). `RUNNING` — лише при порожньому
допуску акаунта. Вихід з `ERROR` — `stop_bot`.

Лог — після коміту (відкат не лишає запису про статус, якого в БД немає).
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, field
from typing import Any, Final

from sqlalchemy import and_, insert, or_, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.models import (
    AUDIT_ACTION_BOT_MODEL_SWAP_LIVE,
    AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE,
    AUDIT_ACTION_BOT_START_LIVE,
    AuditLog,
)
from app.core.clock import CLOCK_DRIFT_LIMIT_MS, now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.exchange.accounts import account_trading_block
from app.exchange.bybit import ExchangeMode
from app.ml.artifacts import (
    ArtifactError,
    ModelMarketDiffers,
    load_registered_model,
    refusal_reason,
    require_model_for_start,
    require_model_market,
)
from app.ml.models import ModelArtifact
from app.risk.models import EmergencyRun, SystemState
from app.trading.bot_data import mode_data_refusal, model_data_sources
from app.trading.bot_status import (
    MANUAL_RELEASE_REASONS,
    BotCommandRefused,
    BotStatusChange,
    add_pause_reason,
    clear_pending_model_row,
    mark_bot_start,
    mark_bot_stop,
    mark_manual_pause,
    mark_manual_resume,
    mark_reason_released,
    write_pending_model,
)
from app.trading.drift_guard import latest_drift_pause, lock_model_drift
from app.trading.models import ORDER_TERMINAL_STATES, Bot, BotModelSwap, BotStart, Order, Position
from app.trading.order_state import UNRESOLVED_SUBMISSION_STATES

__all__ = [
    "COMMAND_LOCK_TIMEOUT_MS",
    "LIVE_START_CONFIRM_MAX_AGE_MS",
    "NO_PENDING_STATUSES",
    "BotControlRefused",
    "BotStarted",
    "ModelLoader",
    "PendingModelChange",
    "clear_pending_model",
    "pause_bot",
    "release_confirmation_target",
    "release_pause_reason",
    "resume_bot",
    "rollback_model",
    "set_pending_model",
    "start_bot",
    "stop_bot",
]

_LOG = get_logger(__name__)

# Свіжість підтвердження старту Live (рішення власника 2026-11-27): старіше — відмова. Те саме число — у тригері
# міграції 0012 (тест звіряє).
LIVE_START_CONFIRM_MAX_AGE_MS: Final = 600_000
# Скільки команда чекає на блокування рядка бота чи `system_state` (мс); довше — `locked`.
COMMAND_LOCK_TIMEOUT_MS: Final = 5_000
_LOCK_NOT_AVAILABLE: Final = "55P03"
_SYMBOL_INDEX: Final = "uq_bots_account_id_symbol_active"
_START_GUARD: Final = "requires a bot_starts row"

ModelLoader = Callable[[AsyncSession, str], Awaitable[object]]


class BotControlRefused(Exception):
    """Команду відхилено; стан бота не змінено. `reason` — код для логу й відповіді, `details` — без секретів."""

    def __init__(self, command: str, reason: str, details: Mapping[str, Any] | None = None) -> None:
        super().__init__(f"{command}: {reason}")
        self.command = command
        self.reason = reason
        self.details: dict[str, Any] = dict(details or {})


@dataclass(frozen=True, slots=True)
class BotStarted:
    """Записаний старт: зміна статусу, рядок `bot_starts`, чи дописано `DAILY_LOSS` (акаунт `RESTRICTED`)."""

    change: BotStatusChange
    start_id: int
    daily_loss: bool
    reasons_after: tuple[str, ...] = field(default=())


@dataclass(frozen=True, slots=True)
class _BotRow:
    account_id: uuid.UUID
    mode: str
    symbol: str
    timeframe: str
    status: str
    model_version: str | None


async def _bot_row(session: AsyncSession, bot_id: uuid.UUID) -> _BotRow | None:
    row = (
        await session.execute(
            select(Bot.account_id, Bot.mode, Bot.symbol, Bot.timeframe, Bot.status, Bot.model_version).where(
                Bot.id == bot_id
            )
        )
    ).one_or_none()
    if row is None:
        return None
    return _BotRow(
        account_id=row.account_id,
        mode=row.mode,
        symbol=row.symbol,
        timeframe=row.timeframe,
        status=row.status,
        model_version=row.model_version,
    )


async def _set_lock_timeout(session: AsyncSession) -> None:
    await session.execute(text(f"SET LOCAL lock_timeout = {COMMAND_LOCK_TIMEOUT_MS}"))


def _locked(exc: DBAPIError) -> bool:
    return getattr(exc.orig, "sqlstate", None) == _LOCK_NOT_AVAILABLE


def _refuse(command: str, bot_id: uuid.UUID, reason: str, **details: Any) -> BotControlRefused:
    _LOG.warning("bot_command_refused", command=command, bot_id=str(bot_id), reason=reason, **details)
    return BotControlRefused(command, reason, details)


# --- старт ---


async def start_bot(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    *,
    settings: Settings,
    checked_since_ms: int,
    assembled: Collection[uuid.UUID],
    confirm_audit_id: int | None = None,
    model_loader: ModelLoader = load_registered_model,
) -> BotStarted:
    """Старт бота людиною: `STOPPED → STARTING` за всіх умов модуля, інакше `BotControlRefused` і бот `STOPPED`.

    `checked_since_ms` — старт роботи торгового процесу (межа «ключ перевірено цим процесом», та сама, що для
    `GET /system/keys`); `assembled` — акаунти, які цей процес зібрав (адаптер, потік, захист, звірки).
    `model_loader` — `load_registered_model` (підміна — лише в тестах, на межі файлів артефакту).
    """
    if not isinstance(bot_id, uuid.UUID):
        raise TypeError("bot_id має бути UUID")
    if confirm_audit_id is not None and (type(confirm_audit_id) is not int or confirm_audit_id <= 0):
        raise ValueError("confirm_audit_id має бути додатний int")
    # Час — лише годинник процесу (не параметр викликача): від нього рахується свіжість підтвердження і
    # `started_at_ms`. Тригер БД перевіряє свіжість ще й за часом БД.
    current = now_ms()
    command = "start"
    async with sessions() as session:
        bot = await _bot_row(session, bot_id)
        if bot is None:
            raise _refuse(command, bot_id, "bot_not_found")
        if bot.status != "STOPPED":
            raise _refuse(command, bot_id, "not_stopped", status=bot.status)
        if bot.model_version is None:
            raise _refuse(command, bot_id, "no_model")
        model_version = bot.model_version
        block = await account_trading_block(
            session, bot.account_id, settings=settings, checked_since_ms=checked_since_ms
        )
        if block is not None:
            raise _refuse(command, bot_id, "trading_blocked", account_id=str(bot.account_id), block=block.value)
        if bot.account_id not in assembled:
            raise _refuse(command, bot_id, "account_not_assembled", account_id=str(bot.account_id))
        await _check_risk_state(session, bot.account_id, command=command, bot_id=bot_id, lock=False)
        busy = await session.scalar(
            select(Bot.id).where(
                Bot.account_id == bot.account_id, Bot.symbol == bot.symbol, Bot.status != "STOPPED", Bot.id != bot_id
            )
        )
        if busy is not None:
            raise _refuse(command, bot_id, "symbol_busy", symbol=bot.symbol, other_bot_id=str(busy))
        await _check_confirmation(
            session,
            bot_id=bot_id,
            bot=bot,
            model_version=model_version,
            confirm_audit_id=confirm_audit_id,
            current_ms=current,
        )
        await _check_model(
            session, command=command, bot_id=bot_id, model_version=model_version, bot=bot, loader=model_loader
        )
        await _check_drift(session, command=command, bot_id=bot_id, model_version=model_version)
    started = await _write_start(
        sessions,
        bot_id,
        bot=bot,
        model_version=model_version,
        confirm_audit_id=confirm_audit_id,
        current_ms=current,
    )
    _LOG.info(
        "bot_started",
        bot_id=str(bot_id),
        account_id=str(bot.account_id),
        symbol=bot.symbol,
        mode=bot.mode,
        model_version=model_version,
        start_id=started.start_id,
        confirmed_audit_id=confirm_audit_id,
        status=started.change.status_after,
        pause_reasons=list(started.reasons_after),
        daily_loss=started.daily_loss,
    )
    return started


async def _check_risk_state(
    session: AsyncSession, account_id: uuid.UUID, *, command: str, bot_id: uuid.UUID, lock: bool
) -> str:
    """Emergency Stop не активний і акаунт не `HALTED`; повертає `risk_status`. `lock` — `FOR SHARE` у транзакції
    запису (порядок Б1 §8: рядок бота вже взято, далі `system_state`)."""
    stmt = select(SystemState.risk_status, SystemState.emergency_run_id).where(SystemState.account_id == account_id)
    if lock:
        stmt = stmt.with_for_update(read=True)
    state = (await session.execute(stmt)).one_or_none()
    if state is None:
        # Рядок `system_state` створює тригер разом з акаунтом (міграція 0010): його відсутність — невизначеність.
        raise _refuse(command, bot_id, "risk_state_missing", account_id=str(account_id))
    active_run = await session.scalar(
        select(EmergencyRun.id).where(EmergencyRun.account_id == account_id, EmergencyRun.status != "RELEASED")
    )
    if state.emergency_run_id is not None or active_run is not None:
        run = state.emergency_run_id or active_run
        raise _refuse(command, bot_id, "emergency_active", account_id=str(account_id), run_id=str(run))
    if state.risk_status == "HALTED":
        raise _refuse(command, bot_id, "risk_halted", account_id=str(account_id))
    return str(state.risk_status)


async def _check_model(
    session: AsyncSession, *, command: str, bot_id: uuid.UUID, model_version: str, bot: _BotRow, loader: ModelLoader
) -> None:
    """Модель торгує в режимі бота (`require_model_for_start`: Live — `APPROVED`, Demo/Testnet — ще `CANDIDATE`,
    `MECHANICAL`), навчена для його символу й таймфрейму (`_check_model_market`), файли збігаються з БД (`loader` =
    `load_registered_model`) і її дані є на ринку режиму. Інакше — відмова лише цієї
    команди: захист, звірку й інших ботів акаунта це не зупиняє."""
    try:
        await require_model_for_start(session, model_version=model_version, mode=bot.mode)
        await _check_model_market(session, command=command, bot_id=bot_id, model_version=model_version, bot=bot)
        loaded = await loader(session, model_version)
        metadata = getattr(loaded, "metadata", None)
        if not isinstance(metadata, Mapping):
            raise ArtifactError("завантажена модель без метаданих")
        sources = model_data_sources(metadata)
    except (ArtifactError, OSError, ValueError) as exc:
        # `ModelNotTradable` — підклас `ArtifactError`; спроба моделі недійсна — `trial_invalidated` (рішення 0077).
        raise _refuse(
            command, bot_id, refusal_reason(exc), model_version=model_version, error_type=type(exc).__name__
        ) from exc
    # Дані моделі мають існувати на ринку режиму: ліквідацій поза mainnet немає (рішення 0044).
    data_refusal = mode_data_refusal(ExchangeMode(bot.mode), sources)
    if data_refusal is not None:
        raise _refuse(command, bot_id, data_refusal, model_version=model_version, mode=bot.mode)


async def _check_model_market(
    session: AsyncSession, *, command: str, bot_id: uuid.UUID, model_version: str, bot: _BotRow
) -> None:
    """Символ і таймфрейм моделі — ті самі, що в бота (T5.19). Інакше gate мовчки відхиляв би кожен сигнал."""
    try:
        await require_model_market(session, model_version=model_version, symbol=bot.symbol, timeframe=bot.timeframe)
    except ModelMarketDiffers as exc:
        raise _refuse(
            command,
            bot_id,
            "model_market_differs",
            model_version=model_version,
            field=exc.field,
            model_value=exc.model_value,
            bot_value=exc.bot_value,
        ) from exc


async def _check_drift(session: AsyncSession, *, command: str, bot_id: uuid.UUID, model_version: str) -> None:
    """Серія drift моделі триває (останній рядок `drift_checks` — `paused`): бот не стартує і `DRIFT` не знімається
    (рішення 0049 п. 12, `app/trading/drift_guard.py`)."""
    pause = await latest_drift_pause(session, model_version)
    if pause is not None:
        raise _refuse(
            command,
            bot_id,
            "drift_paused",
            model_version=model_version,
            pause_cause=pause.cause,
            day_ms=pause.day_ms,
        )


async def _check_confirmation(
    session: AsyncSession,
    *,
    bot_id: uuid.UUID,
    bot: _BotRow,
    model_version: str,
    confirm_audit_id: int | None,
    current_ms: int,
    command: str = "start",
    action: str = AUDIT_ACTION_BOT_START_LIVE,
    used_by: Any = BotStart.confirmed_audit_id,
) -> None:
    """Підтвердження Live (`action`) цього бота, акаунта й моделі, свіже за годинником процесу і ще не використане
    (`used_by` — колонка `confirmed_audit_id` таблиці, що його споживає). Demo/Testnet без підтвердження — так;
    передане чуже — однаково відмова."""
    if confirm_audit_id is None:
        if bot.mode == "live":
            raise _refuse(command, bot_id, "confirmation_required")
        return
    audit = (
        await session.execute(
            select(
                AuditLog.action,
                AuditLog.confirmed,
                AuditLog.bot_id,
                AuditLog.account_id,
                AuditLog.target,
                AuditLog.ts_ms,
            ).where(AuditLog.id == confirm_audit_id)
        )
    ).one_or_none()
    used = await session.scalar(select(used_by).where(used_by == confirm_audit_id))
    if (
        audit is None
        or audit.action != action
        or not audit.confirmed
        or audit.bot_id != bot_id
        or audit.account_id != bot.account_id
        or audit.target != model_version
        or audit.ts_ms < current_ms - LIVE_START_CONFIRM_MAX_AGE_MS
        or audit.ts_ms > current_ms + CLOCK_DRIFT_LIMIT_MS
        or used is not None
    ):
        raise _refuse(command, bot_id, "confirmation_rejected", audit_id=confirm_audit_id)


async def _write_start(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    *,
    bot: _BotRow,
    model_version: str,
    confirm_audit_id: int | None,
    current_ms: int,
) -> BotStarted:
    """Транзакція старту. Порядок блокувань — advisory-лок серії drift моделі (першим, як у щоденній перевірці,
    `drift_guard`) → Б1 §8 (рядок бота → `system_state`): вставка `bot_starts` (FK бере `KEY SHARE` на бота) → OCC
    `STOPPED → STARTING` (гард `ctb_bot_start_guard` вимагає рядок `bot_starts` цієї транзакції; вставка — на верхньому
    рівні, не в savepoint) → повторні перевірки під блокуванням → `system_state FOR SHARE`."""
    command = "start"
    try:
        async with sessions() as session, session.begin():
            await _set_lock_timeout(session)
            # Після локу — свіжий останній рядок `drift_checks`: перевірка, що закомітилась між першим читанням і
            # цим місцем, тут видна, а та, що почнеться пізніше, чекає коміту старту й побачить бота активним.
            await lock_model_drift(session, model_version)
            await _check_drift(session, command=command, bot_id=bot_id, model_version=model_version)
            try:
                start_id = (
                    await session.execute(
                        insert(BotStart)
                        .values(
                            bot_id=bot_id,
                            account_id=bot.account_id,
                            mode=bot.mode,
                            model_version=model_version,
                            confirmed_audit_id=confirm_audit_id,
                            started_at_ms=current_ms,
                        )
                        .returning(BotStart.id)
                    )
                ).scalar_one()
            except IntegrityError as exc:
                # Повторне використання підтвердження (UNIQUE), чуже чи старе (тригер), Live без підтвердження (CHECK).
                raise _refuse(command, bot_id, "confirmation_rejected", audit_id=confirm_audit_id) from exc
            try:
                change = await mark_bot_start(session, bot_id, now_ms_value=current_ms)
            except BotCommandRefused as exc:
                raise _refuse(command, bot_id, "not_stopped", status=exc.status) from exc
            except IntegrityError as exc:
                if _SYMBOL_INDEX in str(exc.orig):
                    raise _refuse(command, bot_id, "symbol_busy", symbol=bot.symbol) from exc
                if _START_GUARD in str(exc.orig):
                    # Модель бота змінили після перевірки: рядок `bot_starts` несе іншу (гард `ctb_bot_start_guard`).
                    raise _refuse(command, bot_id, "bot_changed") from exc
                raise
            if change is None:  # pragma: no cover — `bot_start` змінює кожен `STOPPED`; рядок зник між читаннями
                raise _refuse(command, bot_id, "bot_not_found")
            fresh = await _bot_row(session, bot_id)
            if fresh is None or fresh.model_version != model_version:
                # Модель бота змінили між перевіркою і записом: перевіряли не ту модель (гард БД теж не пустить).
                raise _refuse(command, bot_id, "bot_changed")
            # Рядок бота вже під `FOR NO KEY UPDATE`: вставки ордерів і позицій бота (`ctb_bot_children_guard`, `FOR
            # SHARE`) чекають коміту — перевірка нижче без гонки.
            await _check_no_leftovers(session, bot_id)
            try:
                # Статус моделі міг змінитися після першої перевірки (напр. `RETIRED`): рядок моделі — `FOR SHARE` до
                # коміту (порядок: бот → модель → `system_state`; перехід статусу моделі ботів не бере).
                await session.execute(
                    select(ModelArtifact.model_version)
                    .where(ModelArtifact.model_version == model_version)
                    .with_for_update(read=True)
                )
                await require_model_for_start(session, model_version=model_version, mode=bot.mode)
                await _check_model_market(
                    session, command=command, bot_id=bot_id, model_version=model_version, bot=fresh
                )
            except ArtifactError as exc:
                raise _refuse(
                    command, bot_id, refusal_reason(exc), model_version=model_version, error_type=type(exc).__name__
                ) from exc
            risk_status = await _check_risk_state(session, bot.account_id, command=command, bot_id=bot_id, lock=True)
            daily_loss = False
            final = change
            if risk_status == "RESTRICTED":
                added = await add_pause_reason(session, bot_id, "DAILY_LOSS", now_ms_value=current_ms)
                if added is not None:
                    daily_loss = True
                    final = added
    except DBAPIError as exc:
        if isinstance(exc, IntegrityError) or not _locked(exc):
            raise
        raise _refuse(command, bot_id, "locked") from exc
    return BotStarted(change=change, start_id=int(start_id), daily_loss=daily_loss, reasons_after=final.reasons_after)


async def _check_no_leftovers(session: AsyncSession, bot_id: uuid.UUID) -> None:
    """`STOPPED`-бот із власною `OPEN`-позицією чи живим ордером (пізній fill після зупинки) не стартує: позицію
    стартова звірка переводить в `ERROR` для аналізу людиною (T4.4), а старт обійшов би цей аналіз."""
    positions = list(
        (await session.scalars(select(Position.id).where(Position.bot_id == bot_id, Position.status == "OPEN"))).all()
    )
    if positions:
        raise _refuse("start", bot_id, "position_open", positions=[str(item) for item in positions])
    orders = list(
        (
            await session.scalars(
                select(Order.id).where(
                    Order.bot_id == bot_id,
                    or_(
                        Order.state.not_in(ORDER_TERMINAL_STATES),
                        # Виконаний вхід, якому PPM ще не зв'язав позицію (той самий предикат, що в gate).
                        and_(Order.filled_qty > 0, Order.position_id.is_(None), Order.reduce_only.is_(False)),
                    ),
                )
            )
        ).all()
    )
    if orders:
        raise _refuse("start", bot_id, "orders_in_flight", orders=[str(item) for item in orders])


# --- пауза, зняття MANUAL, зупинка ---


async def pause_bot(
    sessions: async_sessionmaker[AsyncSession], bot_id: uuid.UUID, *, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Ручна пауза (`MANUAL`). Повтор нічого не змінює (`None`). `STOPPED`/`ERROR`/`EMERGENCY_STOP` — `not_active`."""
    command = "pause"
    try:
        async with sessions() as session, session.begin():
            await _set_lock_timeout(session)
            change = await mark_manual_pause(session, bot_id, now_ms_value=now_ms_value)
    except BotCommandRefused as exc:
        raise _refuse(command, bot_id, exc.reason, status=exc.status) from exc
    except DBAPIError as exc:
        if not _locked(exc):
            raise
        raise _refuse(command, bot_id, "locked") from exc
    _log_change(command, change)
    return change


async def resume_bot(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    *,
    settings: Settings,
    checked_since_ms: int,
    now_ms_value: int | None = None,
) -> BotStatusChange | None:
    """Зняти `MANUAL`. Якщо бот стає `RUNNING` — лише при порожньому допуску акаунта (`trading_blocked`, бот
    лишається `PAUSED`). Інші причини лишаються; `STARTING`/`RECONCILING` виводить звірка."""
    command = "resume"
    try:
        async with sessions() as session, session.begin():
            await _set_lock_timeout(session)
            change = await mark_manual_resume(session, bot_id, now_ms_value=now_ms_value)
            if change is not None and change.status_after == "RUNNING":
                block = await account_trading_block(
                    session, change.account_id, settings=settings, checked_since_ms=checked_since_ms
                )
                if block is not None:
                    raise _refuse(
                        command, bot_id, "trading_blocked", account_id=str(change.account_id), block=block.value
                    )
    except DBAPIError as exc:
        if not _locked(exc):
            raise
        raise _refuse(command, bot_id, "locked") from exc
    _log_change(command, change)
    return change


async def stop_bot(
    sessions: async_sessionmaker[AsyncSession], bot_id: uuid.UUID, *, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Зупинка людиною: у `STOPPED`, причини лишаються. Відкриту позицію не закриває (`position_open`); живий ордер —
    `orders_in_flight`; з `EMERGENCY_STOP` — `emergency_stop`. `STOPPED` — `None`."""
    command = "stop"
    async with sessions() as session:
        bot = await _bot_row(session, bot_id)
        if bot is None:
            raise _refuse(command, bot_id, "bot_not_found")
        if bot.status == "ERROR":
            unresolved = list(
                (
                    await session.scalars(
                        select(Order.id).where(Order.bot_id == bot_id, Order.state.in_(UNRESOLVED_SUBMISSION_STATES))
                    )
                ).all()
            )
            if unresolved:
                # Вихід з `ERROR` після ескалації — лише після розв'язання ордера (T3.3).
                raise _refuse(command, bot_id, "orders_in_flight", orders=[str(item) for item in unresolved])
    try:
        async with sessions() as session, session.begin():
            await _set_lock_timeout(session)
            change = await mark_bot_stop(session, bot_id, now_ms_value=now_ms_value)
    except BotCommandRefused as exc:
        raise _refuse(command, bot_id, exc.reason, status=exc.status) from exc
    except IntegrityError as exc:
        # `ctb_bots_guard`: відкрита позиція або нетермінальний ордер — назвати, що саме.
        raise await _stop_blocker(sessions, bot_id) from exc
    except DBAPIError as exc:
        if not _locked(exc):
            raise
        raise _refuse(command, bot_id, "locked") from exc
    _log_change(command, change)
    return change


def release_confirmation_target(reason: str, version: int) -> str:
    """`audit_log.target` підтвердження ручного зняття причини з Live-бота: причина і `bots.version` у мить
    підтвердження. Зняття змінює версію, тож підтвердження одноразове; змінений тим часом бот — нове підтвердження."""
    if type(version) is not int or version < 1:
        raise ValueError("version має бути int ≥ 1")
    return f"{reason}@{version}"


async def release_pause_reason(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    reason: str,
    *,
    settings: Settings,
    checked_since_ms: int,
    confirm_audit_id: int | None = None,
) -> BotStatusChange | None:
    """Людина знімає причину паузи «лише вручну» (ТЗ §6.1): `DRIFT`, `MODEL_UNDERPERFORMS`, `UNKNOWN_POSITION`,
    `FOREIGN_HOST_ORDERS` (`MANUAL` — `resume_bot`, решту знімають їхні власники автоматично). Причини немає —
    `None`, нічого не змінено.

    Умови, інакше `BotControlRefused` і причина лишається:
    - причина з цього переліку (`reason_not_releasable`), бот є (`bot_not_found`);
    - `DRIFT` — останній рядок `drift_checks` моделі бота не `paused` (`drift_paused`, рішення 0049 п. 12; лок серії
      моделі — першим блокуванням, як у щоденній перевірці, `drift_guard`);
    - Live — `confirm_audit_id`: підтверджений `audit_log` `bot.pause_reason.release.live` цього бота й акаунта з
      `target` = `release_confirmation_target(причина, bots.version)` (версія рядка бота під блокуванням), не старший
      `LIVE_START_CONFIRM_MAX_AGE_MS`; передане в Demo/Testnet чуже — теж відмова;
    - бот стає `RUNNING` — лише при порожньому допуску акаунта (`trading_blocked`, як `resume_bot`).
    Перевіряє сама операція (тригера БД для зняття причини немає); запис — під `FOR UPDATE` рядка бота.
    """
    if not isinstance(bot_id, uuid.UUID):
        raise TypeError("bot_id має бути UUID")
    if confirm_audit_id is not None and (type(confirm_audit_id) is not int or confirm_audit_id <= 0):
        raise ValueError("confirm_audit_id має бути додатний int")
    command = "release_reason"
    if type(reason) is not str or reason not in MANUAL_RELEASE_REASONS:
        raise _refuse(command, bot_id, "reason_not_releasable", pause_reason=str(reason)[:64])
    current = now_ms()
    async with sessions() as session:
        first = await _bot_row(session, bot_id)
    if first is None:
        raise _refuse(command, bot_id, "bot_not_found")
    try:
        async with sessions() as session, session.begin():
            await _set_lock_timeout(session)
            if reason == "DRIFT" and first.model_version is not None:
                await lock_model_drift(session, first.model_version)
            bot = (
                await session.execute(
                    select(Bot.account_id, Bot.mode, Bot.model_version, Bot.pause_reasons, Bot.version)
                    .where(Bot.id == bot_id)
                    .with_for_update()
                )
            ).one_or_none()
            if bot is None:
                raise _refuse(command, bot_id, "bot_not_found")
            if reason not in bot.pause_reasons:
                return None
            if reason == "DRIFT" and bot.model_version is not None:
                if bot.model_version != first.model_version:
                    # Модель змінилась після першого читання: лок узято на іншу модель.
                    raise _refuse(command, bot_id, "bot_changed")
                await _check_drift(session, command=command, bot_id=bot_id, model_version=bot.model_version)
            await _check_release_confirmation(
                session,
                bot_id=bot_id,
                account_id=bot.account_id,
                mode=bot.mode,
                target=release_confirmation_target(reason, int(bot.version)),
                confirm_audit_id=confirm_audit_id,
                current_ms=current,
            )
            change = await mark_reason_released(session, bot_id, reason, now_ms_value=current)
            if change is not None and change.status_after == "RUNNING":
                block = await account_trading_block(
                    session, change.account_id, settings=settings, checked_since_ms=checked_since_ms
                )
                if block is not None:
                    raise _refuse(
                        command, bot_id, "trading_blocked", account_id=str(change.account_id), block=block.value
                    )
    except DBAPIError as exc:
        if isinstance(exc, IntegrityError) or not _locked(exc):
            raise
        raise _refuse(command, bot_id, "locked") from exc
    if change is not None:
        _LOG.info(
            "bot_pause_reason_released",
            bot_id=str(bot_id),
            account_id=str(change.account_id),
            reason=reason,
            status_after=change.status_after,
            pause_reasons=list(change.reasons_after),
            confirmed_audit_id=confirm_audit_id,
        )
    return change


async def _check_release_confirmation(
    session: AsyncSession,
    *,
    bot_id: uuid.UUID,
    account_id: uuid.UUID,
    mode: str,
    target: str,
    confirm_audit_id: int | None,
    current_ms: int,
) -> None:
    command = "release_reason"
    if confirm_audit_id is None:
        if mode == "live":
            raise _refuse(command, bot_id, "confirmation_required")
        return
    audit = (
        await session.execute(
            select(
                AuditLog.action,
                AuditLog.confirmed,
                AuditLog.bot_id,
                AuditLog.account_id,
                AuditLog.target,
                AuditLog.ts_ms,
            ).where(AuditLog.id == confirm_audit_id)
        )
    ).one_or_none()
    if (
        audit is None
        or audit.action != AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE
        or not audit.confirmed
        or audit.bot_id != bot_id
        or audit.account_id != account_id
        or audit.target != target
        or audit.ts_ms < current_ms - LIVE_START_CONFIRM_MAX_AGE_MS
        or audit.ts_ms > current_ms + CLOCK_DRIFT_LIMIT_MS
    ):
        raise _refuse(command, bot_id, "confirmation_rejected", audit_id=confirm_audit_id)


async def _stop_blocker(sessions: async_sessionmaker[AsyncSession], bot_id: uuid.UUID) -> BotControlRefused:
    async with sessions() as session:
        positions = list(
            (
                await session.scalars(select(Position.id).where(Position.bot_id == bot_id, Position.status == "OPEN"))
            ).all()
        )
        orders = list(
            (
                await session.scalars(
                    select(Order.id).where(Order.bot_id == bot_id, Order.state.not_in(ORDER_TERMINAL_STATES))
                )
            ).all()
        )
    if positions:
        return _refuse("stop", bot_id, "position_open", positions=[str(item) for item in positions])
    return _refuse("stop", bot_id, "orders_in_flight", orders=[str(item) for item in orders])


def _log_change(command: str, change: BotStatusChange | None) -> None:
    if change is None:
        return
    _LOG.info(
        "bot_command_applied",
        command=command,
        bot_id=str(change.bot_id),
        account_id=str(change.account_id),
        symbol=change.symbol,
        status_before=change.status_before,
        status_after=change.status_after,
        pause_reasons=list(change.reasons_after),
        pending_model_cleared=change.pending_cleared,
    )


# --- pending-модель: призначення, відкат, скасування (T5.4 1/3) ---

# Статуси, з яких бот перемикання не дочекається: вихід лише в `STOPPED` людиною (ТЗ §6.1). Pending їм не призначається.
_NO_SWAP_STATUSES: Final = frozenset({"ERROR", "EMERGENCY_STOP"})
# Зупиненому боту pending теж не призначається (рішення власника 2026-12-03, доповнення 0047; CHECK
# `ck_bots_stopped_has_no_pending`, міграція 0015): інакше pending пережив би новий старт і виконався б за старим
# підтвердженням Live. Модель, з якою бот стартує, підтверджує старт.
NO_PENDING_STATUSES: Final = _NO_SWAP_STATUSES | {"STOPPED"}


@dataclass(frozen=True, slots=True)
class PendingModelChange:
    """Записана зміна pending-моделі бота. `kind` — `SET`, `ROLLBACK` (рядок `bot_model_swaps` `swap_id`) або `CLEAR`;
    `model_version` — pending після зміни (`CLEAR` — `None`), `from_model_version` — чинна модель бота."""

    bot_id: uuid.UUID
    account_id: uuid.UUID
    mode: str
    kind: str
    model_version: str | None
    from_model_version: str | None
    swap_id: int | None
    version_after: int


@dataclass(frozen=True, slots=True)
class _SwapRow:
    bot: _BotRow
    pending_model_version: str | None
    previous_model_version: str | None


async def _swap_row(session: AsyncSession, bot_id: uuid.UUID) -> _SwapRow | None:
    row = (
        await session.execute(
            select(
                Bot.account_id,
                Bot.mode,
                Bot.symbol,
                Bot.timeframe,
                Bot.status,
                Bot.model_version,
                Bot.pending_model_version,
                Bot.previous_model_version,
            ).where(Bot.id == bot_id)
        )
    ).one_or_none()
    if row is None:
        return None
    return _SwapRow(
        bot=_BotRow(
            account_id=row.account_id,
            mode=row.mode,
            symbol=row.symbol,
            timeframe=row.timeframe,
            status=row.status,
            model_version=row.model_version,
        ),
        pending_model_version=row.pending_model_version,
        previous_model_version=row.previous_model_version,
    )


async def set_pending_model(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    model_version: str,
    *,
    confirm_audit_id: int | None = None,
    model_loader: ModelLoader = load_registered_model,
) -> PendingModelChange:
    """Призначити pending-модель бота (ТЗ §5.4.1). Модель бота не змінюється: її змінює процедура `MODEL_SWAP` на
    межі свічки, коли позиції немає (T5.4 2/3). Попередній pending замінюється.

    Умови, інакше `BotControlRefused` і pending не змінено: бот є, не `STOPPED` (`stopped`, доповнення 0047) і не
    `ERROR`/`EMERGENCY_STOP` (`not_active`), у
    бота є модель (`no_model`), нова модель — інша (`same_model`), торгує в режимі бота й файли збігаються з БД
    (`model_not_tradable` або `trial_invalidated`, як на старті), вона для символу й таймфрейму бота
    (`model_market_differs`), її дані є на ринку режиму (`liquidations_unavailable_for_mode`); Live —
    `confirm_audit_id`: підтверджений `audit_log` `bot.model.swap.live` цього бота, акаунта й нової моделі, не старший
    `LIVE_START_CONFIRM_MAX_AGE_MS`, ще не використаний (`bot_model_swaps`, `UNIQUE (confirmed_audit_id)`; удруге
    перевіряє тригер БД, рішення 0047)."""
    if type(model_version) is not str or not model_version:
        raise ValueError("model_version має бути непорожнім рядком")
    return await _request_swap(
        sessions,
        bot_id,
        command="set_pending_model",
        kind="SET",
        model_version=model_version,
        confirm_audit_id=confirm_audit_id,
        model_loader=model_loader,
    )


async def rollback_model(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    *,
    confirm_audit_id: int | None = None,
    model_loader: ModelLoader = load_registered_model,
) -> PendingModelChange:
    """Відкат однією дією (ТЗ §5.4.1, §5А.10): pending ← `previous_model_version`. Модель під позицією не
    підміняється — перемикає та сама процедура `MODEL_SWAP` (b2 §7). Попередньої моделі немає — `no_previous_model`.
    Решта умов і підтвердження Live (для попередньої моделі) — як у `set_pending_model`."""
    return await _request_swap(
        sessions,
        bot_id,
        command="rollback_model",
        kind="ROLLBACK",
        model_version=None,
        confirm_audit_id=confirm_audit_id,
        model_loader=model_loader,
    )


async def clear_pending_model(
    sessions: async_sessionmaker[AsyncSession], bot_id: uuid.UUID, *, now_ms_value: int | None = None
) -> PendingModelChange | None:
    """Скасувати pending (за будь-якого статусу, без підтвердження: лише зменшує ризик — бот лишається на моделі, з
    якою стартував). Pending немає — `None`."""
    if not isinstance(bot_id, uuid.UUID):
        raise TypeError("bot_id має бути UUID")
    command = "clear_pending_model"
    current = now_ms() if now_ms_value is None else now_ms_value
    try:
        async with sessions() as session, session.begin():
            await _set_lock_timeout(session)
            row = await _swap_row(session, bot_id)
            if row is None:
                raise _refuse(command, bot_id, "bot_not_found")
            if row.pending_model_version is None:
                return None
            version = await clear_pending_model_row(session, bot_id, now_ms_value=current)
            if version is None:  # pending зняли між читанням і записом (процедура чи інша команда)
                return None
    except DBAPIError as exc:
        if isinstance(exc, IntegrityError) or not _locked(exc):
            raise
        raise _refuse(command, bot_id, "locked") from exc
    change = PendingModelChange(
        bot_id=bot_id,
        account_id=row.bot.account_id,
        mode=row.bot.mode,
        kind="CLEAR",
        model_version=None,
        from_model_version=row.bot.model_version,
        swap_id=None,
        version_after=int(version),
    )
    _log_pending(command, change, cleared=row.pending_model_version)
    return change


async def _request_swap(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    *,
    command: str,
    kind: str,
    model_version: str | None,
    confirm_audit_id: int | None,
    model_loader: ModelLoader,
) -> PendingModelChange:
    """Спільне тіло `SET` / `ROLLBACK` (`model_version is None` — відкат на `previous_model_version`)."""
    if not isinstance(bot_id, uuid.UUID):
        raise TypeError("bot_id має бути UUID")
    if confirm_audit_id is not None and (type(confirm_audit_id) is not int or confirm_audit_id <= 0):
        raise ValueError("confirm_audit_id має бути додатний int")
    # Час — лише годинник процесу: від нього свіжість підтвердження; тригер БД перевіряє її ще й за часом БД.
    current = now_ms()
    async with sessions() as session:
        row = await _swap_row(session, bot_id)
        if row is None:
            raise _refuse(command, bot_id, "bot_not_found")
        bot = row.bot
        if bot.status == "STOPPED":
            raise _refuse(command, bot_id, "stopped", status=bot.status)
        if bot.status in _NO_SWAP_STATUSES:
            raise _refuse(command, bot_id, "not_active", status=bot.status)
        from_model = bot.model_version
        if from_model is None:
            raise _refuse(command, bot_id, "no_model")
        target = model_version
        if target is None:
            target = row.previous_model_version
            if target is None:
                raise _refuse(command, bot_id, "no_previous_model")
        if target == bot.model_version:
            raise _refuse(command, bot_id, "same_model", model_version=target)
        await _check_confirmation(
            session,
            bot_id=bot_id,
            bot=bot,
            model_version=target,
            confirm_audit_id=confirm_audit_id,
            current_ms=current,
            command=command,
            action=AUDIT_ACTION_BOT_MODEL_SWAP_LIVE,
            used_by=BotModelSwap.confirmed_audit_id,
        )
        await _check_model(session, command=command, bot_id=bot_id, model_version=target, bot=bot, loader=model_loader)
        # Модель на паузі drift не стає моделлю бота і через pending (рев'ю T6.2: інакше MODEL_SWAP обходив би п. 12
        # рішення 0049 — щоденна перевірка ставить `DRIFT` лише ботам, у яких модель уже чинна).
        await _check_drift(session, command=command, bot_id=bot_id, model_version=target)
    swap_id, version = await _write_swap(
        sessions,
        bot_id,
        command=command,
        kind=kind,
        row=row,
        from_model=from_model,
        target=target,
        confirm_audit_id=confirm_audit_id,
        current_ms=current,
    )
    change = PendingModelChange(
        bot_id=bot_id,
        account_id=bot.account_id,
        mode=bot.mode,
        kind=kind,
        model_version=target,
        from_model_version=bot.model_version,
        swap_id=swap_id,
        version_after=version,
    )
    _log_pending(command, change, cleared=None, confirmed_audit_id=confirm_audit_id)
    return change


async def _write_swap(
    sessions: async_sessionmaker[AsyncSession],
    bot_id: uuid.UUID,
    *,
    command: str,
    kind: str,
    row: _SwapRow,
    from_model: str,
    target: str,
    confirm_audit_id: int | None,
    current_ms: int,
) -> tuple[int, int]:
    """Транзакція запиту. Порядок блокувань — як у старту: advisory lock drift цільової моделі (першим, і ще раз
    `drift_paused`) → бот → модель: вставка `bot_model_swaps` на верхньому
    рівні транзакції (гард `ctb_bot_model_guard` для Live вимагає рядок цієї транзакції) → pending бота, лише якщо
    модель і статус бота ті самі, що перевірені (інакше `bot_changed`) → статус і ринок моделі ще раз під `FOR SHARE`
    (`RETIRED` після перевірки — `model_not_tradable`, позначка спроби — `trial_invalidated`, інший ринок —
    `model_market_differs`, усе відкочується)."""
    bot = row.bot
    try:
        async with sessions() as session, session.begin():
            await _set_lock_timeout(session)
            await lock_model_drift(session, target)
            await _check_drift(session, command=command, bot_id=bot_id, model_version=target)
            try:
                swap_id = (
                    await session.execute(
                        insert(BotModelSwap)
                        .values(
                            bot_id=bot_id,
                            account_id=bot.account_id,
                            mode=bot.mode,
                            kind=kind,
                            model_version=target,
                            from_model_version=from_model,
                            confirmed_audit_id=confirm_audit_id,
                            requested_at_ms=current_ms,
                        )
                        .returning(BotModelSwap.id)
                    )
                ).scalar_one()
            except IntegrityError as exc:
                # Повторне використання підтвердження (UNIQUE), чуже чи старе (тригер), Live без підтвердження (CHECK).
                raise _refuse(command, bot_id, "confirmation_rejected", audit_id=confirm_audit_id) from exc
            # Модель і статус бота — ті самі, що перевірені; відкат — саме на ту попередню модель.
            version = await write_pending_model(
                session,
                bot_id,
                target,
                expect_model=from_model,
                expect_previous=target if kind == "ROLLBACK" else None,
                excluded_statuses=NO_PENDING_STATUSES,
                now_ms_value=current_ms,
            )
            if version is None:
                raise _refuse(command, bot_id, "bot_changed")
            try:
                await session.execute(
                    select(ModelArtifact.model_version)
                    .where(ModelArtifact.model_version == target)
                    .with_for_update(read=True)
                )
                await require_model_for_start(session, model_version=target, mode=bot.mode)
                await _check_model_market(session, command=command, bot_id=bot_id, model_version=target, bot=bot)
            except ArtifactError as exc:
                raise _refuse(
                    command, bot_id, refusal_reason(exc), model_version=target, error_type=type(exc).__name__
                ) from exc
    except DBAPIError as exc:
        if isinstance(exc, IntegrityError) or not _locked(exc):
            raise
        raise _refuse(command, bot_id, "locked") from exc
    return int(swap_id), int(version)


def _log_pending(
    command: str, change: PendingModelChange, *, cleared: str | None, confirmed_audit_id: int | None = None
) -> None:
    _LOG.info(
        "bot_pending_model_changed",
        command=command,
        bot_id=str(change.bot_id),
        account_id=str(change.account_id),
        mode=change.mode,
        kind=change.kind,
        model_version=change.from_model_version,
        pending_model_version=change.model_version,
        cleared_pending_model_version=cleared,
        swap_id=change.swap_id,
        confirmed_audit_id=confirmed_audit_id,
    )
