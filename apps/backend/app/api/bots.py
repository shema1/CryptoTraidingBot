"""Група `/bots` (ТЗ §6, §16, T6.1 2/4): створення, список, картка, `start` / `pause` / `resume` / `stop`,
pending-модель (`set` / `rollback` / `clear`).

Доменні операції — `app/trading/bot_control.py`: умови безпеки перевіряє сама операція, тут лише HTTP-межа (схеми,
коди помилок, `audit_log`). **Без підтверджень людини:** запуск Live, pending-модель Live і решта небезпечних
дій — T6.2.
Бот Live без підтвердження відхиляється операцією (`confirmation_required` → 403 `CONFIRMATION_REQUIRED`), тож
через цю групу Live-бот не стартує і не міняє модель.

`audit_log`: створення бота пишеться в тій самій транзакції, що й сам бот. Команди над ботом виконують власні
транзакції доменних операцій, тому запис аудиту — окремою транзакцією після успіху команди; збій запису не скасовує
виконану команду (відповідь 5xx помилково казала б, що бота не запущено), а лишає error-лог `api_audit_write_failed`.
Відхилені команди в `audit_log` не пишуться: причина — в логу `bot_command_refused` і у відповіді.

Дії, що можуть збільшити експозицію (`start`, `resume`, призначення й відкат моделі), перед виконанням перевіряють
single-instance lock (`require_instance_lock`).
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from typing import Annotated, Any, Final, Literal

from fastapi import APIRouter, Depends, Query, Request
from pydantic import ConfigDict, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    AccountIdFilter,
    BotIdPath,
    PageCursor,
    PageLimit,
    SymbolFilter,
    fetch_page,
    one_of,
    refusal_error,
)
from app.api.context import ApiContext, context, db_sessions, require_instance_lock
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.positions import PositionOut
from app.core.config import Settings
from app.core.db import MODES, SYMBOL_RE
from app.core.logging import get_logger
from app.exchange.models import ExchangeAccount
from app.ml.models import ModelArtifact
from app.trading.bot_control import (
    BotControlRefused,
    clear_pending_model,
    pause_bot,
    resume_bot,
    rollback_model,
    set_pending_model,
    start_bot,
    stop_bot,
)
from app.trading.bot_data import BOT_TIMEFRAME
from app.trading.bot_status import insert_stopped_bot
from app.trading.models import BOT_STATUSES, ORDER_TERMINAL_STATES, Bot, Order, Position

_log = get_logger("app.api")

router = APIRouter(prefix="/bots", tags=["bots"])

# Дії `audit_log` цієї групи (небезпечні дії з підтвердженням — `app/api/models.py`, T6.2).
AUDIT_ACTION_BOT_CREATE: Final = "bot.create"
AUDIT_ACTION_BOT_START: Final = "bot.start"
AUDIT_ACTION_BOT_PAUSE: Final = "bot.pause"
AUDIT_ACTION_BOT_RESUME: Final = "bot.resume"
AUDIT_ACTION_BOT_STOP: Final = "bot.stop"
AUDIT_ACTION_BOT_MODEL_SET: Final = "bot.model.set"
AUDIT_ACTION_BOT_MODEL_ROLLBACK: Final = "bot.model.rollback"
AUDIT_ACTION_BOT_MODEL_CLEAR: Final = "bot.model.clear"

# Моделі, до яких можна прив'язати нового бота: придатні торгувати (ТЗ §5.4). Чи торгує вона в режимі бота, перевіряє
# старт (Live — лише `APPROVED`).
_BINDABLE_MODEL_STATUSES: Final = ("CANDIDATE", "APPROVED")
# Верхня межа налаштування `max_hold_bars` бота (реальну межу — горизонт моделі — застосовує цикл бота, ТЗ §6.6).
MAX_HOLD_BARS_LIMIT: Final = 10_000

_BOT_ERRORS: Final[dict[int | str, dict[str, Any]]] = {
    404: {"model": ErrorResponse, "description": "Бота немає (BOT_NOT_FOUND)"},
    409: {"model": ErrorResponse, "description": "Команду відхилено (COMMAND_REFUSED, `details.reason`)"},
    503: {"model": ErrorResponse, "description": "БД чи торговий процес недоступні"},
}
_LIVE_ERRORS: Final[dict[int | str, dict[str, Any]]] = {
    403: {
        "model": ErrorResponse,
        "description": "Live потребує підтвердження людини (CONFIRMATION_REQUIRED): підтвердження — T6.2",
    },
}


class BotOut(ApiModel):
    id: uuid.UUID
    """Ідентифікатор бота."""
    account_id: uuid.UUID
    """Акаунт біржі, до якого належить бот."""
    mode: str
    """Режим бота = режиму акаунта: `demo` / `testnet` / `live` (ТЗ §13)."""
    symbol: str
    """Символ USDT-perpetual, напр. `BTC/USDT:USDT`."""
    timeframe: str
    """Таймфрейм бота (зараз лише `1h`)."""
    status: str
    """`STOPPED` / `STARTING` / `RUNNING` / `PAUSED` / `RECONCILING` / `ERROR` / `EMERGENCY_STOP` (ТЗ §6.1)."""
    pause_reasons: list[str]
    """Причини паузи (ТЗ §6.1); бот виходить з паузи, коли знято всі."""
    model_version: str | None
    """Версія моделі бота; `null` — моделі немає."""
    pending_model_version: str | None
    """Модель, на яку бот перейде на межі свічки без позиції (процедура `MODEL_SWAP`, ТЗ §5.4.1)."""
    previous_model_version: str | None
    """Модель до останнього перемикання (для відкату однією дією)."""
    max_hold_bars: int | None
    """Скорочення time-stop бота, барів (`null` — горизонт моделі)."""
    version: int
    """Версія рядка бота для оптимістичного блокування (росте при кожній зміні)."""
    created_at_ms: int
    """Час створення бота, мс UTC."""
    updated_at_ms: int
    """Час останньої зміни бота, мс UTC."""


class BotCard(BotOut):
    account_name: str
    """Назва акаунта бота."""
    open_position: PositionOut | None
    """Відкрита позиція бота (одна: ТЗ §6.2)."""
    active_orders: int
    """Ордери бота в нетермінальних станах (включно з `SUBMISSION_UNKNOWN`)."""


class BotPage(ApiModel):
    items: list[BotOut]
    """Боти сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


class BotCreate(ApiModel):
    model_config = ConfigDict(extra="forbid")

    account_id: uuid.UUID = Field(description="Акаунт біржі; режим бота береться з нього")
    symbol: str = Field(pattern=SYMBOL_RE, examples=["BTC/USDT:USDT"], description="Символ USDT-perpetual")
    timeframe: Literal["1h"] = Field(default=BOT_TIMEFRAME.value, description="Таймфрейм: бот торгує лише 1h")
    model_version: str = Field(min_length=1, max_length=200, description="Модель бота (CANDIDATE чи APPROVED)")
    max_hold_bars: int | None = Field(
        default=None,
        ge=1,
        le=MAX_HOLD_BARS_LIMIT,
        description="Скоротити time-stop до цього числа барів; довше за горизонт моделі не діє (ТЗ §6.6)",
    )


class PendingModelRequest(ApiModel):
    model_config = ConfigDict(extra="forbid")

    model_version: str = Field(min_length=1, max_length=200, description="Модель, на яку перейде бот")


def _max_hold_bars(config: Mapping[str, Any] | None) -> int | None:
    value = None if config is None else config.get("max_hold_bars")
    return value if type(value) is int else None


def _bot_out(bot: Bot) -> BotOut:
    return BotOut(
        id=bot.id,
        account_id=bot.account_id,
        mode=bot.mode,
        symbol=bot.symbol,
        timeframe=bot.timeframe,
        status=bot.status,
        pause_reasons=list(bot.pause_reasons),
        model_version=bot.model_version,
        pending_model_version=bot.pending_model_version,
        previous_model_version=bot.previous_model_version,
        max_hold_bars=_max_hold_bars(bot.config),
        version=bot.version,
        created_at_ms=bot.created_at_ms,
        updated_at_ms=bot.updated_at_ms,
    )


async def _read_bot(sessions: async_sessionmaker[AsyncSession], bot_id: uuid.UUID) -> BotOut:
    async with sessions() as session:
        bot = await session.get(Bot, bot_id)
    if bot is None:
        raise ApiError(404, ErrorCode.BOT_NOT_FOUND, "Бота немає")
    return _bot_out(bot)


def _trading_of(ctx: ApiContext) -> Any:
    if ctx.trading is None:
        raise ApiError(503, ErrorCode.TRADING_UNAVAILABLE, "Торговий процес недоступний")
    return ctx.trading


def _idempotency_key(request: Request) -> str | None:
    key = getattr(request.state, "idempotency_key", None)
    return key if isinstance(key, str) else None


async def _record(
    request: Request,
    sessions: async_sessionmaker[AsyncSession],
    *,
    action: str,
    bot: BotOut,
    target: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> None:
    """Запис `audit_log` після виконаної команди (окрема транзакція; збій — лог, відповідь не змінюється)."""
    try:
        async with sessions() as session, session.begin():
            await context(request).audit.write(
                session,
                action=action,
                account_id=bot.account_id,
                bot_id=bot.id,
                target=target,
                idempotency_key=_idempotency_key(request),
                request=payload,
                result={"status": bot.status, "pause_reasons": bot.pause_reasons, "version": bot.version},
            )
    except Exception as exc:  # noqa: BLE001 — команда вже виконана: збій аудиту логуємо, а не видаємо за збій команди
        _log.error("api_audit_write_failed", action=action, bot_id=str(bot.id), error_type=type(exc).__name__)


def _refused(refused: BotControlRefused) -> ApiError:
    return refusal_error(refused)


# --- створення, список, картка ---


@router.post(
    "",
    status_code=201,
    response_model=BotOut,
    summary="Створити бота",
    responses={
        404: {"model": ErrorResponse, "description": "Акаунта чи моделі немає (ACCOUNT_NOT_FOUND, MODEL_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "Бот створюється `STOPPED`; режим береться з акаунта. Символ і таймфрейм мають збігатися з моделлю, "
        "модель — `CANDIDATE` чи `APPROVED`. Запуск — окремою дією (`/start`)."
    ),
)
async def create_bot(body: BotCreate, request: Request) -> BotOut:
    sessions = db_sessions(request)
    config: dict[str, Any] = {} if body.max_hold_bars is None else {"max_hold_bars": body.max_hold_bars}
    async with sessions() as session, session.begin():
        account = await session.get(ExchangeAccount, body.account_id)
        if account is None:
            raise ApiError(404, ErrorCode.ACCOUNT_NOT_FOUND, "Акаунта немає")
        model = await session.get(ModelArtifact, body.model_version)
        if model is None:
            raise ApiError(404, ErrorCode.MODEL_NOT_FOUND, "Моделі немає")
        _check_model_fits(model, body)
        bot = await insert_stopped_bot(
            session,
            account_id=account.id,
            mode=account.mode,
            symbol=body.symbol,
            timeframe=body.timeframe,
            model_version=model.model_version,
            config=config,
        )
        await context(request).audit.write(
            session,
            action=AUDIT_ACTION_BOT_CREATE,
            account_id=account.id,
            bot_id=bot.id,
            target=model.model_version,
            idempotency_key=_idempotency_key(request),
            request=body.model_dump(mode="json"),
            result={"bot_id": str(bot.id), "mode": account.mode},
        )
        created = _bot_out(bot)
    _log.info(
        "api_bot_created",
        bot_id=str(created.id),
        account_id=str(created.account_id),
        symbol=created.symbol,
        mode=created.mode,
        model_version=created.model_version,
    )
    return created


def _check_model_fits(model: ModelArtifact, body: BotCreate) -> None:
    problems: dict[str, Any] = {}
    if model.trade_symbol != body.symbol:
        problems = {"field": "symbol", "reason": "model_symbol_mismatch", "model_symbol": model.trade_symbol}
    elif model.timeframe != body.timeframe:
        problems = {"field": "timeframe", "reason": "model_timeframe_mismatch", "model_timeframe": model.timeframe}
    elif model.status not in _BINDABLE_MODEL_STATUSES:
        problems = {"field": "model_version", "reason": "model_not_bindable", "model_status": model.status}
    if problems:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Модель не підходить для цього бота", details=problems)


@router.get(
    "",
    response_model=BotPage,
    summary="Список ботів",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_bots(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    status: Annotated[str | None, Query(pattern=one_of(BOT_STATUSES), description="Лише боти в цьому статусі")] = None,
    mode: Annotated[str | None, Query(pattern=one_of(tuple(MODES)), description="Лише боти цього режиму")] = None,
    account_id: AccountIdFilter = None,
    symbol: SymbolFilter = None,
) -> BotPage:
    sessions = db_sessions(request)
    stmt = select(Bot)
    if status is not None:
        stmt = stmt.where(Bot.status == status)
    if mode is not None:
        stmt = stmt.where(Bot.mode == mode)
    if account_id is not None:
        stmt = stmt.where(Bot.account_id == account_id)
    if symbol is not None:
        stmt = stmt.where(Bot.symbol == symbol)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=Bot.created_at_ms, id_col=Bot.id, limit=limit, cursor=cursor
        )
    return BotPage(items=[_bot_out(row) for row in rows], next_cursor=next_cursor)


@router.get(
    "/{bot_id}",
    response_model=BotCard,
    summary="Картка бота",
    responses={
        404: {"model": ErrorResponse, "description": "Бота немає (BOT_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
)
async def get_bot(bot_id: BotIdPath, request: Request) -> BotCard:
    sessions = db_sessions(request)
    async with sessions() as session:
        bot = await session.get(Bot, bot_id)
        if bot is None:
            raise ApiError(404, ErrorCode.BOT_NOT_FOUND, "Бота немає")
        account_name = await session.scalar(select(ExchangeAccount.name).where(ExchangeAccount.id == bot.account_id))
        position = await session.scalar(select(Position).where(Position.bot_id == bot_id, Position.status == "OPEN"))
        active = await session.scalar(
            select(func.count())
            .select_from(Order)
            .where(Order.bot_id == bot_id, Order.state.not_in(ORDER_TERMINAL_STATES))
        )
        base = _bot_out(bot)
    return BotCard(
        **base.model_dump(),
        account_name=account_name or "",
        open_position=None if position is None else PositionOut.model_validate(position),
        active_orders=int(active or 0),
    )


# --- команди ---


@router.post(
    "/{bot_id}/start",
    response_model=BotOut,
    summary="Запустити бота",
    dependencies=[Depends(require_instance_lock)],
    responses={**_BOT_ERRORS, **_LIVE_ERRORS},
    description=(
        "`STOPPED → STARTING`: далі в `RUNNING`/`PAUSED` бота виводить звірка. Умови — `app/trading/bot_control.py` "
        "(допуск акаунта, `HOST_ID`, Emergency Stop/`HALTED`, придатна модель, вільний символ, дані моделі на ринку "
        "режиму). Live без підтвердження відхиляється (403): підтвердження — T6.2."
    ),
)
async def start(bot_id: BotIdPath, request: Request) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    trading = _trading_of(ctx)
    try:
        await start_bot(
            sessions,
            bot_id,
            settings=_settings(ctx),
            checked_since_ms=trading.process_started_at_ms,
            assembled=trading.assembled,
            model_loader=ctx.model_loader,
        )
    except BotControlRefused as refused:
        raise _refused(refused) from refused
    bot = await _read_bot(sessions, bot_id)
    await _record(request, sessions, action=AUDIT_ACTION_BOT_START, bot=bot, target=bot.model_version)
    return bot


@router.post(
    "/{bot_id}/pause",
    response_model=BotOut,
    summary="Поставити бота на ручну паузу",
    responses=_BOT_ERRORS,
    description="Причина `MANUAL`: нові входи заборонені, захист і закриття працюють. Повтор нічого не змінює.",
)
async def pause(bot_id: BotIdPath, request: Request) -> BotOut:
    sessions = db_sessions(request)
    try:
        await pause_bot(sessions, bot_id)
    except BotControlRefused as refused:
        raise _refused(refused) from refused
    bot = await _read_bot(sessions, bot_id)
    await _record(request, sessions, action=AUDIT_ACTION_BOT_PAUSE, bot=bot)
    return bot


@router.post(
    "/{bot_id}/resume",
    response_model=BotOut,
    summary="Зняти ручну паузу",
    dependencies=[Depends(require_instance_lock)],
    responses=_BOT_ERRORS,
    description=(
        "Знімає лише `MANUAL`: інші причини паузи лишаються, бот виходить з паузи, коли знято всі. "
        "У `RUNNING` — лише при порожньому допуску акаунта."
    ),
)
async def resume(bot_id: BotIdPath, request: Request) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    trading = _trading_of(ctx)
    try:
        await resume_bot(sessions, bot_id, settings=_settings(ctx), checked_since_ms=trading.process_started_at_ms)
    except BotControlRefused as refused:
        raise _refused(refused) from refused
    bot = await _read_bot(sessions, bot_id)
    await _record(request, sessions, action=AUDIT_ACTION_BOT_RESUME, bot=bot)
    return bot


@router.post(
    "/{bot_id}/stop",
    response_model=BotOut,
    summary="Зупинити бота",
    responses=_BOT_ERRORS,
    description=(
        "У `STOPPED`; причини паузи й відкриті ордери/позицію не чіпає: з відкритою позицією чи живим ордером — "
        "409 (`position_open`, `orders_in_flight`), позицію закриває захист або Emergency Stop. "
        "Pending-модель знімається."
    ),
)
async def stop(bot_id: BotIdPath, request: Request) -> BotOut:
    sessions = db_sessions(request)
    try:
        await stop_bot(sessions, bot_id)
    except BotControlRefused as refused:
        raise _refused(refused) from refused
    bot = await _read_bot(sessions, bot_id)
    await _record(request, sessions, action=AUDIT_ACTION_BOT_STOP, bot=bot)
    return bot


# --- pending-модель ---


@router.put(
    "/{bot_id}/pending-model",
    response_model=BotOut,
    summary="Призначити pending-модель",
    dependencies=[Depends(require_instance_lock)],
    responses={**_BOT_ERRORS, **_LIVE_ERRORS},
    description=(
        "Бот перейде на модель на межі свічки без позиції (`MODEL_SWAP`, ТЗ §5.4.1); поточну модель не змінює. "
        "Попередній pending замінюється. Зупиненому боту не призначається. Live без підтвердження — 403 (T6.2)."
    ),
)
async def set_pending(bot_id: BotIdPath, body: PendingModelRequest, request: Request) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    try:
        await set_pending_model(sessions, bot_id, body.model_version, model_loader=ctx.model_loader)
    except BotControlRefused as refused:
        raise _refused(refused) from refused
    bot = await _read_bot(sessions, bot_id)
    await _record(
        request,
        sessions,
        action=AUDIT_ACTION_BOT_MODEL_SET,
        bot=bot,
        target=body.model_version,
        payload=body.model_dump(mode="json"),
    )
    return bot


@router.post(
    "/{bot_id}/pending-model/rollback",
    response_model=BotOut,
    summary="Відкотити модель бота",
    dependencies=[Depends(require_instance_lock)],
    responses={**_BOT_ERRORS, **_LIVE_ERRORS},
    description=(
        "Pending ← попередня модель бота (`previous_model_version`); перемикає та сама процедура `MODEL_SWAP`. "
        "Попередньої моделі немає — 409 (`no_previous_model`). Live без підтвердження — 403 (T6.2)."
    ),
)
async def rollback(bot_id: BotIdPath, request: Request) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    try:
        await rollback_model(sessions, bot_id, model_loader=ctx.model_loader)
    except BotControlRefused as refused:
        raise _refused(refused) from refused
    bot = await _read_bot(sessions, bot_id)
    await _record(request, sessions, action=AUDIT_ACTION_BOT_MODEL_ROLLBACK, bot=bot, target=bot.pending_model_version)
    return bot


@router.delete(
    "/{bot_id}/pending-model",
    response_model=BotOut,
    summary="Скасувати pending-модель",
    responses=_BOT_ERRORS,
    description=(
        "Бот лишається на поточній моделі. Без підтвердження: дія лише зменшує ризик. Pending немає — без змін."
    ),
)
async def clear_pending(bot_id: BotIdPath, request: Request) -> BotOut:
    sessions = db_sessions(request)
    try:
        change = await clear_pending_model(sessions, bot_id)
    except BotControlRefused as refused:
        raise _refused(refused) from refused
    bot = await _read_bot(sessions, bot_id)
    if change is not None:
        await _record(request, sessions, action=AUDIT_ACTION_BOT_MODEL_CLEAR, bot=bot)
    return bot


def _settings(ctx: ApiContext) -> Settings:
    return ctx.settings
