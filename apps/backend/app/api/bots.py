"""Група `/bots` (ТЗ §6, §16, T6.1 2/4, T6.2): створення, список, картка, `start` / `pause` / `resume` / `stop`,
pending-модель (`set` / `rollback` / `clear`), ручне зняття причини паузи «лише вручну».

Доменні операції — `app/trading/bot_control.py`: умови безпеки перевіряє сама операція, тут лише HTTP-межа (схеми,
коди помилок, `audit_log`, підтвердження людини).

**Підтвердження Live** (T6.2, `app/api/confirm.py`, рішення 0054): старт Live-бота, призначення й відкат його
pending-моделі, ручне зняття причини паузи Live-бота потребують `X-Confirm-Token` і `X-Confirm-Phrase` у тому самому
запиті. Обробник пише підтверджений `audit_log` (`bot.start.live`, `bot.model.swap.live`,
`bot.pause_reason.release.live`) і передає його `id` операції, а вона звіряє запис сама (бот, акаунт, ціль, не
старший 10 хв, одноразовий). Чи питати підтвердження, обробник вирішує за рядком бота, прочитаним до операції:
зупинений Live-бот із моделлю (старт), активний Live-бот з іншою цільовою моделлю (pending), наявна причина (зняття).
Відмови, видні з цього рядка (`stopped`, `same_model`, …), дає операція без діалогу (409). Решту умов (допуск акаунта,
`HOST_ID`, Emergency Stop, пауза дрейфу, придатність моделі, вільний символ) операція перевіряє вже **після**
підтвердження: її відмова — 409, а підтверджений запис `audit_log` лишається невикористаним (наступна спроба — новим
підтвердженням). Змінився бот між читанням і операцією так, що вона вимагає підтвердження, якого не питали, — 403
`CONFIRMATION_REQUIRED` з `details.action` і `details.phrase` за свіжим рядком. Demo і Testnet заголовки
підтвердження ігнорують.

`audit_log`: створення бота пишеться в тій самій транзакції, що й сам бот. Команди над ботом виконують власні
транзакції доменних операцій, тому запис аудиту — окремою транзакцією після успіху команди; збій запису не скасовує
виконану команду (відповідь 5xx помилково казала б, що бота не запущено), а лишає error-лог `api_audit_write_failed`.
Відхилені команди в `audit_log` не пишуться: причина — в логу `bot_command_refused` і у відповіді.

Дії, що можуть збільшити експозицію (`start`, `resume`, зняття причини паузи, призначення й відкат моделі), перед
виконанням перевіряють single-instance lock (`require_instance_lock`).

Вихід бота з `ERROR` — `stop` (у `STOPPED`, без підтвердження: дія лише зменшує ризик); далі звичайний старт.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import Annotated, Any, Final, Literal

from fastapi import APIRouter, Depends, Path, Query, Request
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
    audit_after,
    fetch_page,
    idempotency_key,
    one_of,
    refusal_error,
)
from app.api.confirm import (
    Confirmation,
    confirm_action,
    confirmation_headers,
    manual_test_phrase,
    resume_live_phrase,
    rollback_live_phrase,
    start_live_phrase,
    swap_live_phrase,
)
from app.api.context import ApiContext, context, db_sessions, require_instance_lock
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.manual_http import ManualOrderOut, ManualTestIn, manual_out, manual_refusal
from app.api.models import (
    AUDIT_ACTION_BOT_MANUAL_TEST,
    AUDIT_ACTION_BOT_MODEL_SWAP_LIVE,
    AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE,
    AUDIT_ACTION_BOT_START_LIVE,
)
from app.api.positions import PositionOut
from app.core.config import Settings
from app.core.db import MODES, SYMBOL_RE
from app.core.logging import get_logger
from app.exchange.models import ExchangeAccount
from app.exchange.types import PositionSide
from app.ml.artifacts import model_market_mismatch
from app.ml.models import MECHANICAL_KEY, MODEL_MECHANICAL, ModelArtifact, is_mechanical
from app.trading.bot_control import (
    NO_PENDING_STATUSES,
    BotControlRefused,
    clear_pending_model,
    pause_bot,
    release_confirmation_target,
    release_pause_reason,
    resume_bot,
    rollback_model,
    set_pending_model,
    start_bot,
    stop_bot,
)
from app.trading.bot_data import BOT_TIMEFRAME
from app.trading.bot_status import insert_stopped_bot
from app.trading.manual import ManualRefused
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
AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE: Final = "bot.pause_reason.release"

# Моделі, до яких можна прив'язати нового бота: придатні торгувати (ТЗ §5.4). Чи торгує вона в режимі бота, перевіряє
# старт (Live — лише `APPROVED`). Механічний артефакт — лише для акаунтів Demo/Testnet (рішення 0065).
_BINDABLE_MODEL_STATUSES: Final = ("CANDIDATE", "APPROVED", MODEL_MECHANICAL)
_MECHANICAL_MODES: Final = ("demo", "testnet")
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
        "description": (
            "Live потребує підтвердження людини: заголовків немає — CONFIRMATION_REQUIRED (`details.phrase` — фраза "
            "дії), токен чи фраза не збіглися або підтвердження застаріле — CONFIRMATION_INVALID"
        ),
    },
    429: {
        "model": ErrorResponse,
        "description": (
            "CONFIRMATION_LOCKED: підтвердження тимчасово заблоковані після кількох невдалих токенів поспіль "
            "(`app/api/confirm_guard.py`); `details.retry_after_ms` — скільки ще чекати"
        ),
    },
    503: {
        "model": ErrorResponse,
        "description": (
            "БД чи торговий процес недоступні, або підтвердження вимкнене (CONFIRMATION_UNAVAILABLE: CONFIRM_TOKEN "
            "не задано)"
        ),
    },
}

# Причини паузи, які знімає лише людина цією дією (ТЗ §6.1; `MANUAL` — `/resume`). Той самий набір —
# `bot_status.MANUAL_RELEASE_REASONS` (перевіряє тест).
ReleasableReason = Literal["DRIFT", "MODEL_UNDERPERFORMS", "UNKNOWN_POSITION", "FOREIGN_HOST_ORDERS"]
ConfirmationHeaders = Annotated[Confirmation, Depends(confirmation_headers)]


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
    mechanical: bool
    """`true` — модель бота є механічним артефактом: бот перевіряє механіку, а не торгує моделлю (лише Demo/Testnet)."""
    pending_mechanical: bool
    """`true` — механічним артефактом є модель, на яку бот перейде."""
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
    model_version: str = Field(
        min_length=1, max_length=200, description="Модель бота (CANDIDATE, APPROVED чи MECHANICAL)"
    )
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


async def mechanical_versions(session: AsyncSession, bots: Sequence[Bot]) -> frozenset[str]:
    """Які з моделей цих ботів (чинних і pending) — механічні артефакти. Один запит на всі рядки."""
    versions = {v for bot in bots for v in (bot.model_version, bot.pending_model_version) if v is not None}
    if not versions:
        return frozenset()
    found = await session.scalars(
        select(ModelArtifact.model_version).where(
            ModelArtifact.model_version.in_(versions), ModelArtifact.metadata_json.has_key(MECHANICAL_KEY)
        )
    )
    return frozenset(found.all())


async def _bot_out(session: AsyncSession, bot: Bot) -> BotOut:
    return bot_payload(bot, await mechanical_versions(session, [bot]))


def bot_payload(bot: Bot, mechanical: frozenset[str]) -> BotOut:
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
        mechanical=bot.model_version in mechanical,
        pending_mechanical=bot.pending_model_version in mechanical,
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
        return await _bot_out(session, bot)


def _trading_of(ctx: ApiContext) -> Any:
    if ctx.trading is None:
        raise ApiError(503, ErrorCode.TRADING_UNAVAILABLE, "Торговий процес недоступний")
    return ctx.trading


async def _record(
    request: Request,
    sessions: async_sessionmaker[AsyncSession],
    *,
    action: str,
    bot: BotOut,
    target: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> None:
    """Аудит команди бота після її транзакції. Той самий запис, що `audit_after`."""
    await audit_after(
        request,
        sessions,
        action=action,
        account_id=bot.account_id,
        bot_id=bot.id,
        target=target,
        payload=payload,
        result={"status": bot.status, "pause_reasons": list(bot.pause_reasons), "version": bot.version},
    )


def _refused(refused: BotControlRefused, *, confirm: Mapping[str, str] | None = None) -> ApiError:
    return refusal_error(refused, confirm=confirm)


async def _confirm_hint(
    sessions: async_sessionmaker[AsyncSession],
    refused: BotControlRefused,
    bot_id: uuid.UUID,
    phrase_of: Callable[[BotOut], tuple[str, str] | None],
) -> dict[str, str] | None:
    """`{action, phrase}` для відмови `confirmation_required` (стан бота змінився між читанням обробника й операцією,
    рев'ю T6.2): фраза — за свіжим рядком бота. `phrase_of(bot) -> (action, phrase) | None`."""
    if refused.reason != "confirmation_required":
        return None
    try:
        fresh = await _read_bot(sessions, bot_id)
    except ApiError:
        return None
    hint = phrase_of(fresh)
    return None if hint is None else {"action": hint[0], "phrase": hint[1]}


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
        "модель — `CANDIDATE` чи `APPROVED`, а на акаунті Demo/Testnet — ще механічний артефакт `MECHANICAL` "
        "(Live — 422 `mechanical_model_live`). Запуск — окремою дією (`/start`)."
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
        _check_model_fits(model, body, mode=account.mode)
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
            idempotency_key=idempotency_key(request),
            request=body.model_dump(mode="json"),
            result={"bot_id": str(bot.id), "mode": account.mode},
        )
        created = await _bot_out(session, bot)
    _log.info(
        "api_bot_created",
        bot_id=str(created.id),
        account_id=str(created.account_id),
        symbol=created.symbol,
        mode=created.mode,
        model_version=created.model_version,
    )
    return created


def _check_model_fits(model: ModelArtifact, body: BotCreate, *, mode: str) -> None:
    problems: dict[str, Any] = {}
    market = model_market_mismatch(model, symbol=body.symbol, timeframe=body.timeframe)
    if market == "symbol":
        problems = {"field": "symbol", "reason": "model_symbol_mismatch", "model_symbol": model.trade_symbol}
    elif market == "timeframe":
        problems = {"field": "timeframe", "reason": "model_timeframe_mismatch", "model_timeframe": model.timeframe}
    elif model.status not in _BINDABLE_MODEL_STATUSES:
        problems = {"field": "model_version", "reason": "model_not_bindable", "model_status": model.status}
    elif mode not in _MECHANICAL_MODES and (model.status == MODEL_MECHANICAL or is_mechanical(model.metadata_json)):
        problems = {"field": "model_version", "reason": "mechanical_model_live", "mode": mode}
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
        mechanical = await mechanical_versions(session, rows)
    return BotPage(items=[bot_payload(row, mechanical) for row in rows], next_cursor=next_cursor)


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
        base = await _bot_out(session, bot)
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
        "(допуск акаунта, `HOST_ID`, Emergency Stop/`HALTED`, придатна модель для символу й таймфрейму бота "
        "(`model_market_differs`), модель не на паузі дрейфу, вільний символ, дані моделі на ринку режиму). "
        "Live — з підтвердженням людини в тому самому запиті: "
        "`X-Confirm-Token` і `X-Confirm-Phrase` = `START LIVE <symbol> <model_version>`."
    ),
)
async def start(bot_id: BotIdPath, request: Request, confirmation: ConfirmationHeaders) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    trading = _trading_of(ctx)
    current = await _read_bot(sessions, bot_id)
    confirm_audit_id: int | None = None
    if current.mode == "live" and current.status == "STOPPED" and current.model_version is not None:
        confirm_audit_id = await confirm_action(
            request,
            sessions,
            confirmation,
            action=AUDIT_ACTION_BOT_START_LIVE,
            phrase=start_live_phrase(current.symbol, current.model_version),
            account_id=current.account_id,
            bot_id=current.id,
            target=current.model_version,
        )
    try:
        await start_bot(
            sessions,
            bot_id,
            settings=_settings(ctx),
            checked_since_ms=trading.process_started_at_ms,
            assembled=trading.assembled,
            confirm_audit_id=confirm_audit_id,
            model_loader=ctx.model_loader,
        )
    except BotControlRefused as refused:
        hint = await _confirm_hint(
            sessions,
            refused,
            bot_id,
            lambda fresh: (
                None
                if fresh.model_version is None
                else (AUDIT_ACTION_BOT_START_LIVE, start_live_phrase(fresh.symbol, fresh.model_version))
            ),
        )
        raise _refused(refused, confirm=hint) from refused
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
        "Попередній pending замінюється. Зупиненому боту не призначається. Модель іншого символу чи таймфрейму "
        "— 409 (`model_market_differs`). Live — з підтвердженням людини: "
        "`X-Confirm-Token` і `X-Confirm-Phrase` = `SWAP LIVE <symbol> <model_version>`."
    ),
)
async def set_pending(
    bot_id: BotIdPath, body: PendingModelRequest, request: Request, confirmation: ConfirmationHeaders
) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    current = await _read_bot(sessions, bot_id)
    confirm_audit_id: int | None = None
    if _swap_needs_confirmation(current, body.model_version):
        confirm_audit_id = await confirm_action(
            request,
            sessions,
            confirmation,
            action=AUDIT_ACTION_BOT_MODEL_SWAP_LIVE,
            phrase=swap_live_phrase(current.symbol, body.model_version),
            account_id=current.account_id,
            bot_id=current.id,
            target=body.model_version,
            payload={"kind": "SET"},
        )
    try:
        await set_pending_model(
            sessions, bot_id, body.model_version, confirm_audit_id=confirm_audit_id, model_loader=ctx.model_loader
        )
    except BotControlRefused as refused:
        hint = await _confirm_hint(
            sessions,
            refused,
            bot_id,
            lambda fresh: (AUDIT_ACTION_BOT_MODEL_SWAP_LIVE, swap_live_phrase(fresh.symbol, body.model_version)),
        )
        raise _refused(refused, confirm=hint) from refused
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
        "Попередньої моделі немає — 409 (`no_previous_model`), вона для іншого символу чи таймфрейму — 409 "
        "(`model_market_differs`). Live — з підтвердженням людини: `X-Confirm-Token` і "
        "`X-Confirm-Phrase` = `ROLLBACK LIVE <symbol> <previous_model_version>`."
    ),
)
async def rollback(bot_id: BotIdPath, request: Request, confirmation: ConfirmationHeaders) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    current = await _read_bot(sessions, bot_id)
    confirm_audit_id: int | None = None
    previous = current.previous_model_version
    if previous is not None and _swap_needs_confirmation(current, previous):
        confirm_audit_id = await confirm_action(
            request,
            sessions,
            confirmation,
            action=AUDIT_ACTION_BOT_MODEL_SWAP_LIVE,
            phrase=rollback_live_phrase(current.symbol, previous),
            account_id=current.account_id,
            bot_id=current.id,
            target=previous,
            payload={"kind": "ROLLBACK"},
        )
    try:
        await rollback_model(sessions, bot_id, confirm_audit_id=confirm_audit_id, model_loader=ctx.model_loader)
    except BotControlRefused as refused:
        hint = await _confirm_hint(
            sessions,
            refused,
            bot_id,
            lambda fresh: (
                None
                if fresh.previous_model_version is None
                else (
                    AUDIT_ACTION_BOT_MODEL_SWAP_LIVE,
                    rollback_live_phrase(fresh.symbol, fresh.previous_model_version),
                )
            ),
        )
        raise _refused(refused, confirm=hint) from refused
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


# --- ручне зняття причини паузи (T6.2) ---


@router.delete(
    "/{bot_id}/pause-reasons/{reason}",
    response_model=BotOut,
    summary="Зняти причину паузи «лише вручну»",
    dependencies=[Depends(require_instance_lock)],
    responses={**_BOT_ERRORS, **_LIVE_ERRORS},
    description=(
        "Знімає одну причину, яку автоматично не знімає ніщо (ТЗ §6.1): `DRIFT`, `MODEL_UNDERPERFORMS`, "
        "`UNKNOWN_POSITION`, `FOREIGN_HOST_ORDERS` (`MANUAL` — `/resume`). Бот виходить з паузи, коли знято всі "
        "причини; у `RUNNING` — лише при порожньому допуску акаунта (`trading_blocked`). `DRIFT` не знімається, поки "
        "остання перевірка дрейфу моделі каже «пауза» (`drift_paused`). Причини немає — без змін. Live — з "
        "підтвердженням людини: `X-Confirm-Token` і `X-Confirm-Phrase` = `RESUME LIVE <symbol> <reason>`."
    ),
)
async def release_reason(
    bot_id: BotIdPath,
    reason: Annotated[ReleasableReason, Path(description="Причина паузи, яку знімає людина")],
    request: Request,
    confirmation: ConfirmationHeaders,
) -> BotOut:
    sessions = db_sessions(request)
    ctx = context(request)
    trading = _trading_of(ctx)
    current = await _read_bot(sessions, bot_id)
    confirm_audit_id: int | None = None
    if current.mode == "live" and reason in current.pause_reasons:
        confirm_audit_id = await confirm_action(
            request,
            sessions,
            confirmation,
            action=AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE,
            phrase=resume_live_phrase(current.symbol, reason),
            account_id=current.account_id,
            bot_id=current.id,
            # Прив'язка до версії рядка, яку прочитав цей запит (а не тієї, що була на екрані людини): підтвердження
            # діє лише для цього стану бота і лише раз; бот змінився між читанням і операцією — `confirmation_rejected`
            # (403 `CONFIRMATION_INVALID`), людина підтверджує ще раз.
            target=release_confirmation_target(reason, current.version),
        )
    try:
        change = await release_pause_reason(
            sessions,
            bot_id,
            reason,
            settings=_settings(ctx),
            checked_since_ms=trading.process_started_at_ms,
            confirm_audit_id=confirm_audit_id,
        )
    except BotControlRefused as refused:
        hint = await _confirm_hint(
            sessions,
            refused,
            bot_id,
            lambda fresh: (AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE, resume_live_phrase(fresh.symbol, reason)),
        )
        raise _refused(refused, confirm=hint) from refused
    bot = await _read_bot(sessions, bot_id)
    if change is not None:
        await _record(request, sessions, action=AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE, bot=bot, target=reason)
    return bot


@router.post(
    "/{bot_id}/test",
    response_model=ManualOrderOut,
    summary="Тестовий вхід [Test Long] / [Test Short]",
    dependencies=[Depends(require_instance_lock)],
    responses={
        **_BOT_ERRORS,
        403: {
            "model": ErrorResponse,
            "description": "Немає підтвердження (CONFIRMATION_REQUIRED) або воно не збіглося (CONFIRMATION_INVALID)",
        },
    },
    description=(
        "Лише Demo і Testnet. Розмір — `calc_position_size` за `risk_config` акаунта, стоп — `sl_pct` від "
        "котирування (за замовчуванням 1%), без take-profit і time-stop. Вхід іде через `RiskGate` (допуск без "
        "сигналу). Потребує підтвердження: `X-Confirm-Phrase` = `TEST LONG <symbol>` або `TEST SHORT <symbol>`. "
        "Live — 409 `manual_test_live` ще до діалогу."
    ),
)
async def manual_test(
    bot_id: BotIdPath, body: ManualTestIn, request: Request, confirmation: ConfirmationHeaders
) -> ManualOrderOut:
    sessions = db_sessions(request)
    bot = await _read_bot(sessions, bot_id)
    if bot.mode == "live":
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Команду відхилено: manual_test_live",
            details={"command": "manual_test", "reason": "manual_test_live"},
        )
    if bot.status != "RUNNING":
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Команду відхилено: bot_not_running",
            details={"command": "manual_test", "reason": "bot_not_running", "status": bot.status},
        )
    trading = _trading_of(context(request))
    if bot.account_id not in trading.assembled:
        raise ApiError(
            409,
            ErrorCode.ACCOUNT_NOT_ASSEMBLED,
            "Акаунт не зібраний цим процесом",
            details={"command": "manual_test", "reason": "account_not_assembled"},
        )
    audit_id = await confirm_action(
        request,
        sessions,
        confirmation,
        action=AUDIT_ACTION_BOT_MANUAL_TEST,
        phrase=manual_test_phrase(body.side, bot.symbol),
        account_id=bot.account_id,
        bot_id=bot.id,
        target=body.side,
    )
    try:
        result = await trading.place_manual_test(
            account_id=bot.account_id,
            bot_id=bot.id,
            side=PositionSide(body.side),
            sl_pct=body.sl_pct,
            confirm_audit_id=audit_id,
        )
    except KeyError as exc:
        raise ApiError(409, ErrorCode.ACCOUNT_NOT_ASSEMBLED, "Акаунт не зібраний цим процесом") from exc
    except ManualRefused as exc:
        raise manual_refusal(exc, command="manual_test") from exc
    return manual_out(result)


def _swap_needs_confirmation(bot: BotOut, target: str) -> bool:
    """Чи дійде призначення pending-моделі до перевірки підтвердження Live (`bot_control._request_swap`): інакше
    відмову (`stopped`, `not_active`, `no_model`, `same_model`) дає операція без діалогу з людиною."""
    return (
        bot.mode == "live"
        and bot.status not in NO_PENDING_STATUSES
        and bot.model_version is not None
        and target != bot.model_version
    )


def _settings(ctx: ApiContext) -> Settings:
    return ctx.settings
