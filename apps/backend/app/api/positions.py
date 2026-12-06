"""Група `/positions` (ТЗ §16, T6.1 2/4): позиції ботів, лише читання. Розмір, ціни й PnL — кеш `positions`
(істина — `fills` і біржа, ТЗ §9); числа — рядками (`DecimalStr`)."""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Query, Request
from pydantic import ConfigDict
from sqlalchemy import select

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    AccountIdFilter,
    BotIdFilter,
    DecimalStr,
    PageCursor,
    PageLimit,
    PositionIdPath,
    SymbolFilter,
    fetch_page,
    one_of,
)
from app.api.context import db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.trading.models import POSITION_STATUSES, Position

router = APIRouter(prefix="/positions", tags=["positions"])


class PositionOut(ApiModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    """Ідентифікатор позиції."""
    bot_id: uuid.UUID
    """Бот, якому належить позиція."""
    account_id: uuid.UUID
    """Акаунт біржі."""
    mode: str
    """Режим бота: `demo` / `testnet` / `live`."""
    symbol: str
    """Символ USDT-perpetual."""
    side: str
    """`LONG` / `SHORT`."""
    status: str
    """`OPEN` / `CLOSED` / `CLOSED_EXTERNALLY`."""
    qty: DecimalStr
    """Кількість у базовій монеті (рядок)."""
    entry_price: DecimalStr | None
    """Середня ціна входу, лише з `fills`; `null` — fills ще немає."""
    sl_price: DecimalStr | None
    """Біржовий stop-loss; `null` — немає."""
    tp_price: DecimalStr | None
    """Take-profit; `null` — не задано."""
    protection_status: str | None
    """`PROTECTED` — біржовий SL підтверджено; `ENTRY_FILLED_UNPROTECTED` — позиція без підтвердженого SL (ТЗ §9.2)."""
    unprotected_since_ms: int | None
    """З якого моменту позиція без підтвердженого SL, мс UTC."""
    entry_atr: DecimalStr | None
    """ATR(t-1) на момент входу (ТЗ §6.6)."""
    max_hold_bars: int | None
    """Time-stop позиції, барів (ТЗ §6.6)."""
    signal_id: uuid.UUID | None
    """Сигнал, що відкрив позицію; `null` — позиція без сигналу."""
    model_version: str | None
    """Версія моделі на момент входу."""
    realized_pnl: DecimalStr | None
    """PnL у USDT, лише з `fills` (після закриття)."""
    close_reason: str | None
    """Причина закриття (напр. `EXTERNAL` — закрито поза ботом, `FLIPPED` — розворот); `null` — позиція відкрита."""
    opened_at_ms: int
    """Час відкриття, мс UTC."""
    closed_at_ms: int | None
    """Час закриття, мс UTC; `null` — відкрита."""
    updated_at_ms: int
    """Час останньої зміни, мс UTC."""


class PositionPage(ApiModel):
    items: list[PositionOut]
    """Позиції сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


@router.get(
    "",
    response_model=PositionPage,
    summary="Список позицій",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_positions(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    status: Annotated[
        str | None, Query(pattern=one_of(POSITION_STATUSES), description="Лише позиції в цьому статусі")
    ] = None,
    bot_id: BotIdFilter = None,
    account_id: AccountIdFilter = None,
    symbol: SymbolFilter = None,
) -> PositionPage:
    sessions = db_sessions(request)
    stmt = select(Position)
    if status is not None:
        stmt = stmt.where(Position.status == status)
    if bot_id is not None:
        stmt = stmt.where(Position.bot_id == bot_id)
    if account_id is not None:
        stmt = stmt.where(Position.account_id == account_id)
    if symbol is not None:
        stmt = stmt.where(Position.symbol == symbol)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=Position.opened_at_ms, id_col=Position.id, limit=limit, cursor=cursor
        )
    return PositionPage(items=[PositionOut.model_validate(row) for row in rows], next_cursor=next_cursor)


@router.get(
    "/{position_id}",
    response_model=PositionOut,
    summary="Картка позиції",
    responses={
        404: {"model": ErrorResponse, "description": "Позиції немає (POSITION_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
)
async def get_position(position_id: PositionIdPath, request: Request) -> PositionOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        row = await session.get(Position, position_id)
    if row is None:
        raise ApiError(404, ErrorCode.POSITION_NOT_FOUND, "Позиції немає")
    return PositionOut.model_validate(row)
