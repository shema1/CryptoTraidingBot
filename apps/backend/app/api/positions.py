"""Група `/positions` (ТЗ §16, T6.1 2/4): позиції ботів, лише читання. Розмір, ціни й PnL — кеш `positions`
(істина — `fills` і біржа, ТЗ §9); числа — рядками (`DecimalStr`)."""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select

from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    DecimalStr,
    PageCursor,
    PageLimit,
    fetch_page,
    one_of,
)
from app.api.context import db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.core.db import SYMBOL_RE
from app.trading.models import POSITION_STATUSES, Position

router = APIRouter(prefix="/positions", tags=["positions"])


class PositionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    bot_id: uuid.UUID
    account_id: uuid.UUID
    # Режим бота: `demo` / `testnet` / `live`.
    mode: str
    symbol: str
    # `LONG` / `SHORT`.
    side: str
    # `OPEN` / `CLOSED` / `CLOSED_EXTERNALLY`.
    status: str
    # Кількість у базовій монеті (рядок).
    qty: DecimalStr
    entry_price: DecimalStr | None
    sl_price: DecimalStr | None
    tp_price: DecimalStr | None
    # `PROTECTED` — біржовий SL підтверджено; `ENTRY_FILLED_UNPROTECTED` — позиція без підтвердженого SL (ТЗ §9.2).
    protection_status: str | None
    # З якого моменту позиція без підтвердженого SL, мс UTC.
    unprotected_since_ms: int | None
    # ATR(t-1) на момент входу й time-stop у барах (ТЗ §6.6).
    entry_atr: DecimalStr | None
    max_hold_bars: int | None
    signal_id: uuid.UUID | None
    model_version: str | None
    # PnL у USDT, лише з `fills` (після закриття).
    realized_pnl: DecimalStr | None
    close_reason: str | None
    opened_at_ms: int
    closed_at_ms: int | None
    updated_at_ms: int


class PositionPage(BaseModel):
    items: list[PositionOut]
    # `null` — це остання сторінка.
    next_cursor: str | None


@router.get(
    "",
    response_model=PositionPage,
    summary="Список позицій",
    responses={503: {"model": ErrorResponse, "description": "БД недоступна (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_positions(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    status: Annotated[str | None, Query(pattern=one_of(POSITION_STATUSES))] = None,
    bot_id: uuid.UUID | None = None,
    account_id: uuid.UUID | None = None,
    symbol: Annotated[str | None, Query(pattern=SYMBOL_RE)] = None,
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
        503: {"model": ErrorResponse, "description": "БД недоступна (DATABASE_UNAVAILABLE)"},
    },
)
async def get_position(position_id: uuid.UUID, request: Request) -> PositionOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        row = await session.get(Position, position_id)
    if row is None:
        raise ApiError(404, ErrorCode.POSITION_NOT_FOUND, "Позиції немає")
    return PositionOut.model_validate(row)
