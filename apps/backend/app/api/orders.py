"""Група `/orders` (ТЗ §16, T6.1 2/4): ордери, лише читання. Ордери створює й веде тільки торговий процес
(`app/trading/submission.py`); API їх не змінює. Числа — рядками (`DecimalStr`)."""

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
from app.trading.models import ORDER_STATES, Order

router = APIRouter(prefix="/orders", tags=["orders"])


class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    account_id: uuid.UUID
    mode: str
    # `null` — ордер без бота (імпортований при звірці чи створений біржею).
    bot_id: uuid.UUID | None
    # `BOT` / `MANUAL_TEST` / `ORPHAN` / `EXCHANGE` (ТЗ §7, §11.4).
    origin: str
    signal_id: uuid.UUID | None
    position_id: uuid.UUID | None
    client_order_id: str | None
    exchange_order_id: str | None
    symbol: str
    # `BUY` / `SELL`.
    side: str
    # `MARKET` / `LIMIT`.
    order_type: str
    reduce_only: bool
    time_in_force: str | None
    qty: DecimalStr
    price: DecimalStr | None
    sl_price: DecimalStr | None
    tp_price: DecimalStr | None
    # Стан за графом ТЗ §7.1 (`SUBMISSION_UNKNOWN` — результат відправки невідомий).
    state: str
    filled_qty: DecimalStr
    reject_code: str | None
    reject_reason: str | None
    # `TIME_STOP` — вихід за часом.
    exit_reason: str | None
    created_at_ms: int
    updated_at_ms: int
    submitted_at_ms: int | None


class OrderPage(BaseModel):
    items: list[OrderOut]
    # `null` — це остання сторінка.
    next_cursor: str | None


@router.get(
    "",
    response_model=OrderPage,
    summary="Список ордерів",
    responses={503: {"model": ErrorResponse, "description": "БД недоступна (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_orders(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    state: Annotated[str | None, Query(pattern=one_of(ORDER_STATES))] = None,
    bot_id: uuid.UUID | None = None,
    account_id: uuid.UUID | None = None,
    position_id: uuid.UUID | None = None,
    symbol: Annotated[str | None, Query(pattern=SYMBOL_RE)] = None,
) -> OrderPage:
    sessions = db_sessions(request)
    stmt = select(Order)
    if state is not None:
        stmt = stmt.where(Order.state == state)
    if bot_id is not None:
        stmt = stmt.where(Order.bot_id == bot_id)
    if account_id is not None:
        stmt = stmt.where(Order.account_id == account_id)
    if position_id is not None:
        stmt = stmt.where(Order.position_id == position_id)
    if symbol is not None:
        stmt = stmt.where(Order.symbol == symbol)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=Order.created_at_ms, id_col=Order.id, limit=limit, cursor=cursor
        )
    return OrderPage(items=[OrderOut.model_validate(row) for row in rows], next_cursor=next_cursor)


@router.get(
    "/{order_id}",
    response_model=OrderOut,
    summary="Картка ордера",
    responses={
        404: {"model": ErrorResponse, "description": "Ордера немає (ORDER_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "БД недоступна (DATABASE_UNAVAILABLE)"},
    },
)
async def get_order(order_id: uuid.UUID, request: Request) -> OrderOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        row = await session.get(Order, order_id)
    if row is None:
        raise ApiError(404, ErrorCode.ORDER_NOT_FOUND, "Ордера немає")
    return OrderOut.model_validate(row)
