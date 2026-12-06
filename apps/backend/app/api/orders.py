"""Група `/orders` (ТЗ §16, T6.1 2/4): ордери, лише читання. Ордери створює й веде тільки торговий процес
(`app/trading/submission.py`); API їх не змінює. Числа — рядками (`DecimalStr`)."""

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
    OrderIdPath,
    PageCursor,
    PageLimit,
    PositionIdFilter,
    SymbolFilter,
    fetch_page,
    one_of,
)
from app.api.context import db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.trading.models import ORDER_STATES, Order

router = APIRouter(prefix="/orders", tags=["orders"])


class OrderOut(ApiModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    """Ідентифікатор ордера."""
    account_id: uuid.UUID
    """Акаунт біржі."""
    mode: str
    """Режим: `demo` / `testnet` / `live`."""
    bot_id: uuid.UUID | None
    """`null` — ордер без бота (імпортований при звірці чи створений біржею)."""
    origin: str
    """`BOT` / `MANUAL_TEST` / `ORPHAN` / `EXCHANGE` (ТЗ §7, §11.4)."""
    signal_id: uuid.UUID | None
    """Сигнал, що породив ордер; `null` — ордер без сигналу."""
    position_id: uuid.UUID | None
    """Позиція, до якої належить ордер; `null` — ще не прив'язано."""
    client_order_id: str | None
    """`clientOrderId`, записаний до відправки (write-ahead)."""
    exchange_order_id: str | None
    """Ідентифікатор ордера на біржі; `null` — біржа ще не підтвердила."""
    symbol: str
    """Символ USDT-perpetual."""
    side: str
    """`BUY` / `SELL`."""
    order_type: str
    """`MARKET` / `LIMIT`."""
    reduce_only: bool
    """`true` — ордер лише зменшує позицію."""
    time_in_force: str | None
    """Строк дії (`GTC`, `IOC`, …); `null` — за замовчуванням біржі."""
    qty: DecimalStr
    """Кількість у базовій монеті (рядок)."""
    price: DecimalStr | None
    """Ціна ліміт-ордера; `null` — ринковий."""
    sl_price: DecimalStr | None
    """Stop-loss, прикріплений до ордера; `null` — немає."""
    tp_price: DecimalStr | None
    """Take-profit, прикріплений до ордера; `null` — немає."""
    state: str
    """Стан за графом ТЗ §7.1 (`SUBMISSION_UNKNOWN` — результат відправки невідомий)."""
    filled_qty: DecimalStr
    """Виконана кількість, лише з `fills` (рядок)."""
    reject_code: str | None
    """Код відмови біржі; `null` — відмови не було."""
    reject_reason: str | None
    """Причина відмови (текст біржі без секретів); `null` — відмови не було."""
    exit_reason: str | None
    """`TIME_STOP` — вихід за часом."""
    created_at_ms: int
    """Час створення запису, мс UTC."""
    updated_at_ms: int
    """Час останньої зміни, мс UTC."""
    submitted_at_ms: int | None
    """Час відправки на біржу, мс UTC; `null` — ще не відправлено."""


class OrderPage(ApiModel):
    items: list[OrderOut]
    """Ордери сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


@router.get(
    "",
    response_model=OrderPage,
    summary="Список ордерів",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`.",
)
async def list_orders(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    state: Annotated[
        str | None, Query(pattern=one_of(ORDER_STATES), description="Лише ордери в цьому стані (ТЗ §7.1)")
    ] = None,
    bot_id: BotIdFilter = None,
    account_id: AccountIdFilter = None,
    position_id: PositionIdFilter = None,
    symbol: SymbolFilter = None,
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
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
)
async def get_order(order_id: OrderIdPath, request: Request) -> OrderOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        row = await session.get(Order, order_id)
    if row is None:
        raise ApiError(404, ErrorCode.ORDER_NOT_FOUND, "Ордера немає")
    return OrderOut.model_validate(row)
