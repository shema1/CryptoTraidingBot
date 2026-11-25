"""Стан ордера біржі → стан ордера в БД: одне правило для потоку (`OrderUpdate`, T3.5) і REST-звірки відомих ордерів
(T4.4/T4.5, документ блоку Б1, розділи 3 і 6.3, крок 3).

`apply_exchange_order` шукає ордер акаунта за id біржі, далі за `clientOrderId`, і застосовує факт біржі:
- `OPEN`/`CANCELED` — `transition_order` з джерелом `WS`/`REST` (на першому факті — той самий id біржі); `SUBMITTING`
  + «Cancelled» (IOC без виконання раніше за відповідь REST) — `SUBMITTING → OPEN → CANCELED`; застарілий чи той самий
  статус — без переходу;
- `FILLED`/`PARTIALLY_FILLED` стан не змінюють (його ведуть fills), крім `Filled` reduceOnly-виходу, урізаного біржею
  до позиції (`order_state.truncated_exit_filled`, рішення 0035): `→ FILLED`, коли fills у БД досягли урізаної `qty`;
  `REJECTED` лишається `submission`;
- невідомий ордер з префіксом `tb`, розбіжність символу/сторони/`reduceOnly`/id, статус `UNKNOWN`, факт біржі про
  ордер у `CREATED`/`REJECTED` — CRITICAL і `ANOMALY` (викликач: тригер звірки / звірка невдала); ручний ордер з
  власним id — `NOT_OURS`; ордер біржі без id, якого немає в БД, — `UNCHANGED` (його імпортують fills).

Транзакцію відкриває й комітить викликач; програна гонка — `OrderConflict` (викликач перечитує й повторює).
"""

from __future__ import annotations

import uuid
from enum import StrEnum
from typing import Final, Literal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import get_logger
from app.exchange.types import ClientOrderIdOrigin, client_order_id_origin
from app.exchange.types import Order as ExchangeOrder
from app.trading.models import Order
from app.trading.order_state import (
    EXCHANGE_ID_EDGES,
    TRANSITION_SOURCES,
    OrderRef,
    exchange_target,
    transition_order,
    truncated_exit_filled,
)

__all__ = ["OrderApplyOutcome", "apply_exchange_order", "find_account_order", "order_log"]

_LOG = get_logger(__name__)

# Ордер у цих станах біржа мати не може: `CREATED` — ще не відправлено, `REJECTED` — «не знайдено»/відхилено.
_NEVER_ON_EXCHANGE: Final = frozenset({"CREATED", "REJECTED"})


class OrderApplyOutcome(StrEnum):
    APPLIED = "APPLIED"  # перехід записано
    UNCHANGED = "UNCHANGED"  # стан уже такий (або його ведуть fills / `submission`)
    NOT_OURS = "NOT_OURS"  # ручний ордер з власним id — звірка (§11.4)
    ANOMALY = "ANOMALY"  # факт біржі суперечить БД — CRITICAL уже в лозі


async def apply_exchange_order(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    order: ExchangeOrder,
    source: Literal["WS", "REST"],
    reason: str,
) -> OrderApplyOutcome:
    """Одна спроба застосувати факт біржі `order` (див. docstring модуля) у відкритій транзакції `session`."""
    log = {"account_id": str(account_id), "source": source, **order_log(order)}
    row = await find_account_order(session, account_id, order)
    if row is None:
        if order.client_order_id is None:
            # Ордер біржі (спрацювання SL/TP, ліквідація, ADL): fills імпортують його (`fills`).
            return OrderApplyOutcome.UNCHANGED
        if client_order_id_origin(order.client_order_id) is ClientOrderIdOrigin.NOT_BOT:
            return OrderApplyOutcome.NOT_OURS
        _LOG.critical("order_update_unknown_order", **log)
        return OrderApplyOutcome.ANOMALY
    if (
        row.symbol != order.symbol
        or row.side != order.side.value
        # Ордер біржі імпортують fills з `reduce_only` лише для ліквідації/ADL (T3.4) — для нього не порівнюємо.
        or (row.origin != "EXCHANGE" and row.reduce_only != order.reduce_only)
        or (row.exchange_order_id is not None and row.exchange_order_id != order.exchange_order_id)
        or (
            row.client_order_id is not None
            and order.client_order_id is not None
            and row.client_order_id != order.client_order_id
        )
    ):
        _LOG.critical("order_update_mismatch", order_id=str(row.id), state=row.state, **log)
        return OrderApplyOutcome.ANOMALY
    target = exchange_target(order.status)
    if target is None:
        _LOG.critical("order_update_unknown_status", order_id=str(row.id), state=row.state, **log)
        return OrderApplyOutcome.ANOMALY
    if row.state in _NEVER_ON_EXCHANGE and target != "REJECTED":
        # Ордер «не відправлено» / «не знайдено → REJECTED», а біржа його має: можлива подвійна позиція.
        _LOG.critical("order_update_contradicts_state", order_id=str(row.id), state=row.state, **log)
        return OrderApplyOutcome.ANOMALY
    truncated = target == "FILLED" and truncated_exit_filled(row, order)
    if target not in ("OPEN", "CANCELED") and not truncated:
        # FILLED / PARTIALLY_FILLED ведуть fills (крім урізаного виходу, рішення 0035); REJECTED — `submission`.
        return OrderApplyOutcome.UNCHANGED
    path = [target]
    if row.state == "SUBMITTING" and target == "CANCELED":
        # IOC без виконання: «Cancelled» прийшов раніше за відповідь REST. Обидва ребра — факти біржі.
        path = ["OPEN", "CANCELED"]
    ref = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
    known_id = row.exchange_order_id
    for step in path:
        sources = TRANSITION_SOURCES.get((ref.state, step))
        if sources is None or source not in sources:
            return OrderApplyOutcome.UNCHANGED  # застарілий чи той самий статус
        first_fact = known_id is None or (ref.state, step) in EXCHANGE_ID_EDGES
        ref = await transition_order(
            session,
            ref,
            step,
            source=source,
            reason=reason,
            exchange_order_id=order.exchange_order_id if first_fact else None,
            payload={"exchange_status": order.status.value, "filled_qty": order.filled_qty}
            | ({"exchange_qty": order.qty} if truncated else {}),
        )
        known_id = order.exchange_order_id
    _LOG.info("order_update_applied", order_id=str(row.id), state=ref.state, **log)
    return OrderApplyOutcome.APPLIED


async def find_account_order(session: AsyncSession, account_id: uuid.UUID, order: ExchangeOrder) -> Order | None:
    """Ордер акаунта за id біржі, далі за `clientOrderId`."""
    found = (
        await session.execute(
            select(Order).where(Order.account_id == account_id, Order.exchange_order_id == order.exchange_order_id)
        )
    ).scalar_one_or_none()
    if found is not None or order.client_order_id is None:
        return found
    return (
        await session.execute(
            select(Order).where(Order.account_id == account_id, Order.client_order_id == order.client_order_id)
        )
    ).scalar_one_or_none()


def order_log(order: ExchangeOrder) -> dict[str, object]:
    return {
        "symbol": order.symbol,
        "exchange_order_id": order.exchange_order_id,
        "client_order_id": order.client_order_id,
        "exchange_status": order.status.value,
    }
