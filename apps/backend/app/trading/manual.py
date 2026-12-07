"""Ручний тестовий вхід і закриття позиції з API (ТЗ §16, T6.2 4/4, рішення 0036 п. 6 і 0054).

`[Test Long]`/`[Test Short]` збільшують експозицію, тож ідуть лише через `RiskGate.admit_manual` (допуск без
сигналу) і лише в Demo/Testnet. Закриття — `reduceOnly`: допуск не потрібен і лок входів не береться.

Обидві дії вимагають підтвердження людини (`confirmed_audit_id`). Свіжість і одноразовість перевіряє ця операція
і тригер `ctb_order_confirmed_audit` (міграція 0018).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.models import AUDIT_ACTION_BOT_MANUAL_TEST, AUDIT_ACTION_POSITION_CLOSE, AuditLog
from app.core.clock import CLOCK_DRIFT_LIMIT_MS, now_ms
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import ExchangeError
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import PositionSide
from app.risk.gate import EntryRejection, ManualEntryRequest, RiskGate
from app.risk.permit import EntryPermit, PermitError
from app.trading.bot_control import LIVE_START_CONFIRM_MAX_AGE_MS
from app.trading.models import ORDER_TERMINAL_STATES, Bot, Order, Position
from app.trading.order_state import NewOrder, SubmissionBlocked, check_entry_allowed, create_order
from app.trading.submission import Sleep, SubmissionPolicy, submit_order

MANUAL_CLOSE_EXIT_REASON = "MANUAL_CLOSE"
_ENTRY_PRIORITY = RequestPriority.RECONCILE
_EXIT_PRIORITY = RequestPriority.PROTECTION
_CLOSE_SIDE = {"LONG": "SELL", "SHORT": "BUY"}


class ManualRefused(Exception):
    """Дію не виконано. `reason` — код для відповіді API."""

    def __init__(self, reason: str, details: Mapping[str, Any] | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.details: dict[str, Any] = dict(details or {})


@dataclass(frozen=True, slots=True)
class ManualOrderResult:
    """Стан ордера після `submit_order` (може бути ще не виконаний)."""

    order_id: uuid.UUID
    client_order_id: str
    state: str
    symbol: str
    side: str
    qty: Decimal
    sl_price: Decimal | None


async def place_manual_test(
    sessions: async_sessionmaker[AsyncSession],
    gate: RiskGate,
    adapter: ExchangeAdapter,
    *,
    reconcile: Callable[[str], Awaitable[None]],
    host_id: str,
    policy: SubmissionPolicy,
    sleeper: Sleep,
    bot_id: uuid.UUID,
    side: PositionSide,
    sl_pct: Decimal,
    confirm_audit_id: int,
) -> ManualOrderResult:
    """`[Test Long]`/`[Test Short]`: допуск gate, write-ahead і відправка. Live — відмова ще в gate."""
    if type(side) is not PositionSide:
        raise ValueError("side має бути PositionSide")
    request = ManualEntryRequest(bot_id=bot_id, side=side, sl_pct=sl_pct)
    async with gate.admit_manual(request) as outcome:
        if isinstance(outcome, EntryRejection):
            raise ManualRefused(str(outcome.reason), outcome.details)
        permit = outcome
        await _require_audit(
            sessions,
            audit_id=confirm_audit_id,
            action=AUDIT_ACTION_BOT_MANUAL_TEST,
            account_id=permit.account_id,
            bot_id=bot_id,
            target=side.value,
        )
        try:
            await _set_leverage(adapter, permit)
        except (TimeoutError, ExchangeError) as exc:
            raise ManualRefused("leverage_failed", {"error_type": type(exc).__name__}) from exc
        if not gate.entries_confirmed:
            raise ManualRefused("entries_not_confirmed")
        try:
            async with sessions() as session, session.begin():
                bot = await session.get(Bot, bot_id)
                if bot is None or bot.account_id != permit.account_id:
                    raise ManualRefused("bot_missing")
                if bot.mode == "live":
                    raise ManualRefused("manual_test_live")
                await check_entry_allowed(session, bot_id)
                await _require_audit_in(
                    session,
                    audit_id=confirm_audit_id,
                    action=AUDIT_ACTION_BOT_MANUAL_TEST,
                    account_id=permit.account_id,
                    bot_id=bot_id,
                    target=side.value,
                )
                order = NewOrder(
                    account_id=permit.account_id,
                    mode=bot.mode,
                    bot_id=permit.bot_id,
                    origin="MANUAL_TEST",
                    symbol=permit.symbol,
                    side="BUY" if permit.side is PositionSide.LONG else "SELL",
                    order_type="MARKET",
                    reduce_only=False,
                    qty=permit.qty,
                    sl_price=permit.stop_price,
                    tp_price=None,
                    confirmed_audit_id=confirm_audit_id,
                )
                ref = await create_order(session, order, host_id=host_id, permit=permit)
                placed = _placed(order, ref)
        except SubmissionBlocked as exc:
            raise ManualRefused(exc.reason) from exc
        except PermitError as exc:
            raise ManualRefused("permit_invalid", {"error": str(exc)[:200]}) from exc
        result = await submit_order(
            sessions,
            adapter,
            ref,
            priority=_ENTRY_PRIORITY,
            policy=policy,
            sleeper=sleeper,
            host_id=host_id,
            permit=permit,
            reconcile=reconcile,
        )
        return _with_state(placed, result.order)


async def close_position(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    *,
    reconcile: Callable[[str], Awaitable[None]],
    host_id: str,
    policy: SubmissionPolicy,
    sleeper: Sleep,
    position_id: uuid.UUID,
    confirm_audit_id: int,
) -> ManualOrderResult:
    """Закрити відкриту позицію `reduceOnly` market. Допуск RiskGate не потрібен."""
    position = await _open_position(sessions, position_id)
    try:
        exchange = await _exchange_leg(adapter, position)
    except ExchangeError as exc:
        raise ManualRefused("exchange_unavailable", {"error_type": type(exc).__name__}) from exc
    if exchange is None:
        raise ManualRefused("no_exchange_position")
    if exchange.side.value != position.side:
        raise ManualRefused("side_mismatch", {"exchange_side": exchange.side.value})
    if exchange.qty != position.qty:
        raise ManualRefused("position_size_mismatch", {"db_qty": str(position.qty), "exchange_qty": str(exchange.qty)})
    async with sessions() as session, session.begin():
        locked = await session.scalar(select(Position).where(Position.id == position_id).with_for_update())
        if locked is None or locked.status != "OPEN":
            raise ManualRefused("position_not_open")
        if locked.qty != exchange.qty or locked.side != position.side:
            raise ManualRefused("position_changed")
        in_flight = await session.scalar(
            select(Order.id).where(
                Order.position_id == position_id,
                Order.reduce_only.is_(True),
                Order.state.not_in(ORDER_TERMINAL_STATES),
            )
        )
        if in_flight is not None:
            raise ManualRefused("close_in_flight", {"order_id": str(in_flight)})
        await _require_audit_in(
            session,
            audit_id=confirm_audit_id,
            action=AUDIT_ACTION_POSITION_CLOSE,
            account_id=locked.account_id,
            bot_id=locked.bot_id,
            target=str(position_id),
        )
        order = NewOrder(
            account_id=locked.account_id,
            mode=locked.mode,
            bot_id=locked.bot_id,
            origin="BOT",
            symbol=locked.symbol,
            side=_CLOSE_SIDE[locked.side],
            order_type="MARKET",
            reduce_only=True,
            qty=exchange.qty,
            position_id=locked.id,
            exit_reason=MANUAL_CLOSE_EXIT_REASON,
            confirmed_audit_id=confirm_audit_id,
        )
        ref = await create_order(session, order, host_id=host_id, permit=None)
        placed = _placed(order, ref)
    result = await submit_order(
        sessions,
        adapter,
        ref,
        priority=_EXIT_PRIORITY,
        policy=policy,
        sleeper=sleeper,
        host_id=host_id,
        permit=None,
        reconcile=reconcile,
    )
    return _with_state(placed, result.order)


async def _open_position(sessions: async_sessionmaker[AsyncSession], position_id: uuid.UUID) -> Position:
    async with sessions() as session:
        row = await session.get(Position, position_id)
    if row is None:
        raise ManualRefused("position_not_found")
    if row.status != "OPEN":
        raise ManualRefused("position_not_open", {"status": row.status})
    return row


async def _exchange_leg(adapter: ExchangeAdapter, position: Position) -> Any:
    rows = await adapter.fetch_positions(priority=_EXIT_PRIORITY, symbols=[position.symbol])
    for row in rows:
        if row.symbol == position.symbol and row.qty > 0:
            return row
    return None


async def _set_leverage(adapter: ExchangeAdapter, permit: EntryPermit) -> None:
    timeout_s = permit.remaining_ms / 1_000
    if timeout_s <= 0:
        raise TimeoutError("допуск прострочено до set_leverage")
    await asyncio.wait_for(
        adapter.set_leverage(priority=_ENTRY_PRIORITY, symbol=permit.symbol, leverage=permit.leverage),
        timeout=timeout_s,
    )


async def _require_audit(sessions: async_sessionmaker[AsyncSession], **kwargs: Any) -> None:
    async with sessions() as session:
        await _require_audit_in(session, **kwargs)


async def _require_audit_in(
    session: AsyncSession,
    *,
    audit_id: int,
    action: str,
    account_id: uuid.UUID,
    bot_id: uuid.UUID | None,
    target: str,
) -> None:
    """Підтвердження цієї дії, акаунта, бота й цілі, не старше 10 хв і ще не прив'язане до ордера."""
    audit = await session.get(AuditLog, audit_id)
    used = await session.scalar(select(Order.id).where(Order.confirmed_audit_id == audit_id))
    current = now_ms()
    if (
        audit is None
        or audit.action != action
        or not audit.confirmed
        or audit.account_id != account_id
        or audit.bot_id != bot_id
        or audit.target != target
        or audit.ts_ms < current - LIVE_START_CONFIRM_MAX_AGE_MS
        or audit.ts_ms > current + CLOCK_DRIFT_LIMIT_MS
        or used is not None
    ):
        raise ManualRefused("confirmation_rejected", {"audit_id": audit_id})


def _placed(order: NewOrder, ref: Any) -> ManualOrderResult:
    if ref.client_order_id is None:
        raise RuntimeError("ордер людини без client_order_id")
    return ManualOrderResult(
        order_id=ref.id,
        client_order_id=ref.client_order_id,
        state=ref.state,
        symbol=order.symbol,
        side=order.side,
        qty=order.qty,
        sl_price=order.sl_price,
    )


def _with_state(placed: ManualOrderResult, ref: Any) -> ManualOrderResult:
    return ManualOrderResult(
        order_id=ref.id,
        client_order_id=ref.client_order_id or placed.client_order_id,
        state=ref.state,
        symbol=placed.symbol,
        side=placed.side,
        qty=placed.qty,
        sl_price=placed.sl_price,
    )
