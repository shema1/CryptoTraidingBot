"""Інваріанти після відновлення chaos-сценарію (ТЗ §18.2, skill chaos-scenario).

Перевіряють стан БД і фейкової біржі, а не проміжні кроки сценарію.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from decimal import Decimal

from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.exchange.fake import FakeExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.protection.positions import load_position_legs, track_position
from app.risk.models import LedgerEntry
from app.trading.models import Bot, Fill, Order, OrderEvent, Position
from app.trading.order_state import SubmissionBlocked, check_entry_allowed
from app.trading.pnl import FillLeg

UNRESOLVED = ("SUBMITTING", "SUBMISSION_UNKNOWN")


async def assert_recovered(
    sessions: async_sessionmaker[AsyncSession],
    fake: FakeExchangeAdapter,
    *,
    account_id: uuid.UUID,
    bot_id: uuid.UUID,
    now_ms: int,
    escalation_ms: int,
    protection_timeout_ms: int,
    expect_bot: str,
    expect_pause: Sequence[str] = (),
    entries_blocked: bool,
    block_reason: str | None = None,
    logs: Sequence[Mapping[str, object]] | None = None,
    notifications: Sequence[tuple[str, str]] = (),
) -> None:
    """Усі інваріанти skill після відновлення. `notifications` — (подія, рівень логу); доставка в Telegram — T5.6."""
    async with sessions() as session, session.begin():
        orders = list((await session.scalars(select(Order).where(Order.account_id == account_id))).all())
        fills = list((await session.scalars(select(Fill).where(Fill.account_id == account_id))).all())
        positions = list((await session.scalars(select(Position).where(Position.account_id == account_id))).all())
        bot = (await session.execute(select(Bot).where(Bot.id == bot_id))).scalar_one()
        unknown_since = await _unresolved_since(session, account_id)
        closed_pnl = [
            await _closed_pnl(session, position) for position in positions if position.closed_at_ms is not None
        ]
        try:
            await check_entry_allowed(session, bot_id)
        except SubmissionBlocked as blocked:
            entry_reason: str | None = blocked.reason
        else:
            entry_reason = None

    client_ids = [order.client_order_id for order in orders if order.client_order_id is not None]
    assert len(client_ids) == len(set(client_ids))
    exec_ids = [db_fill.exec_id for db_fill in fills]
    assert len(exec_ids) == len(set(exec_ids))

    open_positions = [position for position in positions if position.status == "OPEN"]
    open_symbols = [position.symbol for position in open_positions]
    assert len(open_symbols) == len(set(open_symbols))

    for position in open_positions:
        if position.protection_status == "PROTECTED":
            assert position.sl_price is not None
            assert position.sl_price > 0
            assert position.unprotected_since_ms is None
        else:
            # Ще без підтвердженого SL — не довше вікна захисту (ТЗ §9.2).
            assert position.unprotected_since_ms is not None
            assert now_ms - position.unprotected_since_ms <= protection_timeout_ms, position.symbol

    for state, since in unknown_since.items():
        assert now_ms - since <= escalation_ms, (state, since)

    assert (bot.status, list(bot.pause_reasons)) == (expect_bot, list(expect_pause))
    if entries_blocked:
        assert entry_reason == block_reason
    else:
        assert entry_reason is None

    exchange_positions = await fake.fetch_positions(priority=RequestPriority.RECONCILE)
    by_symbol = {position.symbol: position for position in open_positions}
    for exchange_position in exchange_positions:
        owned = by_symbol.get(exchange_position.symbol)
        if owned is None:
            assert bot.status != "RUNNING", exchange_position.symbol
            continue
        assert exchange_position.qty == owned.qty
        assert exchange_position.stop_loss is not None
        assert exchange_position.stop_loss > 0

    ours = {order.client_order_id for order in orders if order.client_order_id is not None}
    exchange_fills = await fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0)
    by_exec = {execution.exec_id: execution for execution in exchange_fills}
    assert set(exec_ids) <= set(by_exec)
    ours_on_exchange = [execution for execution in exchange_fills if execution.client_order_id in ours]
    assert {execution.exec_id for execution in ours_on_exchange} <= set(exec_ids)
    for db_fill in fills:
        execution = by_exec[db_fill.exec_id]
        assert (db_fill.price, db_fill.qty, db_fill.fee) == (execution.price, execution.qty, execution.fee)
    for realized, side, legs, funding in closed_pnl:
        rebuilt = [
            FillLeg(
                exec_id=by_exec[leg.exec_id].exec_id,
                side=by_exec[leg.exec_id].side.value,
                price=by_exec[leg.exec_id].price,
                qty=by_exec[leg.exec_id].qty,
                fee=by_exec[leg.exec_id].fee,
                fee_currency=by_exec[leg.exec_id].fee_currency,
                ts_ms=by_exec[leg.exec_id].ts_ms,
            )
            for leg in legs
        ]
        track = track_position(side, rebuilt)
        assert realized == track.realized_pnl - track.fees + funding

    if logs is not None:
        seen = {(entry.get("event"), entry.get("log_level")) for entry in logs}
        missing = [item for item in notifications if item not in seen]
        assert missing == []


async def _closed_pnl(session: AsyncSession, position: Position) -> tuple[Decimal, str, list[FillLeg], Decimal]:
    """PnL закритої позиції і її fills: звіряється з тими самими виконаннями біржі."""
    assert position.realized_pnl is not None
    assert position.closed_at_ms is not None
    legs = await load_position_legs(session, position=position, start_ms=position.opened_at_ms)
    funding = await session.scalar(
        select(func.coalesce(func.sum(LedgerEntry.amount), 0)).where(
            and_(
                LedgerEntry.account_id == position.account_id,
                LedgerEntry.kind == "FUNDING",
                LedgerEntry.symbol == position.symbol,
                LedgerEntry.ts_ms > position.opened_at_ms,
                LedgerEntry.ts_ms <= position.closed_at_ms,
            )
        )
    )
    assert funding is not None
    return position.realized_pnl, position.side, legs, Decimal(funding)


async def _unresolved_since(session: AsyncSession, account_id: uuid.UUID) -> dict[str, int]:
    rows = (
        await session.execute(
            select(Order.state, func.min(OrderEvent.ts_ms))
            .join(OrderEvent, OrderEvent.order_id == Order.id)
            .where(
                Order.account_id == account_id,
                Order.state.in_(UNRESOLVED),
                OrderEvent.to_state == Order.state,
            )
            .group_by(Order.state)
        )
    ).all()
    return {state: int(ts) for state, ts in rows}
