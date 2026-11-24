"""Спільний «світ» тестів PPM: акаунт, бот, ордери в потрібному стані й fills — справжня тестова БД (T4.3).

Ордери проходять граф машини станів так само, як у проді (`create_order` → `begin_submission` → факт біржі); fills
пишуться через `fills.ingest_fill` — PPM бачить ту саму БД, що побачив би після WS/REST.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.exchange.types import ExecType, Side
from app.exchange.types import Fill as ExchangeFill
from app.risk.permit import EntryPermit
from app.trading.fills import FillResult, ingest_fill
from app.trading.models import Position
from app.trading.order_state import NewOrder, OrderRef, begin_submission, create_order, transition_order
from tests.db.factories import make_account, make_bot, make_model
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.permits import permit_for

D = Decimal
HOST = "aa"


@dataclass
class World:
    sessions: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    account: uuid.UUID
    bot: uuid.UUID
    mode: str = "demo"


async def make_world(engine: AsyncEngine, *, status: str = "RUNNING") -> World:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model, status=status)
    return World(sessions=async_sessionmaker(engine, expire_on_commit=False), engine=engine, account=account, bot=bot)


def _new_order(
    world: World,
    *,
    side: str,
    qty: str,
    reduce_only: bool,
    sl: str | None,
    tp: str | None,
    symbol: str,
    bot: uuid.UUID | None = None,
) -> NewOrder:
    return NewOrder(
        account_id=world.account,
        mode=world.mode,
        bot_id=world.bot if bot is None else bot,
        origin="BOT" if reduce_only else "MANUAL_TEST",
        symbol=symbol,
        side=side,
        order_type="MARKET",
        reduce_only=reduce_only,
        qty=D(qty),
        sl_price=None if sl is None else D(sl),
        tp_price=None if tp is None else D(tp),
    )


async def created_order(
    world: World,
    *,
    side: str,
    qty: str,
    reduce_only: bool,
    sl: str | None = None,
    tp: str | None = None,
    symbol: str = SYMBOL,
    bot: uuid.UUID | None = None,
) -> tuple[OrderRef, EntryPermit | None]:
    """Ордер у `CREATED` (вхід — `MANUAL_TEST` з допуском; вихід — `BOT` `reduceOnly`) і допуск входу."""
    order = _new_order(world, side=side, qty=qty, reduce_only=reduce_only, sl=sl, tp=tp, symbol=symbol, bot=bot)
    permit = None if reduce_only else permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    return ref, permit


async def open_order(
    world: World,
    *,
    side: str,
    qty: str,
    reduce_only: bool = False,
    sl: str | None = None,
    tp: str | None = None,
    symbol: str = SYMBOL,
) -> OrderRef:
    """Ордер, прийнятий біржею (`OPEN`, id біржі `ex-<id>`)."""
    ref, permit = await created_order(world, side=side, qty=qty, reduce_only=reduce_only, sl=sl, tp=tp, symbol=symbol)
    ref = await begin_submission(world.sessions, ref, permit=permit)
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "OPEN", source="REST", exchange_order_id=f"ex-{ref.id.hex}")
        await session.commit()
    return ref


def exchange_fill(
    ref: OrderRef | None,
    *,
    side: str,
    qty: str,
    price: str = "60000",
    ts: int = FAKE_NOW_MS,
    fee: str = "0.33",
    symbol: str = SYMBOL,
    exec_type: ExecType = ExecType.TRADE,
    **overrides: Any,
) -> ExchangeFill:
    fields: dict[str, Any] = {
        "exec_id": f"e-{uuid.uuid4().hex}",
        "symbol": symbol,
        "exchange_order_id": f"ex-{ref.id.hex}" if ref is not None else f"exo-{uuid.uuid4().hex}",
        "client_order_id": None if ref is None else ref.client_order_id,
        "side": Side(side),
        "price": D(price),
        "qty": D(qty),
        "fee": D(fee),
        "fee_currency": "USDT",
        "is_maker": False,
        "exec_type": exec_type,
        "ts_ms": ts,
    }
    fields.update(overrides)
    return ExchangeFill(**fields)


async def record(world: World, fill: ExchangeFill, *, source: str = "WS") -> FillResult:
    return await ingest_fill(world.sessions, account_id=world.account, fill=fill, source=source)


async def positions(world: World) -> list[Position]:
    async with world.sessions() as session:
        rows = await session.execute(
            select(Position).where(Position.account_id == world.account).order_by(Position.opened_at_ms)
        )
        return list(rows.scalars())
