"""Імпорт ордера-сироти (`ORPHAN`, ТЗ §11.4 рядок 1; T4.4): ордер з нашим `tb` + `HOST_ID`, якого немає в БД.

Рішення власника (2026-11-24): вхід-сирота прив'язується до активного бота символу, і PPM його усиновлює. Без бота
позицію ніхто не веде (`PositionAnomaly`, звірка — CRITICAL). Стан — за статусом біржі, далі його ведуть fills.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from app.exchange.types import (
    ExchangeOrderStatus,
    ExecType,
    OrderType,
    Side,
    TimeInForce,
    new_client_order_id,
)
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order as ExchangeOrder
from app.protection.positions import PositionAnomaly, apply_fill, unlinked_entries
from app.trading.fills import FillOutcome, record_fill
from app.trading.models import Order, OrderEvent, Position
from app.trading.order_state import (
    InvariantViolation,
    OrphanOrderImport,
    exchange_target,
    import_orphan_order,
)
from tests.db.factories import SYMBOL, make_account, make_bot

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
HOST = "k7"
NOW = 1_767_225_600_000


_FILLED_BY_STATUS = {ExchangeOrderStatus.FILLED: D("0.010"), ExchangeOrderStatus.PARTIALLY_FILLED: D("0.004")}


def _exchange_order(**overrides: Any) -> ExchangeOrder:
    """Факт біржі; виконана кількість узгоджена зі статусом (валідатор `Order`): `FILLED` — уся, частковий — 0,004."""
    filled = _FILLED_BY_STATUS.get(overrides.get("status", ExchangeOrderStatus.NEW), D("0"))
    fields: dict[str, Any] = {
        "filled_qty": filled,
        "avg_fill_price": D("60000") if filled else None,
        "symbol": SYMBOL,
        "exchange_order_id": f"ex-{uuid.uuid4().hex}",
        "client_order_id": new_client_order_id(HOST),
        "side": Side.BUY,
        "order_type": OrderType.MARKET,
        "status": ExchangeOrderStatus.NEW,
        "qty": D("0.010"),
        "price": None,
        "time_in_force": TimeInForce.IOC,
        "reduce_only": False,
        "created_at_ms": NOW,
        "updated_at_ms": NOW,
    }
    fields.update(overrides)
    return ExchangeOrder(**fields)


def _orphan(account: uuid.UUID, bot: uuid.UUID | None, order: ExchangeOrder) -> OrphanOrderImport:
    return OrphanOrderImport(account_id=account, mode="demo", bot_id=bot, order=order)


async def _import(
    session: AsyncSession, orphan: OrphanOrderImport, *, host_id: str = HOST, source: str = "REST"
) -> Any:
    return await import_orphan_order(session, orphan, host_id=host_id, source=source, reason="reconcile_orphan")


def _fill(order: ExchangeOrder, *, qty: str = "0.010", ts_ms: int = NOW) -> ExchangeFill:
    return ExchangeFill(
        exec_id=f"e-{uuid.uuid4().hex}",
        symbol=order.symbol,
        exchange_order_id=order.exchange_order_id,
        client_order_id=order.client_order_id,
        side=order.side,
        price=D("60000"),
        qty=D(qty),
        fee=D("0.33"),
        fee_currency="USDT",
        is_maker=False,
        exec_type=ExecType.TRADE,
        ts_ms=ts_ms,
    )


@pytest.mark.parametrize(
    "status",
    [s for s in ExchangeOrderStatus if exchange_target(s) is not None],
    ids=lambda s: s.value,
)
async def test_orphan_is_imported_in_the_exchange_state_with_one_rest_event(
    conn: AsyncConnection, status: ExchangeOrderStatus
) -> None:
    account = await make_account(conn, host_id=HOST)
    bot = await make_bot(conn, account)
    order = _exchange_order(status=status, reject_reason="rejected" if status is ExchangeOrderStatus.REJECTED else None)
    async with AsyncSession(bind=conn) as session:
        ref = await _import(session, _orphan(account, bot, order))
        row = await session.get(Order, ref.id)
        assert row is not None
        assert ref.state == row.state == exchange_target(status)
        assert ref.client_order_id == row.client_order_id == order.client_order_id
        assert (row.origin, row.bot_id, row.signal_id, row.position_id) == ("ORPHAN", bot, None, None)
        assert (row.exchange_order_id, row.symbol, row.side, row.order_type) == (
            order.exchange_order_id,
            SYMBOL,
            "BUY",
            "MARKET",
        )
        assert (row.qty, row.filled_qty, row.price, row.reduce_only, row.time_in_force) == (
            D("0.010"),
            D(0),
            None,
            False,
            "IOC",
        )
        events = (await session.execute(select(OrderEvent).where(OrderEvent.order_id == ref.id))).scalars().all()
        assert [(e.from_state, e.to_state, e.source) for e in events] == [(None, row.state, "REST")]


async def test_limit_orphan_keeps_its_price_and_an_exit_orphan_its_reduce_only(conn: AsyncConnection) -> None:
    account = await make_account(conn, host_id=HOST)
    async with AsyncSession(bind=conn) as session:
        limit = _exchange_order(order_type=OrderType.LIMIT, price=D("59000"), time_in_force=TimeInForce.GTC)
        exit_ = _exchange_order(side=Side.SELL, reduce_only=True, price=D("61000"))
        limit_ref = await _import(session, _orphan(account, None, limit))
        exit_ref = await _import(session, _orphan(account, None, exit_))
        limit_row = await session.get(Order, limit_ref.id)
        exit_row = await session.get(Order, exit_ref.id)
        assert limit_row is not None
        assert exit_row is not None
        assert (limit_row.price, limit_row.time_in_force, limit_row.bot_id) == (D("59000"), "GTC", None)
        # Ціна market-ордера — лише межа прослизання біржі, не ціна ордера (як `import_exchange_order`).
        assert (exit_row.reduce_only, exit_row.side, exit_row.price) == (True, "SELL", None)


@pytest.mark.parametrize(
    ("client_order_id", "problem"),
    [
        (None, ValueError),
        ("manual-123", ValueError),
        ("tbk7" + "x" * 32, ValueError),  # префікс `tb`, формат не наш (`BOT_PREFIX_MALFORMED`)
        (new_client_order_id("zz"), InvariantViolation),  # чужий `HOST_ID`: ордер іншого комп'ютера не імпортується
    ],
    ids=["no-id", "manual", "malformed", "foreign-host"],
)
async def test_only_our_own_well_formed_order_is_imported(
    conn: AsyncConnection, client_order_id: str | None, problem: type[Exception]
) -> None:
    account = await make_account(conn, host_id=HOST)
    async with AsyncSession(bind=conn) as session:
        with pytest.raises(problem):
            await _import(session, _orphan(account, None, _exchange_order(client_order_id=client_order_id)))
        assert await session.scalar(select(func.count()).select_from(Order).where(Order.account_id == account)) == 0


async def test_import_refuses_a_host_other_than_the_accounts_and_a_missing_account(conn: AsyncConnection) -> None:
    """Інваріант 13: ордер акаунта пише лише комп'ютер з його `allowed_host_id` — і сироту теж."""
    account = await make_account(conn, host_id="zz")
    async with AsyncSession(bind=conn) as session:
        with pytest.raises(InvariantViolation, match="HOST_ID"):
            await _import(session, _orphan(account, None, _exchange_order()))
        with pytest.raises(InvariantViolation, match="акаунт"):
            await _import(session, _orphan(uuid.uuid4(), None, _exchange_order()))
        assert await session.scalar(select(func.count()).select_from(Order).where(Order.account_id == account)) == 0


async def test_import_refuses_a_local_source_and_an_unknown_status(conn: AsyncConnection) -> None:
    account = await make_account(conn, host_id=HOST)
    async with AsyncSession(bind=conn) as session:
        with pytest.raises(ValueError, match="біржі"):
            await _import(session, _orphan(account, None, _exchange_order()), source="LOCAL")
        with pytest.raises(ValueError, match="UNKNOWN"):
            await _import(session, _orphan(account, None, _exchange_order(status=ExchangeOrderStatus.UNKNOWN)))
        assert await session.scalar(select(func.count()).select_from(Order).where(Order.account_id == account)) == 0


@pytest.mark.parametrize("problem", ["other-symbol", "stopped", "other-account", "missing"])
async def test_import_refuses_a_bot_that_cannot_own_the_order(conn: AsyncConnection, problem: str) -> None:
    """Сирота прив'язується лише до активного бота того самого акаунта й символу (рішення власника 2026-11-24)."""
    account = await make_account(conn, host_id=HOST)
    other = await make_account(conn, host_id=HOST)
    bot = {
        "other-symbol": lambda: make_bot(conn, account, symbol="ETH/USDT:USDT"),
        "stopped": lambda: make_bot(conn, account, status="STOPPED"),
        "other-account": lambda: make_bot(conn, other),
    }.get(problem)
    bot_id = uuid.uuid4() if bot is None else await bot()
    async with AsyncSession(bind=conn) as session:
        with pytest.raises(InvariantViolation, match="бот"):
            await _import(session, _orphan(account, bot_id, _exchange_order()))
        assert await session.scalar(select(func.count()).select_from(Order).where(Order.account_id == account)) == 0


async def test_the_same_orphan_twice_is_a_unique_violation(conn: AsyncConnection) -> None:
    """Повторна звірка не створює дубля: `client_order_id UNIQUE` у БД (інваріант 11)."""
    account = await make_account(conn, host_id=HOST)
    order = _exchange_order()
    async with AsyncSession(bind=conn) as session:
        await _import(session, _orphan(account, None, order))
        with pytest.raises(IntegrityError):
            await _import(session, _orphan(account, None, order.model_copy(update={"exchange_order_id": "ex-2"})))


async def test_fills_of_an_imported_orphan_are_recorded_and_drive_its_state(conn: AsyncConnection) -> None:
    """Fill, що раніше був `UNKNOWN_ORDER`, після імпорту записується; стан веде fill (`OPEN → … → FILLED`)."""
    account = await make_account(conn, host_id=HOST)
    bot = await make_bot(conn, account)
    order = _exchange_order(status=ExchangeOrderStatus.PARTIALLY_FILLED)
    first, second = _fill(order, qty="0.004"), _fill(order, qty="0.006", ts_ms=NOW + 1)
    async with AsyncSession(bind=conn) as session:
        before = await record_fill(session, account_id=account, fill=first, source="REST")
        assert before.outcome is FillOutcome.UNKNOWN_ORDER
        ref = await _import(session, _orphan(account, bot, order))
        recorded = [await record_fill(session, account_id=account, fill=f, source="REST") for f in (first, second)]
        assert [(r.outcome, r.order_id, r.order_state) for r in recorded] == [
            (FillOutcome.RECORDED, ref.id, "PARTIALLY_FILLED"),
            (FillOutcome.RECORDED, ref.id, "FILLED"),
        ]
        row = await session.get(Order, ref.id, populate_existing=True)
        assert row is not None
        assert (row.state, row.filled_qty) == ("FILLED", D("0.010"))


async def test_an_orphan_entry_of_a_bot_is_adopted_into_an_unprotected_position(conn: AsyncConnection) -> None:
    """Рішення власника (1): вхід-сирота з ботом — той самий предикат «вхід без позиції», що в `RiskGate` і PPM, і
    `apply_fill` відкриває позицію `ENTRY_FILLED_UNPROTECTED` від часу першого fill біржі (далі — дедлайн PPM)."""
    account = await make_account(conn, host_id=HOST)
    bot = await make_bot(conn, account)
    order = _exchange_order(status=ExchangeOrderStatus.FILLED)
    async with AsyncSession(bind=conn) as session:
        ref = await _import(session, _orphan(account, bot, order))
        await record_fill(session, account_id=account, fill=_fill(order, ts_ms=NOW - 3_600_000), source="REST")
        pending = (await session.execute(unlinked_entries(account).with_only_columns(Order.id))).scalars().all()
        assert pending == [ref.id]
        change = await apply_fill(session, account_id=account, order_id=ref.id)
        assert change is not None
        assert change.created
        position = await session.get(Position, change.position_id)
        assert position is not None
        assert (position.bot_id, position.side, position.qty, position.status) == (bot, "LONG", D("0.010"), "OPEN")
        assert (position.protection_status, position.unprotected_since_ms) == (
            "ENTRY_FILLED_UNPROTECTED",
            NOW - 3_600_000,
        )
        assert (await session.execute(unlinked_entries(account).with_only_columns(Order.id))).scalars().all() == []


async def test_an_orphan_entry_without_a_bot_is_a_position_anomaly(conn: AsyncConnection) -> None:
    """Без активного бота символу позицію сироти ніхто не веде: невідома позиція (звірка, CRITICAL)."""
    account = await make_account(conn, host_id=HOST)
    order = _exchange_order(status=ExchangeOrderStatus.FILLED)
    async with AsyncSession(bind=conn) as session:
        ref = await _import(session, _orphan(account, None, order))
        await record_fill(session, account_id=account, fill=_fill(order), source="REST")
        with pytest.raises(PositionAnomaly, match="без бота"):
            await apply_fill(session, account_id=account, order_id=ref.id)
        assert (
            await session.scalar(select(func.count()).select_from(Position).where(Position.account_id == account)) == 0
        )
