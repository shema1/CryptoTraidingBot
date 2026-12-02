"""Схема time-stop і slippage (міграція 0013, T5.3; `docs/architecture/b2-bot.md` §6, §9; рішення 0046).

- `signals.max_hold_bars`, `reference_price`, `entry_atr` — додатні або порожні;
- `orders.exit_reason` — лише `TIME_STOP`, лише на виході `reduceOnly` з позицією, незмінна після вставки;
- один **нетермінальний** time-stop-вихід на позицію (частковий UNIQUE), а PPM / Emergency Stop цей індекс не
  зачіпає — ширшого «один `reduce_only` на символ» немає;
- один рядок `decision_log` зі `slippage_atr` на ордер.
"""

from __future__ import annotations

import uuid
from decimal import Decimal

import pytest
from sqlalchemy import insert, update
from sqlalchemy.ext.asyncio import AsyncConnection

from app.trading.models import DecisionLog, Order, Position, Signal
from tests.db.factories import (
    expect_violation,
    make_account,
    make_bot,
    make_model,
    make_order,
    ok,
    order_values,
    position_values,
    signal_values,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal


async def _position(conn: AsyncConnection) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    position = await ok(conn, insert(Position).values(position_values(bot, account)).returning(Position.id))
    return account, bot, position


def _exit(account: uuid.UUID, bot: uuid.UUID, position: uuid.UUID | None, **values: object) -> dict[str, object]:
    fields: dict[str, object] = {
        "origin": "BOT",
        "side": "SELL",
        "reduce_only": True,
        "position_id": position,
        "exit_reason": "TIME_STOP",
    }
    fields.update(values)
    return order_values(account, "demo", bot, **fields)


async def _insert(conn: AsyncConnection, values: dict[str, object]) -> uuid.UUID:
    order: uuid.UUID = await ok(conn, insert(Order).values(values).returning(Order.id))
    return order


# --- signals ---


@pytest.mark.parametrize(
    ("column", "value", "constraint"),
    [
        ("max_hold_bars", 0, "ck_signals_max_hold_bars_positive"),
        ("max_hold_bars", -1, "ck_signals_max_hold_bars_positive"),
        ("reference_price", D(0), "ck_signals_reference_price_positive"),
        ("entry_atr", D(0), "ck_signals_entry_atr_positive"),
        ("entry_atr", D("-1"), "ck_signals_entry_atr_positive"),
    ],
    ids=lambda value: str(value),
)
async def test_signal_entry_numbers_are_positive(
    conn: AsyncConnection, column: str, value: object, constraint: str
) -> None:
    account = await make_account(conn)
    model = await make_model(conn)
    bot = await make_bot(conn, account, model_version=model)
    values = signal_values(bot, model)
    values[column] = value
    await expect_violation(conn, insert(Signal).values(values), constraint)


async def test_signal_keeps_the_entry_numbers(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    model = await make_model(conn)
    bot = await make_bot(conn, account, model_version=model)
    values = signal_values(bot, model, max_hold_bars=12, reference_price=D("60000.5"), entry_atr=D("612.25"))
    signal = await ok(conn, insert(Signal).values(values).returning(Signal.id))
    assert signal is not None
    # Порожні — дозволені: сигнали до міграції й `SKIP` без числа.
    later = signal_values(bot, model, entry_ms=int(str(values["entry_candle_open_time_ms"])) + 3_600_000)
    assert await ok(conn, insert(Signal).values(later).returning(Signal.max_hold_bars)) is None


# --- orders.exit_reason ---


async def test_time_stop_exit_reason_needs_a_reduce_only_exit_with_a_position(conn: AsyncConnection) -> None:
    account, bot, position = await _position(conn)
    await expect_violation(
        conn, insert(Order).values(_exit(account, bot, position, exit_reason="STOP")), "ck_orders_exit_reason"
    )
    await expect_violation(conn, insert(Order).values(_exit(account, bot, None)), "ck_orders_exit_reason")
    entry = order_values(account, "demo", bot, exit_reason="TIME_STOP", position_id=position)
    await expect_violation(conn, insert(Order).values(entry), "ck_orders_exit_reason")
    assert await _insert(conn, _exit(account, bot, position)) is not None


async def test_one_live_time_stop_exit_per_position(conn: AsyncConnection) -> None:
    account, bot, position = await _position(conn)
    first = await ok(conn, insert(Order).values(_exit(account, bot, position)).returning(Order.id))
    await expect_violation(
        conn, insert(Order).values(_exit(account, bot, position)), "uq_orders_time_stop_position_active"
    )
    # Виходи PPM / Emergency Stop без ознаки індекс не зачіпає (b2 §6: ширший індекс заборонений).
    await make_order(conn, account, "demo", bot, origin="BOT", side="SELL", reduce_only=True, position_id=position)
    # Термінальний попередній вихід (`REJECTED`) — новий time-stop-вихід дозволений (повтор із новим clientOrderId).
    await conn.execute(update(Order).where(Order.id == first).values(state="REJECTED"))
    assert await ok(conn, insert(Order).values(_exit(account, bot, position)).returning(Order.id)) is not None


async def test_time_stop_exits_of_different_positions_do_not_collide(conn: AsyncConnection) -> None:
    account, bot, position = await _position(conn)
    other_bot = await make_bot(conn, account, symbol="ETH/USDT:USDT")
    other = await ok(
        conn,
        insert(Position).values(position_values(other_bot, account, symbol="ETH/USDT:USDT")).returning(Position.id),
    )
    await _insert(conn, _exit(account, bot, position))
    assert await _insert(conn, _exit(account, other_bot, other, symbol="ETH/USDT:USDT")) is not None


async def test_exit_reason_is_immutable(conn: AsyncConnection) -> None:
    account, bot, position = await _position(conn)
    marked = await _insert(conn, _exit(account, bot, position))
    plain = await make_order(
        conn, account, "demo", bot, origin="BOT", side="SELL", reduce_only=True, position_id=position, qty=D("0.001")
    )
    # Зняти ознаку — випасти з індексу; поставити пізніше — обійти UNIQUE на вставці.
    await expect_violation(
        conn, update(Order).where(Order.id == marked).values(exit_reason=None), "exit_reason is immutable"
    )
    await expect_violation(
        conn, update(Order).where(Order.id == plain).values(exit_reason="TIME_STOP"), "exit_reason is immutable"
    )


# --- decision_log.slippage_atr ---


async def test_one_slippage_row_per_order(conn: AsyncConnection) -> None:
    account, bot, position = await _position(conn)
    order = await _insert(conn, _exit(account, bot, position))

    def row(slippage: Decimal | None) -> dict[str, object]:
        return {
            "bot_id": bot,
            "order_id": order,
            "stage": "RESULT",
            "decision": "SLIPPAGE",
            "slippage_atr": slippage,
        }

    await conn.execute(insert(DecisionLog).values(row(D("0.04"))))
    await expect_violation(conn, insert(DecisionLog).values(row(D("0.05"))), "uq_decision_log_order_id_slippage")
    # Рядки ордера без slippage (журнал відмов, `ORDER`) індекс не зачіпає.
    await conn.execute(insert(DecisionLog).values(row(None)))
    await conn.execute(insert(DecisionLog).values(row(None)))
