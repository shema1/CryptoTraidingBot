"""Позиція з fills у БД (`app/protection/positions.py`, ТЗ §9.2, §9.3, §15; Б1 §6.2; T4.3).

Справжня тестова БД: fills пишуться `ingest_fill`, позицію веде `apply_fill` в окремій транзакції — як PPM у проді.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.ml.models import ModelArtifact
from app.protection.positions import (
    PROTECTED,
    UNPROTECTED,
    PositionAnomaly,
    PositionChange,
    apply_fill,
    close_externally,
    lock_position,
    mark_protected,
)
from app.risk.models import LedgerEntry
from app.trading.models import Bot, Order, Position, Signal
from app.trading.order_state import (
    InvariantViolation,
    NewOrder,
    OrderRef,
    begin_submission,
    create_order,
    link_position,
    transition_order,
)
from tests.db.dbutil import make_engine
from tests.db.factories import signal_values
from tests.exchange.factories import FAKE_NOW_MS, OTHER_SYMBOL, SYMBOL
from tests.permits import permit_for
from tests.protection.world import HOST, World, exchange_fill, make_world, open_order, positions, record

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def world(engine: AsyncEngine) -> World:
    return await make_world(engine)


async def _apply(world: World, order_id: uuid.UUID | None, *, finalize_flip: bool = False) -> PositionChange | None:
    assert order_id is not None
    async with world.sessions() as session, session.begin():
        return await apply_fill(session, account_id=world.account, order_id=order_id, finalize_flip=finalize_flip)


async def _position_id(world: World, order_id: uuid.UUID) -> uuid.UUID | None:
    async with world.sessions() as session:
        return (await session.execute(select(Order.position_id).where(Order.id == order_id))).scalar_one()


async def test_first_entry_fill_opens_an_unprotected_position_and_links_the_order(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010", sl="59000", tp="62000")
    fill_ts = FAKE_NOW_MS - 1_500  # час fill біржі, а не час обробки
    result = await record(world, exchange_fill(entry, side="BUY", qty="0.004", price="60000", ts=fill_ts))
    change = await _apply(world, result.order_id)

    assert change is not None
    assert change.created
    assert change.protection_status == UNPROTECTED
    assert change.unprotected_since_ms == fill_ts
    assert change.qty == D("0.004")
    assert change.side == "LONG"
    assert change.sl_price is None  # SL — лише підтверджений біржею
    assert change.tp_price == D("62000")
    assert await _position_id(world, entry.id) == change.position_id
    [row] = await positions(world)
    assert (row.status, row.opened_at_ms, row.entry_price, row.bot_id) == ("OPEN", fill_ts, D("60000"), world.bot)


async def test_partial_fills_grow_the_same_position(world: World) -> None:
    entry = await open_order(world, side="SELL", qty="0.010")
    first = await record(world, exchange_fill(entry, side="SELL", qty="0.004", price="60000"))
    created = await _apply(world, first.order_id)
    second = await record(world, exchange_fill(entry, side="SELL", qty="0.006", price="61000", ts=FAKE_NOW_MS + 10))
    change = await _apply(world, second.order_id)

    assert created is not None
    assert change is not None
    assert change.position_id == created.position_id
    assert not change.created
    assert change.side == "SHORT"
    assert change.qty == D("0.010")
    [row] = await positions(world)
    assert row.entry_price == D("60600")
    assert row.version > 1


async def test_late_earlier_entry_fill_moves_the_deadline_back(world: World) -> None:
    """Fill, знайдений дозавантаженням, раніший за вже відомий: відлік дедлайну — від найранішого (консервативно)."""
    entry = await open_order(world, side="BUY", qty="0.010")
    later = await record(world, exchange_fill(entry, side="BUY", qty="0.006", ts=FAKE_NOW_MS))
    await _apply(world, later.order_id)
    earlier = await record(world, exchange_fill(entry, side="BUY", qty="0.004", ts=FAKE_NOW_MS - 3_000), source="REST")
    change = await _apply(world, earlier.order_id)

    assert change is not None
    assert change.unprotected_since_ms == FAKE_NOW_MS - 3_000
    [row] = await positions(world)
    assert row.opened_at_ms == FAKE_NOW_MS - 3_000
    assert row.qty == D("0.010")


async def test_exits_equal_to_entries_close_the_position_with_net_pnl(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.010", price="60000", fee="0.33"))
    await _apply(world, opened.order_id)
    # Funding за час утримання (журнал біржі): −0.50 у вікні, +9 — після закриття (не враховується).
    async with world.engine.begin() as conn:
        for event_id, amount, ts in (("f1", "-0.50", FAKE_NOW_MS + 100), ("f2", "9", FAKE_NOW_MS + 5_000)):
            await conn.execute(
                insert(LedgerEntry).values(
                    account_id=world.account,
                    event_id=event_id,
                    kind="FUNDING",
                    symbol="BTC/USDT:USDT",
                    amount=D(amount),
                    currency="USDT",
                    ts_ms=ts,
                )
            )
    exit_order = await open_order(world, side="SELL", qty="0.010", reduce_only=True)
    half = await record(
        world, exchange_fill(exit_order, side="SELL", qty="0.005", price="61000", fee="0.1", ts=FAKE_NOW_MS + 200)
    )
    partial = await _apply(world, half.order_id)
    assert partial is not None
    assert not partial.closed
    assert partial.qty == D("0.005")
    rest = await record(
        world, exchange_fill(exit_order, side="SELL", qty="0.005", price="59000", fee="0.1", ts=FAKE_NOW_MS + 300)
    )
    with capture_logs() as logs:
        change = await _apply(world, rest.order_id)

    assert change is not None
    assert change.closed
    [row] = await positions(world)
    assert row.status == "CLOSED"
    assert row.closed_at_ms == FAKE_NOW_MS + 300
    # (61000−60000)×0.005 + (59000−60000)×0.005 = 0; − комісії 0.53; + funding −0.50
    assert row.realized_pnl == D("-1.03")
    assert row.close_reason == "EXIT"
    assert row.qty == D("0.010")
    assert await _position_id(world, exit_order.id) == row.id
    assert any(entry["event"] == "position_closed" for entry in logs)


async def test_exchange_order_fill_closes_the_position_as_exchange(world: World) -> None:
    """Спрацювання SL позиції: ордер біржі без `orderLinkId` імпортується й закриває позицію (`close_reason`)."""
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.010"))
    await _apply(world, opened.order_id)
    stop = await record(world, exchange_fill(None, side="SELL", qty="0.010", price="59000", ts=FAKE_NOW_MS + 50))
    change = await _apply(world, stop.order_id)

    assert change is not None
    assert change.closed
    [row] = await positions(world)
    assert row.close_reason == "EXCHANGE"
    assert row.realized_pnl == D("-10.66")  # −10 − 2 × 0.33
    assert stop.order_id is not None
    assert await _position_id(world, stop.order_id) == row.id


async def test_exits_exceeding_entries_wait_for_backfill_then_close_as_flip(world: World) -> None:
    """Fill входу загубився: виходи за fills більші за входи — не закриваємо, просимо дозавантаження; після нього
    (`finalize_flip=True`) — справжній розворот: `FLIPPED` і CRITICAL."""
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.004"))
    await _apply(world, opened.order_id)
    exit_order = await open_order(world, side="SELL", qty="0.010", reduce_only=True)
    closing = await record(world, exchange_fill(exit_order, side="SELL", qty="0.010", ts=FAKE_NOW_MS + 10))

    waiting = await _apply(world, closing.order_id)
    assert waiting is not None
    assert waiting.needs_backfill
    assert not waiting.closed
    [row] = await positions(world)
    assert row.status == "OPEN"

    with capture_logs() as logs:
        final = await _apply(world, closing.order_id, finalize_flip=True)
    assert final is not None
    assert final.closed
    [row] = await positions(world)
    assert (row.status, row.close_reason) == ("CLOSED", "FLIPPED")
    assert any(e["event"] == "position_flipped_by_fill" and e["log_level"] == "critical" for e in logs)


async def test_lost_entry_fill_found_by_backfill_closes_normally(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.004"))
    await _apply(world, opened.order_id)
    exit_order = await open_order(world, side="SELL", qty="0.010", reduce_only=True)
    closing = await record(world, exchange_fill(exit_order, side="SELL", qty="0.010", ts=FAKE_NOW_MS + 10))
    assert (await _apply(world, closing.order_id)).needs_backfill  # type: ignore[union-attr]
    lost = await record(world, exchange_fill(entry, side="BUY", qty="0.006", ts=FAKE_NOW_MS + 1), source="REST")
    change = await _apply(world, lost.order_id)

    assert change is not None
    assert change.closed
    assert not change.flipped
    [row] = await positions(world)
    assert row.close_reason == "EXIT"


async def test_exit_or_exchange_fill_without_open_position_does_nothing(world: World) -> None:
    manual = await record(world, exchange_fill(None, side="BUY", qty="0.010"))
    assert await _apply(world, manual.order_id) is None
    assert await positions(world) == []


async def test_entry_against_an_open_position_of_the_other_side_is_an_anomaly(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.010"))
    await _apply(world, opened.order_id)
    other = await open_order(world, side="SELL", qty="0.010")
    against = await record(world, exchange_fill(other, side="SELL", qty="0.010", ts=FAKE_NOW_MS + 5))

    with pytest.raises(PositionAnomaly):
        await _apply(world, against.order_id)
    assert await _position_id(world, other.id) is None
    [row] = await positions(world)
    assert row.status == "OPEN"


async def test_positions_on_different_symbols_are_independent(world: World) -> None:
    btc = await open_order(world, side="BUY", qty="0.010")
    eth = await open_order(world, side="SELL", qty="0.10", symbol=OTHER_SYMBOL)
    a = await _apply(world, (await record(world, exchange_fill(btc, side="BUY", qty="0.010"))).order_id)
    b = await _apply(
        world,
        (await record(world, exchange_fill(eth, side="SELL", qty="0.10", price="3000", symbol=OTHER_SYMBOL))).order_id,
    )
    assert a is not None
    assert b is not None
    assert a.position_id != b.position_id
    assert {(p.symbol, p.side) for p in await positions(world)} == {("BTC/USDT:USDT", "LONG"), (OTHER_SYMBOL, "SHORT")}


async def test_applying_the_same_fill_twice_is_idempotent(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.010"))
    first = await _apply(world, opened.order_id)
    again = await _apply(world, opened.order_id)
    assert first is not None
    assert again is not None
    assert again.position_id == first.position_id
    assert not again.created
    assert again.qty == first.qty
    assert len(await positions(world)) == 1


async def test_mark_protected_records_the_confirmed_stop(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010", sl="59000")
    created = await _apply(world, (await record(world, exchange_fill(entry, side="BUY", qty="0.010"))).order_id)
    assert created is not None
    async with world.sessions() as session, session.begin():
        change = await mark_protected(
            session, position_id=created.position_id, stop_loss=D("59000"), take_profit=D("62000")
        )
    assert change is not None
    assert change.protection_status == PROTECTED
    assert change.unprotected_since_ms is None
    assert (change.sl_price, change.tp_price) == (D("59000"), D("62000"))
    async with world.sessions() as session, session.begin():
        same = await mark_protected(session, position_id=created.position_id, stop_loss=D("59000"), take_profit=None)
    assert same is not None
    assert same.version == change.version


async def test_link_position_is_idempotent_and_refuses_a_second_position(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010")
    created = await _apply(world, (await record(world, exchange_fill(entry, side="BUY", qty="0.010"))).order_id)
    assert created is not None
    async with world.sessions() as session, session.begin():
        assert await link_position(session, order_id=entry.id, position_id=created.position_id) is False
    async with world.sessions() as session, session.begin():
        with pytest.raises(InvariantViolation):
            await link_position(session, order_id=entry.id, position_id=uuid.uuid4())


# --- `CLOSED_EXTERNALLY` (звірка, ТЗ §11.4 «позиція в БД, на біржі немає», T4.4) ---


async def _close_externally(world: World, position_id: uuid.UUID, *, at: int) -> PositionChange:
    async with world.sessions() as session, session.begin():
        position = await lock_position(session, position_id)
        return await close_externally(session, position, closed_at_ms=at)


async def test_close_externally_takes_pnl_from_the_loaded_fills_only(world: World) -> None:
    """Частковий вихід є у fills, решти немає: PnL — реалізований за наявним виходом − комісії + funding до закриття;
    `qty` — розмір угоди; `close_reason = EXTERNAL`; `version + 1`."""
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.010", price="60000", fee="0.33"))
    created = await _apply(world, opened.order_id)
    assert created is not None
    exit_order = await open_order(world, side="SELL", qty="0.010", reduce_only=True)
    half = await record(
        world, exchange_fill(exit_order, side="SELL", qty="0.004", price="61000", fee="0.1", ts=FAKE_NOW_MS + 200)
    )
    await _apply(world, half.order_id)
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(LedgerEntry).values(
                account_id=world.account,
                event_id="f-ext",
                kind="FUNDING",
                symbol="BTC/USDT:USDT",
                amount=D("-0.20"),
                currency="USDT",
                ts_ms=FAKE_NOW_MS + 500,
            )
        )
    [before] = await positions(world)
    change = await _close_externally(world, created.position_id, at=FAKE_NOW_MS + 1_000)
    assert change.closed
    assert change.newly_closed
    [row] = await positions(world)
    assert (row.status, row.close_reason, row.closed_at_ms) == ("CLOSED_EXTERNALLY", "EXTERNAL", FAKE_NOW_MS + 1_000)
    assert row.qty == D("0.010")
    # (61000 − 60000) × 0.004 = 4; − комісії 0.43; + funding −0.20
    assert row.realized_pnl == D("3.37")
    assert row.version == before.version + 1


async def test_close_externally_refuses_a_closed_position_or_one_closed_by_fills(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="BUY", qty="0.010", price="60000"))
    created = await _apply(world, opened.order_id)
    assert created is not None
    exit_order = await open_order(world, side="SELL", qty="0.010", reduce_only=True)
    # Fill виходу записано, а позицію ще не перераховано: fills її закривають — це не зовнішнє закриття.
    await record(world, exchange_fill(exit_order, side="SELL", qty="0.010", price="60000", ts=FAKE_NOW_MS + 1))
    with pytest.raises(ValueError, match="закривають fills"):
        await _close_externally(world, created.position_id, at=FAKE_NOW_MS + 2)
    await _apply(world, exit_order.id)
    with pytest.raises(ValueError, match="уже CLOSED"):
        await _close_externally(world, created.position_id, at=FAKE_NOW_MS + 2)


async def test_close_externally_of_a_short_position(world: World) -> None:
    """SHORT: реалізований PnL за виходом (купівля нижче продажу) додатний."""
    entry = await open_order(world, side="SELL", qty="0.010")
    opened = await record(world, exchange_fill(entry, side="SELL", qty="0.010", price="60000", fee="0.33"))
    created = await _apply(world, opened.order_id)
    assert created is not None
    assert created.side == "SHORT"
    exit_order = await open_order(world, side="BUY", qty="0.010", reduce_only=True)
    part = await record(
        world, exchange_fill(exit_order, side="BUY", qty="0.005", price="59000", fee="0.1", ts=FAKE_NOW_MS + 100)
    )
    await _apply(world, part.order_id)
    await _close_externally(world, created.position_id, at=FAKE_NOW_MS + 1_000)
    [row] = await positions(world)
    assert (row.status, row.side, row.qty) == ("CLOSED_EXTERNALLY", "SHORT", D("0.010"))
    # (60000 − 59000) × 0.005 = 5; − комісії 0.43
    assert row.realized_pnl == D("4.57")


# --- time-stop: `max_hold_bars` і ATR входу з сигналу (T5.3 1/3, b2 §6) ---


async def _bot_entry(world: World, **signal: Any) -> tuple[OrderRef, uuid.UUID]:
    """Вхід бота (`origin = BOT`) з сигналом `signal` (поверх `signal_values`), прийнятий біржею (`OPEN`)."""
    async with world.engine.begin() as conn:
        model = (await conn.execute(select(Bot.model_version).where(Bot.id == world.bot))).scalar_one()
        assert model is not None
        values = signal_values(world.bot, model, entry_ms=FAKE_NOW_MS - 3_600_000, status="EXECUTING")
        values.update(signal)
        signal_id = (await conn.execute(insert(Signal).values(values).returning(Signal.id))).scalar_one()
    order = NewOrder(
        account_id=world.account,
        mode=world.mode,
        bot_id=world.bot,
        origin="BOT",
        symbol=SYMBOL,
        side="BUY",
        order_type="MARKET",
        reduce_only=False,
        qty=D("0.010"),
        signal_id=signal_id,
        sl_price=D("59000"),
        tp_price=D("62000"),
    )
    permit = permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    ref = await begin_submission(world.sessions, ref, permit=permit)
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "OPEN", source="REST", exchange_order_id=f"ex-{ref.id.hex}")
        await session.commit()
    return ref, signal_id


async def _fill_entry(world: World, entry: OrderRef) -> Position:
    result = await record(world, exchange_fill(entry, side="BUY", qty="0.010", price="60000", ts=FAKE_NOW_MS - 1_000))
    change = await _apply(world, result.order_id)
    assert change is not None
    assert change.created
    [row] = await positions(world)
    return row


async def _set_model_metadata(world: World, metadata: dict[str, Any]) -> None:
    async with world.engine.begin() as conn:
        model = (await conn.execute(select(Bot.model_version).where(Bot.id == world.bot))).scalar_one()
        await conn.execute(
            update(ModelArtifact).where(ModelArtifact.model_version == model).values(metadata_json=metadata)
        )


async def test_bot_entry_position_takes_max_hold_bars_and_atr_from_the_signal(world: World) -> None:
    entry, _ = await _bot_entry(world, max_hold_bars=12, entry_atr=D("612.5"), reference_price=D("60010"))
    row = await _fill_entry(world, entry)
    assert (row.max_hold_bars, row.entry_atr) == (12, D("612.5"))


async def test_position_reads_the_entry_signal_whatever_its_status(world: World) -> None:
    """Рев'ю T5.2: сигнал частково виконаного входу міг стати `EXPIRED_UNEXECUTED` раніше, ніж дійшли fills."""
    entry, signal_id = await _bot_entry(world, max_hold_bars=7, entry_atr=D("600"))
    async with world.engine.begin() as conn:
        await conn.execute(update(Signal).where(Signal.id == signal_id).values(status="EXPIRED_UNEXECUTED"))
    row = await _fill_entry(world, entry)
    assert (row.max_hold_bars, row.entry_atr) == (7, D("600"))


async def test_signal_without_max_hold_bars_falls_back_to_the_model_horizon(world: World) -> None:
    """Сигнал до міграції 0013: число — `horizon_bars` моделі сигналу (не довше за ТЗ §6.6)."""
    await _set_model_metadata(world, {"target_params": {"tp_atr_mult": "2", "sl_atr_mult": "1", "horizon_bars": 24}})
    entry, _ = await _bot_entry(world)
    row = await _fill_entry(world, entry)
    assert (row.max_hold_bars, row.entry_atr) == (24, None)


@pytest.mark.parametrize(
    "metadata",
    [{}, {"target_params": {"tp_atr_mult": "2", "sl_atr_mult": "1", "horizon_bars": 0}}, {"target_params": "x"}],
    ids=["no_target", "zero_horizon", "broken"],
)
async def test_unknown_horizon_never_blocks_the_position(world: World, metadata: dict[str, Any]) -> None:
    """Збій читання моделі не зриває вставку позиції: поле порожнє, CRITICAL, захист іде далі (b2 §6)."""
    await _set_model_metadata(world, metadata)
    entry, _ = await _bot_entry(world)
    with capture_logs() as logs:
        row = await _fill_entry(world, entry)
    assert row.status == "OPEN"
    assert row.max_hold_bars is None
    [critical] = [log for log in logs if log["event"] == "position_max_hold_bars_unknown"]
    assert critical["log_level"] == "critical"
    assert critical["position_id"] == str(row.id)


async def test_manual_entry_without_signal_has_no_time_stop(world: World) -> None:
    entry = await open_order(world, side="BUY", qty="0.010", sl="59000", tp="62000")
    with capture_logs() as logs:
        result = await record(world, exchange_fill(entry, side="BUY", qty="0.010", price="60000"))
        await _apply(world, result.order_id)
    [row] = await positions(world)
    assert (row.max_hold_bars, row.entry_atr) == (None, None)
    assert not [log for log in logs if log["event"] == "position_max_hold_bars_unknown"]
