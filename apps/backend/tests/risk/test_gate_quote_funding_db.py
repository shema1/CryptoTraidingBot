"""Вхід без ставки чи часу funding у котируванні відхиляється, навіть коли стеля ставки вимкнена (T4.11, рішення 0078).

Котирування розбирає справжній `BybitAdapter` із сирого рядка. Ціна закриття читається окремим методом, тож послаблення
для виходу не має дійти до входу: `fetch_ticker` і далі вважає такий рядок зіпсованим.
"""

from __future__ import annotations

from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.clock import FakeClock
from app.exchange.types import PositionProtection, PositionSide
from app.risk.gate import EntryRejection, ManualEntryRequest
from app.risk.permit import EntryPermit
from app.risk.reasons import RiskReason
from app.trading.models import Order
from app.trading.models import Position as PositionRow
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.db.factories import position_values
from tests.exchange.factories import OTHER_SYMBOL
from tests.exchange.raw_quotes import ABSENT, raw_quotes, ticker_row, tickers_body
from tests.risk.gate_world import World, build_world, gate_engine
from tests.risk.test_gate_db import assert_logged

__all__ = ["gate_engine", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

BROKEN_FUNDING = pytest.mark.parametrize(
    "funding",
    [
        {"fundingRate": ""},
        {"nextFundingTime": ""},
        {"fundingRate": "", "nextFundingTime": "0", "fundingIntervalHour": ""},
        {"fundingRate": "NaN"},
        {"fundingRate": ABSENT, "nextFundingTime": ABSENT},
    ],
    ids=["rate-empty", "time-empty", "no-funding-row", "rate-nan", "absent"],
)
KIND = pytest.mark.parametrize("kind", ["signal", "manual"])


@pytest_asyncio.fixture
async def world(gate_engine: AsyncEngine) -> World:
    return await build_world(gate_engine)


def _eth(**overrides: object) -> dict[str, object]:
    prices = {"lastPrice": "3000", "markPrice": "3000", "bid1Price": "2999", "ask1Price": "3001"}
    return ticker_row(symbol="ETHUSDT", **{**prices, **overrides})


async def _with_position_of_another_bot(world: World) -> None:
    """Захищена позиція іншого бота на ETH, у БД і на біржі: gate читає котирування і цього символу."""
    other = await world.add_bot(OTHER_SYMBOL)
    qty = Decimal("0.01")
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(PositionRow).values(position_values(other, world.account, symbol=OTHER_SYMBOL, qty=qty))
        )
    world.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.LONG, qty=qty)
    await world.fake.set_position_protection(
        PositionProtection(symbol=OTHER_SYMBOL, position_side=PositionSide.LONG, stop_loss=Decimal("2000"))
    )
    await world.snapshot_after_wallet_move()


async def _enter(
    world: World, fake_clock: FakeClock, kind: str, rows: dict[str, dict[str, object]]
) -> EntryRejection | None:
    """Спроба входу з сирими рядками за символом Bybit; `None` — gate видав допуск."""
    async with raw_quotes(fake_clock, world.fake, lambda symbol: tickers_body(rows[symbol])) as exchange:
        gate = world.gate(adapter=exchange)
        if kind == "signal":
            async with gate.admit(world.request(await world.signal())) as outcome:
                pass
        else:
            async with gate.admit_manual(ManualEntryRequest(bot_id=world.bot, side=PositionSide.LONG)) as outcome:
                pass
    assert "fetch_close_quote" not in exchange.quotes
    if isinstance(outcome, EntryRejection):
        return outcome
    assert isinstance(outcome, EntryPermit)
    return None


async def _assert_rejected_as_malformed(world: World, outcome: EntryRejection | None) -> None:
    assert outcome is not None
    assert outcome.reason is RiskReason.RISK_ERROR
    assert outcome.details["error_type"] == "MalformedResponse"
    await assert_logged(world, RiskReason.RISK_ERROR, with_signal=False)
    async with world.sessions() as session:
        stmt = select(func.count()).select_from(Order).where(Order.account_id == world.account)
        assert (await session.execute(stmt)).scalar_one() == 0
    assert world.fake.calls_to("place_order") == []


@KIND
@BROKEN_FUNDING
async def test_entry_without_funding_of_the_bot_symbol_is_rejected(
    world: World, fake_clock: FakeClock, kind: str, funding: dict[str, object]
) -> None:
    outcome = await _enter(world, fake_clock, kind, {"BTCUSDT": ticker_row(**funding)})
    await _assert_rejected_as_malformed(world, outcome)


@KIND
@BROKEN_FUNDING
async def test_entry_without_funding_of_another_symbol_of_the_account_is_rejected(
    world: World, fake_clock: FakeClock, kind: str, funding: dict[str, object]
) -> None:
    await _with_position_of_another_bot(world)
    outcome = await _enter(world, fake_clock, kind, {"BTCUSDT": ticker_row(), "ETHUSDT": _eth(**funding)})
    await _assert_rejected_as_malformed(world, outcome)


@KIND
async def test_the_same_rows_with_funding_are_admitted(world: World, fake_clock: FakeClock, kind: str) -> None:
    """Контроль: відмови вище — саме через funding, а не через обгортку чи світ тесту."""
    assert await _enter(world, fake_clock, kind, {"BTCUSDT": ticker_row()}) is None
    await _with_position_of_another_bot(world)
    assert await _enter(world, fake_clock, "manual", {"BTCUSDT": ticker_row(), "ETHUSDT": _eth()}) is None
