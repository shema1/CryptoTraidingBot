"""Після відмови біржі через правила інструмента вхід чекає, доки правила перечитають (T3.14, рішення 0081).

Кеш правил свіжий за віком, але біржа вже показала, що він хибний: новий вхід за ним відхилили б так само.
"""

from __future__ import annotations

import uuid

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.clock import FakeClock
from app.exchange.errors import ExchangeUnavailable
from app.exchange.fake import Fault
from app.exchange.types import PlaceOrderRequest
from app.risk.gate import EntryRejection
from app.risk.reasons import RiskReason
from app.trading.submission import SubmitOutcome
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.exchange.factories import OTHER_SYMBOL
from tests.risk.gate_world import World, build_world, gate_engine
from tests.rules_rejected import rejected_exit, restored_rules, rules_cache

__all__ = ["gate_engine", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def world(gate_engine: AsyncEngine) -> World:
    return await build_world(gate_engine)


async def _admit(world: World, signal_id: uuid.UUID) -> EntryRejection | None:
    async with world.gate().admit(world.request(signal_id)) as outcome:
        return outcome if isinstance(outcome, EntryRejection) else None


async def _reject(world: World, *, code: str = "10001", symbol: str | None = None) -> None:
    kwargs = {} if symbol is None else {"symbol": symbol}
    result = await rejected_exit(
        world.sessions, world.fake, account=world.account, bot=world.bot, mode=world.mode, code=code, **kwargs
    )
    assert result.outcome is SubmitOutcome.REJECTED


@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
async def test_entry_waits_for_the_rules_to_be_read_again(
    gate_engine: AsyncEngine, fake_clock: FakeClock, mode: str
) -> None:
    world = await build_world(gate_engine, mode=mode, model_status="APPROVED" if mode == "live" else "CANDIDATE")
    async with restored_rules(gate_engine, mode):
        signal = await world.signal()
        fake_clock.advance(100)
        await _reject(world)
        fake_clock.advance(100)
        outcome = await _admit(world, signal)
        assert outcome is not None
        assert outcome.reason is RiskReason.RISK_INSTRUMENT
        assert outcome.details["block"] == "INSTRUMENT_RULES_REJECTED"

        # Невдале читання блок не знімає.
        world.fake.fail_next("fetch_instruments", Fault.unavailable())
        cache = rules_cache(world.sessions, world.fake, world.account, mode=mode)
        with pytest.raises(ExchangeUnavailable):
            await cache.refresh_after_rejection()
        assert (await _admit(world, signal)) is not None

        refreshed = await cache.refresh_after_rejection()
        assert refreshed is not None
        assert refreshed.reason == "filter_rejection"
        assert await _admit(world, signal) is None


async def test_rejections_that_say_nothing_about_the_rules_do_not_block(world: World, fake_clock: FakeClock) -> None:
    async with restored_rules(world.engine):
        signal = await world.signal()
        fake_clock.advance(100)
        await _reject(world, code="110007")
        fake_clock.advance(100)
        assert await _admit(world, signal) is None


async def test_the_block_covers_only_the_rejected_symbol_and_account(world: World, fake_clock: FakeClock) -> None:
    other = await build_world(world.engine)
    async with restored_rules(world.engine):
        signal, foreign = await world.signal(), await other.signal()
        fake_clock.advance(100)
        await _reject(world, symbol=OTHER_SYMBOL)
        await _reject(other)
        fake_clock.advance(100)
        assert await _admit(world, signal) is None
        outcome = await _admit(other, foreign)
        assert outcome is not None
        assert outcome.details["block"] == "INSTRUMENT_RULES_REJECTED"


async def test_a_rejection_older_than_the_rules_does_not_block(world: World, fake_clock: FakeClock) -> None:
    """Стара відмова, після якої правила вже перечитали (або перечитав розклад), входу не тримає."""
    async with restored_rules(world.engine):
        signal = await world.signal()
        fake_clock.advance(100)
        await _reject(world)
        fake_clock.advance(100)
        await rules_cache(world.sessions, world.fake, world.account).refresh(reason="scheduled")
        assert await _admit(world, signal) is None
        assert await rules_cache(world.sessions, world.fake, world.account).refresh_after_rejection() is None


async def test_exits_ignore_the_block(world: World, fake_clock: FakeClock) -> None:
    """Блок — лише для входів: наступний вихід іде на біржу новим ордером одразу після відмови."""
    async with restored_rules(world.engine):
        fake_clock.advance(100)
        await _reject(world)
        await _reject(world)
        placed = [call.args["request"] for call in world.fake.calls_to("place_order")]
        requests = [request for request in placed if isinstance(request, PlaceOrderRequest)]
        assert len(placed) == len(requests) == 2
        assert requests[0].client_order_id != requests[1].client_order_id
        assert all(request.reduce_only for request in requests)
