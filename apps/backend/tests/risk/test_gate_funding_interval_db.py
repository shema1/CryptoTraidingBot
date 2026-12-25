"""Вхід лише за funding кожні 8 год: `RiskGate` звіряє кеш і свіже котирування (T2.31, рішення 0073).

Модель витрат і фічі рахують виплату кожні 480 хв. Кеш може відставати на добу, тож другий рубіж — `Ticker`.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine

from app.exchange.types import PositionSide
from app.risk.gate import EntryRejection, ManualEntryRequest
from app.risk.models import RiskEvent
from app.risk.permit import EntryPermit
from app.risk.reasons import RiskReason
from app.trading.models import Order
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.funding_interval import funding_interval
from tests.risk.gate_world import World, build_world, gate_engine, instrument_upsert

__all__ = ["gate_engine", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

CASES = pytest.mark.parametrize(
    ("cached", "quoted", "source", "actual"),
    [
        (240, 480, "cache", 240),
        (None, 480, "cache", None),
        (60, 60, "cache", 60),
        (480, 60, "ticker", 60),
        (480, None, "ticker", None),
    ],
    ids=["cache-240", "cache-null", "both-60", "ticker-60", "ticker-broken"],
)


def _details(source: str, actual: int | None) -> dict[str, Any]:
    return {"block": "INSTRUMENT_FUNDING_INTERVAL", "source": source, "funding_interval_min": actual}


async def _world(engine: AsyncEngine, mode: str, label_type: str = "meta") -> World:
    status = "APPROVED" if mode == "live" else "CANDIDATE"
    return await build_world(engine, mode=mode, model_status=status, label_type=label_type)


async def _admit(world: World, signal_id: uuid.UUID) -> EntryRejection | None:
    async with world.gate().admit(world.request(signal_id)) as outcome:
        return outcome if isinstance(outcome, EntryRejection) else None


async def _admit_manual(world: World) -> EntryRejection | None:
    async with world.gate().admit_manual(ManualEntryRequest(bot_id=world.bot, side=PositionSide.LONG)) as outcome:
        return outcome if isinstance(outcome, EntryRejection) else None


async def _orders(world: World) -> int:
    async with world.sessions() as session:
        stmt = select(func.count()).select_from(Order).where(Order.account_id == world.account)
        return (await session.execute(stmt)).scalar_one()


async def _event_details(world: World) -> list[dict[str, Any]]:
    async with world.sessions() as session:
        stmt = select(RiskEvent.details).where(
            RiskEvent.account_id == world.account, RiskEvent.reason_code == str(RiskReason.RISK_INSTRUMENT)
        )
        return [dict(details) for details in (await session.scalars(stmt)).all()]


@pytest_asyncio.fixture
async def world(gate_engine: AsyncEngine) -> World:
    return await build_world(gate_engine)


@pytest.mark.parametrize("label_type", ["meta", "rule_only"])
@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
@CASES
async def test_signal_entry_needs_480_in_the_cache_and_in_the_quote(
    gate_engine: AsyncEngine,
    mode: str,
    label_type: str,
    cached: int | None,
    quoted: int | None,
    source: str,
    actual: int | None,
) -> None:
    world = await _world(gate_engine, mode, label_type)
    signal = await world.signal()
    async with funding_interval(gate_engine, world.fake, cached=cached, quoted=quoted, mode=mode):
        outcome = await _admit(world, signal)
    assert outcome is not None
    assert outcome.reason is RiskReason.RISK_INSTRUMENT
    assert {key: outcome.details.get(key) for key in _details(source, actual)} == _details(source, actual)
    [event] = await _event_details(world)
    assert {key: event.get(key) for key in _details(source, actual)} == _details(source, actual)
    assert await _orders(world) == 0
    assert world.fake.calls_to("place_order") == []


@pytest.mark.parametrize("mode", ["demo", "testnet"])
@CASES
async def test_manual_test_entry_follows_the_same_rule(
    gate_engine: AsyncEngine, mode: str, cached: int | None, quoted: int | None, source: str, actual: int | None
) -> None:
    world = await _world(gate_engine, mode)
    async with funding_interval(gate_engine, world.fake, cached=cached, quoted=quoted, mode=mode):
        outcome = await _admit_manual(world)
    assert outcome is not None
    assert outcome.reason is RiskReason.RISK_INSTRUMENT
    assert {key: outcome.details.get(key) for key in _details(source, actual)} == _details(source, actual)
    assert world.fake.calls_to("place_order") == []
    assert await _admit_manual(world) is None


async def test_the_block_ends_by_itself_when_the_exchange_returns_to_eight_hours(world: World) -> None:
    """Паузи немає, тож і знімати нічого: наступний сигнал проходить, щойно котирування знову 480."""
    signal = await world.signal()
    async with funding_interval(world.engine, world.fake, cached=480, quoted=60):
        rejection = await _admit(world, signal)
    assert rejection is not None
    assert rejection.reason is RiskReason.RISK_INSTRUMENT
    assert await _admit(world, signal) is None


@pytest.mark.parametrize(
    ("status", "age_ms", "block"),
    [("Closed", 0, "INSTRUMENT_NOT_TRADING"), ("Trading", 86_400_000, "INSTRUMENT_RULES_STALE")],
)
async def test_older_blocks_keep_their_code(world: World, status: str, age_ms: int, block: str) -> None:
    signal = await world.signal()
    async with funding_interval(world.engine, world.fake, cached=240, quoted=240):
        async with world.engine.begin() as conn:
            await conn.execute(
                instrument_upsert(
                    world.mode, status=status, updated_at_ms=FAKE_NOW_MS - age_ms, funding_interval_min=240
                )
            )
        outcome = await _admit(world, signal)
    assert outcome is not None
    assert (outcome.reason, outcome.details["block"]) == (RiskReason.RISK_INSTRUMENT, block)


async def test_the_check_adds_no_exchange_request(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as outcome:
        assert isinstance(outcome, EntryPermit)
    assert [call.args["symbol"] for call in world.fake.calls_to("fetch_ticker")] == [SYMBOL]
    assert world.fake.calls_to("fetch_instruments") == []
