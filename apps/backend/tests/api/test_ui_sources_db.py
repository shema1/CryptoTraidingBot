"""Канали `bots`, `positions`, `orders`, `jobs` з БД (T6.3): зміна після коміту стає кадром, повтор — ні."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import insert, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from starlette.types import Message

from app.api.realtime import ChannelHub, WsClient
from app.api.sources import UiFeed
from app.core.clock import now_ms
from app.jobs.models import Job
from app.trading.models import Bot, Order, Position
from tests.conftest import FAKE_NOW_MS
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_bot, make_mechanical_model, make_order, position_values

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

_PAST = FAKE_NOW_MS - 1


class _Sink:
    def __init__(self) -> None:
        self.frames: list[str] = []

    async def send_text(self, data: str) -> None:
        self.frames.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        return None

    async def receive(self) -> Message:
        await asyncio.Future()
        raise AssertionError("клієнт тесту не читає вхід")


def _no_float(value: object) -> None:
    if isinstance(value, float):
        raise AssertionError(value)
    if isinstance(value, list):
        for item in value:
            _no_float(item)
    elif isinstance(value, dict):
        for item in value.values():
            _no_float(item)


async def _flush() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


def _mine(sink: _Sink, channel: str, row_id: uuid.UUID) -> list[dict[str, object]]:
    found = []
    for raw in sink.frames:
        frame = json.loads(raw)
        data = frame.get("data")
        if (
            frame.get("type") == "event"
            and frame.get("channel") == channel
            and isinstance(data, dict)
            and data.get("id") == str(row_id)
        ):
            found.append(frame)
            _no_float(frame)
    return found


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(migrated_db)
    try:
        yield eng
    finally:
        await eng.dispose()


@pytest_asyncio.fixture
async def live(engine: AsyncEngine) -> AsyncIterator[tuple[AsyncEngine, UiFeed, _Sink]]:
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    hub = ChannelHub()
    feed = UiFeed(hub, sessions, None)
    sink = _Sink()
    client = WsClient(hub, sink)
    for name in ("bots", "positions", "orders", "jobs"):
        assert client.join(name)
    client.start_sender()
    try:
        yield engine, feed, sink
    finally:
        await client.aclose()


async def test_bot_change_is_published_once(live: tuple[AsyncEngine, UiFeed, _Sink]) -> None:
    engine, feed, sink = live
    async with engine.begin() as conn:
        account = await make_account(conn)
        bot = await make_bot(conn, account, status="RUNNING")
        await conn.execute(update(Bot).where(Bot.id == bot).values(updated_at_ms=_PAST))
    await feed.poll_once()
    await _flush()
    assert _mine(sink, "bots", bot) == []

    stamp = feed._bots.since_ms + 1
    async with engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == bot).values(version=2, updated_at_ms=stamp))
    sink.frames.clear()
    await feed.poll_once()
    await _flush()
    [frame] = _mine(sink, "bots", bot)
    data = frame["data"]
    assert isinstance(data, dict)
    assert (data["status"], data["version"], data["symbol"]) == ("RUNNING", 2, "BTC/USDT:USDT")
    sink.frames.clear()
    await feed.poll_once()
    await _flush()
    assert _mine(sink, "bots", bot) == []


async def test_bot_event_marks_a_mechanical_bot(live: tuple[AsyncEngine, UiFeed, _Sink]) -> None:
    engine, feed, sink = live
    async with engine.begin() as conn:
        account = await make_account(conn)
        bot = await make_bot(conn, account, model_version=await make_mechanical_model(conn))
        plain = await make_bot(conn, await make_account(conn))
        await conn.execute(update(Bot).where(Bot.id.in_((bot, plain))).values(updated_at_ms=_PAST))
    await feed.poll_once()
    stamp = feed._bots.since_ms + 1
    async with engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id.in_((bot, plain))).values(version=2, updated_at_ms=stamp))
    await _flush()
    sink.frames.clear()
    await feed.poll_once()
    await _flush()
    for row, mechanical in ((bot, True), (plain, False)):
        [frame] = _mine(sink, "bots", row)
        data = frame["data"]
        assert isinstance(data, dict)
        assert (data["mechanical"], data["pending_mechanical"]) == (mechanical, False)


async def test_position_change_is_published_once(live: tuple[AsyncEngine, UiFeed, _Sink]) -> None:
    engine, feed, sink = live
    async with engine.begin() as conn:
        account = await make_account(conn)
        bot = await make_bot(conn, account, status="RUNNING")
        position = (
            await conn.execute(insert(Position).values(**position_values(bot, account)).returning(Position.id))
        ).scalar_one()
        await conn.execute(update(Position).where(Position.id == position).values(updated_at_ms=_PAST))
    await feed.poll_once()
    await _flush()
    assert _mine(sink, "positions", position) == []

    stamp = feed._positions.since_ms + 1
    async with engine.begin() as conn:
        await conn.execute(
            update(Position).where(Position.id == position).values(version=2, updated_at_ms=stamp, qty=Decimal("0.020"))
        )
    sink.frames.clear()
    await feed.poll_once()
    await _flush()
    [frame] = _mine(sink, "positions", position)
    data = frame["data"]
    assert isinstance(data, dict)
    assert data["protection_status"] == "PROTECTED"
    assert Decimal(str(data["qty"])) == Decimal("0.020")
    assert isinstance(data["qty"], str)


async def test_order_change_is_published_once(live: tuple[AsyncEngine, UiFeed, _Sink]) -> None:
    engine, feed, sink = live
    async with engine.begin() as conn:
        account = await make_account(conn)
        bot = await make_bot(conn, account, status="RUNNING")
        order = await make_order(conn, account, "demo", bot)
        await conn.execute(update(Order).where(Order.id == order).values(updated_at_ms=_PAST))
    await feed.poll_once()
    await _flush()
    assert _mine(sink, "orders", order) == []

    stamp = feed._orders.since_ms + 1
    async with engine.begin() as conn:
        await conn.execute(update(Order).where(Order.id == order).values(version=2, updated_at_ms=stamp))
    sink.frames.clear()
    await feed.poll_once()
    await _flush()
    [frame] = _mine(sink, "orders", order)
    data = frame["data"]
    assert isinstance(data, dict)
    assert data["state"] == "CREATED"
    assert data["updated_at_ms"] == stamp
    assert isinstance(data["qty"], str)


async def test_job_is_silent_until_it_changes_and_float_params_become_strings(
    live: tuple[AsyncEngine, UiFeed, _Sink],
) -> None:
    engine, feed, sink = live
    async with engine.begin() as conn:
        seeded = (
            await conn.execute(insert(Job).values(kind="ui_feed_seed", params={}, status="QUEUED").returning(Job.id))
        ).scalar_one()
    await feed.poll_once()
    await _flush()
    assert _mine(sink, "jobs", seeded) == []
    async with engine.begin() as conn:
        job = (
            await conn.execute(
                insert(Job).values(kind="ui_feed_probe", params={"ratio": 0.5}, status="QUEUED").returning(Job.id)
            )
        ).scalar_one()
    sink.frames.clear()
    await feed.poll_once()
    await _flush()
    [frame] = _mine(sink, "jobs", job)
    data = frame["data"]
    assert isinstance(data, dict)
    assert data["status"] == "QUEUED"
    assert data["params"] == {"ratio": "0.5"}
    sink.frames.clear()
    await feed.poll_once()
    await _flush()
    assert _mine(sink, "jobs", job) == []

    async with engine.begin() as conn:
        await conn.execute(
            update(Job)
            .where(Job.id == job)
            .values(progress=Decimal("0.25"), progress_message="fold", heartbeat_at_ms=now_ms())
        )
    await feed.poll_once()
    await _flush()
    [again] = _mine(sink, "jobs", job)
    body = again["data"]
    assert isinstance(body, dict)
    assert Decimal(str(body["progress"])) == Decimal("0.25")
    assert body["progress_message"] == "fold"
    assert isinstance(body["progress"], str)
