"""Ручний тестовий вхід і закриття позиції (T6.2 4/4): підтвердження, відмова Live, фраза.

Відправку на біржу підміняє `FakeTrading`: тут перевіряється межа API, не gate.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Iterator
from typing import Any
from urllib.parse import quote

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import insert
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine

from app.api.confirm import close_position_phrase, manual_test_phrase
from app.core.clock import FakeClock, SystemClock, use_clock
from app.trading.models import Position
from tests.api.fakes import CONFIRM_TOKEN
from tests.api.test_bots_db import World, _make
from tests.db.dbutil import make_engine
from tests.db.factories import T0, position_values

WRONG_TOKEN = "x" * 32

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.fixture(autouse=True)
def real_clock(fake_clock: FakeClock) -> Iterator[None]:
    with use_clock(SystemClock()):
        yield


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(migrated_db)
    try:
        yield eng
    finally:
        await eng.dispose()


@pytest_asyncio.fixture
async def make(engine: AsyncEngine) -> AsyncIterator[Any]:
    clients: list[httpx.AsyncClient] = []

    async def factory(**kw: Any) -> World:
        return await _make(engine, clients, **kw)

    try:
        yield factory
    finally:
        for client in clients:
            await client.aclose()


def _error(response: httpx.Response) -> dict[str, Any]:
    body = response.json()["error"]
    assert isinstance(body, dict)
    return body


async def _send(
    world: World,
    method: str,
    path: str,
    *,
    phrase: str | None = None,
    token: str | None = None,
    json: dict[str, Any] | None = None,
) -> httpx.Response:
    from tests.api.test_bots_db import AUTH

    headers = {**AUTH, "Idempotency-Key": str(uuid.uuid4())}
    if token is not None:
        headers["X-Confirm-Token"] = token
    if phrase is not None:
        headers["X-Confirm-Phrase"] = quote(phrase, safe="")
    return await world.client.request(method, path, headers=headers, json=json)


async def test_test_long_without_confirmation_is_refused(make: Any) -> None:
    world = await make(status="RUNNING")
    response = await _send(world, "POST", f"/bots/{world.bot}/test", json={"side": "LONG"})
    assert response.status_code == 403
    error = _error(response)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["phrase"] == manual_test_phrase("LONG", "BTC/USDT:USDT")
    assert await world.audit("bot.manual_test") == []


async def test_test_long_with_wrong_token_is_refused(make: Any) -> None:
    world = await make(status="RUNNING")
    phrase = manual_test_phrase("LONG", "BTC/USDT:USDT")
    response = await _send(
        world,
        "POST",
        f"/bots/{world.bot}/test",
        json={"side": "LONG"},
        phrase=phrase,
        token=WRONG_TOKEN,
    )
    assert response.status_code == 403
    assert _error(response)["code"] == "CONFIRMATION_INVALID"
    assert await world.audit("bot.manual_test") == []


async def test_test_long_with_wrong_phrase_is_refused(make: Any) -> None:
    world = await make(status="RUNNING")
    response = await _send(
        world,
        "POST",
        f"/bots/{world.bot}/test",
        json={"side": "LONG"},
        phrase="TEST SHORT BTC/USDT:USDT",
        token=CONFIRM_TOKEN,
    )
    assert response.status_code == 403
    assert _error(response)["code"] == "CONFIRMATION_INVALID"


async def test_test_long_on_live_is_refused_before_confirmation(make: Any) -> None:
    world = await make(mode="live", status="RUNNING")
    response = await _send(world, "POST", f"/bots/{world.bot}/test", json={"side": "LONG"})
    assert response.status_code == 409
    assert _error(response)["details"]["reason"] == "manual_test_live"
    assert await world.audit("bot.manual_test") == []


async def test_confirmed_test_long_is_accepted(make: Any) -> None:
    world = await make(status="RUNNING")
    phrase = manual_test_phrase("LONG", "BTC/USDT:USDT")
    response = await _send(
        world,
        "POST",
        f"/bots/{world.bot}/test",
        json={"side": "LONG", "sl_pct": "0.01"},
        phrase=phrase,
        token=CONFIRM_TOKEN,
    )
    assert response.status_code == 200, response.text
    assert response.json()["state"] == "OPEN"
    audit = await world.audit("bot.manual_test")
    assert len(audit) == 1
    assert (audit[0].confirmed, audit[0].target) == (True, "LONG")


async def test_close_without_confirmation_is_refused(make: Any) -> None:
    world = await make(status="RUNNING")
    position = await _position(world)
    response = await _send(world, "POST", f"/positions/{position}/close")
    assert response.status_code == 403
    error = _error(response)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["phrase"] == close_position_phrase("BTC/USDT:USDT")
    assert await world.audit("position.close") == []


async def test_close_with_wrong_phrase_is_refused(make: Any) -> None:
    world = await make(status="RUNNING")
    position = await _position(world)
    response = await _send(
        world,
        "POST",
        f"/positions/{position}/close",
        phrase="CLOSE ETH/USDT:USDT",
        token=CONFIRM_TOKEN,
    )
    assert response.status_code == 403
    assert _error(response)["code"] == "CONFIRMATION_INVALID"


async def test_confirmed_close_is_accepted(make: Any) -> None:
    world = await make(status="RUNNING")
    position = await _position(world)
    response = await _send(
        world,
        "POST",
        f"/positions/{position}/close",
        phrase=close_position_phrase("BTC/USDT:USDT"),
        token=CONFIRM_TOKEN,
    )
    assert response.status_code == 200, response.text
    assert response.json()["side"] == "SELL"
    audit = await world.audit("position.close")
    assert len(audit) == 1
    assert audit[0].confirmed is True
    assert audit[0].target == str(position)


async def _position(world: World) -> uuid.UUID:
    async with world.engine.begin() as conn:
        position_id = uuid.uuid4()
        await conn.execute(
            insert(Position).values(position_values(world.bot, world.account, id=position_id, opened_at_ms=T0))
        )
    return position_id
