"""`GET /system/data-delay` і `GET /decisions` з БД (T6.7)."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert

from app.core.clock import now_ms
from app.data.models import Candle
from app.exchange.types import Timeframe
from app.trading.bot_status import insert_stopped_bot
from app.trading.models import DecisionLog
from tests.api.dbapi import HOST, Api
from tests.db.factories import SYMBOL, make_account

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

HOUR = Timeframe.H1.duration_ms


async def _bot(api: Api, engine: Any, symbol: str) -> uuid.UUID:
    async with engine.begin() as conn:
        account = await make_account(conn, "demo", host_id=HOST)
    async with api.sessions() as session, session.begin():
        bot = await insert_stopped_bot(
            session, account_id=account, mode="demo", symbol=symbol, timeframe="1h", model_version=None
        )
        return bot.id


async def test_data_delay_uses_the_latest_closed_candle(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    symbol = f"D{uuid.uuid4().hex[:6].upper()}/USDT:USDT"
    await _bot(api, engine, symbol)
    opened = (now_ms() // HOUR) * HOUR - 3 * HOUR
    async with engine.begin() as conn:
        await conn.execute(
            insert(Candle).values(
                exchange="bybit",
                symbol=symbol,
                timeframe="1h",
                open_time_ms=opened,
                open=Decimal("1"),
                high=Decimal("1"),
                low=Decimal("1"),
                close=Decimal("1"),
                volume=Decimal("0"),
                is_closed=True,
            )
        )
    response = await api.get("/system/data-delay")
    assert response.status_code == 200, response.text
    body = response.json()
    item = next(row for row in body["items"] if row["symbol"] == symbol)
    assert item["timeframe"] == "1h"
    assert item["last_open_time_ms"] == opened
    expected_open = (body["as_of_ms"] // HOUR) * HOUR - HOUR
    assert item["delay_ms"] == expected_open - opened
    trading = next(row for row in body["items"] if row["symbol"] == SYMBOL and row["timeframe"] == "1h")
    assert "delay_ms" in trading


async def test_decision_log_is_paged_newest_first(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    symbol = f"J{uuid.uuid4().hex[:6].upper()}/USDT:USDT"
    bot_id = await _bot(api, engine, symbol)
    async with api.sessions() as session, session.begin():
        session.add(
            DecisionLog(
                bot_id=bot_id,
                stage="SIGNAL",
                decision="ENTER",
                probability=Decimal("0.40"),
                expected_edge_atr=Decimal("0.10"),
                ts_ms=1_700_000_000_000,
            )
        )
        session.add(
            DecisionLog(
                bot_id=bot_id,
                stage="RISK",
                decision="REJECT",
                reason_code="RISK_DAILY_LOSS",
                details={"limit": "daily"},
                ts_ms=1_700_000_060_000,
            )
        )
    response = await api.get(f"/decisions?bot_id={bot_id}&limit=1")
    assert response.status_code == 200, response.text
    page = response.json()
    assert page["items"][0]["decision"] == "REJECT"
    assert page["items"][0]["symbol"] == symbol
    assert page["items"][0]["reason_code"] == "RISK_DAILY_LOSS"
    assert page["items"][0]["probability"] is None
    assert page["next_cursor"]
    older = await api.get(f"/decisions?bot_id={bot_id}&limit=1&cursor={page['next_cursor']}")
    assert older.status_code == 200, older.text
    row = older.json()["items"][0]
    assert row["decision"] == "ENTER"
    assert row["probability"] == "0.40"
    assert row["expected_edge_atr"] == "0.10"
    assert older.json()["next_cursor"] is None
