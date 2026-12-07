"""`GET /data/chart` (T6.8): закриті свічки й позначки позицій, без інтерполяції."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert

from app.data.models import Candle
from app.trading.models import Position
from tests.api.dbapi import Api, error_of
from tests.db.factories import make_account, make_bot, make_model, make_signal, position_values

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

HOUR = 3_600_000


def _symbol() -> str:
    return f"C{uuid.uuid4().hex[:8].upper()}/USDT:USDT"


def _candle(symbol: str, open_ms: int, *, timeframe: str = "1h", close: str = "101") -> dict[str, Any]:
    return {
        "exchange": "bybit",
        "symbol": symbol,
        "timeframe": timeframe,
        "open_time_ms": open_ms,
        "open": Decimal("100.50"),
        "high": Decimal("110"),
        "low": Decimal("90"),
        "close": Decimal(close),
        "volume": Decimal("12.5"),
        "is_closed": True,
    }


async def test_chart_returns_closed_candles_oldest_first_as_strings(api_factory: Any) -> None:
    api: Api = await api_factory()
    symbol = _symbol()
    opens = [HOUR, 3 * HOUR, 2 * HOUR]
    async with api.engine.begin() as conn:
        await conn.execute(
            insert(Candle).values(
                [_candle(symbol, open_ms, close=str(100 + index)) for index, open_ms in enumerate(opens)]
            )
        )
        await conn.execute(insert(Candle).values(_candle(symbol, 2 * HOUR, timeframe="4h")))
        await conn.execute(insert(Candle).values(_candle(_symbol(), 2 * HOUR)))

    response = await api.get("/data/chart", params={"symbol": symbol, "timeframe": "1h"})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["symbol"] == symbol
    assert body["timeframe"] == "1h"
    assert [row["open_time_ms"] for row in body["candles"]] == [HOUR, 2 * HOUR, 3 * HOUR]
    first = body["candles"][0]
    assert first["open"] == "100.50"
    assert first["high"] == "110"
    assert first["low"] == "90"
    assert first["volume"] == "12.5"
    assert all(isinstance(row["close"], str) for row in body["candles"])
    assert body["marks"] == []
    assert body["open_positions"] == []


async def test_chart_limit_and_before_keep_the_newest_window(api_factory: Any) -> None:
    api: Api = await api_factory()
    symbol = _symbol()
    async with api.engine.begin() as conn:
        await conn.execute(insert(Candle).values([_candle(symbol, n * HOUR) for n in range(1, 5)]))

    latest = await api.get("/data/chart", params={"symbol": symbol, "timeframe": "1h", "limit": 2})
    assert latest.status_code == 200, latest.text
    assert [row["open_time_ms"] for row in latest.json()["candles"]] == [3 * HOUR, 4 * HOUR]

    older = await api.get(
        "/data/chart",
        params={"symbol": symbol, "timeframe": "1h", "limit": 10, "before_open_time_ms": 3 * HOUR},
    )
    assert older.status_code == 200, older.text
    assert [row["open_time_ms"] for row in older.json()["candles"]] == [HOUR, 2 * HOUR]


async def test_marks_use_the_signal_candle_and_open_levels_stay_outside_the_window(api_factory: Any) -> None:
    api: Api = await api_factory()
    symbol = _symbol()
    entry = 2 * HOUR
    async with api.engine.begin() as conn:
        await conn.execute(insert(Candle).values([_candle(symbol, n * HOUR) for n in (1, 2, 3)]))
        account = await make_account(conn)
        model = await make_model(conn, trade_symbol=symbol)
        bot = await make_bot(conn, account, symbol=symbol, model_version=model)
        signal = await make_signal(conn, bot, model, entry)
        closed = (
            await conn.execute(
                insert(Position)
                .values(
                    **position_values(
                        bot,
                        account,
                        symbol=symbol,
                        status="CLOSED",
                        closed_at_ms=entry + HOUR,
                        qty=Decimal("0"),
                        signal_id=signal,
                        entry_price=Decimal("100.50"),
                        sl_price=Decimal("90"),
                        tp_price=Decimal("120"),
                        realized_pnl=Decimal("-1.25"),
                        opened_at_ms=entry + 5_000,
                    )
                )
                .returning(Position.id)
            )
        ).scalar_one()
        opened = (
            await conn.execute(
                insert(Position)
                .values(
                    **position_values(
                        bot,
                        account,
                        symbol=symbol,
                        opened_at_ms=50 * HOUR + 100,
                        entry_price=Decimal("200"),
                        sl_price=Decimal("180"),
                        tp_price=Decimal("260"),
                    )
                )
                .returning(Position.id)
            )
        ).scalar_one()

    response = await api.get("/data/chart", params={"symbol": symbol, "timeframe": "1h", "limit": 2})
    assert response.status_code == 200, response.text
    body = response.json()
    assert [row["open_time_ms"] for row in body["candles"]] == [2 * HOUR, 3 * HOUR]
    assert [mark["position_id"] for mark in body["marks"]] == [str(closed)]
    mark = body["marks"][0]
    assert mark["candle_open_time_ms"] == entry
    assert mark["opened_at_ms"] == entry + 5_000
    assert mark["side"] == "LONG"
    assert mark["status"] == "CLOSED"
    assert mark["mode"] == "demo"
    assert mark["entry_price"] == "100.50"
    assert mark["sl_price"] == "90"
    assert mark["tp_price"] == "120"
    assert mark["realized_pnl"] == "-1.25"
    assert [row["position_id"] for row in body["open_positions"]] == [str(opened)]
    level = body["open_positions"][0]
    assert level["status"] == "OPEN"
    assert level["entry_price"] == "200"
    assert level["sl_price"] == "180"
    assert level["tp_price"] == "260"
    assert level["protection_status"] == "PROTECTED"
    assert level["realized_pnl"] is None

    narrow = await api.get("/data/chart", params={"symbol": symbol, "timeframe": "1h", "limit": 1})
    assert narrow.status_code == 200, narrow.text
    hidden = narrow.json()
    assert hidden["marks"] == []
    assert [row["position_id"] for row in hidden["open_positions"]] == [str(opened)]

    refreshed = await api.get(
        "/data/chart",
        params={"symbol": symbol, "timeframe": "1h", "limit": 1, "from_open_time_ms": HOUR},
    )
    assert refreshed.status_code == 200, refreshed.text
    again = refreshed.json()
    assert [row["open_time_ms"] for row in again["candles"]] == [3 * HOUR]
    assert [mark["position_id"] for mark in again["marks"]] == [str(closed)]
    assert again["marks"][0]["candle_open_time_ms"] == entry


async def test_position_without_a_signal_is_marked_on_the_candle_that_contains_the_open(api_factory: Any) -> None:
    api: Api = await api_factory()
    symbol = _symbol()
    async with api.engine.begin() as conn:
        await conn.execute(insert(Candle).values(_candle(symbol, HOUR)))
        account = await make_account(conn)
        bot = await make_bot(conn, account, symbol=symbol, status="STOPPED")
        position = (
            await conn.execute(
                insert(Position)
                .values(
                    **position_values(
                        bot,
                        account,
                        symbol=symbol,
                        status="CLOSED",
                        closed_at_ms=2 * HOUR,
                        qty=Decimal("0"),
                        opened_at_ms=HOUR + 100,
                        entry_price=Decimal("100.50"),
                    )
                )
                .returning(Position.id)
            )
        ).scalar_one()

    body = (await api.get("/data/chart", params={"symbol": symbol, "timeframe": "1h"})).json()
    assert body["marks"][0]["position_id"] == str(position)
    assert body["marks"][0]["candle_open_time_ms"] == HOUR
    assert body["open_positions"] == []


@pytest.mark.parametrize(
    "params",
    [
        {"timeframe": "1h"},
        {"symbol": "BTC/USDT:USDT"},
        {"symbol": "BTC/USDT:USDT", "timeframe": "5min"},
        {"symbol": "BTC/USDT:USDT", "timeframe": "1w"},
        {"symbol": "BTCUSDT", "timeframe": "1h"},
        {"symbol": "BTC/USDT:USDT", "timeframe": "1h", "limit": 0},
        {"symbol": "BTC/USDT:USDT", "timeframe": "1h", "limit": 1001},
        {"symbol": "BTC/USDT:USDT", "timeframe": "1h", "before_open_time_ms": -1},
        {"symbol": "BTC/USDT:USDT", "timeframe": "1h", "from_open_time_ms": -1},
    ],
)
async def test_chart_rejects_a_bad_query(api_factory: Any, params: dict[str, Any]) -> None:
    api: Api = await api_factory()
    response = await api.get("/data/chart", params=params)
    assert response.status_code == 422, response.text
    assert error_of(response)["code"] == "VALIDATION_ERROR"
