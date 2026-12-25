"""Дослідження й інтервал funding (T2.31, рішення 0073): відмова лише за торговим символом, `data_hash` незмінний."""

from __future__ import annotations

from collections.abc import Sequence
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.data.models import Candle, FundingRate
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.types import Instrument
from app.ml.artifacts import hash_inputs
from app.ml.features import SymbolData, TimedValue
from app.ml.optuna_search import (
    OptunaDataError,
    _load_rows,
    load_optuna_inputs,
    load_research_inputs,
    parse_optuna_job,
)
from app.ml.strategy import SymbolHistory
from app.ml.trade_sim import SimCandle, TargetParams
from app.risk.costs import FundingEvent
from tests.db.conftest import conn, migrated_db, owner_db, test_db_lock, test_db_url
from tests.risk.conftest import limits

__all__ = ["conn", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

D = Decimal
HOUR = 3_600_000
BTC = "BTC/USDT:USDT"
SOL = "SOL/USDT:USDT"
# Хеші `_books()`, пораховані на коді v1 (3d9daa6), до появи поля `Instrument.funding_interval_min`.
HASH_V1 = "sha256:7c3cffdc4711f8606c6c707c1c51fd2a5f7b7f6867d068b8ef7d4ab1cf42d2b0"
HASH_V1_WITH_FEATURES = "sha256:dc85c08aac5ccf310170fed359e46cc04e72427d31d07ada60adf92595edf8c2"


def _book(symbol: str, base: int, interval: int | None) -> SymbolHistory:
    rules = Instrument(
        symbol=symbol,
        tick_size=D("0.1"),
        qty_step=D("0.001"),
        min_qty=D("0.001"),
        min_notional=D("5"),
        max_qty=D("100"),
        max_leverage=D("100"),
        launch_time_ms=1_585_123_200_000,
        status="Trading",
        funding_interval_min=interval,
    )
    bars = tuple(
        SimCandle(
            open_time_ms=index * HOUR,
            open=D(base + index),
            high=D(base + index + 2),
            low=D(base + index - 1),
            close=D(base + index + 1),
        )
        for index in range(3)
    )
    return SymbolHistory(
        symbol=symbol,
        candles=bars,
        instrument=rules,
        mark_candles=bars,
        funding=(FundingEvent(time_ms=0, rate=D("0.0001"), mark_price=D(base)),),
    )


@pytest.mark.parametrize("interval", [480, 240, None])
def test_data_hash_is_the_one_recorded_before_the_field_existed(interval: int | None) -> None:
    """Записані моделі й спроби мають той самий `data_hash`: поле живе в кеші й до даних навчання не належить."""
    books = (_book(BTC, 100, interval), _book("ETH/USDT:USDT", 50, interval))
    features = {item.symbol: SymbolData(candles=(), funding=(TimedValue(0, 0.0001),)) for item in books}
    assert hash_inputs(books, None) == HASH_V1
    assert hash_inputs(books, features) == HASH_V1_WITH_FEATURES


def test_other_instrument_rules_still_change_the_hash() -> None:
    history = _book(BTC, 100, 480)
    changed = history.model_copy(update={"instrument": history.instrument.model_copy(update={"tick_size": D("0.5")})})
    assert hash_inputs((changed,), None) != hash_inputs((history,), None)


def _sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


async def _seed(
    conn: AsyncConnection, symbol: str, interval: int | None, *, payments: Sequence[int] = (0, 8, 16)
) -> None:
    rules = {
        "exchange": "bybit",
        "mode": "demo",
        "symbol": symbol,
        "tick_size": D("0.1"),
        "qty_step": D("0.001"),
        "min_qty": D("0.001"),
        "min_notional": D("5"),
        "max_qty": D("100"),
        "max_leverage": D("100"),
        "launch_time_ms": 0,
        "status": "Trading",
        "updated_at_ms": 1,  # давно «застарілий» рядок: дослідження на вік не зважає (нової відмови немає)
        "funding_interval_min": interval,
    }
    await conn.execute(
        pg_insert(InstrumentRow)
        .values(rules)
        .on_conflict_do_update(index_elements=["exchange", "mode", "symbol"], set_=rules)
    )
    await conn.execute(
        insert(Candle),
        [
            {
                "exchange": "bybit",
                "symbol": symbol,
                "timeframe": "1h",
                "open_time_ms": hour * HOUR,
                "open": D(100),
                "high": D(102),
                "low": D(99),
                "close": D(101),
                "volume": D(5),
            }
            for hour in range(24)
        ],
    )
    await conn.execute(
        insert(FundingRate),
        [
            {"exchange": "bybit", "symbol": symbol, "funding_time_ms": hour * HOUR, "rate": D("0.0001")}
            for hour in payments
        ],
    )


async def _rows(conn: AsyncConnection, symbols: Sequence[str], trading: str) -> Any:
    async with _sessions(conn)() as session, session.begin():
        return await _load_rows(session, symbols, trading_symbol=trading)


async def _research(conn: AsyncConnection) -> None:
    await load_research_inputs(
        _sessions(conn),
        symbols=(BTC, SOL),
        trading_symbol=SOL,
        limits=limits(),
        initial_equity=D("10000"),
        maintenance_margin_rate=D("0.005"),
        seed=7,
        target=TargetParams(),
    )


async def _optuna(conn: AsyncConnection) -> None:
    request = parse_optuna_job(
        {
            "strategy": "breakout",
            "n_trials": 100,
            "seed": 7,
            "symbols": [BTC, SOL],
            "trading_symbol": SOL,
            "initial_equity": "10000",
            "maintenance_margin_rate": "0.005",
            "min_equity_usd": "1000",
            "max_notional_per_symbol_usd": "5000",
        }
    )
    await load_optuna_inputs(_sessions(conn), request)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("load", [_research, _optuna], ids=["research", "optuna"])
@pytest.mark.parametrize(
    ("interval", "message"), [(240, "кожні 240 хв"), (None, "інтервал funding .* невідомий")], ids=["240", "null"]
)
async def test_trading_symbol_with_another_interval_is_refused(
    conn: AsyncConnection, load: Any, interval: int | None, message: str
) -> None:
    await _seed(conn, BTC, 480)
    await _seed(conn, SOL, interval)
    with pytest.raises(OptunaDataError, match=message):
        await load(conn)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("interval", [240, None])
async def test_training_symbol_with_another_interval_is_only_a_warning(
    conn: AsyncConnection, interval: int | None
) -> None:
    await _seed(conn, BTC, 480)
    await _seed(conn, SOL, interval)
    with capture_logs() as logs:
        rows = await _rows(conn, (BTC, SOL), BTC)
    assert [item.symbol for item in rows] == [BTC, SOL]
    warnings = [log for log in logs if log["event"] == "research_funding_interval_unsupported"]
    assert [(log["log_level"], log["symbol"], log["funding_interval_min"]) for log in warnings] == [
        ("warning", SOL, interval)
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_past_two_hour_payments_do_not_refuse_the_history(conn: AsyncConnection) -> None:
    """SOLUSDT 2022-11-10…2022-12-20 платив кожні 2 год, а зараз — кожні 8: історія йде в дослідження без змін."""
    hours = (0, 2, 4, 6, 8, 10, 12, 16)
    await _seed(conn, SOL, 480, payments=hours)
    with capture_logs() as logs:
        [row] = await _rows(conn, (SOL,), SOL)
    assert row.payments == tuple((hour * HOUR, D("0.0001")) for hour in hours)
    assert row.instrument.funding_interval_min == 480
    assert [log for log in logs if log["event"] == "research_funding_interval_unsupported"] == []
