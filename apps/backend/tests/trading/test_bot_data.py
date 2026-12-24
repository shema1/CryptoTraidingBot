"""Дані бота (T5.2 3/5): буфер фіч, запис свічки, цілісність вікна, `DATA_GAP` і докачування інтервалу дірки.

Контракт — `docs/architecture/b2-bot.md` §5 кроки 1, 3–6 і «Чиї ціни» (рішення 0044). Біржа — `FakeExchangeAdapter`
(межа адаптера); БД — справжня (сесії на engine: фоновий запис свічки йде окремим з'єднанням, як у роботі).
"""

from __future__ import annotations

import math
import random
import uuid
from collections.abc import AsyncIterator, Iterable
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import delete, func, insert, select, text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from structlog.testing import capture_logs

import app.trading.bot_data as bot_data
from app.core.clock import FakeClock
from app.data.backfill import store_candles
from app.data.models import Candle as StoredCandle
from app.data.models import DataGap, LiquidationsHourly, LongShortRatio, OpenInterest, PremiumIndex
from app.data.models import FundingRate as StoredFunding
from app.exchange.bybit import ExchangeMode
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.types import Candle, FundingRate, Timeframe
from app.exchange.types import LongShortRatio as LongShortPoint
from app.exchange.types import OpenInterest as OpenInterestPoint
from app.exchange.types import PremiumIndex as PremiumPoint
from app.ml.features import (
    DERIVATIVE_SOURCES,
    FEATURE_LOOKBACK_BARS,
    FEATURE_LOOKBACK_MS,
    HOUR_MS,
    SOURCE_FUNDING,
    SOURCE_LIQUIDATIONS,
    SOURCE_LONG_SHORT,
    SOURCE_OPEN_INTEREST,
    SOURCE_PREMIUM,
    SymbolData,
    derivative_window,
    feature_columns,
)
from app.ml.strategy import BREAKOUT, EMA_CROSS, primary_side
from app.ml.trade_sim import SimCandle, atr_before_entry
from app.trading.bot_data import (
    BotMarketData,
    GapKind,
    buffer_gaps,
    mode_data_refusal,
    model_data_sources,
    stores_candles,
)
from app.trading.models import Bot
from tests.db.dbutil import make_engine, owner_begin
from tests.db.factories import make_account, make_bot
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL, make_fake

pytestmark = [pytest.mark.integration]

# Час рішення першої перевірки: відкриття свічки, що формується (годинник тесту стоїть рівно на межі години).
T = FAKE_NOW_MS
WINDOW_START = T - FEATURE_LOOKBACK_MS
DERIVATIVES = frozenset({SOURCE_FUNDING, SOURCE_OPEN_INTEREST, SOURCE_PREMIUM, SOURCE_LONG_SHORT})


def _candle(open_ms: int, symbol: str = SYMBOL) -> Candle:
    """Свічка з ціною, що коливається (ATR, std і RSI не вироджені)."""
    close = Decimal(1000 + (open_ms // HOUR_MS * 37) % 50)
    return Candle(
        symbol=symbol,
        timeframe=Timeframe.H1,
        open_time_ms=open_ms,
        open=close - Decimal("3"),
        high=close + Decimal("5"),
        low=close - Decimal("6"),
        close=close,
        volume=Decimal("10") + Decimal(open_ms // HOUR_MS % 7),
    )


def _candles(start_ms: int, end_ms: int, *, skip: Iterable[int] = ()) -> list[Candle]:
    skipped = set(skip)
    return [_candle(ts) for ts in range(start_ms, end_ms, HOUR_MS) if ts not in skipped]


class _World:
    def __init__(self, engine: AsyncEngine, clock: FakeClock) -> None:
        self.engine = engine
        self.sessions = async_sessionmaker(engine, expire_on_commit=False)
        self.clock = clock
        self.fake = make_fake()
        self.bot = uuid.uuid4()

    async def make_bot(self, mode: str = "demo", **kw: Any) -> uuid.UUID:
        async with self.engine.begin() as conn:
            account = await make_account(conn, mode, host_id="d3")
            self.bot = await make_bot(conn, account, mode, **kw)
        return self.bot

    def data(self, mode: ExchangeMode = ExchangeMode.DEMO, sources: frozenset[str] = frozenset()) -> BotMarketData:
        source: Any = self.fake if stores_candles(mode) else _TestnetSource(self.fake)
        return BotMarketData(
            self.sessions,
            source,
            bot_id=self.bot,
            symbol=SYMBOL,
            mode=mode,
            timeframe=Timeframe.H1,
            sources=sources,
        )

    async def store(self, candles: Iterable[Candle]) -> None:
        rows = [
            {
                "exchange": "bybit",
                "symbol": c.symbol,
                "timeframe": "1h",
                "open_time_ms": c.open_time_ms,
                "open": c.open,
                "high": c.high,
                "low": c.low,
                "close": c.close,
                "volume": c.volume,
                "is_closed": True,
            }
            for c in candles
        ]
        if rows:
            async with self.engine.begin() as conn:
                await conn.execute(insert(StoredCandle).values(rows))

    async def stored_opens(self) -> list[int]:
        async with self.engine.connect() as conn:
            rows = await conn.execute(
                select(StoredCandle.open_time_ms)
                .where(StoredCandle.symbol == SYMBOL)
                .order_by(StoredCandle.open_time_ms)
            )
            return [int(value) for value in rows.scalars()]

    async def status(self) -> tuple[str, list[str]]:
        async with self.engine.connect() as conn:
            row = (await conn.execute(select(Bot.status, Bot.pause_reasons).where(Bot.id == self.bot))).one()
        return row.status, list(row.pause_reasons)

    async def sql(self, stmt: Any) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(stmt)


class _TestnetSource:
    """Адаптер testnet-хоста: свічки й funding — фейк, години деривативів — словники (фейк їх не знає)."""

    def __init__(self, fake: FakeExchangeAdapter) -> None:
        self.fake = fake
        self.oi: dict[int, Decimal] = {}
        self.premium: dict[int, Decimal] = {}
        self.long_short: dict[int, Decimal] = {}
        self.derivative_calls: list[tuple[str, int, int]] = []

    async def fetch_candles(self, **kw: Any) -> list[Candle]:
        return await self.fake.fetch_candles(**kw)

    async def fetch_funding_history(self, **kw: Any) -> list[FundingRate]:
        return await self.fake.fetch_funding_history(**kw)

    async def fetch_open_interest(
        self, *, symbol: str, timeframe: Timeframe, start_ms: int, end_ms: int, **_: Any
    ) -> list[Any]:
        self.derivative_calls.append((SOURCE_OPEN_INTEREST, start_ms, end_ms))
        return [
            OpenInterestPoint(symbol=symbol, timeframe=timeframe, ts_ms=ts, open_interest=value)
            for ts, value in sorted(self.oi.items())
            if start_ms <= ts < end_ms
        ]

    async def fetch_premium_index(
        self, *, symbol: str, timeframe: Timeframe, start_ms: int, end_ms: int, **_: Any
    ) -> list[Any]:
        self.derivative_calls.append((SOURCE_PREMIUM, start_ms, end_ms))
        return [
            PremiumPoint(symbol=symbol, timeframe=timeframe, ts_ms=ts, open=value, high=value, low=value, close=value)
            for ts, value in sorted(self.premium.items())
            if start_ms <= ts < end_ms
        ]

    async def fetch_long_short_ratio(
        self, *, symbol: str, timeframe: Timeframe, start_ms: int, end_ms: int, **_: Any
    ) -> list[Any]:
        self.derivative_calls.append((SOURCE_LONG_SHORT, start_ms, end_ms))
        return [
            LongShortPoint(symbol=symbol, timeframe=timeframe, ts_ms=ts, buy_ratio=value, sell_ratio=1 - value)
            for ts, value in sorted(self.long_short.items())
            if start_ms <= ts < end_ms
        ]


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(migrated_db)
    try:
        # Дані ринку закомічені попередніми тестами воркера: ряд символу кожен тест починає з нуля.
        async with owner_begin(eng) as conn:
            for table in (
                StoredCandle,
                StoredFunding,
                OpenInterest,
                PremiumIndex,
                LongShortRatio,
                LiquidationsHourly,
                DataGap,
            ):
                await conn.execute(delete(table).where(table.symbol == SYMBOL))
        yield eng
    finally:
        await eng.dispose()


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> _World:
    world = _World(engine, fake_clock)
    await world.make_bot()
    return world


async def _close(world: _World, data: BotMarketData, open_ms: int) -> Any:
    """Свічка `open_ms` закрилась: біржа її має, годинник — на її кінці, цикл передає її в дані бота."""
    candle = _candle(open_ms)
    world.fake.add_candles([candle])
    world.clock.set_now(open_ms + HOUR_MS)
    return await data.on_closed(candle)


# --- джерела моделі й режим ---


def test_rule_only_reads_no_derivatives_and_meta_reads_its_columns() -> None:
    assert model_data_sources({"label_type": "rule_only", "recipe": {"feature_columns": ["x"]}}) == frozenset()
    columns = list(feature_columns(DERIVATIVES))
    assert model_data_sources({"label_type": "meta", "recipe": {"feature_columns": columns}}) == DERIVATIVES
    with pytest.raises(ValueError, match="feature_columns"):
        model_data_sources({"label_type": "meta", "recipe": {}})


def test_the_market_is_decided_by_the_public_host() -> None:
    assert stores_candles(ExchangeMode.DEMO)
    assert stores_candles(ExchangeMode.LIVE)
    assert not stores_candles(ExchangeMode.TESTNET)
    assert mode_data_refusal(ExchangeMode.TESTNET, {SOURCE_LIQUIDATIONS}) == "liquidations_unavailable_for_mode"
    assert mode_data_refusal(ExchangeMode.TESTNET, DERIVATIVES) is None
    assert mode_data_refusal(ExchangeMode.LIVE, set(DERIVATIVE_SOURCES)) is None


def test_bot_data_refuses_a_non_hour_timeframe_and_testnet_liquidations() -> None:
    sessions: Any = None
    source: Any = make_fake()
    with pytest.raises(ValueError, match="1h"):
        BotMarketData(
            sessions,
            source,
            bot_id=uuid.uuid4(),
            symbol=SYMBOL,
            mode=ExchangeMode.DEMO,
            timeframe=Timeframe.H4,
            sources=(),
        )
    with pytest.raises(ValueError, match="liquidations"):
        BotMarketData(
            sessions,
            source,
            bot_id=uuid.uuid4(),
            symbol=SYMBOL,
            mode=ExchangeMode.TESTNET,
            timeframe=Timeframe.H1,
            sources={SOURCE_LIQUIDATIONS},
        )


def test_buffer_gaps_names_each_missing_piece() -> None:
    bars = [bot_data._bar(c) for c in _candles(WINDOW_START, T, skip=(T - 10 * HOUR_MS, T - HOUR_MS))]
    data = SymbolData(candles=tuple(bars))
    gaps = buffer_gaps(data, decision_ms=T, sources=DERIVATIVES)
    by_kind = {(gap.kind, gap.source): gap.ranges for gap in gaps}
    assert [(r.from_ms, r.to_ms) for r in by_kind[(GapKind.CANDLES, "candles")]] == [
        (T - 10 * HOUR_MS, T - 9 * HOUR_MS),
        (T - HOUR_MS, T),
    ]
    oi_start, oi_end = derivative_window(SOURCE_OPEN_INTEREST, T)
    assert [(r.from_ms, r.to_ms) for r in by_kind[(GapKind.DERIVATIVE, SOURCE_OPEN_INTEREST)]] == [(oi_start, oi_end)]
    assert (GapKind.FUNDING, SOURCE_FUNDING) in by_kind
    assert (GapKind.DERIVATIVE, SOURCE_LIQUIDATIONS) not in by_kind


# --- Demo/Live: БД mainnet ---


@pytest.mark.asyncio
async def test_restore_reads_the_window_from_the_db_and_catches_up_the_downtime(world: _World) -> None:
    await world.store(_candles(WINDOW_START, T - 5 * HOUR_MS))
    world.fake.add_candles(_candles(WINDOW_START, T))
    data = world.data()

    newest = await data.restore()

    assert newest == T - HOUR_MS
    assert await world.stored_opens() == list(range(WINDOW_START, T, HOUR_MS))
    # Простій добрано одним запитом від останньої свічки БД, не всім вікном.
    assert [call.args["start_ms"] for call in world.fake.calls_to("fetch_candles")] == [T - 5 * HOUR_MS]
    check = await data.check(T)
    assert check.whole
    assert check.row is not None
    assert int(check.row.entry_open_time_ms[0]) == T
    assert await world.status() == ("RUNNING", [])


@pytest.mark.asyncio
async def test_a_closed_candle_is_written_once_and_gives_the_row_of_the_next_hour(world: _World) -> None:
    await world.store(_candles(WINDOW_START - HOUR_MS, T - HOUR_MS))
    world.fake.add_candles(_candles(WINDOW_START - HOUR_MS, T - HOUR_MS))
    world.clock.set_now(T - HOUR_MS)
    data = world.data()
    assert await data.restore() == T - 2 * HOUR_MS

    first = await _close(world, data, T - HOUR_MS)
    again = await data.on_closed(_candle(T - HOUR_MS))
    await data.aclose()

    assert first.whole
    assert again.whole
    assert first.row is not None
    assert again.row is not None
    assert first.row.values.tolist() == again.row.values.tolist()
    assert (await world.stored_opens())[-1] == T - HOUR_MS
    assert (await world.stored_opens()).count(T - HOUR_MS) == 1


@pytest.mark.asyncio
async def test_a_lost_candle_write_is_a_data_gap_and_is_backfilled(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Асинхронний запис `t-1` не вдався: наступна свічка бачить, що БД не доходить до `t-2`, і докачує її."""
    await world.store(_candles(WINDOW_START - HOUR_MS, T - HOUR_MS))
    world.fake.add_candles(_candles(WINDOW_START - HOUR_MS, T - HOUR_MS))
    world.clock.set_now(T - HOUR_MS)
    data = world.data()
    await data.restore()

    async def broken(*args: Any, **kw: Any) -> int:
        raise ConnectionError("БД недоступна")

    monkeypatch.setattr(bot_data, "store_candles", broken)
    with capture_logs() as logs:
        assert (await _close(world, data, T - HOUR_MS)).whole
        await data.aclose()
    assert any(entry["event"] == "bot_candle_write_failed" for entry in logs)
    monkeypatch.setattr(bot_data, "store_candles", store_candles)

    check = await _close(world, data, T)

    assert check.row is None
    assert {gap.kind for gap in check.gaps} == {GapKind.STORED_CANDLES}
    assert T - HOUR_MS in await world.stored_opens()
    # Докачано й перевірено знову: причину знято (інференсу цієї свічки однаково немає).
    assert await world.status() == ("RUNNING", [])


@pytest.mark.asyncio
async def test_an_inner_hole_pauses_the_bot_backfills_the_interval_and_releases_it(world: _World) -> None:
    hole = (T - 100 * HOUR_MS, T - 98 * HOUR_MS)
    await world.store(_candles(WINDOW_START, T, skip=range(*hole, HOUR_MS)))
    world.fake.add_candles(_candles(WINDOW_START, T))
    data = world.data()
    await data.restore()
    before = len(world.fake.calls_to("fetch_candles"))

    with capture_logs() as logs:
        check = await data.check(T)

    assert check.row is None
    assert {(gap.kind, gap.source) for gap in check.gaps} == {
        (GapKind.CANDLES, "candles"),
        (GapKind.STORED_CANDLES, "candles"),
    }
    # Докачано саме інтервал дірки, а не хвіст від курсора `max(час)`.
    assert [(c.args["start_ms"], c.args["end_ms"]) for c in world.fake.calls_to("fetch_candles")[before:]] == [hole]
    events = [entry["event"] for entry in logs]
    assert events.index("bot_pause_reason_added") < events.index("bot_pause_reason_removed")
    assert await world.status() == ("RUNNING", [])
    assert (await data.check(T)).whole


@pytest.mark.asyncio
async def test_a_hole_the_exchange_does_not_have_keeps_the_data_gap(world: _World) -> None:
    hole = T - 50 * HOUR_MS
    await world.store(_candles(WINDOW_START, T, skip=(hole,)))
    world.fake.add_candles(_candles(WINDOW_START, T, skip=(hole,)))
    data = world.data()
    await data.restore()

    with capture_logs() as logs:
        first = await data.check(T)
        second = await data.check(T)

    assert first.row is None
    assert second.row is None
    assert await world.status() == ("PAUSED", ["DATA_GAP"])
    assert any(entry["event"] == "bot_data_gap_persists" for entry in logs)
    # Причина одна, і другий прохід її не дописує вдруге.
    assert [entry["event"] for entry in logs].count("bot_pause_reason_added") == 1


@pytest.mark.asyncio
async def test_data_gap_is_checked_and_lifted_in_any_status(world: _World) -> None:
    """`PAUSED` з іншою причиною: `DATA_GAP` знімається, бот лишається `PAUSED` з `MANUAL`."""
    await world.make_bot(status="PAUSED", pause_reasons=["MANUAL", "DATA_GAP"])
    await world.store(_candles(WINDOW_START, T))
    data = world.data()
    await data.restore()
    assert (await data.check(T)).whole
    assert await world.status() == ("PAUSED", ["MANUAL"])


@pytest.mark.asyncio
async def test_an_open_gap_row_in_the_window_blocks_until_the_interval_is_rescanned(world: _World) -> None:
    """Свічки на місці, але рядок `data_gaps` відкритий: `has_open_gap` блокує, повторний скан інтервалу закриває."""
    await world.store(_candles(WINDOW_START, T))
    row = (T - 30 * HOUR_MS, T - 29 * HOUR_MS)
    await world.sql(
        insert(DataGap).values(
            source="candles",
            exchange="bybit",
            symbol=SYMBOL,
            timeframe="1h",
            from_ms=row[0],
            to_ms=row[1],
            detected_at_ms=T - 10 * HOUR_MS,
        )
    )
    data = world.data()
    await data.restore()

    check = await data.check(T)

    assert [(gap.kind, gap.ranges[0].from_ms) for gap in check.gaps] == [(GapKind.OPEN_GAP, row[0])]
    async with world.engine.connect() as conn:
        still = await conn.scalar(
            select(func.count()).select_from(DataGap).where(DataGap.symbol == SYMBOL, DataGap.resolved_at_ms.is_(None))
        )
    assert still == 0
    assert await world.status() == ("RUNNING", [])


@pytest.mark.asyncio
async def test_a_skipped_candle_means_the_row_is_stale_and_no_inference(world: _World) -> None:
    """Потік пропустив `t-2`, а `t-1` прийшла: рядок для `T` без дірки не рахується (b2 §5 крок 6)."""
    await world.store(_candles(WINDOW_START - 2 * HOUR_MS, T - 2 * HOUR_MS))
    world.clock.set_now(T - 2 * HOUR_MS)
    data = world.data()
    await data.restore()
    # Біржа ще не віддає `t-2` (наприклад, затримка): дірку докачати не вдається.
    check = await _close(world, data, T - HOUR_MS)
    assert check.row is None
    assert any(gap.kind is GapKind.CANDLES for gap in check.gaps)
    assert await world.status() == ("PAUSED", ["DATA_GAP"])


@pytest.mark.asyncio
async def test_a_failed_backfill_leaves_the_gap_for_the_next_candle(world: _World) -> None:
    hole = T - 40 * HOUR_MS
    await world.store(_candles(WINDOW_START, T, skip=(hole,)))
    world.fake.add_candles(_candles(WINDOW_START, T))
    data = world.data()
    await data.restore()
    world.fake.fail_next("fetch_candles", Fault.unavailable())
    with capture_logs() as logs:
        assert (await data.check(T)).row is None
    assert any(entry["event"] == "bot_candle_backfill_failed" for entry in logs)
    assert await world.status() == ("PAUSED", ["DATA_GAP"])
    await data.check(T)
    assert await world.status() == ("RUNNING", [])


async def _derivatives(world: _World, *, skip_premium: int | None = None) -> None:
    hours = range(T - 48 * HOUR_MS, T - HOUR_MS, HOUR_MS)
    common = {"exchange": "bybit", "symbol": SYMBOL, "interval": "1h"}
    await world.sql(
        insert(OpenInterest).values(
            [{**common, "ts_ms": ts, "open_interest": Decimal(100 + ts // HOUR_MS % 9)} for ts in hours]
        )
    )
    await world.sql(
        insert(PremiumIndex).values(
            [
                {
                    **common,
                    "ts_ms": ts,
                    "open": Decimal("0.0001"),
                    "high": Decimal("0.0002"),
                    "low": Decimal("0"),
                    "close": Decimal("0.0001"),
                }
                for ts in hours
                if ts != skip_premium
            ]
        )
    )
    await world.sql(
        insert(LongShortRatio).values(
            [{**common, "ts_ms": ts, "buy_ratio": Decimal("0.55"), "sell_ratio": Decimal("0.45")} for ts in hours]
        )
    )
    await world.sql(
        insert(StoredFunding).values(
            [{"exchange": "bybit", "symbol": SYMBOL, "funding_time_ms": T - 8 * HOUR_MS, "rate": Decimal("0.0001")}]
        )
    )


@pytest.mark.asyncio
async def test_derivative_hours_come_from_the_db_and_a_missing_hour_is_a_gap(world: _World) -> None:
    last_hour = derivative_window(SOURCE_PREMIUM, T)[0]
    await world.store(_candles(WINDOW_START, T))
    await _derivatives(world, skip_premium=last_hour)
    data = world.data(sources=DERIVATIVES)
    await data.restore()

    check = await data.check(T)

    assert [(gap.kind, gap.source) for gap in check.gaps] == [(GapKind.DERIVATIVE, SOURCE_PREMIUM)]
    assert await world.status() == ("PAUSED", ["DATA_GAP"])
    # Колектор дописав годину — наступна перевірка знімає причину й дає рядок з усіма колонками моделі.
    await world.sql(
        insert(PremiumIndex).values(
            exchange="bybit",
            symbol=SYMBOL,
            interval="1h",
            ts_ms=last_hour,
            open=Decimal("0.0001"),
            high=Decimal("0.0002"),
            low=Decimal("0"),
            close=Decimal("0.0001"),
        )
    )
    again = await data.check(T)
    assert again.whole
    assert again.row is not None
    assert again.row.columns == feature_columns(DERIVATIVES)
    assert await world.status() == ("RUNNING", [])


@pytest.mark.asyncio
async def test_an_open_liquidation_gap_in_its_window_blocks_the_row(world: _World) -> None:
    await world.store(_candles(WINDOW_START, T))
    start, end = derivative_window(SOURCE_LIQUIDATIONS, T)
    common = {
        "exchange": "bybit",
        "symbol": SYMBOL,
        "interval": "1h",
        "long_count": 0,
        "long_qty": 0,
        "short_count": 0,
        "short_qty": 0,
    }
    await world.sql(
        insert(LiquidationsHourly).values(
            [
                {**common, "ts_ms": ts, "long_notional": Decimal(5), "short_notional": Decimal(7)}
                for ts in range(start, end, HOUR_MS)
            ]
        )
    )
    await world.sql(
        insert(DataGap).values(
            source=SOURCE_LIQUIDATIONS,
            exchange="bybit",
            symbol=SYMBOL,
            timeframe="1h",
            from_ms=start,
            to_ms=start + HOUR_MS,
            detected_at_ms=start,
        )
    )
    data = world.data(sources=frozenset({SOURCE_LIQUIDATIONS}))
    await data.restore()
    check = await data.check(T)
    assert [(gap.kind, gap.source) for gap in check.gaps] == [(GapKind.OPEN_GAP, SOURCE_LIQUIDATIONS)]
    assert await world.status() == ("PAUSED", ["DATA_GAP"])


# --- Testnet: лише пам'ять і testnet-хост (рішення 0044) ---


@pytest.mark.asyncio
async def test_testnet_restores_from_rest_and_never_touches_the_tables(world: _World) -> None:
    await world.make_bot("testnet")
    world.fake.add_candles(_candles(WINDOW_START, T))
    world.fake.add_funding_rates([FundingRate(symbol=SYMBOL, funding_time_ms=T - 4 * HOUR_MS, rate=Decimal("0.0001"))])
    data = world.data(ExchangeMode.TESTNET, sources=DERIVATIVES)
    source = data._store._source  # type: ignore[attr-defined]
    for ts in range(T - 48 * HOUR_MS, T - HOUR_MS, HOUR_MS):
        source.oi[ts] = Decimal(100 + ts // HOUR_MS % 9)
        source.premium[ts] = Decimal("0.0001")
        source.long_short[ts] = Decimal("0.55")

    assert await data.restore() == T - HOUR_MS
    check = await data.check(T)

    assert check.whole
    assert check.row is not None
    assert check.row.columns == feature_columns(DERIVATIVES)
    # Вікно — дві сторінки REST; години деривативів — лише `derivative_window` (не вся історія).
    assert len(world.fake.calls_to("fetch_candles")) == 2
    oi_start, oi_end = derivative_window(SOURCE_OPEN_INTEREST, T)
    assert (SOURCE_OPEN_INTEREST, oi_start, oi_end) in source.derivative_calls
    assert await world.stored_opens() == []

    # Нова свічка: у таблицю не пишеться, нова година дериватива — з REST testnet.
    await data.aclose()
    world.fake.add_candles([_candle(T)])
    world.clock.set_now(T + HOUR_MS)
    source.premium[T - HOUR_MS] = Decimal("0.0001")
    source.oi[T - HOUR_MS] = Decimal("101")
    source.long_short[T - HOUR_MS] = Decimal("0.5")
    next_check = await data.on_closed(_candle(T))
    await data.aclose()
    assert next_check.whole
    assert await world.stored_opens() == []
    async with world.engine.connect() as conn:
        gaps = await conn.scalar(select(func.count()).select_from(DataGap).where(DataGap.symbol == SYMBOL))
    assert gaps == 0


@pytest.mark.asyncio
async def test_testnet_hole_is_backfilled_into_the_buffer_not_the_table(world: _World) -> None:
    await world.make_bot("testnet")
    hole = T - 20 * HOUR_MS
    world.fake.add_candles(_candles(WINDOW_START, T, skip=(hole,)))
    data = world.data(ExchangeMode.TESTNET)
    await data.restore()

    assert (await data.check(T)).row is None
    assert await world.status() == ("PAUSED", ["DATA_GAP"])

    world.fake.add_candles([_candle(hole)])
    first = await data.check(T)
    # Докачано в буфер і знято причину; рядок — з наступної перевірки.
    assert first.row is None
    assert await world.status() == ("RUNNING", [])
    assert (await data.check(T)).whole
    assert await world.stored_opens() == []


@pytest.mark.asyncio
async def test_the_candles_table_has_no_mode_column(engine: AsyncEngine) -> None:
    """Передумова рішення 0044: ключ свічки не знає режиму, тож Testnet-ціни лягли б на mainnet."""
    async with engine.connect() as conn:
        columns = (
            (
                await conn.execute(
                    text("SELECT column_name FROM information_schema.columns WHERE table_name = 'candles'")
                )
            )
            .scalars()
            .all()
        )
    assert "mode" not in columns
    assert FEATURE_LOOKBACK_BARS * HOUR_MS == FEATURE_LOOKBACK_MS


@pytest.mark.asyncio
async def test_a_ws_confirm_ahead_of_the_local_clock_is_accepted(world: _World) -> None:
    """`confirm` приходить за часом біржі; локальний годинник може відставати до 1 с — цикл не падає."""
    await world.store(_candles(WINDOW_START - HOUR_MS, T - HOUR_MS))
    world.clock.set_now(T - HOUR_MS)
    data = world.data()
    await data.restore()
    world.clock.set_now(T - 700)
    check = await data.on_closed(_candle(T - HOUR_MS))
    await data.aclose()
    assert check.whole
    assert T - HOUR_MS in await world.stored_opens()
    with pytest.raises(ValueError, match="не закрита"):
        await data.on_closed(_candle(T))


@pytest.mark.asyncio
async def test_an_invalid_feature_row_is_a_data_gap_too(world: _World) -> None:
    """Дані на місці, але рядок фіч невалідний (ціна не рухалась усе вікно, ATR = 0): входу немає, `DATA_GAP`."""
    price = Decimal(1000)
    flat = [
        candle.model_copy(update={"open": price, "high": price, "low": price, "close": price})
        for candle in _candles(WINDOW_START, T)
    ]
    await world.store(flat)
    data = world.data()
    await data.restore()
    check = await data.check(T)
    assert [gap.kind for gap in check.gaps] == [GapKind.ROW]
    assert check.row is None
    assert await world.status() == ("PAUSED", ["DATA_GAP"])


# --- ряд первинного правила: parity з дослідженням (b2 §5 крок 7; передача T2.7) ---


def _wave_candles(start_ms: int, end_ms: int) -> list[Candle]:
    """Ряд із хвилею (перетини EMA 20/50 і пробої каналу 24 трапляються) і шумом; ціни — з кроком 0.1."""
    rng = random.Random(7)  # noqa: S311 — детермінований тестовий ряд
    candles: list[Candle] = []
    for ts in range(start_ms, end_ms, HOUR_MS):
        n = ts // HOUR_MS
        mid = 60000 + 2500 * math.sin(2 * math.pi * n / 160) + rng.uniform(-150, 150)
        open_ = Decimal(str(round(mid + rng.uniform(-60, 60), 1)))
        close = Decimal(str(round(mid + rng.uniform(-60, 60), 1)))
        high = max(open_, close) + Decimal(str(round(rng.uniform(5, 120), 1)))
        low = min(open_, close) - Decimal(str(round(rng.uniform(5, 120), 1)))
        candles.append(
            Candle(
                symbol=SYMBOL,
                timeframe=Timeframe.H1,
                open_time_ms=ts,
                open=open_,
                high=high,
                low=low,
                close=close,
                volume=Decimal("10"),
            )
        )
    return candles


@pytest.mark.asyncio
async def test_entry_series_matches_research_history_for_rule_and_atr(world: _World) -> None:
    """Буфер тримає рівно `FEATURE_LOOKBACK_BARS` свічок, а попередня EMA правила читає на одну більше: ряд циклу
    додає свічку, що випала з вікна, і копію свічки входу. Напрямок правила й ATR(t-1) — ті самі, що на повній
    історії дослідження (свічки з Decimal)."""
    await world.make_bot("testnet")
    steps = 160
    history = _wave_candles(WINDOW_START - 400 * HOUR_MS, T + (steps + 1) * HOUR_MS)
    world.fake.add_candles(history)
    research = [
        SimCandle(open_time_ms=c.open_time_ms, open=c.open, high=c.high, low=c.low, close=c.close) for c in history
    ]
    index_of = {bar.open_time_ms: index for index, bar in enumerate(research)}
    data = world.data(ExchangeMode.TESTNET)
    world.clock.set_now(T)
    assert await data.restore() == T - HOUR_MS
    sides = {EMA_CROSS.name: 0, BREAKOUT.name: 0}
    for step in range(steps):
        open_ms = T + step * HOUR_MS
        world.clock.set_now(open_ms + HOUR_MS)
        check = await data.on_closed(history[index_of[open_ms]])
        decision = check.decision_ms
        index = index_of[decision]
        entry_open = research[index].open
        series = data.entry_series(decision, entry_open)
        assert len(series) == FEATURE_LOOKBACK_BARS + 2
        assert list(series[:-1]) == research[index - FEATURE_LOOKBACK_BARS - 1 : index]
        assert series[-1].open_time_ms == decision
        assert series[-1].open == series[-1].close == entry_open
        for spec in (EMA_CROSS, BREAKOUT):
            live = primary_side(spec, series, len(series) - 1)
            assert live == primary_side(spec, research, index), (spec.name, decision)
            sides[spec.name] += live is not None
        assert atr_before_entry(series, len(series) - 1) == atr_before_entry(research, index)
    await data.aclose()
    # Тест має сенс, лише якщо правила справді спрацьовували.
    assert sides[EMA_CROSS.name] >= 1
    assert sides[BREAKOUT.name] >= 1


@pytest.mark.asyncio
async def test_entry_series_without_the_evicted_bar_is_shorter_not_padded(world: _World) -> None:
    """Свічки, що випала з вікна, немає (дірка на її місці) — ряд коротший, і правило бачить «немає історії», а не
    підставлену ціну."""
    await world.make_bot("testnet")
    world.fake.add_candles(_candles(WINDOW_START, T))
    data = world.data(ExchangeMode.TESTNET)
    await data.restore()
    data.buffer._candles.pop(WINDOW_START)  # type: ignore[attr-defined]
    world.fake.add_candles([_candle(T)])
    world.clock.set_now(T + HOUR_MS)
    await data.on_closed(_candle(T))
    series = data.entry_series(T + HOUR_MS, Decimal("1000"))
    assert series[0].open_time_ms > T + HOUR_MS - (FEATURE_LOOKBACK_BARS + 1) * HOUR_MS
    with pytest.raises(ValueError, match="Decimal"):
        data.entry_series(T + HOUR_MS, 1000.0)  # type: ignore[arg-type]
    await data.aclose()
