"""Задача `backfill_order_flow` (T2.26, рішення 0060): доба цілком або ніяк, повтор без дублів, прогалини."""

from __future__ import annotations

import gzip
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import delete, func, insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from app.data.models import Candle, DataGap, OrderFlowHourly
from app.data.order_flow import (
    ARCHIVE_RETRY_BASE_MS,
    JOB_KIND_ORDER_FLOW,
    ORDER_FLOW_JOB_PRIORITY,
    OrderFlowBackfillIncomplete,
    enqueue_order_flow_job,
    order_flow_job_params,
    run_order_flow_job,
)
from app.exchange.errors import ExchangeUnavailable
from app.exchange.models import Instrument as StoredInstrument
from app.exchange.trade_archive import ArchiveDayMissing
from app.jobs.models import Job
from app.ml.features import OrderFlowGapsStale, load_order_flow
from tests.db.dbutil import make_engine, owner_begin
from tests.exchange.factories import FAKE_NOW_MS, OTHER_SYMBOL, SYMBOL

HOUR = 3_600_000
DAY = 86_400_000
D1 = FAKE_NOW_MS - 3 * DAY
D2 = FAKE_NOW_MS - 2 * DAY
D3 = FAKE_NOW_MS - DAY
RAW = {SYMBOL: "BTCUSDT", OTHER_SYMBOL: "ETHUSDT"}
HEADER = "timestamp,symbol,side,size,price,tickDirection,trdMatchID,grossValue,homeNotional,foreignNotional,RPI"
Trade = tuple[int, str, str, str]  # година доби, сторона, size, price

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


def _sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


def _file(symbol: str, day: int, trades: Sequence[Trade], *, rpi_hours: Sequence[int] = ()) -> bytes:
    lines = [HEADER]
    for index, (hour, side, size, price) in enumerate(trades):
        stamp = f"{(day + hour * HOUR) // 1000 + index % 3000}.{index % 10000:04d}"
        flag = "1" if hour in rpi_hours else "0"
        lines.append(f"{stamp},{RAW[symbol]},{side},{size},{price},PlusTick,id{index},1,{size},1,{flag}")
    return gzip.compress(("\n".join(lines) + "\n").encode("ascii"))


def _volumes(trades: Sequence[Trade]) -> dict[int, Decimal]:
    volumes = {hour: Decimal(0) for hour in range(24)}
    for hour, _side, size, _price in trades:
        volumes[hour] += Decimal(size)
    return volumes


TRADES: list[Trade] = [
    (0, "Buy", "0.5", "100"),
    (0, "Sell", "1.5", "101"),
    (5, "Buy", "2", "99"),
    (23, "Sell", "3", "98"),
]


class Interrupted(Exception):
    """Процес зупинено посеред доби (не помилка біржі): задача падає, доба не записується."""


class Archive:
    """Архів без мережі: файл доби, виняток замість файлу або обрив посеред тіла."""

    def __init__(self) -> None:
        self.files: dict[tuple[str, int], bytes] = {}
        self.errors: dict[tuple[str, int], list[BaseException]] = {}
        self.cut: dict[tuple[str, int], BaseException] = {}
        self.calls: list[tuple[str, int]] = []

    def put(self, symbol: str, day: int, trades: Sequence[Trade], **kwargs: Any) -> None:
        self.files[(symbol, day)] = _file(symbol, day, trades, **kwargs)

    @asynccontextmanager
    async def open_trade_archive_day(self, *, symbol: str, day_ms: int) -> AsyncIterator[AsyncIterator[bytes]]:
        key = (symbol, day_ms)
        self.calls.append(key)
        queued = self.errors.get(key)
        if queued:
            raise queued.pop(0)
        if key not in self.files:
            raise ArchiveDayMissing(f"{symbol}/{day_ms}")
        data = self.files[key]
        cut = self.cut.get(key)

        async def chunks() -> AsyncIterator[bytes]:
            for start in range(0, len(data), 64):
                if cut is not None and start >= len(data) // 2:
                    raise cut
                yield data[start : start + 64]

        yield chunks()


async def _candles(conn: AsyncConnection, symbol: str, day: int, volumes: Mapping[int, Decimal]) -> None:
    price = Decimal(100)
    await conn.execute(
        insert(Candle),
        [
            {
                "exchange": "bybit",
                "symbol": symbol,
                "timeframe": "1h",
                "open_time_ms": day + hour * HOUR,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": volume,
                "is_closed": True,
            }
            for hour, volume in volumes.items()
        ],
    )


def _params(
    symbols: Sequence[str] = (SYMBOL,), start: int = D1, end: int | None = D2, parallel: int = 1
) -> dict[str, Any]:
    return order_flow_job_params(symbols, start, end, parallel_days=parallel)


async def _rows(conn: AsyncConnection, symbol: str = SYMBOL) -> list[OrderFlowHourly]:
    found = await conn.execute(
        select(OrderFlowHourly).where(OrderFlowHourly.symbol == symbol).order_by(OrderFlowHourly.open_time_ms)
    )
    return [OrderFlowHourly(**dict(row._mapping)) for row in found.all()]


async def _open_gaps(conn: AsyncConnection, symbol: str = SYMBOL) -> list[tuple[int, int]]:
    rows = await conn.execute(
        select(DataGap.from_ms, DataGap.to_ms)
        .where(DataGap.source == "order_flow", DataGap.symbol == symbol, DataGap.resolved_at_ms.is_(None))
        .order_by(DataGap.from_ms)
    )
    return [(start, end) for start, end in rows.all()]


@pytest_asyncio.fixture
async def real(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    """Справжній пул з'єднань (паралельні доби); таблиці потоку ордерів, свічок і прогалин чистяться до й після."""
    engine = make_engine(migrated_db)

    async def wipe() -> None:
        async with owner_begin(engine) as connection:
            for table in (OrderFlowHourly, Candle, DataGap):
                await connection.execute(delete(table))

    await wipe()
    try:
        yield engine
    finally:
        await wipe()
        await engine.dispose()


async def _no_sleep(ms: int) -> None:
    del ms


async def test_day_is_stored_hour_by_hour_with_zero_hours_and_no_gap(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.put(SYMBOL, D1, TRADES)
    await _candles(conn, SYMBOL, D1, _volumes(TRADES))

    stats = await run_order_flow_job(_sessions(conn), archive, _params())

    rows = await _rows(conn)
    assert [row.open_time_ms for row in rows] == [D1 + hour * HOUR for hour in range(24)]
    first = rows[0]
    assert (first.n_trades, first.rpi_n_trades, first.source) == (2, 0, "archive")
    assert (first.buy_qty, first.sell_qty) == (Decimal("0.5"), Decimal("1.5"))
    assert (first.buy_notional, first.sell_notional, first.max_trade_notional) == (
        Decimal("50.0"),
        Decimal("151.5"),
        Decimal("151.5"),
    )
    quiet = rows[1]
    assert (quiet.n_trades, quiet.buy_qty, quiet.sell_qty, quiet.max_trade_notional) == (
        0,
        Decimal(0),
        Decimal(0),
        Decimal(0),
    )
    assert await _open_gaps(conn) == []
    assert stats.as_dict() == {
        "hours_inserted": 24,
        "days_loaded": 1,
        "days_complete": 0,
        "failed_days": [],
        "gap_hours": {SYMBOL: {"missing_row": 0, "candle_missing": 0, "volume_mismatch": 0, "rpi_trades": 0}},
        "pending_days": [],
        "pending_hours": {SYMBOL: 0},
    }


async def test_repeat_adds_no_rows_and_downloads_nothing(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.put(SYMBOL, D1, TRADES)
    await _candles(conn, SYMBOL, D1, _volumes(TRADES))
    sessions = _sessions(conn)
    await run_order_flow_job(sessions, archive, _params())
    before = await _rows(conn)
    archive.put(SYMBOL, D1, [(0, "Buy", "9", "9")])  # інший файл тієї самої доби вже не читається

    again = await run_order_flow_job(sessions, archive, _params())

    assert archive.calls == [(SYMBOL, D1)]
    assert (again.hours_inserted, again.days_loaded, again.days_complete) == (0, 0, 1)
    after = await _rows(conn)
    assert [(row.open_time_ms, row.buy_qty, row.sell_qty) for row in after] == [
        (row.open_time_ms, row.buy_qty, row.sell_qty) for row in before
    ]


async def test_interrupted_day_leaves_nothing_and_the_rerun_loads_only_that_day(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.put(SYMBOL, D1, TRADES)
    archive.put(SYMBOL, D2, TRADES)
    archive.cut[(SYMBOL, D2)] = Interrupted("SIGKILL посеред доби")
    sessions = _sessions(conn)

    with pytest.raises(Interrupted):
        await run_order_flow_job(sessions, archive, _params(end=D3))

    assert {row.open_time_ms // DAY * DAY for row in await _rows(conn)} == {D1}
    assert len(await _rows(conn)) == 24
    del archive.cut[(SYMBOL, D2)]
    archive.calls.clear()

    stats = await run_order_flow_job(sessions, archive, _params(end=D3))

    # Завантажено лише перервану добу. Свічок у тесті немає, тож години — прогалини `candle_missing`.
    assert archive.calls == [(SYMBOL, D2)]
    assert stats.gap_hours[SYMBOL]["candle_missing"] == 48
    assert len(await _rows(conn)) == 48


async def test_volume_mismatch_missing_candle_and_rpi_hours_are_order_flow_gaps(owner_conn: AsyncConnection) -> None:
    conn = owner_conn  # власник: свічку посеред сценарію видаляє людина, `ctb_app` не має `DELETE`
    archive = Archive()
    archive.put(SYMBOL, D1, TRADES, rpi_hours=(23,))
    volumes = _volumes(TRADES)
    volumes[0] = Decimal("2.0001")  # архів дає 2.0
    del volumes[5]  # свічки години 5 немає
    await _candles(conn, SYMBOL, D1, volumes)
    sessions = _sessions(conn)

    stats = await run_order_flow_job(sessions, archive, _params())

    assert stats.gap_hours[SYMBOL] == {"missing_row": 0, "candle_missing": 1, "volume_mismatch": 1, "rpi_trades": 1}
    assert await _open_gaps(conn) == [(D1, D1 + HOUR), (D1 + 5 * HOUR, D1 + 6 * HOUR), (D1 + 23 * HOUR, D2)]
    assert len(await _rows(conn)) == 24  # рядки записано: розбіжність розбирає людина

    # Свічку докачано й виправлено: наступний прохід закриває прогалини без нового завантаження.
    await conn.execute(delete(Candle).where(Candle.open_time_ms == D1))
    await _candles(conn, SYMBOL, D1, {0: Decimal("2.0"), 5: Decimal("2")})
    archive.calls.clear()
    again = await run_order_flow_job(sessions, archive, _params())
    assert archive.calls == []
    assert again.gap_hours[SYMBOL]["rpi_trades"] == 1
    assert await _open_gaps(conn) == [(D1 + 23 * HOUR, D2)]


async def test_the_loader_accepts_what_the_gap_check_wrote_and_refuses_after_a_candle_changed(
    conn: AsyncConnection,
) -> None:
    """`load_order_flow` і звірка задачі порівнюють обсяг однаково: після звірки відмови немає, до неї — є (T2.28)."""
    archive = Archive()
    archive.put(SYMBOL, D1, TRADES)
    volumes = _volumes(TRADES)
    volumes[0] = Decimal("2.0001")  # архів дає 2.0
    await _candles(conn, SYMBOL, D1, volumes)
    sessions = _sessions(conn)

    async def load() -> tuple[int, int]:
        async with sessions() as session:
            bars, gaps = await load_order_flow(session, exchange="bybit", symbol=SYMBOL, start_ms=D1, end_ms=D2)
        return len(bars), len(gaps)

    await run_order_flow_job(sessions, archive, _params())
    assert await load() == (24, 1)
    # Свічку змінено після звірки: `data_gaps` про розбіжність ще не знає.
    await conn.execute(update(Candle).where(Candle.open_time_ms == D1 + 5 * HOUR).values(volume=Decimal("2.5")))
    with pytest.raises(OrderFlowGapsStale):
        await load()
    await run_order_flow_job(sessions, archive, _params())
    assert await load() == (24, 2)


async def test_missing_day_is_a_gap_and_other_days_and_symbols_continue(real: AsyncEngine) -> None:
    archive = Archive()
    archive.put(SYMBOL, D2, TRADES)
    archive.put(OTHER_SYMBOL, D1, TRADES)
    archive.put(OTHER_SYMBOL, D2, TRADES)
    async with real.begin() as setup:
        for symbol in (SYMBOL, OTHER_SYMBOL):
            for day in (D1, D2):
                await _candles(setup, symbol, day, _volumes(TRADES))
    # Паралельні доби — окремі з'єднання пулу, як у воркері (savepoint-и одного з'єднання не паралеляться).
    sessions = async_sessionmaker(real, expire_on_commit=False)

    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(sessions, archive, _params((SYMBOL, OTHER_SYMBOL), end=D3, parallel=3))

    assert failed.value.failed_symbols == (SYMBOL,)
    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D1, "reason": "missing"}]
    assert failed.value.stats.gap_hours[SYMBOL]["missing_row"] == 24
    async with real.connect() as look:
        assert await _open_gaps(look) == [(D1, D2)]
        assert await _open_gaps(look, OTHER_SYMBOL) == []
        assert len(await _rows(look)) == 24
        assert len(await _rows(look, OTHER_SYMBOL)) == 48


async def test_network_error_is_retried_with_backoff_then_the_day_fails(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.put(SYMBOL, D1, TRADES)
    archive.put(SYMBOL, D2, TRADES)
    archive.errors[(SYMBOL, D1)] = [ExchangeUnavailable("503"), ExchangeUnavailable("reset")]
    archive.errors[(SYMBOL, D2)] = [ExchangeUnavailable("503"), ExchangeUnavailable("503")]
    archive.cut[(SYMBOL, D2)] = ExchangeUnavailable("обрив посеред тіла")  # третя спроба обривається вже в тілі
    slept: list[int] = []

    async def sleep(ms: int) -> None:
        slept.append(ms)

    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(_sessions(conn), archive, _params(end=D3), sleep=sleep)

    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D2, "reason": "unavailable"}]
    assert slept == [ARCHIVE_RETRY_BASE_MS, 2 * ARCHIVE_RETRY_BASE_MS] * 2
    assert archive.calls == [(SYMBOL, D1)] * 3 + [(SYMBOL, D2)] * 3
    assert {row.open_time_ms // DAY * DAY for row in await _rows(conn)} == {D1}


async def test_corrupt_day_is_not_retried_and_is_a_gap(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.files[(SYMBOL, D1)] = gzip.compress(b"timestamp,symbol,side,size,price\n1,BTCUSDT,Buy,1,1\n")

    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(_sessions(conn), archive, _params(), sleep=_no_sleep)

    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D1, "reason": "corrupt"}]
    assert archive.calls == [(SYMBOL, D1)]
    assert await _rows(conn) == []
    assert await _open_gaps(conn) == [(D1, D2)]


async def test_hours_before_listing_are_neither_rows_nor_gaps(conn: AsyncConnection) -> None:
    launch = D1 + 5 * HOUR
    await conn.execute(
        insert(StoredInstrument).values(
            exchange="bybit",
            mode="demo",
            symbol=SYMBOL,
            tick_size=Decimal("0.1"),
            qty_step=Decimal("0.001"),
            min_qty=Decimal("0.001"),
            min_notional=Decimal("5"),
            max_leverage=Decimal("100"),
            launch_time_ms=launch,
            status="Trading",
            updated_at_ms=FAKE_NOW_MS,
        )
    )
    trades: list[Trade] = [(5, "Buy", "1", "10"), (6, "Sell", "2", "10")]
    archive = Archive()
    archive.put(SYMBOL, D1, trades)
    await _candles(conn, SYMBOL, D1, {hour: v for hour, v in _volumes(trades).items() if hour >= 5})
    sessions = _sessions(conn)

    await run_order_flow_job(sessions, archive, _params())
    assert [row.open_time_ms for row in await _rows(conn)] == [D1 + hour * HOUR for hour in range(5, 24)]
    assert await _open_gaps(conn) == []

    # Доба з 19 годинами повна: повтор її не качає.
    archive.calls.clear()
    again = await run_order_flow_job(sessions, archive, _params())
    assert (archive.calls, again.days_complete) == ([], 1)


async def test_default_end_is_the_start_of_today_so_the_last_day_is_yesterday(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.put(SYMBOL, D3, TRADES)
    await _candles(conn, SYMBOL, D3, _volumes(TRADES))

    await run_order_flow_job(_sessions(conn), archive, _params(start=D3, end=None))

    assert archive.calls == [(SYMBOL, D3)]
    assert (await _rows(conn))[-1].open_time_ms == FAKE_NOW_MS - HOUR


async def test_parallel_days_store_every_day_once(real: AsyncEngine) -> None:
    archive = Archive()
    days = [FAKE_NOW_MS - offset * DAY for offset in range(7, 0, -1)]
    async with real.begin() as setup:
        for day in days:
            archive.put(SYMBOL, day, TRADES)
            await _candles(setup, SYMBOL, day, _volumes(TRADES))
    seen: list[tuple[int, int]] = []

    async def progress(done: int, total: int) -> None:
        seen.append((done, total))

    stats = await run_order_flow_job(
        async_sessionmaker(real, expire_on_commit=False),
        archive,
        _params(start=days[0], end=FAKE_NOW_MS, parallel=4),
        on_progress=progress,
    )

    assert sorted(archive.calls) == [(SYMBOL, day) for day in days]
    assert (stats.days_loaded, stats.hours_inserted) == (7, 7 * 24)
    assert seen == [(done, 7) for done in range(1, 8)]
    async with real.connect() as look:
        assert await _open_gaps(look) == []
        assert len(await _rows(look)) == 7 * 24


async def test_enqueue_returns_the_active_job_instead_of_a_second_one(conn: AsyncConnection) -> None:
    async with _sessions(conn)() as session, session.begin():
        first = await enqueue_order_flow_job(session, symbols=(SYMBOL,), start_ms=D1)
        second = await enqueue_order_flow_job(session, symbols=(OTHER_SYMBOL,), start_ms=D2, parallel_days=2)
    assert first == second
    job = (await conn.execute(select(Job.kind, Job.priority, Job.params).where(Job.id == first))).one()
    assert (job.kind, job.priority) == (JOB_KIND_ORDER_FLOW, ORDER_FLOW_JOB_PRIORITY)
    assert job.params == {"symbols": [SYMBOL], "start_ms": D1, "end_ms": None, "parallel_days": 4}
    count = (await conn.execute(select(func.count()).select_from(Job))).scalar_one()
    assert count == 1


def _flow_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "exchange": "bybit",
        "symbol": SYMBOL,
        "open_time_ms": D1,
        "n_trades": 1,
        "rpi_n_trades": 0,
        "buy_qty": Decimal(1),
        "sell_qty": Decimal(0),
        "buy_notional": Decimal(10),
        "sell_notional": Decimal(0),
        "max_trade_notional": Decimal(10),
        "source": "archive",
    }
    return {**row, **overrides}


async def test_duplicate_hour_is_rejected_by_the_database(conn: AsyncConnection) -> None:
    await conn.execute(insert(OrderFlowHourly).values(_flow_row()))
    with pytest.raises(IntegrityError):
        async with conn.begin_nested():
            await conn.execute(insert(OrderFlowHourly).values(_flow_row(buy_qty=Decimal(2))))


@pytest.mark.parametrize(
    "overrides",
    [
        {"open_time_ms": D1 + 1},
        {"source": "rest"},
        {"buy_qty": Decimal(-1)},
        {"rpi_n_trades": 2},
        {"n_trades": 0},
        {"symbol": "BTCUSDT"},
    ],
    ids=["off-hour", "source", "negative", "rpi-over-total", "empty-hour-with-volume", "symbol-format"],
)
async def test_check_constraints_reject_bad_rows(conn: AsyncConnection, overrides: dict[str, Any]) -> None:
    with pytest.raises(IntegrityError):
        async with conn.begin_nested():
            await conn.execute(insert(OrderFlowHourly).values(_flow_row(**overrides)))


async def test_data_gaps_accepts_order_flow_source(conn: AsyncConnection) -> None:
    await conn.execute(
        insert(DataGap).values(
            source="order_flow",
            exchange="bybit",
            symbol=SYMBOL,
            timeframe="1h",
            from_ms=D1,
            to_ms=D2,
            detected_at_ms=FAKE_NOW_MS,
        )
    )
    with pytest.raises(IntegrityError):
        async with conn.begin_nested():
            await conn.execute(
                insert(DataGap).values(
                    source="trades",
                    exchange="bybit",
                    symbol=SYMBOL,
                    timeframe="1h",
                    from_ms=D1,
                    to_ms=D2,
                    detected_at_ms=FAKE_NOW_MS,
                )
            )


# --- «Ще рано» (T6.18, b3-ui.md розділ 7): доба D до початку D+2 UTC ще може бути не опублікована. ---
# FAKE_NOW_MS — північ UTC, тож D3 (учора) ще «рано», а D2 — уже термін (D2 + 2 доби == зараз).


async def test_unpublished_yesterday_is_neither_a_gap_nor_a_failure(conn: AsyncConnection) -> None:
    stats = await run_order_flow_job(_sessions(conn), Archive(), _params(start=D3, end=None), sleep=_no_sleep)

    assert stats.failed_days == []
    assert stats.pending_days == [{"symbol": SYMBOL, "day_ms": D3, "reason": "not_published"}]
    assert stats.pending_hours[SYMBOL] == 24
    assert stats.gap_hours[SYMBOL]["missing_row"] == 0
    assert await _open_gaps(conn) == []
    assert stats.as_dict()["pending_days"] == stats.pending_days


async def test_missing_day_at_the_deadline_is_terminal(conn: AsyncConnection) -> None:
    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(_sessions(conn), Archive(), _params(start=D2, end=D3), sleep=_no_sleep)

    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D2, "reason": "missing"}]
    assert failed.value.stats.pending_days == []
    assert await _open_gaps(conn) == [(D2, D3)]


async def test_missing_candles_of_yesterday_wait_and_become_a_gap_after_the_deadline(
    conn: AsyncConnection, fake_clock: Any
) -> None:
    archive = Archive()
    archive.put(SYMBOL, D3, TRADES)  # свічок 1h за вчора ще немає
    sessions = _sessions(conn)

    stats = await run_order_flow_job(sessions, archive, _params(start=D3, end=FAKE_NOW_MS))
    assert stats.gap_hours[SYMBOL]["candle_missing"] == 0
    assert stats.pending_hours[SYMBOL] == 24
    assert await _open_gaps(conn) == []

    fake_clock.advance(DAY)  # тепер D3 + 2 доби == зараз: термін настав, свічок так і немає
    again = await run_order_flow_job(sessions, archive, _params(start=D3, end=FAKE_NOW_MS))
    assert again.gap_hours[SYMBOL]["candle_missing"] == 24
    assert again.pending_hours[SYMBOL] == 0
    assert await _open_gaps(conn) == [(D3, FAKE_NOW_MS)]


async def test_volume_mismatch_and_rpi_of_yesterday_are_gaps_at_once(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.put(SYMBOL, D3, TRADES, rpi_hours=(23,))
    volumes = _volumes(TRADES)
    volumes[0] = Decimal("2.0001")
    await _candles(conn, SYMBOL, D3, volumes)

    stats = await run_order_flow_job(_sessions(conn), archive, _params(start=D3, end=FAKE_NOW_MS))

    assert stats.gap_hours[SYMBOL]["volume_mismatch"] == 1
    assert stats.gap_hours[SYMBOL]["rpi_trades"] == 1
    assert stats.pending_hours[SYMBOL] == 0
    assert await _open_gaps(conn) == [(D3, D3 + HOUR), (D3 + 23 * HOUR, FAKE_NOW_MS)]


async def test_corrupt_file_of_yesterday_is_terminal(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.files[(SYMBOL, D3)] = gzip.compress(b"timestamp,symbol,side,size,price\n1,BTCUSDT,Buy,1,1\n")

    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(_sessions(conn), archive, _params(start=D3, end=None), sleep=_no_sleep)

    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D3, "reason": "corrupt"}]
    assert await _open_gaps(conn) == [(D3, FAKE_NOW_MS)]


async def test_order_flow_job_waits_behind_drift_check_in_the_queue() -> None:
    from app.jobs.drift import DRIFT_JOB_PRIORITY

    # Менше число воркер бере першим: задача потоку ордерів у черзі не випереджає `drift_check`.
    assert ORDER_FLOW_JOB_PRIORITY > DRIFT_JOB_PRIORITY


# --- Рев'ю T6.18: «ще рано» не закриває наявних прогалин і межа рахується на момент кожної доби. ---


async def _open_order_flow_gap(conn: AsyncConnection, start: int, end: int) -> None:
    await conn.execute(
        insert(DataGap).values(
            source="order_flow",
            exchange="bybit",
            symbol=SYMBOL,
            timeframe="1h",
            from_ms=start,
            to_ms=end,
            detected_at_ms=FAKE_NOW_MS - DAY,
        )
    )


async def test_unpublished_hours_do_not_resolve_an_already_open_gap(conn: AsyncConnection) -> None:
    await _open_order_flow_gap(conn, D3, FAKE_NOW_MS)  # відкрив попередній прохід (чи код до T6.18)

    stats = await run_order_flow_job(_sessions(conn), Archive(), _params(start=D3, end=None), sleep=_no_sleep)

    assert stats.pending_days == [{"symbol": SYMBOL, "day_ms": D3, "reason": "not_published"}]
    assert await _open_gaps(conn) == [(D3, FAKE_NOW_MS)]  # даних немає — прогалина лишається відкритою


async def test_gap_of_a_corrupt_day_survives_a_network_failure_on_the_next_pass(conn: AsyncConnection) -> None:
    archive = Archive()
    archive.files[(SYMBOL, D3)] = gzip.compress(b"timestamp,symbol,side,size,price\n1,BTCUSDT,Buy,1,1\n")
    sessions = _sessions(conn)
    with pytest.raises(OrderFlowBackfillIncomplete):
        await run_order_flow_job(sessions, archive, _params(start=D3, end=None), sleep=_no_sleep)
    assert await _open_gaps(conn) == [(D3, FAKE_NOW_MS)]

    archive.errors[(SYMBOL, D3)] = [ExchangeUnavailable("503")] * 3
    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(sessions, archive, _params(start=D3, end=None), sleep=_no_sleep)

    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D3, "reason": "unavailable"}]
    assert await _open_gaps(conn) == [(D3, FAKE_NOW_MS)]


class _ClockAdvancingArchive(Archive):
    """Архів, на якому довгий прохід перетинає північ: перед відповіддю за `trigger` годинник іде на добу вперед."""

    def __init__(self, clock: Any, trigger: tuple[str, int]) -> None:
        super().__init__()
        self.clock = clock
        self.trigger = trigger

    @asynccontextmanager
    async def open_trade_archive_day(self, *, symbol: str, day_ms: int) -> AsyncIterator[AsyncIterator[bytes]]:
        if (symbol, day_ms) == self.trigger:
            self.clock.advance(DAY)
        async with super().open_trade_archive_day(symbol=symbol, day_ms=day_ms) as chunks:
            yield chunks


async def test_deadline_passed_before_the_404_makes_the_day_missing(conn: AsyncConnection, fake_clock: Any) -> None:
    # Задача стартувала, поки D3 ще «рано», але 404 за D3 прийшов уже після початку доби D3 + 2.
    archive = _ClockAdvancingArchive(fake_clock, (SYMBOL, D3))

    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(_sessions(conn), archive, _params(start=D3, end=FAKE_NOW_MS), sleep=_no_sleep)

    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D3, "reason": "missing"}]
    assert failed.value.stats.pending_days == []
    assert await _open_gaps(conn) == [(D3, FAKE_NOW_MS)]


async def test_day_that_waited_becomes_missing_when_the_deadline_passes_before_the_gap_sync(
    conn: AsyncConnection, fake_clock: Any
) -> None:
    # 404 за SYMBOL D3 — ще «рано»; поки качався OTHER_SYMBOL, термін настав: доба вже не чекає, а відсутня.
    archive = _ClockAdvancingArchive(fake_clock, (OTHER_SYMBOL, D3))
    archive.put(OTHER_SYMBOL, D3, TRADES)
    await _candles(conn, OTHER_SYMBOL, D3, _volumes(TRADES))

    with pytest.raises(OrderFlowBackfillIncomplete) as failed:
        await run_order_flow_job(
            _sessions(conn), archive, _params((SYMBOL, OTHER_SYMBOL), start=D3, end=FAKE_NOW_MS), sleep=_no_sleep
        )

    assert failed.value.stats.failed_days == [{"symbol": SYMBOL, "day_ms": D3, "reason": "missing"}]
    assert failed.value.stats.pending_days == []
    assert failed.value.stats.pending_hours == {SYMBOL: 0, OTHER_SYMBOL: 0}
    assert await _open_gaps(conn) == [(D3, FAKE_NOW_MS)]
    assert await _open_gaps(conn, OTHER_SYMBOL) == []
