"""Кеш інструментів: знімок, пауза, добове оновлення, відхилення фільтром (T1.7)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection, Mapping, Sequence
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import delete, func, insert, select, text, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from sqlalchemy.sql.dml import Update
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.errors import ExchangeTimeout
from app.exchange.instruments import _LOCK_NAMESPACE as INSTRUMENT_LOCK_NAMESPACE
from app.exchange.instruments import (
    ABSENT_STATUS,
    INSTRUMENT_MAX_AGE_MS,
    EmptyInstrumentSnapshot,
    InstrumentCache,
    InstrumentEntryBlock,
    InstrumentSource,
    InstrumentSyncResult,
    entry_block,
)
from app.exchange.models import ExchangeAccount
from app.exchange.models import Instrument as StoredInstrument
from app.exchange.types import Instrument
from app.trading.instrument_status import INSTRUMENT_NOT_TRADING, InstrumentPauseConflict
from app.trading.models import EXCHANGE_CODE_KEY, Bot, OrderEvent
from tests.db.dbutil import make_engine, owner_begin
from tests.db.factories import make_account, make_bot, make_order
from tests.exchange.factories import LAUNCH_MS, SYMBOL

pytestmark = pytest.mark.integration


def _sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


def _rules(
    *, status: str = "Trading", tick: str = "0.1", symbol: str = SYMBOL, funding: int | None = 480
) -> Instrument:
    return Instrument(
        symbol=symbol,
        tick_size=Decimal(tick),
        qty_step=Decimal("0.001"),
        min_qty=Decimal("0.001"),
        min_notional=Decimal("5"),
        max_qty=Decimal("100"),
        max_leverage=Decimal("100"),
        launch_time_ms=LAUNCH_MS,
        status=status,
        funding_interval_min=funding,
    )


class _Source:
    def __init__(self, batches: list[list[Instrument]]) -> None:
        self.batches = batches
        self.calls: list[tuple[str, ...] | None] = []

    async def fetch_instruments(self, *, symbols: Collection[str] | None = None) -> list[Instrument]:
        self.calls.append(None if symbols is None else tuple(symbols))
        batch = self.batches.pop(0)
        if symbols is None:
            return list(batch)
        wanted = set(symbols)
        return [item for item in batch if item.symbol in wanted]


class _Down:
    async def fetch_instruments(self, *, symbols: Collection[str] | None = None) -> list[Instrument]:
        raise ExchangeTimeout("down")


def _cache(conn: AsyncConnection, source: InstrumentSource, *, symbols: tuple[str, ...] = (SYMBOL,)) -> InstrumentCache:
    return InstrumentCache(_sessions(conn), source, exchange="bybit", mode="demo", symbols=symbols)


async def _stored(conn: AsyncConnection, symbol: str = SYMBOL) -> tuple[str, Decimal, int]:
    row = (
        await conn.execute(
            select(StoredInstrument.status, StoredInstrument.tick_size, StoredInstrument.launch_time_ms).where(
                StoredInstrument.symbol == symbol
            )
        )
    ).one()
    return row.status, row.tick_size, row.launch_time_ms


async def _bot_state(conn: AsyncConnection, bot_id: object) -> tuple[str, list[str], int]:
    row = (await conn.execute(select(Bot.status, Bot.pause_reasons, Bot.version).where(Bot.id == bot_id))).one()
    return row.status, list(row.pause_reasons), row.version


@pytest.mark.asyncio
async def test_refresh_upserts_rules_and_a_second_snapshot_overwrites_them(conn: AsyncConnection) -> None:
    source = _Source([[_rules()], [_rules(tick="0.5")]])
    cache = _cache(conn, source)

    first = await cache.refresh(reason="startup")
    assert first.upserted == 1
    assert await _stored(conn) == ("Trading", Decimal("0.1"), LAUNCH_MS)

    second = await cache.refresh(reason="startup")
    assert second.upserted == 1
    assert await _stored(conn) == ("Trading", Decimal("0.5"), LAUNCH_MS)
    assert (await conn.execute(select(func.count()).select_from(StoredInstrument))).scalar_one() == 1


@pytest.mark.asyncio
async def test_not_trading_pauses_a_running_bot_and_trading_again_resumes_only_that_reason(
    conn: AsyncConnection,
) -> None:
    account = await make_account(conn)
    running = await make_bot(conn, account, status="RUNNING")
    manual = await make_bot(conn, account, symbol="ETH/USDT:USDT", status="PAUSED", pause_reasons=["MANUAL"])
    stopped = await make_bot(conn, account, symbol="SOL/USDT:USDT", status="EMERGENCY_STOP")
    source = _Source(
        [
            [
                _rules(status="PreLaunch"),
                _rules(symbol="ETH/USDT:USDT", status="PreLaunch"),
                _rules(symbol="SOL/USDT:USDT", status="Closed"),
            ],
            [
                _rules(),
                _rules(symbol="ETH/USDT:USDT"),
                _rules(symbol="SOL/USDT:USDT"),
            ],
        ]
    )
    cache = _cache(conn, source, symbols=(SYMBOL, "ETH/USDT:USDT", "SOL/USDT:USDT"))

    await cache.refresh(reason="startup")
    assert await _bot_state(conn, running) == ("PAUSED", [INSTRUMENT_NOT_TRADING], 2)
    assert await _bot_state(conn, manual) == ("PAUSED", ["MANUAL", INSTRUMENT_NOT_TRADING], 2)
    assert await _bot_state(conn, stopped) == ("EMERGENCY_STOP", [INSTRUMENT_NOT_TRADING], 2)

    await cache.refresh(reason="startup")
    assert await _bot_state(conn, running) == ("RUNNING", [], 3)
    assert await _bot_state(conn, manual) == ("PAUSED", ["MANUAL"], 3)
    assert await _bot_state(conn, stopped) == ("EMERGENCY_STOP", [], 3)


@pytest.mark.asyncio
async def test_account_filter_leaves_bots_of_other_accounts_untouched(conn: AsyncConnection) -> None:
    """Торговий процес зводить паузи лише ботам акаунтів свого `HOST_ID` (T5.1, b2 §4): бот чужого акаунта з
    єдиною причиною інструмента не повертається в `RUNNING` і не отримує нову паузу."""
    own = await make_account(conn)
    foreign = await make_account(conn, host_id="zz")
    mine = await make_bot(conn, own, status="RUNNING")
    other = await make_bot(conn, foreign, status="PAUSED", pause_reasons=[INSTRUMENT_NOT_TRADING])
    source = _Source([[_rules(status="PreLaunch")], [_rules()]])
    cache = InstrumentCache(
        _sessions(conn), source, exchange="bybit", mode="demo", symbols=(SYMBOL,), account_ids=(own,)
    )

    await cache.refresh(reason="startup")
    assert await _bot_state(conn, mine) == ("PAUSED", [INSTRUMENT_NOT_TRADING], 2)
    assert await _bot_state(conn, other) == ("PAUSED", [INSTRUMENT_NOT_TRADING], 1)

    await cache.refresh(reason="startup")
    assert await _bot_state(conn, mine) == ("RUNNING", [], 3)
    assert await _bot_state(conn, other) == ("PAUSED", [INSTRUMENT_NOT_TRADING], 1)

    nobody = InstrumentCache(
        _sessions(conn),
        _Source([[_rules(status="PreLaunch")]]),
        exchange="bybit",
        mode="demo",
        symbols=(SYMBOL,),
        account_ids=(),
    )
    await nobody.refresh(reason="startup")
    assert await _bot_state(conn, mine) == ("RUNNING", [], 3)


@pytest.mark.asyncio
async def test_a_symbol_missing_from_a_full_snapshot_becomes_absent_and_pauses(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    source = _Source([[_rules()], []])
    cache = _cache(conn, source)

    await cache.refresh(reason="startup")
    with pytest.raises(EmptyInstrumentSnapshot):
        await cache.refresh(reason="scheduled")
    assert (await _stored(conn))[0] == "Trading"
    assert (await _bot_state(conn, bot))[0] == "RUNNING"

    source.batches.append([_rules(symbol="ETH/USDT:USDT")])
    await cache.refresh(reason="scheduled")
    assert await _stored(conn) == (ABSENT_STATUS, Decimal("0.1"), LAUNCH_MS)
    assert (await _bot_state(conn, bot))[0] == "PAUSED"


@pytest.mark.asyncio
async def test_daily_refresh_waits_24h_and_a_failed_fetch_keeps_the_cache(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    source = _Source([[_rules()]])
    cache = _cache(conn, source)
    await cache.refresh(reason="startup")

    assert await cache.refresh_if_due() is None
    fake_clock.advance(INSTRUMENT_MAX_AGE_MS - 1)
    assert await cache.refresh_if_due() is None

    failed = _cache(conn, _Down())
    with pytest.raises(ExchangeTimeout):
        await failed.refresh(reason="startup")
    assert (await _stored(conn))[0] == "Trading"

    fake_clock.advance(1)
    source.batches.append([_rules(status="PreLaunch")])
    due = await cache.refresh_if_due()
    assert due is not None
    assert due.reason == "scheduled"
    assert (await _stored(conn))[0] == "PreLaunch"


async def _interval(conn: AsyncConnection, symbol: str = SYMBOL) -> int | None:
    return (
        await conn.execute(
            select(StoredInstrument.funding_interval_min).where(
                StoredInstrument.mode == "demo", StoredInstrument.symbol == symbol
            )
        )
    ).scalar_one()


def _interval_warnings(logs: Sequence[Mapping[str, Any]]) -> list[tuple[str, Any, Any]]:
    return [
        (log["symbol"], log["previous_min"], log["funding_interval_min"])
        for log in logs
        if log["event"] == "instrument_funding_interval" and log["log_level"] == "warning"
    ]


@pytest.mark.asyncio
async def test_funding_interval_follows_the_exchange_and_every_change_is_warned(conn: AsyncConnection) -> None:
    """T2.31: 480 → 240 → 480 → NULL → 480. Інтервал не ставить і не знімає паузи: блок живе лише в `entry_block`."""
    account = await make_account(conn)
    bot = await make_bot(conn, account, status="RUNNING")
    steps: list[int | None] = [480, 240, 480, None, 480, 480]
    cache = _cache(conn, _Source([[_rules(funding=step)] for step in steps]))
    seen: list[int | None] = []
    warned: list[list[tuple[str, Any, Any]]] = []
    for _step in steps:
        with capture_logs() as logs:
            result = await cache.refresh(reason="startup")
        assert result.pauses == ()
        seen.append(await _interval(conn))
        warned.append(_interval_warnings(logs))
    assert seen == steps
    assert warned == [
        [],
        [(SYMBOL, 480, 240)],
        [(SYMBOL, 240, 480)],
        [(SYMBOL, 480, None)],
        [],
        [],
    ]
    assert (await _bot_state(conn, bot))[:2] == ("RUNNING", [])


@pytest.mark.asyncio
async def test_untracked_symbols_do_not_flood_the_log(conn: AsyncConnection) -> None:
    source = _Source([[_rules(funding=240), _rules(symbol="DOGE/USDT:USDT", funding=60)]])
    with capture_logs() as logs:
        await _cache(conn, source).refresh(reason="startup")
    assert _interval_warnings(logs) == [(SYMBOL, None, 240)]
    assert await _interval(conn, "DOGE/USDT:USDT") == 60


@pytest.mark.asyncio
async def test_unknown_interval_does_not_ask_for_a_snapshot_every_tick(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    """Стійкий NULL — не «застаріло»: повторний знімок лише за віком, інакше повний знімок щотіку (30 с)."""
    source = _Source([[_rules(funding=None)]])
    cache = _cache(conn, source)
    await cache.refresh(reason="startup")
    for _tick in range(3):
        fake_clock.advance(30_000)
        assert await cache.refresh_if_due() is None
    assert len(source.calls) == 1


async def _entry_block(conn: AsyncConnection, now_ms_value: int) -> InstrumentEntryBlock | None:
    stmt = select(StoredInstrument.status, StoredInstrument.updated_at_ms, StoredInstrument.funding_interval_min).where(
        StoredInstrument.mode == "demo", StoredInstrument.symbol == SYMBOL
    )
    row = (await conn.execute(stmt)).one()
    return entry_block(
        status=row.status,
        updated_at_ms=row.updated_at_ms,
        funding_interval_min=row.funding_interval_min,
        rejected_at_ms=None,
        now_ms_value=now_ms_value,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("stale", [60, None], ids=["60", "field-missing-once"])
async def test_the_block_outlives_the_return_to_eight_hours_until_the_next_snapshot(
    conn: AsyncConnection, fake_clock: FakeClock, stale: int | None
) -> None:
    """Застарів сам кеш: біржа вже віддає 480, а блок тримається до знімка за віком (24 год) і зникає з ним."""
    source = _Source([[_rules(funding=stale)], [_rules(funding=480)]])
    cache = _cache(conn, source)
    await cache.refresh(reason="startup")
    started_ms = fake_clock.now_ms()
    for age_ms in (30_000, INSTRUMENT_MAX_AGE_MS - 1):
        fake_clock.set_now(started_ms + age_ms)
        assert await cache.refresh_if_due() is None
        assert await _interval(conn) == stale
        assert await _entry_block(conn, fake_clock.now_ms()) is InstrumentEntryBlock.FUNDING_INTERVAL
    assert len(source.calls) == 1
    fake_clock.set_now(started_ms + INSTRUMENT_MAX_AGE_MS)
    assert await cache.refresh_if_due() is not None
    assert len(source.calls) == 2
    assert await _interval(conn) == 480
    assert await _entry_block(conn, fake_clock.now_ms()) is None


@pytest.mark.asyncio
async def test_rows_reset_by_the_migration_are_refetched_and_keep_their_rules_until_then(
    conn: AsyncConnection,
) -> None:
    """Стан після міграції 0024: рядок і `tick_size` на місці, `updated_at_ms = 0`, інтервал невідомий."""
    source = _Source([[_rules()], [_rules()]])
    cache = _cache(conn, source)
    await cache.refresh(reason="startup")
    await conn.execute(update(StoredInstrument).values(updated_at_ms=0, funding_interval_min=None))
    assert await _stored(conn) == ("Trading", Decimal("0.1"), LAUNCH_MS)
    due = await cache.refresh_if_due()
    assert due is not None
    assert due.reason == "scheduled"
    assert await _interval(conn) == 480
    assert await cache.refresh_if_due() is None


@pytest.mark.asyncio
async def test_duplicate_symbols_that_disagree_only_on_the_interval_are_stored_as_unknown(
    conn: AsyncConnection,
) -> None:
    await _cache(conn, _Source([[_rules(), _rules(funding=240)]])).refresh(reason="startup")
    assert await _interval(conn) is None
    with pytest.raises(ValueError, match="суперечливі"):
        await _cache(conn, _Source([[_rules(), _rules(tick="0.5")]])).refresh(reason="startup")


async def _event(
    conn: AsyncConnection,
    account: uuid.UUID,
    *,
    ts_ms: int,
    code: str,
    state: str = "REJECTED",
    symbol: str = SYMBOL,
    mode: str = "demo",
) -> None:
    """Відправлений вихід, на який біржа відповіла `code`: відмовою або невизначеністю (код — у події)."""
    bot = await make_bot(conn, account, mode, status="STOPPED", symbol=symbol)
    values: dict[str, Any] = {"symbol": symbol, "reduce_only": True, "origin": "BOT", "state": state}
    if state == "REJECTED":
        values["reject_code"] = code
    order_id = await make_order(conn, account, mode, bot, **values)
    payload = {EXCHANGE_CODE_KEY: code} if state == "SUBMISSION_UNKNOWN" else None
    await conn.execute(
        insert(OrderEvent).values(
            order_id=order_id, from_state="SUBMITTING", to_state=state, source="REST", payload=payload, ts_ms=ts_ms
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "state", "refreshes"),
    [
        *[
            (code, "REJECTED", True)
            for code in ("10001", "110003", "110017", "110094", "110120", "110121", "30208", "30209")
        ],
        ("30228", "SUBMISSION_UNKNOWN", True),
        ("110007", "REJECTED", False),
        ("NOT_SENT", "REJECTED", False),
        ("99999", "SUBMISSION_UNKNOWN", False),
    ],
)
async def test_a_rule_rejection_asks_for_one_full_snapshot(
    conn: AsyncConnection, fake_clock: FakeClock, code: str, state: str, refreshes: bool
) -> None:
    account = await make_account(conn)
    source = _Source([[_rules()], [_rules(tick="0.2")]])
    cache = _cache(conn, source)
    await cache.refresh(reason="startup")
    assert await cache.refresh_after_rejection() is None

    fake_clock.advance(10)
    await _event(conn, account, ts_ms=fake_clock.now_ms(), code=code, state=state)
    fake_clock.advance(10)
    result = await cache.refresh_after_rejection()
    assert (result is not None) is refreshes
    if result is not None:
        assert result.reason == "filter_rejection"
        # Повний знімок, а не один символ: порожня точкова відповідь поставила б бота на паузу до доби.
        assert source.calls == [None, None]
        assert (await _stored(conn))[1] == Decimal("0.2")
    # Та сама відмова вдруге знімка не просить.
    calls = len(source.calls)
    assert await cache.refresh_after_rejection() is None
    assert len(source.calls) == calls


@pytest.mark.asyncio
async def test_a_rejection_during_the_read_asks_for_another_snapshot(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    """Мітка правил — початок читання: біржа могла змінити правила, поки відповідь ішла до бота."""
    account = await make_account(conn)
    started_ms = fake_clock.now_ms()

    class _Slow(_Source):
        async def fetch_instruments(self, *, symbols: Collection[str] | None = None) -> list[Instrument]:
            found = await super().fetch_instruments(symbols=symbols)
            fake_clock.advance(500)
            if len(self.calls) == 1:
                await _event(conn, account, ts_ms=fake_clock.now_ms(), code="10001")
            fake_clock.advance(500)
            return found

    source = _Slow([[_rules()], [_rules(tick="0.2")]])
    cache = _cache(conn, source)
    await cache.refresh(reason="startup")
    stamp = await conn.scalar(select(StoredInstrument.updated_at_ms).where(StoredInstrument.symbol == SYMBOL))
    assert stamp == started_ms
    assert await cache.refresh_after_rejection() is not None
    assert (await _stored(conn))[1] == Decimal("0.2")
    assert await cache.refresh_after_rejection() is None


@pytest.mark.asyncio
async def test_a_failed_or_empty_reading_keeps_the_rejection_pending(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    source = _Source([[_rules()], []])
    cache = _cache(conn, source)
    await cache.refresh(reason="startup")
    fake_clock.advance(10)
    await _event(conn, account, ts_ms=fake_clock.now_ms(), code="10001")
    fake_clock.advance(10)
    with pytest.raises(ExchangeTimeout):
        await _cache(conn, _Down()).refresh_after_rejection()
    with pytest.raises(EmptyInstrumentSnapshot):
        await cache.refresh_after_rejection()
    assert (await _bot_state(conn, bot))[0] == "RUNNING"
    source.batches.append([_rules(tick="0.2")])
    assert await cache.refresh_after_rejection() is not None


@pytest.mark.asyncio
async def test_rejections_of_other_symbols_modes_and_accounts_are_not_ours(
    conn: AsyncConnection, fake_clock: FakeClock
) -> None:
    own, foreign = await make_account(conn), await make_account(conn, host_id="zz")
    testnet = await make_account(conn, "testnet")
    source = _Source([[_rules(), _rules(symbol="ETH/USDT:USDT")], [_rules()]])
    cache = InstrumentCache(
        _sessions(conn),
        source,
        exchange="bybit",
        mode="demo",
        symbols=(SYMBOL,),
        account_ids=(own, testnet),
    )
    await cache.refresh(reason="startup")
    fake_clock.advance(10)
    now = fake_clock.now_ms()
    await _event(conn, own, ts_ms=now, code="10001", symbol="ETH/USDT:USDT")
    await _event(conn, foreign, ts_ms=now, code="10001")
    await _event(conn, testnet, ts_ms=now, code="10001", mode="testnet")
    fake_clock.advance(10)
    assert await cache.refresh_after_rejection() is None
    await _event(conn, own, ts_ms=now, code="10001")
    assert await cache.refresh_after_rejection() is not None


def _racing_sessions(conn: AsyncConnection, *, bot_id: uuid.UUID, races: int) -> async_sessionmaker[AsyncSession]:
    """Перед кожним із перших `races` записів паузи інший процес ставить бота на `MANUAL` і бере нову версію."""
    left = [races]

    class _Racing(AsyncSession):
        async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:  # type: ignore[override]
            table = statement.table if isinstance(statement, Update) else None
            if left[0] and getattr(table, "name", None) == Bot.__tablename__:
                left[0] -= 1
                await super().execute(
                    update(Bot)
                    .where(Bot.id == bot_id)
                    .values(version=Bot.version + 1, status="PAUSED", pause_reasons=["MANUAL"])
                )
            return await super().execute(statement, *args, **kwargs)

    return async_sessionmaker(
        bind=conn, class_=_Racing, expire_on_commit=False, join_transaction_mode="create_savepoint"
    )


@pytest.mark.asyncio
async def test_a_concurrent_bot_update_is_retried_on_the_fresh_row(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    sessions = _racing_sessions(conn, bot_id=bot, races=1)
    cache = InstrumentCache(
        sessions, _Source([[_rules(status="Closed")]]), exchange="bybit", mode="demo", symbols=(SYMBOL,)
    )

    result = await cache.refresh(reason="startup")

    # Повтор перечитав рядок: причина іншого процесу лишилась, пауза інструмента дописана поверх неї.
    assert await _bot_state(conn, bot) == ("PAUSED", ["MANUAL", INSTRUMENT_NOT_TRADING], 3)
    assert len(result.pauses) == 1
    assert result.pauses[0].status_before == "PAUSED"
    assert result.pauses[0].reasons_before == ("MANUAL",)
    assert (await _stored(conn))[0] == "Closed"


@pytest.mark.asyncio
async def test_a_second_conflict_rolls_back_the_whole_snapshot(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    sessions = _racing_sessions(conn, bot_id=bot, races=2)
    cache = InstrumentCache(
        sessions, _Source([[_rules(status="Closed")]]), exchange="bybit", mode="demo", symbols=(SYMBOL,)
    )

    with pytest.raises(InstrumentPauseConflict):
        await cache.refresh(reason="startup")

    # Знімок відкочено цілком: правил у кеші немає (вхід блокує `INSTRUMENT_UNKNOWN`), бот без змін знімка.
    stored = await conn.execute(
        select(func.count()).select_from(StoredInstrument).where(StoredInstrument.symbol == SYMBOL)
    )
    assert stored.scalar_one() == 0
    assert await _bot_state(conn, bot) == ("RUNNING", [], 1)


_RACE_SYMBOL = "RACE/USDT:USDT"


@pytest.mark.asyncio
async def test_stale_snapshot_cannot_overwrite_a_newer_one(migrated_db: URL) -> None:
    """Знімок, що почав читання раніше, не комітиться після новішого і не знімає паузу."""
    engine = make_engine(migrated_db)
    entered = asyncio.Event()
    release = asyncio.Event()
    order: list[str] = []
    account_id: uuid.UUID | None = None
    first: asyncio.Task[InstrumentSyncResult] | None = None
    second: asyncio.Task[InstrumentSyncResult] | None = None

    class _Older:
        async def fetch_instruments(self, *, symbols: Collection[str] | None = None) -> list[Instrument]:
            order.append("old-enter")
            entered.set()
            await release.wait()
            order.append("old-leave")
            return [_rules(symbol=_RACE_SYMBOL, status="Trading")]

    class _Newer:
        async def fetch_instruments(self, *, symbols: Collection[str] | None = None) -> list[Instrument]:
            order.append("new-enter")
            return [_rules(symbol=_RACE_SYMBOL, status="Closed")]

    try:
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as setup:
            account_id = await make_account(setup)
            await make_bot(setup, account_id, symbol=_RACE_SYMBOL)
        old = InstrumentCache(sessions, _Older(), exchange="bybit", mode="demo", symbols=(_RACE_SYMBOL,))
        new = InstrumentCache(sessions, _Newer(), exchange="bybit", mode="demo", symbols=(_RACE_SYMBOL,))
        first = asyncio.create_task(old.refresh(reason="startup"))
        await entered.wait()
        second = asyncio.create_task(new.refresh(reason="filter_rejection", symbols=(_RACE_SYMBOL,)))
        async with engine.connect() as look:
            waiting = 0
            for _ in range(50):
                waiting = int(
                    await look.scalar(
                        text(
                            "SELECT count(*) FROM pg_locks "
                            "WHERE locktype = 'advisory' AND NOT granted AND classid = :namespace"
                        ),
                        {"namespace": INSTRUMENT_LOCK_NAMESPACE},
                    )
                    or 0
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
        assert waiting == 1
        assert order == ["old-enter"]
        release.set()
        await first
        await second
        assert order == ["old-enter", "old-leave", "new-enter"]
        async with engine.connect() as check:
            status = await check.scalar(
                select(StoredInstrument.status).where(
                    StoredInstrument.symbol == _RACE_SYMBOL, StoredInstrument.mode == "demo"
                )
            )
            bot_status, reasons = (
                await check.execute(
                    select(Bot.status, Bot.pause_reasons).where(Bot.symbol == _RACE_SYMBOL, Bot.mode == "demo")
                )
            ).one()
        assert status == "Closed"
        assert bot_status == "PAUSED"
        assert list(reasons) == [INSTRUMENT_NOT_TRADING]
    finally:
        release.set()
        pending = [task for task in (first, second) if task is not None and not task.done()]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        async with owner_begin(engine) as cleanup:
            await cleanup.execute(delete(Bot).where(Bot.symbol == _RACE_SYMBOL))
            if account_id is not None:
                await cleanup.execute(delete(ExchangeAccount).where(ExchangeAccount.id == account_id))
            await cleanup.execute(delete(StoredInstrument).where(StoredInstrument.symbol == _RACE_SYMBOL))
        await engine.dispose()


@pytest.mark.asyncio
async def test_research_snapshot_writes_rules_but_never_touches_bot_pauses(conn: AsyncConnection) -> None:
    """Воркер для досліджень (рішення 0023): правила пишуться, паузи ботів — ні, за будь-якого статусу інструмента.

    Інакше знімок поза торговим процесом зняв би `INSTRUMENT_NOT_TRADING` і повернув бота в `RUNNING` до звірки
    (ТЗ §11.1) — а поставити паузу без звірки й сповіщення теж не його справа.
    """
    account = await make_account(conn)
    paused = await make_bot(conn, account, status="PAUSED", pause_reasons=[INSTRUMENT_NOT_TRADING])
    running = await make_bot(conn, account, symbol="ETH/USDT:USDT", status="RUNNING")
    before = (await _bot_state(conn, paused), await _bot_state(conn, running))
    source = _Source([[_rules(), _rules(symbol="ETH/USDT:USDT", status="Closed")]])
    cache = _cache(conn, source, symbols=(SYMBOL, "ETH/USDT:USDT"))

    result = await cache.refresh(reason="research", apply_pauses=False)

    assert result.pauses == ()
    assert result.upserted == 2
    assert await _stored(conn) == ("Trading", Decimal("0.1"), LAUNCH_MS)
    assert await _stored(conn, "ETH/USDT:USDT") == ("Closed", Decimal("0.1"), LAUNCH_MS)
    assert (await _bot_state(conn, paused), await _bot_state(conn, running)) == before


@pytest.mark.asyncio
async def test_only_a_research_snapshot_skips_pauses(conn: AsyncConnection) -> None:
    cache = _cache(conn, _Source([]))
    with pytest.raises(ValueError, match="research"):
        await cache.refresh(reason="research")
    with pytest.raises(ValueError, match="research"):
        await cache.refresh(reason="startup", apply_pauses=False)
