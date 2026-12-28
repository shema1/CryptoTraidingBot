"""Інтервал funding закриває лише вхід (T2.31, рішення 0073): захист і виходи працюють за будь-якого значення.

Позиція вже відкрита, а біржа перейшла на інший інтервал, поле зникло зі знімка або зіпсоване в котируванні. Постановка
SL, time-stop, ручне закриття, звірка і Emergency Stop (разом з IOC, що читає `tick_size` і `fetch_close_quote`) мають
дійти до кінця так само, як за 480 хв. Порожня чи зіпсована сама ставка — `tests/protection/
test_emergency_close_quote_db.py`.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from app.api.models import AUDIT_ACTION_POSITION_CLOSE, AuditLog
from app.core.clock import FakeClock, SystemClock, use_clock
from app.exchange.fake import Fault
from app.exchange.instruments import InstrumentEntryBlock, entry_block
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import OrderType, Side, TimeInForce
from app.protection.emergency import request_emergency_stop
from app.trading.manual import close_position
from app.trading.models import Bot, Position
from app.trading.submission import SubmissionPolicy
from tests.exchange.factories import SYMBOL
from tests.exchange.raw_quotes import raw_quotes, ticker_row, tickers_body
from tests.funding_interval import BROKEN_INTERVALS, funding_interval
from tests.protection.harness import make_harness, protection_request
from tests.protection.test_emergency_stop_db import POLICY
from tests.protection.test_emergency_stop_db import _closes as emergency_closes
from tests.protection.test_emergency_stop_db import _env as emergency_env
from tests.protection.test_emergency_stop_db import _manual_position as manual_position
from tests.reconcile.test_periodic import World, _aged_position, _bot, _closes, _exchange_qty, world
from tests.reconcile.test_startup import HOST, D, engine, logs
from tests.trading.test_time_stop import _executor, _pass

__all__ = ["engine", "logs", "world"]

pytestmark = [pytest.mark.integration, pytest.mark.chaos, pytest.mark.asyncio]

# Emergency Stop повторює кроки без кінця: зламане закриття має дати падіння тесту, а не зависання.
RUN_TIMEOUT_S = 20


@pytest_asyncio.fixture
async def broken(world: World, cached: int | None, quoted: int | None) -> AsyncIterator[World]:
    async with funding_interval(world.engine, world.fake, cached=cached, quoted=quoted):
        yield world


async def _entries_are_blocked(world: World) -> bool:
    """Стан справді «зіпсований» хоча б в одному з двох джерел, за якими gate вирішує про вхід."""
    async with world.sessions() as session:
        row = await session.get(InstrumentRow, ("bybit", "demo", SYMBOL))
    assert row is not None
    cache = entry_block(
        status=row.status,
        updated_at_ms=row.updated_at_ms,
        funding_interval_min=row.funding_interval_min,
        rejected_at_ms=None,
        now_ms_value=row.updated_at_ms,
    )
    ticker = await world.fake.fetch_ticker(priority=RequestPriority.DATA, symbol=SYMBOL)
    return cache is InstrumentEntryBlock.FUNDING_INTERVAL or ticker.funding_interval_min != 480


@BROKEN_INTERVALS
async def test_stop_loss_is_still_placed(
    engine: AsyncEngine, fake_clock: FakeClock, cached: int | None, quoted: int | None
) -> None:
    h = await make_harness(engine, fake_clock)
    try:
        async with funding_interval(engine, h.fake, cached=cached, quoted=quoted):
            await h.entry(native=False, sl="59000", tp="62000")
            await h.settle()
        [call] = h.fake.calls_to("set_position_protection")
        assert protection_request(call).stop_loss == D("59000")
        position = h.exchange_position()
        assert position is not None
        assert position.stop_loss == D("59000")
        assert (await h.position()).protection_status == "PROTECTED"
        assert h.close_orders() == []
    finally:
        await h.ppm.stop()


@BROKEN_INTERVALS
async def test_time_stop_still_closes(broken: World) -> None:
    assert await _entries_are_blocked(broken)
    position_id = await _aged_position(broken, age_bars=2)
    report = await _pass(_executor(broken))
    assert report.started == (position_id,)
    [(request, priority)] = _closes(broken)
    assert (request.side, request.qty, request.reduce_only) == (Side.SELL, D("0.010"), True)
    assert priority is RequestPriority.PROTECTION
    assert await _exchange_qty(broken) == D("0")


@BROKEN_INTERVALS
async def test_manual_close_still_works(broken: World) -> None:
    position_id = await _aged_position(broken, age_bars=0)
    async with broken.engine.begin() as conn:
        audit = (
            await conn.execute(
                insert(AuditLog)
                .values(
                    actor="ui",
                    action=AUDIT_ACTION_POSITION_CLOSE,
                    account_id=broken.account,
                    bot_id=broken.bot,
                    target=str(position_id),
                    confirmed=True,
                    ts_ms=SystemClock().now_ms(),
                )
                .returning(AuditLog.id)
            )
        ).scalar_one()
    # Свіжість підтвердження тригер БД рахує за часом БД, тож годинник процесу тут — справжній (як у роботі).
    with use_clock(SystemClock()):
        result = await close_position(
            broken.sessions,
            broken.fake,
            reconcile=broken.stream.trigger,
            host_id=HOST,
            policy=SubmissionPolicy.from_settings(broken.settings),
            sleeper=broken.sleep,
            position_id=position_id,
            confirm_audit_id=audit,
        )
    assert (result.side, result.qty) == ("SELL", D("0.010"))
    assert await _exchange_qty(broken) == D("0")


@BROKEN_INTERVALS
async def test_reconcile_still_confirms_and_returns_the_bot(broken: World) -> None:
    """Звірка з відкритою позицією: підтверджена, бот знову `RUNNING` — паузи через інтервал немає."""
    position_id = await _aged_position(broken, age_bars=0)
    report = await broken.reconcile().run_pass()
    assert report.ok
    assert report.confirmed
    assert await _bot(broken) == ("RUNNING", [])
    async with broken.sessions() as session:
        assert await session.scalar(select(Position.status).where(Position.id == position_id)) == "OPEN"


@BROKEN_INTERVALS
async def test_emergency_stop_still_closes_including_the_ioc(
    engine: AsyncEngine, fake_clock: FakeClock, cached: int | None, quoted: int | None
) -> None:
    """IOC і вхід читають один рядок біржі (справжній розбір Bybit): інтервал у ньому зіпсований, а ціна — ні."""
    env = await emergency_env(engine, fake_clock)
    await manual_position(env.fake)
    row = ticker_row(fundingIntervalHour="" if quoted is None else str(quoted // 60))
    async with (
        funding_interval(engine, env.fake, cached=cached, quoted=quoted),
        raw_quotes(fake_clock, env.fake, lambda _: tickers_body(row)) as exchange,
    ):
        entry = await exchange.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
        assert entry.funding_interval_min == quoted
        await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
        env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)
        final = await asyncio.wait_for(env.protocol(exchange).run_active(), RUN_TIMEOUT_S)
    assert exchange.quotes == ["fetch_ticker", "fetch_close_quote"]
    assert final is not None
    assert final.status == "COMPLETED"
    closes = emergency_closes(env.fake)
    assert [c.order_type for c in closes] == [OrderType.MARKET] * POLICY.max_attempts + [OrderType.LIMIT]
    ioc = closes[-1]
    # bid × (1 − 1%) = 59390.1 за `tick_size` 0.1 з того самого рядка кешу, чий інтервал зіпсований.
    assert (ioc.side, ioc.price, ioc.time_in_force) == (Side.SELL, D("59390.1"), TimeInForce.IOC)
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []


@pytest.mark.parametrize(("cached", "quoted"), [(None, None)])
async def test_emergency_stop_uses_a_row_the_migration_marked_as_old(
    engine: AsyncEngine, fake_clock: FakeClock, cached: int | None, quoted: int | None
) -> None:
    """Одразу після міграції 0024 (`updated_at_ms = 0`, інтервал NULL) IOC рахує ціну за наявним `tick_size`."""
    env = await emergency_env(engine, fake_clock)
    await manual_position(env.fake)
    async with funding_interval(engine, env.fake, cached=cached, quoted=quoted):
        async with engine.begin() as conn:
            # Лише рядок `demo`: його `funding_interval` поверне свіжим, а рядки testnet/live спільні з іншими тестами.
            await conn.execute(
                update(InstrumentRow)
                .where(InstrumentRow.mode == "demo", InstrumentRow.symbol == SYMBOL)
                .values(updated_at_ms=0)
            )
            await conn.execute(update(Bot).where(Bot.id == env.bot).values(status="PAUSED", pause_reasons=["MANUAL"]))
        await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
        env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)
        final = await asyncio.wait_for(env.protocol().run_active(), RUN_TIMEOUT_S)
    assert final is not None
    assert final.status == "COMPLETED"
    assert emergency_closes(env.fake)[-1].order_type is OrderType.LIMIT
