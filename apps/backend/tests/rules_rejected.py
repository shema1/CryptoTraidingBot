"""Відмова біржі через правила інструмента для тестів T3.14: справжня відправка ордера, а не рядки БД напряму."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.instruments import InstrumentCache
from app.exchange.rate_limit import RequestPriority
from app.trading.order_state import NewOrder, create_order
from app.trading.submission import SubmissionPolicy, SubmitResult, submit_order
from tests.exchange.factories import SYMBOL
from tests.funding_interval import set_cached_interval

HOST = "aa"
POLICY = SubmissionPolicy(checks=3, check_interval_ms=2_500, recv_window_ms=5_000, escalation_ms=60_000)


async def _no_sleep(_ms: int) -> None:
    return None


async def rejected_exit(
    sessions: async_sessionmaker[AsyncSession],
    fake: FakeExchangeAdapter,
    *,
    account: uuid.UUID,
    bot: uuid.UUID,
    mode: str = "demo",
    symbol: str = SYMBOL,
    code: str = "10001",
    host_id: str = HOST,
) -> SubmitResult:
    """Вихід `reduceOnly`, який біржа відхилила кодом `code` (допуску gate вихід не потребує)."""
    order = NewOrder(
        account_id=account,
        mode=mode,
        bot_id=bot,
        origin="BOT",
        symbol=symbol,
        side="SELL",
        order_type="MARKET",
        reduce_only=True,
        qty=Decimal("0.010"),
    )
    async with sessions() as session:
        ref = await create_order(session, order, host_id=host_id)
        await session.commit()
    fake.fail_next("place_order", Fault.rejected(code=code, reason="injected"))
    return await submit_order(
        sessions,
        fake,
        ref,
        priority=RequestPriority.PROTECTION,
        policy=POLICY,
        sleeper=_no_sleep,
        host_id=host_id,
    )


def rules_cache(
    sessions: async_sessionmaker[AsyncSession],
    fake: FakeExchangeAdapter,
    account: uuid.UUID,
    *,
    mode: str = "demo",
    symbols: tuple[str, ...] = (SYMBOL,),
) -> InstrumentCache:
    return InstrumentCache(sessions, fake, exchange="bybit", mode=mode, symbols=symbols, account_ids=(account,))


@asynccontextmanager
async def restored_rules(engine: AsyncEngine, mode: str = "demo") -> AsyncIterator[None]:
    """Рядок кешу спільний для тестів воркера: до і після блоку він свіжий на `FAKE_NOW_MS`."""
    await set_cached_interval(engine, mode, 480)
    try:
        yield
    finally:
        await set_cached_interval(engine, mode, 480)
