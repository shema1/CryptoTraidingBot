"""Стенд chaos-сценаріїв. Публічні імена: chaos не імпортує приватні хелпери інших тестів."""

from __future__ import annotations

import asyncio
import random
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, cast

from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.models import AUDIT_ACTION_EMERGENCY_RELEASE
from app.core.clock import FakeClock
from app.exchange.adapter import ExchangeAdapter
from app.exchange.fake import FakeExchangeAdapter
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.rate_limit import (
    AccountRateLimiter,
    BybitHost,
    EndpointGroup,
    GroupLimit,
    ProcessRole,
    RateLimitConfig,
    RateLimiter,
    RequestPriority,
)
from app.exchange.types import PositionProtection, PositionSide, Side
from app.protection.emergency import EmergencyPolicy, EmergencyStop, load_active_run, request_emergency_stop
from app.risk.models import SystemState
from app.trading.order_state import NewOrder, OrderRef, create_order
from app.trading.submission import SubmissionPolicy, SubmitOutcome, submit_order
from tests.db.factories import make_account, make_audit, make_bot, make_model
from tests.exchange.factories import INSTRUMENT, OTHER_INSTRUMENT, SYMBOL, make_fake
from tests.permits import permit_for

HOST = "aa"
FOREIGN_ID = "tbzz" + "0123456789abcdef" * 2
MALFORMED_ID = "tbX-manual-1"
D = Decimal
SUBMISSION = SubmissionPolicy(recv_window_ms=5_000, escalation_ms=60_000)
POLICY = EmergencyPolicy(max_attempts=3, alert_interval_ms=60_000, ioc_slippage_pct=D("1"))
PRIVATE_GROUPS: Mapping[EndpointGroup, GroupLimit] = {
    EndpointGroup.TRADING_STOP: GroupLimit(10, 1_000),
    EndpointGroup.ORDER_CREATE: GroupLimit(10, 1_000),
    EndpointGroup.ORDER_REALTIME: GroupLimit(50, 1_000),
}
ACCOUNT_B = uuid.UUID("00000000-0000-4000-8000-00000000000b")


class Crash(BaseException):
    """«kill -9»: не ловиться жодним `except Exception`."""


class CrashingAdapter:
    """На виклику № `crash_at` (з 1) падає до дії або (`after`) після того, як біржа її виконала."""

    def __init__(self, inner: FakeExchangeAdapter, crash_at: int | None, *, after: bool = False) -> None:
        self._inner = inner
        self._crash_at = crash_at
        self._after = after
        self.count = 0

    def __getattr__(self, name: str) -> Any:
        target = getattr(self._inner, name)
        if not callable(target) or name.startswith("_"):
            return target

        async def call(*args: Any, **kwargs: Any) -> Any:
            self.count += 1
            if self.count == self._crash_at and not self._after:
                raise Crash(name)
            result = await target(*args, **kwargs)
            if self.count == self._crash_at:
                raise Crash(name)
            return result

        return call


@dataclass
class EmergencyEnv:
    sessions: async_sessionmaker[AsyncSession]
    account: uuid.UUID
    bot: uuid.UUID
    fake: FakeExchangeAdapter
    clock: FakeClock
    sleeps: list[int] = field(default_factory=list)

    async def sleep(self, ms: int) -> None:
        self.sleeps.append(ms)
        self.clock.advance(ms)

    async def trigger(self, reason: str) -> None:
        return None

    def protocol(
        self,
        adapter: object | None = None,
        *,
        sessions: async_sessionmaker[AsyncSession] | None = None,
        policy: EmergencyPolicy = POLICY,
    ) -> EmergencyStop:
        return EmergencyStop(
            self.sessions if sessions is None else sessions,
            cast(ExchangeAdapter, self.fake if adapter is None else adapter),
            account_id=self.account,
            host_id=HOST,
            policy=policy,
            submission_policy=SUBMISSION,
            sleeper=self.sleep,
            reconcile=self.trigger,
            rng=random.Random(7),  # noqa: S311 — детермінований jitter
        )


async def make_emergency_env(engine: AsyncEngine, clock: FakeClock) -> EmergencyEnv:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model, status="RUNNING")
        for instrument in (INSTRUMENT, OTHER_INSTRUMENT):
            await conn.execute(
                pg_insert(InstrumentRow)
                .values(
                    exchange="bybit",
                    mode="demo",
                    symbol=instrument.symbol,
                    tick_size=instrument.tick_size,
                    qty_step=instrument.qty_step,
                    min_qty=instrument.min_qty,
                    min_notional=instrument.min_notional,
                    max_qty=instrument.max_qty,
                    max_leverage=instrument.max_leverage,
                    launch_time_ms=instrument.launch_time_ms,
                    status=instrument.status,
                    updated_at_ms=clock.now_ms(),
                )
                .on_conflict_do_nothing()
            )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    return EmergencyEnv(sessions=sessions, account=account, bot=bot, fake=make_fake(), clock=clock)


async def manual_position(fake: FakeExchangeAdapter, *, symbol: str = SYMBOL, sl: str = "59000") -> None:
    fake.open_external_position(symbol=symbol, side=PositionSide.LONG, qty=D("0.01"))
    await fake.set_position_protection(
        PositionProtection(symbol=symbol, position_side=PositionSide.LONG, stop_loss=D(sl))
    )


async def resting_entry(env: EmergencyEnv) -> OrderRef:
    order = NewOrder(
        account_id=env.account,
        mode="demo",
        bot_id=env.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="BUY",
        order_type="LIMIT",
        reduce_only=False,
        qty=D("0.01"),
        price=D("50000"),
        sl_price=D("49000"),
        tp_price=D("52000"),
    )
    permit = permit_for(order)
    async with env.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    result = await submit_order(
        env.sessions,
        env.fake,
        ref,
        priority=RequestPriority.RECONCILE,
        policy=SUBMISSION,
        sleeper=env.sleep,
        host_id=HOST,
        permit=permit,
        reconcile=env.trigger,
    )
    assert result.outcome is SubmitOutcome.ACCEPTED
    return result.order


async def completed_run(env: EmergencyEnv) -> uuid.UUID:
    """Протокол довів типову ціль до `COMPLETED`."""
    await manual_position(env.fake)
    await resting_entry(env)
    env.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("40000"))
    env.fake.place_external_order(symbol=SYMBOL, side=Side.SELL, qty=D("0.01"), price=D("70000"), reduce_only=True)
    env.fake.place_external_order(
        symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("41000"), client_order_id=FOREIGN_ID
    )
    env.fake.place_external_order(
        symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("42000"), client_order_id=MALFORMED_ID
    )
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="chaos")
    final = await env.protocol().run_active()
    assert final is not None
    assert final.status == "COMPLETED"
    return final.id


async def mark_reconciled(env: EmergencyEnv) -> None:
    run = await load_active_run(env.sessions, env.account)
    assert run is not None
    assert run.completed_at_ms is not None
    async with env.sessions() as session, session.begin():
        await session.execute(
            update(SystemState)
            .where(SystemState.account_id == env.account)
            .values(last_reconcile_at_ms=run.completed_at_ms + 1)
        )


async def release_audit(env: EmergencyEnv, engine: AsyncEngine) -> int:
    async with engine.begin() as conn:
        return await make_audit(conn, AUDIT_ACTION_EMERGENCY_RELEASE, account_id=env.account)


def rate_config(*, groups: Mapping[EndpointGroup, GroupLimit] = PRIVATE_GROUPS) -> RateLimitConfig:
    return RateLimitConfig(
        role=ProcessRole.TRADING,
        share_pct=50,
        ip_requests=100,
        ip_window_ms=1_000,
        starvation_ms=10_000,
        backoff_base_ms=200,
        backoff_cap_ms=60_000,
        ip_ban_ms=5_000,
        max_attempts=4,
        groups=dict(groups),
    )


class ParkedSleeper:
    """Паркує `sleep(ms>0)`, доки тест не викличе `release`. Час зрушує лише відпущена пауза."""

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.generation = 0
        self.pending_ms: int | None = None
        self._resume: asyncio.Future[None] | None = None

    def is_parked(self) -> bool:
        resume = self._resume
        return resume is not None and not resume.done()

    async def sleep(self, ms: int) -> None:
        if ms <= 0:
            await asyncio.sleep(0)
            return
        resume: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._resume = resume
        self.pending_ms = ms
        self.generation += 1
        try:
            await resume
        except asyncio.CancelledError:
            if not resume.done():
                resume.cancel()
            self.pending_ms = None
            raise
        self.clock.advance(ms)
        self.pending_ms = None

    async def release(self) -> None:
        resume = self._resume
        if resume is None or resume.done():
            raise RuntimeError("лімітер не чекає")
        resume.set_result(None)
        for _ in range(40):
            await asyncio.sleep(0)


async def wait_until_parked(sleeper: ParkedSleeper) -> None:
    seen = 0
    generation = -1
    for _ in range(300):
        if sleeper.is_parked() and sleeper.generation == generation:
            seen += 1
            if seen >= 5:
                return
        else:
            generation = sleeper.generation if sleeper.is_parked() else -1
            seen = 0
        await asyncio.sleep(0)
    raise AssertionError("лімітер не зупинився")


@asynccontextmanager
async def opened_limiter(sleeper: ParkedSleeper) -> AsyncIterator[RateLimiter]:
    limiter = RateLimiter(rate_config(), sleeper=sleeper.sleep, jitter=_min_jitter)
    try:
        yield limiter
    finally:
        await limiter.aclose()


def _min_jitter(low: int, _high: int) -> int:
    return low


def account_lane(limiter: RateLimiter, account_id: uuid.UUID) -> AccountRateLimiter:
    return limiter.for_account(account_id, host=BybitHost.DEMO)
