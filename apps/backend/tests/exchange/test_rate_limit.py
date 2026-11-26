"""Rate limiter процесу: пріоритети, частка IP, 429, заголовки Bybit (ТЗ §6.5, T1.2).

Час — `FakeClock` (autouse). Очікування лімітера паркується в `ManualSleeper` і зрушує годинник лише
коли тест відпускає паузу; скасована пауза час не рухає.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager

import pytest
from structlog.testing import capture_logs

from app.core.clock import FakeClock, monotonic_ms, now_ms
from app.exchange.errors import RateLimited
from app.exchange.rate_limit import (
    BACKOFF_BASE_MS,
    BACKOFF_CAP_MS,
    DEFAULT_SHARE_COLLECTOR_PCT,
    DEFAULT_SHARE_TRADING_PCT,
    DEFAULT_SHARE_WORKER_PCT,
    IP_BAN_MS,
    IP_REQUESTS,
    IP_WINDOW_MS,
    PUBLIC_HOST_FOR,
    STARVATION_MS,
    UID_WINDOW_MS,
    AccountRateLimiter,
    BybitHost,
    EndpointGroup,
    GroupLimit,
    Jitter,
    LimitSnapshot,
    ProcessRole,
    PublicRateLimiter,
    RateLimitConfig,
    RateLimiter,
    RateLimiterError,
    RequestPriority,
    default_group_limits,
    limit_breach_from_response,
    parse_limit_headers,
    retry_after_ms_from,
    share_capacity,
)

ACCOUNT_A = uuid.UUID("00000000-0000-4000-8000-00000000000a")
ACCOUNT_B = uuid.UUID("00000000-0000-4000-8000-00000000000b")
ACCOUNT_C = uuid.UUID("00000000-0000-4000-8000-00000000000c")


def mainnet(limiter: RateLimiter) -> PublicRateLimiter:
    """Публічна черга mainnet (`api.bybit.com`): дані Demo і Live, воркер, колектор."""
    return limiter.for_public(BybitHost.MAINNET)


def _min_jitter(low: int, _high: int) -> int:
    return low


class ManualSleeper:
    """Паркує `sleep(ms>0)`, доки тест не викличе `release`. `ms <= 0` — лише поступитися циклу."""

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


async def settles(task: asyncio.Task[object]) -> None:
    """Виклик завершується за кілька тіків: він не стоїть у паузі лімітера."""
    for _ in range(30):
        await asyncio.sleep(0)
        if task.done():
            return
    assert task.done() is True


async def until_parked(sleeper: ManualSleeper) -> None:
    """Дочекатися паузи, яка не переривається кілька тіків (черга вже перерахована)."""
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
    raise AssertionError(f"лімітер не зупинився (generation={sleeper.generation})")


def make_config(
    *,
    role: ProcessRole = ProcessRole.TRADING,
    share_pct: int = 50,
    ip_requests: int = 100,
    ip_window_ms: int = 1_000,
    starvation_ms: int = 10_000,
    backoff_base_ms: int = 200,
    backoff_cap_ms: int = 60_000,
    ip_ban_ms: int = 5_000,
    max_attempts: int = 4,
    groups: Mapping[EndpointGroup, GroupLimit] | None = None,
) -> RateLimitConfig:
    return RateLimitConfig(
        role=role,
        share_pct=share_pct,
        ip_requests=ip_requests,
        ip_window_ms=ip_window_ms,
        starvation_ms=starvation_ms,
        backoff_base_ms=backoff_base_ms,
        backoff_cap_ms=backoff_cap_ms,
        ip_ban_ms=ip_ban_ms,
        max_attempts=max_attempts,
        groups={} if groups is None else groups,
    )


@asynccontextmanager
async def opened(
    sleeper: ManualSleeper, config: RateLimitConfig | None = None, *, jitter: Jitter = _min_jitter
) -> AsyncIterator[RateLimiter]:
    limiter = RateLimiter(make_config() if config is None else config, sleeper=sleeper.sleep, jitter=jitter)
    try:
        yield limiter
    finally:
        await limiter.aclose()


async def _grab(
    limiter: RateLimiter, priority: RequestPriority, order: list[RequestPriority], group: EndpointGroup
) -> None:
    await mainnet(limiter).acquire(priority=priority, group=group)
    order.append(priority)


async def _cancel(task: asyncio.Task[object]) -> None:
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


# ---------------------------------------------------------------- числа Bybit


def test_documented_bybit_limits_are_the_single_source() -> None:
    assert (IP_REQUESTS, IP_WINDOW_MS, IP_BAN_MS) == (600, 5_000, 600_000)
    assert (UID_WINDOW_MS, BACKOFF_BASE_MS, BACKOFF_CAP_MS, STARVATION_MS) == (1_000, 200, IP_BAN_MS, 2_000)
    assert (DEFAULT_SHARE_TRADING_PCT, DEFAULT_SHARE_WORKER_PCT, DEFAULT_SHARE_COLLECTOR_PCT) == (50, 30, 20)
    groups = default_group_limits()
    assert groups[EndpointGroup.ORDER_CREATE] == GroupLimit(10, 1_000)
    assert groups[EndpointGroup.ORDER_CANCEL] == GroupLimit(10, 1_000)
    assert groups[EndpointGroup.ORDER_REALTIME] == GroupLimit(50, 1_000)
    assert groups[EndpointGroup.ORDER_HISTORY] == GroupLimit(50, 1_000)
    assert groups[EndpointGroup.EXECUTION_LIST] == GroupLimit(50, 1_000)
    assert groups[EndpointGroup.POSITION_LIST] == GroupLimit(50, 1_000)
    assert groups[EndpointGroup.TRADING_STOP] == GroupLimit(10, 1_000)
    assert groups[EndpointGroup.SET_LEVERAGE] == GroupLimit(10, 1_000)
    assert groups[EndpointGroup.WALLET_BALANCE] == GroupLimit(50, 1_000)
    assert groups[EndpointGroup.SET_MARGIN_MODE] == GroupLimit(5, 1_000)
    # `/v5/account/info` — Bybit 50/s (документація v5, T3.7): консервативні 5/s.
    assert groups[EndpointGroup.ACCOUNT_INFO] == GroupLimit(5, 1_000)
    # `/v5/account/transaction-log` — Bybit 25/s (документація v5, T3.7): консервативні 10/s.
    assert groups[EndpointGroup.TRANSACTION_LOG] == GroupLimit(10, 1_000)
    assert EndpointGroup.MARKET not in groups


def test_default_shares_do_not_exceed_the_ip_limit() -> None:
    total = sum(
        share_capacity(IP_REQUESTS, pct)
        for pct in (DEFAULT_SHARE_TRADING_PCT, DEFAULT_SHARE_WORKER_PCT, DEFAULT_SHARE_COLLECTOR_PCT)
    )
    assert total <= IP_REQUESTS
    assert total == 300 + 180 + 120


def test_zero_share_capacity_is_rejected() -> None:
    with pytest.raises(ValueError, match="частка"):
        make_config(ip_requests=10, share_pct=1)


# ---------------------------------------------------------------- пріоритети


@pytest.mark.asyncio
async def test_protection_runs_before_queued_data(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # Місткість IP = 1: другий запит уже стоїть у черзі, коли приходить захист.
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=1_000)
    order: list[RequestPriority] = []
    async with opened(sleeper, config) as limiter:
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        data = [
            asyncio.create_task(_grab(limiter, RequestPriority.DATA, order, EndpointGroup.MARKET)) for _ in range(2)
        ]
        protection = asyncio.create_task(_grab(limiter, RequestPriority.PROTECTION, order, EndpointGroup.MARKET))
        await until_parked(sleeper)
        assert protection.done() is False
        await sleeper.release()
        await protection
        assert order == [RequestPriority.PROTECTION]
        assert all(task.done() is False for task in data)
        for task in data:
            await _cancel(task)


@pytest.mark.asyncio
async def test_protection_does_not_wait_for_a_full_data_group(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    groups: dict[EndpointGroup, GroupLimit] = {
        EndpointGroup.ORDER_CREATE: GroupLimit(1, 60_000),
        EndpointGroup.TRADING_STOP: GroupLimit(5, 60_000),
    }
    config = make_config(ip_requests=200, share_pct=50, groups=groups)
    async with opened(sleeper, config) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        await account.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        waiting = asyncio.create_task(account.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE))
        await until_parked(sleeper)
        await account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert waiting.done() is False
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_reconcile_beats_data_until_starvation(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # Вікно 1000, поріг голодування 1001: на момент звільнення слота дані ще не «голодні».
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=1_000, starvation_ms=1_001)
    order: list[RequestPriority] = []
    async with opened(sleeper, config) as limiter:
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        data = asyncio.create_task(_grab(limiter, RequestPriority.DATA, order, EndpointGroup.MARKET))
        reconcile = asyncio.create_task(_grab(limiter, RequestPriority.RECONCILE, order, EndpointGroup.MARKET))
        await until_parked(sleeper)
        await sleeper.release()
        await reconcile
        assert order == [RequestPriority.RECONCILE]
        assert data.done() is False
        await _cancel(data)


@pytest.mark.asyncio
async def test_data_is_not_starved_by_reconcile(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # Обидва чекають рівно вікно, і це вже поріг голодування: старший (DATA) іде першим.
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=1_000, starvation_ms=1_000)
    order: list[RequestPriority] = []
    async with opened(sleeper, config) as limiter:
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        data = asyncio.create_task(_grab(limiter, RequestPriority.DATA, order, EndpointGroup.MARKET))
        reconcile = asyncio.create_task(_grab(limiter, RequestPriority.RECONCILE, order, EndpointGroup.MARKET))
        await until_parked(sleeper)
        await sleeper.release()
        await data
        assert order == [RequestPriority.DATA]
        assert reconcile.done() is False
        await _cancel(reconcile)


@pytest.mark.asyncio
async def test_protection_beats_starved_data(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=1_000, starvation_ms=0)
    order: list[RequestPriority] = []
    async with opened(sleeper, config) as limiter:
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        data = asyncio.create_task(_grab(limiter, RequestPriority.DATA, order, EndpointGroup.MARKET))
        protection = asyncio.create_task(_grab(limiter, RequestPriority.PROTECTION, order, EndpointGroup.MARKET))
        await until_parked(sleeper)
        await sleeper.release()
        await protection
        assert order == [RequestPriority.PROTECTION]
        assert data.done() is False
        await _cancel(data)


@pytest.mark.asyncio
async def test_same_priority_is_fifo(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=1_000)
    order: list[int] = []

    async def grab(index: int, limiter: RateLimiter) -> None:
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        order.append(index)

    async with opened(sleeper, config) as limiter:
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        tasks = [asyncio.create_task(grab(index, limiter)) for index in range(3)]
        for index in range(3):
            await until_parked(sleeper)
            await sleeper.release()
            await tasks[index]
        assert order == [0, 1, 2]


# ---------------------------------------------------------------- частка процесу


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("role", "share_pct", "capacity"),
    [
        (ProcessRole.TRADING, 50, 5),
        (ProcessRole.WORKER, 30, 3),
        (ProcessRole.COLLECTOR, 20, 2),
    ],
)
async def test_process_never_exceeds_its_ip_share(
    fake_clock: FakeClock, role: ProcessRole, share_pct: int, capacity: int
) -> None:
    sleeper = ManualSleeper(fake_clock)
    window = 1_000
    config = make_config(role=role, share_pct=share_pct, ip_requests=10, ip_window_ms=window)
    grants: list[int] = []
    async with opened(sleeper, config) as limiter:
        assert limiter.ip_capacity == capacity
        for _ in range(capacity * 2):
            task = asyncio.create_task(
                mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
            )
            completed = False
            for _ in range(30):
                await asyncio.sleep(0)
                if task.done():
                    completed = True
                    break
                if sleeper.is_parked():
                    break
            if not completed:
                assert sleeper.pending_ms == window
                await sleeper.release()
            await task
            grants.append(monotonic_ms())
    for moment in grants:
        in_window = [grant for grant in grants if moment - window < grant <= moment]
        assert len(in_window) <= capacity


@pytest.mark.asyncio
async def test_data_leaves_the_last_ip_slots_for_protection(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # Вікно 10, резерв max(1, 10 // 20) = 1: дев'ять DATA, десятий слот — лише PROTECTION.
    config = make_config(ip_requests=20, share_pct=50, ip_window_ms=5_000)
    async with opened(sleeper, config) as limiter:
        assert limiter.ip_capacity == 10
        for _ in range(9):
            await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        waiting = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        assert waiting.done() is False
        await mainnet(limiter).acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET)
        assert waiting.done() is False
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_worker_cannot_spend_a_private_bucket(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(role=ProcessRole.WORKER, share_pct=30)
    async with opened(sleeper, config) as limiter:
        with pytest.raises(ValueError, match="приватна група"):
            await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)


@pytest.mark.asyncio
async def test_cancelled_wait_does_not_spend_a_token(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=5_000)
    async with opened(sleeper, config) as limiter:
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        waiting = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        await _cancel(waiting)
        again = asyncio.create_task(mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        assert again.done() is False
        await _cancel(again)


# ---------------------------------------------------------------- 429 і backoff


@pytest.mark.asyncio
async def test_rate_limit_pauses_and_retries_idempotent_call(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    attempts = 0

    async def operation() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RateLimited("429", retry_after_ms=1_000)
        return "ok"

    async with opened(sleeper) as limiter:
        task = asyncio.create_task(
            mainnet(limiter).call(
                priority=RequestPriority.DATA,
                group=EndpointGroup.MARKET,
                operation=operation,
                retry=True,
            )
        )
        await until_parked(sleeper)
        assert attempts == 1
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms >= 1_000
        before = monotonic_ms()
        await sleeper.release()
        assert await task == "ok"
        assert attempts == 2
        assert monotonic_ms() - before >= 1_000


@pytest.mark.asyncio
async def test_non_retryable_call_is_not_repeated_but_pauses_the_queue(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    attempts = 0

    async def operation() -> None:
        nonlocal attempts
        attempts += 1
        raise RateLimited("429", retry_after_ms=2_000)

    order: list[RequestPriority] = []
    async with opened(sleeper) as limiter:
        with pytest.raises(RateLimited):
            await mainnet(limiter).call(
                priority=RequestPriority.DATA,
                group=EndpointGroup.MARKET,
                operation=operation,
                retry=False,
            )
        assert attempts == 1
        data = asyncio.create_task(_grab(limiter, RequestPriority.DATA, order, EndpointGroup.MARKET))
        protection = asyncio.create_task(_grab(limiter, RequestPriority.PROTECTION, order, EndpointGroup.MARKET))
        await until_parked(sleeper)
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms >= 2_000
        assert protection.done() is False
        await sleeper.release()
        await protection
        assert order[0] is RequestPriority.PROTECTION
        if not data.done():
            await _cancel(data)


@pytest.mark.asyncio
async def test_retries_stop_at_max_attempts(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    attempts = 0

    async def operation() -> None:
        nonlocal attempts
        attempts += 1
        raise RateLimited("429", retry_after_ms=50)

    config = make_config(max_attempts=3, backoff_base_ms=200, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        task = asyncio.create_task(
            mainnet(limiter).call(
                priority=RequestPriority.RECONCILE,
                group=EndpointGroup.MARKET,
                operation=operation,
                retry=True,
            )
        )
        await until_parked(sleeper)
        assert attempts == 1
        await sleeper.release()
        await until_parked(sleeper)
        assert attempts == 2
        await sleeper.release()
        with pytest.raises(RateLimited):
            await task
        assert attempts == 3


@pytest.mark.asyncio
async def test_ip_ban_pauses_at_least_the_configured_minimum(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(ip_ban_ms=5_000, backoff_cap_ms=60_000)

    async def operation() -> None:
        raise RateLimited("403 access too frequent", retry_after_ms=0, ip_ban=True)

    async with opened(sleeper, config) as limiter:
        with pytest.raises(RateLimited) as exc:
            await mainnet(limiter).call(
                priority=RequestPriority.PROTECTION,
                group=EndpointGroup.MARKET,
                operation=operation,
                retry=False,
            )
        assert exc.value.ip_ban is True
        waiting = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms >= 5_000
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_backoff_grows_and_stays_inside_jitter_bounds(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    chosen = iter((150, 300, 400))

    def jitter(low: int, high: int) -> int:
        value = next(chosen)
        assert low <= value <= high
        return value

    pauses: list[int] = []

    async def operation() -> None:
        raise RateLimited("429")

    config = make_config(max_attempts=3, backoff_base_ms=200, backoff_cap_ms=60_000)
    async with opened(sleeper, config, jitter=jitter) as limiter:
        task = asyncio.create_task(
            mainnet(limiter).call(
                priority=RequestPriority.DATA,
                group=EndpointGroup.MARKET,
                operation=operation,
                retry=True,
            )
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms is not None
        pauses.append(sleeper.pending_ms)
        await sleeper.release()
        await until_parked(sleeper)
        assert sleeper.pending_ms is not None
        pauses.append(sleeper.pending_ms)
        await sleeper.release()
        with pytest.raises(RateLimited):
            await task
    # Сходинка 1: [base/2, base] = [100, 200]. Сходинка 2: [200, 400].
    assert 100 <= pauses[0] <= 200
    assert 200 <= pauses[1] <= 400
    assert pauses[1] >= pauses[0]


# ---------------------------------------------------------------- заголовки


def test_parse_limit_headers_is_case_insensitive() -> None:
    snapshot = parse_limit_headers(
        {
            "X-Bapi-Limit": "10",
            "X-Bapi-Limit-Status": "9",
            "X-Bapi-Limit-Reset-Timestamp": "1672738134824",
        }
    )
    assert snapshot == LimitSnapshot(limit=10, remaining=9, reset_ts_ms=1_672_738_134_824)


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"X-Bapi-Limit": "10", "X-Bapi-Limit-Status": "9"},
        {"X-Bapi-Limit": "0", "X-Bapi-Limit-Status": "0", "X-Bapi-Limit-Reset-Timestamp": "1"},
        {"X-Bapi-Limit": "10", "X-Bapi-Limit-Status": "11", "X-Bapi-Limit-Reset-Timestamp": "1"},
        {"X-Bapi-Limit": "nope", "X-Bapi-Limit-Status": "1", "X-Bapi-Limit-Reset-Timestamp": "1"},
    ],
)
def test_malformed_limit_headers_are_ignored(headers: dict[str, str]) -> None:
    assert parse_limit_headers(headers) is None


def test_retry_after_uses_the_longer_of_header_and_reset() -> None:
    assert retry_after_ms_from(retry_after="2", reset_ts_ms=5_000, now=1_000) == 4_000
    assert retry_after_ms_from(retry_after="Wed, 21 Oct 2015 07:28:00 GMT", reset_ts_ms=None, now=0) is None
    assert retry_after_ms_from(retry_after=None, reset_ts_ms=500, now=1_000) is None


@pytest.mark.asyncio
async def test_headers_can_only_tighten_the_bucket(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    groups = {EndpointGroup.ORDER_CREATE: GroupLimit(2, 60_000)}
    config = make_config(groups=groups)
    async with opened(sleeper, config) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account.observe(
            EndpointGroup.ORDER_CREATE,
            LimitSnapshot(limit=100, remaining=100, reset_ts_ms=now_ms()),
        )
        await account.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        await account.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        extra = asyncio.create_task(account.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE))
        await until_parked(sleeper)
        assert extra.done() is False
        await _cancel(extra)


@pytest.mark.asyncio
async def test_headers_remaining_blocks_until_reset(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    groups = {EndpointGroup.ORDER_CREATE: GroupLimit(5, 60_000)}
    config = make_config(groups=groups)
    async with opened(sleeper, config) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account.observe(
            EndpointGroup.ORDER_CREATE,
            LimitSnapshot(limit=5, remaining=0, reset_ts_ms=now_ms() + 4_000),
        )
        waiting = asyncio.create_task(
            account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.ORDER_CREATE)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms >= 4_000
        # Інша група й IP не заморожені цим заголовком.
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        assert waiting.done() is False
        await _cancel(waiting)


def test_limit_breach_classification() -> None:
    banned = limit_breach_from_response(http_status=403, ret_msg="403, access too frequent")
    assert banned is not None
    assert banned.ip_ban is True
    limited = limit_breach_from_response(http_status=200, ret_code=10006, retry_after_ms=250)
    assert limited is not None
    assert (limited.ip_ban, limited.retry_after_ms) == (False, 250)
    assert limited.ip_limit is False
    assert limit_breach_from_response(http_status=429) is not None
    # retCode 10018 «Exceeded the IP Rate Limit» (документація v5, T3.11) — подія IP свого хоста, не UID.
    ip_limited = limit_breach_from_response(http_status=200, ret_code="10018", ret_msg="Exceeded the IP Rate Limit")
    assert ip_limited is not None
    assert (ip_limited.ip_ban, ip_limited.ip_limit) == (False, True)
    # 403 «access too frequent» з 10018 у тілі — бан (пауза не коротша за IP_BAN_MS), а не лише ліміт IP.
    both = limit_breach_from_response(http_status=403, ret_code=10018, ret_msg="403, access too frequent")
    assert both is not None
    assert (both.ip_ban, both.ip_limit) == (True, False)
    # 10018 з іншим статусом (документація статусу не називає) — теж IP-подія хоста, не авторизація й не UID.
    for status in (403, 429):
        odd = limit_breach_from_response(http_status=status, ret_code=10018, ret_msg="Exceeded the IP Rate Limit")
        assert odd is not None
        assert (odd.ip_ban, odd.ip_limit) == (False, True)
    # Інший 403 — не ліміт (може бути авторизація).
    assert limit_breach_from_response(http_status=403, ret_msg="invalid api key") is None
    assert limit_breach_from_response(http_status=400, ret_code="10001") is None


@pytest.mark.asyncio
async def test_closed_limiter_rejects_new_acquire(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    limiter = RateLimiter(make_config(), sleeper=sleeper.sleep, jitter=_min_jitter)
    await limiter.aclose()
    with pytest.raises(RateLimiterError):
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)


@pytest.mark.asyncio
async def test_from_settings_takes_the_role_share() -> None:
    from app.core.config import Settings

    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    async with RateLimiter.from_settings(settings, role=ProcessRole.COLLECTOR) as limiter:
        assert limiter.role is ProcessRole.COLLECTOR
        assert limiter.ip_capacity == IP_REQUESTS * DEFAULT_SHARE_COLLECTOR_PCT // 100


@pytest.mark.asyncio
async def test_role_comes_from_the_entry_point_not_the_shared_env(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.core.config import Settings

    # `.env` спільний для трьох процесів: роль із нього дала б воркеру частку торгового процесу.
    monkeypatch.setenv("RATE_LIMIT_ROLE", "trading")
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    async with RateLimiter.from_settings(settings, role=ProcessRole.WORKER) as limiter:
        assert limiter.role is ProcessRole.WORKER
        assert limiter.ip_capacity == IP_REQUESTS * DEFAULT_SHARE_WORKER_PCT // 100


def test_role_must_be_a_process_role() -> None:
    with pytest.raises(ValueError, match="role"):
        RateLimitConfig(role="trading", share_pct=50)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_a_burst_of_429_does_not_escalate_the_pause(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config()) as limiter:
        for _ in range(13):
            mainnet(limiter).penalize()
        waiting = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        first = sleeper.pending_ms
        assert first == 100
        await sleeper.release()
        await waiting
        mainnet(limiter).penalize()
        again = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 200
        await _cancel(again)


@pytest.mark.asyncio
async def test_header_reset_beyond_the_window_holds_the_group_at_most_one_window(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # UID-вікно 1 с. Reset на 45 с уперед — зсув годинника біржі або сміття в заголовку: SL не чекає 45 с.
    groups = {EndpointGroup.TRADING_STOP: GroupLimit(10, UID_WINDOW_MS)}
    async with opened(sleeper, make_config(groups=groups)) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        with capture_logs() as logs:
            account.observe(
                EndpointGroup.TRADING_STOP,
                LimitSnapshot(limit=10, remaining=0, reset_ts_ms=now_ms() + 45_000),
            )
        assert [entry["reset_in_ms"] for entry in logs if entry["event"] == "rate_limit_reset_beyond_window"] == [
            45_000
        ]
        start = monotonic_ms()
        waiting = asyncio.create_task(
            account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == UID_WINDOW_MS
        await sleeper.release()
        assert waiting.done() is True
        await waiting
        assert monotonic_ms() - start == UID_WINDOW_MS


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", [False, True])
async def test_rate_limited_survives_close_during_the_request(fake_clock: FakeClock, retry: bool) -> None:
    # Запит уже пішов у мережу: викликач має побачити `RateLimited` (не відмова), а не `RateLimiterError`
    # («запит не відправлявся»).
    sleeper = ManualSleeper(fake_clock)
    attempts = 0
    async with opened(sleeper) as limiter:

        async def operation() -> None:
            nonlocal attempts
            attempts += 1
            await limiter.aclose()
            raise RateLimited("429", retry_after_ms=1_000)

        with pytest.raises(RateLimited):
            await mainnet(limiter).call(
                priority=RequestPriority.PROTECTION,
                group=EndpointGroup.MARKET,
                operation=operation,
                retry=retry,
            )
        assert attempts == 1


@pytest.mark.asyncio
async def test_penalize_after_close_is_a_no_op(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    limiter = RateLimiter(make_config(), sleeper=sleeper.sleep, jitter=_min_jitter)
    await limiter.aclose()
    mainnet(limiter).penalize(retry_after_ms=1_000)
    with pytest.raises(ValueError, match="retry_after_ms"):
        mainnet(limiter).penalize(retry_after_ms=-1)


@pytest.mark.asyncio
async def test_retry_after_is_capped_by_backoff(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(backoff_cap_ms=60_000, ip_ban_ms=5_000)
    async with opened(sleeper, config) as limiter:
        mainnet(limiter).penalize(retry_after_ms=86_400_000)
        waiting = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 60_000
        await _cancel(waiting)


# ---------------------------------------------------------------- черга на акаунт (T3.8, ТЗ §6.5, §8.1)

_PRIVATE_GROUPS: Mapping[EndpointGroup, GroupLimit] = {
    EndpointGroup.TRADING_STOP: GroupLimit(10, 1_000),
    EndpointGroup.ORDER_CREATE: GroupLimit(10, 1_000),
    EndpointGroup.ORDER_REALTIME: GroupLimit(50, 1_000),
}


def _limited_by(kind: str) -> RateLimited:
    if kind == "http_429":
        breach = limit_breach_from_response(http_status=429)
    else:
        breach = limit_breach_from_response(http_status=200, ret_code="10006", ret_msg="Too many visits")
    assert breach is not None
    assert breach.ip_ban is False
    return breach


async def _call_limited(lane: PublicRateLimiter | AccountRateLimiter, group: EndpointGroup, exc: RateLimited) -> None:
    async def operation() -> None:
        raise exc

    with pytest.raises(RateLimited):
        await lane.call(priority=RequestPriority.PROTECTION, group=group, operation=operation, retry=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["http_429", "ret_code_10006"])
async def test_rate_limit_of_one_account_does_not_hold_protection_of_another(fake_clock: FakeClock, kind: str) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        await _call_limited(account_a, EndpointGroup.ORDER_CREATE, _limited_by(kind))
        held = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME)
        )
        await until_parked(sleeper)
        # Пауза акаунта A тримає його звірку. SL A, SL B і публічні дані її не чекають (T4.8).
        assert sleeper.pending_ms == 100
        same = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await settles(same)
        await same
        other = asyncio.create_task(
            account_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await settles(other)
        await other
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        assert held.done() is False
        await _cancel(held)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["http_429", "ret_code_10006"])
async def test_protection_retry_does_not_wait_out_the_account_pause(fake_clock: FakeClock, kind: str) -> None:
    """Повтор SL (`retry=True`) після 429 / `10006` не стоїть паузу черги. Звірка того самого акаунта — стоїть."""
    sleeper = ManualSleeper(fake_clock)
    attempts = 0
    breach = _limited_by(kind)

    async def operation() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise breach
        return "set"

    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        task = asyncio.create_task(
            account.call(
                priority=RequestPriority.PROTECTION,
                group=EndpointGroup.TRADING_STOP,
                operation=operation,
                retry=True,
            )
        )
        for _ in range(30):
            await asyncio.sleep(0)
            if task.done():
                break
        assert task.done() is True
        assert task.result() == "set"
        assert attempts == 2
        assert sleeper.is_parked() is False
        held = asyncio.create_task(account.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_REALTIME))
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        assert held.done() is False
        await _cancel(held)


@pytest.mark.asyncio
async def test_protection_during_account_pause_still_waits_for_its_group_window(fake_clock: FakeClock) -> None:
    """Обхід паузи 429 не обходить вікно UID-групи: захист чекає слот групи, а не `retry_after`."""
    sleeper = ManualSleeper(fake_clock)
    groups = {
        EndpointGroup.TRADING_STOP: GroupLimit(1, 5_000),
        EndpointGroup.ORDER_CREATE: GroupLimit(10, 1_000),
    }
    async with opened(sleeper, make_config(groups=groups)) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        await account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        account.penalize(retry_after_ms=30_000)
        waiting = asyncio.create_task(
            account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 5_000
        assert waiting.done() is False
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_protection_during_account_pause_still_waits_for_the_ip_window(fake_clock: FakeClock) -> None:
    """Обхід паузи 429 не обходить IP-вікно частки процесу."""
    sleeper = ManualSleeper(fake_clock)
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=8_000, groups=_PRIVATE_GROUPS)
    async with opened(sleeper, config) as limiter:
        assert limiter.ip_capacity == 1
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        await account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        account.penalize(retry_after_ms=30_000)
        waiting = asyncio.create_task(
            account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.ORDER_CREATE)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 8_000
        assert waiting.done() is False
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_protection_waits_for_the_host_pause_while_the_account_is_also_paused(
    fake_clock: FakeClock,
) -> None:
    """Пауза акаунта не скасовує паузу хоста: захист чекає `10018`, а не 30 с черги і не нуль."""
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account.penalize(retry_after_ms=30_000)
        account.penalize(ip_limit=True)
        waiting = asyncio.create_task(
            account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        assert waiting.done() is False
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_ip_ban_of_one_account_stops_every_queue_of_its_host(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        await _call_limited(
            account_a, EndpointGroup.ORDER_CREATE, RateLimited("403 access too frequent", retry_after_ms=0, ip_ban=True)
        )
        for lane, group in (
            (account_b, EndpointGroup.TRADING_STOP),
            (mainnet(limiter), EndpointGroup.MARKET),
            (account_a, EndpointGroup.TRADING_STOP),
        ):
            waiting = asyncio.create_task(lane.acquire(priority=RequestPriority.PROTECTION, group=group))
            await until_parked(sleeper)
            assert sleeper.pending_ms is not None
            assert sleeper.pending_ms >= 5_000
            assert waiting.done() is False
            await _cancel(waiting)


@pytest.mark.asyncio
async def test_ip_ban_from_public_data_stops_accounts_of_its_host(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        await _call_limited(
            mainnet(limiter), EndpointGroup.MARKET, RateLimited("403", retry_after_ms=None, ip_ban=True)
        )
        waiting = asyncio.create_task(
            limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET).acquire(
                priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP
            )
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms >= 5_000
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_public_rate_limit_does_not_pause_accounts(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        await _call_limited(mainnet(limiter), EndpointGroup.MARKET, _limited_by("http_429"))
        public = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        await limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET).acquire(
            priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP
        )
        assert public.done() is False
        await _cancel(public)


@pytest.mark.asyncio
async def test_public_data_of_an_account_adapter_uses_the_public_queue(fake_clock: FakeClock) -> None:
    # Публічні ендпоінти Bybit рахуються на IP, не на UID: 429 на свічках через адаптер акаунта
    # не зупиняє SL цього акаунта, а пауза акаунта не зупиняє його публічні дані.
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        await _call_limited(account_a, EndpointGroup.MARKET, _limited_by("http_429"))
        public = asyncio.create_task(
            mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        )
        await until_parked(sleeper)
        await account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert public.done() is False
        await _cancel(public)

    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        await _call_limited(account_a, EndpointGroup.ORDER_CREATE, _limited_by("ret_code_10006"))
        await account_a.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)


@pytest.mark.asyncio
async def test_backoff_steps_are_counted_per_account(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        account_a.penalize()
        first = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await sleeper.release()
        await first
        # Другий епізод A — сходинка росте (200), поки A стоїть, B отримує свою першу сходинку (100).
        account_a.penalize()
        account_b.penalize()
        waiting_b = asyncio.create_task(
            account_b.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await sleeper.release()
        await waiting_b
        waiting_a = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100  # 200 мс паузи A, 100 з них уже минули
        await _cancel(waiting_a)


@pytest.mark.asyncio
async def test_success_of_one_account_does_not_reset_the_backoff_of_another(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        account_a.penalize()
        first = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        await sleeper.release()
        await first

        async def ok() -> int:
            return 1

        assert (
            await account_b.call(
                priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP, operation=ok, retry=False
            )
            == 1
        )
        account_a.penalize()
        second = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 200
        await _cancel(second)


@pytest.mark.asyncio
async def test_protection_success_during_the_account_pause_does_not_reset_its_backoff(
    fake_clock: FakeClock,
) -> None:
    """SL, що пройшов повз паузу 429 свого акаунта (T4.8), не скидає сходинку черги: інакше звірка й дані на
    наступному `10006` знову отримували б першу, найкоротшу паузу. Успіх після паузи — скидає."""
    sleeper = ManualSleeper(fake_clock)

    async def ok() -> int:
        return 1

    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account.penalize()
        protection = asyncio.create_task(
            account.call(
                priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP, operation=ok, retry=False
            )
        )
        await settles(protection)
        assert await protection == 1
        held = asyncio.create_task(
            account.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await sleeper.release()
        await held
        # Другий епізод: сходинка росте (200), успіх SL у паузі її не скинув.
        account.penalize()
        second = asyncio.create_task(
            account.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 200
        await sleeper.release()
        await second
        # Успіх поза паузою скидає сходинку: наступний епізод — знову перша сходинка (100).
        assert (
            await account.call(
                priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP, operation=ok, retry=False
            )
            == 1
        )
        account.penalize()
        third = asyncio.create_task(
            account.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await _cancel(third)


@pytest.mark.asyncio
async def test_protection_of_one_account_beats_queued_data_of_another(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # IP-місткість процесу 1: обидва акаунти ділять одне вікно, порядок вирішує пріоритет.
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=1_000, groups=_PRIVATE_GROUPS)
    order: list[str] = []
    async with opened(sleeper, config) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        await account_a.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_REALTIME)

        async def grab(lane: AccountRateLimiter, name: str, priority: RequestPriority, group: EndpointGroup) -> None:
            await lane.acquire(priority=priority, group=group)
            order.append(name)

        data_a = asyncio.create_task(grab(account_a, "A-data", RequestPriority.DATA, EndpointGroup.ORDER_REALTIME))
        await until_parked(sleeper)
        protection_b = asyncio.create_task(
            grab(account_b, "B-protection", RequestPriority.PROTECTION, EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        await sleeper.release()
        await protection_b
        assert order == ["B-protection"]
        assert data_a.done() is False
        await _cancel(data_a)


@pytest.mark.asyncio
async def test_accounts_together_never_exceed_the_process_ip_share(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    window = 1_000
    config = make_config(ip_requests=10, share_pct=50, ip_window_ms=window, groups=_PRIVATE_GROUPS)
    grants: list[int] = []
    async with opened(sleeper, config) as limiter:
        assert limiter.ip_capacity == 5
        lanes: list[tuple[PublicRateLimiter | AccountRateLimiter, EndpointGroup]] = [
            (limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET), EndpointGroup.ORDER_REALTIME),
            (limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET), EndpointGroup.ORDER_REALTIME),
            (mainnet(limiter), EndpointGroup.MARKET),
        ]
        for index in range(15):
            lane, group = lanes[index % len(lanes)]
            task = asyncio.create_task(lane.acquire(priority=RequestPriority.DATA, group=group))
            completed = False
            for _ in range(30):
                await asyncio.sleep(0)
                if task.done():
                    completed = True
                    break
                if sleeper.is_parked():
                    break
            if not completed:
                await sleeper.release()
            await task
            grants.append(monotonic_ms())
    for moment in grants:
        in_window = [grant for grant in grants if moment - window < grant <= moment]
        assert len(in_window) <= 5


@pytest.mark.asyncio
async def test_limit_headers_tighten_only_the_group_of_their_account(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    groups = {EndpointGroup.TRADING_STOP: GroupLimit(10, 60_000)}
    async with opened(sleeper, make_config(groups=groups)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        account_a.observe(EndpointGroup.TRADING_STOP, LimitSnapshot(limit=1, remaining=0, reset_ts_ms=now_ms() + 500))
        held = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        # Стеля 1 і нульовий залишок — лише в A; у B лишаються всі 10 слотів.
        for _ in range(10):
            await account_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert held.done() is False
        await _cancel(held)


@pytest.mark.asyncio
async def test_handles_of_the_same_account_share_one_queue(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    groups = {EndpointGroup.ORDER_CREATE: GroupLimit(1, 60_000), EndpointGroup.TRADING_STOP: GroupLimit(10, 1_000)}
    async with opened(sleeper, make_config(groups=groups)) as limiter:
        first = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        second = limiter.for_account(uuid.UUID(str(ACCOUNT_A)), host=BybitHost.MAINNET)
        assert first.account_id == ACCOUNT_A
        await first.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        waiting = asyncio.create_task(second.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE))
        await until_parked(sleeper)
        assert waiting.done() is False
        await limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET).acquire(
            priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE
        )
        await _cancel(waiting)
        # Пауза через один дескриптор — пауза акаунта, а не дескриптора. Захист її не чекає (T4.8).
        second.penalize()
        paused = asyncio.create_task(
            first.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        assert paused.done() is False
        protection = asyncio.create_task(
            second.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await settles(protection)
        await protection
        assert paused.done() is False
        await _cancel(paused)


@pytest.mark.asyncio
@pytest.mark.parametrize("role", [ProcessRole.WORKER, ProcessRole.COLLECTOR])
async def test_only_the_trading_process_has_account_queues(fake_clock: FakeClock, role: ProcessRole) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(role=role, share_pct=20)) as limiter:
        with pytest.raises(ValueError, match="торгового процесу"):
            limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)


@pytest.mark.asyncio
async def test_account_id_must_be_a_uuid(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper) as limiter:
        with pytest.raises(TypeError, match="UUID"):
            limiter.for_account(str(ACCOUNT_A), host=BybitHost.MAINNET)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_process_queue_refuses_private_groups_without_an_account(fake_clock: FakeClock) -> None:
    # Приватний запит без акаунта став би в спільну чергу: 429 одного UID зупинив би SL іншого.
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        with pytest.raises(ValueError, match="for_account"):
            await mainnet(limiter).acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        with pytest.raises(ValueError, match="for_account"):
            mainnet(limiter).observe(
                EndpointGroup.TRADING_STOP, LimitSnapshot(limit=10, remaining=1, reset_ts_ms=now_ms())
            )


@pytest.mark.asyncio
async def test_account_queue_of_a_closed_limiter_refuses(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    limiter = RateLimiter(make_config(groups=_PRIVATE_GROUPS), sleeper=sleeper.sleep, jitter=_min_jitter)
    account = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
    await limiter.aclose()
    with pytest.raises(RateLimiterError):
        await account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
    account.penalize(retry_after_ms=1_000)


@pytest.mark.asyncio
async def test_account_penalize_routes_public_group_to_the_public_queue(fake_clock: FakeClock) -> None:
    # Шаблон `acquire(MARKET)` → 429 → `account.penalize(group=MARKET)` не зупиняє SL акаунта.
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_a.penalize(group=EndpointGroup.MARKET)
        public = asyncio.create_task(account_a.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        await account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert public.done() is False
        await _cancel(public)
        account_a.penalize(group=EndpointGroup.TRADING_STOP)
        held = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_CREATE)
        )
        await until_parked(sleeper)
        assert held.done() is False
        protection = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.ORDER_CREATE)
        )
        await settles(protection)
        await protection
        assert held.done() is False
        await _cancel(held)


@pytest.mark.asyncio
async def test_two_paused_accounts_wake_on_the_shorter_pause(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        account_a.penalize(retry_after_ms=3_000)
        account_b.penalize(retry_after_ms=200)
        waiting_a = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        waiting_b = asyncio.create_task(
            account_b.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 200
        await sleeper.release()
        await waiting_b
        assert waiting_a.done() is False
        await until_parked(sleeper)
        assert sleeper.pending_ms == 2_800
        await _cancel(waiting_a)


@pytest.mark.asyncio
async def test_rate_limit_of_another_account_during_an_ip_ban_does_not_escalate(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        account_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        account_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        account_a.penalize(ip_ban=True)
        # 429 акаунта B, що прийшов під час бану, — той самий епізод: сходинка B не росте.
        account_b.penalize()
        account_b.penalize()
        waiting_b = asyncio.create_task(
            account_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 5_000
        await sleeper.release()
        await waiting_b
        account_b.penalize()
        again = asyncio.create_task(
            account_b.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await _cancel(again)


# ---------------------------------------------------------------- область IP за хостом Bybit (T3.11, рішення 0034)

_BAN = RateLimited("403 access too frequent", retry_after_ms=0, ip_ban=True)


def _ip_limit() -> RateLimited:
    breach = limit_breach_from_response(http_status=200, ret_code="10018", ret_msg="Exceeded the IP Rate Limit")
    assert breach is not None
    return breach


async def _parked(sleeper: ManualSleeper, task: asyncio.Task[None]) -> int:
    """Запит стоїть у паузі: повертає, скільки мс лімітер збирається чекати, і знімає запит."""
    await until_parked(sleeper)
    assert task.done() is False
    pending = sleeper.pending_ms
    assert pending is not None
    await _cancel(task)
    return pending


def test_public_host_of_every_private_host() -> None:
    # Публічні дані Demo — з mainnet (ТЗ §13); Testnet — свій ринок.
    assert dict(PUBLIC_HOST_FOR) == {
        BybitHost.MAINNET: BybitHost.MAINNET,
        BybitHost.DEMO: BybitHost.MAINNET,
        BybitHost.TESTNET: BybitHost.TESTNET,
    }
    assert {host.value for host in BybitHost} == {"api.bybit.com", "api-demo.bybit.com", "api-testnet.bybit.com"}


@pytest.mark.asyncio
async def test_ip_ban_from_testnet_does_not_hold_live_protection_or_mainnet_data(fake_clock: FakeClock) -> None:
    # Сценарій рев'ю T3.8: ліміт Testnet вичерпано з того самого IP (`pytest -m testnet`) → 403 Testnet.
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        live = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        testnet = limiter.for_account(ACCOUNT_B, host=BybitHost.TESTNET)
        await _call_limited(testnet, EndpointGroup.ORDER_CREATE, _BAN)
        await live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        await live.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        for task in (
            asyncio.create_task(testnet.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)),
            asyncio.create_task(
                limiter.for_public(BybitHost.TESTNET).acquire(
                    priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET
                )
            ),
            asyncio.create_task(testnet.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)),
        ):
            assert await _parked(sleeper, task) >= 5_000


@pytest.mark.asyncio
async def test_ip_ban_from_public_testnet_data_does_not_hold_live(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        await _call_limited(limiter.for_public(BybitHost.TESTNET), EndpointGroup.MARKET, _BAN)
        await limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET).acquire(
            priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP
        )
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        waiting = asyncio.create_task(
            limiter.for_account(ACCOUNT_B, host=BybitHost.TESTNET).acquire(
                priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP
            )
        )
        assert await _parked(sleeper, waiting) >= 5_000


@pytest.mark.asyncio
async def test_ip_ban_from_mainnet_stops_live_and_mainnet_data_only(fake_clock: FakeClock) -> None:
    # 403 від `api.bybit.com` зупиняє Live і публічні дані Demo/Live (обидва — mainnet), але не приватний
    # `api-demo` і не Testnet: якщо їхній IP теж забанено, вони отримають свій 403 і стануть на паузу самі.
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        live = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        demo = limiter.for_account(ACCOUNT_B, host=BybitHost.DEMO)
        testnet = limiter.for_account(ACCOUNT_C, host=BybitHost.TESTNET)
        await _call_limited(live, EndpointGroup.ORDER_CREATE, _BAN)
        await demo.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        await testnet.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        await limiter.for_public(BybitHost.TESTNET).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        for task in (
            asyncio.create_task(live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)),
            asyncio.create_task(
                mainnet(limiter).acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET)
            ),
            # Публічні дані Demo-акаунта — з mainnet, тож теж стоять.
            asyncio.create_task(demo.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)),
        ):
            assert await _parked(sleeper, task) >= 5_000


@pytest.mark.asyncio
async def test_ip_ban_from_demo_does_not_hold_live(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        live = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        demo = limiter.for_account(ACCOUNT_B, host=BybitHost.DEMO)
        await _call_limited(demo, EndpointGroup.TRADING_STOP, _BAN)
        await live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        # Публічні дані Demo йдуть на mainnet, а не на `api-demo`: бан `api-demo` їх не зупиняє.
        await demo.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        waiting = asyncio.create_task(
            demo.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        assert await _parked(sleeper, waiting) >= 5_000


@pytest.mark.asyncio
async def test_public_rate_limit_of_testnet_does_not_pause_mainnet_data(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        testnet_public = limiter.for_public(BybitHost.TESTNET)
        await _call_limited(testnet_public, EndpointGroup.MARKET, _limited_by("http_429"))
        await mainnet(limiter).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        waiting = asyncio.create_task(testnet_public.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        assert await _parked(sleeper, waiting) == 100

    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        await _call_limited(mainnet(limiter), EndpointGroup.MARKET, _limited_by("ret_code_10006"))
        await limiter.for_public(BybitHost.TESTNET).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)


@pytest.mark.asyncio
async def test_ip_limit_10018_pauses_its_host_with_backoff(fake_clock: FakeClock) -> None:
    # Рішення власника (2026-11-20): 10018 — експоненційний backoff усього хоста, без мінімуму бану (10 хв).
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        live_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        live_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        testnet = limiter.for_account(ACCOUNT_C, host=BybitHost.TESTNET)
        await _call_limited(live_a, EndpointGroup.ORDER_REALTIME, _ip_limit())
        # Інший хост не чекає.
        await testnet.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        await limiter.for_public(BybitHost.TESTNET).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        # IP-ліміт — подія хоста: стоїть і SL іншого акаунта того самого хоста, і публічні дані mainnet.
        for lane, group in (
            (live_b, EndpointGroup.TRADING_STOP),
            (mainnet(limiter), EndpointGroup.MARKET),
            (live_a, EndpointGroup.TRADING_STOP),
        ):
            task = asyncio.create_task(lane.acquire(priority=RequestPriority.PROTECTION, group=group))
            assert await _parked(sleeper, task) == 100
        # Ще одна 10018 (запит, що був у польоті) у межах тієї самої паузи — той самий епізод, сходинка не росте.
        live_b.penalize(ip_limit=True)
        waiting = asyncio.create_task(
            live_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await sleeper.release()
        await waiting
        # Повтор після паузи — довша пауза (сходинка хоста росте): 10018 знову — 200 мс.
        await _call_limited(live_a, EndpointGroup.ORDER_REALTIME, _ip_limit())
        waiting = asyncio.create_task(
            live_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        assert await _parked(sleeper, waiting) == 200


@pytest.mark.asyncio
async def test_success_on_the_host_resets_its_ip_backoff(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        live = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        await _call_limited(live, EndpointGroup.ORDER_REALTIME, _ip_limit())
        waiting = asyncio.create_task(
            live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        await sleeper.release()
        await waiting

        async def ok() -> int:
            return 1

        assert (
            await live.call(
                priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME, operation=ok, retry=False
            )
            == 1
        )
        await _call_limited(live, EndpointGroup.ORDER_REALTIME, _ip_limit())
        waiting = asyncio.create_task(
            live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        assert await _parked(sleeper, waiting) == 100


@pytest.mark.asyncio
async def test_ip_limit_and_ban_penalize_route_to_the_host(fake_clock: FakeClock) -> None:
    # Ручний шаблон `acquire` → 10018/403 → `penalize(ip_limit=/ip_ban=True)` — та сама область хоста.
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        live = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        testnet = limiter.for_account(ACCOUNT_B, host=BybitHost.TESTNET)
        testnet.penalize(ip_limit=True)
        limiter.for_public(BybitHost.TESTNET).penalize(ip_ban=True)
        await live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        waiting = asyncio.create_task(
            testnet.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        assert await _parked(sleeper, waiting) >= 5_000
        with pytest.raises(ValueError, match="ip_ban"):
            live.penalize(ip_ban=True, ip_limit=True)


@pytest.mark.asyncio
async def test_hosts_together_never_exceed_the_process_ip_share(fake_clock: FakeClock) -> None:
    # IP-вікно частки процесу одне на всі хости: окремість IP-лімітів хостів Bybit не підтверджена.
    sleeper = ManualSleeper(fake_clock)
    window = 1_000
    config = make_config(ip_requests=10, share_pct=50, ip_window_ms=window, groups=_PRIVATE_GROUPS)
    grants: list[int] = []
    async with opened(sleeper, config) as limiter:
        lanes: list[tuple[PublicRateLimiter | AccountRateLimiter, EndpointGroup]] = [
            (limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET), EndpointGroup.ORDER_REALTIME),
            (limiter.for_account(ACCOUNT_B, host=BybitHost.DEMO), EndpointGroup.ORDER_REALTIME),
            (limiter.for_account(ACCOUNT_C, host=BybitHost.TESTNET), EndpointGroup.ORDER_REALTIME),
            (mainnet(limiter), EndpointGroup.MARKET),
            (limiter.for_public(BybitHost.TESTNET), EndpointGroup.MARKET),
        ]
        for index in range(20):
            lane, group = lanes[index % len(lanes)]
            task = asyncio.create_task(lane.acquire(priority=RequestPriority.DATA, group=group))
            completed = False
            for _ in range(30):
                await asyncio.sleep(0)
                if task.done():
                    completed = True
                    break
                if sleeper.is_parked():
                    break
            if not completed:
                await sleeper.release()
            await task
            grants.append(monotonic_ms())
    assert len(grants) == 20
    for moment in grants:
        in_window = [grant for grant in grants if moment - window < grant <= moment]
        assert len(in_window) <= 5


@pytest.mark.asyncio
async def test_account_is_bound_to_one_host(fake_clock: FakeClock) -> None:
    # Один UID — один хост: та сама черга на двох хостах змішала б паузи Live і Testnet.
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        live = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        assert live.host is BybitHost.MAINNET
        assert limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET).host is BybitHost.MAINNET
        with pytest.raises(ValueError, match="хост"):
            limiter.for_account(ACCOUNT_A, host=BybitHost.TESTNET)
        with pytest.raises(TypeError, match="BybitHost"):
            limiter.for_account(ACCOUNT_B, host="api.bybit.com")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_public_queue_only_for_hosts_with_public_data(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config()) as limiter:
        assert limiter.for_public(BybitHost.TESTNET).host is BybitHost.TESTNET
        # Публічні дані Demo беруться з mainnet (ТЗ §13): публічної черги `api-demo` немає.
        with pytest.raises(ValueError, match="api-demo"):
            limiter.for_public(BybitHost.DEMO)
        with pytest.raises(TypeError, match="BybitHost"):
            limiter.for_public("api.bybit.com")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_protection_of_another_host_passes_a_queued_protection_of_a_banned_host(fake_clock: FakeClock) -> None:
    # SL Testnet уже стоїть у черзі під час бану Testnet (лімітер спить до кінця бану) — SL Live проходить одразу.
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        testnet = limiter.for_account(ACCOUNT_A, host=BybitHost.TESTNET)
        live = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        await _call_limited(testnet, EndpointGroup.ORDER_CREATE, _BAN)
        queued = asyncio.create_task(
            testnet.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms is not None
        assert sleeper.pending_ms >= 5_000
        before = monotonic_ms()
        await live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert monotonic_ms() == before
        assert queued.done() is False
        await _cancel(queued)


@pytest.mark.asyncio
async def test_in_flight_success_does_not_reset_the_host_backoff(fake_clock: FakeClock) -> None:
    # Відповідь на запит, виданий ще до 10018, — не доказ, що IP хоста розвантажився: сходинка хоста не скидається
    # (рев'ю T3.11). Інакше backoff 10018 ніколи б не ріс і хост ризикував би баном.
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        live_a = limiter.for_account(ACCOUNT_A, host=BybitHost.MAINNET)
        live_b = limiter.for_account(ACCOUNT_B, host=BybitHost.MAINNET)
        gates = [asyncio.Event(), asyncio.Event()]

        def slow(gate: asyncio.Event) -> Callable[[], Awaitable[int]]:
            async def operation() -> int:
                await gate.wait()
                return 1

            return operation

        early = [
            asyncio.create_task(
                live_a.call(
                    priority=RequestPriority.RECONCILE,
                    group=EndpointGroup.ORDER_REALTIME,
                    operation=slow(gate),
                    retry=False,
                )
            )
            for gate in gates
        ]
        for _ in range(20):
            await asyncio.sleep(0)
        await _call_limited(live_b, EndpointGroup.ORDER_REALTIME, _ip_limit())
        # Відповідь у польоті приходить під час паузи хоста.
        gates[0].set()
        assert await early[0] == 1
        waiting = asyncio.create_task(
            live_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await sleeper.release()
        await waiting
        # І після паузи — запит, виданий до епізоду.
        gates[1].set()
        assert await early[1] == 1
        await _call_limited(live_a, EndpointGroup.ORDER_REALTIME, _ip_limit())
        waiting = asyncio.create_task(
            live_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        assert await _parked(sleeper, waiting) == 200
