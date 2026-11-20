"""Rate limiter процесу: пріоритети, частка IP, 429, заголовки Bybit (ТЗ §6.5, T1.2).

Час — `FakeClock` (autouse). Очікування лімітера паркується в `ManualSleeper` і зрушує годинник лише
коли тест відпускає паузу; скасована пауза час не рухає.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Mapping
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
    STARVATION_MS,
    UID_WINDOW_MS,
    AccountRateLimiter,
    EndpointGroup,
    GroupLimit,
    Jitter,
    LimitSnapshot,
    ProcessRole,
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
    await limiter.acquire(priority=priority, group=group)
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
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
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
        account = limiter.for_account(ACCOUNT_A)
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
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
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
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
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
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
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
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        order.append(index)

    async with opened(sleeper, config) as limiter:
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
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
            task = asyncio.create_task(limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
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
            await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        waiting = asyncio.create_task(limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        assert waiting.done() is False
        await limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET)
        assert waiting.done() is False
        await _cancel(waiting)


@pytest.mark.asyncio
async def test_worker_cannot_spend_a_private_bucket(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(role=ProcessRole.WORKER, share_pct=30)
    async with opened(sleeper, config) as limiter:
        with pytest.raises(ValueError, match="приватна група"):
            await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)


@pytest.mark.asyncio
async def test_cancelled_wait_does_not_spend_a_token(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=5_000)
    async with opened(sleeper, config) as limiter:
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        waiting = asyncio.create_task(limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        await _cancel(waiting)
        again = asyncio.create_task(limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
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
            limiter.call(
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
            await limiter.call(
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
            limiter.call(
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
            await limiter.call(
                priority=RequestPriority.PROTECTION,
                group=EndpointGroup.MARKET,
                operation=operation,
                retry=False,
            )
        assert exc.value.ip_ban is True
        waiting = asyncio.create_task(limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET))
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
            limiter.call(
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
        account = limiter.for_account(ACCOUNT_A)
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
        account = limiter.for_account(ACCOUNT_A)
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
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        assert waiting.done() is False
        await _cancel(waiting)


def test_limit_breach_classification() -> None:
    banned = limit_breach_from_response(http_status=403, ret_msg="403, access too frequent")
    assert banned is not None
    assert banned.ip_ban is True
    limited = limit_breach_from_response(http_status=200, ret_code=10006, retry_after_ms=250)
    assert limited is not None
    assert (limited.ip_ban, limited.retry_after_ms) == (False, 250)
    assert limit_breach_from_response(http_status=429) is not None
    # Інший 403 — не ліміт (може бути авторизація).
    assert limit_breach_from_response(http_status=403, ret_msg="invalid api key") is None
    assert limit_breach_from_response(http_status=400, ret_code="10001") is None


@pytest.mark.asyncio
async def test_closed_limiter_rejects_new_acquire(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    limiter = RateLimiter(make_config(), sleeper=sleeper.sleep, jitter=_min_jitter)
    await limiter.aclose()
    with pytest.raises(RateLimiterError):
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)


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
            limiter.penalize()
        waiting = asyncio.create_task(limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        first = sleeper.pending_ms
        assert first == 100
        await sleeper.release()
        await waiting
        limiter.penalize()
        again = asyncio.create_task(limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        assert sleeper.pending_ms == 200
        await _cancel(again)


@pytest.mark.asyncio
async def test_header_reset_beyond_the_window_holds_the_group_at_most_one_window(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # UID-вікно 1 с. Reset на 45 с уперед — зсув годинника біржі або сміття в заголовку: SL не чекає 45 с.
    groups = {EndpointGroup.TRADING_STOP: GroupLimit(10, UID_WINDOW_MS)}
    async with opened(sleeper, make_config(groups=groups)) as limiter:
        account = limiter.for_account(ACCOUNT_A)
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
            await limiter.call(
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
    limiter.penalize(retry_after_ms=1_000)
    with pytest.raises(ValueError, match="retry_after_ms"):
        limiter.penalize(retry_after_ms=-1)


@pytest.mark.asyncio
async def test_retry_after_is_capped_by_backoff(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(backoff_cap_ms=60_000, ip_ban_ms=5_000)
    async with opened(sleeper, config) as limiter:
        limiter.penalize(retry_after_ms=86_400_000)
        waiting = asyncio.create_task(limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.MARKET))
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


async def _call_limited(lane: RateLimiter | AccountRateLimiter, group: EndpointGroup, exc: RateLimited) -> None:
    async def operation() -> None:
        raise exc

    with pytest.raises(RateLimited):
        await lane.call(priority=RequestPriority.PROTECTION, group=group, operation=operation, retry=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["http_429", "ret_code_10006"])
async def test_rate_limit_of_one_account_does_not_hold_protection_of_another(fake_clock: FakeClock, kind: str) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
        await _call_limited(account_a, EndpointGroup.ORDER_CREATE, _limited_by(kind))
        held = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        # Пауза акаунта A — уся його черга, включно з його SL (ТЗ §6.5).
        assert sleeper.pending_ms == 100
        # SL акаунта B і публічні дані не чекають паузи A.
        await account_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        assert held.done() is False
        await _cancel(held)


@pytest.mark.asyncio
async def test_ip_ban_of_one_account_stops_every_account_and_public_data(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
        await _call_limited(
            account_a, EndpointGroup.ORDER_CREATE, RateLimited("403 access too frequent", retry_after_ms=0, ip_ban=True)
        )
        for lane, group in (
            (account_b, EndpointGroup.TRADING_STOP),
            (limiter, EndpointGroup.MARKET),
            (account_a, EndpointGroup.TRADING_STOP),
        ):
            waiting = asyncio.create_task(lane.acquire(priority=RequestPriority.PROTECTION, group=group))
            await until_parked(sleeper)
            assert sleeper.pending_ms is not None
            assert sleeper.pending_ms >= 5_000
            assert waiting.done() is False
            await _cancel(waiting)


@pytest.mark.asyncio
async def test_ip_ban_from_public_data_stops_accounts(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    config = make_config(groups=_PRIVATE_GROUPS, ip_ban_ms=5_000, backoff_cap_ms=60_000)
    async with opened(sleeper, config) as limiter:
        await _call_limited(limiter, EndpointGroup.MARKET, RateLimited("403", retry_after_ms=None, ip_ban=True))
        waiting = asyncio.create_task(
            limiter.for_account(ACCOUNT_A).acquire(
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
        await _call_limited(limiter, EndpointGroup.MARKET, _limited_by("http_429"))
        public = asyncio.create_task(limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        await limiter.for_account(ACCOUNT_A).acquire(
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
        account_a = limiter.for_account(ACCOUNT_A)
        await _call_limited(account_a, EndpointGroup.MARKET, _limited_by("http_429"))
        public = asyncio.create_task(limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        await account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert public.done() is False
        await _cancel(public)

    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        await _call_limited(account_a, EndpointGroup.ORDER_CREATE, _limited_by("ret_code_10006"))
        await account_a.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)


@pytest.mark.asyncio
async def test_backoff_steps_are_counted_per_account(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
        account_a.penalize()
        first = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await sleeper.release()
        await first
        # Другий епізод A — сходинка росте (200), поки A стоїть, B отримує свою першу сходинку (100).
        account_a.penalize()
        account_b.penalize()
        waiting_b = asyncio.create_task(
            account_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await sleeper.release()
        await waiting_b
        waiting_a = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100  # 200 мс паузи A, 100 з них уже минули
        await _cancel(waiting_a)


@pytest.mark.asyncio
async def test_success_of_one_account_does_not_reset_the_backoff_of_another(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
        account_a.penalize()
        first = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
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
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 200
        await _cancel(second)


@pytest.mark.asyncio
async def test_protection_of_one_account_beats_queued_data_of_another(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    # IP-місткість процесу 1: обидва акаунти ділять одне вікно, порядок вирішує пріоритет.
    config = make_config(ip_requests=2, share_pct=50, ip_window_ms=1_000, groups=_PRIVATE_GROUPS)
    order: list[str] = []
    async with opened(sleeper, config) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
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
        lanes: list[tuple[RateLimiter | AccountRateLimiter, EndpointGroup]] = [
            (limiter.for_account(ACCOUNT_A), EndpointGroup.ORDER_REALTIME),
            (limiter.for_account(ACCOUNT_B), EndpointGroup.ORDER_REALTIME),
            (limiter, EndpointGroup.MARKET),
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
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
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
        first = limiter.for_account(ACCOUNT_A)
        second = limiter.for_account(uuid.UUID(str(ACCOUNT_A)))
        assert first.account_id == ACCOUNT_A
        await first.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        waiting = asyncio.create_task(second.acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE))
        await until_parked(sleeper)
        assert waiting.done() is False
        await limiter.for_account(ACCOUNT_B).acquire(priority=RequestPriority.DATA, group=EndpointGroup.ORDER_CREATE)
        await _cancel(waiting)
        # Пауза через один дескриптор — пауза акаунта, а не дескриптора.
        second.penalize()
        paused = asyncio.create_task(
            first.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        assert paused.done() is False
        await _cancel(paused)


@pytest.mark.asyncio
@pytest.mark.parametrize("role", [ProcessRole.WORKER, ProcessRole.COLLECTOR])
async def test_only_the_trading_process_has_account_queues(fake_clock: FakeClock, role: ProcessRole) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(role=role, share_pct=20)) as limiter:
        with pytest.raises(ValueError, match="торгового процесу"):
            limiter.for_account(ACCOUNT_A)


@pytest.mark.asyncio
async def test_account_id_must_be_a_uuid(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper) as limiter:
        with pytest.raises(TypeError, match="UUID"):
            limiter.for_account(str(ACCOUNT_A))  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_process_queue_refuses_private_groups_without_an_account(fake_clock: FakeClock) -> None:
    # Приватний запит без акаунта став би в спільну чергу: 429 одного UID зупинив би SL іншого.
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        with pytest.raises(ValueError, match="for_account"):
            await limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        with pytest.raises(ValueError, match="for_account"):
            limiter.observe(EndpointGroup.TRADING_STOP, LimitSnapshot(limit=10, remaining=1, reset_ts_ms=now_ms()))


@pytest.mark.asyncio
async def test_account_queue_of_a_closed_limiter_refuses(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    limiter = RateLimiter(make_config(groups=_PRIVATE_GROUPS), sleeper=sleeper.sleep, jitter=_min_jitter)
    account = limiter.for_account(ACCOUNT_A)
    await limiter.aclose()
    with pytest.raises(RateLimiterError):
        await account.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
    account.penalize(retry_after_ms=1_000)


@pytest.mark.asyncio
async def test_account_penalize_routes_public_group_to_the_public_queue(fake_clock: FakeClock) -> None:
    # Шаблон `acquire(MARKET)` → 429 → `account.penalize(group=MARKET)` не зупиняє SL акаунта.
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        account_a.penalize(group=EndpointGroup.MARKET)
        public = asyncio.create_task(account_a.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET))
        await until_parked(sleeper)
        await account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert public.done() is False
        await _cancel(public)
        account_a.penalize(group=EndpointGroup.TRADING_STOP)
        held = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.ORDER_CREATE)
        )
        await until_parked(sleeper)
        assert held.done() is False
        await _cancel(held)


@pytest.mark.asyncio
async def test_two_paused_accounts_wake_on_the_shorter_pause(fake_clock: FakeClock) -> None:
    sleeper = ManualSleeper(fake_clock)
    async with opened(sleeper, make_config(groups=_PRIVATE_GROUPS)) as limiter:
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
        account_a.penalize(retry_after_ms=3_000)
        account_b.penalize(retry_after_ms=200)
        waiting_a = asyncio.create_task(
            account_a.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        waiting_b = asyncio.create_task(
            account_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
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
        account_a = limiter.for_account(ACCOUNT_A)
        account_b = limiter.for_account(ACCOUNT_B)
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
            account_b.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        )
        await until_parked(sleeper)
        assert sleeper.pending_ms == 100
        await _cancel(again)
