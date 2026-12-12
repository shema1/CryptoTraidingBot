"""Клієнт публічного архіву угод (T2.26): URL, коди відповідей, лімітер, потік тіла. Мережа — лише 127.0.0.1."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import TypeVar

import pytest
import pytest_asyncio
from aiohttp import web

from app.core.clock import FakeClock
from app.exchange.bybit import BybitAdapter, ExchangeMode
from app.exchange.errors import AdapterConfigError, ExchangeUnavailable, RateLimited
from app.exchange.rate_limit import (
    BybitHost,
    EndpointGroup,
    ProcessRole,
    PublicRateLimiter,
    RateLimitConfig,
    RateLimiter,
    RequestPriority,
)
from app.exchange.trade_archive import ArchiveDayMissing, TradeArchiveClient, archive_day_name

DAY_MS = 1_634_256_000_000  # 2021-10-15T00:00:00Z
_R = TypeVar("_R")


class SpyLimiter(PublicRateLimiter):
    """Справжня публічна черга з журналом викликів; пауза — фейковий годинник."""

    def __init__(self, clock: FakeClock, *, host: BybitHost = BybitHost.MAINNET, max_attempts: int = 3) -> None:
        async def sleep(ms: int) -> None:
            if ms > 0:
                clock.advance(ms)
            await asyncio.sleep(0)

        core = RateLimiter(
            RateLimitConfig(
                role=ProcessRole.WORKER,
                share_pct=50,
                backoff_base_ms=1,
                backoff_cap_ms=10,
                ip_ban_ms=10,
                max_attempts=max_attempts,
            ),
            sleeper=sleep,
            jitter=lambda low, _high: low,
        )
        super().__init__(core, host)
        self.calls: list[tuple[RequestPriority, EndpointGroup, bool]] = []

    async def call(
        self,
        *,
        priority: RequestPriority,
        group: EndpointGroup,
        operation: Callable[[], Awaitable[_R]],
        retry: bool,
        weight: int = 1,
    ) -> _R:
        self.calls.append((priority, group, retry))
        return await super().call(priority=priority, group=group, operation=operation, retry=retry, weight=weight)


class Server:
    """Локальний архів: `replies` — черга (статус, тіло) на кожен запит; порожня черга — 200 з `body`."""

    def __init__(self, body: bytes = b"") -> None:
        self.body = body
        self.replies: list[tuple[int, bytes]] = []
        self.paths: list[str] = []
        self.encodings: list[str | None] = []
        self.origin = ""
        self._runner: web.AppRunner | None = None

    async def __aenter__(self) -> Server:
        async def handle(request: web.Request) -> web.StreamResponse:
            self.paths.append(request.path)
            self.encodings.append(request.headers.get("Accept-Encoding"))
            status, body = self.replies.pop(0) if self.replies else (200, self.body)
            return web.Response(status=status, body=body, headers={"Retry-After": "0"} if status == 429 else None)

        app = web.Application()
        app.router.add_get("/{tail:.*}", handle)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        self.origin = f"http://127.0.0.1:{self._runner.addresses[0][1]}"
        return self

    async def __aexit__(self, *_exc: object) -> None:
        assert self._runner is not None
        await self._runner.cleanup()


async def _read(client: TradeArchiveClient, raw_symbol: str = "BTCUSDT", day_ms: int = DAY_MS) -> bytes:
    async with client.open_day(raw_symbol, day_ms) as chunks:
        return b"".join([chunk async for chunk in chunks])


@pytest_asyncio.fixture
async def archive_client(fake_clock: FakeClock) -> AsyncIterator[tuple[TradeArchiveClient, SpyLimiter, Server]]:
    limiter = SpyLimiter(fake_clock)
    async with Server() as server:
        client = TradeArchiveClient(limiter, origin=server.origin, chunk_bytes=7)
        try:
            yield client, limiter, server
        finally:
            await client.aclose()


def test_day_name_is_the_exchange_symbol_and_utc_date() -> None:
    assert archive_day_name("BTCUSDT", DAY_MS) == "BTCUSDT/BTCUSDT2021-10-15.csv.gz"
    assert archive_day_name("1000PEPEUSDT", 1_767_139_200_000) == "1000PEPEUSDT/1000PEPEUSDT2025-12-31.csv.gz"


@pytest.mark.parametrize("raw_symbol", ["BTC/USDT:USDT", "btcusdt", "", "BTC USDT", "../x"])
def test_day_name_rejects_a_non_exchange_symbol(raw_symbol: str) -> None:
    with pytest.raises(ValueError, match="raw_symbol"):
        archive_day_name(raw_symbol, DAY_MS)


@pytest.mark.parametrize("day_ms", [DAY_MS + 1, -86_400_000, True])
def test_day_name_rejects_a_day_that_is_not_a_utc_midnight(day_ms: int) -> None:
    with pytest.raises(ValueError, match="day_ms"):
        archive_day_name("BTCUSDT", day_ms)


def test_client_is_only_for_the_mainnet_public_queue(fake_clock: FakeClock) -> None:
    with pytest.raises(ValueError, match="mainnet"):
        TradeArchiveClient(SpyLimiter(fake_clock, host=BybitHost.TESTNET))
    with pytest.raises(TypeError, match="PublicRateLimiter"):
        TradeArchiveClient(object())  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_body_streams_whole_through_one_data_token(
    archive_client: tuple[TradeArchiveClient, SpyLimiter, Server],
) -> None:
    client, limiter, server = archive_client
    server.body = bytes(range(256)) * 3

    assert await _read(client) == server.body
    assert server.paths == ["/trading/BTCUSDT/BTCUSDT2021-10-15.csv.gz"]
    # gzip-файл не має розпаковувати ні CDN, ні aiohttp: розбір — у `order_flow`.
    assert server.encodings == ["identity"]
    assert limiter.calls == [(RequestPriority.DATA, EndpointGroup.MARKET, True)]


@pytest.mark.asyncio
async def test_missing_day_is_its_own_error_and_not_retried(
    archive_client: tuple[TradeArchiveClient, SpyLimiter, Server],
) -> None:
    client, _limiter, server = archive_client
    server.replies = [(404, b"<Error>NoSuchKey</Error>")]

    with pytest.raises(ArchiveDayMissing) as missing:
        await _read(client)
    assert missing.value.url.endswith("/trading/BTCUSDT/BTCUSDT2021-10-15.csv.gz")
    assert len(server.paths) == 1


@pytest.mark.asyncio
async def test_429_is_retried_by_the_limiter(archive_client: tuple[TradeArchiveClient, SpyLimiter, Server]) -> None:
    client, _limiter, server = archive_client
    server.body = b"payload"
    server.replies = [(429, b""), (429, b"")]

    assert await _read(client) == b"payload"
    assert len(server.paths) == 3


@pytest.mark.asyncio
async def test_429_beyond_the_limiter_attempts_surfaces_as_rate_limited(fake_clock: FakeClock) -> None:
    async with Server() as server:
        server.replies = [(429, b"")] * 3
        client = TradeArchiveClient(SpyLimiter(fake_clock, max_attempts=2), origin=server.origin)
        try:
            with pytest.raises(RateLimited):
                await _read(client)
        finally:
            await client.aclose()
    assert len(server.paths) == 2


@pytest.mark.parametrize("status", [403, 500, 503])
@pytest.mark.asyncio
async def test_other_status_is_unavailable(status: int, fake_clock: FakeClock) -> None:
    async with Server() as server:
        server.replies = [(status, b"")] * 5
        client = TradeArchiveClient(SpyLimiter(fake_clock, max_attempts=1), origin=server.origin)
        try:
            with pytest.raises(ExchangeUnavailable, match=f"HTTP {status}"):
                await _read(client)
        finally:
            await client.aclose()


@pytest.mark.asyncio
async def test_unreachable_host_is_unavailable(fake_clock: FakeClock) -> None:
    async with Server() as server:
        origin = server.origin
    # Сервер уже зупинено: порт закрито, з'єднання відхиляється.
    client = TradeArchiveClient(SpyLimiter(fake_clock, max_attempts=1), origin=origin)
    try:
        with pytest.raises(ExchangeUnavailable):
            await _read(client)
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_closed_client_refuses(archive_client: tuple[TradeArchiveClient, SpyLimiter, Server]) -> None:
    client, _limiter, server = archive_client
    await client.aclose()
    await client.aclose()
    with pytest.raises(ExchangeUnavailable, match="закрито"):
        await _read(client)
    assert server.paths == []


@pytest.mark.asyncio
async def test_adapter_maps_the_canonical_symbol_and_builds_no_client_off_mainnet(fake_clock: FakeClock) -> None:
    async with Server(b"day") as server:
        adapter = BybitAdapter(mode=ExchangeMode.DEMO, limiter=SpyLimiter(fake_clock))
        try:
            opened = adapter.open_trade_archive_day(symbol="BTC/USDT:USDT", day_ms=DAY_MS)
            # Клієнт збудовано з черги адаптера; мережі ще не було. Далі — лише локальний origin, не public.bybit.com.
            assert isinstance(adapter._trade_archive, TradeArchiveClient)
            adapter._trade_archive = TradeArchiveClient(SpyLimiter(fake_clock), origin=server.origin)
            opened = adapter.open_trade_archive_day(symbol="BTC/USDT:USDT", day_ms=DAY_MS)
            async with opened as chunks:
                assert b"".join([chunk async for chunk in chunks]) == b"day"
            assert server.paths == ["/trading/BTCUSDT/BTCUSDT2021-10-15.csv.gz"]
            with pytest.raises(ValueError, match="канонічним"):
                adapter.open_trade_archive_day(symbol="BTCUSDT", day_ms=DAY_MS)
        finally:
            await adapter.aclose()

    testnet = BybitAdapter(mode=ExchangeMode.TESTNET, limiter=SpyLimiter(fake_clock, host=BybitHost.TESTNET))
    try:
        with pytest.raises(AdapterConfigError, match="mainnet"):
            testnet.open_trade_archive_day(symbol="BTC/USDT:USDT", day_ms=DAY_MS)
        assert testnet._trade_archive is None
    finally:
        await testnet.aclose()
