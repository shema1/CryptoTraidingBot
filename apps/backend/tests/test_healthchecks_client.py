"""HTTP-клієнт dead-man's switch (`app/core/healthchecks.py`, T5.7): успіх лише 2xx, URL ніколи не назовні."""

from __future__ import annotations

import asyncio

import pytest
from aiohttp import web
from pydantic import SecretStr

from app.core.healthchecks import AiohttpHeartbeatTransport, HeartbeatClient, HeartbeatError

pytestmark = pytest.mark.asyncio

URL = "https://hc.example.invalid/ping/00000000-test-only-heartbeat"


class _Transport:
    def __init__(self, reply: int | BaseException | str = 200) -> None:
        self.reply = reply
        self.urls: list[str] = []
        self.closed = False

    async def get(self, url: str) -> int:
        self.urls.append(url)
        if self.reply == "hang":
            await asyncio.Event().wait()
        if isinstance(self.reply, BaseException):
            raise self.reply
        assert isinstance(self.reply, int)
        return self.reply

    async def aclose(self) -> None:
        self.closed = True


def _client(transport: _Transport, timeout_s: float = 1.0) -> HeartbeatClient:
    return HeartbeatClient(url=SecretStr(URL), transport=transport, timeout_s=timeout_s)


def _assert_no_url(error: BaseException) -> None:
    assert "heartbeat" not in str(error)
    assert "hc.example" not in str(error)
    # URL не має потрапити й у трасування через `__cause__` / `__context__`.
    assert error.__cause__ is None
    assert error.__context__ is None


@pytest.mark.parametrize("status", [200, 201, 204])
async def test_ping_succeeds_on_2xx(status: int) -> None:
    transport = _Transport(status)
    await _client(transport).ping()
    assert transport.urls == [URL]


@pytest.mark.parametrize("status", [301, 302, 404, 429, 500, 503])
async def test_non_2xx_is_a_failure_without_the_url(status: int) -> None:
    with pytest.raises(HeartbeatError, match=str(status)) as caught:
        await _client(_Transport(status)).ping()
    _assert_no_url(caught.value)


async def test_transport_error_carries_only_its_type() -> None:
    with pytest.raises(HeartbeatError, match="OSError") as caught:
        await _client(_Transport(OSError(f"cannot connect to {URL}"))).ping()
    _assert_no_url(caught.value)


async def test_hanging_server_is_cut_by_the_timeout() -> None:
    with pytest.raises(HeartbeatError, match="TimeoutError"):
        await _client(_Transport("hang"), timeout_s=0.01).ping()


async def test_cancel_is_not_swallowed() -> None:
    task = asyncio.create_task(_client(_Transport("hang"), timeout_s=60).ping())
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_aclose_closes_the_transport() -> None:
    transport = _Transport()
    await _client(transport).aclose()
    assert transport.closed


async def test_real_transport_does_not_follow_redirects() -> None:
    # Локальний сервер на 127.0.0.1: секретний URL не має піти за `Location`.
    seen: list[str] = []

    async def handle(request: web.Request) -> web.Response:
        seen.append(request.path)
        if request.path == "/moved":
            raise web.HTTPFound("/elsewhere")
        return web.Response(text="OK")

    app = web.Application()
    app.router.add_get("/{name}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    transport = AiohttpHeartbeatTransport()
    try:
        port = runner.addresses[0][1]
        assert await transport.get(f"http://127.0.0.1:{port}/ok") == 200
        assert await transport.get(f"http://127.0.0.1:{port}/moved") == 302
        assert seen == ["/ok", "/moved"]
    finally:
        await transport.aclose()
        await runner.cleanup()
