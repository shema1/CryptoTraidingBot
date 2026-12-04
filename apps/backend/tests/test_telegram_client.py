"""Клієнт Telegram Bot API (`app/core/telegram.py`, T5.6): запит, відповіді, збої, токен не витікає."""

from __future__ import annotations

import asyncio
import traceback
from collections.abc import Awaitable, Callable, Mapping

import aiohttp
import pytest
from aiohttp import web
from pydantic import SecretStr

from app.core.telegram import (
    TELEGRAM_API_BASE,
    TELEGRAM_TEXT_LIMIT,
    AiohttpTelegramTransport,
    Button,
    HttpReply,
    TelegramClient,
    TelegramError,
    TelegramRejected,
    TelegramRetryAfter,
    TelegramUnavailable,
    truncate_text,
)

TOKEN = "123456789:AAExampleExampleExampleExample_-1234"  # noqa: S105 — вигаданий токен
CHAT_ID = "-1001234567890"


class FakeTransport:
    """Записує запити; відповідь або виняток задає тест."""

    def __init__(self, reply: HttpReply | BaseException | None = None) -> None:
        self.reply = reply if reply is not None else HttpReply(200, {"ok": True, "result": {"message_id": 7}})
        self.calls: list[tuple[str, dict[str, object]]] = []
        self.closed = False

    async def post(self, url: str, payload: Mapping[str, object]) -> HttpReply:
        self.calls.append((url, dict(payload)))
        if isinstance(self.reply, BaseException):
            raise self.reply
        return self.reply

    async def aclose(self) -> None:
        self.closed = True


class HangingTransport(FakeTransport):
    async def post(self, url: str, payload: Mapping[str, object]) -> HttpReply:
        await asyncio.Event().wait()
        raise AssertionError("не досяжно")


def _client(transport: FakeTransport, *, timeout_s: float = 5.0) -> TelegramClient:
    return TelegramClient(token=SecretStr(TOKEN), chat_id=CHAT_ID, transport=transport, timeout_s=timeout_s)


@pytest.mark.asyncio
async def test_send_message_posts_plain_text_to_the_configured_chat() -> None:
    transport = FakeTransport()

    message_id = await _client(transport).send_message("<b>привіт</b> *_[")

    assert message_id == 7
    url, payload = transport.calls[0]
    assert url == f"{TELEGRAM_API_BASE}/bot{TOKEN}/sendMessage"
    assert payload["chat_id"] == CHAT_ID
    # Без parse_mode: текст подій не може зламати чи підмінити розмітку.
    assert payload["text"] == "<b>привіт</b> *_["
    assert "parse_mode" not in payload
    assert payload["link_preview_options"] == {"is_disabled": True}


@pytest.mark.asyncio
async def test_send_message_truncates_long_text() -> None:
    transport = FakeTransport()

    await _client(transport).send_message("я" * 10_000)

    text = transport.calls[0][1]["text"]
    assert isinstance(text, str)
    assert len(text.encode("utf-16-le")) // 2 <= TELEGRAM_TEXT_LIMIT
    assert text.endswith("…")


@pytest.mark.parametrize("text", ["a" * 5000, "😀" * 3000, "a" * TELEGRAM_TEXT_LIMIT, "коротко", ""])
def test_truncate_text_counts_utf16_units(text: str) -> None:
    result = truncate_text(text)
    assert len(result.encode("utf-16-le")) // 2 <= TELEGRAM_TEXT_LIMIT
    if len(text.encode("utf-16-le")) // 2 <= TELEGRAM_TEXT_LIMIT:
        assert result == text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        (HttpReply(429, {"ok": False, "error_code": 429, "parameters": {"retry_after": 17}}), 17),
        (HttpReply(429, {"ok": False, "error_code": 429}), 30),
        (HttpReply(429, None), 30),
        (HttpReply(429, {"ok": False, "parameters": {"retry_after": "x"}}), 30),
        (HttpReply(429, {"ok": False, "parameters": {"retry_after": -5}}), 30),
    ],
)
async def test_flood_limit_carries_retry_after(reply: HttpReply, expected: int) -> None:
    with pytest.raises(TelegramRetryAfter) as caught:
        await _client(FakeTransport(reply)).send_message("x")
    assert caught.value.retry_after_s == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply",
    [
        HttpReply(500, None),
        HttpReply(502, "<html>bad gateway</html>"),
        HttpReply(200, None),
        HttpReply(200, "ok"),
        HttpReply(200, {"ok": True}),
        HttpReply(200, {"ok": True, "result": {"message_id": "7"}}),
        HttpReply(301, None),
    ],
)
async def test_server_errors_and_broken_replies_are_unavailable(reply: HttpReply) -> None:
    with pytest.raises(TelegramUnavailable):
        await _client(FakeTransport(reply)).send_message("x")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 401, 403, 404])
async def test_client_errors_are_rejected(status: int) -> None:
    reply = HttpReply(status, {"ok": False, "error_code": status, "description": "Bad Request: chat not found"})

    with pytest.raises(TelegramRejected) as caught:
        await _client(FakeTransport(reply)).send_message("x")

    assert caught.value.status == status
    assert "chat not found" in caught.value.description


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        aiohttp.ClientConnectionError(f"cannot connect to {TELEGRAM_API_BASE}/bot{TOKEN}/sendMessage"),
        aiohttp.ClientPayloadError(f"bot{TOKEN}"),
        TimeoutError(),
        OSError(f"bot{TOKEN}"),
        RuntimeError(f"url={TELEGRAM_API_BASE}/bot{TOKEN}"),
    ],
)
async def test_transport_failures_are_unavailable_and_never_carry_the_token(failure: BaseException) -> None:
    with pytest.raises(TelegramUnavailable) as caught:
        await _client(FakeTransport(failure)).send_message("x")

    rendered = "".join(traceback.format_exception(caught.value))
    assert TOKEN not in rendered
    assert TOKEN not in repr(caught.value)
    assert caught.value.__suppress_context__ or caught.value.__context__ is None


@pytest.mark.asyncio
async def test_rejection_description_does_not_echo_the_token() -> None:
    reply = HttpReply(404, {"ok": False, "description": f"Not Found: /bot{TOKEN}/sendMessage"})

    with pytest.raises(TelegramRejected) as caught:
        await _client(FakeTransport(reply)).send_message("x")

    assert TOKEN not in str(caught.value)
    assert TOKEN not in caught.value.description


@pytest.mark.asyncio
async def test_hanging_request_is_cut_by_the_timeout() -> None:
    async with asyncio.timeout(2):
        with pytest.raises(TelegramUnavailable):
            await _client(HangingTransport(), timeout_s=0.05).send_message("x")


@pytest.mark.asyncio
async def test_cancellation_is_not_swallowed() -> None:
    task = asyncio.create_task(_client(HangingTransport(), timeout_s=30).send_message("x"))
    await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


def test_all_errors_share_a_base() -> None:
    for kind in (TelegramUnavailable, TelegramRetryAfter, TelegramRejected):
        assert issubclass(kind, TelegramError)


@pytest.mark.asyncio
async def test_client_repr_hides_the_token_and_close_closes_transport() -> None:
    transport = FakeTransport()
    client = _client(transport)

    assert TOKEN not in repr(client)
    await client.aclose()
    assert transport.closed


# ------------------------------------------------------------------ справжній транспорт на локальному сервері


async def _serve(
    handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
) -> tuple[web.AppRunner, str]:
    app = web.Application()
    app.router.add_post("/{tail:.*}", handler)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    return runner, f"http://127.0.0.1:{port}"


@pytest.mark.asyncio
async def test_aiohttp_transport_sends_json_and_reads_the_reply() -> None:
    seen: list[tuple[str, object]] = []

    async def handler(request: web.Request) -> web.Response:
        seen.append((request.path, await request.json()))
        return web.json_response({"ok": True, "result": {"message_id": 3}})

    runner, base = await _serve(handler)
    client = TelegramClient(token=SecretStr(TOKEN), chat_id=CHAT_ID, base_url=base)
    try:
        assert await client.send_message("привіт") == 3
    finally:
        await client.aclose()
        await runner.cleanup()

    path, body = seen[0]
    assert path == f"/bot{TOKEN}/sendMessage"
    assert isinstance(body, dict)
    assert body["text"] == "привіт"


@pytest.mark.asyncio
async def test_aiohttp_transport_does_not_follow_redirects() -> None:
    paths: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        paths.append(request.path)
        raise web.HTTPFound(location="/elsewhere")

    runner, base = await _serve(handler)
    transport = AiohttpTelegramTransport()
    try:
        reply = await transport.post(f"{base}/bot{TOKEN}/sendMessage", {"a": 1})
    finally:
        await transport.aclose()
        await runner.cleanup()

    assert reply.status == 302
    assert paths == [f"/bot{TOKEN}/sendMessage"]


@pytest.mark.asyncio
async def test_aiohttp_transport_returns_none_body_for_non_json() -> None:
    async def handler(request: web.Request) -> web.Response:
        return web.Response(status=502, text="<html>", content_type="text/html")

    runner, base = await _serve(handler)
    transport = AiohttpTelegramTransport()
    try:
        reply = await transport.post(f"{base}/x", {})
    finally:
        await transport.aclose()
        await runner.cleanup()

    assert reply == HttpReply(502, None)


@pytest.mark.asyncio
async def test_aiohttp_transport_connection_refused_is_unavailable() -> None:
    async def handler(request: web.Request) -> web.Response:
        return web.Response()

    runner, base = await _serve(handler)
    await runner.cleanup()  # порт звільнено — з'єднання відхиляється
    client = TelegramClient(token=SecretStr(TOKEN), chat_id=CHAT_ID, base_url=base, timeout_s=5)
    try:
        with pytest.raises(TelegramUnavailable) as caught:
            await client.send_message("x")
    finally:
        await client.aclose()
    assert TOKEN not in "".join(traceback.format_exception(caught.value))


# ------------------------------------------------------------------ кнопки, getUpdates, answerCallbackQuery


@pytest.mark.asyncio
async def test_buttons_become_an_inline_keyboard() -> None:
    transport = FakeTransport()
    buttons = ((Button("Так", "stop:n"),), (Button("Ні", "cancel:n"),))

    await _client(transport).send_message("?", buttons=buttons)

    assert transport.calls[0][1]["reply_markup"] == {
        "inline_keyboard": [[{"text": "Так", "callback_data": "stop:n"}], [{"text": "Ні", "callback_data": "cancel:n"}]]
    }


@pytest.mark.asyncio
async def test_message_without_buttons_has_no_markup() -> None:
    transport = FakeTransport()

    await _client(transport).send_message("?")

    assert "reply_markup" not in transport.calls[0][1]


@pytest.mark.asyncio
async def test_get_updates_asks_only_for_messages_and_callbacks() -> None:
    transport = FakeTransport(HttpReply(200, {"ok": True, "result": [{"update_id": 1}]}))

    updates = await _client(transport).get_updates(offset=5, timeout_s=25)

    assert updates == [{"update_id": 1}]
    url, payload = transport.calls[0]
    assert url.endswith("/getUpdates")
    assert payload == {"offset": 5, "timeout": 25, "allowed_updates": ["message", "callback_query"]}


@pytest.mark.asyncio
async def test_get_updates_without_offset_omits_it() -> None:
    transport = FakeTransport(HttpReply(200, {"ok": True, "result": []}))

    await _client(transport).get_updates(offset=None, timeout_s=0)

    assert "offset" not in transport.calls[0][1]


@pytest.mark.asyncio
async def test_long_poll_gets_more_time_than_an_ordinary_request() -> None:
    class Slow(FakeTransport):
        async def post(self, url: str, payload: Mapping[str, object]) -> HttpReply:
            await asyncio.sleep(0.1)
            return HttpReply(200, {"ok": True, "result": []})

    # Звичайний запит не вклався б у 0,01 с; long poll має ще `timeout_s` самого Telegram.
    assert await _client(Slow(), timeout_s=0.01).get_updates(offset=None, timeout_s=1) == []


@pytest.mark.asyncio
async def test_get_updates_with_a_non_list_result_is_unavailable() -> None:
    transport = FakeTransport(HttpReply(200, {"ok": True, "result": {"update_id": 1}}))

    with pytest.raises(TelegramUnavailable):
        await _client(transport).get_updates(offset=None, timeout_s=0)


@pytest.mark.asyncio
async def test_answer_callback_query() -> None:
    transport = FakeTransport(HttpReply(200, {"ok": True, "result": True}))

    await _client(transport).answer_callback_query("cq-1", "я" * 500)

    url, payload = transport.calls[0]
    assert url.endswith("/answerCallbackQuery")
    assert payload["callback_query_id"] == "cq-1"
    assert len(str(payload["text"])) == 200
