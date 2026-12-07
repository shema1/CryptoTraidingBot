"""WebSocket UI (T6.3): токен підпротоколом, підписка, backpressure, обрив клієнта.

Джерела каналів — `test_ui_sources.py` і `test_ui_sources_db.py`. Тут подію кладе тест через `ChannelHub.publish`.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr
from starlette.testclient import WebSocketTestSession
from starlette.types import Message
from starlette.websockets import WebSocketDisconnect
from structlog.testing import capture_logs

from app.api.realtime import (
    CHANNELS,
    CLIENT_QUEUE_MAX,
    MAX_CLIENT_MESSAGE_CHARS,
    MAX_EVENT_BYTES,
    WS_CLOSE_BAD_MESSAGE,
    WS_CLOSE_SLOW,
    ChannelHub,
    WsClient,
)
from app.api.security import WS_PROTOCOL, ws_token_protocol
from app.core.logging import configure_logging, shutdown_logging
from tests.api.fakes import API_TOKEN, AUTH, BASE_URL, UI_ORIGIN, make_app, make_settings, routes_of

WS_HOST = {"Host": "127.0.0.1:8000"}
# Токен із символами, яких немає в алфавіті підпротоколу RFC 6455 (`/`, завершальне `=`).
_ODD_CREDENTIAL = "Ab3+def/ghij_klm.nop~qrstuvwxyz0123456789="


def _connect(
    client: TestClient, token: str = API_TOKEN, *, path: str = "/ws", headers: dict[str, str] | None = None
) -> WebSocketTestSession:
    merged = {**WS_HOST, "Origin": UI_ORIGIN}
    if headers:
        merged.update(headers)
    return client.websocket_connect(path, subprotocols=[WS_PROTOCOL, ws_token_protocol(token)], headers=merged)


def _hub(api: FastAPI) -> ChannelHub:
    hub = api.state.ctx.hub
    assert isinstance(hub, ChannelHub)
    return hub


class RecordingSocket:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.seen_last = asyncio.Event()
        self.last_marker = ""
        self.closed: tuple[int, str | None] | None = None

    async def send_text(self, data: str) -> None:
        self.sent.append(data)
        if self.last_marker and self.last_marker in data:
            self.seen_last.set()

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed = (code, reason)

    async def receive(self) -> Message:
        await asyncio.Event().wait()
        return {"type": "websocket.disconnect"}


class BlockingSocket:
    """`send_text` не повертається, доки тест не відпустить: видавець не має права на це чекати."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()
        self.closed: tuple[int, str | None] | None = None

    async def send_text(self, data: str) -> None:
        self.entered.set()
        await self.gate.wait()

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed = (code, reason)
        self.gate.set()

    async def receive(self) -> Message:
        await asyncio.Event().wait()
        return {"type": "websocket.disconnect"}


def test_channels_match_the_spec() -> None:
    assert {"bots", "positions", "orders", "jobs", "alerts", "prices"} == CHANNELS


def test_ws_token_protocol_is_an_rfc_token() -> None:
    protocol = ws_token_protocol(_ODD_CREDENTIAL)
    assert protocol.startswith("tb.token.")
    assert "/" not in protocol
    assert "=" not in protocol
    assert " " not in protocol
    settings = make_settings(api_token=SecretStr(_ODD_CREDENTIAL))
    assert settings.api_token is not None
    assert ws_token_protocol(settings.api_token.get_secret_value()) == protocol


def test_subprotocol_is_accepted_and_the_token_is_not_echoed(client: TestClient) -> None:
    carried = ws_token_protocol(API_TOKEN)
    with _connect(client) as ws:
        assert ws.accepted_subprotocol == WS_PROTOCOL
        assert carried not in (ws.accepted_subprotocol or "")
        ws.send_json({"op": "ping"})
        reply = ws.receive_json()
    assert reply["type"] == "pong"
    assert isinstance(reply["ts_ms"], int)


def test_token_protocol_without_the_public_name_is_not_echoed(client: TestClient) -> None:
    carried = ws_token_protocol(API_TOKEN)
    with client.websocket_connect("/ws", subprotocols=[carried], headers={**WS_HOST, "Origin": UI_ORIGIN}) as ws:
        assert ws.accepted_subprotocol is None
        ws.send_json({"op": "ping"})
        assert ws.receive_json()["type"] == "pong"


def test_authorization_header_still_opens_the_socket(client: TestClient) -> None:
    with client.websocket_connect("/ws", headers={**WS_HOST, **AUTH, "Origin": UI_ORIGIN}) as ws:
        ws.send_json({"op": "ping"})
        assert ws.receive_json()["type"] == "pong"


def test_subprotocol_reaches_a_handler_without_authorization(api: FastAPI, client: TestClient) -> None:
    with _connect(client, path="/test/ws") as ws:
        assert ws.receive_json() == {"hello": True}
        assert ws.accepted_subprotocol is None
    assert routes_of(api).calls["ws"] == 1


@pytest.mark.parametrize(
    "path",
    ["/ws?token=1", "/ws?access_token=1", "/ws?api_token=1", "/ws?authorization=1"],
)
def test_token_in_the_url_is_rejected_even_with_a_valid_header(client: TestClient, path: str) -> None:
    with (
        pytest.raises(WebSocketDisconnect) as exc,
        client.websocket_connect(path, headers={**WS_HOST, **AUTH, "Origin": UI_ORIGIN}),
    ):
        pass
    assert exc.value.code == 1008


def test_wrong_subprotocol_token_is_rejected(client: TestClient) -> None:
    wrong = "wrong-but-plausible-token-1234567890abcdef"
    with (
        pytest.raises(WebSocketDisconnect) as exc,
        client.websocket_connect(
            "/ws",
            subprotocols=[WS_PROTOCOL, ws_token_protocol(wrong)],
            headers={**WS_HOST, "Origin": UI_ORIGIN},
        ),
    ):
        pass
    assert exc.value.code == 1008


def test_header_and_subprotocol_must_both_match_when_both_are_sent(client: TestClient) -> None:
    wrong = "wrong-but-plausible-token-1234567890abcdef"
    with (
        pytest.raises(WebSocketDisconnect) as exc,
        client.websocket_connect(
            "/ws",
            subprotocols=[WS_PROTOCOL, ws_token_protocol(wrong)],
            headers={**WS_HOST, **AUTH, "Origin": UI_ORIGIN},
        ),
    ):
        pass
    assert exc.value.code == 1008


def test_two_token_protocols_are_rejected(client: TestClient) -> None:
    with (
        pytest.raises(WebSocketDisconnect) as exc,
        client.websocket_connect(
            "/ws",
            subprotocols=[ws_token_protocol(API_TOKEN), ws_token_protocol(API_TOKEN + "x")],
            headers={**WS_HOST, "Origin": UI_ORIGIN},
        ),
    ):
        pass
    assert exc.value.code == 1008


def test_slash_token_authenticates_via_subprotocol() -> None:
    app = make_app(settings=make_settings(api_token=SecretStr(_ODD_CREDENTIAL)))
    with (
        TestClient(app, base_url=BASE_URL, raise_server_exceptions=False) as client,
        _connect(client, _ODD_CREDENTIAL) as ws,
    ):
        assert ws.accepted_subprotocol == WS_PROTOCOL
        assert _ODD_CREDENTIAL not in (ws.accepted_subprotocol or "")


def test_credentials_do_not_appear_in_logs(client: TestClient, tmp_path: Path) -> None:
    wrong = "wrong-but-plausible-token-1234567890abcdef"
    carried = ws_token_protocol(API_TOKEN)
    configure_logging(make_settings(log_dir=tmp_path, log_console=False), process="backend")
    try:
        with (
            pytest.raises(WebSocketDisconnect),
            client.websocket_connect(
                f"/ws?token={API_TOKEN}",
                subprotocols=[WS_PROTOCOL, ws_token_protocol(wrong)],
                headers={**WS_HOST, "Origin": UI_ORIGIN},
            ),
        ):
            pass
        with _connect(client) as ws:
            ws.send_json({"op": "ping"})
            ws.receive_json()
    finally:
        shutdown_logging()
    text = "".join(path.read_text(encoding="utf-8") for path in (tmp_path / "backend").glob("*.log"))
    assert API_TOKEN not in text
    assert wrong not in text
    assert carried not in text
    assert ws_token_protocol(wrong) not in text


def test_rejected_subprotocol_is_not_in_the_event(client: TestClient) -> None:
    wrong = "wrong-but-plausible-token-1234567890abcdef"
    with (
        capture_logs() as logs,
        pytest.raises(WebSocketDisconnect),
        client.websocket_connect(
            "/ws",
            subprotocols=[WS_PROTOCOL, ws_token_protocol(wrong)],
            headers={**WS_HOST, "Origin": UI_ORIGIN},
        ),
    ):
        pass
    rendered = json.dumps(logs)
    assert wrong not in rendered
    assert API_TOKEN not in rendered
    assert any(event["event"] == "api_request_rejected" and event["reason"] == "AUTH_INVALID" for event in logs)


def test_subscribe_delivers_one_event_and_unsubscribe_stops(api: FastAPI, client: TestClient) -> None:
    hub = _hub(api)
    with _connect(client) as ws:
        ws.send_json({"op": "subscribe", "channel": "prices"})
        subscribed = ws.receive_json()
        assert subscribed["type"] == "subscribed"
        assert subscribed["channel"] == "prices"
        hub.publish("prices", {"symbol": "BTCUSDT", "mark": "1.00"})
        event = ws.receive_json()
        assert event["type"] == "event"
        assert event["channel"] == "prices"
        assert event["data"] == {"symbol": "BTCUSDT", "mark": "1.00"}
        assert isinstance(event["ts_ms"], int)
        ws.send_json({"op": "unsubscribe", "channel": "prices"})
        assert ws.receive_json()["type"] == "unsubscribed"
        hub.publish("prices", {"symbol": "BTCUSDT", "mark": "2.00"})
        ws.send_json({"op": "ping"})
        assert ws.receive_json()["type"] == "pong"


def test_duplicate_subscribe_does_not_duplicate_events(api: FastAPI, client: TestClient) -> None:
    hub = _hub(api)
    with _connect(client) as ws:
        ws.send_json({"op": "subscribe", "channel": "jobs"})
        ws.send_json({"op": "subscribe", "channel": "jobs"})
        assert ws.receive_json()["type"] == "subscribed"
        assert ws.receive_json()["type"] == "subscribed"
        assert hub.subscriber_count("jobs") == 1
        hub.publish("jobs", {"id": "1"})
        assert ws.receive_json()["data"] == {"id": "1"}
        ws.send_json({"op": "ping"})
        assert ws.receive_json()["type"] == "pong"


def test_unknown_channel_and_garbage_do_not_drop_the_socket(client: TestClient) -> None:
    with _connect(client) as ws:
        ws.send_json({"op": "subscribe", "channel": "nope"})
        error = ws.receive_json()
        assert error["type"] == "error"
        assert error["code"] == "UNKNOWN_CHANNEL"
        ws.send_text("not-json")
        assert ws.receive_json()["code"] == "BAD_MESSAGE"
        ws.send_json({"op": "ping"})
        assert ws.receive_json()["type"] == "pong"


def _send_until_close(ws: WebSocketTestSession, *, text: str | None = None, data: bytes | None = None) -> None:
    if data is not None:
        ws.send_bytes(data)
    else:
        assert text is not None
        ws.send_text(text)
    ws.receive_json()


def test_binary_and_oversized_frames_close_the_socket(client: TestClient) -> None:
    with pytest.raises(WebSocketDisconnect) as binary, _connect(client) as ws:
        _send_until_close(ws, data=b"\x00\x01")
    assert binary.value.code == WS_CLOSE_BAD_MESSAGE
    with pytest.raises(WebSocketDisconnect) as oversized, _connect(client) as ws:
        _send_until_close(ws, text="x" * (MAX_CLIENT_MESSAGE_CHARS + 1))
    assert oversized.value.code == WS_CLOSE_BAD_MESSAGE


def test_client_disconnect_unsubscribes(api: FastAPI, client: TestClient) -> None:
    hub = _hub(api)
    with _connect(client) as ws:
        ws.send_json({"op": "subscribe", "channel": "orders"})
        assert ws.receive_json()["type"] == "subscribed"
        assert hub.subscriber_count("orders") == 1
    assert hub.subscriber_count("orders") == 0
    hub.publish("orders", {"id": "gone"})


def test_publish_rejects_float_and_oversized_payloads(api: FastAPI, client: TestClient) -> None:
    hub = _hub(api)
    with _connect(client) as ws, capture_logs() as logs:
        ws.send_json({"op": "subscribe", "channel": "bots"})
        assert ws.receive_json()["type"] == "subscribed"
        hub.publish("bots", {"price": 1.5})
        hub.publish("bots", {"blob": "x" * (MAX_EVENT_BYTES + 1)})
        hub.publish("bots", {"ok": True, "n": 1})
        event = ws.receive_json()
    assert event["data"] == {"ok": True, "n": 1}
    assert {item["event"] for item in logs} >= {"ws_event_rejected", "ws_event_too_large"}


def test_unknown_publish_channel_is_a_programmer_error() -> None:
    with pytest.raises(ValueError, match="unknown channel"):
        ChannelHub().publish("nope", {})


@pytest.mark.asyncio
async def test_burst_keeps_only_a_bounded_queue_and_the_newest_event() -> None:
    hub = ChannelHub()
    socket = RecordingSocket()
    socket.last_marker = '"n":9999'
    client = WsClient(hub, socket)
    assert client.join("prices")
    for i in range(10_000):
        hub.publish("prices", {"n": i})
    assert client.queue_high_water <= CLIENT_QUEUE_MAX
    assert client.pending() <= CLIENT_QUEUE_MAX
    assert not client.detached
    assert hub.subscriber_count("prices") == 1
    client.start_sender()
    await asyncio.wait_for(socket.seen_last.wait(), timeout=1)
    await client.aclose()


@pytest.mark.asyncio
async def test_slow_client_does_not_block_the_publisher_and_is_disconnected() -> None:
    hub = ChannelHub()
    slow_socket = BlockingSocket()
    fast_socket = RecordingSocket()
    slow = WsClient(hub, slow_socket)
    fast = WsClient(hub, fast_socket)
    assert slow.join("orders")
    assert fast.join("orders")
    fast_socket.last_marker = '"n":-1'
    slow.start_sender()
    fast.start_sender()
    hub.publish("orders", {"n": -1})
    await asyncio.wait_for(slow_socket.entered.wait(), timeout=1)
    await asyncio.wait_for(fast_socket.seen_last.wait(), timeout=1)
    fast_socket.seen_last.clear()
    fast_socket.last_marker = f'"n":{CLIENT_QUEUE_MAX}'

    async def flood() -> None:
        for i in range(CLIENT_QUEUE_MAX + 1):
            hub.publish("orders", {"n": i})

    await asyncio.wait_for(flood(), timeout=1)
    assert slow.detached
    assert not fast.detached
    assert hub.subscriber_count("orders") == 1
    assert slow.queue_high_water <= CLIENT_QUEUE_MAX
    assert fast.queue_high_water <= CLIENT_QUEUE_MAX
    await asyncio.wait_for(fast_socket.seen_last.wait(), timeout=1)
    await slow.aclose()
    await fast.aclose()
    assert slow_socket.closed is not None
    assert slow_socket.closed[0] == WS_CLOSE_SLOW
