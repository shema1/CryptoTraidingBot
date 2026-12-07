"""WebSocket-канали UI (ТЗ §16, T6.3, рішення 0055).

Автентифікація — у `security.py`. `publish` ніколи не чекає на сокет клієнта. Черга на клієнта обмежена:
поки відправка не застрягла, спалах подій витісняє старі кадри; якщо відправка вже чекає на сокет, а черга
повна — клієнт відключається. Події кладе `UiFeed` (`sources.py`) з циклу подій торгового процесу.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Mapping
from typing import Final, Protocol

from fastapi import APIRouter, WebSocket
from starlette.types import Message
from starlette.websockets import WebSocketDisconnect

from app.api.security import WS_PROTOCOL
from app.core.clock import now_ms
from app.core.logging import get_logger

_log = get_logger("app.api")

# Імена — ТЗ §16. Порожня підписка допустима: подій немає, доки `UiFeed` не опублікує зміну.
CHANNELS: Final = frozenset({"bots", "positions", "orders", "jobs", "alerts", "prices"})
# Скільки кадрів тримати на одного клієнта. Далі — витіснення або відключення (нижче).
CLIENT_QUEUE_MAX: Final = 32
# Один кадр не більший за це: 32 × межа лишається обмеженою пам'яттю на з'єднання.
MAX_EVENT_BYTES: Final = 65_536
# Вхідний кадр клієнта (команди). Той самий порядок, що `ws_max_size` uvicorn: велике тіло відсікає ще сервер.
MAX_CLIENT_MESSAGE_CHARS: Final = 4_096
WS_MAX_INCOMING_BYTES: Final = 4_096
WS_INCOMING_QUEUE: Final = 8
# 4000–4999 — приватні коди закриття (RFC 6455). 1008 лишається за відмовою автентифікації.
WS_CLOSE_SLOW: Final = 4001
WS_CLOSE_BAD_MESSAGE: Final = 4002

_ERROR_TEXT: Final = {
    "UNKNOWN_CHANNEL": "Невідомий канал. Дозволені: bots, positions, orders, jobs, alerts, prices",
    "BAD_MESSAGE": "Очікується JSON з op: subscribe, unsubscribe або ping",
}


class _Outbound(Protocol):
    async def send_text(self, data: str) -> None: ...

    async def close(self, code: int = 1000, reason: str | None = None) -> None: ...

    async def receive(self) -> Message: ...


router = APIRouter()


class ChannelHub:
    """Підписки UI. `publish` синхронний і не чекає відправки: повільний клієнт не тримає видавця."""

    def __init__(self) -> None:
        self._subscribers: dict[str, set[WsClient]] = {name: set() for name in CHANNELS}
        try:
            self._loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None

    def bind_loop(self) -> None:
        """Зафіксувати цикл подій сервера. Виклик із іншого потоку після цього планується в цей цикл."""
        self._loop = asyncio.get_running_loop()

    def subscriber_count(self, channel: str) -> int:
        if channel not in CHANNELS:
            raise ValueError(f"unknown channel: {channel}")
        return len(self._subscribers[channel])

    def publish(self, channel: str, data: Mapping[str, object]) -> None:
        """Розіслати подію підписникам `channel`. Невідомий канал — помилка програміста, не клієнта.

        `data` — лише JSON без `float` (гроші й ціни — рядки). Завеликий кадр і кадр із `float` відкидаються:
        видавець не падає, у лог іде лише канал, не тіло.
        """
        if channel not in CHANNELS:
            raise ValueError(f"unknown channel: {channel}")
        if not _json_ready(data):
            _log.error("ws_event_rejected", channel=channel)
            return
        payload = _event_frame(channel, data)
        if payload is None:
            return
        self._dispatch(channel, payload)

    def _dispatch(self, channel: str, payload: str) -> None:
        try:
            running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if self._loop is None:
            self._loop = running
        if running is not None and running is self._loop:
            self._fanout(channel, payload)
            return
        if self._loop is None:
            _log.error("ws_publish_without_loop", channel=channel)
            return
        self._loop.call_soon_threadsafe(self._fanout, channel, payload)

    def _fanout(self, channel: str, payload: str) -> None:
        for client in tuple(self._subscribers[channel]):
            client.offer(payload)

    def _add(self, client: WsClient, channel: str) -> None:
        self._subscribers[channel].add(client)

    def _discard(self, client: WsClient, channel: str) -> None:
        self._subscribers[channel].discard(client)


class WsClient:
    """Одне з'єднання UI: черга вихідних кадрів і набір каналів."""

    def __init__(self, hub: ChannelHub, socket: _Outbound) -> None:
        self._hub = hub
        self._ws = socket
        self._queue: asyncio.Queue[str] = asyncio.Queue(maxsize=CLIENT_QUEUE_MAX)
        self._channels: set[str] = set()
        self._detached = False
        self._sending = False
        self._sender: asyncio.Task[None] | None = None
        self._closer: asyncio.Task[None] | None = None
        self.queue_high_water = 0

    @property
    def detached(self) -> bool:
        return self._detached

    def pending(self) -> int:
        """Скільки кадрів зараз лежить у черзі (не більше `CLIENT_QUEUE_MAX`)."""
        return self._queue.qsize()

    def join(self, channel: str) -> bool:
        """Підписати. Невідомий канал або вже від'єднаний клієнт — `False`. Повтор тієї самої підписки — `True`."""
        if self._detached or channel not in CHANNELS:
            return False
        if channel not in self._channels:
            self._channels.add(channel)
            self._hub._add(self, channel)
        return True

    def leave(self, channel: str) -> bool:
        """Відписати. Невідомий канал — `False`; відсутня підписка на відомий канал — теж `True` (ідемпотентно)."""
        if channel not in CHANNELS:
            return False
        self._channels.discard(channel)
        self._hub._discard(self, channel)
        return True

    def offer(self, message: str) -> None:
        """Покласти кадр у чергу, не чекаючи сокета. Повна черга під час застряглої відправки — відключення."""
        if self._detached:
            return
        if self._queue.full():
            if self._sending:
                self._drop_slow()
                return
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                self._drop_slow()
                return
        try:
            self._queue.put_nowait(message)
        except asyncio.QueueFull:
            self._drop_slow()
            return
        self.queue_high_water = max(self.queue_high_water, self._queue.qsize())

    def start_sender(self) -> None:
        if self._sender is None:
            self._sender = asyncio.create_task(self._send_loop(), name="ws-ui-send")

    async def run(self) -> None:
        self.start_sender()
        try:
            while not self._detached:
                message = await self._ws.receive()
                if not await self._on_frame(message):
                    return
        finally:
            self.detach()
            sender = self._sender
            if sender is not None and not sender.done():
                sender.cancel()
            if sender is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await sender

    def detach(self) -> None:
        """Зняти підписки й відпустити чергу. Повторний виклик нічого не робить."""
        if self._detached:
            return
        self._detached = True
        for channel in list(self._channels):
            self._hub._discard(self, channel)
        self._channels.clear()
        while True:
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        sender = self._sender
        if sender is not None and sender is not asyncio.current_task() and not sender.done():
            sender.cancel()

    async def aclose(self) -> None:
        """Для тестів: дочекатися задачі закриття після `detach`."""
        self.detach()
        closer = self._closer
        if closer is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await closer

    async def _on_frame(self, message: Message) -> bool:
        kind = message.get("type")
        if kind == "websocket.disconnect":
            return False
        if kind != "websocket.receive":
            return True
        if message.get("bytes") is not None:
            await self._reject(WS_CLOSE_BAD_MESSAGE, "text frames only")
            return False
        text = message.get("text")
        if not isinstance(text, str) or len(text) > MAX_CLIENT_MESSAGE_CHARS:
            await self._reject(WS_CLOSE_BAD_MESSAGE, "message too large")
            return False
        self._on_text(text)
        return True

    def _on_text(self, text: str) -> None:
        command = _parse_command(text)
        if command is None:
            self.offer(_error_frame("BAD_MESSAGE"))
            return
        op, channel = command
        if op == "ping":
            self.offer(_frame({"type": "pong", "ts_ms": now_ms()}))
            return
        if channel is None:
            self.offer(_error_frame("BAD_MESSAGE"))
            return
        if op == "subscribe":
            if not self.join(channel):
                self.offer(_error_frame("UNKNOWN_CHANNEL"))
                return
            self.offer(_frame({"type": "subscribed", "channel": channel, "ts_ms": now_ms()}))
            return
        if not self.leave(channel):
            self.offer(_error_frame("UNKNOWN_CHANNEL"))
            return
        self.offer(_frame({"type": "unsubscribed", "channel": channel, "ts_ms": now_ms()}))

    async def _send_loop(self) -> None:
        try:
            while not self._detached:
                message = await self._queue.get()
                if self._detached:
                    return
                self._sending = True
                try:
                    await self._ws.send_text(message)
                finally:
                    self._sending = False
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — обірваний сокет не валить видавця й інші з'єднання
            _log.warning("ws_send_failed", error_type=type(exc).__name__)
            self.detach()
            self._schedule_close(1011, "send failed")

    def _drop_slow(self) -> None:
        _log.warning("ws_client_slow", channels=sorted(self._channels))
        self.detach()
        self._schedule_close(WS_CLOSE_SLOW, "slow consumer")

    def _schedule_close(self, code: int, reason: str) -> None:
        if self._closer is not None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._closer = loop.create_task(self._close_socket(code, reason), name="ws-ui-close")

    async def _close_socket(self, code: int, reason: str) -> None:
        try:
            await self._ws.close(code=code, reason=reason)
        except Exception as exc:  # noqa: BLE001 — закриття вже від'єднаного сокета не є збоєм видавця
            _log.warning("ws_close_failed", error_type=type(exc).__name__)

    async def _reject(self, code: int, reason: str) -> None:
        self.detach()
        await self._close_socket(code, reason)


def _parse_command(text: str) -> tuple[str, str | None] | None:
    try:
        body: object = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(body, dict):
        return None
    op = body.get("op")
    if not isinstance(op, str) or op not in {"subscribe", "unsubscribe", "ping"}:
        return None
    if op == "ping":
        return (op, None)
    channel = body.get("channel")
    if not isinstance(channel, str):
        return None
    return (op, channel)


def _json_ready(value: object) -> bool:
    if value is None or isinstance(value, str | bool):
        return True
    if isinstance(value, int):
        return True
    if isinstance(value, list):
        return all(_json_ready(item) for item in value)
    if isinstance(value, dict):
        return all(isinstance(key, str) and _json_ready(item) for key, item in value.items())
    return False


def _frame(body: Mapping[str, object]) -> str:
    return json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _error_frame(code: str) -> str:
    return _frame({"type": "error", "code": code, "message": _ERROR_TEXT[code], "ts_ms": now_ms()})


def _event_frame(channel: str, data: Mapping[str, object]) -> str | None:
    encoded = _frame({"type": "event", "channel": channel, "ts_ms": now_ms(), "data": data})
    size = len(encoded.encode("utf-8"))
    if size > MAX_EVENT_BYTES:
        _log.error("ws_event_too_large", channel=channel, bytes=size)
        return None
    return encoded


async def serve_ui_socket(hub: ChannelHub, websocket: WebSocket) -> None:
    """Прийняти вже автентифіковане з'єднання й обслуговувати команди, доки клієнт не відключиться."""
    hub.bind_loop()
    offered = websocket.scope.get("subprotocols")
    selected = WS_PROTOCOL if isinstance(offered, list) and WS_PROTOCOL in offered else None
    await websocket.accept(subprotocol=selected)
    client = WsClient(hub, websocket)
    _log.info("ws_client_connected", protocol=selected)
    try:
        await client.run()
    except WebSocketDisconnect:
        client.detach()
    finally:
        client.detach()
        _log.info("ws_client_disconnected")


@router.websocket("/ws")
async def ui_events(websocket: WebSocket) -> None:
    ctx = getattr(websocket.app.state, "ctx", None)
    hub = getattr(ctx, "hub", None)
    if not isinstance(hub, ChannelHub):
        raise TypeError("app.state.ctx.hub не налаштовано (create_app)")
    await serve_ui_socket(hub, websocket)
