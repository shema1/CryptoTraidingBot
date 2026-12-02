"""Приватний WebSocket Bybit v5 (ТЗ §11.2; T3.5): рукостискання, розбір подій, ping і «тиша», обрив, fail-closed.

Транспорт — скриптовий сокет (кадри кладе тест), час — `FakeClock`, сторож рухається лише `tick()` тесту.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from collections.abc import AsyncGenerator
from decimal import Decimal
from typing import Any

import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.bybit import BybitAdapter, ExchangeMode
from app.exchange.bybit_codes import PATH_ACCOUNT_INFO
from app.exchange.bybit_private import BybitCredentials
from app.exchange.bybit_private_ws import (
    AUTH_EXPIRES_MS,
    DEFAULT_WS_STALE_MS,
    PING_INTERVAL_MS,
    PRIVATE_TOPICS,
    REPLY_TIMEOUT_MS,
    WATCH_TICK_MS,
    WS_STALE_MAX_MS,
    WS_STALE_MIN_MS,
    BybitPrivateStream,
    auth_signature,
    ping_interval_ms,
    private_stream_url,
)
from app.exchange.errors import AdapterConfigError, ExchangeUnavailable, PrivateStreamLost
from app.exchange.types import (
    BalanceUpdate,
    ExchangeOrderStatus,
    ExecType,
    FillUpdate,
    MarginMode,
    OrderUpdate,
    PositionSide,
    PositionUpdate,
    PrivateStreamEvent,
    Side,
    StopOrderType,
    StreamConnected,
)
from tests.exchange.factories import FAKE_NOW_MS, VALID_CLIENT_ORDER_ID
from tests.exchange.test_bybit_private import ScriptedPrivateClient, _account, _no_public
from tests.exchange.test_bybit_public import ScriptedClient, SpyAccountLimiter, _raw

API_KEY = "test-key-0123456789"
API_SECRET = "test-secret-abcdefghijklmnopqrstuvwxyz"  # noqa: S105 — фіктивний секрет тесту
CREDS = BybitCredentials(api_key=SecretStr(API_KEY), api_secret=SecretStr(API_SECRET))
SYMBOL = "BTC/USDT:USDT"

_CLOSED = object()


class _Socket:
    """Скриптовий сокет: кадри кладе тест (`push`), обрив сервером — `drop`."""

    def __init__(self) -> None:
        self.inbox: asyncio.Queue[object] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self.closed = False

    def push(self, frame: dict[str, Any] | str) -> None:
        self.inbox.put_nowait(frame if isinstance(frame, str) else json.dumps(frame))

    def drop(self) -> None:
        self.inbox.put_nowait(_CLOSED)

    async def send_text(self, text: str) -> None:
        if self.closed:
            raise ExchangeUnavailable("closed")
        self.sent.append(json.loads(text))

    async def receive_text(self) -> str:
        item = await self.inbox.get()
        if item is _CLOSED:
            raise ExchangeUnavailable("closed")
        assert isinstance(item, str)
        return item

    async def close(self) -> None:
        self.closed = True
        self.inbox.put_nowait(_CLOSED)

    @property
    def pings(self) -> int:
        return sum(1 for frame in self.sent if frame.get("op") == "ping")


class _Connector:
    def __init__(self, *sockets: _Socket | Exception) -> None:
        self._sockets = list(sockets)
        self.urls: list[str] = []
        self.closed = False

    async def connect(self, url: str) -> _Socket:
        self.urls.append(url)
        item = self._sockets.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def aclose(self) -> None:
        self.closed = True


class _Ticker:
    """Сторож потоку спить лише тоді, коли тест дає дозвіл: `tick(n)` — n інтервалів, годинник іде вперед."""

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self._permits: asyncio.Queue[None] = asyncio.Queue()

    async def sleep(self, ms: int) -> None:
        await self._permits.get()
        self._clock.advance(ms)

    async def tick(self, n: int = 1) -> None:
        for _ in range(n):
            self._permits.put_nowait(None)
            await _settle()


async def _settle() -> None:
    for _ in range(30):
        await asyncio.sleep(0)


def _auth_ok() -> dict[str, Any]:
    return {"success": True, "ret_msg": "", "op": "auth", "conn_id": "c-1", "req_id": "auth"}


def _sub_ok() -> dict[str, Any]:
    return {"success": True, "ret_msg": "", "op": "subscribe", "conn_id": "c-1", "req_id": "subscribe"}


def _order_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "category": "linear",
        "orderId": "ex-1",
        "orderLinkId": VALID_CLIENT_ORDER_ID,
        "symbol": "BTCUSDT",
        "side": "Buy",
        "orderType": "Market",
        "orderStatus": "Filled",
        "price": "61000",
        "qty": "0.010",
        "cumExecQty": "0.010",
        "avgPrice": "60000",
        "triggerPrice": "",
        "stopOrderType": "",
        "timeInForce": "IOC",
        "reduceOnly": False,
        "rejectReason": "EC_NoError",
        "createdTime": str(FAKE_NOW_MS - 10),
        "updatedTime": str(FAKE_NOW_MS),
    }
    row.update(overrides)
    return row


def _exec_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "category": "linear",
        "symbol": "BTCUSDT",
        "orderId": "ex-1",
        "orderLinkId": VALID_CLIENT_ORDER_ID,
        "side": "Buy",
        "execId": "e-1",
        "execPrice": "60000",
        "execQty": "0.010",
        "execFee": "0.33",
        "feeCurrency": "USDT",
        "execType": "Trade",
        "isMaker": False,
        "execTime": str(FAKE_NOW_MS),
    }
    row.update(overrides)
    return row


def _position_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "category": "linear",
        "symbol": "BTCUSDT",
        "positionIdx": 0,
        "side": "Buy",
        "size": "0.010",
        "entryPrice": "60000",
        "markPrice": "60100",
        "liqPrice": "50000",
        "leverage": "5",
        "stopLoss": "58000",
        "takeProfit": "",
        "unrealisedPnl": "1.5",
        "updatedTime": str(FAKE_NOW_MS),
    }
    row.update(overrides)
    return row


def _wallet_row() -> dict[str, object]:
    return {
        "accountType": "UNIFIED",
        "totalEquity": "1001",
        "coin": [
            {
                "coin": "USDT",
                "walletBalance": "1000",
                "equity": "1001",
                "unrealisedPnl": "1",
                "totalPositionIM": "100",
                "totalOrderIM": "0",
                "locked": "0",
                "bonus": "0",
            }
        ],
    }


def _topic(topic: str, *rows: dict[str, object], creation: int = FAKE_NOW_MS) -> dict[str, Any]:
    return {"id": f"{topic}-1", "topic": topic, "creationTime": creation, "data": list(rows)}


def _stream(
    connector: _Connector, ticker: _Ticker, *, stale_ms: int = DEFAULT_WS_STALE_MS
) -> tuple[BybitPrivateStream, AsyncGenerator[PrivateStreamEvent, None]]:
    stream = BybitPrivateStream(ExchangeMode.TESTNET, CREDS, connector=connector, stale_ms=stale_ms, sleep=ticker.sleep)
    return stream, stream.open(margin_mode=MarginMode.ISOLATED)


def _ready_socket() -> _Socket:
    socket = _Socket()
    socket.push(_auth_ok())
    socket.push(_sub_ok())
    return socket


async def _next(gen: AsyncGenerator[PrivateStreamEvent, None]) -> PrivateStreamEvent:
    return await asyncio.wait_for(anext(gen), timeout=2)


# --- URL, підпис, параметри ---


def test_urls_per_mode() -> None:
    assert private_stream_url(ExchangeMode.TESTNET) == "wss://stream-testnet.bybit.com/v5/private"
    assert private_stream_url(ExchangeMode.DEMO) == "wss://stream-demo.bybit.com/v5/private"
    assert private_stream_url(ExchangeMode.LIVE) == "wss://stream.bybit.com/v5/private"


def test_signature_is_hmac_sha256_of_get_realtime_expires() -> None:
    expected = hmac.new(API_SECRET.encode(), f"GET/realtime{FAKE_NOW_MS}".encode(), hashlib.sha256).hexdigest()
    assert auth_signature(API_SECRET, FAKE_NOW_MS) == expected


def test_topics_are_linear_categorised_and_wallet() -> None:
    assert PRIVATE_TOPICS == ("order.linear", "execution.linear", "position.linear", "wallet")


@pytest.mark.parametrize(
    ("stale_ms", "ping_ms"), [(30_000, 15_000), (10_000, 5_000), (60_000, PING_INTERVAL_MS), (120_000, 20_000)]
)
def test_ping_interval_fits_inside_the_stale_window(stale_ms: int, ping_ms: int) -> None:
    assert ping_interval_ms(stale_ms) == ping_ms


@pytest.mark.parametrize("stale_ms", [WS_STALE_MIN_MS - 1, WS_STALE_MAX_MS + 1, 0, True, 30_000.0])
def test_stale_window_is_validated(stale_ms: object) -> None:
    with pytest.raises((ValueError, TypeError), match="stale_ms"):
        BybitPrivateStream(ExchangeMode.TESTNET, CREDS, connector=_Connector(), stale_ms=stale_ms)  # type: ignore[arg-type]


def test_repr_does_not_show_secrets() -> None:
    stream = BybitPrivateStream(ExchangeMode.TESTNET, CREDS, connector=_Connector())
    assert API_KEY not in repr(stream)
    assert API_SECRET not in repr(stream)


# --- Рукостискання ---


@pytest.mark.asyncio
async def test_handshake_auths_then_subscribes_then_reports_connected(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    connector = _Connector(socket)
    ticker = _Ticker(fake_clock)
    _, gen = _stream(connector, ticker)
    try:
        first = await _next(gen)
    finally:
        await gen.aclose()
    assert first == StreamConnected(connected_at_ms=FAKE_NOW_MS)
    assert connector.urls == ["wss://stream-testnet.bybit.com/v5/private"]
    auth, subscribe = socket.sent[:2]
    expires = FAKE_NOW_MS + AUTH_EXPIRES_MS
    assert auth == {"req_id": "auth", "op": "auth", "args": [API_KEY, expires, auth_signature(API_SECRET, expires)]}
    assert subscribe == {"req_id": "subscribe", "op": "subscribe", "args": list(PRIVATE_TOPICS)}
    assert socket.closed


@pytest.mark.asyncio
async def test_connected_at_is_the_moment_subscriptions_are_confirmed(fake_clock: FakeClock) -> None:
    socket = _Socket()
    socket.push(_auth_ok())
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker)
    pending = asyncio.ensure_future(_next(gen))
    await ticker.tick(3)  # підтвердження підписки приходить через 3 с
    socket.push(_sub_ok())
    try:
        assert await pending == StreamConnected(connected_at_ms=FAKE_NOW_MS + 3 * WATCH_TICK_MS)
    finally:
        await gen.aclose()


@pytest.mark.asyncio
async def test_events_before_the_subscribe_reply_come_right_after_connected(fake_clock: FakeClock) -> None:
    socket = _Socket()
    socket.push(_auth_ok())
    socket.push(_topic("execution.linear", _exec_row()))
    socket.push(_sub_ok())
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    try:
        assert type(await _next(gen)) is StreamConnected
        event = await _next(gen)
    finally:
        await gen.aclose()
    assert isinstance(event, FillUpdate)
    assert event.fill.exec_id == "e-1"


@pytest.mark.parametrize("reply", ["auth", "subscribe"])
@pytest.mark.asyncio
async def test_a_rejected_handshake_is_a_lost_stream_without_secrets(fake_clock: FakeClock, reply: str) -> None:
    socket = _Socket()
    rejected = {"success": False, "ret_msg": f"bad request {API_KEY}", "op": reply, "conn_id": "c-1", "req_id": reply}
    socket.push(rejected if reply == "auth" else _auth_ok())
    if reply == "subscribe":
        socket.push(rejected)
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    with capture_logs() as logs, pytest.raises(PrivateStreamLost) as info:
        await _next(gen)
    assert socket.closed
    rendered = repr(info.value) + str(info.value) + json.dumps(logs, default=str)
    assert API_KEY not in rendered
    assert API_SECRET not in rendered
    assert any(entry["event"] == "private_stream_handshake_rejected" for entry in logs)


@pytest.mark.parametrize("missing", ["auth", "subscribe"])
@pytest.mark.asyncio
async def test_a_handshake_without_reply_times_out(fake_clock: FakeClock, missing: str) -> None:
    socket = _Socket()
    if missing == "subscribe":
        socket.push(_auth_ok())
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker)
    pending = asyncio.ensure_future(_next(gen))
    await ticker.tick(REPLY_TIMEOUT_MS // WATCH_TICK_MS - 1)
    assert not pending.done()
    await ticker.tick(2)
    with pytest.raises(PrivateStreamLost, match="handshake"):
        await pending
    assert socket.closed


@pytest.mark.asyncio
async def test_connect_failure_is_a_lost_stream(fake_clock: FakeClock) -> None:
    _, gen = _stream(_Connector(ExchangeUnavailable("dns")), _Ticker(fake_clock))
    with pytest.raises(PrivateStreamLost):
        await _next(gen)


# --- Розбір подій ---


async def _events_from(fake_clock: FakeClock, *frames: dict[str, Any] | str) -> list[PrivateStreamEvent]:
    socket = _ready_socket()
    for frame in frames:
        socket.push(frame)
    socket.drop()
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    events: list[PrivateStreamEvent] = []
    lost: BaseException | None = None
    while lost is None:
        try:
            events.append(await _next(gen))
        except PrivateStreamLost as exc:
            lost = exc
    assert type(events[0]) is StreamConnected
    return events[1:]


@pytest.mark.asyncio
async def test_order_frame_is_an_order_update(fake_clock: FakeClock) -> None:
    (event,) = await _events_from(fake_clock, _topic("order.linear", _order_row()))
    assert isinstance(event, OrderUpdate)
    order = event.order
    assert (order.symbol, order.exchange_order_id, order.client_order_id) == (SYMBOL, "ex-1", VALID_CLIENT_ORDER_ID)
    assert (order.status, order.filled_qty, order.avg_fill_price) == (
        ExchangeOrderStatus.FILLED,
        Decimal("0.010"),
        Decimal("60000"),
    )


@pytest.mark.asyncio
async def test_execution_frame_yields_trades_and_skips_funding(fake_clock: FakeClock) -> None:
    funding = _exec_row(execId="e-f", execType="Funding", orderId="", orderLinkId="", execQty="0.010")
    events = await _events_from(fake_clock, _topic("execution.linear", _exec_row(), funding, _exec_row(execId="e-2")))
    assert [type(event) for event in events] == [FillUpdate, FillUpdate]
    fills = [event.fill for event in events if isinstance(event, FillUpdate)]
    assert [fill.exec_id for fill in fills] == ["e-1", "e-2"]
    assert (fills[0].side, fills[0].exec_type, fills[0].fee, fills[0].ts_ms) == (
        Side.BUY,
        ExecType.TRADE,
        Decimal("0.33"),
        FAKE_NOW_MS,
    )


@pytest.mark.asyncio
async def test_position_frame_takes_the_margin_mode_of_the_account(fake_clock: FakeClock) -> None:
    (event,) = await _events_from(fake_clock, _topic("position.linear", _position_row()))
    assert isinstance(event, PositionUpdate)
    position = event.position
    assert position is not None
    assert (event.symbol, position.side, position.qty, position.entry_price) == (
        SYMBOL,
        PositionSide.LONG,
        Decimal("0.010"),
        Decimal("60000"),
    )
    assert (position.margin_mode, position.stop_loss, position.take_profit) == (
        MarginMode.ISOLATED,
        Decimal("58000"),
        None,
    )
    assert position.updated_at_ms == FAKE_NOW_MS


@pytest.mark.asyncio
async def test_position_without_updated_time_takes_the_frame_time(fake_clock: FakeClock) -> None:
    row = _position_row()
    del row["updatedTime"]
    (event,) = await _events_from(fake_clock, _topic("position.linear", row, creation=FAKE_NOW_MS + 7))
    assert isinstance(event, PositionUpdate)
    assert event.position is not None
    assert event.position.updated_at_ms == FAKE_NOW_MS + 7


@pytest.mark.asyncio
async def test_zero_position_is_closed(fake_clock: FakeClock) -> None:
    row = _position_row(size="0", side="", entryPrice="0", stopLoss="0")
    (event,) = await _events_from(fake_clock, _topic("position.linear", row))
    assert event == PositionUpdate(symbol=SYMBOL, position=None)


@pytest.mark.asyncio
async def test_wallet_frame_is_a_balance_update(fake_clock: FakeClock) -> None:
    (event,) = await _events_from(fake_clock, _topic("wallet", _wallet_row()))
    assert isinstance(event, BalanceUpdate)
    balance = event.balance
    assert (balance.wallet_balance, balance.equity, balance.available_balance) == (
        Decimal("1000"),
        Decimal("1001"),
        Decimal("900"),
    )


@pytest.mark.asyncio
async def test_control_frames_and_unknown_topics_are_not_events(fake_clock: FakeClock) -> None:
    events = await _events_from(
        fake_clock,
        {"req_id": "ping", "op": "pong", "args": [str(FAKE_NOW_MS)], "conn_id": "c-1"},
        {"op": "ping"},
        _topic("greeks", {"x": 1}),
        _topic("order.linear", _order_row()),
    )
    assert [type(event) for event in events] == [OrderUpdate]


@pytest.mark.parametrize(
    "frame",
    [
        "{not json",
        "[]",
        _topic("order.linear", _order_row(side="Up")),
        _topic("execution.linear", _exec_row(execPrice="abc")),
        _topic("position.linear", _position_row(category="inverse")),
        {"id": "x", "topic": "order.linear", "creationTime": FAKE_NOW_MS, "data": {"orderId": "ex-1"}},
        _topic("wallet", {"accountType": "CONTRACT", "coin": []}),
    ],
    ids=["json", "not-object", "order-side", "exec-price", "category", "data-not-list", "wallet-not-unified"],
)
@pytest.mark.asyncio
async def test_an_unreadable_frame_of_our_topic_is_a_lost_stream(fake_clock: FakeClock, frame: object) -> None:
    """Fail-closed: подію не можна мовчки викинути — потік вважається втраченим, звірка дозавантажить стан."""
    socket = _ready_socket()
    socket.push(frame)  # type: ignore[arg-type]
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    assert type(await _next(gen)) is StreamConnected
    with capture_logs() as logs, pytest.raises(PrivateStreamLost, match="unreadable"):
        await _next(gen)
    assert socket.closed
    assert [entry["log_level"] for entry in logs if entry["event"] == "private_stream_frame_unreadable"] == ["error"]


@pytest.mark.asyncio
async def test_a_hedge_mode_position_is_a_config_error(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    socket.push(_topic("position.linear", _position_row(positionIdx=1)))
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    assert type(await _next(gen)) is StreamConnected
    with pytest.raises(AdapterConfigError, match="hedge"):
        await _next(gen)
    assert socket.closed


# --- Ping, «тиша», обрив ---


@pytest.mark.asyncio
async def test_pings_go_out_on_schedule_and_silence_is_a_lost_stream(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker, stale_ms=30_000)
    assert type(await _next(gen)) is StreamConnected
    pending = asyncio.ensure_future(_next(gen))
    await ticker.tick(15)
    assert socket.pings == 1
    await ticker.tick(14)
    assert not pending.done()
    await ticker.tick(2)
    with pytest.raises(PrivateStreamLost, match="stale"):
        await pending
    assert socket.closed


@pytest.mark.asyncio
async def test_any_frame_resets_the_silence(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker, stale_ms=30_000)
    assert type(await _next(gen)) is StreamConnected
    pending = asyncio.ensure_future(_next(gen))
    for _ in range(4):
        await ticker.tick(20)
        socket.push({"req_id": "ping", "op": "pong", "args": [], "conn_id": "c-1"})
        await _settle()
    assert not pending.done()
    socket.push(_topic("order.linear", _order_row()))
    try:
        assert isinstance(await pending, OrderUpdate)
    finally:
        await gen.aclose()


@pytest.mark.asyncio
async def test_server_close_is_a_lost_stream(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    socket.drop()
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    assert type(await _next(gen)) is StreamConnected
    with pytest.raises(PrivateStreamLost):
        await _next(gen)


@pytest.mark.asyncio
async def test_consumer_close_closes_the_socket_and_stops_the_watchdog(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker)
    assert type(await _next(gen)) is StreamConnected
    await gen.aclose()
    assert socket.closed
    await ticker.tick(40)  # сторож зупинено: ping-ів більше немає
    assert socket.pings == 0


@pytest.mark.asyncio
async def test_each_open_is_a_new_connection(fake_clock: FakeClock) -> None:
    first, second = _ready_socket(), _ready_socket()
    connector = _Connector(first, second)
    stream, gen = _stream(connector, _Ticker(fake_clock))
    assert type(await _next(gen)) is StreamConnected
    first.drop()
    with pytest.raises(PrivateStreamLost):
        await _next(gen)
    retry = stream.open(margin_mode=MarginMode.ISOLATED)
    try:
        assert type(await _next(retry)) is StreamConnected
    finally:
        await retry.aclose()
    assert len(connector.urls) == 2
    await stream.aclose()
    assert connector.closed


# --- Адаптер ---


@pytest.mark.asyncio
async def test_adapter_without_keys_refuses_the_stream(fake_clock: FakeClock) -> None:

    limiter = SpyAccountLimiter(fake_clock)
    adapter = BybitAdapter(mode=ExchangeMode.TESTNET, limiter=limiter, client=ScriptedClient(_no_public))
    try:
        with pytest.raises(AdapterConfigError, match="ключ"):
            await anext(adapter.subscribe_private_stream())
    finally:
        await adapter.aclose()
        await limiter.aclose()


@pytest.mark.asyncio
async def test_adapter_reads_the_margin_mode_then_opens_the_stream(fake_clock: FakeClock) -> None:

    socket = _ready_socket()
    socket.push(_topic("position.linear", _position_row()))
    ticker = _Ticker(fake_clock)
    stream = BybitPrivateStream(ExchangeMode.TESTNET, CREDS, connector=_Connector(socket), sleep=ticker.sleep)

    def handler(path: str, _params: object) -> object:
        assert path == PATH_ACCOUNT_INFO
        return _raw(_account("REGULAR_MARGIN"))

    private = ScriptedPrivateClient(handler)  # type: ignore[arg-type]
    limiter = SpyAccountLimiter(fake_clock)
    adapter = BybitAdapter(
        mode=ExchangeMode.TESTNET,
        limiter=limiter,
        client=ScriptedClient(_no_public),
        private_client=private,
        private_stream=stream,
    )
    gen = adapter.subscribe_private_stream()
    try:
        assert type(await _next(gen)) is StreamConnected
        event = await _next(gen)
    finally:
        await gen.aclose()
        await adapter.aclose()
        await limiter.aclose()
    assert isinstance(event, PositionUpdate)
    assert event.position is not None
    assert event.position.margin_mode is MarginMode.CROSS
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO]


@pytest.mark.asyncio
async def test_adapter_turns_an_unavailable_account_read_into_a_lost_stream(fake_clock: FakeClock) -> None:

    def handler(path: str, _params: object) -> object:
        raise ExchangeUnavailable("down")

    stream = BybitPrivateStream(ExchangeMode.TESTNET, CREDS, connector=_Connector())
    limiter = SpyAccountLimiter(fake_clock)
    adapter = BybitAdapter(
        mode=ExchangeMode.TESTNET,
        limiter=limiter,
        client=ScriptedClient(_no_public),
        private_client=ScriptedPrivateClient(handler),  # type: ignore[arg-type]
        private_stream=stream,
        read_attempts=1,
    )
    try:
        with pytest.raises(PrivateStreamLost):
            await anext(adapter.subscribe_private_stream())
    finally:
        await adapter.aclose()
        await limiter.aclose()


def test_private_stream_does_not_combine_with_credentials(fake_clock: FakeClock) -> None:

    stream = BybitPrivateStream(ExchangeMode.TESTNET, CREDS, connector=_Connector())
    with pytest.raises(AdapterConfigError, match="private_stream"):
        BybitAdapter(
            mode=ExchangeMode.TESTNET,
            limiter=SpyAccountLimiter(fake_clock),
            client=ScriptedClient(_no_public),
            credentials=CREDS,
            private_stream=stream,
        )


def test_private_stream_of_another_mode_is_refused(fake_clock: FakeClock) -> None:

    stream = BybitPrivateStream(ExchangeMode.LIVE, CREDS, connector=_Connector())
    with pytest.raises(AdapterConfigError, match="режим"):
        BybitAdapter(
            mode=ExchangeMode.TESTNET,
            limiter=SpyAccountLimiter(fake_clock),
            client=ScriptedClient(_no_public),
            private_stream=stream,
        )


@pytest.mark.asyncio
async def test_a_dead_watchdog_closes_the_stream(fake_clock: FakeClock) -> None:
    """Рев'ю T3.5 (10): сторож упав — без ping і детектора «тиші» потік не лишається: CRITICAL і `PrivateStreamLost`."""

    async def broken_sleep(_ms: int) -> None:
        raise RuntimeError("bug in watchdog")

    socket = _ready_socket()
    stream = BybitPrivateStream(ExchangeMode.TESTNET, CREDS, connector=_Connector(socket), sleep=broken_sleep)
    gen = stream.open(margin_mode=MarginMode.ISOLATED)
    with capture_logs() as logs:
        assert type(await _next(gen)) is StreamConnected
        with pytest.raises(PrivateStreamLost, match="watchdog"):
            await _next(gen)
    assert socket.closed
    assert [e["log_level"] for e in logs if e["event"] == "private_stream_watchdog_failed"] == ["critical"]


@pytest.mark.asyncio
async def test_execution_frame_keeps_the_stop_order_type(fake_clock: FakeClock) -> None:
    """WS і REST розбирають виконання однаково: `stopOrderType` SL позиції доходить до `Fill` (T5.3 3/3)."""
    stop = _exec_row(execId="e-sl", orderLinkId="", stopOrderType="StopLoss")
    events = await _events_from(fake_clock, _topic("execution.linear", stop, _exec_row(execId="e-2")))
    fills = [event.fill for event in events if isinstance(event, FillUpdate)]
    assert [(fill.exec_id, fill.stop_order_type) for fill in fills] == [
        ("e-sl", StopOrderType.STOP_LOSS),
        ("e-2", None),
    ]
