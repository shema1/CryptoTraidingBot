"""Публічний WebSocket свічок Bybit v5 (ТЗ §5.5; T5.2): підписка, розбір kline, ping і «тиша», обрив, fail-closed;
REST `fetch_candle_open` адаптера.

Транспорт — скриптовий сокет (кадри кладе тест), час — `FakeClock`, сторож рухається лише `tick()` тесту.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Mapping
from decimal import Decimal
from typing import Any

import pytest

from app.core.clock import FakeClock
from app.exchange.bybit import PATH_KLINE, BybitAdapter, BybitRawResponse, ExchangeMode
from app.exchange.bybit_private_ws import DEFAULT_WS_STALE_MS, REPLY_TIMEOUT_MS, WATCH_TICK_MS, WS_STALE_MIN_MS
from app.exchange.bybit_public_ws import (
    PUBLIC_WS_URLS,
    BybitKlineStream,
    kline_topic,
    parse_kline_frame,
    public_stream_url,
)
from app.exchange.errors import AdapterConfigError, MalformedResponse, PublicStreamLost
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import KlineStreamConnected, KlineStreamEvent, KlineUpdate, Timeframe
from tests.exchange.factories import FAKE_NOW_MS
from tests.exchange.test_bybit_private_ws import _Connector, _settle, _Socket, _Ticker
from tests.exchange.test_bybit_public import _JITTER, SERVER, ScriptedClient, SpyLimiter, _ok, _raw, _sleep_for

SYMBOL = "BTC/USDT:USDT"
TF = Timeframe.H1
HOUR = TF.duration_ms
TOPIC = "kline.60.BTCUSDT"
T = (FAKE_NOW_MS // HOUR) * HOUR  # відкриття свічки t


def _row(start: int, *, confirm: bool, **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "start": start,
        "end": start + HOUR - 1,
        "interval": "60",
        "open": "60000.5",
        "close": "60100",
        "high": "60200",
        "low": "59900",
        "volume": "12.345",
        "turnover": "741000",
        "confirm": confirm,
        "timestamp": start + HOUR + 150,
    }
    row.update(overrides)
    return row


def _frame(*rows: dict[str, object], topic: str = TOPIC) -> dict[str, Any]:
    return {"topic": topic, "data": list(rows), "ts": FAKE_NOW_MS, "type": "snapshot"}


def _sub_ok(topic: str = TOPIC) -> dict[str, Any]:
    return {"success": True, "ret_msg": "subscribe", "conn_id": "c-1", "req_id": topic, "op": "subscribe"}


def _ready_socket() -> _Socket:
    socket = _Socket()
    socket.push(_sub_ok())
    return socket


def _stream(
    connector: _Connector,
    ticker: _Ticker,
    *,
    stale_ms: int = DEFAULT_WS_STALE_MS,
    mode: ExchangeMode = ExchangeMode.DEMO,
) -> tuple[BybitKlineStream, AsyncGenerator[KlineStreamEvent, None]]:
    stream = BybitKlineStream(mode, connector=connector, stale_ms=stale_ms, sleep=ticker.sleep)
    return stream, stream.open(symbol=SYMBOL, timeframe=TF)


async def _next(gen: AsyncGenerator[KlineStreamEvent, None]) -> KlineStreamEvent:
    return await asyncio.wait_for(anext(gen), timeout=2)


# --- URL, тема, параметри ---


def test_demo_and_live_read_mainnet_and_testnet_reads_testnet() -> None:
    assert public_stream_url(ExchangeMode.DEMO) == "wss://stream.bybit.com/v5/public/linear"
    assert public_stream_url(ExchangeMode.LIVE) == "wss://stream.bybit.com/v5/public/linear"
    assert public_stream_url(ExchangeMode.TESTNET) == "wss://stream-testnet.bybit.com/v5/public/linear"
    assert set(PUBLIC_WS_URLS) == set(ExchangeMode)


def test_mode_must_be_the_enum() -> None:
    with pytest.raises(AdapterConfigError):
        public_stream_url("demo")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("timeframe", "topic"),
    [(Timeframe.M1, "kline.1.BTCUSDT"), (Timeframe.H1, "kline.60.BTCUSDT"), (Timeframe.D1, "kline.D.BTCUSDT")],
)
def test_topic_uses_the_rest_interval_code(timeframe: Timeframe, topic: str) -> None:
    assert kline_topic(SYMBOL, timeframe) == topic


def test_topic_refuses_a_non_canonical_symbol() -> None:
    with pytest.raises(ValueError, match="канонічним"):
        kline_topic("BTCUSDT", TF)


@pytest.mark.parametrize("stale_ms", [WS_STALE_MIN_MS - 1, 0, True, 30_000.0])
def test_stale_window_is_validated(stale_ms: object) -> None:
    with pytest.raises((ValueError, TypeError), match="stale_ms"):
        BybitKlineStream(ExchangeMode.DEMO, connector=_Connector(), stale_ms=stale_ms)  # type: ignore[arg-type]


# --- Розбір кадру ---


def test_a_frame_with_confirm_and_the_next_first_update_gives_two_updates() -> None:
    raw = json.dumps(
        _frame(
            _row(T - HOUR, confirm=True),
            _row(T, confirm=False, open="60100", high="60100", low="60100", close="60100", volume="0"),
        )
    )
    closed, forming = parse_kline_frame(raw, topic=TOPIC, symbol=SYMBOL, timeframe=TF)
    assert closed == KlineUpdate(
        symbol=SYMBOL,
        timeframe=TF,
        open_time_ms=T - HOUR,
        open=Decimal("60000.5"),
        high=Decimal("60200"),
        low=Decimal("59900"),
        close=Decimal("60100"),
        volume=Decimal("12.345"),
        confirm=True,
        exchange_ts_ms=T + 150,
    )
    assert closed.candle().close_time_ms == T
    assert forming.confirm is False
    assert forming.open_time_ms == T
    assert forming.open == Decimal("60100")


def test_string_milliseconds_are_accepted() -> None:
    row = _row(T, confirm=False)
    row.update(start=str(T), end=str(T + HOUR - 1), timestamp=str(T + 5))
    (update,) = parse_kline_frame(json.dumps(_frame(row)), topic=TOPIC, symbol=SYMBOL, timeframe=TF)
    assert update.open_time_ms == T
    assert update.exchange_ts_ms == T + 5


@pytest.mark.parametrize(
    "raw",
    [
        json.dumps({"success": True, "ret_msg": "pong", "op": "ping", "conn_id": "c-1"}),
        json.dumps(_frame(_row(T, confirm=True), topic="kline.60.ETHUSDT")),
        json.dumps(_frame(_row(T, confirm=True), topic="kline.1.BTCUSDT")),
        json.dumps({"topic": "allLiquidation.BTCUSDT", "data": []}),
    ],
    ids=["pong", "other-symbol", "other-interval", "other-topic"],
)
def test_service_frames_and_foreign_topics_give_nothing(raw: str) -> None:
    assert parse_kline_frame(raw, topic=TOPIC, symbol=SYMBOL, timeframe=TF) == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"interval": "1"},
        {"end": T + HOUR},
        {"start": T + 1, "end": T + HOUR},
        {"confirm": "true"},
        {"open": 60000.5},
        {"open": ""},
        {"open": "NaN"},
        {"high": "59000"},
        {"low": "61000"},
        {"volume": "-1"},
        {"timestamp": -1},
        {"start": True},
        {"timestamp": None},
    ],
    ids=[
        "interval",
        "end",
        "unaligned",
        "confirm-str",
        "open-float",
        "open-empty",
        "open-nan",
        "high-below",
        "low-above",
        "volume-negative",
        "ts-negative",
        "start-bool",
        "ts-missing",
    ],
)
def test_a_broken_row_of_our_topic_is_malformed(overrides: dict[str, object]) -> None:
    row = _row(T, confirm=True)
    row.update(overrides)
    raw = json.dumps(_frame(row))
    with pytest.raises(MalformedResponse):
        parse_kline_frame(raw, topic=TOPIC, symbol=SYMBOL, timeframe=TF)


@pytest.mark.parametrize(
    "raw",
    ["not json", "[]", json.dumps({"topic": TOPIC, "data": []}), json.dumps({"topic": TOPIC, "data": [1]})],
    ids=["text", "array", "empty-data", "row-not-object"],
)
def test_an_unreadable_frame_is_malformed(raw: str) -> None:
    with pytest.raises(MalformedResponse):
        parse_kline_frame(raw, topic=TOPIC, symbol=SYMBOL, timeframe=TF)


# --- Підписка ---


@pytest.mark.asyncio
async def test_subscribe_then_connected_then_updates(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    socket.push(_frame(_row(T - HOUR, confirm=True), _row(T, confirm=False)))
    connector = _Connector(socket)
    _, gen = _stream(connector, _Ticker(fake_clock))
    try:
        assert await _next(gen) == KlineStreamConnected(connected_at_ms=FAKE_NOW_MS)
        first, second = await _next(gen), await _next(gen)
    finally:
        await gen.aclose()
    assert isinstance(first, KlineUpdate)
    assert first.confirm
    assert first.open_time_ms == T - HOUR
    assert isinstance(second, KlineUpdate)
    assert not second.confirm
    assert second.open_time_ms == T
    assert connector.urls == ["wss://stream.bybit.com/v5/public/linear"]
    assert socket.sent[0] == {"req_id": TOPIC, "op": "subscribe", "args": [TOPIC]}
    assert socket.closed


@pytest.mark.asyncio
async def test_updates_before_the_subscribe_reply_come_right_after_connected(fake_clock: FakeClock) -> None:
    socket = _Socket()
    socket.push(_frame(_row(T, confirm=False)))
    socket.push({"success": True, "ret_msg": "", "op": "subscribe", "req_id": "other"})  # чужа відповідь
    socket.push(_sub_ok())
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    try:
        assert type(await _next(gen)) is KlineStreamConnected
        update = await _next(gen)
    finally:
        await gen.aclose()
    assert isinstance(update, KlineUpdate)
    assert update.open_time_ms == T


@pytest.mark.asyncio
async def test_a_rejected_subscription_is_a_lost_stream(fake_clock: FakeClock) -> None:
    socket = _Socket()
    socket.push({"success": False, "ret_msg": "error:handler not found", "op": "subscribe", "req_id": TOPIC})
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    with pytest.raises(PublicStreamLost, match="rejected"):
        await _next(gen)
    assert socket.closed


@pytest.mark.asyncio
async def test_no_subscribe_reply_is_a_lost_stream(fake_clock: FakeClock) -> None:
    socket = _Socket()
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker)
    pending = asyncio.ensure_future(_next(gen))
    await ticker.tick(REPLY_TIMEOUT_MS // WATCH_TICK_MS - 1)
    assert not pending.done()
    await ticker.tick(1)
    with pytest.raises(PublicStreamLost, match="subscribe timeout"):
        await pending


@pytest.mark.asyncio
async def test_a_connect_failure_is_a_lost_stream(fake_clock: FakeClock) -> None:
    from app.exchange.errors import ExchangeUnavailable

    _, gen = _stream(_Connector(ExchangeUnavailable("dns")), _Ticker(fake_clock))
    with pytest.raises(PublicStreamLost, match="connect failed"):
        await _next(gen)


@pytest.mark.asyncio
async def test_a_broken_frame_of_our_topic_is_a_lost_stream_not_a_skipped_confirm(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    socket.push(_frame(_row(T - HOUR, confirm=True, close="")))
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    assert type(await _next(gen)) is KlineStreamConnected
    with pytest.raises(PublicStreamLost, match="unreadable"):
        await _next(gen)
    assert socket.closed


# --- Ping, «тиша», обрив ---


@pytest.mark.asyncio
async def test_pings_go_out_on_schedule_and_silence_is_a_lost_stream(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker, stale_ms=30_000)
    assert type(await _next(gen)) is KlineStreamConnected
    pending = asyncio.ensure_future(_next(gen))
    await ticker.tick(15)
    assert socket.pings == 1
    await ticker.tick(14)
    assert not pending.done()
    await ticker.tick(2)
    with pytest.raises(PublicStreamLost, match="stale"):
        await pending
    assert socket.closed


@pytest.mark.asyncio
async def test_a_pong_resets_the_silence(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    ticker = _Ticker(fake_clock)
    _, gen = _stream(_Connector(socket), ticker, stale_ms=30_000)
    assert type(await _next(gen)) is KlineStreamConnected
    pending = asyncio.ensure_future(_next(gen))
    for _ in range(4):
        await ticker.tick(20)
        socket.push({"success": True, "ret_msg": "pong", "conn_id": "c-1", "req_id": "ping", "op": "ping"})
        await _settle()
    assert not pending.done()
    socket.push(_frame(_row(T, confirm=False)))
    try:
        assert isinstance(await pending, KlineUpdate)
    finally:
        await gen.aclose()


@pytest.mark.asyncio
async def test_server_close_is_a_lost_stream(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    socket.drop()
    _, gen = _stream(_Connector(socket), _Ticker(fake_clock))
    assert type(await _next(gen)) is KlineStreamConnected
    with pytest.raises(PublicStreamLost):
        await _next(gen)


@pytest.mark.asyncio
async def test_consumer_close_stops_the_watchdog(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    ticker = _Ticker(fake_clock)
    stream, gen = _stream(_Connector(socket), ticker)
    assert type(await _next(gen)) is KlineStreamConnected
    await gen.aclose()
    assert socket.closed
    await ticker.tick(40)
    assert socket.pings == 0
    await stream.aclose()


# --- Адаптер ---


def _klines(rows: list[list[str]], *, time_ms: int) -> dict[str, object]:
    return _ok({"category": "linear", "symbol": "BTCUSDT", "list": rows}, time_ms=time_ms)


async def _adapter_open(
    fake_clock: FakeClock, body: dict[str, object]
) -> tuple[Decimal | None, SpyLimiter, ScriptedClient]:
    def handler(_path: str, _query: Mapping[str, str]) -> BybitRawResponse:
        return _raw(body)

    client = ScriptedClient(handler)
    limiter = SpyLimiter(fake_clock)
    adapter = BybitAdapter(
        mode=ExchangeMode.TESTNET, limiter=limiter, client=client, sleeper=_sleep_for(fake_clock), jitter=_JITTER
    )
    try:
        value = await adapter.fetch_candle_open(symbol=SYMBOL, timeframe=TF, open_time_ms=SERVER)
    finally:
        await adapter.aclose()
        await limiter.aclose()
    return value, limiter, client


@pytest.mark.asyncio
async def test_candle_open_of_a_forming_candle(fake_clock: FakeClock) -> None:
    body = _klines([[str(SERVER), "60000.5", "60010", "59990", "60001", "1.5", "100"]], time_ms=SERVER + 900)
    value, limiter, client = await _adapter_open(fake_clock, body)
    assert value == Decimal("60000.5")
    assert limiter.priorities == [RequestPriority.DATA]
    path, query = client.calls[0]
    assert path == PATH_KLINE
    assert query == {
        "category": "linear",
        "symbol": "BTCUSDT",
        "interval": "60",
        "start": str(SERVER),
        "end": str(SERVER),
        "limit": "1",
    }


@pytest.mark.parametrize(
    ("rows", "time_ms"),
    [([], SERVER + 900), ([[str(SERVER - HOUR), "1", "1", "1", "1", "0", "0"]], SERVER + 900), ([], SERVER - 1)],
    ids=["no-row", "other-candle", "not-started"],
)
@pytest.mark.asyncio
async def test_candle_open_is_none_when_the_exchange_has_no_such_candle(
    fake_clock: FakeClock, rows: list[list[str]], time_ms: int
) -> None:
    value, _, _ = await _adapter_open(fake_clock, _klines(rows, time_ms=time_ms))
    assert value is None


@pytest.mark.parametrize(
    "rows",
    [[[str(SERVER), "0", "1", "1", "1", "0", "0"]], [[str(SERVER), "x"]], [[str(SERVER), "", "1", "1", "1", "0", "0"]]],
    ids=["zero", "short", "empty"],
)
@pytest.mark.asyncio
async def test_candle_open_refuses_a_broken_row(fake_clock: FakeClock, rows: list[list[str]]) -> None:
    with pytest.raises(MalformedResponse):
        await _adapter_open(fake_clock, _klines(rows, time_ms=SERVER + 900))


@pytest.mark.asyncio
async def test_candle_open_validates_arguments_before_the_network(fake_clock: FakeClock) -> None:
    client = ScriptedClient(lambda _p, _q: _raw({}))
    limiter = SpyLimiter(fake_clock)
    adapter = BybitAdapter(mode=ExchangeMode.TESTNET, limiter=limiter, client=client)
    try:
        with pytest.raises(ValueError, match="вирівняний"):
            await adapter.fetch_candle_open(symbol=SYMBOL, timeframe=TF, open_time_ms=SERVER + 1)
        with pytest.raises(ValueError, match="канонічним"):
            await adapter.fetch_candle_open(symbol="BTCUSDT", timeframe=TF, open_time_ms=SERVER)
    finally:
        await adapter.aclose()
        await limiter.aclose()
    assert client.calls == []


@pytest.mark.asyncio
async def test_adapter_streams_klines_through_its_own_mode_stream(fake_clock: FakeClock) -> None:
    socket = _ready_socket()
    connector = _Connector(socket)
    ticker = _Ticker(fake_clock)
    stream = BybitKlineStream(ExchangeMode.TESTNET, connector=connector, sleep=ticker.sleep)
    limiter = SpyLimiter(fake_clock)
    adapter = BybitAdapter(
        mode=ExchangeMode.TESTNET, limiter=limiter, client=ScriptedClient(lambda _p, _q: _raw({})), kline_stream=stream
    )
    gen = adapter.subscribe_kline_stream(symbol=SYMBOL, timeframe=TF)
    try:
        assert type(await _next(gen)) is KlineStreamConnected
    finally:
        await gen.aclose()
        await adapter.aclose()
        await limiter.aclose()
    assert connector.urls == ["wss://stream-testnet.bybit.com/v5/public/linear"]
    assert connector.closed  # aclose адаптера закриває й транспорт потоку свічок


def test_adapter_refuses_a_kline_stream_of_another_mode(fake_clock: FakeClock) -> None:
    stream = BybitKlineStream(ExchangeMode.DEMO, connector=_Connector())
    with pytest.raises(AdapterConfigError, match="kline_stream іншого режиму"):
        BybitAdapter(mode=ExchangeMode.TESTNET, limiter=SpyLimiter(fake_clock), kline_stream=stream)
    with pytest.raises(AdapterConfigError, match="без ws_stale_ms"):
        BybitAdapter(
            mode=ExchangeMode.DEMO,
            limiter=SpyLimiter(fake_clock, host=_demo_host()),
            kline_stream=stream,
            ws_stale_ms=30_000,
        )


def test_adapter_builds_its_kline_stream_with_the_configured_silence(fake_clock: FakeClock) -> None:
    adapter = BybitAdapter(mode=ExchangeMode.TESTNET, limiter=SpyLimiter(fake_clock), ws_stale_ms=45_000)
    assert repr(adapter._kline_stream) == "BybitKlineStream(mode=testnet, stale_ms=45000)"


def _demo_host() -> Any:
    from app.exchange.bybit import PUBLIC_HOSTS

    return PUBLIC_HOSTS[ExchangeMode.DEMO]
