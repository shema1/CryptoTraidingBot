"""Джерела каналів UI без БД (T6.3): ціни, сповіщення, збій проходу, кадр без float."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from decimal import Decimal

import pytest
import pytest_asyncio
from starlette.types import Message

from app.api.realtime import ChannelHub, WsClient
from app.api.sources import UiFeed
from app.notify.center import ActiveAlert

pytestmark = pytest.mark.asyncio

SYMBOL = "BTC/USDT:USDT"


class _Sink:
    def __init__(self) -> None:
        self.frames: list[str] = []

    async def send_text(self, data: str) -> None:
        self.frames.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        return None

    async def receive(self) -> Message:
        await asyncio.Future()
        raise AssertionError("клієнт тесту не читає вхід")


class _Alerts:
    def __init__(self, items: tuple[ActiveAlert, ...] = ()) -> None:
        self.items = items

    def active_critical(self) -> tuple[ActiveAlert, ...]:
        return self.items

    def acknowledge(self, alert_id: str) -> bool:
        return False


class _Sessions:
    def __call__(self) -> _Sessions:
        raise RuntimeError("db")

    async def __aenter__(self) -> _Sessions:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None


def _no_float(value: object) -> None:
    if isinstance(value, float):
        raise AssertionError(value)
    if isinstance(value, list):
        for item in value:
            _no_float(item)
    elif isinstance(value, dict):
        for item in value.values():
            _no_float(item)


async def _flush() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


@pytest_asyncio.fixture
async def listener() -> AsyncIterator[tuple[UiFeed, _Sink, WsClient]]:
    hub = ChannelHub()
    feed = UiFeed(hub, _Sessions(), None)  # type: ignore[arg-type]
    sink = _Sink()
    client = WsClient(hub, sink)
    assert client.join("prices")
    assert client.join("alerts")
    client.start_sender()
    try:
        yield feed, sink, client
    finally:
        await client.aclose()


def _events(sink: _Sink, channel: str) -> list[dict[str, object]]:
    out = []
    for raw in sink.frames:
        frame = json.loads(raw)
        if frame.get("channel") == channel and frame.get("type") == "event":
            out.append(frame)
    return out


async def test_price_is_a_string_and_the_same_mark_is_not_repeated(
    listener: tuple[UiFeed, _Sink, WsClient],
) -> None:
    feed, sink, _client = listener
    feed.note_mark(mode="demo", symbol=SYMBOL, mark=Decimal("60000.50"), ts_ms=1_700_000_000_000)
    feed.note_mark(mode="demo", symbol=SYMBOL, mark=Decimal("60000.50"), ts_ms=1_700_000_000_100)
    feed.note_mark(mode="demo", symbol=SYMBOL, mark=Decimal("60001"), ts_ms=1_700_000_000_200)
    feed.note_mark(mode="testnet", symbol=SYMBOL, mark=Decimal("60001"), ts_ms=1_700_000_000_200)
    await _flush()
    events = _events(sink, "prices")
    assert [item["data"] for item in events] == [
        {"mode": "demo", "symbol": SYMBOL, "mark": "60000.50", "ts_ms": 1_700_000_000_000},
        {"mode": "demo", "symbol": SYMBOL, "mark": "60001", "ts_ms": 1_700_000_000_200},
        {"mode": "testnet", "symbol": SYMBOL, "mark": "60001", "ts_ms": 1_700_000_000_200},
    ]
    for frame in events:
        assert isinstance(frame["ts_ms"], int)
        _no_float(frame)
    feed.note_mark(mode="nope", symbol=SYMBOL, mark=Decimal("1"), ts_ms=1)
    feed.note_mark(mode="demo", symbol=SYMBOL, mark=Decimal("1"), ts_ms=-1)
    await _flush()
    assert len(_events(sink, "prices")) == 3


async def test_alerts_snapshot_changes_and_clears(listener: tuple[UiFeed, _Sink, WsClient]) -> None:
    feed, sink, _client = listener
    center = _Alerts()
    feed.set_alerts(center)
    feed._poll_alerts()
    await _flush()
    assert _events(sink, "alerts") == []
    center.items = (
        ActiveAlert("b", "k2", "друге", False, 0, 1),
        ActiveAlert("a", "k1", "перше", True, 2, 3),
    )
    feed._poll_alerts()
    feed._poll_alerts()
    await _flush()
    [frame] = _events(sink, "alerts")
    assert frame["data"] == {
        "alerts": [
            {
                "alert_id": "a",
                "key": "k1",
                "text": "перше",
                "acknowledged": True,
                "deliveries": 2,
                "occurrences": 3,
            },
            {
                "alert_id": "b",
                "key": "k2",
                "text": "друге",
                "acknowledged": False,
                "deliveries": 0,
                "occurrences": 1,
            },
        ]
    }
    _no_float(frame)
    center.items = ()
    feed._poll_alerts()
    await _flush()
    assert _events(sink, "alerts")[-1]["data"] == {"alerts": []}


async def test_a_failed_poll_does_not_stop_the_feed() -> None:
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        if len(sleeps) == 2:
            raise asyncio.CancelledError

    feed = UiFeed(ChannelHub(), _Sessions(), None, poll_ms=500, sleep=sleep)  # type: ignore[arg-type]
    with pytest.raises(asyncio.CancelledError):
        await feed.run()
    assert sleeps == [0.5, 0.5]
