"""Bybit: котирування і тир 1 risk limit для `RiskGate` (T4.1) на записаних відповідях.

Форми тіл — з відповідей mainnet і Testnet (`BTCUSDT`, 2026-11-21, read-only без ключів): ціни рядками, у тикері
немає власної мітки часу, `mmDeduction` тиру 1 — порожній рядок, тир 1 позначено `isLowestRisk: 1`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import Final

import pytest

from app.core.clock import FakeClock
from app.exchange.bybit import PATH_RISK_LIMIT, PATH_TICKERS, BybitRawResponse
from app.exchange.errors import MalformedResponse
from app.exchange.rate_limit import EndpointGroup, RequestPriority
from app.exchange.types import CloseQuote, RiskLimitTier, Ticker
from tests.exchange.test_bybit_public import SERVER, SYMBOL, _ok, _open, _raw

_TICKER_ROW: dict[str, object] = {
    "symbol": "BTCUSDT",
    "lastPrice": "57720.00",
    "indexPrice": "57752.42",
    "markPrice": "57724.68",
    "fundingRate": "-0.00004681",
    "nextFundingTime": "1795276800000",
    "bid1Price": "57719.90",
    "ask1Price": "57720.00",
    "bid1Size": "1.117",
    "ask1Size": "9.273",
    "fundingIntervalHour": "8",
}


def _tier(
    tier_id: int, value: str, mmr: str, deduction: str, *, lowest: int, symbol: str = "BTCUSDT"
) -> dict[str, object]:
    return {
        "id": tier_id,
        "symbol": symbol,
        "riskLimitValue": value,
        "maintenanceMargin": mmr,
        "initialMargin": "0.01",
        "isLowestRisk": lowest,
        "maxLeverage": "150.00" if lowest else "100.00",
        "mmDeduction": deduction,
    }


_TIERS: list[dict[str, object]] = [
    _tier(1, "300000", "0.0033", "", lowest=1),
    _tier(2, "2000000", "0.005", "510", lowest=0),
]


def _handler(body: dict[str, object]) -> Callable[[str, Mapping[str, str]], BybitRawResponse]:
    def handler(_path: str, _query: Mapping[str, str]) -> BybitRawResponse:
        return _raw(body)

    return handler


def _tickers(rows: list[dict[str, object]]) -> dict[str, object]:
    return _ok({"category": "linear", "list": rows})


def _risk(rows: list[dict[str, object]]) -> dict[str, object]:
    return _ok({"category": "linear", "list": rows, "nextPageCursor": ""})


@pytest.mark.asyncio
async def test_ticker_parses_book_mark_and_funding_with_exchange_time(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _handler(_tickers([_TICKER_ROW]))) as (adapter, limiter, client):
        ticker = await adapter.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    assert ticker == Ticker(
        symbol=SYMBOL,
        bid=Decimal("57719.90"),
        ask=Decimal("57720.00"),
        last=Decimal("57720.00"),
        mark=Decimal("57724.68"),
        funding_rate=Decimal("-0.00004681"),
        next_funding_time_ms=1795276800000,
        funding_interval_min=480,
        ts_ms=SERVER,
    )
    assert client.calls == [(PATH_TICKERS, {"category": "linear", "symbol": "BTCUSDT"})]
    assert limiter.priorities == [RequestPriority.RECONCILE]
    assert limiter.groups == [EndpointGroup.MARKET]


_ABSENT: Final = object()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raw", "minutes"),
    [
        ("8", 480),
        ("1", 60),
        ("2", 120),
        ("4", 240),
        ("24", 1_440),
        (_ABSENT, None),
        (None, None),
        ("", None),
        ("0", None),
        ("-8", None),
        ("+8", None),
        ("08", None),
        ("8.0", None),
        ("0.5", None),
        (" 8", None),
        ("8\n", None),
        ("٨", None),  # цифра не ASCII
        ("25", None),
        ("480", None),
        ("9" * 5_000, None),
        ("abc", None),
        (8, None),
        (8.0, None),
        (True, None),
        (["8"], None),
        ({"h": "8"}, None),
    ],
    ids=lambda value: repr(value)[:12],
)
async def test_ticker_funding_interval_never_breaks_the_quote(
    fake_clock: FakeClock, raw: object, minutes: int | None
) -> None:
    """T2.31: зіпсований інтервал — `None`, а не помилка: вхід відхиляє `RiskGate` з кодом `RISK_INSTRUMENT`."""
    row = dict(_TICKER_ROW)
    if raw is _ABSENT:
        del row["fundingIntervalHour"]
    else:
        row["fundingIntervalHour"] = raw
    async with _open(fake_clock, _handler(_tickers([row]))) as (adapter, _limiter, _client):
        ticker = await adapter.fetch_ticker(priority=RequestPriority.PROTECTION, symbol=SYMBOL)
    assert ticker.funding_interval_min == minutes
    assert (ticker.bid, ticker.ask, ticker.mark) == (Decimal("57719.90"), Decimal("57720.00"), Decimal("57724.68"))


@pytest.mark.asyncio
async def test_ticker_priority_is_the_callers(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _handler(_tickers([_TICKER_ROW]))) as (adapter, limiter, _client):
        await adapter.fetch_ticker(priority=RequestPriority.DATA, symbol=SYMBOL)
    assert limiter.priorities == [RequestPriority.DATA]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field", ["bid1Price", "ask1Price", "lastPrice", "markPrice", "fundingRate", "nextFundingTime"]
)
async def test_ticker_with_empty_field_is_malformed_not_a_quote(fake_clock: FakeClock, field: str) -> None:
    row = {**_TICKER_ROW, field: ""}
    async with _open(fake_clock, _handler(_tickers([row]))) as (adapter, _limiter, _client):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("bid", "ask"),
    [("0", "57720.00"), ("57719.90", "0"), ("57721.00", "57720.00")],
    ids=["zero-bid", "zero-ask", "crossed"],
)
async def test_ticker_with_zero_or_crossed_book_is_malformed(fake_clock: FakeClock, bid: str, ask: str) -> None:
    row = {**_TICKER_ROW, "bid1Price": bid, "ask1Price": ask}
    async with _open(fake_clock, _handler(_tickers([row]))) as (adapter, _limiter, _client):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rows",
    [[], [{**_TICKER_ROW, "symbol": "ETHUSDT"}], [_TICKER_ROW, _TICKER_ROW]],
    ids=["empty", "other-symbol", "duplicate"],
)
async def test_ticker_without_exactly_one_row_of_the_symbol_is_malformed(
    fake_clock: FakeClock, rows: list[dict[str, object]]
) -> None:
    async with _open(fake_clock, _handler(_tickers(rows))) as (adapter, _limiter, _client):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)


@pytest.mark.asyncio
async def test_ticker_non_linear_category_is_malformed(fake_clock: FakeClock) -> None:
    body = _ok({"category": "spot", "list": [_TICKER_ROW]})
    async with _open(fake_clock, _handler(body)) as (adapter, _limiter, _client):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)


# ---------------------------------------------------------------- ціна закриття (T4.11, рішення 0078)

_SIDE_BROKEN = pytest.mark.parametrize(
    "raw",
    ["", "0", "-57720", "NaN", "Infinity", "abc", " 57720", 57720, None],
    ids=["empty", "zero", "negative", "nan", "infinity", "text", "spaces", "number", "null"],
)


@pytest.mark.asyncio
async def test_close_quote_takes_only_the_book_with_exchange_time_and_protection_priority(
    fake_clock: FakeClock,
) -> None:
    async with _open(fake_clock, _handler(_tickers([_TICKER_ROW]))) as (adapter, limiter, client):
        quote = await adapter.fetch_close_quote(symbol=SYMBOL)
    assert quote == CloseQuote(
        symbol=SYMBOL,
        bid=Decimal(str(_TICKER_ROW["bid1Price"])),
        ask=Decimal(str(_TICKER_ROW["ask1Price"])),
        ts_ms=SERVER,
    )
    assert limiter.priorities == [RequestPriority.PROTECTION]
    assert client.calls == [(PATH_TICKERS, {"category": "linear", "symbol": "BTCUSDT"})]


@pytest.mark.asyncio
async def test_close_quote_ignores_every_field_except_the_book(fake_clock: FakeClock) -> None:
    """Рядок лише із символом і книгою: жодне інше поле — порожнє, зіпсоване чи відсутнє — не зриває закриття."""
    bare = {key: _TICKER_ROW[key] for key in ("symbol", "bid1Price", "ask1Price")}
    broken = {**_TICKER_ROW, **{key: "" for key in _TICKER_ROW if key not in bare}}
    for row in (bare, broken):
        async with _open(fake_clock, _handler(_tickers([row]))) as (adapter, _limiter, _client):
            quote = await adapter.fetch_close_quote(symbol=SYMBOL)
        assert (str(quote.bid), str(quote.ask)) == (_TICKER_ROW["bid1Price"], _TICKER_ROW["ask1Price"])


@pytest.mark.asyncio
@_SIDE_BROKEN
@pytest.mark.parametrize("field", ["bid1Price", "ask1Price"])
async def test_close_quote_broken_side_is_none_and_keeps_the_other(
    fake_clock: FakeClock, field: str, raw: object
) -> None:
    async with _open(fake_clock, _handler(_tickers([{**_TICKER_ROW, field: raw}]))) as (adapter, _limiter, _client):
        quote = await adapter.fetch_close_quote(symbol=SYMBOL)
    broken, kept = (quote.bid, quote.ask) if field == "bid1Price" else (quote.ask, quote.bid)
    other = "ask1Price" if field == "bid1Price" else "bid1Price"
    assert broken is None
    assert str(kept) == _TICKER_ROW[other]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rows",
    [[], [{**_TICKER_ROW, "symbol": "ETHUSDT"}], [_TICKER_ROW, _TICKER_ROW]],
    ids=["empty", "other-symbol", "duplicate"],
)
async def test_close_quote_needs_exactly_one_row_of_the_symbol(
    fake_clock: FakeClock, rows: list[dict[str, object]]
) -> None:
    async with _open(fake_clock, _handler(_tickers(rows))) as (adapter, _limiter, _client):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_close_quote(symbol=SYMBOL)


@pytest.mark.asyncio
async def test_close_quote_non_linear_category_or_bad_time_is_malformed(fake_clock: FakeClock) -> None:
    for body in (_ok({"category": "spot", "list": [_TICKER_ROW]}), {**_tickers([_TICKER_ROW]), "time": "x"}):
        async with _open(fake_clock, _handler(body)) as (adapter, _limiter, _client):
            with pytest.raises(MalformedResponse):
                await adapter.fetch_close_quote(symbol=SYMBOL)


@pytest.mark.asyncio
async def test_risk_limit_tier1_is_the_lowest_risk_row_with_empty_deduction_as_zero(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _handler(_risk(list(reversed(_TIERS))))) as (adapter, limiter, client):
        tier = await adapter.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    assert tier == RiskLimitTier(
        symbol=SYMBOL,
        risk_limit_value=Decimal("300000"),
        maintenance_margin_rate=Decimal("0.0033"),
        mm_deduction=Decimal(0),
        max_leverage=Decimal("150.00"),
    )
    assert client.calls == [(PATH_RISK_LIMIT, {"category": "linear", "symbol": "BTCUSDT"})]
    assert limiter.priorities == [RequestPriority.RECONCILE]


@pytest.mark.asyncio
async def test_risk_limit_explicit_deduction_is_kept(fake_clock: FakeClock) -> None:
    rows = [_tier(1, "300000", "0.0033", "12.5", lowest=1)]
    async with _open(fake_clock, _handler(_risk(rows))) as (adapter, _limiter, _client):
        tier = await adapter.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    assert tier.mm_deduction == Decimal("12.5")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rows",
    [
        [],
        [_tier(2, "2000000", "0.005", "510", lowest=0)],
        [_tier(1, "300000", "0.0033", "", lowest=1), _tier(9, "300000", "0.0033", "", lowest=1)],
        [_tier(1, "300000", "0.0033", "", lowest=1, symbol="ETHUSDT")],
        [_tier(1, "300000", "0.0033", "", lowest=1), _tier(2, "100000", "0.002", "", lowest=0)],
        [_tier(1, "300000", "0", "", lowest=1)],
        [_tier(1, "300000", "1", "", lowest=1)],
        [_tier(1, "0", "0.0033", "", lowest=1)],
        [_tier(1, "300000", "0.0033", "-1", lowest=1)],
    ],
    ids=[
        "empty",
        "no-lowest",
        "two-lowest",
        "other-symbol",
        "lowest-not-smallest",
        "zero-mmr",
        "mmr-one",
        "zero-limit",
        "negative-deduction",
    ],
)
async def test_risk_limit_without_a_sane_tier1_is_malformed(
    fake_clock: FakeClock, rows: list[dict[str, object]]
) -> None:
    async with _open(fake_clock, _handler(_risk(rows))) as (adapter, _limiter, _client):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol=SYMBOL)


@pytest.mark.asyncio
async def test_invalid_symbol_does_not_call_the_exchange(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _handler(_tickers([_TICKER_ROW]))) as (adapter, _limiter, client):
        with pytest.raises(ValueError, match="канонічним"):
            await adapter.fetch_ticker(priority=RequestPriority.RECONCILE, symbol="BTCUSDT")
        with pytest.raises(ValueError, match="канонічним"):
            await adapter.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol="BTCUSDT")
        with pytest.raises(ValueError, match="канонічним"):
            await adapter.fetch_close_quote(symbol="BTCUSDT")
    assert client.calls == []


@pytest.mark.asyncio
async def test_priority_must_be_an_enum(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _handler(_tickers([_TICKER_ROW]))) as (adapter, _limiter, client):
        with pytest.raises(ValueError, match="пріоритет"):
            await adapter.fetch_ticker(priority="RECONCILE", symbol=SYMBOL)  # type: ignore[arg-type]
    assert client.calls == []
