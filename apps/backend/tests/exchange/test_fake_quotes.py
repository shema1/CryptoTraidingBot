"""`FakeExchangeAdapter`: котирування і тир 1 risk limit (T4.1)."""

from __future__ import annotations

from decimal import Decimal

import pytest

from app.exchange.errors import ExchangeTimeout, MalformedResponse
from app.exchange.fake import DEFAULT_MAINTENANCE_MARGIN_RATE, DEFAULT_RISK_LIMIT_VALUE, Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import RiskLimitTier
from tests.exchange.factories import LAST_PRICE, SYMBOL, make_fake


@pytest.mark.asyncio
async def test_default_quote_is_last_with_zero_funding() -> None:
    fake = make_fake()
    ticker = await fake.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    assert (ticker.bid, ticker.ask, ticker.last, ticker.mark) == (LAST_PRICE, LAST_PRICE, LAST_PRICE, LAST_PRICE)
    assert ticker.funding_rate == Decimal(0)
    assert ticker.next_funding_time_ms > ticker.ts_ms
    assert ticker.next_funding_time_ms % (8 * 3_600_000) == 0
    assert fake.calls_to("fetch_ticker")[-1].priority is RequestPriority.RECONCILE


@pytest.mark.asyncio
async def test_set_quote_controls_book_and_funding() -> None:
    fake = make_fake()
    fake.set_quote(SYMBOL, bid=Decimal("59990"), ask=Decimal("60010"), funding_rate=Decimal("-0.0003"))
    ticker = await fake.fetch_ticker(priority=RequestPriority.DATA, symbol=SYMBOL)
    assert (ticker.bid, ticker.ask, ticker.funding_rate) == (Decimal("59990"), Decimal("60010"), Decimal("-0.0003"))


@pytest.mark.asyncio
async def test_close_quote_follows_the_book_and_always_has_protection_priority() -> None:
    fake = make_fake()
    fake.set_quote(SYMBOL, bid=Decimal("59990"), ask=Decimal("60010"))
    quote = await fake.fetch_close_quote(symbol=SYMBOL)
    assert (quote.symbol, quote.bid, quote.ask) == (SYMBOL, Decimal("59990"), Decimal("60010"))
    assert fake.calls_to("fetch_close_quote")[-1].priority is RequestPriority.PROTECTION


@pytest.mark.asyncio
@pytest.mark.parametrize(("bid", "ask"), [(True, False), (False, True), (True, True)], ids=["bid", "ask", "both"])
async def test_empty_book_side_is_none_for_a_close_and_an_error_for_an_entry(bid: bool, ask: bool) -> None:
    """Як Bybit: закриття бачить другу сторону, а вхід котирування не отримує."""
    fake = make_fake()
    fake.set_empty_book_sides(SYMBOL, bid=bid, ask=ask)
    quote = await fake.fetch_close_quote(symbol=SYMBOL)
    assert (quote.bid is None, quote.ask is None) == (bid, ask)
    with pytest.raises(MalformedResponse):
        await fake.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    fake.set_empty_book_sides(SYMBOL)
    assert (await fake.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)).bid == LAST_PRICE


def test_set_quote_rejects_crossed_book_and_unknown_symbol() -> None:
    fake = make_fake()
    with pytest.raises(ValueError, match="ask"):
        fake.set_quote(SYMBOL, bid=Decimal("2"), ask=Decimal("1"))
    with pytest.raises(ValueError, match="невідомий інструмент"):
        fake.set_quote("XRP/USDT:USDT", bid=Decimal("1"), ask=Decimal("1"))


@pytest.mark.asyncio
async def test_default_and_custom_risk_limit_tier() -> None:
    fake = make_fake()
    tier = await fake.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    assert tier.risk_limit_value == DEFAULT_RISK_LIMIT_VALUE
    assert tier.maintenance_margin_rate == DEFAULT_MAINTENANCE_MARGIN_RATE
    assert tier.mm_deduction == Decimal(0)
    custom = RiskLimitTier(
        symbol=SYMBOL,
        risk_limit_value=Decimal("300000"),
        maintenance_margin_rate=Decimal("0.0033"),
        mm_deduction=Decimal(0),
        max_leverage=Decimal("150"),
    )
    fake.set_risk_limit(custom)
    assert await fake.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol=SYMBOL) == custom


@pytest.mark.asyncio
async def test_quote_faults_are_injectable() -> None:
    fake = make_fake()
    fake.fail_next("fetch_ticker", Fault.timeout())
    fake.fail_next("fetch_risk_limit_tier1", Fault.timeout())
    with pytest.raises(ExchangeTimeout):
        await fake.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
    with pytest.raises(ExchangeTimeout):
        await fake.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol=SYMBOL)
