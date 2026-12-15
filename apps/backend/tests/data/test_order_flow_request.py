"""Перевірка параметрів постановки потоку ордерів — одна для CLI і API (T6.18, b3-ui.md Е1)."""

from __future__ import annotations

from typing import Any

import pytest

from app.core.config import DAY_MS, Settings
from app.data.order_flow import OrderFlowRequest, OrderFlowRequestError, validate_order_flow_request
from tests.conftest import FAKE_NOW_MS

TRADING = "BTC/USDT:USDT"
RESEARCH = ("ETH/USDT:USDT", "SOL/USDT:USDT", "XRP/USDT:USDT", "BNB/USDT:USDT", "DOGE/USDT:USDT")
START = FAKE_NOW_MS - 30 * DAY_MS  # початок потоку ордерів у налаштуваннях
TODAY = FAKE_NOW_MS  # FAKE_NOW_MS — північ UTC


def _settings() -> Settings:
    values: dict[str, Any] = {
        "trading_symbol": TRADING,
        "research_symbols": RESEARCH,
        "order_flow_start_ms": START,
    }
    return Settings(_env_file=None, **values)  # type: ignore[call-arg]


def _check(**kw: Any) -> OrderFlowRequest:
    values: dict[str, Any] = {"symbols": None, "start_ms": None, "end_ms": None, "now": FAKE_NOW_MS + 5_000}
    values.update(kw)
    return validate_order_flow_request(_settings(), **values)


def test_defaults_are_research_symbols_from_the_configured_start_until_yesterday() -> None:
    assert _check() == OrderFlowRequest(symbols=RESEARCH, start_ms=START, end_ms=None)


def test_trading_symbol_is_allowed_and_repeats_are_taken_once() -> None:
    request = _check(symbols=[TRADING, TRADING, "ETH/USDT:USDT"], start_ms=TODAY - 2 * DAY_MS, end_ms=TODAY)
    assert request == OrderFlowRequest(symbols=(TRADING, "ETH/USDT:USDT"), start_ms=TODAY - 2 * DAY_MS, end_ms=TODAY)


@pytest.mark.parametrize(
    ("kw", "reason"),
    [
        ({"symbols": ["LTC/USDT:USDT"]}, "symbol_not_configured"),
        ({"symbols": ["ETHUSDT"]}, "symbol_invalid"),
        ({"symbols": []}, "symbol_invalid"),
        ({"start_ms": START - DAY_MS}, "start_before_configured"),
        ({"end_ms": TODAY + DAY_MS}, "end_after_yesterday"),
        ({"start_ms": START + 1}, "not_day_aligned"),
        ({"end_ms": TODAY - 1}, "not_day_aligned"),
        ({"start_ms": TODAY - DAY_MS, "end_ms": TODAY - DAY_MS}, "range_empty"),
        ({"start_ms": TODAY - DAY_MS, "end_ms": TODAY - 2 * DAY_MS}, "range_empty"),
        ({"start_ms": TODAY}, "range_empty"),
        ({"start_ms": -DAY_MS}, "not_day_aligned"),
    ],
    ids=[
        "foreign-symbol",
        "exchange-format",
        "no-symbols",
        "before-start",
        "today-included",
        "start-misaligned",
        "end-misaligned",
        "empty",
        "reversed",
        "start-today",
        "negative",
    ],
)
def test_bad_requests_are_refused_with_a_reason(kw: dict[str, Any], reason: str) -> None:
    with pytest.raises(OrderFlowRequestError) as refused:
        _check(**kw)
    assert refused.value.reason == reason
    assert isinstance(refused.value, ValueError)  # CLI: код виходу 2 до БД


def test_yesterday_is_the_last_day_allowed() -> None:
    assert _check(start_ms=TODAY - DAY_MS, end_ms=TODAY).end_ms == TODAY
