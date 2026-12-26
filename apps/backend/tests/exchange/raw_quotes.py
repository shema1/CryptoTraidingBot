"""Котирування через справжній розбір `BybitAdapter` поверх `FakeExchangeAdapter` (T4.11).

Ордери, позиції й баланс — фейк, а `fetch_ticker` і `fetch_close_quote` читають сирий рядок `/v5/market/tickers`: так
тести протоколу й gate бачать саме те, що дав би порожній рядок біржі, а не те, що про нього «знає» фейк.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from typing import Any, Final

from app.core.clock import FakeClock
from app.exchange.bybit import PATH_TICKERS, BybitAdapter, BybitRawResponse
from app.exchange.fake import FakeExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import CloseQuote, Ticker
from tests.exchange.test_bybit_public import _ok, _open, _raw

ABSENT: Final = object()

# Рядок USDT-перпетуала (форма — mainnet 2026-12-26); ціни збігаються з фейком тестів (last 60000).
_ROW: dict[str, object] = {
    "symbol": "BTCUSDT",
    "lastPrice": "60000.00",
    "indexPrice": "60001.00",
    "markPrice": "60000.00",
    "fundingRate": "-0.00006384",
    "nextFundingTime": "1798300800000",
    "bid1Price": "59990.00",
    "ask1Price": "60010.00",
    "bid1Size": "1.117",
    "ask1Size": "9.273",
    "fundingIntervalHour": "8",
}


def ticker_row(**overrides: object) -> dict[str, object]:
    """Рядок котирування; `ABSENT` прибирає поле."""
    row = {**_ROW, **overrides}
    return {key: value for key, value in row.items() if value is not ABSENT}


def tickers_body(*rows: dict[str, object]) -> dict[str, object]:
    return _ok({"category": "linear", "list": list(rows)})


class QuotesExhausted(BaseException):
    """Котирування запитали більше `max_quotes` разів: протокол зациклився. Не ловиться `except Exception`."""


class RawQuotes:
    """Фейкова біржа зі справжнім розбором котирування. `quotes` — журнал запитів (назви методів)."""

    def __init__(self, inner: FakeExchangeAdapter, bybit: BybitAdapter, *, max_quotes: int) -> None:
        self._inner = inner
        self._bybit = bybit
        self._max_quotes = max_quotes
        self.quotes: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _record(self, method: str) -> None:
        self.quotes.append(method)
        if len(self.quotes) > self._max_quotes:
            raise QuotesExhausted(f"{method}: понад {self._max_quotes} запитів")

    async def fetch_ticker(self, *, priority: RequestPriority, symbol: str) -> Ticker:
        self._record("fetch_ticker")
        return await self._bybit.fetch_ticker(priority=priority, symbol=symbol)

    async def fetch_close_quote(self, *, symbol: str) -> CloseQuote:
        self._record("fetch_close_quote")
        return await self._bybit.fetch_close_quote(symbol=symbol)


@asynccontextmanager
async def raw_quotes(
    clock: FakeClock,
    fake: FakeExchangeAdapter,
    body_of: Callable[[str], dict[str, object]],
    *,
    max_quotes: int = 10,
) -> AsyncIterator[RawQuotes]:
    """`body_of(символ Bybit)` — тіло відповіді на кожен запит котирування."""

    def handler(path: str, query: Mapping[str, str]) -> BybitRawResponse:
        assert path == PATH_TICKERS
        return _raw(body_of(query["symbol"]))

    async with _open(clock, handler) as (bybit, _limiter, _client):
        yield RawQuotes(fake, bybit, max_quotes=max_quotes)
