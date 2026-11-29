"""Експеримент T5.2 (2/5): `CandleFeed` на справжньому публічному WS і REST Bybit.

Лише публічні ринкові дані **без ключа** — mainnet (AGENTS.md: на mainnet лише read-only публічні запити) і Testnet.
Проганяє той самий код, що й бот (`BybitAdapter.subscribe_kline_stream`, `fetch_candle_open`, `CandleFeed`), на
M1 кількох символів і перевіряє:

1. кожна свічка, віддана потоком (WS `confirm` або REST-резерв), дорівнює REST-свічці `fetch_candles` після кінця
   прогону, і жодна не віддана двічі;
2. `open_price(t)` дорівнює `open` REST-свічки `t` і за скільки мс від відкриття `t` він відомий (разом із запитом
   п. 3 перед ним). Для останньої свічки прогону `t` ще формується — вона «не перевірено» (`open_unchecked`);
3. `fetch_candle_open` свічки, що формується (запит одразу після закриття `t-1`), дорівнює `open` REST-свічки `t`.

Запуск з `apps/backend`:

    PYTHONPATH=. uv run python -m experiments.candle_feed_live [хвилин]
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
from dataclasses import dataclass
from decimal import Decimal

from app.core.clock import SystemClock, now_ms, use_clock
from app.core.config import Settings
from app.exchange.bybit import PUBLIC_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.rate_limit import ProcessRole, RateLimitConfig, RateLimiter
from app.exchange.types import Candle, Timeframe
from app.trading.candle_feed import CandleFeed, ClosedCandle
from experiments.bybit_common import emit

SYMBOLS = ("BTC/USDT:USDT", "DOGE/USDT:USDT")
TF = Timeframe.M1
OPEN_WAIT_MS = 5_000
ORIGINS = {ExchangeMode.LIVE: "https://api.bybit.com", ExchangeMode.TESTNET: "https://api-testnet.bybit.com"}


@dataclass
class _Seen:
    closed: ClosedCandle
    next_open: Decimal | None
    next_open_after_ms: int
    forming_open: Decimal | None


async def _watch(adapter: BybitAdapter, symbol: str, minutes: int, seen: list[_Seen]) -> None:
    tf = TF.duration_ms
    current = (now_ms() // tf) * tf
    feed = CandleFeed(adapter, symbol=symbol, timeframe=TF, after_open_ms=current - tf)
    runner = asyncio.create_task(feed.run())
    try:
        for _ in range(minutes):
            closed = await asyncio.wait_for(feed.next_closed(), timeout=tf / 1000 + 30)
            entry = closed.candle.close_time_ms
            forming = await adapter.fetch_candle_open(symbol=symbol, timeframe=TF, open_time_ms=entry)
            value = await feed.open_price(entry, deadline_ms=entry + OPEN_WAIT_MS)
            seen.append(_Seen(closed, value, now_ms() - entry, forming))
    finally:
        runner.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await runner


async def _compare(mode: ExchangeMode, adapter: BybitAdapter, symbol: str, seen: list[_Seen]) -> None:
    await asyncio.sleep(3)  # запас остаточності REST для останньої відданої свічки
    opens = [item.closed.candle.open_time_ms for item in seen]
    duplicates = len(opens) - len(set(opens))
    start = min(opens)
    rest = {
        candle.open_time_ms: candle
        for candle in await adapter.fetch_candles(
            symbol=symbol, timeframe=TF, start_ms=start, end_ms=max(opens) + 2 * TF.duration_ms
        )
    }
    totals = {"candles": len(seen), "duplicates": duplicates, "ohlcv_mismatch": 0, "open_mismatch": 0}
    totals |= {"forming_mismatch": 0, "open_missing": 0, "open_unchecked": 0}
    for item in seen:
        candle = item.closed.candle
        reference: Candle | None = rest.get(candle.open_time_ms)
        following = rest.get(candle.close_time_ms)
        ohlcv_ok = reference == candle
        # Свічка `t` після останньої відданої ще формується: REST-еталону для її `open` немає — «не перевірено».
        checked = following is not None
        open_ok = following is not None and item.next_open == following.open
        forming_ok = following is not None and item.forming_open in (None, following.open)
        totals["ohlcv_mismatch"] += int(not ohlcv_ok)
        totals["open_unchecked"] += int(not checked)
        totals["open_mismatch"] += int(checked and item.next_open is not None and not open_ok)
        totals["open_missing"] += int(item.next_open is None)
        totals["forming_mismatch"] += int(checked and not forming_ok)
        emit(
            {
                "mode": mode.value,
                "symbol": symbol,
                "open_time_ms": candle.open_time_ms,
                "source": item.closed.source.value,
                "closed_late_ms": item.closed.received_at_ms - candle.close_time_ms,
                "ohlcv_eq_rest": ohlcv_ok,
                "next_open_checked": checked,
                "next_open_eq_rest": open_ok,
                "next_open_after_ms": item.next_open_after_ms,
                "forming_open": None if item.forming_open is None else str(item.forming_open),
                "forming_eq_rest": forming_ok,
            }
        )
    emit({"mode": mode.value, "symbol": symbol, "event": "summary", **totals})


async def _run(mode: ExchangeMode, minutes: int, limiter: RateLimiter) -> None:
    adapter = BybitAdapter(mode=mode, limiter=limiter.for_public(PUBLIC_HOSTS[mode]))
    try:
        if adapter.private_origin is not None or adapter.public_origin != ORIGINS[mode]:
            raise SystemExit(f"очікується публічний {ORIGINS[mode]} без ключа")
        seen: dict[str, list[_Seen]] = {symbol: [] for symbol in SYMBOLS}
        await asyncio.gather(*(_watch(adapter, symbol, minutes, seen[symbol]) for symbol in SYMBOLS))
        for symbol in SYMBOLS:
            await _compare(mode, adapter, symbol, seen[symbol])
    finally:
        await adapter.aclose()


async def main() -> None:
    minutes = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    settings = Settings()
    limiter = RateLimiter(RateLimitConfig(role=ProcessRole.TRADING, share_pct=settings.rate_limit_share_trading_pct))
    try:
        await asyncio.gather(*(_run(mode, minutes, limiter) for mode in (ExchangeMode.LIVE, ExchangeMode.TESTNET)))
    finally:
        await limiter.aclose()


if __name__ == "__main__":
    with use_clock(SystemClock()):
        asyncio.run(main())
