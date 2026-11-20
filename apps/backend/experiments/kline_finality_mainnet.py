"""Експеримент T3.7 (передано з T1.3): чи вистачає `KLINE_FINALITY_MARGIN_MS` на **mainnet**.

Лише публічні ринкові дані mainnet **без ключа** (AGENTS.md: на mainnet — тільки read-only публічні запити).
Для кожної з `ROUNDS` хвилинних меж і кожного символу: свічка, віддана адаптером одразу після запасу
остаточності (+ `EDGE_BUFFER_MS`), порівнюється з тією самою свічкою через 5 с і через 60 с. Розбіжність означає, що
запасу не вистачає (свічка ще допрацьовувалась біржею). Запуск з `apps/backend`:

    PYTHONPATH=. uv run python -m experiments.kline_finality_mainnet
"""

from __future__ import annotations

import asyncio

from app.core.clock import SystemClock, now_ms, use_clock
from app.core.config import Settings
from app.exchange.bybit import KLINE_FINALITY_MARGIN_MS, PUBLIC_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.rate_limit import ProcessRole, RateLimitConfig, RateLimiter
from app.exchange.types import Candle, Timeframe
from experiments.bybit_common import emit

SYMBOLS = ("BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT", "DOGE/USDT:USDT")
ROUNDS = 10
EDGE_BUFFER_MS = 50
RECHECKS_S = (5, 60)


async def _candle(adapter: BybitAdapter, symbol: str, open_ms: int) -> Candle | None:
    step = Timeframe.M1.duration_ms
    rows = await adapter.fetch_candles(symbol=symbol, timeframe=Timeframe.M1, start_ms=open_ms, end_ms=open_ms + step)
    return rows[0] if rows else None


async def main() -> None:
    settings = Settings()
    limiter = RateLimiter(RateLimitConfig(role=ProcessRole.TRADING, share_pct=settings.rate_limit_share_trading_pct))
    # Без ключа: лише публічні дані mainnet, черга свого хоста (T3.11).
    adapter = BybitAdapter(mode=ExchangeMode.LIVE, limiter=limiter.for_public(PUBLIC_HOSTS[ExchangeMode.LIVE]))
    try:
        if adapter.private_origin is not None or adapter.public_origin != "https://api.bybit.com":
            raise SystemExit("очікується mainnet без ключа")
        step = Timeframe.M1.duration_ms
        mismatches = 0
        for round_no in range(ROUNDS):
            offset = await adapter.fetch_time() - now_ms()
            boundary = ((now_ms() + offset) // step + 1) * step
            wake = boundary + KLINE_FINALITY_MARGIN_MS + EDGE_BUFFER_MS
            await asyncio.sleep(max(0, wake - (now_ms() + offset)) / 1000)
            first = {symbol: await _candle(adapter, symbol, boundary - step) for symbol in SYMBOLS}
            fetched_after_ms = now_ms() + offset - boundary
            changes: dict[str, list[str]] = {}
            waited = 0
            for recheck in RECHECKS_S:
                await asyncio.sleep(recheck - waited)
                waited = recheck
                for symbol in SYMBOLS:
                    again = await _candle(adapter, symbol, boundary - step)
                    if again != first[symbol]:
                        changes.setdefault(symbol, []).append(f"+{recheck}s: {first[symbol]!r} -> {again!r}"[:400])
            mismatches += len(changes)
            emit(
                {
                    "exp": "kline_finality_mainnet",
                    "round": round_no,
                    "boundary_ms": boundary,
                    "fetched_after_boundary_ms": fetched_after_ms,
                    "missing": [symbol for symbol, candle in first.items() if candle is None],
                    "changed": changes,
                }
            )
        emit({"event": "done", "rounds": ROUNDS, "symbols": len(SYMBOLS), "changed_total": mismatches})
    finally:
        await adapter.aclose()
        await limiter.aclose()


if __name__ == "__main__":
    with use_clock(SystemClock()):
        asyncio.run(main())
