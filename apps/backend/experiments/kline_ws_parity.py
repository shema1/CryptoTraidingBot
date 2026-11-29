"""Експеримент T5.2 (1/5): `TODO(verify-bybit)` b2 §5 «Звідки свічка» і крок 7.

Лише публічні ринкові дані **без ключа** — mainnet (AGENTS.md: на mainnet лише read-only публічні запити) і Testnet.
Перевіряє:

1. OHLCV повідомлення kline публічного WS з `confirm = true` дорівнює свічці REST (`fetch_candles` адаптера, вже після
   запасу остаточності) — на M1 і, якщо межа години потрапила в прогін, на 1h;
2. `open` **першого** оновлення WS-свічки `t` дорівнює `open` REST-свічки `t`;
3. затримку `confirm` від кінця свічки і першого оновлення від її початку (за часом біржі), дублі `confirm` і
   оновлення після `confirm`;
4. чи віддає testnet-хост години деривативів (OI, premium, mark, index, long/short) і funding.

Запуск з `apps/backend`:

    PYTHONPATH=. uv run python -m experiments.kline_ws_parity [хвилин]
"""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Coroutine, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import aiohttp

from app.core.clock import SystemClock, now_ms, use_clock
from app.core.config import Settings
from app.exchange.bybit import KLINE_FINALITY_MARGIN_MS, PUBLIC_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.liquidations import MAINNET_LINEAR_WS, TESTNET_LINEAR_WS
from app.exchange.rate_limit import ProcessRole, RateLimitConfig, RateLimiter
from app.exchange.types import Candle, Timeframe
from experiments.bybit_common import emit

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT")
INTERVALS = {"1": Timeframe.M1, "60": Timeframe.H1}
WS_URLS = {ExchangeMode.LIVE: MAINNET_LINEAR_WS, ExchangeMode.TESTNET: TESTNET_LINEAR_WS}
ORIGINS = {ExchangeMode.LIVE: "https://api.bybit.com", ExchangeMode.TESTNET: "https://api-testnet.bybit.com"}
PING_S = 20
REST_DELAY_S = 3


def _ccxt(symbol: str) -> str:
    return f"{symbol[:-4]}/USDT:USDT"


@dataclass
class _Seen:
    first_open: str | None = None
    first_after_start_ms: int | None = None
    confirm: dict[str, str] | None = None
    confirm_after_end_ms: int | None = None
    confirms: int = 0
    updates_after_confirm: int = 0
    confirm_changed: list[str] = field(default_factory=list)


async def _listen(mode: ExchangeMode, minutes: int, offset_ms: int, seen: dict[tuple[str, str, int], _Seen]) -> None:
    topics = [f"kline.{interval}.{symbol}" for interval in INTERVALS for symbol in SYMBOLS]
    deadline = now_ms() + minutes * 60_000
    async with aiohttp.ClientSession() as http, http.ws_connect(WS_URLS[mode], heartbeat=None) as ws:
        await ws.send_str(json.dumps({"op": "subscribe", "args": topics}))
        last_ping = now_ms()
        while now_ms() < deadline:
            if now_ms() - last_ping >= PING_S * 1000:
                await ws.send_str(json.dumps({"op": "ping"}))
                last_ping = now_ms()
            try:
                msg = await ws.receive(timeout=5)
            except TimeoutError:
                continue
            if msg.type is not aiohttp.WSMsgType.TEXT:
                emit({"mode": mode.value, "event": "ws_non_text", "type": str(msg.type)})
                if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    raise RuntimeError("ws closed")
                continue
            payload: dict[str, Any] = json.loads(msg.data)
            if "topic" not in payload:
                if payload.get("op") == "subscribe":
                    emit({"mode": mode.value, "event": "subscribed", "success": payload.get("success")})
                continue
            recv_ex = now_ms() + offset_ms
            _, interval, symbol = payload["topic"].split(".")
            for item in payload["data"]:
                key = (symbol, interval, int(item["start"]))
                state = seen.setdefault(key, _Seen())
                if state.first_open is None:
                    state.first_open = item["open"]
                    state.first_after_start_ms = recv_ex - int(item["start"])
                ohlcv = {name: item[name] for name in ("open", "high", "low", "close", "volume")}
                if item["confirm"]:
                    if state.confirm is not None and state.confirm != ohlcv:
                        state.confirm_changed.append(json.dumps(ohlcv))
                    state.confirms += 1
                    if state.confirm is None:
                        state.confirm = ohlcv
                        state.confirm_after_end_ms = recv_ex - (int(item["end"]) + 1)
                elif state.confirm is not None:
                    state.updates_after_confirm += 1


def _diff(ws: dict[str, str], rest: Candle) -> dict[str, tuple[str, str]]:
    out: dict[str, tuple[str, str]] = {}
    for name in ("open", "high", "low", "close", "volume"):
        if Decimal(ws[name]) != getattr(rest, name):
            out[name] = (ws[name], str(getattr(rest, name)))
    return out


async def _compare(mode: ExchangeMode, adapter: BybitAdapter, seen: dict[tuple[str, str, int], _Seen]) -> None:
    totals = {"confirmed": 0, "ohlcv_mismatch": 0, "first_open_mismatch": 0, "first_open_checked": 0}
    for (symbol, interval, start), state in sorted(seen.items()):
        tf = INTERVALS[interval]
        if state.confirm is None:
            continue
        rows = await adapter.fetch_candles(
            symbol=_ccxt(symbol), timeframe=tf, start_ms=start, end_ms=start + tf.duration_ms
        )
        rest = rows[0] if rows else None
        totals["confirmed"] += 1
        diff = None if rest is None else _diff(state.confirm, rest)
        first_ok = None
        # Перше оновлення справді «перше» лише для свічки, що почалась уже після підписки (не взята посередині).
        if rest is not None and state.first_after_start_ms is not None and state.first_after_start_ms < 10_000:
            totals["first_open_checked"] += 1
            first_ok = Decimal(state.first_open or "0") == rest.open
            totals["first_open_mismatch"] += int(not first_ok)
        totals["ohlcv_mismatch"] += int(bool(diff) or rest is None)
        emit(
            {
                "mode": mode.value,
                "symbol": symbol,
                "interval": interval,
                "start_ms": start,
                "rest_missing": rest is None,
                "ohlcv_diff": diff,
                "first_open_eq_rest": first_ok,
                "first_after_start_ms": state.first_after_start_ms,
                "confirm_after_end_ms": state.confirm_after_end_ms,
                "confirms": state.confirms,
                "confirm_changed": state.confirm_changed,
                "updates_after_confirm": state.updates_after_confirm,
            }
        )
    emit({"mode": mode.value, "event": "summary", **totals})


async def _derivatives(mode: ExchangeMode, adapter: BybitAdapter, server_ms: int) -> None:
    hour = Timeframe.H1.duration_ms
    end = server_ms // hour * hour
    start = end - 6 * hour
    symbol = "BTC/USDT:USDT"
    report: dict[str, Any] = {"mode": mode.value, "event": "derivatives", "window": [start, end]}
    probes: dict[str, Coroutine[Any, Any, Sequence[Any]]] = {
        "open_interest": adapter.fetch_open_interest(symbol=symbol, timeframe=Timeframe.H1, start_ms=start, end_ms=end),
        "premium": adapter.fetch_premium_index(symbol=symbol, timeframe=Timeframe.H1, start_ms=start, end_ms=end),
        "mark": adapter.fetch_mark_price_candles(symbol=symbol, timeframe=Timeframe.H1, start_ms=start, end_ms=end),
        "index": adapter.fetch_index_price_candles(symbol=symbol, timeframe=Timeframe.H1, start_ms=start, end_ms=end),
        "long_short": adapter.fetch_long_short_ratio(symbol=symbol, timeframe=Timeframe.H1, start_ms=start, end_ms=end),
        "funding": adapter.fetch_funding_history(symbol=symbol, start_ms=end - 72 * hour, end_ms=end),
    }
    for name, probe in probes.items():
        try:
            rows = await probe
        except Exception as exc:  # noqa: BLE001 — експеримент: фіксуємо збій як результат
            report[name] = {"error": type(exc).__name__, "detail": str(exc)[:200]}
            continue
        stamps = [
            getattr(r, "ts_ms", None) or getattr(r, "open_time_ms", None) or getattr(r, "funding_time_ms", None)
            for r in rows
        ]
        report[name] = {"rows": len(rows), "last_ms": max((s for s in stamps if s is not None), default=None)}
    emit(report)


async def _run(mode: ExchangeMode, minutes: int, limiter: RateLimiter) -> None:
    adapter = BybitAdapter(mode=mode, limiter=limiter.for_public(PUBLIC_HOSTS[mode]))
    try:
        if adapter.private_origin is not None or adapter.public_origin != ORIGINS[mode]:
            raise SystemExit(f"очікується публічний {ORIGINS[mode]} без ключа")
        server_ms = await adapter.fetch_time()
        offset = server_ms - now_ms()
        await _derivatives(mode, adapter, server_ms)
        seen: dict[tuple[str, str, int], _Seen] = {}
        await _listen(mode, minutes, offset, seen)
        await asyncio.sleep(REST_DELAY_S + KLINE_FINALITY_MARGIN_MS / 1000)
        await _compare(mode, adapter, seen)
    finally:
        await adapter.aclose()


async def main() -> None:
    minutes = int(sys.argv[1]) if len(sys.argv) > 1 else 12
    settings = Settings()
    limiter = RateLimiter(RateLimitConfig(role=ProcessRole.TRADING, share_pct=settings.rate_limit_share_trading_pct))
    try:
        await asyncio.gather(*(_run(mode, minutes, limiter) for mode in (ExchangeMode.LIVE, ExchangeMode.TESTNET)))
    finally:
        await limiter.aclose()


if __name__ == "__main__":
    with use_clock(SystemClock()):
        asyncio.run(main())
