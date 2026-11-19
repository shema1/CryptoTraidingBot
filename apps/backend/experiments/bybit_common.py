"""Спільне для експериментів T3.7 над Bybit Testnet/Demo (ТЗ §19): адаптер, сирий приватний клієнт, вивід.

Експерименти — не тести й не прод: вони фіксують фактичну поведінку біржі, а висновки записуються в
`docs/bybit-assumptions.md`. Запуск — з `apps/backend`: `PYTHONPATH=. uv run python -m experiments.<модуль>`.

Безпека: лише режими `testnet` і `demo`, ключ — з `.env` через `Settings`; приватний хост звіряється з
`PRIVATE_HOSTS` до першого запиту (ключ ніколи не піде на mainnet). Вивід — лише поля відповідей біржі без ключа,
секрету й UID. Кожен експеримент, що відкриває позицію, закриває її у `finally` (reduceOnly).
"""

from __future__ import annotations

import json
import sys
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from app.core.clock import now_ms
from app.core.config import Settings
from app.exchange.accounts import credentials_for
from app.exchange.bybit import PRIVATE_HOSTS, BybitAdapter, BybitRawResponse, ExchangeMode, PrivateValue
from app.exchange.bybit_private import CcxtBybitPrivateClient
from app.exchange.rate_limit import ProcessRole, RateLimitConfig, RateLimiter, RequestPriority
from app.exchange.types import Instrument, Timeframe

# `HOST_ID` експериментів — окремий від ботів і contract-наборів (`tn`, `dm`).
EXPERIMENT_HOST_ID = "ex"
PRIORITY = RequestPriority.RECONCILE


@dataclass(frozen=True)
class Session:
    """Адаптер (торгівля через протокол) і сирий клієнт (поля відповіді, яких домен не несе)."""

    adapter: BybitAdapter
    raw: CcxtBybitPrivateClient
    mode: ExchangeMode


@asynccontextmanager
async def session(mode: ExchangeMode) -> AsyncIterator[Session]:
    if mode not in (ExchangeMode.TESTNET, ExchangeMode.DEMO):
        raise SystemExit("експерименти — лише testnet або demo")
    settings = Settings()
    credentials, reason = credentials_for(settings, mode)
    if credentials is None:
        raise SystemExit(f"немає ключа {mode.value}: {reason}")
    expected = f"https://{PRIVATE_HOSTS[mode]}"
    limiter = RateLimiter(RateLimitConfig(role=ProcessRole.TRADING, share_pct=settings.rate_limit_share_trading_pct))
    adapter = BybitAdapter(
        mode=mode,
        limiter=limiter,
        credentials=credentials,
        recv_window_ms=settings.recv_window_ms,
        ws_stale_ms=settings.ws_stale_s * 1000,
    )
    raw = CcxtBybitPrivateClient(mode, credentials, recv_window_ms=settings.recv_window_ms)
    try:
        if adapter.private_origin != expected or raw.private_origin != expected:
            raise SystemExit(f"приватний хост не {mode.value}")
        if mode is ExchangeMode.TESTNET and "testnet" not in adapter.public_origin:
            raise SystemExit("публічний хост не testnet")
        yield Session(adapter=adapter, raw=raw, mode=mode)
    finally:
        await raw.aclose()
        await adapter.aclose()
        await limiter.aclose()


async def raw_request(s: Session, path: str, params: Mapping[str, PrivateValue]) -> dict[str, object]:
    """Сирий підписаний запит (шлях — з `PRIVATE_ROUTES`); повертає тіло, не кидає на retCode ≠ 0."""
    response: BybitRawResponse = await s.raw.request(path, params)
    body = response.body
    if not isinstance(body, dict):
        return {"http_status": response.status, "body": str(body)[:500]}
    return {str(k): v for k, v in body.items()}


async def instrument(s: Session, symbol: str) -> Instrument:
    [found] = await s.adapter.fetch_instruments(symbols=[symbol])
    return found


async def last_close(s: Session, symbol: str) -> Decimal:
    """Ціна закриття останньої закритої 1h-свічки (орієнтир для мінімального розміру й далеких цін)."""
    candles = await s.adapter.fetch_candles(
        symbol=symbol, timeframe=Timeframe.H1, start_ms=now_ms() - 5 * Timeframe.H1.duration_ms
    )
    if not candles:
        raise SystemExit("немає закритих свічок")
    return candles[-1].close


def floor_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_FLOOR) * step


def ceil_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_CEILING) * step


def emit(record: Mapping[str, object]) -> None:
    """Рядок JSON у stdout (час — локальний `now_ms`)."""
    sys.stdout.write(json.dumps({"ts_ms": now_ms(), **record}, default=str, ensure_ascii=False) + "\n")
    sys.stdout.flush()
