"""Експеримент T3.7: затримка журналу транзакцій відносно виконань і балансу (рішення 0029, `LEDGER_OVERLAP_MS`).

Для `ROUNDS` циклів «MARKET-вхід → reduceOnly-вихід» мінімального розміру `SOL/USDT:USDT` фіксує, через скільки мс
після `execTime` кожне виконання з'являється в `account/transaction-log` (`TRADE`, за `tradeId`), і чи `cashBalance`
останнього запису дорівнює `walletBalance` гаманця в момент, коли журнал наздогнав. Опитування — раз на секунду,
до `WAIT_MS`. Передумова — позиції за символом немає. Запуск з `apps/backend`:

    PYTHONPATH=. uv run python -m experiments.journal_lag testnet   # або demo
"""

from __future__ import annotations

import asyncio
import sys
from decimal import Decimal

from app.core.clock import SystemClock, now_ms, use_clock
from app.exchange.bybit import ExchangeMode
from app.exchange.types import Fill, OrderType, PlaceOrderRequest, PositionSide, Side, new_client_order_id
from experiments.bybit_common import (
    EXPERIMENT_HOST_ID,
    PRIORITY,
    Session,
    ceil_step,
    emit,
    instrument,
    last_close,
    raw_request,
    session,
)

SYMBOL = "SOL/USDT:USDT"
ROUNDS = 3
WAIT_MS = 180_000


async def _journal_trades(s: Session, start_ms: int) -> dict[str, dict[str, object]]:
    body = await raw_request(
        s,
        "v5/account/transaction-log",
        {"accountType": "UNIFIED", "currency": "USDT", "type": "TRADE", "startTime": str(start_ms), "limit": "50"},
    )
    result = body.get("result")
    rows = result.get("list") if isinstance(result, dict) else None
    out: dict[str, dict[str, object]] = {}
    for row in rows if isinstance(rows, list) else []:
        if isinstance(row, dict):
            out[str(row.get("tradeId"))] = row
    return out


async def _order(s: Session, side: Side, qty: Decimal, *, reduce_only: bool) -> None:
    await s.adapter.place_order(
        PlaceOrderRequest(
            symbol=SYMBOL,
            client_order_id=new_client_order_id(EXPERIMENT_HOST_ID),
            side=side,
            order_type=OrderType.MARKET,
            qty=qty,
            reduce_only=reduce_only,
        ),
        priority=PRIORITY,
    )


async def main(mode: ExchangeMode) -> None:
    async with session(mode) as s:
        if await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
            raise SystemExit(f"передумова: позиції {SYMBOL} немає")
        rules = await instrument(s, SYMBOL)
        reference = await last_close(s, SYMBOL)
        qty = ceil_step(max(rules.min_qty, rules.min_notional * Decimal("1.1") / reference), rules.qty_step)
        for round_no in range(ROUNDS):
            started = now_ms() - 5_000
            await asyncio.sleep(1)
            try:
                await _order(s, Side.BUY, qty, reduce_only=False)
            finally:
                for position in await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
                    if position.side is PositionSide.LONG:
                        await _order(s, Side.SELL, position.qty, reduce_only=True)
            closed_at = now_ms()
            fills: list[Fill] = []
            while len(fills) < 2 and now_ms() < closed_at + WAIT_MS:
                fills = [
                    f
                    for f in await s.adapter.fetch_executions(start_ms=started, symbol=SYMBOL, priority=PRIORITY)
                    if f.ts_ms >= started + 5_000
                ]
                if len(fills) < 2:
                    await asyncio.sleep(1)
            executions_visible_after_close_ms = now_ms() - closed_at
            pending = {f.exec_id: f.ts_ms for f in fills}
            lags: dict[str, int] = {}
            balance_match: object = None
            deadline = now_ms() + WAIT_MS
            while pending and now_ms() < deadline:
                journal = await _journal_trades(s, started)
                for exec_id in [e for e in pending if e in journal]:
                    lags[exec_id] = now_ms() - pending.pop(exec_id)
                if not pending:
                    wallet = (await s.adapter.fetch_balance(priority=PRIORITY)).wallet_balance
                    latest = max(journal.values(), key=lambda row: int(str(row.get("transactionTime"))))
                    balance_match = str(wallet) == str(latest.get("cashBalance"))
                    break
                await asyncio.sleep(1)
            emit(
                {
                    "exp": "journal_lag",
                    "mode": mode.value,
                    "round": round_no,
                    "fills": len(fills),
                    "executions_visible_after_close_ms": executions_visible_after_close_ms,
                    "lag_ms_upper_bound": sorted(lags.values()),
                    "missing_after_wait": len(pending),
                    "wallet_eq_cash_balance": balance_match,
                }
            )
        emit({"event": "done", "positions": len(await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY))})


if __name__ == "__main__":
    with use_clock(SystemClock()):
        asyncio.run(main(ExchangeMode(sys.argv[1] if len(sys.argv) > 1 else "testnet")))
