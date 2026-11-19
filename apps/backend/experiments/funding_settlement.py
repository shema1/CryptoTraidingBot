"""Експеримент T3.7: запис `SETTLEMENT` (funding) у журналі транзакцій Bybit Testnet (рішення 0029, T3.4).

Що фіксує:
- знак `funding` для LONG і рівність `change = cashFlow + funding − fee` на реальному funding;
- затримку появи `SETTLEMENT` у журналі відносно `transactionTime` і відносно моменту funding;
- чи `cashBalance` запису дорівнює `walletBalance` гаманця, коли журнал наздогнав;
- затримку журналу для `TRADE` закриття (виконання → запис у журналі);
- чи розбирає адаптер запис (`fetch_transactions`), без `MalformedResponse`.

Дія на біржі: мінімальна LONG-позиція `ETH/USDT:USDT` на Testnet з SL −20% і TP +20% на біржі; тримається до
найближчого funding (00/08/16 UTC) і закривається reduceOnly у `finally`. Передумова — позиції за символом немає
(інакше вихід без жодного ордера). Запуск з `apps/backend` (до 8 год, у фоні, з `caffeinate -i`):

    PYTHONPATH=. uv run python -m experiments.funding_settlement
"""

from __future__ import annotations

import asyncio
from decimal import Decimal

from app.core.clock import SystemClock, now_ms, use_clock
from app.exchange.bybit import ExchangeMode
from app.exchange.types import OrderType, PlaceOrderRequest, PositionSide, Side, new_client_order_id
from experiments.bybit_common import (
    EXPERIMENT_HOST_ID,
    PRIORITY,
    Session,
    ceil_step,
    emit,
    floor_step,
    instrument,
    last_close,
    raw_request,
    session,
)

SYMBOL = "ETH/USDT:USDT"
EXCHANGE_SYMBOL = "ETHUSDT"
FUNDING_PERIOD_MS = 8 * 3_600_000
POLL_S = 10
SETTLEMENT_WAIT_MS = 30 * 60_000
JOURNAL_WAIT_MS = 10 * 60_000


def _next_funding_ms(now: int) -> int:
    return (now // FUNDING_PERIOD_MS + 1) * FUNDING_PERIOD_MS


async def _journal(s: Session, start_ms: int, kind: str | None = None) -> list[dict[str, object]]:
    params: dict[str, str | bool | int] = {
        "accountType": "UNIFIED",
        "currency": "USDT",
        "startTime": str(start_ms),
        "endTime": str(now_ms() + 60_000),
        "limit": "50",
    }
    if kind is not None:
        params["type"] = kind
    body = await raw_request(s, "v5/account/transaction-log", params)
    result = body.get("result")
    rows = result.get("list") if isinstance(result, dict) else None
    return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []


async def _wallet(s: Session) -> Decimal:
    return (await s.adapter.fetch_balance(priority=PRIORITY)).wallet_balance


def _formula_ok(row: dict[str, object]) -> bool:
    def num(key: str) -> Decimal:
        value = row.get(key)
        return Decimal(value) if isinstance(value, str) and value != "" else Decimal(0)

    return num("change") == num("cashFlow") + num("funding") - num("fee")


async def _close(s: Session, qty: Decimal) -> None:
    for position in await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
        if position.side is PositionSide.LONG:
            await s.adapter.place_order(
                PlaceOrderRequest(
                    symbol=SYMBOL,
                    client_order_id=new_client_order_id(EXPERIMENT_HOST_ID),
                    side=Side.SELL,
                    order_type=OrderType.MARKET,
                    qty=min(position.qty, qty),
                    reduce_only=True,
                ),
                priority=PRIORITY,
            )


async def main() -> None:
    async with session(ExchangeMode.TESTNET) as s:
        if await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
            raise SystemExit(f"передумова: позиції {SYMBOL} на Testnet немає")
        rules = await instrument(s, SYMBOL)
        reference = await last_close(s, SYMBOL)
        qty = ceil_step(max(rules.min_qty, rules.min_notional * Decimal("1.1") / reference), rules.qty_step)
        started = now_ms() - 60_000
        funding_at = _next_funding_ms(now_ms())
        emit({"event": "start", "qty": qty, "reference": reference, "funding_at_ms": funding_at})
        entry = PlaceOrderRequest(
            symbol=SYMBOL,
            client_order_id=new_client_order_id(EXPERIMENT_HOST_ID),
            side=Side.BUY,
            order_type=OrderType.MARKET,
            qty=qty,
            reduce_only=False,
            stop_loss=floor_step(reference * Decimal("0.8"), rules.tick_size),
            take_profit=ceil_step(reference * Decimal("1.2"), rules.tick_size),
        )
        try:
            await s.adapter.place_order(entry, priority=PRIORITY)
            [position] = await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY)
            emit({"event": "opened", "qty": position.qty, "entry": position.entry_price, "sl": position.stop_loss})

            while now_ms() < funding_at + 5_000:
                await asyncio.sleep(min(300.0, max(1.0, (funding_at + 5_000 - now_ms()) / 1000)))
                positions = await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY)
                emit({"event": "holding", "open": bool(positions), "to_funding_s": (funding_at - now_ms()) // 1000})
                if not positions:
                    raise SystemExit("позицію закрито до funding (SL/TP?) — експеримент не відбувся")

            seen: dict[str, object] | None = None
            while seen is None and now_ms() < funding_at + SETTLEMENT_WAIT_MS:
                rows = [
                    row
                    for row in await _journal(s, funding_at - 600_000, "SETTLEMENT")
                    if row.get("symbol") == EXCHANGE_SYMBOL
                ]
                if rows:
                    seen = rows[0]
                    wallet = await _wallet(s)
                    tx_time = int(str(seen.get("transactionTime")))
                    emit(
                        {
                            "event": "settlement",
                            "row": {k: seen.get(k) for k in sorted(seen) if k not in ("id",)},
                            "seen_after_tx_ms": now_ms() - tx_time,
                            "seen_after_funding_ms": now_ms() - funding_at,
                            "tx_time_minus_funding_ms": tx_time - funding_at,
                            "formula_ok": _formula_ok(seen),
                            "wallet": wallet,
                            "wallet_eq_cash_balance": str(wallet) == str(seen.get("cashBalance")),
                        }
                    )
                else:
                    await asyncio.sleep(POLL_S)
            if seen is None:
                emit({"event": "settlement_missing", "waited_ms": SETTLEMENT_WAIT_MS})

            parsed = await s.adapter.fetch_transactions(start_ms=started, priority=PRIORITY)
            emit(
                {
                    "event": "parsed",
                    "kinds": sorted({t.kind.value for t in parsed}),
                    "funding_rows": [
                        {"funding": t.funding, "change": t.change, "fee": t.fee, "cash_flow": t.cash_flow}
                        for t in parsed
                        if t.symbol == SYMBOL and t.funding != 0
                    ],
                }
            )
        finally:
            await _close(s, qty)
            emit({"event": "closed"})

        closed_at = now_ms()
        executions = await s.adapter.fetch_executions(start_ms=closed_at - 120_000, symbol=SYMBOL, priority=PRIORITY)
        exit_ids = {f.exec_id: f.ts_ms for f in executions}
        while exit_ids and now_ms() < closed_at + JOURNAL_WAIT_MS:
            logged = {str(row.get("tradeId")) for row in await _journal(s, closed_at - 120_000, "TRADE")}
            found = [exec_id for exec_id in exit_ids if exec_id in logged]
            if len(found) == len(exit_ids):
                emit(
                    {
                        "event": "trade_journal_lag",
                        "lag_ms": [now_ms() - exit_ids[exec_id] for exec_id in found],
                        "poll_s": 2,
                    }
                )
                break
            await asyncio.sleep(2)
        emit({"event": "wallet_after", "wallet": await _wallet(s)})


if __name__ == "__main__":
    with use_clock(SystemClock()):
        asyncio.run(main())
