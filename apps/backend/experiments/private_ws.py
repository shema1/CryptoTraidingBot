"""Експеримент T3.7: приватний WebSocket Bybit (`TODO(verify-bybit)` з T3.5, `app/exchange/bybit_private_ws.py`).

Що фіксує (лише op, topic, ключі полів і назви монет — без ключа, секрету, UID і `conn_id`):
- формат відповіді на auth/підписку і на `{"op": "ping"}` приватного каналу;
- чи несе кадр `wallet` усі монети гаманця, чи лише змінені (порівняння з REST `wallet-balance`);
- порядок кадрів order / execution / position / wallet для одного виконання MARKET-входу і reduceOnly-виходу,
  із затримкою кожного від відповіді `order/create`.

Дія на біржі: мінімальна LONG-позиція `SOL/USDT:USDT` з SL/TP на біржі, закривається reduceOnly у `finally`.
Передумова — позиції за символом немає. Запуск з `apps/backend`:

    PYTHONPATH=. uv run python -m experiments.private_ws testnet   # або demo
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from decimal import Decimal

import aiohttp

from app.core.clock import SystemClock, monotonic_ms, now_ms, use_clock
from app.core.config import Settings
from app.exchange.accounts import credentials_for
from app.exchange.bybit import ExchangeMode
from app.exchange.bybit_private_ws import PRIVATE_WS_URLS, auth_signature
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

SYMBOL = "SOL/USDT:USDT"
TOPICS = ["order.linear", "execution.linear", "position.linear", "wallet"]
SAFE_CONTROL_KEYS = ("op", "success", "ret_msg", "req_id", "args")


class Recorder:
    def __init__(self) -> None:
        self.frames: list[dict[str, object]] = []
        self.mark_ms = monotonic_ms()

    def reset(self) -> None:
        self.frames = []
        self.mark_ms = monotonic_ms()

    def add(self, frame: dict[str, object]) -> None:
        topic = frame.get("topic")
        data = frame.get("data")
        rows = data if isinstance(data, list) else []
        entry: dict[str, object] = {"dt_ms": monotonic_ms() - self.mark_ms, "topic": topic, "rows": len(rows)}
        if topic == "wallet":
            entry["coins"] = [
                sorted(str(c.get("coin")) for c in row.get("coin", []) if isinstance(c, dict))
                for row in rows
                if isinstance(row, dict)
            ]
        elif rows and isinstance(rows[0], dict):
            first = rows[0]
            entry["status"] = first.get("orderStatus") or first.get("execType") or first.get("size")
            entry["stopOrderType"] = first.get("stopOrderType")
        self.frames.append(entry)


async def _reader(ws: aiohttp.ClientWebSocketResponse, recorder: Recorder, controls: list[dict[str, object]]) -> None:
    async for message in ws:
        if message.type is not aiohttp.WSMsgType.TEXT:
            controls.append({"type": str(message.type)})
            return
        frame = json.loads(message.data)
        if not isinstance(frame, dict):
            continue
        if "op" in frame:
            controls.append({k: frame.get(k) for k in SAFE_CONTROL_KEYS if k in frame} | {"keys": sorted(frame)})
        else:
            recorder.add(frame)


async def _place(s: Session, request: PlaceOrderRequest) -> None:
    await s.adapter.place_order(request, priority=PRIORITY)


async def main(mode: ExchangeMode) -> None:
    settings = Settings()
    credentials, _ = credentials_for(settings, mode)
    if credentials is None:
        raise SystemExit("немає ключа")
    async with session(mode) as s:
        if await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
            raise SystemExit(f"передумова: позиції {SYMBOL} немає")
        rules = await instrument(s, SYMBOL)
        reference = await last_close(s, SYMBOL)
        qty = ceil_step(max(rules.min_qty, rules.min_notional * Decimal("1.1") / reference), rules.qty_step)
        recorder = Recorder()
        controls: list[dict[str, object]] = []
        async with aiohttp.ClientSession() as http, http.ws_connect(PRIVATE_WS_URLS[mode], heartbeat=None) as ws:
            reader = asyncio.create_task(_reader(ws, recorder, controls))
            expires = now_ms() + 10_000
            secret = credentials.api_secret.get_secret_value()
            await ws.send_str(
                json.dumps(
                    {
                        "op": "auth",
                        "req_id": "auth",
                        "args": [credentials.api_key.get_secret_value(), expires, auth_signature(secret, expires)],
                    }
                )
            )
            await asyncio.sleep(2)
            await ws.send_str(json.dumps({"op": "subscribe", "req_id": "sub", "args": TOPICS}))
            await asyncio.sleep(2)
            await ws.send_str(json.dumps({"op": "ping", "req_id": "ping1"}))
            await asyncio.sleep(2)
            # `args` у відповіді auth може містити ключ — у вивід лише op/success/ret_msg/req_id.
            emit({"exp": "ws_controls", "controls": [{k: v for k, v in c.items() if k != "args"} for c in controls]})
            emit({"exp": "ws_initial_frames", "frames": recorder.frames})

            wallet = await raw_request(s, "v5/account/wallet-balance", {"accountType": "UNIFIED"})
            result = wallet.get("result")
            accounts = result.get("list") if isinstance(result, dict) else None
            account = accounts[0] if isinstance(accounts, list) and accounts else {}
            rest_coins = sorted(
                str(c.get("coin"))
                for c in (account.get("coin", []) if isinstance(account, dict) else [])
                if isinstance(c, dict)
            )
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
                recorder.reset()
                await _place(s, entry)
                emit({"exp": "ws_entry_ack_ms", "ack_dt_ms": monotonic_ms() - recorder.mark_ms})
                await asyncio.sleep(8)
                emit({"exp": "ws_entry_frames", "frames": recorder.frames, "rest_wallet_coins": rest_coins})
            finally:
                recorder.reset()
                for position in await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
                    if position.side is PositionSide.LONG:
                        await _place(
                            s,
                            PlaceOrderRequest(
                                symbol=SYMBOL,
                                client_order_id=new_client_order_id(EXPERIMENT_HOST_ID),
                                side=Side.SELL,
                                order_type=OrderType.MARKET,
                                qty=position.qty,
                                reduce_only=True,
                            ),
                        )
                await asyncio.sleep(8)
                emit({"exp": "ws_exit_frames", "frames": recorder.frames})
            controls.clear()
            await ws.send_str(json.dumps({"op": "ping", "req_id": "ping2"}))
            await asyncio.sleep(2)
            emit({"exp": "ws_pong", "controls": [{k: v for k, v in c.items() if k != "args"} for c in controls]})
            reader.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reader
        emit({"event": "done", "positions": len(await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY))})


if __name__ == "__main__":
    with use_clock(SystemClock()):
        asyncio.run(main(ExchangeMode(sys.argv[1] if len(sys.argv) > 1 else "testnet")))
