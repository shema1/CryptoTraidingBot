"""Експерименти T3.7 над семантикою ордерів Bybit Testnet (ТЗ §19; `TODO(verify-bybit)` з T1.1, T3.1–T3.3).

Кожен експеримент друкує рядок JSON з фактичною відповіддю біржі (`retCode`, `retMsg`, статуси, поля), висновки —
у `docs/bybit-assumptions.md`. Експерименти незалежні: падіння одного не зупиняє інші.

Дія на біржі (лише Testnet, `BTC/USDT:USDT`): далекі LIMIT-ордери (×0,5 ціни, не виконуються) і мінімальні
MARKET-позиції з SL/TP на біржі. Передумова — позиції BTC немає; наприкінці (і при збої) скасовуються всі активні
ордери з `orderLinkId` експериментів (`tbex…`) і закривається LONG reduceOnly. Запуск з `apps/backend`:

    PYTHONPATH=. uv run python -m experiments.order_semantics [назва_експерименту ...]
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
import uuid
from collections.abc import Awaitable, Callable
from decimal import Decimal

from app.core.clock import SystemClock, now_ms, use_clock
from app.exchange.bybit import ExchangeMode
from app.exchange.errors import ExchangeError
from app.exchange.types import (
    Instrument,
    OrderType,
    PlaceOrderRequest,
    PositionSide,
    Side,
    new_client_order_id,
)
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

SYMBOL = "BTC/USDT:USDT"
EX_SYMBOL = "BTCUSDT"
PREFIX = f"tb{EXPERIMENT_HOST_ID}"


def _cid() -> str:
    return new_client_order_id(EXPERIMENT_HOST_ID)


def _code(body: dict[str, object]) -> dict[str, object]:
    return {"retCode": body.get("retCode"), "retMsg": body.get("retMsg")}


class Lab:
    def __init__(self, s: Session, rules: Instrument, reference: Decimal) -> None:
        self.s = s
        self.rules = rules
        self.reference = reference
        self.min_qty = ceil_step(max(rules.min_qty, rules.min_notional * Decimal("1.1") / reference), rules.qty_step)
        self.far_price = floor_step(reference * Decimal("0.5"), rules.tick_size)

    # --- сирі виклики ---
    async def place(
        self,
        link_id: str,
        *,
        side: str = "Buy",
        order_type: str = "Limit",
        qty: Decimal | None = None,
        price: Decimal | None = None,
        tif: str | None = None,
        reduce_only: bool = False,
        extra: dict[str, str] | None = None,
    ) -> dict[str, object]:
        params: dict[str, str | bool | int] = {
            "category": "linear",
            "symbol": EX_SYMBOL,
            "side": side,
            "orderType": order_type,
            "qty": str(qty if qty is not None else self.min_qty),
            "orderLinkId": link_id,
            "positionIdx": 0,
        }
        if order_type == "Limit":
            params["price"] = str(price if price is not None else self.far_price)
            params["timeInForce"] = tif or "GTC"
        if reduce_only:
            params["reduceOnly"] = True
        if extra:
            params.update(extra)
        return await raw_request(self.s, "v5/order/create", params)

    async def cancel(self, link_id: str) -> dict[str, object]:
        return await raw_request(
            self.s, "v5/order/cancel", {"category": "linear", "symbol": EX_SYMBOL, "orderLinkId": link_id}
        )

    async def realtime(self, **query: str) -> list[dict[str, object]]:
        params: dict[str, str | bool | int] = {"category": "linear", **query}
        body = await raw_request(self.s, "v5/order/realtime", params)
        result = body.get("result")
        rows = result.get("list") if isinstance(result, dict) else None
        return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []

    async def history(self, **query: str) -> list[dict[str, object]]:
        params: dict[str, str | bool | int] = {"category": "linear", **query}
        body = await raw_request(self.s, "v5/order/history", params)
        result = body.get("result")
        rows = result.get("list") if isinstance(result, dict) else None
        return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []

    async def raw_position(self) -> dict[str, object]:
        body = await raw_request(self.s, "v5/position/list", {"category": "linear", "symbol": EX_SYMBOL})
        result = body.get("result")
        rows = result.get("list") if isinstance(result, dict) else None
        return rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else {}

    async def open_long(self, *, sl: Decimal | None = None, tp: Decimal | None = None) -> str:
        if await self.s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
            raise RuntimeError("передумова: позиції BTC немає")
        cid = _cid()
        await self.s.adapter.place_order(
            PlaceOrderRequest(
                symbol=SYMBOL,
                client_order_id=cid,
                side=Side.BUY,
                order_type=OrderType.MARKET,
                qty=self.min_qty,
                reduce_only=False,
                stop_loss=sl if sl is not None else floor_step(self.reference * Decimal("0.8"), self.rules.tick_size),
                take_profit=tp if tp is not None else ceil_step(self.reference * Decimal("1.2"), self.rules.tick_size),
            ),
            priority=PRIORITY,
        )
        return cid

    async def close_long(self) -> None:
        for position in await self.s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
            if position.side is PositionSide.LONG:
                await self.s.adapter.place_order(
                    PlaceOrderRequest(
                        symbol=SYMBOL,
                        client_order_id=_cid(),
                        side=Side.SELL,
                        order_type=OrderType.MARKET,
                        qty=position.qty,
                        reduce_only=True,
                    ),
                    priority=PRIORITY,
                )

    async def cleanup(self) -> None:
        with contextlib.suppress(ExchangeError):
            for row in await self.realtime(symbol=EX_SYMBOL):
                link = row.get("orderLinkId")
                if isinstance(link, str) and link.startswith(PREFIX) and row.get("stopOrderType") in ("", None):
                    await self.cancel(link)
        with contextlib.suppress(ExchangeError):
            await self.close_long()


def _pick(row: dict[str, object], *keys: str) -> dict[str, object]:
    return {k: row.get(k) for k in keys}


ORDER_KEYS = (
    "orderStatus",
    "orderType",
    "stopOrderType",
    "createType",
    "cancelType",
    "rejectReason",
    "qty",
    "cumExecQty",
    "leavesQty",
    "price",
    "triggerPrice",
    "triggerBy",
    "tpslMode",
    "reduceOnly",
    "closeOnTrigger",
    "orderLinkId",
    "timeInForce",
)


# --- експерименти ---
async def duplicate_link_id(lab: Lab) -> None:
    """Повторний `orderLinkId`: активний, після скасування, після виконання; довжина 36 і 37."""
    active = _cid()
    first = await lab.place(active)
    again = await lab.place(active)
    await lab.cancel(active)
    after_cancel = await lab.place(active)
    await lab.cancel(active)
    emit(
        {
            "exp": "duplicate_link_id",
            "len": len(active),
            "first": _code(first),
            "duplicate_active": _code(again),
            "reuse_after_cancel": _code(after_cancel),
        }
    )
    filled = await lab.open_long()
    reuse_filled = await lab.place(filled)
    await lab.cancel(filled)
    await lab.close_long()
    emit({"exp": "duplicate_link_id_after_fill", "reuse_after_fill": _code(reuse_filled)})
    long_id = PREFIX + uuid.uuid4().hex + "x"  # 37 символів
    too_long = await lab.place(long_id)
    if too_long.get("retCode") == 0:
        await lab.cancel(long_id)
    emit({"exp": "link_id_37", "len": len(long_id), "result": _code(too_long)})


async def reduce_only_semantics(lab: Lab) -> None:
    """reduceOnly без позиції (MARKET і LIMIT) і reduceOnly більший за позицію."""
    no_pos_market = _cid()
    r1 = await lab.place(no_pos_market, side="Sell", order_type="Market", reduce_only=True)
    no_pos_limit = _cid()
    price = ceil_step(lab.reference * Decimal("1.5"), lab.rules.tick_size)
    r2 = await lab.place(no_pos_limit, side="Sell", price=price, reduce_only=True)
    rows2 = await lab.realtime(orderLinkId=no_pos_limit)
    if r2.get("retCode") == 0:
        await lab.cancel(no_pos_limit)
    emit(
        {
            "exp": "reduce_only_no_position",
            "market": _code(r1),
            "market_order": [_pick(r, *ORDER_KEYS) for r in await lab.realtime(orderLinkId=no_pos_market)],
            "limit": _code(r2),
            "limit_order": [_pick(r, *ORDER_KEYS) for r in rows2],
        }
    )
    await lab.open_long()
    bigger = _cid()
    r3 = await lab.place(bigger, side="Sell", order_type="Market", qty=lab.min_qty * 2, reduce_only=True)
    await asyncio.sleep(1)
    rows3 = await lab.realtime(orderLinkId=bigger)
    positions = await lab.s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY)
    emit(
        {
            "exp": "reduce_only_bigger_than_position",
            "position_qty": lab.min_qty,
            "order_qty": lab.min_qty * 2,
            "result": _code(r3),
            "order": [_pick(r, *ORDER_KEYS) for r in rows3],
            "positions_after": [(p.side.value, p.qty) for p in positions],
        }
    )
    await lab.close_long()


async def ioc_and_statuses(lab: Lab) -> None:
    """IOC, що не виконується (далека ціна): статус; PostOnly, що перетнув би книгу."""
    ioc = _cid()
    r1 = await lab.place(ioc, tif="IOC")
    post = _cid()
    cross = ceil_step(lab.reference * Decimal("1.05"), lab.rules.tick_size)
    r2 = await lab.place(post, price=cross, tif="PostOnly")
    await asyncio.sleep(1)
    emit(
        {
            "exp": "ioc_postonly_statuses",
            "ioc": _code(r1),
            "ioc_order": [_pick(r, *ORDER_KEYS) for r in await lab.realtime(orderLinkId=ioc)],
            "postonly": _code(r2),
            "postonly_order": [_pick(r, *ORDER_KEYS) for r in await lab.realtime(orderLinkId=post)],
        }
    )


async def tpsl_full_orders(lab: Lab) -> None:
    """TP/SL `Full` після входу: чи є умовними ордерами, з фільтром і без; `qty`, `createType`, `orderLinkId`;
    повтор trading-stop тим самим SL (код); що стає з ними після закриття позиції (`Deactivated`?)."""
    await lab.open_long()
    without_filter = await lab.realtime(symbol=EX_SYMBOL)
    with_stop = await lab.realtime(symbol=EX_SYMBOL, orderFilter="StopOrder")
    position = await lab.raw_position()
    emit(
        {
            "exp": "tpsl_full_conditional",
            "without_filter": [_pick(r, *ORDER_KEYS) for r in without_filter],
            "with_stoporder_filter": [_pick(r, *ORDER_KEYS) for r in with_stop],
            "position": _pick(position, "stopLoss", "takeProfit", "tpslMode", "leverage", "liqPrice", "avgPrice"),
        }
    )
    stop_loss = str(position.get("stopLoss"))
    ts_params: dict[str, str | bool | int] = {
        "category": "linear",
        "symbol": EX_SYMBOL,
        "positionIdx": 0,
        "tpslMode": "Full",
        "stopLoss": stop_loss,
    }
    same = await raw_request(lab.s, "v5/position/trading-stop", ts_params)
    emit({"exp": "trading_stop_same_value", "result": _code(same)})
    ids = [str(r.get("orderId")) for r in without_filter + with_stop if r.get("stopOrderType") not in ("", None)]
    await lab.close_long()
    await asyncio.sleep(2)
    after: list[dict[str, object]] = []
    for order_id in sorted(set(ids)):
        after += [_pick(r, "orderId", *ORDER_KEYS) for r in await lab.realtime(orderId=order_id)]
        after += [{"src": "history", **_pick(r, *ORDER_KEYS)} for r in await lab.history(orderId=order_id)]
    emit({"exp": "tpsl_after_close", "orders": after})
    no_position = await raw_request(lab.s, "v5/position/trading-stop", ts_params)
    emit({"exp": "trading_stop_no_position", "result": _code(no_position)})


async def stop_trigger_slippage(lab: Lab) -> None:
    """SL, що спрацьовує: статуси умовного ордера (`Triggered`?), тип виконання, slippage від тригера."""
    await lab.open_long()
    started = now_ms()
    position = await lab.raw_position()
    mark = Decimal(str(position.get("markPrice")))
    sl = floor_step(mark * Decimal("0.9995"), lab.rules.tick_size)
    body = await raw_request(
        lab.s,
        "v5/position/trading-stop",
        {
            "category": "linear",
            "symbol": EX_SYMBOL,
            "positionIdx": 0,
            "tpslMode": "Full",
            "stopLoss": str(sl),
            "slTriggerBy": "MarkPrice",
        },
    )
    emit({"exp": "stop_trigger_set", "sl": sl, "mark": mark, "result": _code(body)})
    seen: list[dict[str, object]] = []
    deadline = now_ms() + 15 * 60_000
    while now_ms() < deadline:
        rows = await lab.realtime(symbol=EX_SYMBOL, orderFilter="StopOrder")
        for row in rows:
            snapshot = _pick(row, *ORDER_KEYS)
            if snapshot not in seen:
                seen.append(snapshot)
        if not await lab.s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
            break
        await asyncio.sleep(1)
    triggered = not await lab.s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY)
    fills = await lab.s.adapter.fetch_executions(start_ms=started, symbol=SYMBOL, priority=PRIORITY)
    exits = [f for f in fills if f.side is Side.SELL]
    history = await lab.history(symbol=EX_SYMBOL, orderFilter="StopOrder", limit="5")
    emit(
        {
            "exp": "stop_trigger_result",
            "triggered": triggered,
            "seen_states": seen,
            "history": [_pick(r, *ORDER_KEYS, "avgPrice") for r in history],
            "exit_fills": [
                {"price": f.price, "qty": f.qty, "maker": f.is_maker, "type": f.exec_type.value, "fee": f.fee}
                for f in exits
            ],
            "slippage_vs_trigger": [str((sl - f.price) / sl) for f in exits],
        }
    )
    if not triggered:
        await lab.close_long()


async def recv_window(lab: Lab) -> None:
    """`10002`: запит із timestamp, старішим за recvWindow — чи створено ордер (де Bybit перевіряє вікно)."""
    exchange = lab.s.raw._exchange
    stale = _cid()
    exchange.options["timeDifference"] = 30_000  # підпис на 30 с у минулому (recvWindow — з конфігу)
    try:
        body = await lab.place(stale)
    finally:
        exchange.options["timeDifference"] = 0
    await asyncio.sleep(2)
    rows = await lab.realtime(orderLinkId=stale)
    if rows:
        await lab.cancel(stale)
    future = _cid()
    exchange.options["timeDifference"] = -30_000
    try:
        body_future = await lab.place(future)
    finally:
        exchange.options["timeDifference"] = 0
    rows_future = await lab.realtime(orderLinkId=future)
    if rows_future:
        await lab.cancel(future)
    emit(
        {
            "exp": "recv_window",
            "stale": _code(body),
            "stale_order_exists": bool(rows),
            "future": _code(body_future),
            "future_order_exists": bool(rows_future),
        }
    )


async def realtime_visibility(lab: Lab) -> None:
    """Затримка появи ордера в `order/realtime` за `orderLinkId` після відповіді `order/create`."""
    delays: list[int] = []
    for _ in range(5):
        cid = _cid()
        await lab.place(cid)
        acked = now_ms()
        for _attempt in range(200):  # до ~10 с
            if await lab.realtime(orderLinkId=cid):
                break
            await asyncio.sleep(0.05)
        delays.append(now_ms() - acked)
        await lab.cancel(cid)
    emit({"exp": "realtime_visibility_ms", "delays": delays})


async def margin_and_leverage(lab: Lab) -> None:
    """`set-margin-mode` тим самим режимом (код); крок плеча (`1.23`, `1.234`, `1.235`)."""
    same = await raw_request(lab.s, "v5/account/set-margin-mode", {"setMarginMode": "ISOLATED_MARGIN"})
    results: dict[str, object] = {}
    for value in ("1.23", "1.234", "1.235", "10"):
        body = await raw_request(
            lab.s,
            "v5/position/set-leverage",
            {"category": "linear", "symbol": EX_SYMBOL, "buyLeverage": value, "sellLeverage": value},
        )
        position = await lab.raw_position()
        results[value] = {**_code(body), "leverage_after": position.get("leverage")}
    emit({"exp": "margin_mode_and_leverage_step", "set_margin_mode_same": _code(same), "leverage": results})


async def executions_and_fees(lab: Lab) -> None:
    """Комісія taker, `feeCurrency`, включність `endTime` у `execution/list`, ціна ліквідації біржі."""
    started = now_ms()
    await lab.open_long()
    position = await lab.raw_position()
    await lab.close_long()
    await asyncio.sleep(1)
    body = await raw_request(
        lab.s, "v5/execution/list", {"category": "linear", "symbol": EX_SYMBOL, "startTime": str(started)}
    )
    result = body.get("result")
    rows = result.get("list") if isinstance(result, dict) else None
    execs = [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []
    sample = [
        _pick(
            r,
            "execType",
            "execFee",
            "feeRate",
            "feeCurrency",
            "execPrice",
            "execQty",
            "execValue",
            "isMaker",
            "execTime",
            "orderLinkId",
        )
        for r in execs
    ]
    inclusive: dict[str, object] = {}
    if execs:
        exec_time = str(execs[-1].get("execTime"))
        exact = await raw_request(
            lab.s,
            "v5/execution/list",
            {"category": "linear", "symbol": EX_SYMBOL, "startTime": exec_time, "endTime": exec_time},
        )
        exact_result = exact.get("result")
        exact_rows = exact_result.get("list") if isinstance(exact_result, dict) else None
        inclusive = {"exec_time": exec_time, "rows_with_start_eq_end_eq_exec_time": len(exact_rows or [])}
    emit(
        {
            "exp": "executions_fees",
            "rows": sample,
            "end_time_inclusive": inclusive,
            "position": _pick(position, "avgPrice", "leverage", "liqPrice", "positionIM", "positionMM", "size"),
        }
    )


async def wallet_fields(lab: Lab) -> None:
    """Поля `wallet-balance` UNIFIED для формули доступної маржі."""
    body = await raw_request(lab.s, "v5/account/wallet-balance", {"accountType": "UNIFIED"})
    result = body.get("result")
    accounts = result.get("list") if isinstance(result, dict) else None
    account = accounts[0] if isinstance(accounts, list) and accounts and isinstance(accounts[0], dict) else {}
    coins = account.get("coin")
    usdt = [c for c in coins if isinstance(c, dict) and c.get("coin") == "USDT"] if isinstance(coins, list) else []
    balance = await lab.s.adapter.fetch_balance(priority=PRIORITY)
    emit(
        {
            "exp": "wallet_fields",
            "account": _pick(
                account,
                "totalEquity",
                "totalWalletBalance",
                "totalAvailableBalance",
                "totalInitialMargin",
                "totalMaintenanceMargin",
                "accountType",
            ),
            "usdt": [
                _pick(
                    c,
                    "walletBalance",
                    "equity",
                    "locked",
                    "bonus",
                    "totalPositionIM",
                    "totalOrderIM",
                    "availableToWithdraw",
                    "unrealisedPnl",
                    "cumRealisedPnl",
                )
                for c in usdt
            ],
            "coins_count": len(coins) if isinstance(coins, list) else None,
            "adapter_balance": balance.model_dump(),
        }
    )


async def reduce_only_min_notional(lab: Lab) -> None:
    """Чи діє `minNotional` на reduceOnly: позиція DOGE з номіналом > мін., вихід reduceOnly з номіналом < мін."""
    symbol, ex_symbol = "DOGE/USDT:USDT", "DOGEUSDT"
    if await lab.s.adapter.fetch_positions(symbols=[symbol], priority=PRIORITY):
        raise RuntimeError("передумова: позиції DOGE немає")
    rules = await instrument(lab.s, symbol)
    price = await last_close(lab.s, symbol)
    qty = ceil_step(rules.min_notional * Decimal("3") / price, rules.qty_step)
    small = max(rules.min_qty, rules.qty_step)
    await lab.s.adapter.place_order(
        PlaceOrderRequest(
            symbol=symbol,
            client_order_id=_cid(),
            side=Side.BUY,
            order_type=OrderType.MARKET,
            qty=qty,
            reduce_only=False,
            stop_loss=floor_step(price * Decimal("0.8"), rules.tick_size),
        ),
        priority=PRIORITY,
    )
    try:
        params: dict[str, str | bool | int] = {
            "category": "linear",
            "symbol": ex_symbol,
            "side": "Sell",
            "orderType": "Market",
            "qty": str(small),
            "orderLinkId": _cid(),
            "positionIdx": 0,
            "reduceOnly": True,
        }
        body = await raw_request(lab.s, "v5/order/create", params)
        emit(
            {
                "exp": "reduce_only_min_notional",
                "min_notional": rules.min_notional,
                "min_qty": rules.min_qty,
                "exit_qty": small,
                "exit_notional": small * price,
                "result": _code(body),
            }
        )
    finally:
        for position in await lab.s.adapter.fetch_positions(symbols=[symbol], priority=PRIORITY):
            if position.side is PositionSide.LONG:
                await lab.s.adapter.place_order(
                    PlaceOrderRequest(
                        symbol=symbol,
                        client_order_id=_cid(),
                        side=Side.SELL,
                        order_type=OrderType.MARKET,
                        qty=position.qty,
                        reduce_only=True,
                    ),
                    priority=PRIORITY,
                )


EXPERIMENTS: tuple[Callable[[Lab], Awaitable[None]], ...] = (
    wallet_fields,
    realtime_visibility,
    duplicate_link_id,
    reduce_only_semantics,
    ioc_and_statuses,
    tpsl_full_orders,
    margin_and_leverage,
    executions_and_fees,
    recv_window,
    stop_trigger_slippage,
    reduce_only_min_notional,
)


async def main() -> None:
    async with session(ExchangeMode.TESTNET) as s:
        if await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY):
            raise SystemExit("передумова: позиції BTC на Testnet немає")
        lab = Lab(s, await instrument(s, SYMBOL), await last_close(s, SYMBOL))
        emit({"event": "start", "min_qty": lab.min_qty, "far_price": lab.far_price, "reference": lab.reference})
        try:
            only = set(sys.argv[1:])
            for experiment in EXPERIMENTS:
                if only and experiment.__name__ not in only:
                    continue
                try:
                    await experiment(lab)
                except Exception as exc:  # noqa: BLE001 — експеримент фіксує збій і йде далі
                    emit({"exp": experiment.__name__, "error": type(exc).__name__, "detail": str(exc)[:300]})
                finally:
                    await lab.cleanup()
        finally:
            await lab.cleanup()
            emit(
                {
                    "event": "done",
                    "positions": len(await s.adapter.fetch_positions(symbols=[SYMBOL], priority=PRIORITY)),
                }
            )


if __name__ == "__main__":
    with use_clock(SystemClock()):
        asyncio.run(main())
