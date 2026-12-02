"""Приватні методи `BybitAdapter` на записаних відповідях (T3.2): параметри, розбір, помилки, ліміти.

Транспорт — `ScriptedPrivateClient` (без мережі й без CCXT; підпис і URL — `test_bybit_private_ccxt.py`).
Тіла відповідей — за документацією Bybit v5 (context7, 2026-11-10).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from decimal import Decimal

import pytest
from structlog.testing import capture_logs

from app.core.clock import FakeClock, monotonic_ms, now_ms
from app.exchange.bybit import (
    EXECUTION_WINDOW_MS,
    PRIVATE_HOSTS,
    BybitAdapter,
    BybitRawResponse,
    ExchangeMode,
    PrivateValue,
)
from app.exchange.bybit_codes import (
    PATH_ACCOUNT_INFO,
    PATH_EXECUTION_LIST,
    PATH_ORDER_HISTORY,
    PATH_ORDER_REALTIME,
    PATH_POSITION_LIST,
    PATH_WALLET_BALANCE,
)
from app.exchange.errors import (
    AdapterConfigError,
    ExchangeAuthError,
    ExchangeOutcomeUnknown,
    ExchangeTimeout,
    ExchangeUnavailable,
    MalformedResponse,
    RateLimited,
    RequestRejected,
)
from app.exchange.rate_limit import BybitHost, EndpointGroup, ProcessRole, RequestPriority
from app.exchange.types import (
    ExchangeOrderStatus,
    ExecType,
    MarginMode,
    OrderType,
    PositionSide,
    Side,
    StopOrderType,
    TimeInForce,
)
from tests.exchange.factories import FAKE_NOW_MS, VALID_CLIENT_ORDER_ID
from tests.exchange.test_bybit_public import (
    _JITTER,
    SERVER,
    ScriptedClient,
    SpyAccountLimiter,
    SpyLimiter,
    _ok,
    _raw,
    _sleep_for,
)

Params = dict[str, PrivateValue]
Handler = Callable[[str, Params], BybitRawResponse]
DAY = 24 * 3_600_000


class ScriptedPrivateClient:
    """Приватний транспорт без мережі: відповідь залежить від шляху й параметрів."""

    def __init__(self, handler: Handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, Params]] = []
        self.private_origin = "https://api-testnet.bybit.com"
        self.closed = False

    async def request(self, path: str, params: Mapping[str, PrivateValue]) -> BybitRawResponse:
        recorded = dict(params)
        self.calls.append((path, recorded))
        return self._handler(path, recorded)

    async def aclose(self) -> None:
        self.closed = True


def _no_public(_path: str, _query: Mapping[str, str]) -> BybitRawResponse:
    raise AssertionError("приватний тест не ходить у публічний API")


@asynccontextmanager
async def _open(
    clock: FakeClock,
    handler: Handler,
    *,
    read_attempts: int = 3,
    on_recv_window_rejected: Callable[[], None] | None = None,
    mode: ExchangeMode = ExchangeMode.TESTNET,
) -> AsyncIterator[tuple[BybitAdapter, SpyAccountLimiter, ScriptedPrivateClient]]:
    private = ScriptedPrivateClient(handler)
    private.private_origin = f"https://{PRIVATE_HOSTS[mode]}"
    limiter = SpyAccountLimiter(clock, host=PRIVATE_HOSTS[mode])
    adapter = BybitAdapter(
        mode=mode,
        limiter=limiter,
        client=ScriptedClient(_no_public),
        private_client=private,
        sleeper=_sleep_for(clock),
        jitter=_JITTER,
        read_attempts=read_attempts,
        on_recv_window_rejected=on_recv_window_rejected,
    )
    try:
        yield adapter, limiter, private
    finally:
        await adapter.aclose()
        await limiter.aclose()


def _err(code: int, message: str = "error") -> dict[str, object]:
    return {"retCode": code, "retMsg": message, "result": {}, "retExtInfo": {}, "time": SERVER}


def _list(rows: list[dict[str, object]], cursor: str = "") -> dict[str, object]:
    return _ok({"category": "linear", "list": rows, "nextPageCursor": cursor})


def _account(margin: str = "ISOLATED_MARGIN", status: int = 5) -> dict[str, object]:
    return _ok({"marginMode": margin, "unifiedMarginStatus": status, "updatedTime": str(FAKE_NOW_MS)})


def _position_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "positionIdx": 0,
        "symbol": "BTCUSDT",
        "side": "Buy",
        "size": "0.010",
        "avgPrice": "60000",
        "markPrice": "60100",
        "liqPrice": "50000",
        "leverage": "5",
        "stopLoss": "58000",
        "takeProfit": "0",
        "unrealisedPnl": "1.5",
        "tradeMode": 0,
        "updatedTime": str(FAKE_NOW_MS),
    }
    row.update(overrides)
    return row


def _order_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "orderId": "ex-1",
        "orderLinkId": VALID_CLIENT_ORDER_ID,
        "symbol": "BTCUSDT",
        "side": "Buy",
        "orderType": "Limit",
        "orderStatus": "New",
        "qty": "0.010",
        "cumExecQty": "0",
        "avgPrice": "",
        "price": "30000",
        "triggerPrice": "",
        "stopOrderType": "",
        "timeInForce": "GTC",
        "reduceOnly": False,
        "rejectReason": "EC_NoError",
        "createdTime": str(FAKE_NOW_MS),
        "updatedTime": str(FAKE_NOW_MS + 1),
    }
    row.update(overrides)
    return row


def _exec_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "execId": "e-1",
        "symbol": "BTCUSDT",
        "orderId": "ex-1",
        "orderLinkId": VALID_CLIENT_ORDER_ID,
        "side": "Buy",
        "execPrice": "60000",
        "execQty": "0.010",
        "execFee": "0.33",
        "feeCurrency": "USDT",
        "isMaker": False,
        "execType": "Trade",
        "execTime": str(FAKE_NOW_MS),
    }
    row.update(overrides)
    return row


def _wallet(coins: list[dict[str, object]]) -> dict[str, object]:
    return _ok({"list": [{"accountType": "UNIFIED", "coin": coins}]})


def _usdt(**overrides: object) -> dict[str, object]:
    coin: dict[str, object] = {
        "coin": "USDT",
        "walletBalance": "1000",
        "equity": "1010",
        "unrealisedPnl": "10",
        "totalPositionIM": "100",
        "totalOrderIM": "50",
        "locked": "5",
        "bonus": "",
    }
    coin.update(overrides)
    return coin


# --- Ключі ---


@pytest.mark.asyncio
async def test_without_keys_private_methods_refuse_before_the_network(fake_clock: FakeClock) -> None:
    limiter = SpyAccountLimiter(fake_clock)
    adapter = BybitAdapter(mode=ExchangeMode.TESTNET, limiter=limiter, client=ScriptedClient(_no_public))
    try:
        assert adapter.private_origin is None
        with pytest.raises(AdapterConfigError, match="ключі"):
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
        assert limiter.groups == []
    finally:
        await adapter.aclose()
        await limiter.aclose()


# --- Баланс ---


@pytest.mark.asyncio
async def test_balance_is_unified_usdt_with_isolated_available_margin(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, lambda _p, _q: _raw(_wallet([_usdt()]))) as (adapter, limiter, private):
        balance = await adapter.fetch_balance(priority=RequestPriority.PROTECTION)
    assert private.calls == [(PATH_WALLET_BALANCE, {"accountType": "UNIFIED", "coin": "USDT"})]
    assert (limiter.groups, limiter.priorities, limiter.retries) == (
        [EndpointGroup.WALLET_BALANCE],
        [RequestPriority.PROTECTION],
        [True],
    )
    assert balance.coin == "USDT"
    assert (balance.wallet_balance, balance.equity, balance.unrealized_pnl) == (
        Decimal(1000),
        Decimal(1010),
        Decimal(10),
    )
    # walletBalance − totalPositionIM − totalOrderIM − locked − bonus (порожнє — нуль).
    assert balance.available_balance == Decimal(845)


@pytest.mark.asyncio
async def test_balance_without_usdt_is_zero_and_without_unified_is_malformed(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, lambda _p, _q: _raw(_wallet([]))) as (adapter, _limiter, _private):
        balance = await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert balance.wallet_balance == balance.available_balance == Decimal(0)
    body = _ok({"list": [{"accountType": "CONTRACT", "coin": []}]})
    async with _open(fake_clock, lambda _p, _q: _raw(body)) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse, match="UNIFIED"):
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)


# --- Позиції ---


def _positions_handler(rows: list[dict[str, object]], *, margin: str = "ISOLATED_MARGIN") -> Handler:
    def handler(path: str, _params: Params) -> BybitRawResponse:
        if path == PATH_ACCOUNT_INFO:
            return _raw(_account(margin))
        assert path == PATH_POSITION_LIST
        return _raw(_list(rows))

    return handler


@pytest.mark.asyncio
async def test_positions_parse_skip_zero_size_and_take_margin_mode_from_the_account(fake_clock: FakeClock) -> None:
    rows = [
        _position_row(symbol="ETHUSDT", side="Sell", size="0.5", avgPrice="3000", markPrice="2990", liqPrice=""),
        _position_row(),
        _position_row(symbol="SOLUSDT", side="", size="0", avgPrice="0", markPrice="150"),
    ]
    async with _open(fake_clock, _positions_handler(rows)) as (adapter, limiter, private):
        positions = await adapter.fetch_positions(priority=RequestPriority.PROTECTION)
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO, PATH_POSITION_LIST]
    assert private.calls[1][1] == {"category": "linear", "limit": "200", "settleCoin": "USDT"}
    assert limiter.groups == [EndpointGroup.ACCOUNT_INFO, EndpointGroup.POSITION_LIST]
    assert [position.symbol for position in positions] == ["BTC/USDT:USDT", "ETH/USDT:USDT"]
    btc, eth = positions
    assert (btc.side, btc.qty, btc.entry_price, btc.leverage) == (
        PositionSide.LONG,
        Decimal("0.010"),
        Decimal(60000),
        Decimal(5),
    )
    assert (btc.stop_loss, btc.take_profit, btc.liq_price) == (Decimal(58000), None, Decimal(50000))
    assert (eth.side, eth.liq_price) == (PositionSide.SHORT, None)
    assert {position.margin_mode for position in positions} == {MarginMode.ISOLATED}


@pytest.mark.asyncio
async def test_positions_by_symbol_query_each_symbol_and_report_cross_margin(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _positions_handler([_position_row()], margin="REGULAR_MARGIN")) as (
        adapter,
        _limiter,
        private,
    ):
        positions = await adapter.fetch_positions(priority=RequestPriority.RECONCILE, symbols=["BTC/USDT:USDT"])
    assert private.calls[1] == (PATH_POSITION_LIST, {"category": "linear", "limit": "200", "symbol": "BTCUSDT"})
    assert positions[0].margin_mode is MarginMode.CROSS


@pytest.mark.asyncio
async def test_hedge_mode_position_is_a_config_error_not_a_skip(fake_clock: FakeClock) -> None:
    rows = [_position_row(positionIdx=1), _position_row(positionIdx=2, side="Sell")]
    async with _open(fake_clock, _positions_handler(rows)) as (adapter, _limiter, _private):
        with pytest.raises(AdapterConfigError, match="hedge"):
            await adapter.fetch_positions(priority=RequestPriority.PROTECTION)


@pytest.mark.asyncio
async def test_position_cursor_is_followed_to_the_end(fake_clock: FakeClock) -> None:
    seen: list[PrivateValue | None] = []

    def handler(path: str, params: Params) -> BybitRawResponse:
        if path == PATH_ACCOUNT_INFO:
            return _raw(_account())
        seen.append(params.get("cursor"))
        if "cursor" not in params:
            return _raw(_list([_position_row()], cursor="page%3D2"))
        return _raw(_list([_position_row(symbol="ETHUSDT", avgPrice="3000", markPrice="3000")]))

    async with _open(fake_clock, handler) as (adapter, _limiter, _private):
        positions = await adapter.fetch_positions(priority=RequestPriority.RECONCILE)
    # Курсор біржі (percent-encoded) адаптер тримає декодованим; закодує його клієнт — рівно один раз.
    assert seen == [None, "page=2"]
    assert len(positions) == 2


# --- Ордери ---


@pytest.mark.asyncio
async def test_open_orders_query_realtime_open_only_and_parse_every_field(fake_clock: FakeClock) -> None:
    rows = [
        _order_row(orderId="ex-2", createdTime=str(FAKE_NOW_MS + 5)),
        _order_row(
            orderId="ex-3",
            orderLinkId="",
            orderType="Market",
            side="Sell",
            price="59000",
            reduceOnly=True,
            stopOrderType="StopLoss",
            triggerPrice="58000",
            orderStatus="Untriggered",
            qty="0",
            timeInForce="IOC",
        ),
    ]
    async with _open(fake_clock, lambda _p, _q: _raw(_list(rows))) as (adapter, limiter, private):
        orders = await adapter.fetch_open_orders(priority=RequestPriority.RECONCILE)
    assert private.calls == [
        (PATH_ORDER_REALTIME, {"category": "linear", "openOnly": "0", "limit": "50", "settleCoin": "USDT"})
    ]
    assert limiter.groups == [EndpointGroup.ORDER_REALTIME]
    assert [order.exchange_order_id for order in orders] == ["ex-3", "ex-2"]
    stop, limit = orders
    assert (limit.order_type, limit.price, limit.status, limit.time_in_force) == (
        OrderType.LIMIT,
        Decimal(30000),
        ExchangeOrderStatus.NEW,
        TimeInForce.GTC,
    )
    assert (limit.client_order_id, limit.reject_reason, limit.avg_fill_price) == (VALID_CLIENT_ORDER_ID, None, None)
    # Службову ціну ринкового ордера домен не бере; умовний SL — з тригером і нульовою кількістю.
    assert (stop.side, stop.price, stop.client_order_id, stop.reduce_only) == (Side.SELL, None, None, True)
    assert (stop.stop_order_type, stop.trigger_price, stop.status) == (
        StopOrderType.STOP_LOSS,
        Decimal(58000),
        ExchangeOrderStatus.UNTRIGGERED,
    )


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("New", ExchangeOrderStatus.NEW),
        ("Created", ExchangeOrderStatus.NEW),
        ("PartiallyFilled", ExchangeOrderStatus.PARTIALLY_FILLED),
        ("Untriggered", ExchangeOrderStatus.UNTRIGGERED),
        ("Triggered", ExchangeOrderStatus.TRIGGERED),
        ("Filled", ExchangeOrderStatus.FILLED),
        ("Cancelled", ExchangeOrderStatus.CANCELED),
        ("PartiallyFilledCanceled", ExchangeOrderStatus.CANCELED),
        ("Rejected", ExchangeOrderStatus.REJECTED),
        ("Deactivated", ExchangeOrderStatus.DEACTIVATED),
        ("SomethingNew", ExchangeOrderStatus.UNKNOWN),
    ],
)
def test_order_status_mapping(raw: str, expected: ExchangeOrderStatus) -> None:
    from app.exchange.bybit_codes import order_status

    assert order_status(raw) is expected


def _by_link(realtime: list[dict[str, object]], history: list[dict[str, object]]) -> Handler:
    def handler(path: str, params: Params) -> BybitRawResponse:
        assert params == {"category": "linear", "symbol": "BTCUSDT", "orderLinkId": VALID_CLIENT_ORDER_ID}
        return _raw(_list(realtime if path == PATH_ORDER_REALTIME else history))

    return handler


@pytest.mark.asyncio
async def test_order_by_client_id_found_in_realtime_does_not_ask_history(fake_clock: FakeClock) -> None:
    row = _order_row(orderStatus="Cancelled", cumExecQty="0.004", avgPrice="30000.5")
    async with _open(fake_clock, _by_link([row], [])) as (adapter, limiter, private):
        order = await adapter.fetch_order_by_client_id(
            priority=RequestPriority.RECONCILE, symbol="BTC/USDT:USDT", client_order_id=VALID_CLIENT_ORDER_ID
        )
    assert [path for path, _ in private.calls] == [PATH_ORDER_REALTIME]
    assert limiter.groups == [EndpointGroup.ORDER_REALTIME]
    assert order is not None
    # Частковий fill і скасування залишку в деривативах — `Cancelled` з виконаною кількістю (рішення 0027).
    assert (order.status, order.filled_qty, order.avg_fill_price) == (
        ExchangeOrderStatus.CANCELED,
        Decimal("0.004"),
        Decimal("30000.5"),
    )


@pytest.mark.asyncio
async def test_order_by_client_id_falls_back_to_history_and_none_only_after_both(fake_clock: FakeClock) -> None:
    async with _open(
        fake_clock, _by_link([], [_order_row(orderStatus="Filled", cumExecQty="0.010", avgPrice="1")])
    ) as (
        adapter,
        limiter,
        _private,
    ):
        found = await adapter.fetch_order_by_client_id(
            priority=RequestPriority.RECONCILE, symbol="BTC/USDT:USDT", client_order_id=VALID_CLIENT_ORDER_ID
        )
    assert found is not None
    assert found.status is ExchangeOrderStatus.FILLED
    assert limiter.groups == [EndpointGroup.ORDER_REALTIME, EndpointGroup.ORDER_HISTORY]
    async with _open(fake_clock, _by_link([], [])) as (adapter, _limiter, private):
        missing = await adapter.fetch_order_by_client_id(
            priority=RequestPriority.RECONCILE, symbol="BTC/USDT:USDT", client_order_id=VALID_CLIENT_ORDER_ID
        )
    assert missing is None
    assert [path for path, _ in private.calls] == [PATH_ORDER_REALTIME, PATH_ORDER_HISTORY]


@pytest.mark.asyncio
async def test_two_orders_with_one_link_id_are_malformed_not_a_guess(fake_clock: FakeClock) -> None:
    rows = [_order_row(), _order_row(orderId="ex-other")]
    async with _open(fake_clock, _by_link(rows, [])) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse, match="orderLinkId"):
            await adapter.fetch_order_by_client_id(
                priority=RequestPriority.RECONCILE, symbol="BTC/USDT:USDT", client_order_id=VALID_CLIENT_ORDER_ID
            )


@pytest.mark.asyncio
async def test_filled_order_without_average_price_is_malformed(fake_clock: FakeClock) -> None:
    row = _order_row(orderStatus="Filled", cumExecQty="0.010", avgPrice="")
    async with _open(fake_clock, _by_link([row], [])) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_order_by_client_id(
                priority=RequestPriority.RECONCILE, symbol="BTC/USDT:USDT", client_order_id=VALID_CLIENT_ORDER_ID
            )


# --- Виконання ---


@pytest.mark.asyncio
async def test_executions_split_into_seven_day_windows_skip_funding_and_sort(fake_clock: FakeClock) -> None:
    start = FAKE_NOW_MS - 10 * DAY
    windows: list[tuple[PrivateValue, PrivateValue]] = []

    def handler(path: str, params: Params) -> BybitRawResponse:
        assert path == PATH_EXECUTION_LIST
        windows.append((params["startTime"], params["endTime"]))
        if params["startTime"] == str(start):
            return _raw(
                _list(
                    [
                        _exec_row(execId="e-2", execTime=str(start + 2)),
                        _exec_row(execId="f-1", execType="Funding", execTime=str(start + 3)),
                        _exec_row(execId="e-1", execTime=str(start + 1), execFee="-0.01", isMaker=True),
                    ]
                )
            )
        # Той самий fill у сусідньому вікні — не дубль, а один запис.
        return _raw(_list([_exec_row(execId="e-1", execTime=str(start + 1), execFee="-0.01", isMaker=True)]))

    async with _open(fake_clock, handler) as (adapter, limiter, _private):
        fills = await adapter.fetch_executions(
            priority=RequestPriority.RECONCILE, start_ms=start, end_ms=FAKE_NOW_MS, symbol="BTC/USDT:USDT"
        )
    assert windows == [
        (str(start), str(start + EXECUTION_WINDOW_MS - 1)),
        (str(start + EXECUTION_WINDOW_MS), str(FAKE_NOW_MS - 1)),
    ]
    assert limiter.groups == [EndpointGroup.EXECUTION_LIST] * 2
    assert [fill.exec_id for fill in fills] == ["e-1", "e-2"]
    assert (fills[0].fee, fills[0].is_maker, fills[0].exec_type) == (Decimal("-0.01"), True, ExecType.TRADE)


@pytest.mark.asyncio
async def test_unknown_exec_type_and_conflicting_duplicate_are_malformed(fake_clock: FakeClock) -> None:
    start = FAKE_NOW_MS - DAY
    unknown = _list([_exec_row(execType="BlockTrade")])
    async with _open(fake_clock, lambda _p, _q: _raw(unknown)) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse, match="execType"):
            await adapter.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=start, end_ms=FAKE_NOW_MS)
    conflict = _list([_exec_row(execTime=str(start + 1)), _exec_row(execTime=str(start + 1), execQty="0.020")])
    async with _open(fake_clock, lambda _p, _q: _raw(conflict)) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse, match="execId"):
            await adapter.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=start, end_ms=FAKE_NOW_MS)
    async with _open(fake_clock, lambda _p, _q: _raw(conflict)) as (adapter, _limiter, private):
        with pytest.raises(ValueError, match="end_ms"):
            await adapter.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=start, end_ms=start)
        assert private.calls == []


@pytest.mark.asyncio
async def test_open_ended_executions_reach_the_exchange_now_even_if_the_local_clock_lags(fake_clock: FakeClock) -> None:
    """Локальний годинник може відставати від біржі (до 1 с, ТЗ §4.3): fill «у біржовому зараз» не губиться."""
    start = FAKE_NOW_MS - DAY
    seen: list[Params] = []

    def handler(_path: str, params: Params) -> BybitRawResponse:
        seen.append(params)
        return _raw(_list([_exec_row(execTime=str(FAKE_NOW_MS + 900))]))

    async with _open(fake_clock, handler) as (adapter, _limiter, _private):
        fills = await adapter.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=start)
    assert [fill.ts_ms for fill in fills] == [FAKE_NOW_MS + 900]
    assert seen == [{"category": "linear", "startTime": str(start), "limit": "100", "settleCoin": "USDT"}]


# --- Помилки й повтори ---


@pytest.mark.asyncio
async def test_parameter_error_on_read_is_rejected_and_not_retried(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, lambda _p, _q: _raw(_err(10001, "params error"))) as (adapter, _limiter, private):
        with pytest.raises(RequestRejected) as raised:
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert raised.value.code == "10001"
    assert len(private.calls) == 1


@pytest.mark.asyncio
async def test_server_error_code_is_retried_on_read_then_raised(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, lambda _p, _q: _raw(_err(10016, "service restarting")), read_attempts=3) as (
        adapter,
        _limiter,
        private,
    ):
        with pytest.raises(ExchangeUnavailable):
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert len(private.calls) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "status", "error"),
    [
        (_err(10003, "invalid api key"), 200, ExchangeAuthError),
        (_err(10005, "permission denied"), 200, ExchangeAuthError),
        (_err(10017, "route not found"), 200, AdapterConfigError),
        (_err(99999, "never heard of it"), 200, ExchangeOutcomeUnknown),
        ({"retMsg": "no code"}, 200, MalformedResponse),
        ("Unauthorized", 401, ExchangeAuthError),
        ("Not Found", 404, AdapterConfigError),
        ("Teapot", 418, ExchangeOutcomeUnknown),
    ],
)
async def test_read_errors_map_without_retry(
    fake_clock: FakeClock, body: object, status: int, error: type[Exception]
) -> None:
    async with _open(fake_clock, lambda _p, _q: _raw(body, status=status)) as (adapter, _limiter, private):
        with pytest.raises(error):
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert len(private.calls) == 1


@pytest.mark.asyncio
async def test_recv_window_rejection_asks_for_a_clock_recheck(fake_clock: FakeClock) -> None:
    rechecks: list[str] = []
    async with _open(
        fake_clock,
        lambda _p, _q: _raw(_err(10002, "invalid request, recv_window")),
        on_recv_window_rejected=lambda: rechecks.append("x"),
    ) as (adapter, _limiter, _private):
        with pytest.raises(ExchangeOutcomeUnknown, match="10002"):
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert rechecks == ["x"]

    def broken() -> None:
        raise RuntimeError("guard down")

    async with _open(fake_clock, lambda _p, _q: _raw(_err(10002)), on_recv_window_rejected=broken) as (
        adapter,
        _limiter,
        _private,
    ):
        with capture_logs() as logs, pytest.raises(ExchangeOutcomeUnknown):
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert any(entry["event"] == "bybit_recv_window_callback_failed" for entry in logs)


@pytest.mark.asyncio
async def test_rate_limit_headers_tighten_the_private_group(fake_clock: FakeClock) -> None:
    headers = {
        "X-Bapi-Limit-Status": "7",
        "X-Bapi-Limit": "50",
        "X-Bapi-Limit-Reset-Timestamp": str(FAKE_NOW_MS + 1000),
    }
    async with _open(fake_clock, lambda _p, _q: _raw(_wallet([_usdt()]), headers=headers)) as (adapter, limiter, _p):
        await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert [group for group, _snapshot in limiter.observed] == [EndpointGroup.WALLET_BALANCE]


# --- Стартова перевірка акаунта ---


def _verify_handler(*, margin: str = "ISOLATED_MARGIN", status: int = 5, index: int = 0) -> Handler:
    def handler(path: str, _params: Params) -> BybitRawResponse:
        if path == PATH_ACCOUNT_INFO:
            return _raw(_account(margin, status))
        return _raw(_list([_position_row(positionIdx=index, size="0", side="", avgPrice="0")]))

    return handler


@pytest.mark.asyncio
async def test_account_config_passes_for_uta2_isolated_one_way(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _verify_handler()) as (adapter, limiter, private):
        await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO, PATH_POSITION_LIST]
    assert set(limiter.priorities) == {RequestPriority.RECONCILE}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"status": 1}, "Unified"),
        ({"status": 3}, "Unified"),
        ({"margin": "REGULAR_MARGIN"}, "ISOLATED"),
        ({"margin": "PORTFOLIO_MARGIN"}, "ISOLATED"),
        ({"index": 1}, "hedge"),
    ],
)
async def test_account_config_refuses_everything_else(
    fake_clock: FakeClock, kwargs: dict[str, object], match: str
) -> None:
    async with _open(fake_clock, _verify_handler(**kwargs)) as (adapter, _limiter, _private):  # type: ignore[arg-type]
        with pytest.raises(AdapterConfigError, match=match):
            await adapter.verify_account_config(["BTC/USDT:USDT"])


# --- Demo: UTA 2.0 за поведінкою (рішення 0033) ---

# Відповідь Bybit Demo 2026-11-19 (T3.7) на `wallet-balance?accountType=CONTRACT` при `unifiedMarginStatus` 3; Testnet
# (UTA 2.0, статус 5) відповідає так само. UTA 1.0 за документацією v5 (`acct-mode`) підтримує `CONTRACT`.
_DEMO_CONTRACT_REFUSAL: dict[str, object] = {
    "retCode": 10001,
    "retMsg": "accountType only support UNIFIED.",
    "result": [],
    "retExtInfo": {},
    "time": SERVER,
}
_CONTRACT_PROBE: tuple[str, Params] = (PATH_WALLET_BALANCE, {"accountType": "CONTRACT"})


def _demo_handler(
    *, status: int = 3, contract: dict[str, object] | None = None, margin: str = "ISOLATED_MARGIN"
) -> Handler:
    def handler(path: str, params: Params) -> BybitRawResponse:
        if path == PATH_ACCOUNT_INFO:
            return _raw(_account(margin, status))
        if path == PATH_WALLET_BALANCE:
            assert params == {"accountType": "CONTRACT"}
            return _raw(_DEMO_CONTRACT_REFUSAL if contract is None else contract)
        return _raw(_list([_position_row(size="0", side="", avgPrice="0")]))

    return handler


@pytest.mark.asyncio
async def test_demo_status_3_passes_when_the_account_behaves_as_uta2(fake_clock: FakeClock) -> None:
    with capture_logs() as logs:
        async with _open(fake_clock, _demo_handler(), mode=ExchangeMode.DEMO) as (adapter, limiter, private):
            await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert private.calls[0][0] == PATH_ACCOUNT_INFO
    assert private.calls[1] == _CONTRACT_PROBE
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO, PATH_WALLET_BALANCE, PATH_POSITION_LIST]
    assert set(limiter.priorities) == {RequestPriority.RECONCILE}
    assert limiter.groups == [EndpointGroup.ACCOUNT_INFO, EndpointGroup.WALLET_BALANCE, EndpointGroup.POSITION_LIST]
    accepted = [entry for entry in logs if entry["event"] == "bybit_demo_uta_status_by_behaviour"]
    assert len(accepted) == 1
    assert accepted[0]["unified_status"] == 3
    assert accepted[0]["log_level"] == "warning"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("contract", "detail"),
    [
        # Справжній UTA 1.0: окремий інверсний рахунок існує, запит успішний.
        (_ok({"list": [{"accountType": "CONTRACT", "coin": []}]}), "UTA 1.0"),
        (_ok({"list": []}), "UTA 1.0"),
        # Інша помилка параметрів — не ознака UTA 2.0; у винятку — що саме відповіла біржа.
        (_err(10001, "Missing some parameters that must be filled in"), "10001: Missing some parameters"),
        (_err(10001, "accountType only support unified."), "10001: accountType only support unified."),
        (
            _err(10001, "accountType only support UNIFIED, CONTRACT"),
            "10001: accountType only support UNIFIED, CONTRACT",
        ),
        (_err(10001, ""), "10001"),
    ],
    ids=["contract-account-exists", "empty-success", "other-10001", "lowercase-text", "suffix", "empty-text"],
)
async def test_demo_status_3_is_refused_unless_contract_is_refused_as_uta2(
    fake_clock: FakeClock, contract: dict[str, object], detail: str
) -> None:
    handler = _demo_handler(contract=contract)
    async with _open(fake_clock, handler, mode=ExchangeMode.DEMO) as (adapter, _limiter, private):
        with pytest.raises(AdapterConfigError, match=r"Unified Trading Account 2\.0") as caught:
            await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert detail in str(caught.value)
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO, PATH_WALLET_BALANCE]


def _probe_raises(exc: Exception) -> Handler:
    def handler(path: str, params: Params) -> BybitRawResponse:
        if path == PATH_WALLET_BALANCE:
            raise exc
        return _demo_handler()(path, params)

    return handler


def _probe_answers(response: BybitRawResponse) -> Handler:
    def handler(path: str, params: Params) -> BybitRawResponse:
        if path == PATH_WALLET_BALANCE:
            return response
        return _demo_handler()(path, params)

    return handler


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("handler", "error"),
    [
        (_demo_handler(contract=_err(10016, "Internal System Error.")), ExchangeUnavailable),
        (_demo_handler(contract=_err(10005, "Permission denied")), ExchangeAuthError),
        (_demo_handler(contract=_err(99999, "unknown")), ExchangeOutcomeUnknown),
        (_demo_handler(contract=_err(10017, "route not found")), AdapterConfigError),
        (_probe_raises(ExchangeTimeout("timeout")), ExchangeTimeout),
        (_probe_answers(_raw(_DEMO_CONTRACT_REFUSAL, status=503)), ExchangeUnavailable),
        (_probe_answers(_raw(_DEMO_CONTRACT_REFUSAL, status=401)), ExchangeAuthError),
        (_probe_answers(_raw(["not", "an", "object"])), MalformedResponse),
        (_probe_answers(_raw({"retMsg": "accountType only support UNIFIED.", "result": []})), MalformedResponse),
    ],
    ids=[
        "10016",
        "auth-10005",
        "unknown-code",
        "route-10017",
        "timeout",
        "http-503",
        "http-401",
        "not-object",
        "no-retcode",
    ],
)
async def test_demo_probe_failure_fails_the_check_closed(
    fake_clock: FakeClock, handler: Handler, error: type[Exception]
) -> None:
    with capture_logs() as logs:
        async with _open(fake_clock, handler, mode=ExchangeMode.DEMO, read_attempts=1) as (adapter, _limiter, private):
            with pytest.raises(error):
                await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert PATH_POSITION_LIST not in [path for path, _ in private.calls]
    assert not [entry for entry in logs if entry["event"] == "bybit_demo_uta_status_by_behaviour"]


@pytest.mark.asyncio
async def test_demo_probe_is_retried_after_a_server_error_like_any_read(fake_clock: FakeClock) -> None:
    answers = [_raw(_err(10016, "Internal System Error.")), _raw(_DEMO_CONTRACT_REFUSAL)]

    def handler(path: str, params: Params) -> BybitRawResponse:
        if path == PATH_WALLET_BALANCE:
            return answers.pop(0)
        return _demo_handler()(path, params)

    async with _open(fake_clock, handler, mode=ExchangeMode.DEMO, read_attempts=3) as (adapter, _limiter, private):
        await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert [path for path, _ in private.calls] == [
        PATH_ACCOUNT_INFO,
        PATH_WALLET_BALANCE,
        PATH_WALLET_BALANCE,
        PATH_POSITION_LIST,
    ]


@pytest.mark.asyncio
async def test_demo_probe_that_keeps_failing_fails_the_check(fake_clock: FakeClock) -> None:
    handler = _demo_handler(contract=_err(10016, "Internal System Error."))
    async with _open(fake_clock, handler, mode=ExchangeMode.DEMO, read_attempts=3) as (adapter, _limiter, private):
        with pytest.raises(ExchangeUnavailable):
            await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO] + [PATH_WALLET_BALANCE] * 3


@pytest.mark.asyncio
async def test_demo_behaviour_check_does_not_relax_margin_mode(fake_clock: FakeClock) -> None:
    handler = _demo_handler(margin="REGULAR_MARGIN")
    async with _open(fake_clock, handler, mode=ExchangeMode.DEMO) as (adapter, _limiter, _private):
        with pytest.raises(AdapterConfigError, match="ISOLATED"):
            await adapter.verify_account_config(["BTC/USDT:USDT"])


@pytest.mark.asyncio
async def test_demo_behaviour_check_does_not_relax_one_way(fake_clock: FakeClock) -> None:
    def handler(path: str, params: Params) -> BybitRawResponse:
        if path == PATH_POSITION_LIST:
            return _raw(_list([_position_row(positionIdx=1, size="0", side="", avgPrice="0")]))
        return _demo_handler()(path, params)

    async with _open(fake_clock, handler, mode=ExchangeMode.DEMO) as (adapter, _limiter, _private):
        with pytest.raises(AdapterConfigError, match="hedge"):
            await adapter.verify_account_config(["BTC/USDT:USDT"])


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [1, 4, 0, 2, 7])
async def test_demo_other_statuses_are_refused_without_probe(fake_clock: FakeClock, status: int) -> None:
    async with _open(fake_clock, _demo_handler(status=status), mode=ExchangeMode.DEMO) as (adapter, _limiter, private):
        with pytest.raises(AdapterConfigError, match="Unified"):
            await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO]


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [ExchangeMode.TESTNET, ExchangeMode.LIVE])
async def test_status_3_outside_demo_is_refused_without_probe(fake_clock: FakeClock, mode: ExchangeMode) -> None:
    async with _open(fake_clock, _demo_handler(), mode=mode) as (adapter, _limiter, private):
        with pytest.raises(AdapterConfigError, match="Unified"):
            await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [5, 6])
async def test_demo_uta2_status_needs_no_probe(fake_clock: FakeClock, status: int) -> None:
    async with _open(fake_clock, _demo_handler(status=status), mode=ExchangeMode.DEMO) as (adapter, _limiter, private):
        await adapter.verify_account_config(["BTC/USDT:USDT"])
    assert [path for path, _ in private.calls] == [PATH_ACCOUNT_INFO, PATH_POSITION_LIST]


@pytest.mark.asyncio
async def test_unknown_margin_mode_is_malformed_not_guessed(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _verify_handler(margin="SOMETHING")) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse, match="marginMode"):
            await adapter.verify_account_config(["BTC/USDT:USDT"])


# --- Зв'язування режиму, ключа й транспорту ---


@pytest.mark.parametrize(
    ("mode", "origin"),
    [
        (ExchangeMode.DEMO, "https://api.bybit.com"),
        (ExchangeMode.LIVE, "https://api-demo.bybit.com"),
        (ExchangeMode.TESTNET, "https://api-testnet.example"),
    ],
)
def test_private_client_of_another_mode_is_refused(fake_clock: FakeClock, mode: ExchangeMode, origin: str) -> None:
    private = ScriptedPrivateClient(lambda _p, _q: _raw(_ok({})))
    private.private_origin = origin
    with pytest.raises(AdapterConfigError, match="приватний URL"):
        BybitAdapter(
            mode=mode,
            limiter=SpyAccountLimiter(fake_clock, host=PRIVATE_HOSTS[mode]),
            client=ScriptedClient(_no_public),
            private_client=private,
        )


def test_private_client_does_not_combine_with_credentials_or_recv_window(fake_clock: FakeClock) -> None:
    from pydantic import SecretStr

    from app.exchange.bybit_private import BybitCredentials

    credentials = BybitCredentials(api_key=SecretStr("TESTKEYtestkey0123"), api_secret=SecretStr("TESTSECRET0123"))
    for extra in ({"credentials": credentials}, {"recv_window_ms": 5_000}):
        with pytest.raises(AdapterConfigError):
            BybitAdapter(
                mode=ExchangeMode.TESTNET,
                limiter=SpyAccountLimiter(fake_clock),
                client=ScriptedClient(_no_public),
                private_client=ScriptedPrivateClient(lambda _p, _q: _raw(_ok({}))),
                **extra,  # type: ignore[arg-type]
            )
    with pytest.raises(AdapterConfigError, match="recv_window_ms"):
        BybitAdapter(
            mode=ExchangeMode.TESTNET,
            limiter=SpyAccountLimiter(fake_clock),
            client=ScriptedClient(_no_public),
            recv_window_ms=5_000,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message",
    [
        "error sign! origin_string[1700000000000TESTKEYtestkey01235000category=linear]",
        "Error sign, please check your signature generation algorithm. origin_string[TESTKEYtestkey0123",
    ],
)
async def test_signature_echo_with_the_key_never_reaches_the_exception(fake_clock: FakeClock, message: str) -> None:
    async with _open(fake_clock, lambda _p, _q: _raw(_err(10004, message))) as (adapter, _limiter, _private):
        with pytest.raises(ExchangeAuthError) as caught:
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert "TESTKEY" not in str(caught.value)
    assert "TESTKEY" not in repr(caught.value)
    # Той самий рядок підпису в будь-якому іншому коді теж вирізається.
    async with _open(fake_clock, lambda _p, _q: _raw(_err(10001, message))) as (adapter, _limiter, _private):
        with pytest.raises(RequestRejected) as rejected:
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    assert "TESTKEY" not in str(rejected.value)
    assert "origin_string[***]" in rejected.value.reason


# Відповідь `/v5/account/info` з Bybit Testnet (2026-11-11): без `time` і `retExtInfo`, на відміну від інших ендпоінтів.
_TESTNET_ACCOUNT_INFO: dict[str, object] = {
    "retCode": 0,
    "retMsg": "OK",
    "result": {
        "marginMode": "REGULAR_MARGIN",
        "updatedTime": "1784445644000",
        "unifiedMarginStatus": 5,
        "dcpStatus": "OFF",
        "timeWindow": 0,
        "smpGroup": 0,
        "isMasterTrader": False,
        "spotHedgingStatus": "OFF",
    },
}


@pytest.mark.asyncio
async def test_private_answer_without_envelope_time_is_accepted(fake_clock: FakeClock) -> None:
    def handler(path: str, _params: Params) -> BybitRawResponse:
        if path == PATH_ACCOUNT_INFO:
            return _raw(_TESTNET_ACCOUNT_INFO)
        return _raw(_list([_position_row(size="0", side="", stopLoss="", takeProfit="")]))

    async with _open(fake_clock, handler) as (adapter, _limiter, _private):
        with pytest.raises(AdapterConfigError, match="ISOLATED_MARGIN"):
            await adapter.verify_account_config(["BTC/USDT:USDT"])


@pytest.mark.asyncio
async def test_envelope_time_that_is_not_milliseconds_is_malformed(fake_clock: FakeClock) -> None:
    body = {**_account(), "time": "1794430984459"}
    async with _open(fake_clock, lambda _p, _q: _raw(body)) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse, match="time"):
            await adapter.verify_account_config(["BTC/USDT:USDT"])


# --- Черга лімітера акаунта (T3.8) ---


@pytest.mark.asyncio
async def test_private_adapter_requires_the_queue_of_its_account(fake_clock: FakeClock) -> None:
    # Лімітер процесу замість черги акаунта поставив би приватні запити різних акаунтів в одну паузу:
    # 429 одного UID зупинив би SL іншого (ТЗ §8.1). Відмова — до мережі.
    from pydantic import SecretStr

    from app.exchange.bybit_private import BybitCredentials

    process = SpyLimiter(fake_clock, role=ProcessRole.TRADING)
    private = ScriptedPrivateClient(lambda _p, _q: _raw(_ok({})))
    private.private_origin = f"https://{PRIVATE_HOSTS[ExchangeMode.TESTNET]}"
    credentials = BybitCredentials(api_key=SecretStr("TESTKEYtestkey0123"), api_secret=SecretStr("TESTSECRET0123"))
    try:
        for extra in ({"private_client": private}, {"credentials": credentials}):
            with pytest.raises(AdapterConfigError, match="for_account"):
                BybitAdapter(
                    mode=ExchangeMode.TESTNET,
                    limiter=process,
                    client=ScriptedClient(_no_public),
                    **extra,  # type: ignore[arg-type]
                )
        assert private.calls == []
        # Без ключів (лише публічні дані) лімітер процесу — достатньо.
        public_only = BybitAdapter(mode=ExchangeMode.TESTNET, limiter=process, client=ScriptedClient(_no_public))
        await public_only.aclose()
    finally:
        await process.aclose()


@pytest.mark.asyncio
async def test_private_requests_go_to_the_queue_of_the_adapter_account(fake_clock: FakeClock) -> None:
    calls: list[str] = []

    def handler(path: str, _params: Mapping[str, PrivateValue]) -> BybitRawResponse:
        calls.append(path)
        return _raw({"retCode": 10006, "retMsg": "Too many visits", "result": {}, "time": SERVER})

    async with _open(fake_clock, handler) as (adapter, limiter, _private):
        with pytest.raises(RateLimited):
            await adapter.fetch_positions(priority=RequestPriority.PROTECTION)
        # Відповідь 10006 прийшла на приватний запит (перший — режим акаунта перед позиціями).
        assert calls[:1] == [PATH_ACCOUNT_INFO]
        assert limiter.groups[:1] == [EndpointGroup.ACCOUNT_INFO]
        # Пауза — лише черги цього акаунта: інший акаунт того самого процесу шле SL одразу.
        other = limiter.core.for_account(uuid.UUID("00000000-0000-4000-8000-0000000000b2"), host=BybitHost.TESTNET)
        before = monotonic_ms()
        await other.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert monotonic_ms() == before
        assert limiter.account_id != other.account_id
        # Захист свого акаунта паузу 10006 не чекає (T4.8): годинник не зрушується.
        await limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert monotonic_ms() == before
        # Звірка цього акаунта паузу чекає (сон лімітера зрушує `FakeClock`).
        await limiter.acquire(priority=RequestPriority.RECONCILE, group=EndpointGroup.ORDER_REALTIME)
        assert monotonic_ms() > before


@pytest.mark.asyncio
async def test_public_rate_limit_of_an_account_adapter_does_not_pause_its_private_requests(
    fake_clock: FakeClock,
) -> None:
    def limited_public(_path: str, _query: Mapping[str, str]) -> BybitRawResponse:
        return _raw({"retCode": 10006, "retMsg": "Too many visits", "result": {}, "time": SERVER})

    limiter = SpyAccountLimiter(fake_clock)
    private = ScriptedPrivateClient(lambda _p, _q: _raw(_ok({})))
    private.private_origin = f"https://{PRIVATE_HOSTS[ExchangeMode.TESTNET]}"
    adapter = BybitAdapter(
        mode=ExchangeMode.TESTNET,
        limiter=limiter,
        client=ScriptedClient(limited_public),
        private_client=private,
        sleeper=_sleep_for(fake_clock),
        jitter=_JITTER,
    )
    try:
        with pytest.raises(RateLimited):
            await adapter.fetch_time()
        assert limiter.groups[:1] == [EndpointGroup.MARKET]
        before = monotonic_ms()
        await limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert monotonic_ms() == before
        await limiter.acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)
        assert monotonic_ms() > before
    finally:
        await adapter.aclose()
        await limiter.aclose()


# --- Область IP за хостом Bybit (T3.11) ---


def test_adapter_refuses_a_queue_of_another_host(fake_clock: FakeClock) -> None:
    # Черга чужого хоста: бан Testnet зупинив би SL Live, а бан mainnet не зупинив би Live. Відмова — до мережі.
    private = ScriptedPrivateClient(lambda _p, _q: _raw(_ok({})))
    private.private_origin = f"https://{PRIVATE_HOSTS[ExchangeMode.LIVE]}"
    with pytest.raises(AdapterConfigError, match="хості api-testnet"):
        BybitAdapter(
            mode=ExchangeMode.LIVE,
            limiter=SpyAccountLimiter(fake_clock, host=BybitHost.TESTNET),
            client=ScriptedClient(_no_public),
            private_client=private,
        )
    # Demo-акаунт — свій приватний хост `api-demo`, не mainnet, хоча публічні дані Demo — з mainnet.
    with pytest.raises(AdapterConfigError, match=r"хості api\.bybit\.com"):
        BybitAdapter(
            mode=ExchangeMode.DEMO,
            limiter=SpyAccountLimiter(fake_clock, host=BybitHost.MAINNET),
            client=ScriptedClient(_no_public),
        )
    for mode, host in ((ExchangeMode.LIVE, BybitHost.TESTNET), (ExchangeMode.TESTNET, BybitHost.MAINNET)):
        with pytest.raises(AdapterConfigError, match="публічна черга"):
            BybitAdapter(mode=mode, limiter=SpyLimiter(fake_clock, host=host), client=ScriptedClient(_no_public))
    assert private.calls == []


@pytest.mark.asyncio
async def test_public_data_of_a_demo_account_go_to_the_mainnet_queue(fake_clock: FakeClock) -> None:
    def limited_public(_path: str, _query: Mapping[str, str]) -> BybitRawResponse:
        return _raw({"retCode": 10006, "retMsg": "Too many visits", "result": {}, "time": SERVER})

    limiter = SpyAccountLimiter(fake_clock, host=BybitHost.DEMO)
    private = ScriptedPrivateClient(lambda _p, _q: _raw(_ok({})))
    private.private_origin = f"https://{PRIVATE_HOSTS[ExchangeMode.DEMO]}"
    adapter = BybitAdapter(
        mode=ExchangeMode.DEMO,
        limiter=limiter,
        client=ScriptedClient(limited_public),
        private_client=private,
        sleeper=_sleep_for(fake_clock),
        jitter=_JITTER,
    )
    try:
        with pytest.raises(RateLimited):
            await adapter.fetch_time()
        before = monotonic_ms()
        # Публічний 429 / 10006 mainnet не зупиняє ні SL Demo, ні публічні дані Testnet.
        await limiter.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        await limiter.core.for_public(BybitHost.TESTNET).acquire(
            priority=RequestPriority.DATA, group=EndpointGroup.MARKET
        )
        assert monotonic_ms() == before
        # Стоїть публічна черга mainnet — та сама, що в Live і воркера.
        await limiter.core.for_public(BybitHost.MAINNET).acquire(
            priority=RequestPriority.DATA, group=EndpointGroup.MARKET
        )
        assert monotonic_ms() > before
    finally:
        await adapter.aclose()
        await limiter.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "body", "ip_ban"),
    [
        (200, {"retCode": 10018, "retMsg": "Exceeded the IP Rate Limit", "result": {}, "time": SERVER}, False),
        (403, "403, access too frequent", True),
    ],
    ids=["ret_code_10018", "http_403_ban"],
)
async def test_ip_event_of_a_private_answer_pauses_only_its_host(
    fake_clock: FakeClock, status: int, body: object, ip_ban: bool
) -> None:
    # Сценарій рев'ю T3.8: Testnet-акаунт отримав IP-подію — SL Live-акаунта того самого процесу не чекає.
    def handler(_path: str, _params: Mapping[str, PrivateValue]) -> BybitRawResponse:
        return _raw(body, status=status)

    async with _open(fake_clock, handler) as (adapter, limiter, _private):
        with pytest.raises(RateLimited) as caught:
            await adapter.fetch_positions(priority=RequestPriority.PROTECTION)
        assert (caught.value.ip_ban, caught.value.ip_limit) == (ip_ban, not ip_ban)
        live = limiter.core.for_account(uuid.UUID("00000000-0000-4000-8000-0000000000c3"), host=BybitHost.MAINNET)
        before = monotonic_ms()
        await live.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        await limiter.core.for_public(BybitHost.MAINNET).acquire(
            priority=RequestPriority.DATA, group=EndpointGroup.MARKET
        )
        assert monotonic_ms() == before
        # Інший акаунт того самого хоста й публічні дані Testnet стоять разом з ним.
        testnet_other = limiter.core.for_account(
            uuid.UUID("00000000-0000-4000-8000-0000000000c4"), host=BybitHost.TESTNET
        )
        await testnet_other.acquire(priority=RequestPriority.PROTECTION, group=EndpointGroup.TRADING_STOP)
        assert monotonic_ms() > before


@pytest.mark.asyncio
async def test_ip_event_pause_ignores_the_uid_reset_header(fake_clock: FakeClock) -> None:
    # `X-Bapi-Limit-Reset-Timestamp` — reset UID-ліміту ендпоінта в часі біржі, а не IP: для 10018 / бану (пауза всіх
    # черг хоста) він не підлога паузи. `Retry-After` — так (рев'ю T3.11).
    far = now_ms() + 600_000
    headers = {"X-Bapi-Limit": "50", "X-Bapi-Limit-Status": "0", "X-Bapi-Limit-Reset-Timestamp": str(far)}
    body = {"retCode": 10018, "retMsg": "Exceeded the IP Rate Limit", "result": {}, "time": SERVER}
    async with _open(fake_clock, lambda _p, _q: _raw(body, headers=headers)) as (adapter, _limiter, _private):
        with pytest.raises(RateLimited) as caught:
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
        assert caught.value.ip_limit is True
        assert caught.value.retry_after_ms is None
    with_retry = {**headers, "Retry-After": "3"}
    async with _open(fake_clock, lambda _p, _q: _raw(body, headers=with_retry)) as (adapter, _limiter, _private):
        with pytest.raises(RateLimited) as caught:
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
        assert caught.value.retry_after_ms == 3_000
    # UID-ліміт (10006) і далі бере reset заголовка.
    limited = {"retCode": 10006, "retMsg": "Too many visits", "result": {}, "time": SERVER}
    async with _open(fake_clock, lambda _p, _q: _raw(limited, headers=headers)) as (adapter, _limiter, _private):
        with pytest.raises(RateLimited) as caught:
            await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
        assert caught.value.ip_limit is False
        assert caught.value.retry_after_ms is not None
        assert caught.value.retry_after_ms > 500_000


@pytest.mark.asyncio
async def test_execution_carries_the_stop_order_type_of_a_position_stop(fake_clock: FakeClock) -> None:
    """`stopOrderType` виконання (T5.3 3/3): спрацювання SL/TP позиції відрізняється від інших ордерів без
    `orderLinkId`, бо slippage SL рахується від SL, TP — від TP, а ручне закриття — не рахується зовсім."""
    start = FAKE_NOW_MS - DAY
    rows = _list(
        [
            _exec_row(execId="e-sl", execTime=str(start + 1), orderLinkId="", stopOrderType="StopLoss"),
            _exec_row(execId="e-tp", execTime=str(start + 2), orderLinkId="", stopOrderType="TakeProfit"),
            _exec_row(execId="e-un", execTime=str(start + 3), stopOrderType="UNKNOWN"),
            _exec_row(execId="e-no", execTime=str(start + 4)),
        ]
    )
    async with _open(fake_clock, lambda _p, _q: _raw(rows)) as (adapter, _limiter, _private):
        fills = await adapter.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=start, end_ms=FAKE_NOW_MS)
    assert [(fill.exec_id, fill.stop_order_type) for fill in fills] == [
        ("e-sl", StopOrderType.STOP_LOSS),
        ("e-tp", StopOrderType.TAKE_PROFIT),
        ("e-un", None),
        ("e-no", None),
    ]
