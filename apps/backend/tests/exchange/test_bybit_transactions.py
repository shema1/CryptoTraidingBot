"""Журнал транзакцій Bybit (`/v5/account/transaction-log`, T3.4) на записаних відповідях: запит, вікна, мапінг типів,
знаки, дедуплікація, відмова на невідомому.

Тіла — за документацією Bybit v5 (context7, 2026-11-17): поля `id`, `type`, `category`, `cashFlow`, `funding`, `fee`,
`change`, `tradeId`, `transactionTime`; приклад документації має той самий `id` у записів `SETTLEMENT` і `TRADE`.
"""

from __future__ import annotations

from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.core.clock import FakeClock
from app.exchange.bybit import EXECUTION_WINDOW_MS, TRANSACTION_PAGE, BybitRawResponse
from app.exchange.bybit_codes import PATH_TRANSACTION_LOG, transaction_kind
from app.exchange.errors import ExchangeUnavailable, MalformedResponse
from app.exchange.rate_limit import EndpointGroup, RequestPriority
from app.exchange.types import AccountTransaction, TransactionKind
from tests.exchange.factories import FAKE_NOW_MS
from tests.exchange.test_bybit_private import DAY, Params, _open
from tests.exchange.test_bybit_public import _ok, _raw

START = FAKE_NOW_MS - DAY


def _page(rows: list[dict[str, object]], cursor: str = "") -> BybitRawResponse:
    # Відповідь журналу — без `category` на рівні `result` (документація v5).
    return _raw(_ok({"list": rows, "nextPageCursor": cursor}))


def _tx(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id": "592324_BTCUSDT_1",
        "symbol": "BTCUSDT",
        "category": "linear",
        "side": "Buy",
        "transactionTime": str(START + 1),
        "type": "TRADE",
        "transSubType": "",
        "qty": "0.010",
        "size": "0.010",
        "currency": "USDT",
        "tradePrice": "60000",
        "funding": "",
        "fee": "0.33",
        "cashFlow": "0",
        "change": "-0.33",
        "cashBalance": "9999.67",
        "feeRate": "0.00055",
        "bonusChange": "",
        "tradeId": "e-1",
        "orderId": "ex-1",
        "orderLinkId": "",
        "extraFees": "",
    }
    row.update(overrides)
    return row


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("TRADE", TransactionKind.TRADE),
        ("LIQUIDATION", TransactionKind.TRADE),
        ("ADL", TransactionKind.TRADE),
        ("SETTLEMENT", TransactionKind.FUNDING),
        ("TRANSFER_IN", TransactionKind.TRANSFER),
        ("TRANSFER_OUT", TransactionKind.TRANSFER),
        ("BONUS", TransactionKind.TRANSFER),
        ("BONUS_RECOLLECT", TransactionKind.TRANSFER),
        ("BONUS_TRANSFER_IN", TransactionKind.TRANSFER),
        ("BONUS_TRANSFER_OUT", TransactionKind.TRANSFER),
        ("AIRDROP", TransactionKind.TRANSFER),
        ("FEE_REFUND", TransactionKind.FEE_REFUND),
    ],
)
def test_transaction_kind_table(raw: str, expected: TransactionKind) -> None:
    """Таблиця мапінгу літералом: зміна мапінгу — свідома зміна тесту."""
    assert transaction_kind(raw) is expected


@pytest.mark.parametrize("raw", ["DELIVERY", "INTEREST", "CURRENCY_BUY", "BORROW", "trade", ""])
def test_unknown_transaction_type_is_malformed(raw: str) -> None:
    with pytest.raises(MalformedResponse, match="журналу транзакцій"):
        transaction_kind(raw)


@pytest.mark.asyncio
async def test_request_params_windows_and_parsed_signs(fake_clock: FakeClock) -> None:
    seen: list[tuple[str, Params]] = []

    def handler(path: str, params: Params) -> BybitRawResponse:
        seen.append((path, params))
        if params["startTime"] != str(START):
            return _page([])
        return _page(
            [
                _tx(),
                _tx(
                    id="592324_BTCUSDT_1",  # той самий `id`, інший тип — окремий запис (приклад документації)
                    type="SETTLEMENT",
                    transactionTime=str(START + 2),
                    funding="-0.12",
                    fee="0",
                    change="-0.12",
                    tradeId="s-1",
                ),
                _tx(
                    id="t-1",
                    type="TRANSFER_IN",
                    category="",
                    symbol="",
                    transactionTime=str(START + 3),
                    fee="",
                    cashFlow="100",
                    change="100",
                    tradeId="",
                ),
                _tx(
                    id="e-2",
                    transactionTime=str(START + 4),
                    fee="-0.01",
                    cashFlow="12.5",
                    change="12.51",
                    tradeId="e-2",
                ),
            ]
        )

    async with _open(fake_clock, handler) as (adapter, limiter, _private):
        found = await adapter.fetch_transactions(
            priority=RequestPriority.RECONCILE, start_ms=START, end_ms=START + EXECUTION_WINDOW_MS + 10
        )
    assert seen == [
        (
            PATH_TRANSACTION_LOG,
            {
                "accountType": "UNIFIED",
                "currency": "USDT",
                "startTime": str(START),
                "limit": str(TRANSACTION_PAGE),
                "endTime": str(START + EXECUTION_WINDOW_MS - 1),
            },
        ),
        (
            PATH_TRANSACTION_LOG,
            {
                "accountType": "UNIFIED",
                "currency": "USDT",
                "startTime": str(START + EXECUTION_WINDOW_MS),
                "limit": str(TRANSACTION_PAGE),
                "endTime": str(START + EXECUTION_WINDOW_MS + 9),
            },
        ),
    ]
    assert "category" not in seen[0][1]  # інакше перекази (не `linear`) випали б з обліку
    assert limiter.groups == [EndpointGroup.TRANSACTION_LOG] * 2
    assert [(t.kind, t.exchange_type, t.symbol) for t in found] == [
        (TransactionKind.TRADE, "TRADE", "BTC/USDT:USDT"),
        (TransactionKind.FUNDING, "SETTLEMENT", "BTC/USDT:USDT"),
        (TransactionKind.TRANSFER, "TRANSFER_IN", None),
        (TransactionKind.TRADE, "TRADE", "BTC/USDT:USDT"),
    ]
    trade, funding, transfer, closing = found
    assert trade.transaction_id == "TRADE:592324_BTCUSDT_1:e-1"
    assert trade.cash_balance == Decimal("9999.67")  # гаманець після запису — для перевірки «журнал наздогнав баланс»
    assert (trade.fee, trade.cash_flow, trade.funding, trade.change, trade.exec_id) == (
        Decimal("0.33"),
        Decimal(0),
        Decimal(0),
        Decimal("-0.33"),
        "e-1",
    )
    assert funding.transaction_id == "SETTLEMENT:592324_BTCUSDT_1:s-1"
    assert (funding.funding, funding.exec_id) == (Decimal("-0.12"), None)
    assert (transfer.cash_flow, transfer.change, transfer.fee, transfer.exec_id) == (
        Decimal(100),
        Decimal(100),
        Decimal(0),
        None,
    )
    assert (closing.fee, closing.cash_flow) == (Decimal("-0.01"), Decimal("12.5"))
    assert all(type(t) is AccountTransaction and t.currency == "USDT" for t in found)


@pytest.mark.asyncio
async def test_non_linear_trade_is_an_external_flow(fake_clock: FakeClock) -> None:
    """Угода спот у USDT того самого акаунта — рух USDT поза перпетуалами бота: `TRANSFER`, без символу."""
    spot = _tx(category="spot", symbol="BTCUSDT", cashFlow="-600", fee="0.6", change="-600.6")
    async with _open(fake_clock, lambda _p, _q: _page([spot])) as (adapter, _limiter, _private):
        [found] = await adapter.fetch_transactions(
            priority=RequestPriority.RECONCILE, start_ms=START, end_ms=FAKE_NOW_MS
        )
    assert (found.kind, found.symbol, found.exec_id, found.change) == (
        TransactionKind.TRANSFER,
        None,
        None,
        Decimal("-600.6"),
    )


@pytest.mark.asyncio
async def test_pages_follow_the_cursor_and_duplicates_collapse(fake_clock: FakeClock) -> None:
    calls: list[Params] = []

    def handler(_path: str, params: Params) -> BybitRawResponse:
        calls.append(params)
        if "cursor" not in params:
            return _page([_tx()], cursor="next%3A1")
        return _page([_tx(), _tx(id="e-2", tradeId="e-2", transactionTime=str(START + 5))])

    async with _open(fake_clock, handler) as (adapter, _limiter, _private):
        found = await adapter.fetch_transactions(priority=RequestPriority.RECONCILE, start_ms=START, end_ms=FAKE_NOW_MS)
    assert calls[1]["cursor"] == "next:1"
    assert [t.exec_id for t in found] == ["e-1", "e-2"]


@pytest.mark.parametrize(
    ("rows", "match"),
    [
        ([_tx(type="DELIVERY")], "журналу транзакцій"),
        ([_tx(currency="USDC")], "валюта"),
        ([_tx(), _tx(change="-0.34")], "різним змістом"),
        ([_tx(fee="abc")], "fee"),
        ([_tx(symbol="BTCPERP")], "символ"),
        ([_tx(transactionTime="soon")], "transactionTime"),
        ([_tx(id="")], "id"),
        ([_tx(cashBalance="")], "cashBalance"),
    ],
)
@pytest.mark.asyncio
async def test_unparseable_entries_fail_the_whole_response(
    fake_clock: FakeClock, rows: list[dict[str, object]], match: str
) -> None:
    """Невідомий рух гаманця не губиться мовчки: уся відповідь нерозбірна (облік капіталу стоїть, T3.4)."""
    async with _open(fake_clock, lambda _p, _q: _page(rows)) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse, match=match):
            await adapter.fetch_transactions(priority=RequestPriority.RECONCILE, start_ms=START, end_ms=FAKE_NOW_MS)


@pytest.mark.asyncio
async def test_rows_outside_the_range_are_dropped_and_open_end_still_sends_end_time(fake_clock: FakeClock) -> None:
    """Лише зі `startTime` журнал Bybit віддає 24 год (документація v5): відкритий кінець — теж з `endTime`
    («локальне зараз + 5 с»), інакше записи пізніше за 24 год від початку мовчки випали б (рев'ю T3.4)."""
    seen: list[Params] = []

    def handler(_path: str, params: Params) -> BybitRawResponse:
        seen.append(params)
        return _page([_tx(transactionTime=str(START - 1)), _tx(id="in", transactionTime=str(FAKE_NOW_MS + 900))])

    async with _open(fake_clock, handler) as (adapter, _limiter, _private):
        found = await adapter.fetch_transactions(priority=RequestPriority.RECONCILE, start_ms=START)
    assert [t.ts_ms for t in found] == [FAKE_NOW_MS + 900]
    assert [params["endTime"] for params in seen] == [str(FAKE_NOW_MS + 5_000 - 1)]


@pytest.mark.asyncio
async def test_bad_range_fails_before_the_network(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, lambda _p, _q: _page([])) as (adapter, _limiter, private):
        with pytest.raises(ValueError, match="end_ms"):
            await adapter.fetch_transactions(priority=RequestPriority.RECONCILE, start_ms=START, end_ms=START)
        with pytest.raises(ValueError, match="start_ms"):
            await adapter.fetch_transactions(priority=RequestPriority.RECONCILE, start_ms=-1)
        assert private.calls == []


@pytest.mark.asyncio
async def test_server_failure_is_retried_as_a_read_and_never_empty(fake_clock: FakeClock) -> None:
    """Збій біржі — виняток після спроб читання, а не «журнал порожній» (інакше депозит загубився б)."""
    calls: list[Params] = []

    def handler(_path: str, params: Params) -> BybitRawResponse:
        calls.append(params)
        return _raw({"retCode": 10016, "retMsg": "server error", "result": {}, "retExtInfo": {}}, status=200)

    async with _open(fake_clock, handler, read_attempts=2) as (adapter, _limiter, _private):
        with pytest.raises(ExchangeUnavailable):
            await adapter.fetch_transactions(priority=RequestPriority.RECONCILE, start_ms=START, end_ms=FAKE_NOW_MS)
    assert len(calls) == 2


def test_domain_transaction_invariants() -> None:
    base: dict[str, object] = {
        "transaction_id": "x",
        "kind": TransactionKind.TRADE,
        "exchange_type": "TRADE",
        "symbol": "BTC/USDT:USDT",
        "currency": "USDT",
        "cash_flow": Decimal(0),
        "funding": Decimal(0),
        "fee": Decimal("0.1"),
        "change": Decimal("-0.1"),
        "cash_balance": Decimal("99.9"),
        "exec_id": "e",
        "ts_ms": 1,
    }
    AccountTransaction.model_validate(base)
    with pytest.raises(ValidationError, match="символ"):
        AccountTransaction.model_validate({**base, "symbol": None})
    with pytest.raises(ValidationError, match="символ"):
        AccountTransaction.model_validate({**base, "kind": TransactionKind.TRANSFER, "exec_id": None})
    with pytest.raises(ValidationError, match="exec_id"):
        AccountTransaction.model_validate({**base, "kind": TransactionKind.FUNDING})
    with pytest.raises(ValidationError):
        AccountTransaction.model_validate({**base, "fee": 0.1})  # float у грошах — ні
    with pytest.raises(ValidationError):
        AccountTransaction.model_validate({**base, "fee": Decimal("NaN")})
