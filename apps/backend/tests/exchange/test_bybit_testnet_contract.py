"""Contract-набір `ExchangeAdapter` проти Bybit Testnet з ключем (T3.2): ордери, позиція, SL/TP, fills.

Запуск: `uv run pytest -q -m testnet tests/exchange/test_bybit_testnet_contract.py`.
Ключ — `BYBIT_TESTNET_API_KEY` / `BYBIT_TESTNET_API_SECRET` у `.env` (лише торгівля, без права виводу; як створити —
`docs/runbooks/getting-started.md`). Немає ключа — тест **падає** з інструкцією, а не пропускається.

Безпека набору: хости (публічний і приватний) перевіряються до першого запиту — лише Testnet; набір відкриває
мінімальну позицію за `BTC/USDT:USDT` і закриває лише власний вхід (`contract.py`). Перед набором акаунт Testnet
переводиться в `ISOLATED_MARGIN` (на UTA — для всього акаунта Testnet) і проходить `verify_account_config`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from decimal import Decimal

import pytest
import pytest_asyncio

from app.core.clock import SystemClock, use_clock
from app.core.config import Settings
from app.exchange.adapter import ExchangeAdapter
from app.exchange.bybit import PRIVATE_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.errors import OrderRejected
from app.exchange.instruments import INSTRUMENT_REFRESH_REJECTION_CODES
from app.exchange.rate_limit import BybitHost, ProcessRole, RateLimitConfig, RateLimiter, RequestPriority
from app.exchange.types import (
    FillUpdate,
    MarginMode,
    OrderType,
    PlaceOrderRequest,
    PositionProtection,
    PositionSide,
    PrivateStreamEvent,
    Side,
    StopOrderType,
    StreamConnected,
    Timeframe,
    new_client_order_id,
)
from tests.exchange.contract import (
    ContractMarket,
    ExchangeAdapterContract,
    _cancel_quietly,
    _ceil_to_step,
    _close_own_long_quietly,
    _far_limit_buy,
    _floor_to_step,
    _instrument,
    _last_close,
    _poll,
)

_SYMBOL = "BTC/USDT:USDT"
_TESTNET_PRIVATE = f"https://{PRIVATE_HOSTS[ExchangeMode.TESTNET]}"
_MISSING_KEY = (
    "немає ключа Bybit Testnet: створіть на testnet.bybit.com API-ключ лише з правом торгівлі (без виводу) і додайте "
    "в .env BYBIT_TESTNET_API_KEY і BYBIT_TESTNET_API_SECRET (docs/runbooks/getting-started.md)"
)


@pytest.fixture(autouse=True)
def fake_clock() -> Iterator[None]:
    """Реальний час: `fetch_time`, підпис запиту й вікна виконань порівнюються з біржею."""
    with use_clock(SystemClock()):
        yield


def _as_adapter(adapter: BybitAdapter) -> ExchangeAdapter:
    return adapter


@pytest_asyncio.fixture
async def adapter() -> AsyncIterator[ExchangeAdapter]:
    settings = Settings()
    key, secret = settings.bybit_testnet_api_key, settings.bybit_testnet_api_secret
    if key is None or secret is None:
        pytest.fail(_MISSING_KEY)
    limiter = RateLimiter(RateLimitConfig(role=ProcessRole.TRADING, share_pct=settings.rate_limit_share_trading_pct))
    bybit = BybitAdapter(
        mode=ExchangeMode.TESTNET,
        limiter=limiter.for_account(uuid.uuid4(), host=BybitHost.TESTNET),
        credentials=BybitCredentials(api_key=key, api_secret=secret),
        recv_window_ms=settings.recv_window_ms,
        ws_stale_ms=settings.ws_stale_s * 1000,
    )
    try:
        # До першого запиту: обидва хости — Testnet, ніколи mainnet чи demo.
        public = bybit.public_origin
        if "testnet" not in public or "demo" in public:
            pytest.fail(f"публічний хост не testnet: {public}")
        if bybit.private_origin != _TESTNET_PRIVATE:
            pytest.fail(f"приватний хост не testnet: {bybit.private_origin}")
        await bybit.set_margin_mode(priority=RequestPriority.RECONCILE, symbol=_SYMBOL, mode=MarginMode.ISOLATED)
        await bybit.verify_account_config([_SYMBOL])
        yield _as_adapter(bybit)
    finally:
        await bybit.aclose()
        await limiter.aclose()


@pytest.fixture
def contract_market() -> ContractMarket:
    # `max_time_skew_ms` — з урахуванням RTT до Testnet; `host_id` — окремий для набору, не збігається з ботами.
    return ContractMarket(
        symbol=_SYMBOL, host_id="tn", mode="testnet", timeframe=Timeframe.H1, history_bars=5, max_time_skew_ms=5_000
    )


@pytest.mark.testnet
class TestBybitTestnetContract(ExchangeAdapterContract):
    """Contract-набір на Bybit Testnet."""


@pytest.mark.testnet
@pytest.mark.asyncio
async def test_a_quantity_off_the_step_is_rejected_with_a_refresh_code(
    adapter: ExchangeAdapter, contract_market: ContractMarket
) -> None:
    """Кількість не за `qtyStep` біржа відхиляє кодом `10001` («Qty invalid», 2026-12-28): після нього правила
    інструмента перечитуються (T3.14). Той самий далекий LIMIT за правилами вона приймає, тож відмова — через крок."""
    symbol = contract_market.symbol
    instrument = await _instrument(adapter, symbol)
    valid = await _far_limit_buy(adapter, contract_market)
    off_step = valid.model_copy(
        update={
            "qty": valid.qty + instrument.qty_step / 2,
            "client_order_id": new_client_order_id(contract_market.host_id),
        }
    )
    try:
        await adapter.place_order(valid, priority=RequestPriority.RECONCILE)
        with pytest.raises(OrderRejected) as caught:
            await adapter.place_order(off_step, priority=RequestPriority.RECONCILE)
    finally:
        await _cancel_quietly(adapter, symbol, valid.client_order_id)
        await _cancel_quietly(adapter, symbol, off_step.client_order_id)
    assert caught.value.code == "10001"
    assert caught.value.code in INSTRUMENT_REFRESH_REJECTION_CODES


@pytest.mark.testnet
@pytest.mark.asyncio
async def test_a_price_off_the_tick_is_accepted_and_rounded_by_the_exchange(
    adapter: ExchangeAdapter, contract_market: ContractMarket
) -> None:
    """Ціну LIMIT BUY не за `tickSize` біржа не відхиляє, а мовчки зводить до кроку (24146.15 → 24146.1,
    2026-12-28): хибний крок ціни відмови не дає, тож правила через нього не перечитуються (рішення 0081)."""
    symbol = contract_market.symbol
    instrument = await _instrument(adapter, symbol)
    valid = await _far_limit_buy(adapter, contract_market)
    assert valid.price is not None
    off_tick = valid.model_copy(update={"price": valid.price + instrument.tick_size / 2})
    try:
        await adapter.place_order(off_tick, priority=RequestPriority.RECONCILE)
        created = await adapter.fetch_order_by_client_id(
            symbol=symbol, client_order_id=off_tick.client_order_id, priority=RequestPriority.RECONCILE
        )
    finally:
        await _cancel_quietly(adapter, symbol, off_tick.client_order_id)
    assert created is not None
    assert created.price == valid.price


# SL біля mark: тригер за `MarkPrice` (адаптер завжди передає `slTriggerBy`). Testnet 2026-11-19 (T3.7): SL на 0,05%
# нижче mark спрацював за ~27 с; тут 0,03% і межа 240 с — щоб тихий ринок не давав хибних падінь.
_STOP_GAP = Decimal("0.0003")
_STOP_WAIT_S = 240


@pytest.mark.testnet
@pytest.mark.slow
@pytest.mark.asyncio
async def test_triggered_stop_loss_execution_carries_stop_order_type(
    adapter: ExchangeAdapter, contract_market: ContractMarket
) -> None:
    """`stopOrderType` у виконанні спрацювання SL позиції (T5.3 3/3, `TODO(verify-bybit)` знято цим тестом): fill
    без `orderLinkId` з `StopLoss` — за ним цикл бота пише slippage SL, а не TP і не ручного закриття. Перевіряються
    обидва канали: приватний WS `execution` (у live перший fill зазвичай приходить звідти, а тип пишеться в імпорт
    ордера один раз) і REST `execution/list`. Набір відкриває мінімальну позицію і закриває лише власний вхід, якщо SL
    не спрацював."""
    symbol = contract_market.symbol
    instrument = await _instrument(adapter, symbol)
    reference = await _last_close(adapter, contract_market)
    qty = _ceil_to_step(
        max(instrument.min_qty, instrument.min_notional * Decimal("1.1") / reference), instrument.qty_step
    )
    assert await adapter.fetch_positions(symbols=[symbol], priority=RequestPriority.RECONCILE) == [], (
        "передумова: позиції за символом немає"
    )
    started_ms = await adapter.fetch_time() - 60_000
    stream = adapter.subscribe_private_stream()
    seen: list[PrivateStreamEvent] = []
    entered = False
    try:
        assert type(await anext(stream)) is StreamConnected
        entered = True  # до виклику: вхід міг виконатися, навіть якщо відповідь втрачено
        await adapter.place_order(
            PlaceOrderRequest(
                symbol=symbol,
                client_order_id=new_client_order_id(contract_market.host_id),
                side=Side.BUY,
                order_type=OrderType.MARKET,
                qty=qty,
                reduce_only=False,
                stop_loss=_floor_to_step(reference * Decimal("0.8"), instrument.tick_size),
            ),
            priority=RequestPriority.RECONCILE,
        )
        [position] = await adapter.fetch_positions(symbols=[symbol], priority=RequestPriority.RECONCILE)
        await adapter.set_position_protection(
            PositionProtection(
                symbol=symbol,
                position_side=PositionSide.LONG,
                stop_loss=_floor_to_step(position.mark_price * (1 - _STOP_GAP), instrument.tick_size),
            )
        )
        # Чекаємо спрацювання за самим потоком (читання тримає з'єднання живим: без нього потік «застаріває»).

        def stop_filled(events: list[PrivateStreamEvent]) -> bool:
            return any(
                isinstance(e, FillUpdate) and e.fill.client_order_id is None and e.fill.side is Side.SELL
                for e in events
            )

        async def read() -> None:
            while not stop_filled(seen):
                seen.append(await anext(stream))

        try:
            await asyncio.wait_for(read(), timeout=_STOP_WAIT_S)
        except TimeoutError:
            pytest.fail(f"SL не спрацював за {_STOP_WAIT_S} с (тихий ринок Testnet) — перезапустіть тест")
        ws_closes = [
            e.fill
            for e in seen
            if isinstance(e, FillUpdate) and e.fill.client_order_id is None and e.fill.side is Side.SELL
        ]
        assert {f.stop_order_type for f in ws_closes} == {StopOrderType.STOP_LOSS}
        fills = await _poll(
            lambda: adapter.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=started_ms, symbol=symbol),
            lambda found: any(f.client_order_id is None and f.side is Side.SELL for f in found),
            "виконання SL",
        )
        closes = [f for f in fills if f.client_order_id is None and f.side is Side.SELL]
        assert closes != []
        assert {f.stop_order_type for f in closes} == {StopOrderType.STOP_LOSS}
        assert all(f.stop_order_type is None for f in fills if f.client_order_id is not None)
    finally:
        await stream.aclose()
        if entered:
            await _close_own_long_quietly(adapter, contract_market, qty)
