"""Contract-тести `ExchangeAdapter` (ТЗ §3, T1.1): один набір для фейку, Bybit Testnet і Demo.

Використовуються **лише методи протоколу** (`app/exchange/adapter.py`) — жодних методів, специфічних для фейку,
жодних знань про конкретні ціни. Підключення: модуль тестів визначає фікстури `adapter: ExchangeAdapter` і
`contract_market: ContractMarket` та клас-нащадок з префіксом `Test`:

    class TestFakeExchangeContract(ExchangeAdapterContract): ...      # tests/exchange/test_contract_fake.py
    @pytest.mark.testnet
    class TestBybitTestnetContract(ExchangeAdapterContract): ...      # T1.3 / T3.2

Ціна «далекого» LIMIT-ордера рахується від останньої закритої свічки (×0.5, вниз до tick), розмір — від правил
інструмента, тож на Testnet/Demo ордер не виконується й не впирається в мін. номінал. Кожен тест, що ставить ордер,
прибирає його за собою (`_cancel_quietly`), навіть якщо впав посередині.

Цикл позиції (`test_position_round_trip_with_protection`) відкриває мінімальну позицію MARKET-ордером з нативними
SL/TP і закриває її reduceOnly. Передумова — за символом немає позиції; якщо вона є (бот Demo, ручна), тест падає до
будь-якого ордера й чужу позицію не чіпає (ТЗ §11.3). При падінні після входу закривається лише власний вхід
(`_close_own_long_quietly`). Набір ніколи не запускається проти live: `ContractMarket.mode` — лише
`fake`/`testnet`/`demo`, а модуль підключення до мережі (T1.3/T3.2) додатково перевіряє адреси самого адаптера.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import Literal, TypeVar

import pytest

from app.core.clock import now_ms
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import DuplicateClientOrderId, ExchangeError, OrderNotActive
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    AccountTransaction,
    Balance,
    BalanceUpdate,
    ExchangeOrderStatus,
    FillUpdate,
    Instrument,
    KlineStreamConnected,
    MarginMode,
    OrderType,
    OrderUpdate,
    PlaceOrderRequest,
    Position,
    PositionProtection,
    PositionSide,
    PositionUpdate,
    PrivateStreamEvent,
    Side,
    StopOrderType,
    StreamConnected,
    Timeframe,
    TransactionKind,
    new_client_order_id,
)

ContractMode = Literal["fake", "testnet", "demo"]
_CONTRACT_MODES: frozenset[str] = frozenset({"fake", "testnet", "demo"})


@dataclass(frozen=True)
class ContractMarket:
    """Параметри ринку для contract-набору. `mode` — де запускається набір: лише `fake`/`testnet`/`demo` (він
    відкриває позиції). `max_time_skew_ms` — допустима різниця `fetch_time` з локальним часом (фейк — 0 + запас;
    мережа — з урахуванням RTT)."""

    symbol: str
    host_id: str
    mode: ContractMode
    timeframe: Timeframe = Timeframe.H1
    history_bars: int = 5
    max_time_skew_ms: int = 1_000

    def __post_init__(self) -> None:
        if self.mode not in _CONTRACT_MODES:
            raise ValueError("contract-набір відкриває позиції: лише fake/testnet/demo, ніколи live")


def _floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_FLOOR) * step


def _ceil_to_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_CEILING) * step


async def _instrument(adapter: ExchangeAdapter, symbol: str) -> Instrument:
    found = [i for i in await adapter.fetch_instruments(symbols=[symbol]) if i.symbol == symbol]
    assert len(found) == 1, f"інструмент {symbol} не знайдено"
    return found[0]


async def _far_limit_buy(adapter: ExchangeAdapter, market: ContractMarket) -> PlaceOrderRequest:
    """LIMIT BUY за ½ ціни останньої закритої свічки: гарантовано не маркетабельний."""
    instrument = await _instrument(adapter, market.symbol)
    price = _floor_to_step(await _last_close(adapter, market) * Decimal("0.5"), instrument.tick_size)
    # 10% запасу над мін. номіналом; не менше min_qty.
    qty = _ceil_to_step(max(instrument.min_qty, instrument.min_notional * Decimal("1.1") / price), instrument.qty_step)
    return PlaceOrderRequest(
        symbol=market.symbol,
        client_order_id=new_client_order_id(market.host_id),
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        qty=qty,
        price=price,
        reduce_only=False,
    )


async def _cancel_quietly(adapter: ExchangeAdapter, symbol: str, client_order_id: str) -> None:
    with contextlib.suppress(OrderNotActive):
        await adapter.cancel_order(symbol=symbol, client_order_id=client_order_id, priority=RequestPriority.RECONCILE)


async def _last_close(adapter: ExchangeAdapter, market: ContractMarket) -> Decimal:
    tf_ms = market.timeframe.duration_ms
    candles = await adapter.fetch_candles(
        symbol=market.symbol, timeframe=market.timeframe, start_ms=now_ms() - market.history_bars * tf_ms
    )
    assert candles != [], "немає закритих свічок для розрахунку ціни"
    return candles[-1].close


async def _close_own_long_quietly(adapter: ExchangeAdapter, market: ContractMarket, qty: Decimal) -> None:
    """Прибирання після входу тесту: закрити LONG не більше за власний вхід `qty` (до входу позиції не було —
    передумова), reduceOnly. Чужу позицію чи інший бік не чіпає; помилки біржі не маскують падіння тесту."""
    with contextlib.suppress(ExchangeError):
        for position in await adapter.fetch_positions(symbols=[market.symbol], priority=RequestPriority.RECONCILE):
            if position.side is not PositionSide.LONG:
                continue
            await adapter.place_order(
                PlaceOrderRequest(
                    symbol=market.symbol,
                    client_order_id=new_client_order_id(market.host_id),
                    side=Side.SELL,
                    order_type=OrderType.MARKET,
                    qty=min(position.qty, qty),
                    reduce_only=True,
                ),
                priority=RequestPriority.RECONCILE,
            )


# Скільки чекати подію приватного потоку після дії. Спостережено 0,25–1,4 с (Testnet і Demo 2026-11-19, T3.7);
# 30 с — межа тесту, а не очікувана затримка.
_STREAM_WAIT_S = 30.0


async def _until(
    stream: AsyncGenerator[PrivateStreamEvent, None],
    seen: list[PrivateStreamEvent],
    done: Callable[[list[PrivateStreamEvent]], bool],
) -> None:
    """Читати потік у `seen`, доки `done(seen)`; довше `_STREAM_WAIT_S` — падіння тесту з тим, що встигло прийти."""

    async def read() -> None:
        while not done(seen):
            seen.append(await anext(stream))

    try:
        await asyncio.wait_for(read(), timeout=_STREAM_WAIT_S)
    except TimeoutError:
        pytest.fail(
            f"приватний потік не доставив очікуваних подій за {_STREAM_WAIT_S} с: {[type(e).__name__ for e in seen]}"
        )


# Скільки чекати, поки REST наздожене подію (T3.7, 2026-11-19): `execution/list` і журнал транзакцій на Demo
# відстають від угоди на 5–10 с, на Testnet — < 1 с. На фейку все готове з першого запиту.
_REST_CATCH_UP_S = 30.0
_T = TypeVar("_T")


async def _poll(fetch: Callable[[], Awaitable[_T]], ready: Callable[[_T], bool], what: str) -> _T:
    """Повторювати REST-читання раз на секунду, доки `ready`; довше `_REST_CATCH_UP_S` — падіння тесту."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _REST_CATCH_UP_S
    while True:
        value = await fetch()
        if ready(value):
            return value
        if loop.time() >= deadline:
            pytest.fail(f"{what}: REST не наздогнав за {_REST_CATCH_UP_S} с")
        await asyncio.sleep(1)


class ExchangeAdapterContract:
    """Набір contract-тестів. Без префікса `Test`, щоб pytest не збирав базовий клас сам по собі."""

    # ------------------------------------------------------------ час і ринкові дані

    @pytest.mark.asyncio
    async def test_fetch_time_is_close_to_local_clock(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        local = now_ms()
        server = await adapter.fetch_time()
        assert type(server) is int
        assert abs(server - local) <= contract_market.max_time_skew_ms

    @pytest.mark.asyncio
    async def test_fetch_instruments_contains_symbol_with_positive_rules(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        instrument = await _instrument(adapter, contract_market.symbol)
        assert instrument.tick_size > 0
        assert instrument.qty_step > 0
        assert instrument.min_qty > 0
        assert instrument.min_notional >= 0
        assert instrument.max_leverage >= 1
        assert instrument.launch_time_ms >= 0
        # min_qty кратний кроку — інакше округлення вниз до кроку дало б кількість, меншу за мінімум.
        assert instrument.min_qty % instrument.qty_step == 0

    @pytest.mark.asyncio
    async def test_fetch_instruments_ignores_unknown_symbol(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        result = await adapter.fetch_instruments(symbols=["NOSUCHCOIN/USDT:USDT"])
        assert result == []

    @pytest.mark.asyncio
    async def test_fetch_candles_closed_ascending_unique_in_range(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        tf_ms = contract_market.timeframe.duration_ms
        now = now_ms()
        start = now - contract_market.history_bars * tf_ms
        candles = await adapter.fetch_candles(
            symbol=contract_market.symbol, timeframe=contract_market.timeframe, start_ms=start
        )
        assert candles != []
        opens = [c.open_time_ms for c in candles]
        assert opens == sorted(set(opens))  # за зростанням, без дублів
        assert all(c.symbol == contract_market.symbol for c in candles)
        assert all(c.timeframe is contract_market.timeframe for c in candles)
        assert all(c.open_time_ms >= start for c in candles)
        # Лише закриті за часом біржі: свічка, що формується, не повертається ніколи.
        server_now = await adapter.fetch_time()
        assert all(c.close_time_ms <= server_now for c in candles)
        assert all(c.open_time_ms % tf_ms == 0 for c in candles)

    @pytest.mark.asyncio
    async def test_fetch_candles_end_is_exclusive_and_limit_takes_earliest(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        tf_ms = contract_market.timeframe.duration_ms
        start = now_ms() - contract_market.history_bars * tf_ms
        full = await adapter.fetch_candles(
            symbol=contract_market.symbol, timeframe=contract_market.timeframe, start_ms=start
        )
        assert len(full) >= 3
        end = full[2].open_time_ms
        bounded = await adapter.fetch_candles(
            symbol=contract_market.symbol, timeframe=contract_market.timeframe, start_ms=start, end_ms=end
        )
        assert bounded == full[:2]
        limited = await adapter.fetch_candles(
            symbol=contract_market.symbol, timeframe=contract_market.timeframe, start_ms=start, limit=2
        )
        assert limited == full[:2]

    @pytest.mark.asyncio
    async def test_fetch_candle_open_matches_closed_and_forming_candles(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        """`open` закритої свічки = `open` REST-свічки; свічка, що формується, — додатний `open` або `None` (угод ще
        не було); свічка з майбутнього — `None` (T5.2)."""
        tf_ms = contract_market.timeframe.duration_ms
        candles = await adapter.fetch_candles(
            symbol=contract_market.symbol,
            timeframe=contract_market.timeframe,
            start_ms=now_ms() - contract_market.history_bars * tf_ms,
        )
        assert candles != []
        last = candles[-1]
        closed_open = await adapter.fetch_candle_open(
            symbol=contract_market.symbol, timeframe=contract_market.timeframe, open_time_ms=last.open_time_ms
        )
        assert closed_open == last.open
        server_now = await adapter.fetch_time()
        forming = (server_now // tf_ms) * tf_ms
        forming_open = await adapter.fetch_candle_open(
            symbol=contract_market.symbol, timeframe=contract_market.timeframe, open_time_ms=forming
        )
        assert forming_open is None or forming_open > 0
        future = await adapter.fetch_candle_open(
            symbol=contract_market.symbol, timeframe=contract_market.timeframe, open_time_ms=forming + 10 * tf_ms
        )
        assert future is None

    @pytest.mark.asyncio
    async def test_kline_stream_starts_with_connected(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        stream = adapter.subscribe_kline_stream(symbol=contract_market.symbol, timeframe=contract_market.timeframe)
        try:
            first = await anext(stream)
            assert type(first) is KlineStreamConnected
        finally:
            await stream.aclose()

    @pytest.mark.asyncio
    async def test_fetch_funding_history_ascending_in_range(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        now = now_ms()
        start = now - 3 * 86_400_000
        rates = await adapter.fetch_funding_history(symbol=contract_market.symbol, start_ms=start, end_ms=now)
        assert rates != [], "за 3 доби funding нараховується щонайменше раз"
        times = [r.funding_time_ms for r in rates]
        assert times == sorted(set(times))
        assert all(start <= t < now for t in times)
        assert all(r.symbol == contract_market.symbol for r in rates)

    @pytest.mark.asyncio
    async def test_fetch_ticker_has_a_sane_book_and_exchange_time(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        ticker = await adapter.fetch_ticker(priority=RequestPriority.RECONCILE, symbol=contract_market.symbol)
        assert ticker.symbol == contract_market.symbol
        assert Decimal(0) < ticker.bid <= ticker.ask
        assert ticker.last > 0
        assert ticker.mark > 0
        assert abs(ticker.ts_ms - now_ms()) < 60_000
        assert ticker.next_funding_time_ms > ticker.ts_ms - 60_000

    @pytest.mark.asyncio
    async def test_fetch_close_quote_has_both_sides_of_a_liquid_book(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        quote = await adapter.fetch_close_quote(symbol=contract_market.symbol)
        assert quote.symbol == contract_market.symbol
        assert quote.bid is not None
        assert quote.ask is not None
        assert Decimal(0) < quote.bid <= quote.ask
        assert abs(quote.ts_ms - now_ms()) < 60_000

    @pytest.mark.asyncio
    async def test_fetch_risk_limit_tier1_is_positive_and_bounded(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        tier = await adapter.fetch_risk_limit_tier1(priority=RequestPriority.RECONCILE, symbol=contract_market.symbol)
        assert tier.symbol == contract_market.symbol
        assert tier.risk_limit_value > 0
        assert Decimal(0) < tier.maintenance_margin_rate < 1
        assert tier.mm_deduction >= 0
        assert tier.max_leverage >= 1

    # ------------------------------------------------------------ акаунт

    @pytest.mark.asyncio
    async def test_fetch_balance_returns_decimal_fields(self, adapter: ExchangeAdapter) -> None:
        balance = await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
        assert type(balance) is Balance
        assert balance.coin == "USDT"
        for value in (balance.wallet_balance, balance.equity, balance.available_balance, balance.unrealized_pnl):
            assert type(value) is Decimal
            assert value.is_finite() is True

    @pytest.mark.asyncio
    async def test_fetch_transactions_ascending_unique_typed(self, adapter: ExchangeAdapter) -> None:
        end = now_ms()
        journal = await adapter.fetch_transactions(
            start_ms=end - 7 * 24 * 3_600_000, end_ms=end, priority=RequestPriority.RECONCILE
        )
        assert [t.ts_ms for t in journal] == sorted(t.ts_ms for t in journal)
        assert len({t.transaction_id for t in journal}) == len(journal)
        assert all(type(t) is AccountTransaction and t.currency == "USDT" for t in journal)
        # Відкритий кінець з початком, старшим за 24 год, бачить те саме (без `endTime` Bybit віддав би 24 год).
        open_ended = await adapter.fetch_transactions(
            start_ms=end - 7 * 24 * 3_600_000, priority=RequestPriority.RECONCILE
        )
        assert {t.transaction_id for t in journal} <= {t.transaction_id for t in open_ended}

    @pytest.mark.asyncio
    async def test_set_margin_mode_isolated_is_idempotent(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        # Підтримується лише isolated (ТЗ §9.1); повтор того самого режиму — успіх, а не відмова.
        await adapter.set_margin_mode(
            symbol=contract_market.symbol, mode=MarginMode.ISOLATED, priority=RequestPriority.RECONCILE
        )
        await adapter.set_margin_mode(
            symbol=contract_market.symbol, mode=MarginMode.ISOLATED, priority=RequestPriority.RECONCILE
        )

    @pytest.mark.asyncio
    async def test_private_stream_starts_with_stream_connected(self, adapter: ExchangeAdapter) -> None:
        stream = adapter.subscribe_private_stream()
        try:
            first = await anext(stream)
            assert type(first) is StreamConnected
        finally:
            await stream.aclose()

    @pytest.mark.asyncio
    async def test_private_stream_reconnects_as_a_new_subscription(self, adapter: ExchangeAdapter) -> None:
        """Реконект — новий виклик: знову `StreamConnected`, не раніше за перше підключення (ТЗ §11.2 п. 3)."""
        first = adapter.subscribe_private_stream()
        try:
            connected = await anext(first)
        finally:
            await first.aclose()
        second = adapter.subscribe_private_stream()
        try:
            again = await anext(second)
        finally:
            await second.aclose()
        assert type(connected) is StreamConnected
        assert type(again) is StreamConnected
        assert again.connected_at_ms >= connected.connected_at_ms

    @pytest.mark.asyncio
    async def test_private_stream_delivers_a_protected_round_trip(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        """Підписка до дії → вхід із SL: fill і ордер входу, позиція з SL, баланс → вихід удвічі більший за позицію:
        fill виходу, кадр ордера `FILLED` з урізаною `qty` = позиція (T3.10, рішення 0035), позиції немає
        (ТЗ §11.2: order, execution, position, wallet)."""
        symbol = contract_market.symbol
        instrument = await _instrument(adapter, symbol)
        reference = await _last_close(adapter, contract_market)
        qty = _ceil_to_step(
            max(instrument.min_qty, instrument.min_notional * Decimal("1.1") / reference), instrument.qty_step
        )
        stop_loss = _floor_to_step(reference * Decimal("0.8"), instrument.tick_size)
        entry = PlaceOrderRequest(
            symbol=symbol,
            client_order_id=new_client_order_id(contract_market.host_id),
            side=Side.BUY,
            order_type=OrderType.MARKET,
            qty=qty,
            reduce_only=False,
            stop_loss=stop_loss,
        )
        exit_ = PlaceOrderRequest(
            symbol=symbol,
            client_order_id=new_client_order_id(contract_market.host_id),
            side=Side.SELL,
            order_type=OrderType.MARKET,
            qty=qty * 2,  # Bybit урізає `qty` reduceOnly до позиції: кадр `order` має прийти з урізаною `qty`
            reduce_only=True,
        )
        assert await adapter.fetch_positions(symbols=[symbol], priority=RequestPriority.RECONCILE) == [], (
            "передумова: позиції за символом немає"
        )
        stream = adapter.subscribe_private_stream()
        seen: list[PrivateStreamEvent] = []
        entered = False
        try:
            assert type(await anext(stream)) is StreamConnected

            def fills_of(cid: str, events: list[PrivateStreamEvent]) -> Decimal:
                return sum(
                    (e.fill.qty for e in events if isinstance(e, FillUpdate) and e.fill.client_order_id == cid),
                    Decimal(0),
                )

            def entry_seen(events: list[PrivateStreamEvent]) -> bool:
                return (
                    fills_of(entry.client_order_id, events) == qty
                    and any(
                        isinstance(e, OrderUpdate)
                        and e.order.client_order_id == entry.client_order_id
                        and e.order.status is ExchangeOrderStatus.FILLED
                        for e in events
                    )
                    and any(
                        isinstance(e, PositionUpdate)
                        and e.position is not None
                        and (e.position.side, e.position.qty, e.position.stop_loss)
                        == (PositionSide.LONG, qty, stop_loss)
                        for e in events
                    )
                    and any(isinstance(e, BalanceUpdate) for e in events)
                )

            entered = True  # до виклику: вхід міг виконатися, навіть якщо відповідь втрачено
            await adapter.place_order(entry, priority=RequestPriority.RECONCILE)
            await _until(stream, seen, entry_seen)
            mark = len(seen)
            await adapter.place_order(exit_, priority=RequestPriority.RECONCILE)
            await _until(
                stream,
                seen,
                lambda events: (
                    fills_of(exit_.client_order_id, events) == qty
                    and any(e == PositionUpdate(symbol=symbol, position=None) for e in events[mark:])
                    and any(
                        isinstance(e, OrderUpdate)
                        and e.order.client_order_id == exit_.client_order_id
                        and e.order.status is ExchangeOrderStatus.FILLED
                        for e in events[mark:]
                    )
                ),
            )
            exit_frames = [
                e.order
                for e in seen[mark:]
                if isinstance(e, OrderUpdate)
                and e.order.client_order_id == exit_.client_order_id
                and e.order.status is ExchangeOrderStatus.FILLED
            ]
            assert {(o.qty, o.filled_qty) for o in exit_frames} == {(qty, qty)}
        finally:
            await stream.aclose()
            if entered:
                await _close_own_long_quietly(adapter, contract_market, qty)
        fills = [e.fill for e in seen if isinstance(e, FillUpdate)]
        assert all(f.symbol == symbol for f in fills)

    @pytest.mark.asyncio
    async def test_position_round_trip_with_protection(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        """Вхід з нативними SL/TP → SL видно на позиції і умовними ордерами → підтягування SL (і повтор — ідемпотентно)
        → плече тим самим значенням → reduceOnly-вихід удвічі більший за позицію (біржа урізає `qty`, T3.7/T3.10) →
        позиції й умовних ордерів немає, обидва виконання є в `fetch_executions` (ТЗ §9.1, §9.2, §11.2)."""
        symbol = contract_market.symbol
        instrument = await _instrument(adapter, symbol)
        reference = await _last_close(adapter, contract_market)
        qty = _ceil_to_step(
            max(instrument.min_qty, instrument.min_notional * Decimal("1.1") / reference), instrument.qty_step
        )
        stop_loss = _floor_to_step(reference * Decimal("0.8"), instrument.tick_size)
        take_profit = _ceil_to_step(reference * Decimal("1.2"), instrument.tick_size)
        entry = PlaceOrderRequest(
            symbol=symbol,
            client_order_id=new_client_order_id(contract_market.host_id),
            side=Side.BUY,
            order_type=OrderType.MARKET,
            qty=qty,
            reduce_only=False,
            stop_loss=stop_loss,
            take_profit=take_profit,
        )
        exit_ = PlaceOrderRequest(
            symbol=symbol,
            client_order_id=new_client_order_id(contract_market.host_id),
            side=Side.SELL,
            order_type=OrderType.MARKET,
            qty=qty * 2,  # більший за позицію: Bybit урізає `qty` reduceOnly до позиції і дає `Filled` (T3.7)
            reduce_only=True,
        )
        started_ms = await adapter.fetch_time() - 60_000
        # Передумова — до try: якщо позиція вже є, тест падає, не відправивши жодного ордера.
        assert await adapter.fetch_positions(symbols=[symbol], priority=RequestPriority.RECONCILE) == [], (
            "передумова: позиції за символом немає"
        )
        # Облік капіталу (T3.4): гаманець до циклу — щоб звірити приріст із сумою `change` журналу.
        wallet_before = (await adapter.fetch_balance(priority=RequestPriority.RECONCILE)).wallet_balance
        entered = False
        try:
            entered = True  # до виклику: вхід міг виконатися, навіть якщо відповідь втрачено
            await adapter.place_order(entry, priority=RequestPriority.RECONCILE)
            # Testnet 2026-11-11 (два прогони): MARKET уже `Filled` одразу після відповіді. Demo — T3.7.
            filled = await adapter.fetch_order_by_client_id(
                symbol=symbol, client_order_id=entry.client_order_id, priority=RequestPriority.RECONCILE
            )
            assert filled is not None
            assert (filled.status, filled.filled_qty) == (ExchangeOrderStatus.FILLED, qty)

            [position] = await adapter.fetch_positions(symbols=[symbol], priority=RequestPriority.RECONCILE)
            assert type(position) is Position
            assert (position.symbol, position.side, position.qty) == (symbol, PositionSide.LONG, qty)
            assert (position.stop_loss, position.take_profit) == (stop_loss, take_profit)

            tighter = PositionProtection(
                symbol=symbol,
                position_side=PositionSide.LONG,
                stop_loss=_floor_to_step(reference * Decimal("0.9"), instrument.tick_size),
            )
            await adapter.set_position_protection(tighter)
            await adapter.set_position_protection(tighter)  # той самий SL — успіх (повтор після втраченої відповіді)
            [protected] = await adapter.fetch_positions(symbols=[symbol], priority=RequestPriority.RECONCILE)
            assert (protected.stop_loss, protected.take_profit) == (tighter.stop_loss, take_profit)
            # TP/SL позиції в режимі `Full` — умовні ордери біржі в `fetch_open_orders` (T3.7, T3.10).
            stops = [
                o
                for o in await adapter.fetch_open_orders(symbol=symbol, priority=RequestPriority.RECONCILE)
                if o.stop_order_type is not None
            ]
            assert sorted((o.stop_order_type, o.trigger_price) for o in stops) == [
                (StopOrderType.STOP_LOSS, tighter.stop_loss),
                (StopOrderType.TAKE_PROFIT, take_profit),
            ]
            for stop in stops:
                assert (stop.client_order_id, stop.status, stop.side) == (
                    None,
                    ExchangeOrderStatus.UNTRIGGERED,
                    Side.SELL,
                )
                assert (stop.reduce_only, stop.qty, stop.filled_qty) == (True, qty, Decimal(0))

            await adapter.set_leverage(
                symbol=symbol, leverage=protected.leverage, priority=RequestPriority.RECONCILE
            )  # те саме значення — успіх

            await adapter.place_order(exit_, priority=RequestPriority.RECONCILE)
            assert await adapter.fetch_positions(symbols=[symbol], priority=RequestPriority.RECONCILE) == []
            closed = await adapter.fetch_order_by_client_id(
                symbol=symbol, client_order_id=exit_.client_order_id, priority=RequestPriority.RECONCILE
            )
            assert closed is not None
            assert (closed.status, closed.qty, closed.filled_qty) == (ExchangeOrderStatus.FILLED, qty, qty)
            await _poll(
                lambda: adapter.fetch_open_orders(symbol=symbol, priority=RequestPriority.RECONCILE),
                lambda found: all(o.stop_order_type is None for o in found),
                "деактивація TP/SL позиції",
            )

            own_ids = (entry.client_order_id, exit_.client_order_id)
            executions = await _poll(
                lambda: adapter.fetch_executions(
                    start_ms=started_ms, symbol=symbol, priority=RequestPriority.RECONCILE
                ),
                lambda found: {f.client_order_id for f in found} >= set(own_ids),
                "виконання входу й виходу",
            )
            ours = [f for f in executions if f.client_order_id in own_ids]
            assert len({f.exec_id for f in ours}) == len(ours)
            by_order = {
                cid: sum((f.qty for f in ours if f.client_order_id == cid), Decimal(0))
                for cid in (entry.client_order_id, exit_.client_order_id)
            }
            assert by_order == {entry.client_order_id: qty, exit_.client_order_id: qty}
            assert [f.ts_ms for f in executions] == sorted(f.ts_ms for f in executions)

            # Журнал транзакцій (T3.4): кожне наше виконання — запис `TRADE` з тим самим id виконання й комісією.
            journal = await _poll(
                lambda: adapter.fetch_transactions(start_ms=started_ms, priority=RequestPriority.RECONCILE),
                lambda rows: {f.exec_id for f in ours} <= {t.exec_id for t in rows},
                "журнал транзакцій",
            )
            trades = {t.exec_id: t for t in journal if t.kind is TransactionKind.TRADE}
            for fill in ours:
                assert fill.exec_id in trades, f"виконання {fill.exec_id} немає в журналі транзакцій"
                logged = trades[fill.exec_id]
                assert (logged.fee, logged.symbol) == (fill.fee, symbol)
                assert logged.change == logged.cash_flow + logged.funding - logged.fee
            # Облік капіталу (T3.4): гаманець = `cash_balance` останнього запису журналу, коли журнал наздогнав баланс,
            # і приріст гаманця за цикл = сума `change` записів цього циклу — **точно** (знімок капіталу звіряє саме цю
            # рівність без допуску; передумова: інших рухів гаманця за цикл немає — funding Bybit о 00/08/16 UTC).
            wallet = (await adapter.fetch_balance(priority=RequestPriority.RECONCILE)).wallet_balance
            last_ts = max(t.ts_ms for t in journal)
            assert wallet in {t.cash_balance for t in journal if t.ts_ms == last_ts}
            cycle = [t for t in journal if t.exec_id in {f.exec_id for f in ours}]
            assert wallet - wallet_before == sum((t.change for t in cycle), Decimal(0))
        finally:
            if entered:
                await _close_own_long_quietly(adapter, contract_market, qty)

    # ------------------------------------------------------------ життєвий цикл ордера

    @pytest.mark.asyncio
    async def test_far_limit_order_lifecycle(self, adapter: ExchangeAdapter, contract_market: ContractMarket) -> None:
        request = await _far_limit_buy(adapter, contract_market)
        symbol = contract_market.symbol
        try:
            ack = await adapter.place_order(request, priority=RequestPriority.RECONCILE)
            assert ack.client_order_id == request.client_order_id
            assert ack.exchange_order_id != ""

            found = await adapter.fetch_order_by_client_id(
                symbol=symbol, client_order_id=request.client_order_id, priority=RequestPriority.RECONCILE
            )
            assert found is not None
            assert found.status is ExchangeOrderStatus.NEW
            assert found.client_order_id == request.client_order_id
            assert found.exchange_order_id == ack.exchange_order_id
            assert found.symbol == symbol
            assert found.side is Side.BUY
            assert found.order_type is OrderType.LIMIT
            assert found.qty == request.qty
            assert found.price == request.price
            assert found.filled_qty == Decimal("0")
            assert found.avg_fill_price is None
            assert found.reduce_only is False

            open_by_symbol = await adapter.fetch_open_orders(symbol=symbol, priority=RequestPriority.RECONCILE)
            assert [o.exchange_order_id for o in open_by_symbol if o.client_order_id == request.client_order_id] == [
                ack.exchange_order_id
            ]
            open_all = await adapter.fetch_open_orders(priority=RequestPriority.RECONCILE)
            assert [o.exchange_order_id for o in open_all if o.client_order_id == request.client_order_id] == [
                ack.exchange_order_id
            ]

            await adapter.cancel_order(
                symbol=symbol, client_order_id=request.client_order_id, priority=RequestPriority.RECONCILE
            )

            canceled = await adapter.fetch_order_by_client_id(
                symbol=symbol, client_order_id=request.client_order_id, priority=RequestPriority.RECONCILE
            )
            assert canceled is not None
            assert canceled.status is ExchangeOrderStatus.CANCELED
            assert canceled.filled_qty == Decimal("0")
            open_after = await adapter.fetch_open_orders(symbol=symbol, priority=RequestPriority.RECONCILE)
            assert [o for o in open_after if o.client_order_id == request.client_order_id] == []

            with pytest.raises(OrderNotActive):
                await adapter.cancel_order(
                    symbol=symbol, client_order_id=request.client_order_id, priority=RequestPriority.RECONCILE
                )
        finally:
            await _cancel_quietly(adapter, symbol, request.client_order_id)

    @pytest.mark.asyncio
    async def test_cancel_by_exchange_order_id(self, adapter: ExchangeAdapter, contract_market: ContractMarket) -> None:
        request = await _far_limit_buy(adapter, contract_market)
        symbol = contract_market.symbol
        try:
            ack = await adapter.place_order(request, priority=RequestPriority.RECONCILE)
            await adapter.cancel_order(
                symbol=symbol, exchange_order_id=ack.exchange_order_id, priority=RequestPriority.RECONCILE
            )
            canceled = await adapter.fetch_order_by_client_id(
                symbol=symbol, client_order_id=request.client_order_id, priority=RequestPriority.RECONCILE
            )
            assert canceled is not None
            assert canceled.status is ExchangeOrderStatus.CANCELED
        finally:
            await _cancel_quietly(adapter, symbol, request.client_order_id)

    @pytest.mark.asyncio
    async def test_unknown_client_order_id_returns_none(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        unknown = new_client_order_id(contract_market.host_id)
        result = await adapter.fetch_order_by_client_id(
            symbol=contract_market.symbol, client_order_id=unknown, priority=RequestPriority.RECONCILE
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_duplicate_client_order_id_is_not_a_rejection(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        request = await _far_limit_buy(adapter, contract_market)
        symbol = contract_market.symbol
        try:
            first = await adapter.place_order(request, priority=RequestPriority.RECONCILE)
            with pytest.raises(DuplicateClientOrderId) as exc:
                await adapter.place_order(request, priority=RequestPriority.RECONCILE)
            assert exc.value.client_order_id == request.client_order_id
            # Другий ордер не створено: за id — той самий, перший.
            open_orders = await adapter.fetch_open_orders(symbol=symbol, priority=RequestPriority.RECONCILE)
            assert [o.exchange_order_id for o in open_orders if o.client_order_id == request.client_order_id] == [
                first.exchange_order_id
            ]
        finally:
            await _cancel_quietly(adapter, symbol, request.client_order_id)

    @pytest.mark.asyncio
    async def test_cancel_requires_exactly_one_identifier(
        self, adapter: ExchangeAdapter, contract_market: ContractMarket
    ) -> None:
        request = await _far_limit_buy(adapter, contract_market)
        symbol = contract_market.symbol
        try:
            ack = await adapter.place_order(request, priority=RequestPriority.RECONCILE)
            with pytest.raises(ValueError, match=r".+"):
                await adapter.cancel_order(symbol=symbol, priority=RequestPriority.RECONCILE)
            with pytest.raises(ValueError, match=r".+"):
                await adapter.cancel_order(
                    symbol=symbol,
                    client_order_id=request.client_order_id,
                    exchange_order_id=ack.exchange_order_id,
                    priority=RequestPriority.RECONCILE,
                )
            # Жодне з невалідних скасувань не зачепило ордер.
            still = await adapter.fetch_order_by_client_id(
                symbol=symbol, client_order_id=request.client_order_id, priority=RequestPriority.RECONCILE
            )
            assert still is not None
            assert still.status is ExchangeOrderStatus.NEW
        finally:
            await _cancel_quietly(adapter, symbol, request.client_order_id)
