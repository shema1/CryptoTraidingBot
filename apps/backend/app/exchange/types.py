"""Доменні типи біржового шару (ТЗ §3, §7, §9.1; T1.1).

Усе, що приймає або повертає `ExchangeAdapter`, — ці моделі, а не сирі dict-и CCXT/Bybit. Правила:
- гроші, ціни, кількості — `Decimal`; час — `int` мілісекунди UTC (ТЗ §4.3, AGENTS.md інваріанти 2–3);
- `strict=True`: `float`, `int` і `str` у `Decimal`-полях, `bool`/`float` у полях часу і «сирі» рядки замість enum
  відхиляються. Адаптер конвертує значення біржі явно (`Decimal(raw)`), тож `float` не просочується в торговий шар;
- NaN/Infinity відхиляються; моделі незмінні (`frozen`) і без зайвих полів (`extra="forbid"`);
- **факти біржі** (ордери, позиції, fills) валідуються лише на внутрішню узгодженість: `client_order_id` ордера —
  будь-який рядок (ручні ордери, чужий `HOST_ID` — їх класифікує звірка, ТЗ §11.4). **Запити** суворіші:
  `place_order` приймає лише наш формат `clientOrderId`, а SL/TP мусять бути з правильного боку для сторони угоди;
- помилка нормалізації відповіді біржі не «губить» ордер чи позицію мовчки: адаптер загортає її в
  `MalformedResponse` (`app/exchange/errors.py`).

Назви `Candle`, `Order`, `Fill`, `Position`, `Instrument` збігаються з ORM-моделями (`app/*/models.py`), але це різні
речі: тут — факти біржі на межі адаптера, там — рядки БД. Імпортуйте модулем (`from app.exchange import types`).
"""

from __future__ import annotations

import re
import uuid
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Final

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.core.db import SYMBOL_RE

# --- Ідентифікатори ордерів бота (ТЗ §6.4, §7.2) ---
# `tb` + HOST_ID (2 × [a-z0-9]) + uuid4().hex (32 × [0-9a-f]) = 36 символів — максимум Bybit `orderLinkId`.
# Єдине джерело формату: CHECK `orders.client_order_id_format` (`app/trading/models.py`) бере його звідси.
BOT_ORDER_PREFIX = "tb"
_HOST_ID_BODY = "[a-z0-9]{2}"
HOST_ID_RE = f"^{_HOST_ID_BODY}$"
CLIENT_ORDER_ID_RE = f"^{BOT_ORDER_PREFIX}{_HOST_ID_BODY}[0-9a-f]{{32}}$"
CLIENT_ORDER_ID_LEN = 36
# Для Python `re` — лише `fullmatch`: `$` у `re.match` пропускає завершальний `\n`.
_HOST_ID = re.compile(_HOST_ID_BODY)
_BOT_CLIENT_ORDER_ID = re.compile(f"{BOT_ORDER_PREFIX}({_HOST_ID_BODY})[0-9a-f]{{32}}")


# --- Базові анотовані типи ---
TimestampMs = Annotated[int, Field(ge=0)]
Price = Annotated[Decimal, Field(gt=0)]
Qty = Annotated[Decimal, Field(gt=0)]
NonNegativeDecimal = Annotated[Decimal, Field(ge=0)]
# Частка long/short: біржа віддає рядок у [0, 1] (buyRatio / sellRatio).
UnitRatio = Annotated[Decimal, Field(ge=0, le=1)]
Symbol = Annotated[str, Field(pattern=SYMBOL_RE)]
NonEmptyStr = Annotated[str, Field(min_length=1)]
ClientOrderId = Annotated[str, Field(pattern=CLIENT_ORDER_ID_RE)]
# Інтервал виплат funding, хвилини.
FundingIntervalMin = Annotated[int, Field(gt=0)]

# Єдиний інтервал funding, за яким можна входити (T2.31, рішення 0073): модель витрат, бектест і фічі рахують виплату
# кожні 8 год. Рівність з їхніми сталими — `tests/exchange/test_instrument_rules.py`.
SUPPORTED_FUNDING_INTERVAL_MIN: Final = 480


def is_supported_funding_interval(minutes: object) -> bool:
    """Чи дозволяє інтервал funding новий вхід. Невідомий (`None`) — ні."""
    return type(minutes) is int and minutes == SUPPORTED_FUNDING_INTERVAL_MIN


class _Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)


# --- Enum-и ---
class Side(StrEnum):
    """Сторона ордера/fill (значення — як `ORDER_SIDES` у БД)."""

    BUY = "BUY"
    SELL = "SELL"


class PositionSide(StrEnum):
    """Сторона позиції (значення — як `DIRECTIONS` у БД)."""

    LONG = "LONG"
    SHORT = "SHORT"


class OrderType(StrEnum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"


class TimeInForce(StrEnum):
    """Post-only свідомо відсутній: у версії 1 вимкнено (ТЗ §6.6)."""

    GTC = "GTC"
    IOC = "IOC"
    FOK = "FOK"


class TriggerBy(StrEnum):
    """Ціна-тригер умовного ордера / TP / SL (ТЗ §9.1: SL — mark, TP — last)."""

    MARK_PRICE = "MARK_PRICE"
    LAST_PRICE = "LAST_PRICE"
    INDEX_PRICE = "INDEX_PRICE"


class ExchangeOrderStatus(StrEnum):
    """Статус ордера **на біржі** (факт). Це не стан машини станів `ORDER_STATES` (ТЗ §7.1) — мапінг:
    `app.trading.order_state.exchange_target` (T3.1, рішення 0027).

    - `CANCELED` у деривативах може мати `filled_qty > 0` (частковий fill, далі скасування залишку, ТЗ §7.1).
    - `TRIGGERED` — миттєвий перехід умовного ордера з `UNTRIGGERED` у звичайний. Bybit відносить його до закритих
      статусів, але за документацією це перехід до `New` — ордер ще може виконатися, тож тут він **не** термінальний
      (fail-safe). На Testnet (T3.7) SL перейшов `Untriggered` → `Filled` без видимого `Triggered` в опитуванні раз на
      секунду; TODO(verify-bybit): чи той самий `orderId` переходить у `New` і як це видно у WS — T7.1.
    - `UNKNOWN` — статус, якого адаптер не знає (синоніми на кшталт Bybit `Created` адаптер мапить явно, T3.2).
      Не термінальний: ордер ще може виконатися. Один такий ордер не робить увесь список нерозбірним
      (`MalformedResponse` засліпив би звірку); машина станів не робить за ним переходів, звірка — CRITICAL.
    """

    NEW = "NEW"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    UNTRIGGERED = "UNTRIGGERED"
    TRIGGERED = "TRIGGERED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"
    DEACTIVATED = "DEACTIVATED"
    UNKNOWN = "UNKNOWN"

    @property
    def is_terminal(self) -> bool:
        """Ордер більше не може виконатися (виконаний, скасований, відхилений, деактивований)."""
        return self in _TERMINAL_ORDER_STATUSES


class StopOrderType(StrEnum):
    """Тип умовного ордера (ТЗ §9.4: після закриття позиції залишкові умовні ордери скасовуються)."""

    TAKE_PROFIT = "TAKE_PROFIT"
    STOP_LOSS = "STOP_LOSS"
    TRAILING_STOP = "TRAILING_STOP"
    CONDITIONAL = "CONDITIONAL"
    OTHER = "OTHER"


class ExecType(StrEnum):
    """Тип виконання. Funding — не виконання ордера: він приходить з журналу транзакцій (`fetch_transactions`) і йде
    в `ledger` (T3.4), а не в `fills`."""

    TRADE = "TRADE"
    ADL_TRADE = "ADL_TRADE"
    BUST_TRADE = "BUST_TRADE"
    DELIVERY = "DELIVERY"


class MarginMode(StrEnum):
    """Підтримується лише `ISOLATED` (ТЗ §0, §9.1); `CROSS` потрібен, щоб звірка побачила розбіжність (ТЗ §11.4)."""

    ISOLATED = "ISOLATED"
    CROSS = "CROSS"


class DerivativePriceType(StrEnum):
    """Ряд `mark_index_candles.price_type` (ТЗ §15). Значення збігаються з `PRICE_TYPES` у `app.data.models`."""

    MARK = "mark"
    INDEX = "index"


class Timeframe(StrEnum):
    """Таймфрейм свічки. Тиждень і місяць свідомо відсутні: інше вирівнювання (понеділок) і змінна довжина."""

    M1 = "1m"
    M5 = "5m"
    M15 = "15m"
    M30 = "30m"
    H1 = "1h"
    H2 = "2h"
    H4 = "4h"
    H6 = "6h"
    H12 = "12h"
    D1 = "1d"

    @property
    def duration_ms(self) -> int:
        return _TIMEFRAME_MS[self]


_MINUTE_MS = 60_000
_TIMEFRAME_MS: dict[Timeframe, int] = {
    Timeframe.M1: _MINUTE_MS,
    Timeframe.M5: 5 * _MINUTE_MS,
    Timeframe.M15: 15 * _MINUTE_MS,
    Timeframe.M30: 30 * _MINUTE_MS,
    Timeframe.H1: 60 * _MINUTE_MS,
    Timeframe.H2: 2 * 60 * _MINUTE_MS,
    Timeframe.H4: 4 * 60 * _MINUTE_MS,
    Timeframe.H6: 6 * 60 * _MINUTE_MS,
    Timeframe.H12: 12 * 60 * _MINUTE_MS,
    Timeframe.D1: 24 * 60 * _MINUTE_MS,
}
_TERMINAL_ORDER_STATUSES = frozenset(
    {
        ExchangeOrderStatus.FILLED,
        ExchangeOrderStatus.CANCELED,
        ExchangeOrderStatus.REJECTED,
        ExchangeOrderStatus.DEACTIVATED,
    }
)


def _check_protection_orientation(
    *, long: bool, stop_loss: Decimal | None, take_profit: Decimal | None, reference: Decimal | None
) -> None:
    """SL/TP з правильного боку: LONG — SL < reference < TP, SHORT — навпаки. Помилка знаку = збиток (ТЗ §9.1)."""
    if long:
        if stop_loss is not None and take_profit is not None and not stop_loss < take_profit:
            raise ValueError("LONG: stop_loss має бути нижче за take_profit")
        if reference is not None and stop_loss is not None and not stop_loss < reference:
            raise ValueError("LONG: stop_loss має бути нижче за ціну входу")
        if reference is not None and take_profit is not None and not take_profit > reference:
            raise ValueError("LONG: take_profit має бути вище за ціну входу")
    else:
        if stop_loss is not None and take_profit is not None and not stop_loss > take_profit:
            raise ValueError("SHORT: stop_loss має бути вище за take_profit")
        if reference is not None and stop_loss is not None and not stop_loss > reference:
            raise ValueError("SHORT: stop_loss має бути вище за ціну входу")
        if reference is not None and take_profit is not None and not take_profit < reference:
            raise ValueError("SHORT: take_profit має бути нижче за ціну входу")


# --- Факти біржі ---
class Candle(_Model):
    """Свічка `[open_time_ms, open_time_ms + timeframe)`. Адаптер повертає лише закриті (контракт `fetch_candles`)."""

    symbol: Symbol
    timeframe: Timeframe
    open_time_ms: TimestampMs
    open: Price
    high: Price
    low: Price
    close: Price
    volume: NonNegativeDecimal

    @model_validator(mode="after")
    def _consistent(self) -> Candle:
        if self.high < max(self.open, self.close, self.low):
            raise ValueError("high має бути ≥ open, close і low")
        if self.low > min(self.open, self.close):
            raise ValueError("low має бути ≤ open і close")
        if self.open_time_ms % self.timeframe.duration_ms != 0:
            raise ValueError("open_time_ms не вирівняний за таймфреймом")
        return self

    @property
    def close_time_ms(self) -> int:
        """Кінець свічки (не включно): свічка закрита, коли `close_time_ms ≤ now_ms()`."""
        return self.open_time_ms + self.timeframe.duration_ms


class Instrument(_Model):
    """Правила інструмента (ТЗ §8.3, §15).

    `status` — як повертає біржа. Торгується лише `Trading` (`app.exchange.instruments.is_tradable`): інший
    статус, включно з невідомим, нові входи не дозволяє. `launch_time_ms` — час лістингу, мс UTC (Bybit
    `launchTime`); початок скану прогалин свічок — не раніше за нього (T1.7).

    `funding_interval_min` — інтервал виплат funding, хв; `None` — біржа його не віддала або віддала непридатним.
    Його читають лише рішення про вхід і дослідження (`is_supported_funding_interval`): захист, закриття, звірка й
    Emergency Stop від нього не залежать. Значення за замовчуванням немає навмисно (T2.31).
    """

    symbol: Symbol
    tick_size: Price
    qty_step: Qty
    min_qty: Qty
    min_notional: NonNegativeDecimal
    max_qty: Qty | None
    max_leverage: Annotated[Decimal, Field(ge=1)]
    launch_time_ms: TimestampMs
    status: NonEmptyStr
    funding_interval_min: FundingIntervalMin | None

    @model_validator(mode="after")
    def _consistent(self) -> Instrument:
        if self.max_qty is not None and self.max_qty < self.min_qty:
            raise ValueError("max_qty має бути ≥ min_qty")
        return self

    def merged_with(self, other: Instrument) -> Instrument | None:
        """Два рядки одного інструмента: однакові — цей самий; розходяться лише інтервалом funding — він невідомий
        (`None`); розходяться іншими правилами — `None` замість інструмента (суперечність вирішує викликач)."""
        if self == other:
            return self
        unknown = self.model_copy(update={"funding_interval_min": None})
        return unknown if unknown == other.model_copy(update={"funding_interval_min": None}) else None


class Order(_Model):
    """Ордер на біржі (факт).

    `client_order_id` — будь-який рядок або `None` (ордер створила біржа: спрацювання TP/SL, ліквідація; або ручний
    без id); чий це ордер — `client_order_id_origin()`. `qty = 0` допустимий лише для умовних ордерів
    (`stop_order_type`): TP/SL позиції в режимі `Full` закривають усю позицію; Bybit повертає для них `qty` =
    розмір позиції (Testnet 2026-11-19, T3.7). `time_in_force=None` — TIF, якого немає в домені (напр. PostOnly
    ручного ордера). Інваріанти заповнення для статусів `NEW`/`UNTRIGGERED`/`PARTIALLY_FILLED`/`FILLED` — нижче;
    для `UNKNOWN` перевіряється лише `filled_qty ≤ qty` і узгодженість `avg_fill_price`.
    """

    symbol: Symbol
    exchange_order_id: NonEmptyStr
    client_order_id: NonEmptyStr | None
    side: Side
    order_type: OrderType
    status: ExchangeOrderStatus
    qty: NonNegativeDecimal
    filled_qty: NonNegativeDecimal
    avg_fill_price: Price | None
    price: Price | None
    trigger_price: Price | None = None
    stop_order_type: StopOrderType | None = None
    time_in_force: TimeInForce | None
    reduce_only: bool
    reject_reason: str | None = None
    created_at_ms: TimestampMs
    updated_at_ms: TimestampMs

    @model_validator(mode="after")
    def _consistent(self) -> Order:
        if self.qty == 0 and self.stop_order_type is None:
            raise ValueError("qty = 0 допустимий лише для умовного ордера")
        if self.qty > 0:
            if self.filled_qty > self.qty:
                raise ValueError("filled_qty більший за qty")
            if self.status is ExchangeOrderStatus.FILLED and self.filled_qty != self.qty:
                raise ValueError("FILLED: filled_qty має дорівнювати qty")
            if self.status is ExchangeOrderStatus.PARTIALLY_FILLED and not 0 < self.filled_qty < self.qty:
                raise ValueError("PARTIALLY_FILLED: 0 < filled_qty < qty")
        if self.status in (ExchangeOrderStatus.NEW, ExchangeOrderStatus.UNTRIGGERED) and self.filled_qty != 0:
            raise ValueError(f"{self.status}: filled_qty має бути 0")
        if (self.avg_fill_price is None) != (self.filled_qty == 0):
            raise ValueError("avg_fill_price задається тоді й лише тоді, коли filled_qty > 0")
        return self


class Fill(_Model):
    """Виконання (ТЗ §7.2). Дедуплікація — за `exec_id`; комісія може бути від'ємною (rebate мейкера)."""

    exec_id: NonEmptyStr
    symbol: Symbol
    exchange_order_id: NonEmptyStr
    client_order_id: NonEmptyStr | None
    side: Side
    price: Price
    qty: Qty
    fee: Decimal
    fee_currency: NonEmptyStr
    is_maker: bool
    exec_type: ExecType
    ts_ms: TimestampMs
    # Тип умовного ордера, що виконався (`stopOrderType` виконання Bybit): `STOP_LOSS` / `TAKE_PROFIT` — спрацювання
    # SL/TP позиції; `None` — звичайний ордер. За ним цикл бота відрізняє SL від TP і від ручного закриття (T5.3 3/3).
    stop_order_type: StopOrderType | None = None


class TransactionKind(StrEnum):
    """Вид запису журналу транзакцій акаунта (ТЗ §15, таблиця `ledger`; T3.4). Мапінг типів біржі — в адаптері.

    - `TRADE` — виконання лінійного контракту (звичайне, ліквідація, ADL): комісія `fee` і реалізований PnL
      `cash_flow`; `exec_id` — id виконання, як `Fill.exec_id`;
    - `FUNDING` — розрахунок funding за позицією (`funding`: «+» отримано, «−» сплачено);
    - `TRANSFER` — потік, зовнішній для торгівлі контрактами: переказ на рахунок чи з нього, бонус, airdrop, операції
      не з лінійними контрактами. Сума — `change`; для обліку капіталу це депозит (> 0) або виведення (< 0);
    - `FEE_REFUND` — повернення комісії біржею (`change`).
    """

    TRADE = "TRADE"
    FUNDING = "FUNDING"
    TRANSFER = "TRANSFER"
    FEE_REFUND = "FEE_REFUND"


class AccountTransaction(_Model):
    """Запис журналу транзакцій акаунта у валюті розрахунку (USDT). Знаки — як рух гаманця:

    - `cash_flow` — реалізований PnL (`TRADE`) або сума переказу, без комісії й funding;
    - `funding` — «+» отримано, «−» сплачено; `fee` — «+» витрата, «−» rebate;
    - `change` — повна зміна гаманця записом (біржа: `cash_flow + funding − fee`; адаптер не перераховує);
    - `cash_balance` — гаманець (wallet balance) одразу після запису: за ним облік капіталу перевіряє, що журнал
      наздогнав баланс (`app/risk/equity.py`).

    `transaction_id` — стабільний ключ дедуплікації, який складає адаптер (у Bybit `id` сам по собі не унікальний:
    документація показує той самий `id` у записів різних типів). `exchange_type` — сирий тип біржі для аудиту.
    `TRADE` і `FUNDING` завжди мають символ, решта — ні.
    """

    transaction_id: NonEmptyStr
    kind: TransactionKind
    exchange_type: NonEmptyStr
    symbol: Symbol | None
    currency: NonEmptyStr
    cash_flow: Decimal
    funding: Decimal
    fee: Decimal
    change: Decimal
    cash_balance: Decimal
    exec_id: NonEmptyStr | None
    ts_ms: TimestampMs

    @model_validator(mode="after")
    def _consistent(self) -> AccountTransaction:
        with_symbol = self.kind in (TransactionKind.TRADE, TransactionKind.FUNDING)
        if with_symbol != (self.symbol is not None):
            raise ValueError("символ має бути рівно в TRADE і FUNDING")
        if self.exec_id is not None and self.kind is not TransactionKind.TRADE:
            raise ValueError("exec_id — лише в TRADE")
        return self


class Position(_Model):
    """Ненульова позиція one-way (ТЗ §0). Порожня позиція не існує як `Position` — її просто немає в списку.

    `stop_loss`/`take_profit` = `None`, коли на біржі не задано (Bybit повертає "0"). `liq_price` = `None`, коли біржа
    її не повертає (напр. плече 1×).
    """

    symbol: Symbol
    side: PositionSide
    qty: Qty
    entry_price: Price
    mark_price: Price
    liq_price: Price | None
    leverage: Annotated[Decimal, Field(gt=0)]
    margin_mode: MarginMode
    stop_loss: Price | None
    take_profit: Price | None
    unrealized_pnl: Decimal
    updated_at_ms: TimestampMs


class Balance(_Model):
    """Баланс у валюті розрахунку (USDT). `sizing_equity` рахує `app.risk.sizing.sizing_equity`."""

    coin: NonEmptyStr
    wallet_balance: Decimal
    equity: Decimal
    available_balance: Decimal
    unrealized_pnl: Decimal


class FundingRate(_Model):
    symbol: Symbol
    funding_time_ms: TimestampMs
    rate: Decimal


class Ticker(_Model):
    """Котирування символу для рішення про вхід (ТЗ §6.6, §8.4; T4.1).

    `bid` / `ask` — найкращі ціни книги, `last` — остання угода, `mark` — mark-ціна. `funding_rate` — поточна ставка
    наступного розрахунку (частка, зі знаком: «+» — лонги платять), `next_funding_time_ms` — його час. `ts_ms` — час
    біржі з тієї самої відповіді (у котирування Bybit власної мітки немає), а не локальний годинник.
    `funding_interval_min` — поточний інтервал виплат, хв (`None` — невідомий): друга, свіжа звірка входу в `RiskGate`
    (T2.31).

    Це котирування лише для входу: усі поля, крім інтервалу, обов'язкові (fail-closed). Не роби ставку чи час funding
    необов'язковими — `max_funding_rate_abs` за замовчуванням вимкнено, і вхід пройшов би без них. Ціна закриття —
    `CloseQuote` (T4.11, рішення 0078).
    """

    symbol: Symbol
    bid: Price
    ask: Price
    last: Price
    mark: Price
    funding_rate: Decimal
    next_funding_time_ms: TimestampMs
    funding_interval_min: FundingIntervalMin | None
    ts_ms: TimestampMs

    @model_validator(mode="after")
    def _book(self) -> Ticker:
        if self.ask < self.bid:
            raise ValueError("ask має бути ≥ bid")
        return self


class CloseQuote(_Model):
    """Ціни книги для закриття позиції (limit IOC Emergency Stop, ТЗ §10.3 п. 4; T4.11, рішення 0078).

    `bid` / `ask` — найкращі ціни; `None` — сторони немає або біржа віддала її зіпсованою. LONG закривається в `bid`,
    SHORT — в `ask`; друга сторона закриттю не потрібна, тож вона може бути `None`, а `ask ≥ bid` не перевіряється.
    Немає потрібної сторони — немає ціни: підставляти іншу не можна. `ts_ms` — час біржі з відповіді.
    Для входу не годиться: немає mark, last і funding (`Ticker`).
    """

    symbol: Symbol
    bid: Price | None
    ask: Price | None
    ts_ms: TimestampMs


class RiskLimitTier(_Model):
    """Перший (найнижчий) тир risk limit символу (ТЗ §8.3; T2.2, T4.1).

    `risk_limit_value` — найбільший номінал позиції, USDT, на якому діють `maintenance_margin_rate` (частка) і
    `mm_deduction` (USDT; у тиру 1 — 0). Розмір входу розрахований на тир 1: номінал вище межі — відмова входу.
    """

    symbol: Symbol
    risk_limit_value: Annotated[Decimal, Field(gt=0)]
    maintenance_margin_rate: Annotated[Decimal, Field(gt=0, lt=1)]
    mm_deduction: NonNegativeDecimal
    max_leverage: Annotated[Decimal, Field(ge=1)]


def _aligned_to_timeframe(ts_ms: int, timeframe: Timeframe) -> None:
    if ts_ms % timeframe.duration_ms != 0:
        raise ValueError("ts_ms не вирівняний за таймфреймом")


def _finite_ohlc(*, open_: Decimal, high: Decimal, low: Decimal, close: Decimal) -> None:
    for name, value in (("open", open_), ("high", high), ("low", low), ("close", close)):
        if not value.is_finite():
            raise ValueError(f"{name} має бути скінченним")
    if high < low or high < open_ or high < close or low > open_ or low > close:
        raise ValueError("OHLC неузгоджений")


def _finite_hour_range(*, open_: Decimal, high: Decimal, low: Decimal, close: Decimal) -> None:
    """Як `_finite_ohlc`, але `open` не мусить лежати в `[low, high]`."""
    for name, value in (("open", open_), ("high", high), ("low", low), ("close", close)):
        if not value.is_finite():
            raise ValueError(f"{name} має бути скінченним")
    if high < low or high < close or low > close:
        raise ValueError("high/low/close неузгоджені")


class _DerivativePoint(_Model):
    """Точка ряду деривативів. `ts_ms` — початок інтервалу, як `startTime` свічки Bybit."""

    symbol: Symbol
    timeframe: Timeframe
    ts_ms: TimestampMs

    @model_validator(mode="after")
    def _on_grid(self) -> _DerivativePoint:
        _aligned_to_timeframe(self.ts_ms, self.timeframe)
        return self

    @property
    def close_time_ms(self) -> int:
        """Кінець інтервалу (не включно). Точка відома, коли `close_time_ms ≤ now_ms()`."""
        return self.ts_ms + self.timeframe.duration_ms


class OpenInterest(_DerivativePoint):
    """Open interest на початок інтервалу. Для linear Bybit це сума двох сторін у базовій монеті, ≥ 0."""

    open_interest: NonNegativeDecimal


class PremiumIndex(_DerivativePoint):
    """Свічка premium index. Значення безрозмірні і можуть бути від'ємними або нулем.

    Bybit віддає як `open` close попередньої години, а `high`/`low`/`close` — лише за цю годину, тож `open` може
    лежати поза `[low, high]`. Перевіряється лише діапазон години (`docs/decisions/0009-premium-open.md`).
    """

    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal

    @model_validator(mode="after")
    def _ohlc(self) -> PremiumIndex:
        _finite_hour_range(open_=self.open, high=self.high, low=self.low, close=self.close)
        return self


class MarkIndexCandle(_DerivativePoint):
    """Mark- або index-свічка. Ціни додатні: нуль і від'ємне значення біржа для цих рядів не віддає."""

    price_type: DerivativePriceType
    open: Price
    high: Price
    low: Price
    close: Price

    @model_validator(mode="after")
    def _ohlc(self) -> MarkIndexCandle:
        _finite_ohlc(open_=self.open, high=self.high, low=self.low, close=self.close)
        return self


class LongShortRatio(_DerivativePoint):
    """Частки рахунків у long (`buy_ratio`) і short (`sell_ratio`), кожна в [0, 1]."""

    buy_ratio: UnitRatio
    sell_ratio: UnitRatio


# --- Запити ---
class PlaceOrderRequest(_Model):
    """Запит на ордер. `reduce_only` обов'язковий явно: вихід, відправлений як вхід, збільшив би експозицію.

    - `client_order_id` — лише наш формат (`CLIENT_ORDER_ID_RE`);
    - LIMIT ⇔ `price`; MARKET — без `price` і без `time_in_force` (біржа виконує як IOC);
      `time_in_force=None` для LIMIT — GTC;
    - нативні SL/TP (ТЗ §9.1) — лише для входу (`reduce_only=False`) і з правильного боку: BUY — SL < TP
      (для LIMIT ще SL < price < TP), SELL — навпаки.
    """

    symbol: Symbol
    client_order_id: ClientOrderId
    side: Side
    order_type: OrderType
    qty: Qty
    reduce_only: bool
    price: Price | None = None
    time_in_force: TimeInForce | None = None
    stop_loss: Price | None = None
    take_profit: Price | None = None
    sl_trigger_by: TriggerBy = TriggerBy.MARK_PRICE
    tp_trigger_by: TriggerBy = TriggerBy.LAST_PRICE

    @model_validator(mode="after")
    def _consistent(self) -> PlaceOrderRequest:
        if self.order_type is OrderType.LIMIT and self.price is None:
            raise ValueError("LIMIT потребує price")
        if self.order_type is OrderType.MARKET:
            if self.price is not None:
                raise ValueError("MARKET не має price")
            if self.time_in_force is not None:
                raise ValueError("MARKET без time_in_force (біржа виконує як IOC)")
        if self.reduce_only and (self.stop_loss is not None or self.take_profit is not None):
            raise ValueError("reduce_only-ордер не несе SL/TP: захист — на позиції")
        _check_protection_orientation(
            long=self.side is Side.BUY, stop_loss=self.stop_loss, take_profit=self.take_profit, reference=self.price
        )
        return self


class PositionProtection(_Model):
    """Захист позиції (`set_position_protection`, ТЗ §9.1, режим `Full`).

    `stop_loss` обов'язковий і > 0: зняти SL через доменний запит неможливо за побудовою (SL знімається лише разом
    із закриттям позиції). `take_profit=None` — TP не змінюється. `position_side` — для перевірки орієнтації
    (LONG: SL < TP, SHORT: SL > TP) і звірки зі стороною фактичної позиції.
    """

    symbol: Symbol
    position_side: PositionSide
    stop_loss: Price
    take_profit: Price | None = None
    sl_trigger_by: TriggerBy = TriggerBy.MARK_PRICE
    tp_trigger_by: TriggerBy = TriggerBy.LAST_PRICE

    @model_validator(mode="after")
    def _consistent(self) -> PositionProtection:
        _check_protection_orientation(
            long=self.position_side is PositionSide.LONG,
            stop_loss=self.stop_loss,
            take_profit=self.take_profit,
            reference=None,
        )
        return self


class OrderAck(_Model):
    """Біржа прийняла ордер (ТЗ §7.1: `SUBMITTING → OPEN`). Статус і fills приходять окремо (WS/REST)."""

    client_order_id: ClientOrderId
    exchange_order_id: NonEmptyStr


# --- Події приватного потоку (ТЗ §11.2) ---
class StreamConnected(_Model):
    """Перша подія кожної підписки: з'єднання встановлено, підписки order/execution/position/wallet підтверджено."""

    connected_at_ms: TimestampMs


class OrderUpdate(_Model):
    order: Order


class FillUpdate(_Model):
    fill: Fill


class PositionUpdate(_Model):
    """`position=None` — позиції за символом більше немає (закрита)."""

    symbol: Symbol
    position: Position | None

    @model_validator(mode="after")
    def _consistent(self) -> PositionUpdate:
        if self.position is not None and self.position.symbol != self.symbol:
            raise ValueError("position.symbol має дорівнювати symbol")
        return self


class BalanceUpdate(_Model):
    balance: Balance


PrivateStreamEvent = StreamConnected | OrderUpdate | FillUpdate | PositionUpdate | BalanceUpdate


# --- Події публічного потоку свічок (ТЗ §5.5; T5.2) ---
class KlineStreamConnected(_Model):
    """Перша подія кожної підписки kline: з'єднання встановлено, підписку на тему свічок підтверджено."""

    connected_at_ms: TimestampMs


class KlineUpdate(_Model):
    """Оновлення свічки `[open_time_ms, open_time_ms + timeframe)` з публічного WS.

    `confirm=False` — свічка ще формується (OHLCV зміниться, `open` — ні); `confirm=True` — біржа її закрила, OHLCV
    остаточні й дорівнюють REST-свічці (перевірено T5.2 1/5, `docs/bybit-assumptions.md` розділ 17). Перше оновлення
    свічки `t` приходить разом із `confirm` свічки `t-1`. `exchange_ts_ms` — час оновлення за годинником біржі.
    """

    symbol: Symbol
    timeframe: Timeframe
    open_time_ms: TimestampMs
    open: Price
    high: Price
    low: Price
    close: Price
    volume: NonNegativeDecimal
    confirm: bool
    exchange_ts_ms: TimestampMs

    @model_validator(mode="after")
    def _consistent(self) -> KlineUpdate:
        self.candle()  # ті самі перевірки OHLC і вирівнювання, що в `Candle`
        return self

    def candle(self) -> Candle:
        """OHLCV як `Candle`. Закритою свічкою вона є лише при `confirm=True`."""
        return Candle(
            symbol=self.symbol,
            timeframe=self.timeframe,
            open_time_ms=self.open_time_ms,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
        )


KlineStreamEvent = KlineStreamConnected | KlineUpdate


class ClientOrderIdOrigin(StrEnum):
    """Чий ордер за його `clientOrderId` (ТЗ §6.4, §11.4).

    - `BOT` — точно наш формат `tb` + `HOST_ID` + uuid4 hex; `HOST_ID` — з `client_order_host_id()`;
    - `BOT_PREFIX_MALFORMED` — префікс `tb` (без урахування регістру), але формат не наш. Звірка трактує такий ордер
      як ордер **іншого комп'ютера** (пауза `FOREIGN_HOST_ORDERS`), а не як ручний: неоднозначність вирішується
      в безпечний бік;
    - `NOT_BOT` — без префікса `tb` або без id: ручний ордер чи ордер біржі («не чіпати, сповіщення»).
    """

    BOT = "BOT"
    BOT_PREFIX_MALFORMED = "BOT_PREFIX_MALFORMED"
    NOT_BOT = "NOT_BOT"


def new_client_order_id(host_id: str) -> str:
    """Новий `clientOrderId` = `tb` + `HOST_ID` + uuid4 hex (ТЗ §7.2). Кожна спроба — новий id (ніколи не повтор)."""
    if type(host_id) is not str or _HOST_ID.fullmatch(host_id) is None:
        raise ValueError("HOST_ID має бути 2 символи [a-z0-9] (ТЗ §6.4)")
    return f"{BOT_ORDER_PREFIX}{host_id}{uuid.uuid4().hex}"


def client_order_id_origin(client_order_id: str | None) -> ClientOrderIdOrigin:
    """Класифікація ордера за id для звірки (ТЗ §11.4); див. `ClientOrderIdOrigin`."""
    if client_order_id is None:
        return ClientOrderIdOrigin.NOT_BOT
    if _BOT_CLIENT_ORDER_ID.fullmatch(client_order_id) is not None:
        return ClientOrderIdOrigin.BOT
    if client_order_id[:2].lower() == BOT_ORDER_PREFIX:
        return ClientOrderIdOrigin.BOT_PREFIX_MALFORMED
    return ClientOrderIdOrigin.NOT_BOT


def client_order_host_id(client_order_id: str | None) -> str | None:
    """`HOST_ID` з id ордера бота або `None`, якщо id не точно нашого формату.

    `None` **не** означає «ручний ордер»: id з префіксом `tb` неточного формату звірка трактує як чужий
    (`client_order_id_origin()` → `BOT_PREFIX_MALFORMED`).
    """
    if client_order_id is None:
        return None
    match = _BOT_CLIENT_ORDER_ID.fullmatch(client_order_id)
    return match.group(1) if match is not None else None
