"""Словник приватного API Bybit v5: шляхи, маршрути CCXT, мапінг кодів відповіді й статусів (ТЗ §3, §7; T3.2).

Факти — з офіційної документації v5 (context7, 2026-11-10) і коду CCXT 4.5.91; перевірені на Testnet/Demo
2026-11-19 (T3.7) — `docs/bybit-assumptions.md`.

**Коди — allowlist** (`app/exchange/errors.py`): `RequestRejected` і підкласи — лише для кодів, що за документацією
означають «запит не виконано» для цієї операції. Будь-який інший код, зокрема «внутрішня помилка», —
`ExchangeOutcomeUnknown`: «біржа відповіла» ще не означає «точно не виконала». Збій сервера (`10000`, `10016`,
`110079`, `-1`, retCode `429`) — `ExchangeUnavailable`: читання адаптер повторює, запис — ні.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from types import MappingProxyType
from typing import Final, Literal

from app.exchange.errors import (
    AdapterConfigError,
    DuplicateClientOrderId,
    ExchangeAuthError,
    ExchangeError,
    ExchangeOutcomeUnknown,
    ExchangeUnavailable,
    InsufficientMargin,
    MalformedResponse,
    OrderNotActive,
    OrderRejected,
    RateLimited,
    RequestRejected,
)
from app.exchange.types import (
    ExchangeOrderStatus,
    ExecType,
    MarginMode,
    OrderType,
    Side,
    StopOrderType,
    TimeInForce,
    TransactionKind,
    TriggerBy,
)

# --- Шляхи й маршрути CCXT (`ccxt/abstract/bybit.py`) ---
PATH_ORDER_CREATE: Final = "v5/order/create"
PATH_ORDER_CANCEL: Final = "v5/order/cancel"
PATH_ORDER_REALTIME: Final = "v5/order/realtime"
PATH_ORDER_HISTORY: Final = "v5/order/history"
PATH_POSITION_LIST: Final = "v5/position/list"
PATH_EXECUTION_LIST: Final = "v5/execution/list"
PATH_WALLET_BALANCE: Final = "v5/account/wallet-balance"
PATH_ACCOUNT_INFO: Final = "v5/account/info"
PATH_SET_LEVERAGE: Final = "v5/position/set-leverage"
PATH_TRADING_STOP: Final = "v5/position/trading-stop"
PATH_SET_MARGIN_MODE: Final = "v5/account/set-margin-mode"
PATH_TRANSACTION_LOG: Final = "v5/account/transaction-log"
# Дозволи ключа, яким підписано запит (ТЗ §14, T3.6); доступний ключу з будь-якими правами.
PATH_API_KEY_INFO: Final = "v5/user/query-api"

HttpMethod = Literal["GET", "POST"]

# Шлях → (HTTP-метод, implicit-метод CCXT). Інший шлях приватний клієнт не відправить.
PRIVATE_ROUTES: Final[Mapping[str, tuple[HttpMethod, str]]] = MappingProxyType(
    {
        PATH_ORDER_CREATE: ("POST", "privatePostV5OrderCreate"),
        PATH_ORDER_CANCEL: ("POST", "privatePostV5OrderCancel"),
        PATH_ORDER_REALTIME: ("GET", "privateGetV5OrderRealtime"),
        PATH_ORDER_HISTORY: ("GET", "privateGetV5OrderHistory"),
        PATH_POSITION_LIST: ("GET", "privateGetV5PositionList"),
        PATH_EXECUTION_LIST: ("GET", "privateGetV5ExecutionList"),
        PATH_WALLET_BALANCE: ("GET", "privateGetV5AccountWalletBalance"),
        PATH_ACCOUNT_INFO: ("GET", "privateGetV5AccountInfo"),
        PATH_SET_LEVERAGE: ("POST", "privatePostV5PositionSetLeverage"),
        PATH_TRADING_STOP: ("POST", "privatePostV5PositionTradingStop"),
        PATH_SET_MARGIN_MODE: ("POST", "privatePostV5AccountSetMarginMode"),
        PATH_TRANSACTION_LOG: ("GET", "privateGetV5AccountTransactionLog"),
        PATH_API_KEY_INFO: ("GET", "privateGetV5UserQueryApi"),
    }
)

# --- Коди відповіді ---
Operation = Literal["read", "place", "cancel", "leverage", "protection", "margin"]

RECV_WINDOW_CODE: Final = "10002"
RATE_LIMIT_CODE: Final = "10006"
DUPLICATE_CLIENT_ORDER_ID_CODE: Final = "110072"

# Автентифікація й права ключа: 10003 невалідний ключ, 10004 підпис, 10005 немає дозволу, 10010 IP не в білому списку.
_AUTH: Final = frozenset({"10003", "10004", "10005", "10010"})
# Збій сервера: 10000 таймаут сервера, 10016 внутрішня помилка / рестарт, 110079 «ордер обробляється, спробуйте
# пізніше», -1 «запит застарів», retCode 429 «високе навантаження». Результат запису невідомий.
_SERVER: Final = frozenset({"10000", "10016", "110079", "-1", "429"})
# 10017 — маршрут не знайдено (або категорія не відповідає режиму акаунта): помилка конфігурації, не ринку.
_CONFIG: Final = frozenset({"10017"})

# Відмови за операцією: код → клас. Лише коди, що за документацією означають «запит не виконано».
_REJECTIONS: Final[Mapping[Operation, Mapping[str, type[RequestRejected]]]] = MappingProxyType(
    {
        "read": MappingProxyType({"10001": RequestRejected}),
        "place": MappingProxyType(
            {
                "10001": OrderRejected,  # помилка параметрів
                "10027": OrderRejected,  # торгівлю заборонено
                "10029": OrderRejected,  # символ не в білому списку ключа
                "30208": OrderRejected,  # «Failed to submit order(s)»: ціна вища за найвищу дозволену (T3.14)
                "30209": OrderRejected,  # «Failed to submit order(s)»: ціна нижча за найнижчу дозволену (T3.14)
                "110003": OrderRejected,  # ціна поза дозволеним діапазоном
                "110017": OrderRejected,  # reduceOnly без позиції; ордер не створено (Testnet 2026-11-19, T3.7)
                "110020": OrderRejected,  # понад 500 активних ордерів
                "110094": OrderRejected,  # номінал нижче мінімуму
                # Межа ціни (T3.16): за `set-price-limit` ціну поза нею біржа або зводить до межі (retCode 0), або
                # відхиляє запит. TODO(verify-bybit): чи саме ці коди приходять на reduceOnly limit IOC — T7.1.
                "110120": OrderRejected,  # ціна нижча за межу
                "110121": OrderRejected,  # ціна вища за межу
                "110004": InsufficientMargin,  # брак балансу гаманця
                "110007": InsufficientMargin,  # брак доступного балансу
                "110012": InsufficientMargin,  # брак доступного балансу
            }
        ),
        "cancel": MappingProxyType({"10001": RequestRejected}),
        "leverage": MappingProxyType({"10001": RequestRejected, "110013": RequestRejected}),
        "protection": MappingProxyType({"10001": RequestRejected}),
        # 110073 — «не вдалося змінити режим маржі» (замінив 3400045, документація pilot-feature).
        "margin": MappingProxyType({"10001": RequestRejected, "110073": RequestRejected, "3400045": RequestRejected}),
    }
)
# Скасування: ордера немає серед активних (110001 не існує, 110008 виконаний або скасований, 110010 скасований).
_NOT_ACTIVE: Final = frozenset({"110001", "110008", "110010"})
# «Не змінено» — успіх (ідемпотентність запису): 110043 плече вже таке.
_NOT_MODIFIED: Final[Mapping[Operation, frozenset[str]]] = MappingProxyType({"leverage": frozenset({"110043"})})


def error_for(op: Operation, code: str, message: str, *, client_order_id: str | None = None) -> ExchangeError | None:
    """Виняток для ненульового `retCode` операції `op`; `None` — «не змінено», тобто успіх.

    `message` — `retMsg` біржі, обрізаний викликачем (секретів у ньому немає: біржа не повертає ключ).
    """
    if code == "0":
        raise ValueError("retCode 0 — успіх, не помилка")
    if code in _NOT_MODIFIED.get(op, frozenset()):
        return None
    if op == "place" and code == DUPLICATE_CLIENT_ORDER_ID_CODE and client_order_id is not None:
        # Дубль `orderLinkId` — ордер з таким id уже існує: це не відмова (ТЗ §7.2, `errors.py`).
        return DuplicateClientOrderId(client_order_id)
    if op == "cancel" and code in _NOT_ACTIVE:
        return OrderNotActive(f"bybit {code}: {message}")
    rejection = _REJECTIONS[op].get(code)
    if rejection is not None:
        return rejection(code, message)
    if code in _AUTH:
        # Без `retMsg`: на невірний підпис Bybit може повернути рядок підпису (`origin_string[...]`) разом із ключем.
        return ExchangeAuthError(f"bybit {code}")
    if code in _CONFIG:
        return AdapterConfigError(f"bybit {code}: {message}")
    if code == RATE_LIMIT_CODE:
        return RateLimited(f"bybit {code}")
    if code in _SERVER:
        return ExchangeUnavailable(f"bybit {code}: {message}")
    # Зокрема 10002 (recvWindow): на Testnet 2026-11-19 шлюз відхиляв запит до matching engine (ордер не створено,
    # T3.7), але один експеримент не доводить «завжди» — лишається невизначеністю (рішення 0028 п. 11).
    # Код іде у винятку: `30228` (делістинг) — привід перечитати правила інструмента (T3.14).
    return ExchangeOutcomeUnknown(f"bybit retCode {code}: {message}", code=code)


# --- Статуси ордера, типи виконань, режим маржі ---
_ORDER_STATUS: Final[Mapping[str, ExchangeOrderStatus]] = MappingProxyType(
    {
        "New": ExchangeOrderStatus.NEW,
        "Created": ExchangeOrderStatus.NEW,  # синонім початкового стану (T1.1)
        "PartiallyFilled": ExchangeOrderStatus.PARTIALLY_FILLED,
        "Untriggered": ExchangeOrderStatus.UNTRIGGERED,
        "Triggered": ExchangeOrderStatus.TRIGGERED,
        "Filled": ExchangeOrderStatus.FILLED,
        # У деривативах `Cancelled` буває з `cumExecQty > 0`; `PartiallyFilledCanceled` — spot, але мапиться так само.
        "Cancelled": ExchangeOrderStatus.CANCELED,
        "PartiallyFilledCanceled": ExchangeOrderStatus.CANCELED,
        "Rejected": ExchangeOrderStatus.REJECTED,
        "Deactivated": ExchangeOrderStatus.DEACTIVATED,
    }
)


def order_status(raw: str) -> ExchangeOrderStatus:
    """Статус ордера Bybit → домен. Невідомий — `UNKNOWN` (не термінальний), а не нерозбірна відповідь."""
    return _ORDER_STATUS.get(raw, ExchangeOrderStatus.UNKNOWN)


_STOP_ORDER_TYPE: Final[Mapping[str, StopOrderType]] = MappingProxyType(
    {
        "TakeProfit": StopOrderType.TAKE_PROFIT,
        "PartialTakeProfit": StopOrderType.TAKE_PROFIT,
        "StopLoss": StopOrderType.STOP_LOSS,
        "PartialStopLoss": StopOrderType.STOP_LOSS,
        "TrailingStop": StopOrderType.TRAILING_STOP,
        "Stop": StopOrderType.CONDITIONAL,
    }
)


def stop_order_type(raw: str) -> StopOrderType | None:
    """`stopOrderType` → домен; `""` / `UNKNOWN` — не умовний ордер; решта (`tpslOrder`, `OcoOrder`, …) — `OTHER`."""
    if raw in ("", "UNKNOWN"):
        return None
    return _STOP_ORDER_TYPE.get(raw, StopOrderType.OTHER)


_EXEC_TYPE: Final[Mapping[str, ExecType | None]] = MappingProxyType(
    {
        "Trade": ExecType.TRADE,
        "AdlTrade": ExecType.ADL_TRADE,
        "BustTrade": ExecType.BUST_TRADE,
        "Delivery": ExecType.DELIVERY,
        "Funding": None,  # funding — з журналу транзакцій у `ledger` (T3.4), не fill
    }
)


def exec_type(raw: str) -> ExecType | None:
    """`execType` → домен; `None` — funding (не fill). Інший тип — `MalformedResponse`: невідоме виконання не
    пропускається мовчки, бо від нього залежать позиція й PnL."""
    if raw not in _EXEC_TYPE:
        raise MalformedResponse(f"bybit: невідомий execType {raw[:40]!r}")
    return _EXEC_TYPE[raw]


# `/v5/account/transaction-log` `type` (UTA, enum `type(uta-translog)` документації v5, context7 2026-11-17) → вид
# запису. Лише явно перелічені типи: невідомий — `MalformedResponse` для всієї відповіді (рух гаманця не губиться
# мовчки, T0.4). `LIQUIDATION` і `ADL` — виконання позиції: ті самі поля `fee` / `cashFlow`, що й `TRADE`
# (TODO(verify-bybit), T7.1: ліквідація мінімальної позиції на Testnet). Бонуси й airdrop — зовнішні для торгівлі
# потоки: чи входять вони в `equity` гаманця і в `change` — TODO(verify-bybit), T7.2 (на Testnet бонусів немає).
# `DELIVERY`, `INTEREST`, `BORROW`, конвертації тощо в акаунті бота (лише
# USDT-перпетуали, ТЗ §0) бути не мають — вони не в переліку.
_TRANSACTION_KIND: Final[Mapping[str, TransactionKind]] = MappingProxyType(
    {
        "TRADE": TransactionKind.TRADE,
        "LIQUIDATION": TransactionKind.TRADE,
        "ADL": TransactionKind.TRADE,
        "SETTLEMENT": TransactionKind.FUNDING,
        "TRANSFER_IN": TransactionKind.TRANSFER,
        "TRANSFER_OUT": TransactionKind.TRANSFER,
        "BONUS": TransactionKind.TRANSFER,
        "BONUS_RECOLLECT": TransactionKind.TRANSFER,
        "BONUS_TRANSFER_IN": TransactionKind.TRANSFER,
        "BONUS_TRANSFER_OUT": TransactionKind.TRANSFER,
        "AIRDROP": TransactionKind.TRANSFER,
        "FEE_REFUND": TransactionKind.FEE_REFUND,
    }
)


def transaction_kind(raw: str) -> TransactionKind:
    """`type` журналу транзакцій → вид запису. Невідомий тип — `MalformedResponse` (allowlist)."""
    kind = _TRANSACTION_KIND.get(raw)
    if kind is None:
        raise MalformedResponse(f"bybit: невідомий тип журналу транзакцій {raw[:40]!r}")
    return kind


# `/v5/account/info` `marginMode` (UTA — на рівні акаунта). Портфельна маржа — крос за суттю.
_MARGIN_MODE: Final[Mapping[str, MarginMode]] = MappingProxyType(
    {
        "ISOLATED_MARGIN": MarginMode.ISOLATED,
        "REGULAR_MARGIN": MarginMode.CROSS,
        "PORTFOLIO_MARGIN": MarginMode.CROSS,
    }
)
MARGIN_MODE_REQUEST: Final[Mapping[MarginMode, str]] = MappingProxyType(
    {MarginMode.ISOLATED: "ISOLATED_MARGIN", MarginMode.CROSS: "REGULAR_MARGIN"}
)


def margin_mode(raw: str) -> MarginMode:
    """`marginMode` акаунта → домен. Невідомий — `MalformedResponse` (режим маржі не вгадується)."""
    found = _MARGIN_MODE.get(raw)
    if found is None:
        raise MalformedResponse(f"bybit: невідомий marginMode {raw[:40]!r}")
    return found


# `unifiedMarginStatus`: 5 / 6 — UTA 2.0 (pro). Інші (класичний акаунт, UTA 1.0) мають іншу семантику маржі й
# ордерів (`switch-isolated`, `openOnly`), тож адаптер їх не підтримує. Акаунт Bybit Testnet (2026-11-11) — 5.
SUPPORTED_UNIFIED_STATUSES: Final = frozenset({5, 6})

# Виняток лише для режиму Demo (рішення 0033): демо-акаунти Bybit повертають `3` (UTA 1.0), але за розрізняльними
# ознаками документації v5 (`acct-mode`) поводяться як UTA 2.0 (T3.7, 2026-11-19). Цей статус на Demo приймається,
# тільки якщо `wallet-balance?accountType=CONTRACT` відхилено як в UTA 2.0 (`is_uta2_contract_refusal`).
DEMO_BEHAVIOUR_CHECKED_STATUS: Final = 3
_UTA2_CONTRACT_REFUSAL_CODE: Final = "10001"
# `retMsg` Bybit Demo і Testnet (UTA 2.0) 2026-11-19: «accountType only support UNIFIED.» Лише весь текст (крапка
# необов'язкова): суфікс на кшталт «UNIFIED, CONTRACT» означав би протилежне.
_UTA2_CONTRACT_REFUSAL_TEXT: Final = re.compile(r"accountType only support UNIFIED\.?")


def is_uta2_contract_refusal(code: str, reason: str) -> bool:
    """Відмова на `wallet-balance?accountType=CONTRACT` така, як в UTA 2.0 (інверсного рахунку немає).

    `reason` — `retMsg`, нормалізований адаптером. Збіг точний (код і весь текст з урахуванням регістру): будь-яка
    інша відповідь — не доказ UTA 2.0, і перевірка акаунта не проходить (fail-closed).
    """
    return code == _UTA2_CONTRACT_REFUSAL_CODE and _UTA2_CONTRACT_REFUSAL_TEXT.fullmatch(reason) is not None


# --- Значення запиту (домен → Bybit v5) ---
SIDE_REQUEST: Final[Mapping[Side, str]] = MappingProxyType({Side.BUY: "Buy", Side.SELL: "Sell"})
ORDER_TYPE_REQUEST: Final[Mapping[OrderType, str]] = MappingProxyType(
    {OrderType.MARKET: "Market", OrderType.LIMIT: "Limit"}
)
TIME_IN_FORCE_REQUEST: Final[Mapping[TimeInForce, str]] = MappingProxyType(
    {TimeInForce.GTC: "GTC", TimeInForce.IOC: "IOC", TimeInForce.FOK: "FOK"}
)
TRIGGER_BY_REQUEST: Final[Mapping[TriggerBy, str]] = MappingProxyType(
    {TriggerBy.MARK_PRICE: "MarkPrice", TriggerBy.LAST_PRICE: "LastPrice", TriggerBy.INDEX_PRICE: "IndexPrice"}
)
# `positionIdx` one-way (ціле в JSON, документація v5); hedge mode адаптер не підтримує.
ONE_WAY_POSITION_IDX: Final = 0
# SL/TP на всю позицію (ТЗ §9.1). У режимі `Full` Bybit приймає лише ринкове спрацювання (`tp/slOrderType=Market`).
TPSL_MODE_FULL: Final = "Full"
TPSL_ORDER_TYPE: Final = "Market"
