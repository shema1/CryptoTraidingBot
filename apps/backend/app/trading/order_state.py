"""Машина станів ордера (ТЗ §7.1–7.2, рішення 0027; T3.1).

Граф — **лише тут** (`TRANSITION_SOURCES` / `ALLOWED_TRANSITIONS`): таблиця ТЗ §7.1 і три ребра «скасовано біржею»
(рішення 0027). Для кожного ребра задано, звідки може прийти подія: факти біржі (прийнято, виконано, скасовано,
відхилено біржею) — лише `WS`/`REST`; рішення бота (почати відправку, запит на скасування, «стан невідомий»,
«не знайдено після перевірок») — лише `LOCAL` (AGENTS.md, інваріант 1: біржа — джерело істини для фактів).
Будь-який інший перехід чи джерело — `InvariantViolation` і лог рівня error.

Перехід у БД — `transition_order`: `UPDATE orders … WHERE id AND version AND state` (OCC) і запис в `order_events`
у **тій самій** транзакції сесії викликача (коміт — за викликачем). Програна гонка — `OrderConflict`, не порушення
інваріанта: викликач перечитує стан і вирішує. З термінального стану переходів немає ні тут, ні в БД (тригер
`ctb_orders_guard()`): повтор — це **новий** ордер з новим `clientOrderId` (`create_order`), і лише для виходів
(алгоритм — T3.3).

Вхід (`reduce_only = False`) створюється й відправляється лише з допуском `RiskGate` (`EntryPermit`, ТЗ §8.1,
рішення 0036): `create_order` і `begin_submission` без нього відмовляють. Виходи допуску не потребують.

Write-ahead (ТЗ §7.2) — `begin_submission`: `CREATED → SUBMITTING` у власній транзакції, яка комітиться до
повернення. Мережевий виклик `place_order` іде лише після нього і поза будь-якою транзакцією. Новий **вхід** бота
не починається, поки в бота є інший ордер у `SUBMITTING` / `SUBMISSION_UNKNOWN` (`SubmissionBlocked`, ТЗ §7.2
крок 1, рішення 0028): виходи `reduceOnly` не блокуються (AGENTS.md, інваріант 6). Відправка й розв'язання
невизначеного — `app/trading/submission.py` (T3.3).

Fills (T3.4, `app/trading/fills.py`): ордер, створений самою біржею (спрацювання TP/SL позиції, ліквідація, ADL) і
відомий лише з виконання, — `import_exchange_order` (`origin = 'EXCHANGE'`, одразу `FILLED`); кеш `filled_qty`
(і `qty` ордера біржі, що лише зростає) — `sync_filled_qty`. Обидва пишуть лише тут.

Звірка (T4.4, ТЗ §11.4 рядок 1): ордер з нашим `tb` + `HOST_ID`, якого немає в БД, — `import_orphan_order`
(`origin = 'ORPHAN'`, стан — за статусом біржі, далі його ведуть fills; вхід прив'язується до активного бота символу,
рішення власника 2026-11-24).

Time-stop (T5.3 2/3, рішення 0046): `NewOrder.exit_reason = "TIME_STOP"` — ознака виходу за часом (лише `reduce_only`
з `position_id`, CHECK БД, незмінна). Частковий UNIQUE `TIME_STOP_INDEX` тримає один нетермінальний time-stop-вихід
на позицію: друга вставка — `IntegrityError`, яку `is_time_stop_conflict` відрізняє від інших порушень.

`exchange_target` — у який стан веде статус ордера біржі (`ExchangeOrderStatus`). Як застосувати статус, що
«перестрибує» стан (напр. `SUBMITTING` + `FILLED` — через `OPEN`) або застарів, вирішує той, хто обробляє події
біржі (T3.3, T3.4).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType
from typing import Any, Final, NoReturn

from sqlalchemy import func, insert, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.exchange.models import ExchangeAccount
from app.exchange.types import (
    ClientOrderIdOrigin,
    ExchangeOrderStatus,
    OrderType,
    PositionSide,
    client_order_host_id,
    client_order_id_origin,
    new_client_order_id,
)
from app.exchange.types import Order as ExchangeOrder
from app.risk.models import SystemState
from app.risk.permit import EntryPermit, PermitError
from app.trading.models import (
    EVENT_SOURCES,
    ORDER_STATES,
    ORDER_TERMINAL_STATES,
    Bot,
    DecisionLog,
    Fill,
    Order,
    OrderEvent,
)

_LOG = get_logger("app.trading.order_state")

# Частковий UNIQUE «один нетермінальний time-stop-вихід на позицію» (міграція 0013, рішення 0046).
TIME_STOP_INDEX: Final = "uq_orders_time_stop_position_active"
_UNIQUE_VIOLATION: Final = "23505"

_EXCHANGE: Final = frozenset({"WS", "REST"})
_LOCAL: Final = frozenset({"LOCAL"})
_ANY: Final = frozenset(EVENT_SOURCES)

# Ребро → дозволені джерела події. Єдине місце графа (ТЗ §7.1 + рішення 0027, 0028).
TRANSITION_SOURCES: Final[Mapping[tuple[str, str], frozenset[str]]] = MappingProxyType(
    {
        ("CREATED", "SUBMITTING"): _LOCAL,  # write-ahead перед мережевим викликом
        # Не відправлено: вхід заблоковано (невизначений ордер бота, бот не RUNNING) — рішення 0028. На біржу не йшов.
        ("CREATED", "REJECTED"): _LOCAL,
        ("SUBMITTING", "OPEN"): _EXCHANGE,  # біржа підтвердила прийняття
        ("SUBMITTING", "REJECTED"): _EXCHANGE,  # біржа відхилила (код зберігається)
        ("SUBMITTING", "SUBMISSION_UNKNOWN"): _LOCAL,  # таймаут, обрив, 5xx
        ("SUBMISSION_UNKNOWN", "OPEN"): _EXCHANGE,  # знайдено за clientOrderId
        ("SUBMISSION_UNKNOWN", "PARTIALLY_FILLED"): _EXCHANGE,
        ("SUBMISSION_UNKNOWN", "FILLED"): _EXCHANGE,
        # Бот: не знайдено після вікна перевірки; біржа: знайдено відхиленим (рішення 0027, рев'ю T3.1).
        ("SUBMISSION_UNKNOWN", "REJECTED"): _ANY,
        ("SUBMISSION_UNKNOWN", "CANCELED"): _EXCHANGE,  # знайдено вже скасованим біржею (рішення 0027)
        ("OPEN", "PARTIALLY_FILLED"): _EXCHANGE,
        ("OPEN", "FILLED"): _EXCHANGE,
        ("OPEN", "PENDING_CANCEL"): _LOCAL,  # бот відправив скасування
        # Лише факт біржі: тайм-аут входу бот оформлює скасуванням через PENDING_CANCEL — інакше живий на біржі ордер
        # вибув би з активних, і новий вхід дав би подвійну позицію (рев'ю T3.1, рішення 0027).
        ("OPEN", "EXPIRED"): _EXCHANGE,
        ("OPEN", "CANCELED"): _EXCHANGE,  # скасовано біржею (рішення 0027)
        ("PARTIALLY_FILLED", "FILLED"): _EXCHANGE,
        ("PARTIALLY_FILLED", "PENDING_CANCEL"): _LOCAL,
        ("PARTIALLY_FILLED", "CANCELED"): _EXCHANGE,  # залишок скасовано біржею (рішення 0027)
        ("PENDING_CANCEL", "CANCELED"): _EXCHANGE,  # біржа підтвердила скасування
        ("PENDING_CANCEL", "FILLED"): _EXCHANGE,  # встиг виконатися до скасування
        ("PENDING_CANCEL", "PARTIALLY_FILLED"): _EXCHANGE,
    }
)
# Перший факт біржі про ордер: id ордера біржі обов'язковий — без нього звірка не зіставить ордер (ТЗ §11).
EXCHANGE_ID_EDGES: Final = frozenset(
    {
        ("SUBMITTING", "OPEN"),
        ("SUBMISSION_UNKNOWN", "OPEN"),
        ("SUBMISSION_UNKNOWN", "PARTIALLY_FILLED"),
        ("SUBMISSION_UNKNOWN", "FILLED"),
        ("SUBMISSION_UNKNOWN", "CANCELED"),
    }
)
ALLOWED_TRANSITIONS: Final[Mapping[str, frozenset[str]]] = MappingProxyType(
    {state: frozenset(target for origin, target in TRANSITION_SOURCES if origin == state) for state in ORDER_STATES}
)

_EXCHANGE_TARGETS: Final[Mapping[ExchangeOrderStatus, str | None]] = MappingProxyType(
    {
        ExchangeOrderStatus.NEW: "OPEN",
        ExchangeOrderStatus.UNTRIGGERED: "OPEN",
        ExchangeOrderStatus.TRIGGERED: "OPEN",
        ExchangeOrderStatus.PARTIALLY_FILLED: "PARTIALLY_FILLED",
        ExchangeOrderStatus.FILLED: "FILLED",
        ExchangeOrderStatus.CANCELED: "CANCELED",
        ExchangeOrderStatus.DEACTIVATED: "CANCELED",
        ExchangeOrderStatus.REJECTED: "REJECTED",
        # Статус, якого адаптер не знає: переходу немає, звірка — CRITICAL (T3.3, ТЗ §11.4).
        ExchangeOrderStatus.UNKNOWN: None,
    }
)


def _check_graph() -> None:
    """Граф узгоджений з таблицею станів БД. Порушення — помилка коду, а не стан ринку: модуль не імпортується."""
    for origin, target in TRANSITION_SOURCES:
        if origin not in ORDER_STATES or target not in ORDER_STATES:
            raise RuntimeError(f"стан {origin} → {target} не з ORDER_STATES")
        if origin in ORDER_TERMINAL_STATES:
            raise RuntimeError(f"з термінального {origin} переходів немає")
    for sources in TRANSITION_SOURCES.values():
        if not sources or not sources <= _ANY:
            raise RuntimeError("джерела переходу не з EVENT_SOURCES")
    if set(_EXCHANGE_TARGETS) != set(ExchangeOrderStatus):
        raise RuntimeError("не кожен статус біржі має мапінг")
    for edge in EXCHANGE_ID_EDGES:
        if not TRANSITION_SOURCES[edge] <= _EXCHANGE:
            raise RuntimeError("id ордера біржі приходить лише з подією біржі")


_check_graph()

# Відправку почато, а результат біржі ще невідомий: поки в бота є такий ордер, новий вхід не відправляється.
UNRESOLVED_SUBMISSION_STATES: Final = ("SUBMITTING", "SUBMISSION_UNKNOWN")
# Скільки старт входу чекає на блокування рядка бота (мс); довше — вхід не починається (`bot_locked`).
ENTRY_LOCK_TIMEOUT_MS: Final = 5_000
_LOCK_NOT_AVAILABLE: Final = "55P03"


class InvariantViolation(Exception):
    """Перехід чи джерело події поза графом ТЗ §7.1. Помилка інваріанта: бот не має робити вигляд, що все гаразд."""

    def __init__(self, message: str, *, from_state: str, to_state: str, source: str) -> None:
        super().__init__(message)
        self.from_state = from_state
        self.to_state = to_state
        self.source = source


class SubmissionBlocked(Exception):
    """Новий вхід не відправляється (рішення 0028, 0036): немає дійсного допуску RiskGate цього ордера
    (`reason="no_risk_permit"` / `"risk_permit_invalid"`), бот не `RUNNING` (`"bot_not_running"`), інший його ордер
    ще в `SUBMITTING` / `SUBMISSION_UNKNOWN` (`"unresolved_order"`, `blocking`), рядок бота заблоковано довше
    `ENTRY_LOCK_TIMEOUT_MS` (`"bot_locked"`) або акаунт не `NORMAL` / з активним Emergency Stop (`"risk_restricted"`,
    `"risk_halted"`, `"emergency_stop"`, `"risk_state_missing"`, `"risk_state_locked"`; T4.2).

    Стан ордера лишається `CREATED`, `place_order` викликати не можна. Виходи (`reduceOnly`) цим не блокуються.
    """

    def __init__(
        self, order_id: uuid.UUID | None, *, bot_id: uuid.UUID | None, blocking: tuple[uuid.UUID, ...], reason: str
    ) -> None:
        super().__init__(f"вхід {order_id} бота {bot_id} заблоковано: {reason}")
        self.order_id = order_id
        self.bot_id = bot_id
        self.blocking = blocking
        self.reason = reason


class OrderConflict(Exception):
    """OCC: стан або версія ордера вже не ті, з яких викликач рахував перехід. Перечитати і вирішити заново."""

    def __init__(self, order_id: uuid.UUID, *, state: str, version: int) -> None:
        super().__init__(f"ордер {order_id} уже в стані {state} (версія {version})")
        self.order_id = order_id
        self.state = state
        self.version = version


@dataclass(frozen=True, slots=True)
class NewOrder:
    """Новий ордер до відправки. Інваріанти походження (сигнал, режим, `reduce_only`) тримають CHECK-и БД."""

    account_id: uuid.UUID
    mode: str
    bot_id: uuid.UUID | None
    origin: str
    symbol: str
    side: str
    order_type: str
    reduce_only: bool
    qty: Decimal
    signal_id: uuid.UUID | None = None
    position_id: uuid.UUID | None = None
    price: Decimal | None = None
    time_in_force: str | None = None
    sl_price: Decimal | None = None
    tp_price: Decimal | None = None
    # Ознака виходу (`ORDER_EXIT_REASONS`): `TIME_STOP` — вихід за time-stop (b2 §6). Повтор виходу її переносить.
    # `MANUAL_CLOSE` — кнопка закриття (T6.2). Повтор виходу ознаку переносить, а `confirmed_audit_id` — ні.
    exit_reason: str | None = None
    confirmed_audit_id: int | None = None


@dataclass(frozen=True, slots=True)
class OrderRef:
    """Що викликач знає про ордер: з цих `state` і `version` рахується наступний перехід (OCC)."""

    id: uuid.UUID
    client_order_id: str | None
    state: str
    version: int


def check_transition(
    from_state: str,
    to_state: str,
    *,
    source: str,
    order_id: uuid.UUID | None = None,
    client_order_id: str | None = None,
) -> None:
    """Чи дозволений перехід і джерело події (ТЗ §7.1, рішення 0027). Ні — лог error і `InvariantViolation`."""
    problem: str | None = None
    if source not in EVENT_SOURCES:
        problem = f"невідоме джерело події {source!r}"
    elif from_state not in ORDER_STATES or to_state not in ORDER_STATES:
        problem = f"невідомий стан ордера {from_state!r} → {to_state!r}"
    elif to_state not in ALLOWED_TRANSITIONS[from_state]:
        problem = f"перехід {from_state} → {to_state} не дозволений графом ТЗ §7.1"
    elif source not in TRANSITION_SOURCES[(from_state, to_state)]:
        problem = f"джерело {source} не дозволене для {from_state} → {to_state}"
    if problem is None:
        return
    _LOG.error(
        "order_invariant_violation",
        from_state=from_state,
        to_state=to_state,
        source=source,
        order_id=None if order_id is None else str(order_id),
        client_order_id=client_order_id,
        problem=problem,
    )
    raise InvariantViolation(problem, from_state=from_state, to_state=to_state, source=source)


def exchange_target(status: ExchangeOrderStatus) -> str | None:
    """Стан, у який веде статус ордера біржі; `None` — статус невідомий, переходу немає."""
    return _EXCHANGE_TARGETS[status]


def truncated_exit_filled(row: Order, order: ExchangeOrder) -> bool:
    """`Filled` reduceOnly-виходу бота, `qty` якого біржа урізала до розміру позиції (Bybit, Testnet 2026-11-19, T3.7):
    fills ніколи не дійдуть до `qty` наміру, тож стан `FILLED` дає сам статус біржі — коли fills у БД уже не менші за
    урізану `qty` біржі (рішення 0035). `qty` наміру не змінюється (тригер БД). Одне правило для потоку (T3.5) і
    REST-звірки (T4.4/T4.5)."""
    return (
        order.status is ExchangeOrderStatus.FILLED
        and row.origin != "EXCHANGE"
        and row.reduce_only
        and order.reduce_only
        and order.qty < row.qty
        and row.filled_qty >= order.qty
    )


def _require_decimal(name: str, value: Decimal | None, *, optional: bool) -> None:
    if value is None and optional:
        return
    if type(value) is not Decimal or not value.is_finite() or value <= 0:
        raise ValueError(f"{name} має бути додатний скінченний Decimal")


def _json_default(value: object) -> str:
    if type(value) is Decimal and value.is_finite():
        return format(value, "f")
    raise TypeError(f"тип {type(value).__name__} не серіалізується")


def _payload(payload: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """`payload` події — JSON без втрат: `Decimal` → рядок. Перевіряється до будь-якого запису (рев'ю T3.1)."""
    if payload is None:
        return None
    if not isinstance(payload, Mapping):
        raise ValueError("payload має бути Mapping")
    try:
        text = json.dumps(dict(payload), default=_json_default, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"payload не серіалізується в JSON: {exc}") from exc
    loaded = json.loads(text)
    if not isinstance(loaded, dict):
        raise ValueError("payload має бути об'єктом JSON")
    return loaded


async def _insert_event(
    session: AsyncSession,
    *,
    order_id: uuid.UUID,
    from_state: str | None,
    to_state: str,
    source: str,
    reason: str | None,
    payload: dict[str, Any] | None,
    ts_ms: int,
) -> None:
    await session.execute(
        insert(OrderEvent).values(
            order_id=order_id,
            from_state=from_state,
            to_state=to_state,
            source=source,
            reason=reason,
            payload=payload,
            ts_ms=ts_ms,
        )
    )


async def create_order(
    session: AsyncSession, order: NewOrder, *, host_id: str, permit: EntryPermit | None = None
) -> OrderRef:
    """Новий ордер у `CREATED` з новим `clientOrderId` (`tb` + `HOST_ID` + uuid4 hex) і подією `None → CREATED`.

    Пише в сесію викликача і не комітить. Відправка — лише через `begin_submission`.

    **Вхід** (`reduce_only = False`) — лише з допуском `RiskGate` (`permit`, ТЗ §8.1, рішення 0036): без нього, з
    використаним, простроченим чи не тим допуском — `PermitError`, нічого не записано. Ордер звіряється з допуском
    дослівно (акаунт, бот, сигнал, символ, бік, кількість, SL, TP; ціна limit-входу не гірша за ціну входу допуску),
    допуск прив'язується до
    ордера, а рішення пишеться в `decision_log` (`RISK`, `APPROVE`) тим самим savepoint. Виходи допуску не мають
    (переданий виходу допуск ігнорується з логом error: вихід не блокується ніколи).

    `host_id` — `HOST_ID` цього комп'ютера з `Settings` (T3.6). Він має дорівнювати `allowed_host_id` акаунта ордера,
    інакше `InvariantViolation` і нічого не записано (ТЗ §6.4, AGENTS.md інваріант 13): акаунт торгує лише один
    комп'ютер — і входи, і виходи (виходи чужого акаунта веде його комп'ютер).
    """
    if type(order) is not NewOrder:
        raise ValueError("order має бути NewOrder")
    _require_decimal("qty", order.qty, optional=False)
    for name in ("price", "sl_price", "tp_price"):
        _require_decimal(name, getattr(order, name), optional=True)
    if order.reduce_only:
        if permit is not None:
            # Помилка викликача, але вихід не блокується ніколи (інваріант 5): допуск ігнорується.
            _LOG.error("exit_with_risk_permit_ignored", bot_id=None if order.bot_id is None else str(order.bot_id))
            permit = None
    else:
        _require_entry_permit(order, permit)
    await _require_account_host(session, order.account_id, host_id, to_state="CREATED", source="LOCAL")
    client_order_id = new_client_order_id(host_id)
    now = now_ms()
    # Ордер і його перша подія — одне ціле: savepoint відкочує обидва, якщо друга вставка впала.
    async with session.begin_nested():
        order_id = await _insert_order(session, order, client_order_id=client_order_id, now=now)
        await _insert_event(
            session,
            order_id=order_id,
            from_state=None,
            to_state="CREATED",
            source="LOCAL",
            reason=None,
            payload=None,
            ts_ms=now,
        )
        if permit is not None and order.bot_id is not None:
            await _insert_approval(session, order, permit, order_id=order_id, ts_ms=now)
    if permit is not None:
        permit.bind(order_id)
    _LOG.info(
        "order_created",
        order_id=str(order_id),
        client_order_id=client_order_id,
        bot_id=None if order.bot_id is None else str(order.bot_id),
        symbol=order.symbol,
        origin=order.origin,
        reduce_only=order.reduce_only,
    )
    return OrderRef(id=order_id, client_order_id=client_order_id, state="CREATED", version=1)


def _require_entry_permit(order: NewOrder, permit: EntryPermit | None) -> None:
    """Вхід без дійсного допуску RiskGate або не той, що дозволено, — `PermitError` (рішення 0036)."""
    if permit is None:
        _LOG.error("entry_without_risk_permit", bot_id=None if order.bot_id is None else str(order.bot_id))
        raise PermitError("вхід без допуску RiskGate не створюється")
    if not isinstance(permit, EntryPermit):
        raise PermitError("допуск має бути EntryPermit")
    permit.require_usable()
    if permit.bound_order_id is not None:
        raise PermitError("допуск уже використано для іншого ордера")
    side = "BUY" if permit.side is PositionSide.LONG else "SELL"
    expected: dict[str, object] = {
        "account_id": permit.account_id,
        "bot_id": permit.bot_id,
        "signal_id": permit.signal_id,
        "symbol": permit.symbol,
        "side": side,
        "qty": permit.qty,
        "sl_price": permit.stop_price,
        "tp_price": permit.take_profit_price,
    }
    mismatched = sorted(name for name, value in expected.items() if getattr(order, name) != value)
    if order.origin == "BOT" and permit.signal_id is None:
        mismatched.append("origin")
    # Limit-вхід не гірший за ціну, з якої gate рахував ризик: лонг — не вище, шорт — не нижче.
    if order.price is not None and (
        (side == "BUY" and order.price > permit.entry_price) or (side == "SELL" and order.price < permit.entry_price)
    ):
        mismatched.append("price")
    if order.origin != "BOT" and permit.signal_id is not None:
        mismatched.append("origin")
    if mismatched:
        _LOG.error(
            "entry_permit_mismatch", fields=mismatched, bot_id=None if order.bot_id is None else str(order.bot_id)
        )
        raise PermitError(f"ордер не збігається з допуском RiskGate: {', '.join(mismatched)}")


async def _insert_approval(
    session: AsyncSession, order: NewOrder, permit: EntryPermit, *, order_id: uuid.UUID, ts_ms: int
) -> None:
    await session.execute(
        insert(DecisionLog).values(
            bot_id=order.bot_id,
            signal_id=order.signal_id,
            order_id=order_id,
            stage="RISK",
            decision="APPROVE",
            reason_code=None,
            details={
                "qty": format(permit.qty, "f"),
                "entry_price": format(permit.entry_price, "f"),
                "stop_price": None if permit.stop_price is None else format(permit.stop_price, "f"),
                "take_profit_price": None
                if permit.take_profit_price is None
                else format(permit.take_profit_price, "f"),
                "leverage": format(permit.leverage, "f"),
                "risk_usd": format(permit.risk_usd, "f"),
                # Знаменник R закритої угоди для коридору результатів (ТЗ §5.7, T5.8, рішення 0049).
                "loss_per_unit": format(permit.loss_per_unit, "f"),
                "risk_config_version": permit.risk_config_version,
                "decided_at_ms": permit.decided_at_ms,
            },
            ts_ms=ts_ms,
        )
    )


async def _insert_order(session: AsyncSession, order: NewOrder, *, client_order_id: str, now: int) -> uuid.UUID:
    inserted: uuid.UUID = (
        await session.execute(
            insert(Order)
            .values(
                account_id=order.account_id,
                mode=order.mode,
                bot_id=order.bot_id,
                origin=order.origin,
                signal_id=order.signal_id,
                position_id=order.position_id,
                client_order_id=client_order_id,
                symbol=order.symbol,
                side=order.side,
                order_type=order.order_type,
                reduce_only=order.reduce_only,
                time_in_force=order.time_in_force,
                qty=order.qty,
                price=order.price,
                sl_price=order.sl_price,
                tp_price=order.tp_price,
                exit_reason=order.exit_reason,
                confirmed_audit_id=order.confirmed_audit_id,
                state="CREATED",
                version=1,
                created_at_ms=now,
                updated_at_ms=now,
            )
            .returning(Order.id)
        )
    ).scalar_one()
    return inserted


async def transition_order(
    session: AsyncSession,
    ref: OrderRef,
    to_state: str,
    *,
    source: str,
    reason: str | None = None,
    payload: Mapping[str, Any] | None = None,
    exchange_order_id: str | None = None,
    reject_code: str | None = None,
    reject_reason: str | None = None,
) -> OrderRef:
    """Перехід `ref.state → to_state` з OCC і подією в `order_events` у сесії викликача (коміт — за викликачем).

    Недозволений перехід чи джерело — `InvariantViolation` до будь-якого запису. Стан чи версія вже інші —
    `OrderConflict` без запису. `reject_code` — рівно для `→ REJECTED` (ТЗ §7.1: код помилки зберігається).
    `exchange_order_id` — лише з подією біржі й обов'язковий на першому факті біржі (`EXCHANGE_ID_EDGES`).
    `ref.client_order_id` має бути саме цього ордера (інакше `ValueError`): write-ahead і відправка — з одним id.
    `payload` перевіряється до запису (`Decimal` → рядок). UPDATE і подія — в одному savepoint: падіння запису події
    відкочує й новий стан, а сесія лишається придатною.
    """
    if type(ref) is not OrderRef:
        raise ValueError("ref має бути OrderRef")
    check_transition(ref.state, to_state, source=source, order_id=ref.id, client_order_id=ref.client_order_id)
    rejected = to_state == "REJECTED"
    if rejected != (isinstance(reject_code, str) and reject_code != ""):
        raise ValueError("reject_code обов'язковий рівно для переходу в REJECTED")
    if reject_reason is not None and not rejected:
        raise ValueError("reject_reason — лише для переходу в REJECTED")
    if exchange_order_id is not None:
        if not isinstance(exchange_order_id, str) or exchange_order_id == "":
            raise ValueError("exchange_order_id має бути непорожнім рядком")
        if source not in _EXCHANGE:
            raise ValueError("exchange_order_id — лише з подією біржі (WS/REST)")
    elif (ref.state, to_state) in EXCHANGE_ID_EDGES:
        raise ValueError(f"exchange_order_id обов'язковий для першого факту біржі {ref.state} → {to_state}")
    event_payload = _payload(payload)
    now = now_ms()
    values: dict[str, Any] = {"state": to_state, "version": Order.version + 1, "updated_at_ms": now}
    if to_state == "SUBMITTING":
        values["submitted_at_ms"] = now
    if exchange_order_id is not None:
        # Змінити вже записаний id не дасть тригер `ctb_orders_guard()` (ідентичність ордера незмінна).
        values["exchange_order_id"] = exchange_order_id
    if rejected:
        values["reject_code"] = reject_code
        values["reject_reason"] = reject_reason
    async with session.begin_nested():
        row = (
            await session.execute(
                update(Order)
                .where(
                    Order.id == ref.id,
                    Order.version == ref.version,
                    Order.state == ref.state,
                    Order.client_order_id.is_not_distinct_from(ref.client_order_id),
                )
                .values(**values)
                .returning(Order.version, Order.bot_id, Order.symbol)
                .execution_options(synchronize_session=False)
            )
        ).one_or_none()
        if row is None:
            await _refuse_stale(session, ref, to_state=to_state, source=source)
        await _insert_event(
            session,
            order_id=ref.id,
            from_state=ref.state,
            to_state=to_state,
            source=source,
            reason=reason,
            payload=event_payload,
            ts_ms=now,
        )
    _LOG.info(
        "order_transition",
        order_id=str(ref.id),
        client_order_id=ref.client_order_id,
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
        from_state=ref.state,
        to_state=to_state,
        source=source,
        reason=reason,
    )
    return OrderRef(id=ref.id, client_order_id=ref.client_order_id, state=to_state, version=int(row.version))


async def _refuse_stale(session: AsyncSession, ref: OrderRef, *, to_state: str, source: str) -> NoReturn:
    """UPDATE не знайшов рядка з цими `version`/`state`/`clientOrderId`: розібратись чому і відмовити (завжди кидає)."""
    current = (
        await session.execute(select(Order.state, Order.version, Order.client_order_id).where(Order.id == ref.id))
    ).one_or_none()
    context = {"order_id": str(ref.id), "client_order_id": ref.client_order_id, "to_state": to_state, "source": source}
    if current is None:
        _LOG.error("order_not_found", **context)
        raise LookupError(f"ордера {ref.id} немає")
    if current.client_order_id != ref.client_order_id:
        _LOG.error("order_ref_mismatch", stored_client_order_id=current.client_order_id, **context)
        raise ValueError("clientOrderId у ref не цього ордера")
    _LOG.warning(
        "order_version_conflict",
        expected_state=ref.state,
        expected_version=ref.version,
        state=current.state,
        version=current.version,
        **context,
    )
    raise OrderConflict(ref.id, state=current.state, version=current.version)


async def check_entry_allowed(session: AsyncSession, bot_id: uuid.UUID, *, order_id: uuid.UUID | None = None) -> None:
    """Чи можна починати новий вхід бота (ТЗ §6.1, §7.2 крок 1, рішення 0028); ні — `SubmissionBlocked`.

    Рядок бота береться `FOR NO KEY UPDATE` у транзакції викликача: два старти входу одного бота йдуть по черзі, а
    вставки, що лише посилаються на бота (сигнали, журнал), не чекають. Очікування блокування обмежене
    `ENTRY_LOCK_TIMEOUT_MS` (у savepoint, транзакція викликача не обривається): довше — вхід не починається
    (`reason="bot_locked"`), бо застарілий вхід небезпечніший за пропущений. Вхід дозволено, лише коли бот `RUNNING` і
    в нього немає інших ордерів у `SUBMITTING` / `SUBMISSION_UNKNOWN`. Викликач (цикл бота, T5.2) робить цю перевірку
    до `create_order` входу; `begin_submission` повторює її як другий рубіж.
    """
    try:
        async with session.begin_nested():
            previous = (await session.execute(text("SELECT current_setting('lock_timeout')"))).scalar_one()
            await session.execute(text(f"SET LOCAL lock_timeout = {ENTRY_LOCK_TIMEOUT_MS}"))
            status = (
                await session.execute(select(Bot.status).where(Bot.id == bot_id).with_for_update(key_share=True))
            ).scalar_one_or_none()
            # Налаштування транзакції викликача (цикл бота, T5.2) — як було.
            await session.execute(text("SELECT set_config('lock_timeout', :value, true)"), {"value": previous})
    except DBAPIError as exc:
        if getattr(exc.orig, "sqlstate", None) != _LOCK_NOT_AVAILABLE:
            raise
        _LOG.warning(
            "entry_blocked",
            order_id=None if order_id is None else str(order_id),
            bot_id=str(bot_id),
            reason="bot_locked",
        )
        raise SubmissionBlocked(order_id, bot_id=bot_id, blocking=(), reason="bot_locked") from None
    if status is None:
        raise LookupError(f"бота {bot_id} немає")
    query = select(Order.id).where(Order.bot_id == bot_id, Order.state.in_(UNRESOLVED_SUBMISSION_STATES))
    if order_id is not None:
        query = query.where(Order.id != order_id)
    blocking = tuple((await session.execute(query)).scalars().all())
    if status == "RUNNING" and not blocking:
        return
    reason = "bot_not_running" if status != "RUNNING" else "unresolved_order"
    _LOG.warning(
        "entry_blocked",
        order_id=None if order_id is None else str(order_id),
        bot_id=str(bot_id),
        bot_status=status,
        blocking=[str(item) for item in blocking],
        reason=reason,
    )
    raise SubmissionBlocked(order_id, bot_id=bot_id, blocking=blocking, reason=reason)


async def record_exchange_order_id(session: AsyncSession, ref: OrderRef, exchange_order_id: str) -> OrderRef:
    """Записати id ордера біржі, побаченого під час розв'язання `SUBMISSION_UNKNOWN`, без зміни стану (рішення 0028).

    Факт «ордер бачили на біржі» має пережити виклик і рестарт: такий ордер уже ніколи не стає «не знайдено →
    `REJECTED`» (history Bybit запізнюється, кеш realtime очищається). Лише для `SUBMISSION_UNKNOWN` і лише коли id
    ще не записаний; OCC за `version`/`state`/`clientOrderId` (програна гонка — `OrderConflict`). Подія в
    `order_events` не пишеться — це не перехід; лог `order_seen_on_exchange`. Коміт — за викликачем.
    """
    if type(ref) is not OrderRef or ref.state != "SUBMISSION_UNKNOWN":
        raise ValueError("id біржі без переходу записується лише для SUBMISSION_UNKNOWN")
    if not isinstance(exchange_order_id, str) or exchange_order_id == "":
        raise ValueError("exchange_order_id має бути непорожнім рядком")
    async with session.begin_nested():
        row = (
            await session.execute(
                update(Order)
                .where(
                    Order.id == ref.id,
                    Order.version == ref.version,
                    Order.state == ref.state,
                    Order.client_order_id.is_not_distinct_from(ref.client_order_id),
                    Order.exchange_order_id.is_(None),
                )
                .values(exchange_order_id=exchange_order_id, version=Order.version + 1, updated_at_ms=now_ms())
                .returning(Order.version, Order.bot_id, Order.symbol)
                .execution_options(synchronize_session=False)
            )
        ).one_or_none()
        if row is None:
            await _refuse_stale(session, ref, to_state=ref.state, source="REST")
    _LOG.info(
        "order_seen_on_exchange",
        order_id=str(ref.id),
        client_order_id=ref.client_order_id,
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
        exchange_order_id=exchange_order_id,
    )
    return OrderRef(id=ref.id, client_order_id=ref.client_order_id, state=ref.state, version=int(row.version))


async def link_position(session: AsyncSession, *, order_id: uuid.UUID, position_id: uuid.UUID) -> bool:
    """Прив'язати ордер до позиції (`orders.position_id`, T4.3): вхід — у транзакції PPM, що створює чи оновлює
    позицію (Б1 §6.2); ордер біржі (`EXCHANGE`) — до відкритої позиції символу.

    Ідемпотентно: вже прив'язаний до тієї самої позиції — `False` без запису; до іншої — `InvariantViolation` (ордер не
    може належати двом позиціям). Акаунт, режим і сама позиція — складений FK `(position_id, account_id, mode)`.
    Це не перехід стану: `version` не змінюється (переходу в польоті не треба повторюватися), подія не пишеться;
    лог `order_position_linked`. Коміт — за викликачем.
    """
    async with session.begin_nested():
        row = (
            await session.execute(
                update(Order)
                .where(Order.id == order_id, Order.position_id.is_(None))
                .values(position_id=position_id, updated_at_ms=now_ms())
                .returning(Order.bot_id, Order.symbol, Order.client_order_id)
                .execution_options(synchronize_session=False)
            )
        ).one_or_none()
    if row is None:
        current = (await session.execute(select(Order.position_id).where(Order.id == order_id))).one_or_none()
        if current is None:
            raise LookupError(f"ордера {order_id} немає")
        if current.position_id == position_id:
            return False
        raise InvariantViolation(
            f"ордер {order_id} уже належить позиції {current.position_id}, не {position_id}",
            from_state="",
            to_state="",
            source="LOCAL",
        )
    _LOG.info(
        "order_position_linked",
        order_id=str(order_id),
        position_id=str(position_id),
        client_order_id=row.client_order_id,
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
    )
    return True


async def _require_account_host(
    session: AsyncSession, account_id: uuid.UUID, host_id: str, *, to_state: str, source: str
) -> None:
    """`host_id` = `allowed_host_id` акаунта, інакше `InvariantViolation` (ТЗ §6.4, AGENTS.md інваріант 13)."""
    allowed_host = await session.scalar(select(ExchangeAccount.allowed_host_id).where(ExchangeAccount.id == account_id))
    if allowed_host is None:
        raise InvariantViolation(
            f"акаунт {account_id} не знайдено: ордер не записано", from_state="", to_state=to_state, source=source
        )
    if allowed_host != host_id:
        raise InvariantViolation(
            f"HOST_ID {host_id!r} ≠ allowed_host_id {allowed_host!r} акаунта {account_id}: ордер не записано",
            from_state="",
            to_state=to_state,
            source=source,
        )


@dataclass(frozen=True, slots=True)
class OrphanOrderImport:
    """Ордер біржі з нашим `clientOrderId` (`tb` + наш `HOST_ID`), якого немає в БД (ТЗ §11.4 рядок 1; T4.4).

    `order` — факт біржі (`fetch_open_orders` / `fetch_order_by_client_id`). `bot_id` — активний бот акаунта на символі
    ордера або `None` (рішення власника 2026-11-24: вхід-сирота з ботом усиновлює PPM, без бота — невідома позиція).
    """

    account_id: uuid.UUID
    mode: str
    bot_id: uuid.UUID | None
    order: ExchangeOrder


async def import_orphan_order(
    session: AsyncSession,
    orphan: OrphanOrderImport,
    *,
    host_id: str,
    source: str,
    reason: str,
    payload: Mapping[str, Any] | None = None,
) -> OrderRef:
    """Записати ордер-сироту (`origin = 'ORPHAN'`) у стані, в який веде його статус біржі (`exchange_target`), з
    подією `None → стан` від біржі (`WS`/`REST`). Сесія й коміт — викликача; ордер і подія — в одному savepoint.

    - `clientOrderId` має бути точно нашого формату й з **нашим** `HOST_ID` (`host_id` = `allowed_host_id` акаунта):
      ручний або неточного формату — `ValueError`, чужого комп'ютера — `InvariantViolation` (такий ордер не чіпають,
      ТЗ §11.4 рядок 2). Статус біржі `UNKNOWN` — `ValueError` (звірка — CRITICAL).
    - `bot_id`, якщо задано, — бот того самого акаунта й символу, не `STOPPED`, інакше `InvariantViolation`.
    - `filled_qty` = 0: кеш і стан далі ведуть fills (`record_fill` знаходить ордер за `clientOrderId`), бо PnL і
      розмір — лише з `fills` (AGENTS.md інваріант 8). Ціна — лише для `LIMIT` (як `import_exchange_order`).
    - Ордер на біржі вже існує: на біржу він не відправляється (CHECK `imported_not_submittable`), сигналу не має.
    - Повторний імпорт того самого ордера — `IntegrityError` (`client_order_id UNIQUE`).
    """
    if type(orphan) is not OrphanOrderImport or type(orphan.order) is not ExchangeOrder:
        raise ValueError("orphan має бути OrphanOrderImport з app.exchange.types.Order")
    order = orphan.order
    if source not in _EXCHANGE:
        raise ValueError("сирота імпортується лише з подією біржі (WS/REST)")
    target = exchange_target(order.status)
    if target is None:
        raise ValueError(f"статус біржі {order.status.value} невідомий: стан ордера не визначити (UNKNOWN)")
    if client_order_id_origin(order.client_order_id) is not ClientOrderIdOrigin.BOT:
        raise ValueError(f"clientOrderId {order.client_order_id!r} не нашого формату: це не сирота бота")
    order_host = client_order_host_id(order.client_order_id)
    if order_host != host_id:
        raise InvariantViolation(
            f"ордер {order.client_order_id} іншого комп'ютера ({order_host!r} ≠ {host_id!r}): не імпортується",
            from_state="",
            to_state=target,
            source=source,
        )
    await _require_account_host(session, orphan.account_id, host_id, to_state=target, source=source)
    if orphan.bot_id is not None:
        bot = (
            await session.execute(select(Bot.account_id, Bot.symbol, Bot.status).where(Bot.id == orphan.bot_id))
        ).one_or_none()
        if bot is None or bot.account_id != orphan.account_id or bot.symbol != order.symbol or bot.status == "STOPPED":
            raise InvariantViolation(
                f"бот {orphan.bot_id} не може вести сироту {order.client_order_id} ({order.symbol}): потрібен "
                "активний бот того самого акаунта й символу",
                from_state="",
                to_state=target,
                source=source,
            )
    price = order.price if order.order_type is OrderType.LIMIT else None
    event_payload = _payload(
        {
            "exchange_status": order.status.value,
            "exchange_filled_qty": order.filled_qty,
            **(payload or {}),
        }
    )
    now = now_ms()
    async with session.begin_nested():
        order_id: uuid.UUID = (
            await session.execute(
                insert(Order)
                .values(
                    account_id=orphan.account_id,
                    mode=orphan.mode,
                    bot_id=orphan.bot_id,
                    origin="ORPHAN",
                    position_id=None,
                    client_order_id=order.client_order_id,
                    exchange_order_id=order.exchange_order_id,
                    symbol=order.symbol,
                    side=order.side.value,
                    order_type=order.order_type.value,
                    reduce_only=order.reduce_only,
                    time_in_force=None if order.time_in_force is None else order.time_in_force.value,
                    qty=order.qty,
                    price=price,
                    state=target,
                    reject_reason=order.reject_reason if target == "REJECTED" else None,
                    version=1,
                    created_at_ms=now,
                    updated_at_ms=now,
                )
                .returning(Order.id)
            )
        ).scalar_one()
        await _insert_event(
            session,
            order_id=order_id,
            from_state=None,
            to_state=target,
            source=source,
            reason=reason,
            payload=event_payload,
            ts_ms=now,
        )
    _LOG.warning(
        "orphan_order_imported",
        order_id=str(order_id),
        client_order_id=order.client_order_id,
        exchange_order_id=order.exchange_order_id,
        bot_id=None if orphan.bot_id is None else str(orphan.bot_id),
        symbol=order.symbol,
        side=order.side.value,
        reduce_only=order.reduce_only,
        state=target,
        source=source,
        reason=reason,
    )
    return OrderRef(id=order_id, client_order_id=order.client_order_id, state=target, version=1)


@dataclass(frozen=True, slots=True)
class ExchangeOrderImport:
    """Ордер, створений біржею без нашого `clientOrderId` і відомий лише з першого fill (T0.4, ТЗ §15).

    `qty` — виконана кількість першого fill (далі лише зростає, `sync_filled_qty`); `bot_id` — активний бот акаунта на
    символі або `None`; `price` — лише для `LIMIT` (CHECK `limit_has_price`).
    """

    account_id: uuid.UUID
    mode: str
    bot_id: uuid.UUID | None
    position_id: uuid.UUID | None
    symbol: str
    side: str
    order_type: str
    reduce_only: bool
    qty: Decimal
    exchange_order_id: str
    price: Decimal | None = None


async def import_exchange_order(
    session: AsyncSession,
    order: ExchangeOrderImport,
    *,
    source: str,
    reason: str,
    payload: Mapping[str, Any] | None = None,
) -> OrderRef:
    """Записати ордер біржі (`origin = 'EXCHANGE'`, без `clientOrderId`) одразу в `FILLED` з подією `None → FILLED`.

    Біржа вже його виконала (хоча б частково): машина станів ним не керує, на біржу він не відправляється (CHECK
    `imported_not_submittable`), а `qty` — кількість, відома з fills. Джерело — лише біржа (`WS`/`REST`). Сесія й
    коміт — викликача; ордер і подія — в одному savepoint.
    """
    if type(order) is not ExchangeOrderImport:
        raise ValueError("order має бути ExchangeOrderImport")
    if source not in _EXCHANGE:
        raise ValueError("ордер біржі імпортується лише з подією біржі (WS/REST)")
    _require_decimal("qty", order.qty, optional=False)
    _require_decimal("price", order.price, optional=True)
    if not isinstance(order.exchange_order_id, str) or order.exchange_order_id == "":
        raise ValueError("exchange_order_id має бути непорожнім рядком")
    event_payload = _payload(payload)
    now = now_ms()
    async with session.begin_nested():
        order_id: uuid.UUID = (
            await session.execute(
                insert(Order)
                .values(
                    account_id=order.account_id,
                    mode=order.mode,
                    bot_id=order.bot_id,
                    origin="EXCHANGE",
                    position_id=order.position_id,
                    client_order_id=None,
                    exchange_order_id=order.exchange_order_id,
                    symbol=order.symbol,
                    side=order.side,
                    order_type=order.order_type,
                    reduce_only=order.reduce_only,
                    qty=order.qty,
                    price=order.price,
                    state="FILLED",
                    version=1,
                    created_at_ms=now,
                    updated_at_ms=now,
                )
                .returning(Order.id)
            )
        ).scalar_one()
        await _insert_event(
            session,
            order_id=order_id,
            from_state=None,
            to_state="FILLED",
            source=source,
            reason=reason,
            payload=event_payload,
            ts_ms=now,
        )
    _LOG.warning(
        "exchange_order_imported",
        order_id=str(order_id),
        exchange_order_id=order.exchange_order_id,
        bot_id=None if order.bot_id is None else str(order.bot_id),
        symbol=order.symbol,
        side=order.side,
        reduce_only=order.reduce_only,
        source=source,
        reason=reason,
    )
    return OrderRef(id=order_id, client_order_id=None, state="FILLED", version=1)


class FillOverflow(Exception):
    """Сума fills ордера бота більша за його `qty`: дані біржі суперечать ордеру. Кеш не пишеться (CRITICAL)."""

    def __init__(self, order_id: uuid.UUID, *, qty: Decimal, filled: Decimal) -> None:
        super().__init__(f"fills ордера {order_id} ({filled}) більші за qty ({qty})")
        self.order_id = order_id
        self.qty = qty
        self.filled = filled


@dataclass(frozen=True, slots=True)
class FilledQty:
    """Кеш після `sync_filled_qty`: стан і версія (для переходу від fill), `qty`, `filled_qty`."""

    ref: OrderRef
    qty: Decimal
    filled_qty: Decimal
    origin: str
    exchange_order_id: str | None


async def sync_filled_qty(session: AsyncSession, order_id: uuid.UUID) -> FilledQty:
    """Перерахувати кеш `filled_qty` = сума `fills.qty` ордера (ТЗ §7.2: усе — лише з fills); для `EXCHANGE` — ще й
    `qty = max(qty, filled_qty)` (кількість ордера біржі відома лише з виконань і лише зростає, тригер
    `ctb_orders_guard()`).

    Це кеш, а не перехід: стан і `version` не змінюються, подія не пишеться (OCC переходів не ламається від пізнього
    fill). Сума fills ордера бота, більша за його `qty`, — `FillOverflow` до запису (CRITICAL у викликача).
    Викликач тримає рядок ордера заблокованим (`FOR UPDATE`) від вставки fill: тоді сума в цьому запиті бачить усі
    закомічені fills конкурентних транзакцій (READ COMMITTED — новий знімок на кожен запит).
    """
    total = (
        await session.execute(select(func.coalesce(func.sum(Fill.qty), 0)).where(Fill.order_id == order_id))
    ).scalar_one()
    filled = Decimal(total)
    row = (
        await session.execute(
            select(Order.qty, Order.origin, Order.state, Order.version, Order.client_order_id).where(
                Order.id == order_id
            )
        )
    ).one_or_none()
    if row is None:
        raise LookupError(f"ордера {order_id} немає")
    qty = max(row.qty, filled) if row.origin == "EXCHANGE" else row.qty
    if filled > qty:
        _LOG.critical("fill_overflow", order_id=str(order_id), qty=str(row.qty), filled_qty=str(filled))
        raise FillOverflow(order_id, qty=row.qty, filled=filled)
    updated = (
        await session.execute(
            update(Order)
            .where(Order.id == order_id)
            .values(filled_qty=filled, qty=qty, updated_at_ms=now_ms())
            .returning(Order.state, Order.version, Order.client_order_id, Order.exchange_order_id)
            .execution_options(synchronize_session=False)
        )
    ).one()
    ref = OrderRef(
        id=order_id, client_order_id=updated.client_order_id, state=updated.state, version=int(updated.version)
    )
    return FilledQty(
        ref=ref, qty=qty, filled_qty=filled, origin=row.origin, exchange_order_id=updated.exchange_order_id
    )


async def begin_submission(
    sessions: async_sessionmaker[AsyncSession], ref: OrderRef, *, permit: EntryPermit | None = None
) -> OrderRef:
    """Write-ahead (ТЗ §7.2): `CREATED → SUBMITTING` у власній транзакції, закомічений до повернення.

    Мережевий виклик `place_order` — лише після цього і поза транзакцією. Падіння між комітом і викликом лишає
    в БД `SUBMITTING`: відправка могла відбутися, і розв'язання йде як `SUBMISSION_UNKNOWN` (T3.3).
    **Будь-який виняток звідси — `place_order` не викликати**: write-ahead не відбувся.

    Нова сесія з фабрики — окреме з'єднання. Якщо той самий корутин тримає інше з'єднання з незакоміченим UPDATE
    цього ордера, виклик чекатиме на блокування без кінця (PostgreSQL не бачить циклу): такого не робити.
    Ізоляція — READ COMMITTED (як у проєкті): програна гонка — `OrderConflict`; під REPEATABLE READ / SERIALIZABLE
    вона прийшла б як помилка серіалізації 40001.

    Вхід (`reduce_only = False`) — лише з допуском RiskGate цього ордера (`permit`, рішення 0036): немає допуску
    (зокрема після рестарту — він живе лише в пам'яті процесу) — `SubmissionBlocked("no_risk_permit")`, допуск
    прострочений, використаний або іншого ордера — `SubmissionBlocked("risk_permit_invalid")`. Далі для входу бота —
    `check_entry_allowed` у тій самій транзакції: бот не `RUNNING` або в нього є інший ордер у `SUBMITTING` /
    `SUBMISSION_UNKNOWN` — `SubmissionBlocked`; так само, коли акаунт не `NORMAL` чи в нього активний Emergency Stop
    (`system_state` `FOR SHARE`, T4.2). Стан лишається `CREATED` (викликач закриває його
    `CREATED → REJECTED`, `NOT_SENT`; рішення 0028). Після коміту `SUBMITTING` допуск гаситься (`consume`) і
    звільняє лок входів акаунта до `place_order`. Вихід не блокується: `reduceOnly` не відкриває позицію.
    """
    if type(ref) is not OrderRef or ref.client_order_id is None:
        raise ValueError("відправляється лише ордер бота з clientOrderId")
    async with sessions() as session, session.begin():
        order = (
            await session.execute(select(Order.bot_id, Order.reduce_only, Order.account_id).where(Order.id == ref.id))
        ).one_or_none()
        entry = order is not None and not order.reduce_only
        if order is not None and entry:
            _check_submission_permit(ref, order.bot_id, permit)
            if order.bot_id is not None:
                await check_entry_allowed(session, order.bot_id, order_id=ref.id)
            await _check_account_risk(session, ref, order.account_id, order.bot_id)
            # Очікування рядків бота й акаунта могло з'їсти термін допуску: перевірити ще раз перед записом.
            _check_submission_permit(ref, order.bot_id, permit)
        elif permit is not None:
            # Вихід не блокується ніколи (інваріант 5): зайвий допуск — помилка викликача, лише лог.
            _LOG.error("exit_with_risk_permit_ignored", order_id=str(ref.id))
            permit = None
        submitting = await transition_order(session, ref, "SUBMITTING", source="LOCAL", reason="write_ahead")
    if entry and permit is not None:
        permit.consume()
    return submitting


async def _check_account_risk(
    session: AsyncSession, ref: OrderRef, account_id: uuid.UUID, bot_id: uuid.UUID | None
) -> None:
    """Статус Risk Engine акаунта в транзакції write-ahead входу (T4.2, рев'ю): `system_state` — `FOR SHARE`.

    Монітор лімітів пише `HALTED` / `RESTRICTED` і запуск Emergency Stop під `FOR UPDATE` того самого рядка, тож
    вони серіалізуються: або вхід бачить новий статус і не стає `SUBMITTING` (`SubmissionBlocked`, `NOT_SENT`), або
    `SUBMITTING` закомічено раніше — і Emergency Stop бачить цей вхід (Б1 §6.4, крок 6). Без цього вхід, допущений
    gate за мить до `HALTED`, вистрілив би вже після нього. Немає рядка — теж блок (fail-closed). Порядок локів —
    рядок бота (`check_entry_allowed`), потім `system_state` (Б1 §8); очікування обмежене `ENTRY_LOCK_TIMEOUT_MS`
    (довше — `risk_state_locked`).
    """
    try:
        async with session.begin_nested():
            previous = (await session.execute(text("SELECT current_setting('lock_timeout')"))).scalar_one()
            await session.execute(text(f"SET LOCAL lock_timeout = {ENTRY_LOCK_TIMEOUT_MS}"))
            state = (
                await session.execute(
                    select(SystemState.risk_status, SystemState.emergency_run_id)
                    .where(SystemState.account_id == account_id)
                    .with_for_update(read=True)
                )
            ).one_or_none()
            await session.execute(text("SELECT set_config('lock_timeout', :value, true)"), {"value": previous})
    except DBAPIError as exc:
        if getattr(exc.orig, "sqlstate", None) != _LOCK_NOT_AVAILABLE:
            raise
        # Рядок акаунта довго під записом монітора чи Emergency Stop: застарілий вхід небезпечніший за пропущений.
        state = None
        reason = "risk_state_locked"
        _LOG.warning("entry_blocked", order_id=str(ref.id), account_id=str(account_id), reason=reason)
        raise SubmissionBlocked(ref.id, bot_id=bot_id, blocking=(), reason=reason) from None
    if state is None:
        reason = "risk_state_missing"
    elif state.emergency_run_id is not None:
        reason = "emergency_stop"
    elif state.risk_status != "NORMAL":
        reason = "risk_" + state.risk_status.lower()
    else:
        return
    _LOG.warning(
        "entry_blocked",
        order_id=str(ref.id),
        bot_id=None if bot_id is None else str(bot_id),
        account_id=str(account_id),
        reason=reason,
    )
    raise SubmissionBlocked(ref.id, bot_id=bot_id, blocking=(), reason=reason)


def _check_submission_permit(ref: OrderRef, bot_id: uuid.UUID | None, permit: EntryPermit | None) -> None:
    reason: str | None = None
    if permit is None:
        reason = "no_risk_permit"
    else:
        try:
            permit.check_order(ref.id)
        except PermitError:
            reason = "risk_permit_invalid"
    if reason is None:
        return
    _LOG.warning("entry_blocked", order_id=str(ref.id), bot_id=None if bot_id is None else str(bot_id), reason=reason)
    raise SubmissionBlocked(ref.id, bot_id=bot_id, blocking=(), reason=reason)


def is_time_stop_conflict(exc: BaseException) -> bool:
    """Чи це друга вставка живого time-stop-виходу тієї самої позиції (`TIME_STOP_INDEX`): інший вихід за часом уже
    в дорозі, новий не потрібен. Інше порушення цілісності — не гонка, а помилка (не гасити)."""
    if not isinstance(exc, IntegrityError):
        return False
    orig = exc.orig
    if orig is None or getattr(orig, "sqlstate", None) != _UNIQUE_VIOLATION:
        return False
    return getattr(orig.__cause__, "constraint_name", None) == TIME_STOP_INDEX
