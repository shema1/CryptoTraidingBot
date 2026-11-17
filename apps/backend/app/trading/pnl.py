"""Позиція, середня ціна, комісії й PnL — лише з fills (ТЗ §7.2, §15; T3.4). Чисті функції, без БД і мережі.

One-way неттінг (ТЗ §0), як у біржі: fill тієї самої сторони — доливання з новою середньозваженою ціною; протилежної —
закриття частини за середньою ціною входу (реалізований PnL = (ціна − середня) × закрито для лонга, навпаки для
шорта); надлишок — розворот, нова позиція за ціною fill. Комісії сумуються окремо (від'ємна — rebate мейкера).
Чистий PnL = реалізований PnL + funding − комісії (ТЗ §15); funding — з `ledger`, не з fills.

Рахунок — у власному контексті `Decimal` (`app.risk.numbers.fixed_context`: prec 28, `ROUND_HALF_EVEN`), незалежно
від контексту потоку (CCXT його змінює). Fill з комісією не в `USDT` — `ValueError`: інакше гроші різних валют
склалися б в одне число.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Final

from app.risk.numbers import fixed_context

SETTLE_CURRENCY: Final = "USDT"
_SIDES: Final = frozenset({"BUY", "SELL"})


@dataclass(frozen=True, slots=True)
class FillLeg:
    """Один fill для розрахунку (рядок `fills` або факт біржі). `side` — `BUY`/`SELL`, `qty`/`price` > 0."""

    exec_id: str
    side: str
    price: Decimal
    qty: Decimal
    fee: Decimal
    fee_currency: str
    ts_ms: int


@dataclass(frozen=True, slots=True)
class FillsPnl:
    """Стан після послідовності fills.

    - `side` — `LONG`/`SHORT`, `None` — позиції немає (`qty = 0`, `avg_entry_price = None`);
    - `realized_pnl` — сума реалізованого PnL усіх закриттів, без комісій;
    - `fees` — сума комісій усіх fills (входи й виходи); `closed_qty` — скільки закрито загалом.
    """

    side: str | None
    qty: Decimal
    avg_entry_price: Decimal | None
    realized_pnl: Decimal
    fees: Decimal
    closed_qty: Decimal

    def net_pnl(self, funding: Decimal = Decimal(0)) -> Decimal:
        """Чистий PnL = реалізований + funding − комісії (ТЗ §15). `funding`: «+» отримано, «−» сплачено."""
        _require_finite("funding", funding)
        return self.realized_pnl + funding - self.fees


@fixed_context
def fills_pnl(legs: Sequence[FillLeg]) -> FillsPnl:
    """Позиція й PnL після `legs` у порядку `(ts_ms, exec_id)` (порядок виконання; дубль `exec_id` — `ValueError`)."""
    ordered = sorted(legs, key=lambda leg: (leg.ts_ms, leg.exec_id))
    seen: set[str] = set()
    signed = Decimal(0)  # «+» — лонг, «−» — шорт
    avg = Decimal(0)  # середня ціна входу; має сенс лише при `signed ≠ 0`
    realized = Decimal(0)
    fees = Decimal(0)
    closed_total = Decimal(0)
    for leg in ordered:
        _validate(leg)
        if leg.exec_id in seen:
            raise ValueError(f"дубль exec_id {leg.exec_id}: fills дедуплікуються до розрахунку")
        seen.add(leg.exec_id)
        fees += leg.fee
        delta = leg.qty if leg.side == "BUY" else -leg.qty
        if signed == 0:
            avg = leg.price
        elif (signed > 0) == (delta > 0):
            avg = (avg * abs(signed) + leg.price * leg.qty) / (abs(signed) + leg.qty)
        else:
            closed = min(abs(signed), leg.qty)
            direction = 1 if signed > 0 else -1
            realized += (leg.price - avg) * closed * direction
            closed_total += closed
            if leg.qty > closed:  # розворот: залишок fill відкриває нову позицію за його ціною
                avg = leg.price
        signed += delta
    side = None if signed == 0 else ("LONG" if signed > 0 else "SHORT")
    return FillsPnl(
        side=side,
        qty=abs(signed),
        avg_entry_price=None if signed == 0 else avg,
        realized_pnl=realized,
        fees=fees,
        closed_qty=closed_total,
    )


def _validate(leg: FillLeg) -> None:
    if type(leg) is not FillLeg:
        raise ValueError("leg має бути FillLeg")
    if leg.side not in _SIDES:
        raise ValueError(f"сторона fill {leg.side!r} не BUY/SELL")
    for name in ("price", "qty"):
        value = getattr(leg, name)
        _require_finite(name, value)
        if value <= 0:
            raise ValueError(f"{name} fill має бути > 0")
    _require_finite("fee", leg.fee)
    if leg.fee_currency != SETTLE_CURRENCY:
        raise ValueError(f"комісія fill {leg.exec_id} у {leg.fee_currency!r}, а не {SETTLE_CURRENCY}")


def _require_finite(name: str, value: object) -> None:
    if type(value) is not Decimal or not value.is_finite():
        raise ValueError(f"{name} має бути скінченний Decimal")
