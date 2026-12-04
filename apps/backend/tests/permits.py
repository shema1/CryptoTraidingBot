"""Допуск на вхід для тестів торгового ядра без `RiskGate` (рішення 0036, T4.1).

Тести `order_state`, `submission`, `fills` і потоку перевіряють машину станів, а не pre-trade перевірки, тож
отримують допуск, зібраний з полів ордера, через `issue_entry_permit` — у продакшн-коді його кличе лише gate (тест
`tests/risk/test_gate_static.py`). Шлях gate → `create_order` → `submit_order` —
`tests/risk/test_gate_entry_db.py`.
"""

from __future__ import annotations

from decimal import Decimal

from app.core.clock import now_ms
from app.exchange.types import PositionSide
from app.risk.permit import EntryPermit, issue_entry_permit
from app.trading.order_state import NewOrder


def permit_for(order: NewOrder) -> EntryPermit:
    """Допуск, що дослівно збігається з наміром `order` (вхід)."""
    if order.reduce_only:
        raise ValueError("допуск потрібен лише входу")
    return issue_entry_permit(
        account_id=order.account_id,
        bot_id=order.bot_id,
        signal_id=order.signal_id,
        symbol=order.symbol,
        side=PositionSide.LONG if order.side == "BUY" else PositionSide.SHORT,
        qty=order.qty,
        entry_price=order.price if order.price is not None else Decimal("60000"),
        stop_price=order.sl_price,
        take_profit_price=order.tp_price,
        leverage=Decimal(1),
        liq_price=Decimal(1),
        risk_usd=Decimal(1),
        loss_per_unit=Decimal(1),
        risk_config_version=1,
        decided_at_ms=now_ms(),
        release=lambda: None,
    )
