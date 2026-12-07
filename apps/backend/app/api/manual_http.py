"""HTTP-межа ручного тестового входу і закриття позиції (T6.2 4/4)."""

from __future__ import annotations

import uuid
from decimal import Decimal

from pydantic import ConfigDict, Field

from app.api.base import ApiModel
from app.api.common import DecimalStr
from app.api.errors import ApiError, ErrorCode
from app.trading.manual import ManualOrderResult, ManualRefused


class ManualOrderOut(ApiModel):
    order_id: uuid.UUID
    """Ідентифікатор створеного ордера."""
    client_order_id: str
    """`clientOrderId`, з яким ордер пішов на біржу."""
    state: str
    """Стан ордера після відправки (`OPEN`, `REJECTED`, `SUBMISSION_UNKNOWN`, …)."""
    symbol: str
    """Символ USDT-perpetual."""
    side: str
    """Сторона ордера: `BUY` / `SELL`."""
    qty: DecimalStr
    """Кількість у базовій монеті (рядок)."""
    sl_price: DecimalStr | None
    """Stop-loss входу; `null` — закриття позиції."""


class ManualTestIn(ApiModel):
    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    side: str = Field(pattern="^(LONG|SHORT)$")
    """`LONG` — [Test Long], `SHORT` — [Test Short]."""
    sl_pct: Decimal = Field(default=Decimal("0.01"), gt=0, lt=1)
    """Відстань стопа від котирування, частка ціни. За замовчуванням 1%. Take-profit і time-stop немає."""


def manual_out(result: ManualOrderResult) -> ManualOrderOut:
    return ManualOrderOut(
        order_id=result.order_id,
        client_order_id=result.client_order_id,
        state=result.state,
        symbol=result.symbol,
        side=result.side,
        qty=result.qty,
        sl_price=result.sl_price,
    )


def manual_refusal(exc: ManualRefused, *, command: str) -> ApiError:
    """Відмова домену → код API. Підтвердження, що не підійшло, — 403; решта — 409 (ордера немає)."""
    details = {**exc.details, "command": command, "reason": exc.reason}
    if exc.reason == "confirmation_rejected":
        return ApiError(
            403,
            ErrorCode.CONFIRMATION_INVALID,
            "Підтвердження не підходить до цієї дії; підтвердіть її ще раз",
            details=details,
        )
    if exc.reason == "position_not_found":
        return ApiError(404, ErrorCode.POSITION_NOT_FOUND, "Позиції немає", details=details)
    if exc.reason == "bot_missing":
        return ApiError(404, ErrorCode.BOT_NOT_FOUND, "Бота немає", details=details)
    return ApiError(409, ErrorCode.COMMAND_REFUSED, f"Команду відхилено: {exc.reason}", details=details)
