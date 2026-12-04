"""Допуск `RiskGate` на один вхід (ТЗ §8.1, §8.4; документ блоку Б1, розділ 5; рішення 0036; T4.1).

`EntryPermit` — єдиний доказ, що вхід пройшов pre-trade перевірки. Без нього `create_order` не створює вхід бота, а
`begin_submission` не робить write-ahead (`app/trading/order_state.py`). Обходу немає: прапорців `force` / `skip` не
існує, а видає допуск лише `RiskGate` (`app/risk/gate.py`) через `issue_entry_permit` (тест: інших викликів у `app/`
немає).

Властивості:
- **одноразовий:** прив'язується до одного ордера (`bind` у `create_order`) і гаситься (`consume`) після коміту
  write-ahead; повторне використання — відмова;
- **короткий:** дійсний `RISK_PERMIT_TTL_MS` від рішення за монотонним годинником (стрибок системного часу не
  подовжує); прострочений — відмова, вхід не відправляється;
- **у пам'яті процесу:** у БД допуску немає, тож після рестарту вхід у `CREATED` не має допуску цього процесу і стає
  `NOT_SENT` (рішення 0036). Рішення попереднього процесу не виконується;
- **тримає лок входів акаунта:** від читання біржі gate до коміту write-ahead (Б1 §5). `consume` звільняє лок до
  `place_order`; вихід з `RiskGate.admit` без використання звільняє його теж.

Поля — те, що gate дозволив: акаунт, бот, сигнал, символ, бік, кількість, SL/TP, плече, версія `risk_config`.
`loss_per_unit` — бюджет стопа на одиницю з `PositionSize` (знаменник R, як у бектесті): `create_order` пише його в
журнал рішень, з нього коридор результатів рахує R закритої угоди (ТЗ §5.7, T5.8, рішення 0049).
`create_order` звіряє з ними ордер дослівно. `signal_id = None` — допуск `MANUAL_TEST`-входу (без сигналу, T6.2);
допуск входу бота завжди має сигнал, бота й стоп.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from decimal import Decimal
from typing import Final

from app.core.clock import monotonic_ms
from app.exchange.types import PositionSide

# Скільки мс після рішення gate вхід ще можна записати write-ahead. Сигнал живе `max_signal_age_ms` (5 с), котирування
# — ще менше: допуск не довший за сигнал.
RISK_PERMIT_TTL_MS: Final = 5_000

_ISSUER: Final = object()


class PermitError(Exception):
    """Допуск не підходить до ордера: чужий, прострочений, уже використаний або не той намір. Входу немає."""


class EntryPermit:
    """Рішення `RiskGate` про один вхід. Див. docstring модуля."""

    __slots__ = (
        "_bound_order",
        "_consumed",
        "_expires_mono_ms",
        "_frozen",
        "_release",
        "account_id",
        "bot_id",
        "decided_at_ms",
        "entry_price",
        "leverage",
        "liq_price",
        "loss_per_unit",
        "qty",
        "risk_config_version",
        "risk_usd",
        "side",
        "signal_id",
        "stop_price",
        "symbol",
        "take_profit_price",
    )

    def __init__(
        self,
        issuer: object,
        *,
        account_id: uuid.UUID,
        bot_id: uuid.UUID | None,
        signal_id: uuid.UUID | None,
        symbol: str,
        side: PositionSide,
        qty: Decimal,
        entry_price: Decimal,
        stop_price: Decimal | None,
        take_profit_price: Decimal | None,
        leverage: Decimal,
        liq_price: Decimal,
        risk_usd: Decimal,
        loss_per_unit: Decimal,
        risk_config_version: int,
        decided_at_ms: int,
        release: Callable[[], None],
    ) -> None:
        if issuer is not _ISSUER:
            raise PermitError("допуск видає лише RiskGate")
        if type(side) is not PositionSide:
            raise ValueError("side має бути PositionSide")
        for name, value in (
            ("qty", qty),
            ("entry_price", entry_price),
            ("leverage", leverage),
            ("liq_price", liq_price),
            ("risk_usd", risk_usd),
            ("loss_per_unit", loss_per_unit),
            ("stop_price", stop_price),
            ("take_profit_price", take_profit_price),
        ):
            if value is None and name in ("stop_price", "take_profit_price"):
                continue
            if type(value) is not Decimal or not value.is_finite() or value <= 0:
                raise ValueError(f"{name} має бути додатний Decimal")
        # Вхід бота (із сигналом) — завжди зі стопом і ботом; без сигналу — лише `MANUAL_TEST` (T6.2).
        if signal_id is not None and (stop_price is None or bot_id is None):
            raise ValueError("допуск входу бота — з ботом і стопом")
        self.account_id = account_id
        self.bot_id = bot_id
        self.signal_id = signal_id
        self.symbol = symbol
        self.side = side
        self.qty = qty
        self.entry_price = entry_price
        self.stop_price = stop_price
        self.take_profit_price = take_profit_price
        self.leverage = leverage
        self.liq_price = liq_price
        self.risk_usd = risk_usd
        self.loss_per_unit = loss_per_unit
        self.risk_config_version = risk_config_version
        self.decided_at_ms = decided_at_ms
        self._expires_mono_ms = monotonic_ms() + RISK_PERMIT_TTL_MS
        self._release = release
        self._bound_order: uuid.UUID | None = None
        self._consumed = False
        self._frozen = True

    def __setattr__(self, name: str, value: object) -> None:
        # Поля рішення після видачі незмінні: інакше ордер звірявся б з підправленим допуском.
        if getattr(self, "_frozen", False) and not name.startswith("_"):
            raise AttributeError(f"поле допуску {name} не змінюється")
        object.__setattr__(self, name, value)

    def __repr__(self) -> str:
        return (
            f"EntryPermit(bot={self.bot_id}, signal={self.signal_id}, symbol={self.symbol}, side={self.side}, "
            f"qty={self.qty}, consumed={self._consumed})"
        )

    @property
    def consumed(self) -> bool:
        return self._consumed

    @property
    def bound_order_id(self) -> uuid.UUID | None:
        return self._bound_order

    @property
    def expired(self) -> bool:
        return monotonic_ms() >= self._expires_mono_ms

    @property
    def remaining_ms(self) -> int:
        """Скільки мс допуск ще живий (монотонний годинник); 0 — прострочений. Межа очікування `set_leverage`
        циклу бота (b2 §5 крок 14): пауза 429 не тримає лок входів довше за допуск."""
        return max(0, self._expires_mono_ms - monotonic_ms())

    def require_usable(self) -> None:
        """`PermitError`, якщо допуск уже використано або він прострочений."""
        if self._consumed:
            raise PermitError("допуск уже використано")
        if self.expired:
            raise PermitError("допуск прострочено")

    def bind(self, order_id: uuid.UUID) -> None:
        """Прив'язати до ордера, створеного за цим допуском (`create_order`). Другий ордер — `PermitError`."""
        self.require_usable()
        if not isinstance(order_id, uuid.UUID):
            raise TypeError("order_id має бути UUID")
        if self._bound_order is not None and self._bound_order != order_id:
            raise PermitError("допуск уже прив'язаний до іншого ордера")
        self._bound_order = order_id

    def check_order(self, order_id: uuid.UUID) -> None:
        """Чи можна робити write-ahead цього ордера (`begin_submission`)."""
        self.require_usable()
        if self._bound_order != order_id:
            raise PermitError("допуск не цього ордера")

    def consume(self) -> None:
        """Погасити після коміту write-ahead і звільнити лок входів акаунта. Повторно — без дії."""
        if self._consumed:
            return
        self._consumed = True
        self.release()

    def release(self) -> None:
        """Звільнити лок входів акаунта (ідемпотентно). Допуск після цього не стає дійсним заново."""
        release, self._release = self._release, _noop
        release()

    def revoke(self) -> None:
        """Відкликати: блок `RiskGate.admit` закрився. Невикористаний допуск більше не дійсний, лок звільнено."""
        self._consumed = True
        self.release()


def _noop() -> None:
    return None


def issue_entry_permit(
    *,
    account_id: uuid.UUID,
    bot_id: uuid.UUID | None,
    signal_id: uuid.UUID | None,
    symbol: str,
    side: PositionSide,
    qty: Decimal,
    entry_price: Decimal,
    stop_price: Decimal | None,
    take_profit_price: Decimal | None,
    leverage: Decimal,
    liq_price: Decimal,
    risk_usd: Decimal,
    loss_per_unit: Decimal,
    risk_config_version: int,
    decided_at_ms: int,
    release: Callable[[], None],
) -> EntryPermit:
    """Єдиний конструктор допуску. Викликає лише `RiskGate` (`app/risk/gate.py`); тест перевіряє це в `app/`."""
    return EntryPermit(
        _ISSUER,
        account_id=account_id,
        bot_id=bot_id,
        signal_id=signal_id,
        symbol=symbol,
        side=side,
        qty=qty,
        entry_price=entry_price,
        stop_price=stop_price,
        take_profit_price=take_profit_price,
        leverage=leverage,
        liq_price=liq_price,
        risk_usd=risk_usd,
        loss_per_unit=loss_per_unit,
        risk_config_version=risk_config_version,
        decided_at_ms=decided_at_ms,
        release=release,
    )
