"""Порти між API і торговим процесом (T6.1, T6.2): API не імпортує `TradingRuntime` і центр сповіщень, а бачить
лише ці протоколи. У процесі їх виконують `TradingRuntime` (`app/trading/runtime.py`) і `AlertCenter`
(`app/notify/center.py`), у тестах — фейки (`tests/api/fakes.py`).
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Protocol

from app.api.errors import ApiError, ErrorCode
from app.exchange.adapter import ExchangeAdapter
from app.exchange.types import PositionSide
from app.notify.center import ActiveAlert
from app.protection.emergency import EmergencyWaker
from app.trading.manual import ManualOrderResult


class TradingControl(Protocol):
    """Торговий процес, яким API керує. Виклики йдуть у циклі подій процесу (API живе в ньому ж)."""

    @property
    def assembled(self) -> frozenset[uuid.UUID]:
        """Акаунти, які процес зібрав (адаптер, потік, захист, звірки): лише їхніх ботів можна стартувати."""
        ...

    @property
    def process_started_at_ms(self) -> int:
        """Старт роботи процесу, мс UTC: ключ, перевірений раніше, для допуску ботів не вважається перевіреним."""
        ...

    async def request_reconcile(self, account_id: uuid.UUID, reason: str) -> None:
        """Тригер звірки акаунта (`AccountStream.trigger`): боти акаунта → `RECONCILING`, входи заблоковані до
        підтвердженої звірки. Не зібраний цим процесом акаунт — `KeyError`."""
        ...

    def adapter(self, account_id: uuid.UUID) -> ExchangeAdapter:
        """Адаптер зібраного акаунта. Не зібраний — `KeyError` (чужий адаптер у `ledger` і звірку «біржа порожня»
        підставити не можна: рев'ю T4.2, T6.2)."""
        ...

    def liveness_problems(self) -> tuple[str, ...]:
        """Why the trading loop is not alive (`TradingRuntime.liveness_problems`). Empty means alive.

        A raised error is not alive: the caller records `liveness_check_failed:<type>` and does not send the
        exception text (it may contain a host or a URL).
        """
        ...

    @property
    def ready(self) -> bool:
        """Збирання закінчено, і процес не зупиняється. `False` — порожній `assembled` ще нічого не означає."""
        ...

    def clock_block_reasons(self, account_id: uuid.UUID) -> tuple[str, ...] | None:
        """Чому годинник блокує входи акаунта (`ClockBlockReason`, та сама область, що в `RiskGate`); порожньо — не
        блокує. `None` — контролю годинника ще немає (стан невідомий)."""
        ...

    def protection_degraded(self, account_id: uuid.UUID) -> bool:
        """«Захист погіршений» хоч на одному символі зібраного акаунта (§9.4) — той самий стан, що читає `RiskGate`.
        Не зібраний — `KeyError`."""
        ...

    def reconcile_confirmed(self, account_id: uuid.UUID) -> bool:
        """Звірку зібраного акаунта підтверджено цим процесом (`AccountStream.entries_confirmed`). Не зібраний —
        `KeyError`."""
        ...

    def emergency_waker(self, account_id: uuid.UUID) -> EmergencyWaker | None:
        """Задача Emergency Stop зібраного акаунта в мить виклику (після коміту запуску). Не зібраний — `None`:
        запуск усе одно записується, але позиції закриває лише задача, коли акаунт зберуть, або людина на біржі."""
        ...

    async def place_manual_test(
        self,
        *,
        account_id: uuid.UUID,
        bot_id: uuid.UUID,
        side: PositionSide,
        sl_pct: Decimal,
        confirm_audit_id: int,
    ) -> ManualOrderResult:
        """`[Test Long]`/`[Test Short]` через `RiskGate` зібраного акаунта. Не зібраний — `KeyError`."""
        ...

    async def close_position(
        self, *, account_id: uuid.UUID, position_id: uuid.UUID, confirm_audit_id: int
    ) -> ManualOrderResult:
        """Закрити позицію `reduceOnly` адаптером зібраного акаунта. Не зібраний — `KeyError`."""
        ...


def require_assembled_adapter(trading: TradingControl | None, account_id: uuid.UUID) -> ExchangeAdapter:
    """Адаптер зібраного акаунта для виходу з Emergency Stop, `HALTED` і перезакріплення якорів.

    Без торгового процесу — 503. Акаунт не зібраний — 409 до підтвердження: інакше перевірка біржі була б хибною.
    """
    if trading is None:
        raise ApiError(503, ErrorCode.TRADING_UNAVAILABLE, "Торговий процес недоступний")
    try:
        return trading.adapter(account_id)
    except KeyError as exc:
        raise ApiError(
            409,
            ErrorCode.ACCOUNT_NOT_ASSEMBLED,
            "Акаунт не зібраний цим процесом: вихід і перезакріплення читають біржу лише його адаптером",
        ) from exc


class AlertsControl(Protocol):
    """Центр сповіщень (CRITICAL, що ще тривають) і кнопка «Підтвердити» (ТЗ §12, §16)."""

    def active_critical(self) -> tuple[ActiveAlert, ...]: ...

    def acknowledge(self, alert_id: str) -> bool:
        """Зупинити повтори; `False` — такого сповіщення немає (минуло чи було до рестарту)."""
        ...
