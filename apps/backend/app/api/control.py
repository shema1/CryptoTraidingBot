"""Порти між API і торговим процесом (T6.1): API не імпортує `TradingRuntime` і центр сповіщень, а бачить лише ці
протоколи. У процесі їх виконують `TradingRuntime` (`app/trading/runtime.py`) і `AlertCenter` (`app/notify/center.py`),
у тестах — фейки (`tests/api/fakes.py`).
"""

from __future__ import annotations

import uuid
from typing import Protocol

from app.notify.center import ActiveAlert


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


class AlertsControl(Protocol):
    """Центр сповіщень (CRITICAL, що ще тривають) і кнопка «Підтвердити» (ТЗ §12, §16)."""

    def active_critical(self) -> tuple[ActiveAlert, ...]: ...

    def acknowledge(self, alert_id: str) -> bool:
        """Зупинити повтори; `False` — такого сповіщення немає (минуло чи було до рестарту)."""
        ...
