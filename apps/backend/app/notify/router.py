"""Місток «лог → центр сповіщень» (ТЗ §12, T5.6): реалізація `LogTap` з `app/core/logging.py`.

Викликається з будь-якого потоку посеред торгового коду, тому лише ставить колбек у цикл подій
(`call_soon_threadsafe`) і ніколи не чекає та не кидає. Центр і формат тексту працюють уже в циклі.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Mapping
from typing import Any

from app.core.logging import get_logger
from app.notify.catalog import alert_for, is_once, resolved_keys, wants
from app.notify.center import AlertCenter

_log = get_logger("app.notify")


class LogRouter:
    """До `attach()` і після `detach()` записи не маршрутизуються."""

    def __init__(self) -> None:
        self._target: tuple[asyncio.AbstractEventLoop, AlertCenter] | None = None

    def attach(self, loop: asyncio.AbstractEventLoop, center: AlertCenter) -> None:
        self._target = (loop, center)

    def detach(self) -> None:
        self._target = None

    def wants(self, level: str, event: str) -> bool:
        return self._target is not None and wants(level, event)

    def emit(self, level: str, fields: Mapping[str, Any]) -> None:
        target = self._target
        if target is None:
            return
        loop, center = target
        # Цикл уже закрито (завершення процесу) — сповіщати нікому.
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(self._deliver, center, level, dict(fields))

    def _deliver(self, center: AlertCenter, level: str, fields: Mapping[str, Any]) -> None:
        try:
            for key in resolved_keys(level, fields):
                center.resolve(key)
            alert = alert_for(level, fields)
            if alert is None:
                return
            center.publish(alert)
            if is_once(fields):
                center.resolve(alert.key)  # недоставлене все одно буде доставлене один раз
        except Exception as exc:  # noqa: BLE001 — сповіщення не повинні впливати на торгівлю
            _log.error("telegram_route_failed", error_type=type(exc).__name__, source_event=str(fields.get("event")))
