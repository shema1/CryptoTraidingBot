"""«Зупинити все» з Telegram → Emergency Stop акаунтів цього комп'ютера (ТЗ §10.1, §6.4, T5.6).

Лише крок 1 протоколу (`protection.emergency.request_emergency_stop_all`, тригер `TELEGRAM`): запис запуску блокує
нові входи, далі працює задача Emergency Stop акаунта. Акаунти — усі з `allowed_host_id = HOST_ID`, зокрема ті, які
процес не зібрав (напр. без ключа): запуск для них записується й чекає на задачу.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.exchange.models import ExchangeAccount
from app.notify.commands import StopAllResult
from app.protection.emergency import (
    EmergencyStopAllIncomplete,
    EmergencyWaker,
    LogOnlyEmergency,
    request_emergency_stop_all,
)

_TRIGGER = "TELEGRAM"

# Задача Emergency Stop зібраного акаунта; `None` — акаунт не зібраний.
EmergencyLookup = Callable[[uuid.UUID], EmergencyWaker | None]


class LateWaker:
    """Шукає задачу акаунта в мить `wake` (після коміту запуску), а не при натисканні: акаунт могли якраз зібрати.
    Задачі немає — CRITICAL `emergency_stop_requested`, акаунт запам'ятовується в `unattended`."""

    def __init__(self, emergency: EmergencyLookup) -> None:
        self._emergency = emergency
        self.unattended: set[uuid.UUID] = set()

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        target = self._emergency(account_id)
        if target is None:
            self.unattended.add(account_id)
            target = LogOnlyEmergency(_TRIGGER)
        target.wake(account_id=account_id, run_id=run_id)


async def stop_all_own_accounts(
    sessions: async_sessionmaker[AsyncSession], *, host_id: str, emergency: EmergencyLookup
) -> StopAllResult:
    """Запустити Emergency Stop кожного акаунта цього `HOST_ID`. Збій читання акаунтів — виняток."""
    async with sessions() as session:
        rows = await session.execute(
            select(ExchangeAccount.id, ExchangeAccount.name, ExchangeAccount.mode)
            .where(ExchangeAccount.allowed_host_id == host_id)
            .order_by(ExchangeAccount.name)
        )
        names = {row.id: f"{row.name} ({row.mode})" for row in rows}
    waker = LateWaker(emergency)
    failed: set[uuid.UUID] = set()
    try:
        await request_emergency_stop_all(
            sessions,
            trigger=_TRIGGER,
            reason="telegram_command",
            wakers=dict.fromkeys(names, waker),
            account_ids=list(names),
        )
    except EmergencyStopAllIncomplete as exc:
        failed = set(exc.failed)

    def named(keys: set[uuid.UUID]) -> tuple[str, ...]:
        return tuple(name for key, name in names.items() if key in keys)

    return StopAllResult(
        started=named(set(names) - failed - waker.unattended),
        failed=named(failed),
        unattended=named(waker.unattended),
    )
