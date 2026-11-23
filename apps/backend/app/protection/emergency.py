"""Emergency Stop акаунта — крок 1: запуск `emergency_runs` і `system_state.emergency_run_id` (ТЗ §10; Б1 §6.4).

Повний протокол (кроки 2–6, `emergency_steps`, задача на акаунт) — T4.6. Тут — лише спільний для всіх тригерів крок 1,
щоб монітор лімітів (`RISK_HALTED`, T4.2) і Position Protection Manager (`CRITICAL_ERROR`, T4.3) запускали Emergency
Stop однаково:

- `active_or_new_run` — в транзакції викликача, що **вже** тримає рядок `system_state` акаунта `FOR UPDATE` (порядок
  блокувань Б1 §8: `system_state` → `emergency_runs`): активний (не `RELEASED`) запуск продовжується, інакше — новий
  (`uq_emergency_runs_account_id_active` тримає «один активний на акаунт»);
- `request_emergency_stop` — власна коротка транзакція для тригера поза транзакцією знімка (PPM): `system_state`
  `FOR UPDATE` → запуск → `emergency_run_id` (`version + 1`). `risk_status` не змінюється (його пише лише монітор).
  Після коміту — `EmergencyWaker.wake` (задача протоколу T4.6; до неї — CRITICAL `emergency_stop_requested`).

Нові входи блокуються вже записаним `emergency_run_id` (`RiskGate` п. 1 і `begin_submission`), до будь-якого кроку
протоколу. SL і закриття Emergency Stop не блокує ніколи.
"""

from __future__ import annotations

import uuid
from typing import Final, Protocol

from sqlalchemy import insert, select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.risk.models import EMERGENCY_TRIGGERS, EmergencyRun, SystemState

_LOG = get_logger("app.protection.emergency")

# Скільки разів `request_emergency_stop` пробує транзакцію при взаємному блокуванні / гонці вставки запуску.
REQUEST_ATTEMPTS: Final = 3
_RETRYABLE_SQLSTATES: Final = frozenset({"40P01", "40001", "23505"})


class EmergencyWaker(Protocol):
    """Задача Emergency Stop акаунта (T4.6). Тригер лише будить її після коміту запуску; рестарт процесу задача
    продовжує сама з `current_step`."""

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None: ...


class LogOnlyEmergency:
    """До T4.6 протоколу немає: запуск записано (входи заблоковано `emergency_run_id`), про нього — CRITICAL."""

    def __init__(self, trigger: str) -> None:
        if trigger not in EMERGENCY_TRIGGERS:
            raise ValueError(f"невідомий тригер Emergency Stop {trigger!r}")
        self._trigger = trigger

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        _LOG.critical("emergency_stop_requested", account_id=str(account_id), run_id=str(run_id), trigger=self._trigger)


async def active_or_new_run(session: AsyncSession, *, account_id: uuid.UUID, trigger: str, ts_ms: int) -> uuid.UUID:
    """Активний (не `RELEASED`) запуск акаунта або новий з `trigger`. Рядок `system_state` має тримати викликач."""
    if trigger not in EMERGENCY_TRIGGERS:
        raise ValueError(f"невідомий тригер Emergency Stop {trigger!r}")
    active = (
        await session.execute(
            select(EmergencyRun.id)
            .where(EmergencyRun.account_id == account_id, EmergencyRun.status != "RELEASED")
            .with_for_update()
        )
    ).scalar_one_or_none()
    if active is not None:
        return active
    run_id: uuid.UUID = (
        await session.execute(
            insert(EmergencyRun)
            .values(account_id=account_id, trigger=trigger, started_at_ms=ts_ms)
            .returning(EmergencyRun.id)
        )
    ).scalar_one()
    return run_id


async def request_emergency_stop(
    sessions: async_sessionmaker[AsyncSession],
    *,
    account_id: uuid.UUID,
    trigger: str,
    reason: str,
    waker: EmergencyWaker | None = None,
) -> uuid.UUID:
    """Крок 1 Emergency Stop акаунта у власній транзакції; після коміту — `waker.wake`. Повертає id запуску.

    Взаємне блокування / гонка вставки — повтор до `REQUEST_ATTEMPTS`; інший збій — виняток далі (викликач — CRITICAL).
    """
    if trigger not in EMERGENCY_TRIGGERS:
        raise ValueError(f"невідомий тригер Emergency Stop {trigger!r}")
    for attempt in range(1, REQUEST_ATTEMPTS + 1):
        try:
            async with sessions() as session, session.begin():
                run_id = await _request(session, account_id=account_id, trigger=trigger)
            break
        except DBAPIError as exc:
            sqlstate = getattr(exc.orig, "sqlstate", None)
            if sqlstate in _RETRYABLE_SQLSTATES and attempt < REQUEST_ATTEMPTS:
                _LOG.warning("emergency_request_retry", account_id=str(account_id), sqlstate=sqlstate, attempt=attempt)
                continue
            raise
    else:  # pragma: no cover — остання спроба повертає або кидає
        raise AssertionError("недосяжно")
    _LOG.critical(
        "emergency_stop_started", account_id=str(account_id), run_id=str(run_id), trigger=trigger, reason=reason
    )
    (waker if waker is not None else LogOnlyEmergency(trigger)).wake(account_id=account_id, run_id=run_id)
    return run_id


async def _request(session: AsyncSession, *, account_id: uuid.UUID, trigger: str) -> uuid.UUID:
    state = (
        await session.execute(
            select(SystemState)
            .where(SystemState.account_id == account_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if state is None:
        raise LookupError(f"немає рядка system_state акаунта {account_id}")
    ts = now_ms()
    run_id = await active_or_new_run(session, account_id=account_id, trigger=trigger, ts_ms=ts)
    if state.emergency_run_id != run_id:
        await session.execute(
            update(SystemState)
            .where(SystemState.account_id == account_id, SystemState.version == state.version)
            .values(emergency_run_id=run_id, version=state.version + 1, updated_at_ms=ts)
        )
    return run_id
