"""Emergency Stop акаунта (ТЗ §10; Б1 §6.4): крок 1, журнал кроків, скасування записаного ордера.

Протокол (кроки 2–6, задача на акаунт `EmergencyStop`) — T4.6, частина 2/3. Тут — спільне для тригерів і протоколу:

- `active_or_new_run` — в транзакції викликача, що **вже** тримає рядок `system_state` акаунта `FOR UPDATE` (порядок
  блокувань Б1 §8: `system_state` → `emergency_runs`): активний (не `RELEASED`) запуск продовжується, інакше — новий
  (`uq_emergency_runs_account_id_active` тримає «один активний на акаунт»);
- `request_emergency_stop` — власна коротка транзакція для тригера поза транзакцією знімка (PPM): `system_state`
  `FOR UPDATE` → запуск → `emergency_run_id` (`version + 1`). `risk_status` не змінюється (його пише лише монітор).
  Після коміту — `EmergencyWaker.wake` (задача протоколу; до її підключення — CRITICAL `emergency_stop_requested`);
- журнал (ТЗ §10.4): `load_active_run` — активний запуск акаунта; `begin_step` — нова спроба кроку (`attempt` =
  попередня + 1, `UNIQUE (run_id, step_no, attempt)`) і `current_step` запуску — крок, з якого продовжувати після
  рестарту; спроба, яку перервав рестарт (лишилась `STARTED`), закривається `FAILED` (`interrupted`); `finish_step` —
  результат спроби. Транзакції журналу беруть лише `emergency_runs` / `emergency_steps` (без `system_state` і `bots`);
- `cancel_recorded_order` — скасування ордера з БД (`submission.cancel_order`, write-ahead `PENDING_CANCEL`); біржа
  відповіла «не серед активних» — її факт застосовується правилом `apply_exchange_order` (`REST`).

Нові входи блокуються вже записаним `emergency_run_id` (`RiskGate` п. 1, `begin_submission` і перевірка перед
`place_order`), до будь-якого кроку протоколу. SL і закриття Emergency Stop не блокує ніколи.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final, Protocol, TypeVar

from sqlalchemy import func, insert, select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.reconcile.orders import OrderApplyOutcome, apply_exchange_order
from app.risk.models import EMERGENCY_STEPS, EMERGENCY_TRIGGERS, EmergencyRun, EmergencyStep, SystemState
from app.trading.models import Order
from app.trading.order_state import OrderConflict
from app.trading.submission import CancelOutcome, CancelResult, cancel_order

_LOG = get_logger("app.protection.emergency")

# Скільки разів `request_emergency_stop` пробує транзакцію при взаємному блокуванні / гонці вставки запуску.
REQUEST_ATTEMPTS: Final = 3
_RETRYABLE_SQLSTATES: Final = frozenset({"40P01", "40001", "23505"})
# Помилка спроби, яку перервав рестарт процесу (рядок лишився `STARTED`).
INTERRUPTED: Final = "interrupted"
_T = TypeVar("_T")


class EmergencyRunNotRunning(Exception):
    """Крок запуску, що не в `RUNNING` (`COMPLETED` / `RELEASED`): спершу повернути запуск у цикл (T4.6, 2/3)."""


@dataclass(frozen=True, slots=True)
class ActiveRun:
    """Активний (не `RELEASED`) запуск Emergency Stop акаунта."""

    id: uuid.UUID
    account_id: uuid.UUID
    group_id: uuid.UUID | None
    trigger: str
    status: str
    current_step: int
    started_at_ms: int
    completed_at_ms: int | None


@dataclass(frozen=True, slots=True)
class StepRef:
    """Записана спроба кроку (`emergency_steps`)."""

    id: int
    run_id: uuid.UUID
    step_no: int
    attempt: int


@dataclass(frozen=True, slots=True)
class RecordedCancel:
    """Скасування записаного ордера: відповідь біржі і, для `NOT_ACTIVE` з фактом, результат його застосування.

    Ні `outcome`, ні `applied` не означають «ордера на біржі більше немає»: `NOT_ACTIVE` для `SUBMITTING` /
    `SUBMISSION_UNKNOWN` може прийти раніше, ніж біржа створить ордер, а факт `New` правило запише як `→ OPEN`.
    Викликач перевіряє `result.exchange_order.status` чи відкриті ордери біржі; `ANOMALY` (CRITICAL уже в лозі) —
    тригер звірки за викликачем (контракт `apply_exchange_order`).
    """

    result: CancelResult
    applied: OrderApplyOutcome | None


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


# --- Журнал кроків (ТЗ §10.4) ---


async def load_active_run(sessions: async_sessionmaker[AsyncSession], account_id: uuid.UUID) -> ActiveRun | None:
    """Активний (не `RELEASED`) запуск акаунта або `None`. `COMPLETED` — теж активний: стан триває до виходу."""
    async with sessions() as session:
        run = (
            await session.execute(
                select(EmergencyRun).where(EmergencyRun.account_id == account_id, EmergencyRun.status != "RELEASED")
            )
        ).scalar_one_or_none()
    if run is None:
        return None
    return ActiveRun(
        id=run.id,
        account_id=run.account_id,
        group_id=run.group_id,
        trigger=run.trigger,
        status=run.status,
        current_step=run.current_step,
        started_at_ms=run.started_at_ms,
        completed_at_ms=run.completed_at_ms,
    )


def _json_details(details: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """`details` кроку — JSON без втрат і до будь-якого запису: `Decimal` → рядок, `UUID` → рядок (JSONB рушія сам
    `Decimal` не серіалізує, а `StatementError` не повторюється — протокол зациклився б на тому самому записі)."""
    if details is None:
        return None

    def default(value: object) -> str:
        if type(value) is Decimal and value.is_finite():
            return format(value, "f")
        if isinstance(value, uuid.UUID):
            return str(value)
        raise TypeError(f"тип {type(value).__name__} не серіалізується")

    try:
        loaded = json.loads(json.dumps(dict(details), default=default, allow_nan=False))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"details кроку не серіалізуються в JSON: {exc}") from exc
    if not isinstance(loaded, dict):  # pragma: no cover — dict(details) завжди об'єкт
        raise ValueError("details кроку мають бути об'єктом JSON")
    return loaded


async def begin_step(
    sessions: async_sessionmaker[AsyncSession],
    run_id: uuid.UUID,
    step_no: int,
    *,
    details: dict[str, Any] | None = None,
) -> StepRef:
    """Нова спроба кроку `step_no` запуску `run_id` у власній транзакції: `STARTED`, `current_step = step_no`.

    Перервана рестартом спроба (будь-якого кроку запуску, що лишилась `STARTED`) закривається `FAILED`
    (`interrupted`). Запуск не в `RUNNING` — `EmergencyRunNotRunning`; немає запуску — `LookupError`.
    """
    if type(step_no) is not int or not 1 <= step_no <= EMERGENCY_STEPS:
        raise ValueError(f"крок Emergency Stop має бути 1…{EMERGENCY_STEPS}: {step_no!r}")
    payload = _json_details(details)

    async def write(session: AsyncSession) -> StepRef:
        run = (
            await session.execute(
                select(EmergencyRun)
                .where(EmergencyRun.id == run_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        if run is None:
            raise LookupError(f"немає запуску Emergency Stop {run_id}")
        if run.status != "RUNNING":
            raise EmergencyRunNotRunning(f"запуск {run_id} у стані {run.status}")
        ts = now_ms()
        await session.execute(
            update(EmergencyStep)
            .where(EmergencyStep.run_id == run_id, EmergencyStep.status == "STARTED")
            .values(status="FAILED", error=INTERRUPTED, finished_at_ms=ts)
        )
        attempt = 1 + (
            await session.scalar(
                select(func.coalesce(func.max(EmergencyStep.attempt), 0)).where(
                    EmergencyStep.run_id == run_id, EmergencyStep.step_no == step_no
                )
            )
            or 0
        )
        step_id: int = (
            await session.execute(
                insert(EmergencyStep)
                .values(
                    run_id=run_id, step_no=step_no, attempt=attempt, status="STARTED", details=payload, started_at_ms=ts
                )
                .returning(EmergencyStep.id)
            )
        ).scalar_one()
        await session.execute(update(EmergencyRun).where(EmergencyRun.id == run_id).values(current_step=step_no))
        return StepRef(id=step_id, run_id=run_id, step_no=step_no, attempt=attempt)

    return await _retrying(sessions, write, event="emergency_step_retry", run_id=run_id)


async def finish_step(
    sessions: async_sessionmaker[AsyncSession],
    step: StepRef,
    *,
    ok: bool,
    details: dict[str, Any] | None = None,
    error: str | None = None,
) -> None:
    """Результат спроби: `SUCCEEDED` / `FAILED`. Спробу, вже закриту як перервану, не перезаписує (лог warning).

    Перервати живу спробу може лише інша задача того самого запуску — її немає: одна задача Emergency Stop на акаунт
    (Б1 §6.4; гарантує `EmergencyStop`, T4.6 2/3)."""
    payload = _json_details(details)

    async def write(session: AsyncSession) -> bool:
        values: dict[str, Any] = {"status": "SUCCEEDED" if ok else "FAILED", "finished_at_ms": now_ms(), "error": error}
        if payload is not None:
            values["details"] = payload
        closed = (
            await session.execute(
                update(EmergencyStep)
                .where(EmergencyStep.id == step.id, EmergencyStep.status == "STARTED")
                .values(**values)
                .returning(EmergencyStep.id)
            )
        ).scalar_one_or_none()
        return closed is not None

    if not await _retrying(sessions, write, event="emergency_step_retry", run_id=step.run_id):
        _LOG.warning(
            "emergency_step_already_closed",
            run_id=str(step.run_id),
            step_no=step.step_no,
            attempt=step.attempt,
            ok=ok,
        )


async def _retrying(
    sessions: async_sessionmaker[AsyncSession],
    write: Callable[[AsyncSession], Awaitable[_T]],
    *,
    event: str,
    run_id: uuid.UUID,
) -> _T:
    """Транзакція `write` з повтором при `40P01` / `40001` / `23505` (до `REQUEST_ATTEMPTS`)."""
    for attempt in range(1, REQUEST_ATTEMPTS + 1):
        try:
            async with sessions() as session, session.begin():
                return await write(session)
        except DBAPIError as exc:
            sqlstate = getattr(exc.orig, "sqlstate", None)
            if sqlstate in _RETRYABLE_SQLSTATES and attempt < REQUEST_ATTEMPTS:
                _LOG.warning(event, run_id=str(run_id), sqlstate=sqlstate, attempt=attempt)
                continue
            raise
    raise AssertionError("недосяжно")  # pragma: no cover — остання спроба повертає або кидає


# --- Скасування записаного ордера ---


async def cancel_recorded_order(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    order_id: uuid.UUID,
    *,
    account_id: uuid.UUID,
    reason: str,
    priority: RequestPriority = RequestPriority.PROTECTION,
) -> RecordedCancel:
    """Скасувати ордер акаунта `account_id` з БД (`submission.cancel_order`); факт `NOT_ACTIVE` — застосувати.

    `FILLED` / `PARTIALLY_FILLED` правило лишає `fills` (`UNCHANGED`): дозавантаження fills символу — за викликачем.
    Ордер іншого акаунта — `ValueError` без запиту.
    """
    async with sessions() as session:
        owner = await session.scalar(select(Order.account_id).where(Order.id == order_id))
    if owner is None:
        raise LookupError(f"ордера {order_id} немає")
    if owner != account_id:
        raise ValueError(f"ордер {order_id} не належить акаунту {account_id}")
    result = await cancel_order(sessions, adapter, order_id, priority=priority, reason=reason)
    if result.outcome is not CancelOutcome.NOT_ACTIVE or result.exchange_order is None:
        return RecordedCancel(result=result, applied=None)
    fact = result.exchange_order
    for attempt in range(1, REQUEST_ATTEMPTS + 1):
        try:
            async with sessions() as session, session.begin():
                applied = await apply_exchange_order(
                    session, account_id=account_id, order=fact, source="REST", reason=reason
                )
            return RecordedCancel(result=result, applied=applied)
        except OrderConflict:
            if attempt == REQUEST_ATTEMPTS:
                raise
            _LOG.warning("emergency_cancel_apply_retry", order_id=str(order_id), attempt=attempt)
    raise AssertionError("недосяжно")  # pragma: no cover
