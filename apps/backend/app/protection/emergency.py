"""Emergency Stop акаунта (ТЗ §10; Б1 §6.4): крок 1, журнал кроків, скасування записаного ордера, протокол.

Спільне для тригерів і протоколу:

- `active_or_new_run` — в транзакції викликача, що **вже** тримає рядок `system_state` акаунта `FOR UPDATE` (порядок
  блокувань Б1 §8: `system_state` → `emergency_runs`): активний (не `RELEASED`) запуск продовжується, інакше — новий
  (`uq_emergency_runs_account_id_active` тримає «один активний на акаунт»);
- `request_emergency_stop` — власна коротка транзакція для тригера поза транзакцією знімка (PPM): `system_state`
  `FOR UPDATE` → запуск → `emergency_run_id` (`version + 1`). `risk_status` не змінюється (його пише лише монітор).
  Після коміту — `EmergencyWaker.wake` (задача протоколу; без неї — CRITICAL `emergency_stop_requested`);
  `request_emergency_stop_all` — «Зупинити все»: по запуску на кожен акаунт зі спільним `group_id`;
- журнал (ТЗ §10.4): `load_active_run` — активний запуск акаунта; `begin_step` — нова спроба кроку (`attempt` =
  попередня + 1, `UNIQUE (run_id, step_no, attempt)`) і `current_step` запуску — крок, з якого продовжувати після
  рестарту; спроба, яку перервав рестарт (лишилась `STARTED`), закривається `FAILED` (`interrupted`); `finish_step` —
  результат спроби. Транзакції журналу беруть лише `emergency_runs` / `emergency_steps` (без `system_state` і `bots`);
- `cancel_recorded_order` — скасування ордера з БД (`submission.cancel_order`, write-ahead `PENDING_CANCEL`); біржа
  відповіла «не серед активних» — її факт застосовується правилом `apply_exchange_order` (`REST`);
- `EmergencyStop` — протокол (кроки 1–6, ТЗ §10.3) як одна задача asyncio на акаунт; див. docstring класу.

Нові входи блокуються вже записаним `emergency_run_id` (`RiskGate` п. 1, `begin_submission` і перевірка перед
`place_order`), до будь-якого кроку протоколу. SL і закриття Emergency Stop не блокує ніколи.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import random
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from enum import StrEnum
from typing import Any, Final, Protocol, TypeVar

from sqlalchemy import case, func, insert, select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import monotonic_ms, now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import ExchangeError, OrderNotActive
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.rate_limit import RequestPriority
from app.exchange.rounding import ceil_to_step, floor_to_step
from app.exchange.types import (
    ClientOrderIdOrigin,
    ExchangeOrderStatus,
    PositionSide,
    StopOrderType,
    client_order_host_id,
    client_order_id_origin,
)
from app.exchange.types import Order as ExchangeOrder
from app.exchange.types import Position as ExchangePosition
from app.reconcile.orders import OrderApplyOutcome, apply_exchange_order, find_account_order
from app.risk.models import EMERGENCY_STEPS, EMERGENCY_TRIGGERS, EmergencyRun, EmergencyStep, SystemState
from app.trading import bot_status
from app.trading.fills import backfill_fills
from app.trading.models import ORDER_TERMINAL_STATES, Bot, Fill, Order, Position
from app.trading.order_state import NewOrder, OrderConflict, create_order
from app.trading.submission import (
    CHECK_TIMEOUT_S,
    CancelOutcome,
    CancelResult,
    ReconcileTrigger,
    Sleep,
    SubmissionPolicy,
    SubmitOutcome,
    cancel_order,
    submit_order,
)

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


async def active_or_new_run(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    trigger: str,
    ts_ms: int,
    group_id: uuid.UUID | None = None,
) -> uuid.UUID:
    """Активний (не `RELEASED`) запуск акаунта або новий з `trigger` (і `group_id` «Зупинити все»). Рядок
    `system_state` має тримати викликач. Активний запуск продовжується як є: його `group_id` не переписується."""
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
            .values(account_id=account_id, trigger=trigger, started_at_ms=ts_ms, group_id=group_id)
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
    group_id: uuid.UUID | None = None,
) -> uuid.UUID:
    """Крок 1 Emergency Stop акаунта у власній транзакції; після коміту — `waker.wake`. Повертає id запуску.

    `group_id` — спільний id «Зупинити все» (лише для нового запуску). Взаємне блокування / гонка вставки — повтор до
    `REQUEST_ATTEMPTS`; інший збій — виняток далі (викликач — CRITICAL). Збій `wake` після коміту — CRITICAL
    `emergency_wake_failed`, id запуску повертається: запуск записано, задача акаунта підхопить його сама (`start()`).
    """
    if trigger not in EMERGENCY_TRIGGERS:
        raise ValueError(f"невідомий тригер Emergency Stop {trigger!r}")
    for attempt in range(1, REQUEST_ATTEMPTS + 1):
        try:
            async with sessions() as session, session.begin():
                run_id = await _request(session, account_id=account_id, trigger=trigger, group_id=group_id)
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
    try:
        (waker if waker is not None else LogOnlyEmergency(trigger)).wake(account_id=account_id, run_id=run_id)
    except Exception as exc:  # noqa: BLE001 — запуск уже записано: входи заблоковано, задача підхопить його сама
        _LOG.critical(
            "emergency_wake_failed", account_id=str(account_id), run_id=str(run_id), error_type=type(exc).__name__
        )
    return run_id


class EmergencyStopAllIncomplete(Exception):
    """«Зупинити все»: запуск не записано для частини акаунтів (решта запущена; кожен збій — CRITICAL у лозі)."""

    def __init__(self, failed: Mapping[uuid.UUID, str], started: Mapping[uuid.UUID, uuid.UUID]) -> None:
        super().__init__(f"Emergency Stop не запущено для {len(failed)} акаунт(ів)")
        self.failed = dict(failed)
        self.started = dict(started)


async def request_emergency_stop_all(
    sessions: async_sessionmaker[AsyncSession],
    *,
    trigger: str,
    reason: str,
    wakers: Mapping[uuid.UUID, EmergencyWaker] | None = None,
    account_ids: Sequence[uuid.UUID] | None = None,
) -> dict[uuid.UUID, uuid.UUID]:
    """«Зупинити все» (ТЗ §10.1): крок 1 для кожного акаунта, кожен — окремою транзакцією, новим запускам — спільний
    `group_id`. `account_ids=None` — усі акаунти з рядком `system_state` локальної БД; викликач (T6.2, T5.6) передає
    акаунти цього комп'ютера (`allowed_host_id`, ТЗ §6.4). Збій одного акаунта не зупиняє решту: після всіх —
    `EmergencyStopAllIncomplete`. Повертає «акаунт → запуск». `wakers` — задача протоколу кожного акаунта."""
    if trigger not in EMERGENCY_TRIGGERS:
        raise ValueError(f"невідомий тригер Emergency Stop {trigger!r}")
    if account_ids is None:
        async with sessions() as session:
            accounts = list(
                (await session.scalars(select(SystemState.account_id).order_by(SystemState.account_id))).all()
            )
    else:
        accounts = list(dict.fromkeys(account_ids))
    group_id = uuid.uuid4()
    started: dict[uuid.UUID, uuid.UUID] = {}
    failed: dict[uuid.UUID, str] = {}
    for account_id in accounts:
        try:
            started[account_id] = await request_emergency_stop(
                sessions,
                account_id=account_id,
                trigger=trigger,
                reason=reason,
                waker=None if wakers is None else wakers.get(account_id),
                group_id=group_id,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — решта акаунтів зупиняється; збій — CRITICAL і виняток наприкінці
            failed[account_id] = type(exc).__name__
            _LOG.critical(
                "emergency_stop_all_account_failed",
                account_id=str(account_id),
                group_id=str(group_id),
                error_type=type(exc).__name__,
            )
    if failed:
        raise EmergencyStopAllIncomplete(failed, started)
    return started


async def _request(
    session: AsyncSession, *, account_id: uuid.UUID, trigger: str, group_id: uuid.UUID | None
) -> uuid.UUID:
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
    run_id = await active_or_new_run(session, account_id=account_id, trigger=trigger, ts_ms=ts, group_id=group_id)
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


# --- Протокол (ТЗ §10.3–§10.4; Б1 §6.4) ---

# Пауза після спроби, що не вдалася (біржа/БД): 500 мс × 2ⁿ до 30 с, jitter ±20 %.
RETRY_INITIAL_MS: Final = 500
RETRY_MAX_MS: Final = 30_000
# Прохід не досяг цілі (крок 6: вхід у дорозі, позиція чи ордер знову є): пауза до нового проходу, 1 с × 2ⁿ до 10 с.
# Коротша за `RETRY_MAX_MS`: нова позиція має закриватися швидко, а невизначений вхід розв'язується за секунди.
PASS_RETRY_INITIAL_MS: Final = 1_000
PASS_RETRY_MAX_MS: Final = 10_000
# Пауза між закриттям (крок 3) і REST-верифікацією (крок 4): позиція в REST Bybit оновлюється із затримкою.
VERIFY_DELAY_MS: Final = 500
# Перекриття дозавантаження fills від початку запуску / створення ордера (як у звірці, Б1 §3).
FILLS_OVERLAP_MS: Final = 60_000
# Скільки останніх помилок кроків тримати для звіту.
REPORT_ERRORS_MAX: Final = 50
EMERGENCY_REASON: Final = "emergency_stop"
_EXCHANGE: Final = "bybit"
# Вхідні ордери в дорозі (ТЗ §10.2): запуск не завершується, поки є хоч один (той самий перелік, що в `RiskGate`).
IN_FLIGHT_ENTRY_STATES: Final = (
    "CREATED",
    "SUBMITTING",
    "SUBMISSION_UNKNOWN",
    "OPEN",
    "PARTIALLY_FILLED",
    "PENDING_CANCEL",
)
# Вхід, який крок 2 скасовує з БД, навіть якщо біржа не показала його серед відкритих (`CREATED` ще не відправлено:
# його закриває `submission` / звірка як `NOT_SENT`).
_CANCELLABLE_ENTRY_STATES: Final = IN_FLIGHT_ENTRY_STATES[1:]
_CLOSE_SIDE: Final = {PositionSide.LONG: "SELL", PositionSide.SHORT: "BUY"}
# Збій цих кроків не повторює їх, а веде далі: скасування і боти не мають затримувати закриття позицій.
_PROCEED_ON_FAILURE: Final = {1: 2, 2: 3}
# Закриття, яке біржа прийняла (не означає «позицію закрито» — це перевіряє крок 4).
_ACCEPTED_CLOSE: Final = frozenset({SubmitOutcome.ACCEPTED.value, SubmitOutcome.FOUND.value})
_POSITION_STOP_TYPES: Final = frozenset(
    {StopOrderType.TAKE_PROFIT, StopOrderType.STOP_LOSS, StopOrderType.TRAILING_STOP}
)
# Стан у БД, у якому ордер не може бути живим на біржі: `submission.cancel_order` його не скасує.
_NOT_CANCELLABLE_STATES: Final = frozenset({"CREATED", *ORDER_TERMINAL_STATES})
# Ордер біржі ще може виконатися (`TRIGGERED` і `UNKNOWN` — теж, fail-safe; див. `ExchangeOrderStatus`).
_LIVE_STATUSES: Final = frozenset(
    {
        ExchangeOrderStatus.NEW,
        ExchangeOrderStatus.PARTIALLY_FILLED,
        ExchangeOrderStatus.UNTRIGGERED,
        ExchangeOrderStatus.TRIGGERED,
        ExchangeOrderStatus.UNKNOWN,
    }
)


@dataclass(frozen=True, slots=True)
class EmergencyPolicy:
    """Параметри протоколу (`Settings`, Б1 §9): `max_attempts` market-закриттів до limit IOC; `alert_interval_ms` —
    нагадування CRITICAL, поки запуск не досяг цілі; `ioc_slippage_pct` — відступ ціни IOC від bid/ask, %."""

    max_attempts: int
    alert_interval_ms: int
    ioc_slippage_pct: Decimal

    def __post_init__(self) -> None:
        for name in ("max_attempts", "alert_interval_ms"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} має бути int ≥ 1")
        if type(self.ioc_slippage_pct) is not Decimal or not Decimal(0) < self.ioc_slippage_pct < Decimal(100):
            raise ValueError("ioc_slippage_pct має бути Decimal у (0, 100)")

    @classmethod
    def from_settings(cls, settings: Settings) -> EmergencyPolicy:
        return cls(
            max_attempts=settings.emergency_max_attempts,
            alert_interval_ms=settings.emergency_alert_interval_s * 1_000,
            ioc_slippage_pct=settings.emergency_ioc_slippage_pct,
        )


class _Kind(StrEnum):
    """Чий відкритий ордер біржі (крок 2 і 5)."""

    FOREIGN = "FOREIGN"  # `tb` чужого `HOST_ID` або зіпсований префікс — не чіпати, CRITICAL раз на запуск
    # TP/SL позиції: без `client_order_id`, тип TP/SL/трейлінг. Скасовується лише на кроці 5, коли входів
    # у дорозі немає і свіже читання символу — 0 (рев'ю 2/3, Б1): інакше це SL живої позиції.
    POSITION_STOP = "POSITION_STOP"
    RECORDED = "RECORDED"  # наш ордер із записом у БД — скасування через `submission.cancel_order`
    UNRECORDED = "UNRECORDED"  # ручний, біржі або наш без запису — скасування адаптером за id біржі


@dataclass(slots=True)
class _Outcome:
    """Результат спроби кроку: `next_step` (`None` — `COMPLETED`), чи чекати перед ним (`wait`: паузою спроби чи
    паузою проходу)."""

    ok: bool
    next_step: int | None
    details: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    wait: str | None = None  # None | "retry" | "pass"


@dataclass(slots=True)
class _Drive:
    """Стан одного виконання запуску в цьому процесі (після рестарту — заново; журнал — у БД)."""

    run: ActiveRun
    close_attempt: int = 0
    closed: list[dict[str, Any]] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)
    ioc_reported: bool = False
    # Символи, чиї fills треба дозавантажити (скасування, що встигли виконатися): крок 6, не на шляху до закриття.
    backfill: dict[str, int] = field(default_factory=dict)


class EmergencyStop:
    """Протокол Emergency Stop одного акаунта (ТЗ §10.3; реалізує `EmergencyWaker`).

    **Одна задача на акаунт.** `start()` запускає задачу asyncio (повторний виклик — нічого); `wake()` лише ставить
    подію; `run_active()` — один прохід до цілі (його викликає задача, тести — напряму). Після рестарту задача сама
    бачить активний запуск (`load_active_run`) і продовжує з `current_step` без звірки (ТЗ §10.4). Запуск `COMPLETED`
    задача не чіпає (повернення на крок 2 — T4.6, частина 3/3).

    **Кроки** (кожна спроба — рядок `emergency_steps`; кожен крок спершу читає факти біржі, тож повтор після рестарту
    не дає подвійних дій). Ціль — символи ботів акаунта в будь-якому статусі + символи `OPEN`-позицій у БД:

    1. боти → `EMERGENCY_STOP` (`bot_status.mark_account_emergency_stop`, окрема транзакція); збій — CRITICAL, далі;
    2. паралельно скасувати відкриті ордери, що можуть збільшити експозицію (не `reduceOnly`): наші — через
       `submission.cancel_order` (write-ahead `PENDING_CANCEL`) і перечитування факту; ручні/без запису, а також наші,
       які БД вважає `CREATED`/термінальними, — адаптером за id біржі (останні — CRITICAL і звірка). TP/SL позиції
       (без id, `reduceOnly`, тип TP/SL/трейлінг), `reduceOnly`-виходи й ручні `reduceOnly` лишаються до кроку 5; `tb`
       чужого `HOST_ID` / зіпсований префікс — не чіпати, один CRITICAL на ордер за запуск. Вхідні ордери акаунта з
       БД у `SUBMITTING`…`PENDING_CANCEL`, яких біржа не показала, — спершу факт за `clientOrderId`. Збій кроку —
       далі до кроку 3: скасування не тримає закриття;
    3. паралельно закрити кожну ненульову позицію `reduceOnly` market розміром біржі (`submit_order(PROTECTION)`);
       SL/TP лишаються. Після `max_attempts` спроб, що відправили закриття, — limit IOC за bid×(1−X%) / ask×(1+X%) до
       `tickSize` і CRITICAL;
    4. REST-верифікація розміру 0; інакше — крок 3;
    5. позиції знову є — крок 3; інакше скасувати решту ордерів (виходи, ручні `reduceOnly`, умовні) і перевірити: 0.
       TP/SL позиції — лише без входів у дорозі й після свіжого читання символу з паузою;
    6. дозавантаження відкладених fills; у БД немає вхідних ордерів акаунта в дорозі, усі не-`STOPPED` боти в
       `EMERGENCY_STOP`, повторна верифікація дає 0/0 → fills символів цілі, звіт, `COMPLETED`; інакше — пауза й новий
       прохід із кроку 1.

    Біржа чи БД недоступні — повтор кроку з паузою (backoff + jitter) і CRITICAL `emergency_stop_reminder` не частіше
    ніж раз на `alert_interval_ms`. Нові входи вже заблоковані `emergency_run_id` (крок 1 тригера). Один прохід за раз
    (`asyncio.Lock`); задача, що завершилась не через `stop()`, — CRITICAL `emergency_stop_task_died`.
    """

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        host_id: str,
        policy: EmergencyPolicy,
        submission_policy: SubmissionPolicy,
        sleeper: Sleep,
        reconcile: ReconcileTrigger | None,
        rng: random.Random | None = None,
    ) -> None:
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._host_id = host_id
        self._policy = policy
        self._submission_policy = submission_policy
        self._sleep = sleeper
        self._reconcile = reconcile
        self._rng = rng if rng is not None else random.Random()  # noqa: S311 — jitter паузи, не криптографія
        self._event = asyncio.Event()
        self._idle = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        # Один прохід за раз: `run_active` кличуть задача й (3/3) звірка через `wake` — два паралельні проходи
        # закривали б спроби один одного як `interrupted` і дублювали дії.
        self._running = asyncio.Lock()
        self._failures = 0
        self._pass_failures = 0
        self._last_alert_ms: int | None = None
        # (запуск, id біржі): ордери `tb` чужого `HOST_ID`, про які вже був CRITICAL.
        self._foreign_reported: set[tuple[uuid.UUID, str]] = set()

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    # --- задача ---

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        """Розбудити задачу акаунта (після коміту запуску тригером). Чужий акаунт — помилка викликача, лог error."""
        if account_id != self._account_id:
            _LOG.error(
                "emergency_wake_wrong_account",
                account_id=str(account_id),
                expected_account_id=str(self._account_id),
                run_id=str(run_id),
            )
            return
        _LOG.info("emergency_woken", account_id=str(account_id), run_id=str(run_id))
        self._idle.clear()
        self._event.set()

    def start(self) -> None:
        """Запустити задачу акаунта (одну). Вона одразу перевіряє активний запуск — продовження після рестарту."""
        if self._task is not None and not self._task.done():
            return
        self._event.set()
        self._idle.clear()
        self._task = asyncio.create_task(self._loop(), name=f"emergency-stop-{self._account_id}")
        self._task.add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Task[None]) -> None:
        if task is not self._task:
            return  # зупинено через `stop()`
        _LOG.critical(
            "emergency_stop_task_died",
            account_id=str(self._account_id),
            cancelled=task.cancelled(),
            error_type=None if task.cancelled() or task.exception() is None else type(task.exception()).__name__,
        )

    async def stop(self) -> None:
        """Зупинити задачу (завершення процесу). Перервана спроба кроку лишається `STARTED` → `interrupted`."""
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def wait_idle(self) -> None:
        """Дочекатися, поки задача обробить усі пробудження (завершення процесу, тести). Лише після `start()`."""
        await self._idle.wait()

    async def _loop(self) -> None:
        while True:
            if not self._event.is_set():
                self._idle.set()
            await self._event.wait()
            self._idle.clear()
            self._event.clear()
            try:
                await self.run_active()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — задача Emergency Stop не має права зупинитися
                _LOG.critical(
                    "emergency_stop_loop_failed", account_id=str(self._account_id), error_type=type(exc).__name__
                )
                await self._backoff(None, step_no=None, error=type(exc).__name__, level="retry")
                self._event.set()

    async def run_active(self) -> ActiveRun | None:
        """Довести активний запуск акаунта до `COMPLETED`. Немає запуску чи він не `RUNNING` — нічого.

        Повертає стан запуску після проходу. Збій читання запуску — виняток (задача повторює з паузою)."""
        async with self._running:
            run = await load_active_run(self._sessions, self._account_id)
            if run is None or run.status != "RUNNING":
                return run
            await self._drive(_Drive(run=run))
            return await load_active_run(self._sessions, self._account_id)

    async def _drive(self, drive: _Drive) -> None:
        run = drive.run
        step = run.current_step
        self._last_alert_ms = monotonic_ms()
        _LOG.warning("emergency_stop_resumed", account_id=str(run.account_id), run_id=str(run.id), step_no=step)
        while True:
            try:
                ref = await begin_step(self._sessions, run.id, step)
            except EmergencyRunNotRunning:
                _LOG.warning("emergency_run_not_running", account_id=str(run.account_id), run_id=str(run.id))
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — журнал недоступний: пауза й повтор того самого кроку
                self._record_error(drive, step, exc)
                await self._backoff(run, step_no=step, error=type(exc).__name__, level="retry")
                continue
            outcome = await self._attempt(drive, ref)
            if outcome.next_step is None:
                return
            if outcome.ok:
                self._failures = 0
            if outcome.wait is not None:
                await self._backoff(run, step_no=step, error=outcome.error, level=outcome.wait)
            step = outcome.next_step

    async def _attempt(self, drive: _Drive, ref: StepRef) -> _Outcome:
        """Виконати спробу кроку й записати результат. Крок 6 при успіху закриває спробу разом із `COMPLETED`."""
        steps: dict[int, Callable[[_Drive, StepRef], Awaitable[_Outcome]]] = {
            1: self._step_bots,
            2: self._step_cancel_entries,
            3: self._step_close,
            4: self._step_verify,
            5: self._step_cancel_rest,
            6: self._step_complete,
        }
        try:
            outcome = await steps[ref.step_no](drive, ref)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — спроба не вдалася: запис, пауза, повтор того самого кроку
            self._record_error(drive, ref.step_no, exc)
            # Кроки 1–2 не тримають закриття (інваріант 6): їх збій — далі; решта — пауза й повтор того самого кроку.
            proceed = _PROCEED_ON_FAILURE.get(ref.step_no)
            outcome = _Outcome(
                ok=False,
                next_step=ref.step_no if proceed is None else proceed,
                error=type(exc).__name__,
                wait="retry" if proceed is None else None,
            )
        if outcome.next_step is None:
            return outcome  # спробу закрито разом із `COMPLETED`
        try:
            await finish_step(self._sessions, ref, ok=outcome.ok, details=outcome.details, error=outcome.error)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — спроба лишилась `STARTED`; наступна закриє її як `interrupted`
            self._record_error(drive, ref.step_no, exc)
            return _Outcome(ok=False, next_step=ref.step_no, error=type(exc).__name__, wait="retry")
        return outcome

    def _record_error(self, drive: _Drive, step_no: int, exc: BaseException) -> None:
        expected = isinstance(exc, ExchangeError | TimeoutError | DBAPIError)
        (_LOG.warning if expected else _LOG.critical)(
            "emergency_step_failed",
            account_id=str(self._account_id),
            run_id=str(drive.run.id),
            step_no=step_no,
            error_type=type(exc).__name__,
            error=str(exc)[:500],
        )
        drive.errors.append({"step_no": step_no, "error_type": type(exc).__name__, "ts_ms": now_ms()})
        del drive.errors[:-REPORT_ERRORS_MAX]

    async def _backoff(self, run: ActiveRun | None, *, step_no: int | None, error: str | None, level: str) -> None:
        if level == "pass":
            self._pass_failures += 1
            delay = min(PASS_RETRY_INITIAL_MS * 2 ** (self._pass_failures - 1), PASS_RETRY_MAX_MS)
        else:
            self._failures += 1
            delay = min(RETRY_INITIAL_MS * 2 ** min(self._failures - 1, 16), RETRY_MAX_MS)
        delay = max(1, int(delay * self._rng.uniform(0.8, 1.2)))
        current = monotonic_ms()
        if self._last_alert_ms is None or current - self._last_alert_ms >= self._policy.alert_interval_ms:
            self._last_alert_ms = current
            _LOG.critical(
                "emergency_stop_reminder",
                account_id=str(self._account_id),
                run_id=None if run is None else str(run.id),
                step_no=step_no,
                error=error,
            )
        await self._sleep(delay)

    # --- кроки ---

    async def _step_bots(self, drive: _Drive, ref: StepRef) -> _Outcome:
        """Крок 1: боти акаунта → `EMERGENCY_STOP`. Кроки 2–3 на ботів не чекають (Б1 §6.4)."""
        try:
            changes = await _retrying(
                self._sessions,
                lambda session: bot_status.mark_account_emergency_stop(session, self._account_id),
                event="emergency_bots_retry",
                run_id=drive.run.id,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — входи вже блокує `emergency_run_id`; повтор — на наступному проході
            self._record_error(drive, ref.step_no, exc)
            return _Outcome(ok=False, next_step=2, error=type(exc).__name__)
        return _Outcome(ok=True, next_step=2, details={"bots": [str(change.bot_id) for change in changes]})

    async def _step_cancel_entries(self, drive: _Drive, ref: StepRef) -> _Outcome:
        """Крок 2: скасувати все, що може збільшити експозицію (див. docstring класу). Скасування — паралельно; збій
        будь-якого ордера чи символу не тримає закриття (далі крок 3)."""
        symbols = await self._target_symbols()
        handled: set[uuid.UUID] = set()
        jobs: list[Callable[[], Awaitable[dict[str, Any]]]] = []
        errors: list[str] = []
        for symbol in symbols:
            try:
                orders = await self._open_orders(symbol)
            except (ExchangeError, TimeoutError) as exc:
                self._record_error(drive, ref.step_no, exc)
                errors.append(f"{symbol}:{type(exc).__name__}")
                continue
            for order in orders:
                kind, row_id = await self._classify(drive, order)
                if row_id is not None:
                    handled.add(row_id)
                if kind in (_Kind.FOREIGN, _Kind.POSITION_STOP) or order.reduce_only:
                    continue
                jobs.append(functools.partial(self._cancel, drive, order, kind, row_id))
        for row_id, symbol in await self._db_entries(exclude=handled):
            jobs.append(functools.partial(self._settle_db_entry, drive, row_id, symbol))
        # Корутини — лише тут: збій циклу вище не лишає незапущених.
        results = await _gather_all([self._guarded(drive, ref.step_no, job()) for job in jobs])
        failed = [result for result in results if result["outcome"] in (CancelOutcome.FAILED.value, "ERROR")]
        ok = not errors and not failed
        return _Outcome(
            ok=ok,
            next_step=3,
            details={"symbols": symbols, "cancels": results, "errors": errors},
            error=None if ok else "cancel_incomplete",
        )

    async def _guarded(self, drive: _Drive, step_no: int, job: Awaitable[dict[str, Any]]) -> dict[str, Any]:
        """Одне скасування: будь-який збій (БД, `OrderConflict`, ліміт) — запис і результат `ERROR`, решта йде далі."""
        try:
            return await job
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — один ордер не тримає інших скасувань і закриття
            self._record_error(drive, step_no, exc)
            return {"outcome": "ERROR", "error_type": type(exc).__name__}

    async def _step_close(self, drive: _Drive, ref: StepRef) -> _Outcome:
        """Крок 3: закрити позиції цілі `reduceOnly` (market; після `max_attempts` спроб — limit IOC), паралельно по
        символах — закриття одного символу, що чекає розв'язання, не затримує інших."""
        sends = await self._close_sends(drive.run.id)
        symbols = await self._target_symbols()
        positions = await self._positions(symbols)
        ioc = sends >= self._policy.max_attempts
        if ioc and positions and not drive.ioc_reported:
            drive.ioc_reported = True
            _LOG.critical(
                "emergency_close_escalated_ioc",
                account_id=str(self._account_id),
                run_id=str(drive.run.id),
                attempt=sends + 1,
                symbols=[position.symbol for position in positions],
            )
        closes = await _gather_all([self._close(drive, position, ioc=ioc) for position in positions])
        sent = sum(1 for item in closes if "outcome" in item)
        accepted = [item for item in closes if item.get("outcome") in _ACCEPTED_CLOSE]
        drive.closed.extend(accepted)
        drive.close_attempt = sends + (1 if sent else 0)
        ok = len(accepted) == len(closes)
        return _Outcome(
            ok=ok,
            next_step=4,
            details={"attempt": drive.close_attempt, "ioc": ioc, "sent": sent, "closes": closes},
            error=None if ok else "close_failed",
        )

    async def _step_verify(self, drive: _Drive, ref: StepRef) -> _Outcome:
        """Крок 4: REST-верифікація 0 позицій цілі; інакше — знову крок 3 (з паузою після `max_attempts`)."""
        await self._sleep(VERIFY_DELAY_MS)
        positions = await self._positions(await self._target_symbols())
        if not positions:
            return _Outcome(ok=True, next_step=5)
        escalated = drive.close_attempt >= self._policy.max_attempts
        return _Outcome(
            ok=False,
            next_step=3,
            details={"open": [_position_details(position) for position in positions]},
            error="positions_open",
            wait="retry" if escalated else None,
        )

    async def _step_cancel_rest(self, drive: _Drive, ref: StepRef) -> _Outcome:
        """Крок 5: позиції немає — скасувати решту ордерів цілі (крім чужих) і перевірити, що їх 0.

        TP/SL позиції — лише коли входів у дорозі немає і свіже читання символу (після паузи) — 0: інакше вхід, що
        виконався після читання позицій, лишився б без SL (рев'ю 2/3, Б1). Після закриття позиції Bybit сам переводить
        їх у `Deactivated` (рішення 0035), тож зазвичай їх тут уже немає."""
        symbols = await self._target_symbols()
        positions = await self._positions(symbols)
        if positions:
            # Позиція з'явилась після кроку 4 (пізній вхід): її SL не знімаємо — спершу закриття.
            return _reappeared(positions)
        results: list[dict[str, Any]] = []
        stops: list[ExchangeOrder] = []
        for symbol in symbols:
            for order in await self._open_orders(symbol):
                kind, row_id = await self._classify(drive, order)
                if kind is _Kind.FOREIGN:
                    continue
                if kind is _Kind.POSITION_STOP:
                    stops.append(order)
                    continue
                results.append(await self._guarded(drive, ref.step_no, self._cancel(drive, order, kind, row_id)))
        if stops:
            in_flight = await self._entries_in_flight()
            if in_flight:
                return _Outcome(
                    ok=False,
                    next_step=6,
                    details={"cancels": results, "stops_kept": [o.exchange_order_id for o in stops]},
                    error="entries_in_flight",
                )
            await self._sleep(VERIFY_DELAY_MS)
            fresh = await self._positions(sorted({order.symbol for order in stops}))
            if fresh:
                return _reappeared(fresh)
            for order in stops:
                results.append(await self._guarded(drive, ref.step_no, self._cancel_unrecorded(order)))
        remaining: list[str] = []
        for symbol in symbols:
            for order in await self._open_orders(symbol):
                kind, _ = await self._classify(drive, order)
                if kind is not _Kind.FOREIGN:
                    remaining.append(order.exchange_order_id)
        if remaining:
            return _Outcome(
                ok=False,
                next_step=5,
                details={"cancels": results, "remaining": remaining},
                error="orders_remaining",
                wait="retry",
            )
        return _Outcome(ok=True, next_step=6, details={"cancels": results})

    async def _step_complete(self, drive: _Drive, ref: StepRef) -> _Outcome:
        """Крок 6: немає вхідних ордерів у дорозі, усі не-`STOPPED` боти в `EMERGENCY_STOP`, біржа 0/0 → звіт і
        `COMPLETED`; інакше — новий прохід. Спершу — відкладені дозавантаження fills (вхід, що встиг виконатися,
        виходить із «дороги» лише через fills) і пауза: REST позицій відстає від виконання."""
        await self._backfill_pending(drive)
        await self._sleep(VERIFY_DELAY_MS)
        in_flight = await self._entries_in_flight()
        bots = await self._bots_not_stopped()
        symbols = await self._target_symbols()
        positions = await self._positions(symbols)
        orders: list[str] = []
        if not positions:  # позиція є — одразу новий прохід (закриття), без читання ордерів, що може падати
            for symbol in symbols:
                for order in await self._open_orders(symbol):
                    kind, _ = await self._classify(drive, order)
                    if kind is not _Kind.FOREIGN:
                        orders.append(order.exchange_order_id)
        if in_flight or bots or positions or orders:
            return _Outcome(
                ok=False,
                next_step=1,
                details={
                    "entries_in_flight": [str(order_id) for order_id in in_flight],
                    "bots_not_stopped": [str(bot_id) for bot_id in bots],
                    "positions": [_position_details(position) for position in positions],
                    "orders": orders,
                },
                error="target_not_reached",
                wait="pass",
            )
        await self._backfill(symbols, start_ms=drive.run.started_at_ms - FILLS_OVERLAP_MS)
        report = await self._report(drive, symbols)
        await self._complete(drive.run, ref, report)
        self._failures = 0
        self._pass_failures = 0
        _LOG.critical(
            "emergency_stop_completed",
            account_id=str(self._account_id),
            run_id=str(drive.run.id),
            closed=len(drive.closed),
            errors=len(drive.errors),
        )
        return _Outcome(ok=True, next_step=None)

    # --- біржа ---

    async def _open_orders(self, symbol: str) -> list[ExchangeOrder]:
        return await asyncio.wait_for(
            self._adapter.fetch_open_orders(priority=RequestPriority.PROTECTION, symbol=symbol), CHECK_TIMEOUT_S
        )

    async def _positions(self, symbols: Sequence[str]) -> list[ExchangePosition]:
        if not symbols:
            return []
        positions = await asyncio.wait_for(
            self._adapter.fetch_positions(priority=RequestPriority.PROTECTION, symbols=list(symbols)), CHECK_TIMEOUT_S
        )
        wanted = set(symbols)
        return [position for position in positions if position.symbol in wanted and position.qty > 0]

    async def _classify(self, drive: _Drive, order: ExchangeOrder) -> tuple[_Kind, uuid.UUID | None]:
        """Чий ордер і, для нашого, id запису в БД."""
        origin = client_order_id_origin(order.client_order_id)
        if origin is ClientOrderIdOrigin.BOT_PREFIX_MALFORMED or (
            origin is ClientOrderIdOrigin.BOT and client_order_host_id(order.client_order_id) != self._host_id
        ):
            self._report_foreign(drive, order)
            return _Kind.FOREIGN, None
        async with self._sessions() as session:
            row = await find_account_order(session, self._account_id, order)
        if row is not None and row.client_order_id is not None:
            return _Kind.RECORDED, row.id
        # Тип TP/SL/трейлінг без `orderLinkId` — TP/SL позиції незалежно від прапорця `reduceOnly` (позицію такий ордер
        # не відкриває; на Testnet `reduceOnly=true` перевірено лише для TP/SL у `Full`): SL живої позиції крок 2 не
        # знімає. Ручний умовний вхід (`CONDITIONAL`) — не TP/SL.
        if order.client_order_id is None and order.stop_order_type in _POSITION_STOP_TYPES:
            return _Kind.POSITION_STOP, None
        if origin is ClientOrderIdOrigin.BOT:
            # Наш `HOST_ID`, а запису немає (write-ahead завжди раніше за біржу): аномалія, скасування — адаптером.
            _LOG.critical(
                "emergency_unrecorded_bot_order",
                account_id=str(self._account_id),
                run_id=str(drive.run.id),
                symbol=order.symbol,
                client_order_id=order.client_order_id,
                exchange_order_id=order.exchange_order_id,
            )
        return _Kind.UNRECORDED, None

    def _report_foreign(self, drive: _Drive, order: ExchangeOrder) -> None:
        key = (drive.run.id, order.exchange_order_id)
        if key in self._foreign_reported:
            return
        self._foreign_reported.add(key)
        _LOG.critical(
            "emergency_foreign_host_order",
            account_id=str(self._account_id),
            run_id=str(drive.run.id),
            symbol=order.symbol,
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
        )

    async def _cancel(
        self, drive: _Drive, order: ExchangeOrder, kind: _Kind, row_id: uuid.UUID | None
    ) -> dict[str, Any]:
        if kind is not _Kind.RECORDED or row_id is None:
            return await self._cancel_unrecorded(order)
        async with self._sessions() as session:
            state = await session.scalar(select(Order.state).where(Order.id == row_id))
        if state in _NOT_CANCELLABLE_STATES:
            # Біржа показує ордер живим, а БД — `CREATED` чи термінальний (рев'ю 2/3, Б2/В2): факт — з біржі, тож
            # скасування адаптером за id біржі, CRITICAL і звірка. `submission.cancel_order` такий ордер не скасує.
            # Спершу — факт за `clientOrderId`: список відкритих REST відстає від WS (~1 с), і термінальний у БД ордер
            # там ще видно — тоді це не аномалія.
            fact = await self._read_fact(row_id, order.symbol)
            if fact is not None and fact.status not in _LIVE_STATUSES:
                return {
                    "order_id": str(row_id),
                    "symbol": order.symbol,
                    "outcome": "STALE_OPEN_LIST",
                    "exchange_status": fact.status.value,
                }
            _LOG.critical(
                "emergency_order_state_contradicts_exchange",
                account_id=str(self._account_id),
                run_id=str(drive.run.id),
                order_id=str(row_id),
                state=state,
                exchange_order_id=order.exchange_order_id,
                exchange_status=order.status.value,
            )
            await self._trigger("emergency_order_anomaly")
            return await self._cancel_unrecorded(order) | {"order_id": str(row_id), "state": state}
        return await self._cancel_recorded(drive, row_id, order.symbol)

    async def _cancel_unrecorded(self, order: ExchangeOrder) -> dict[str, Any]:
        """Ордер без запису в БД (ручний, біржі, TP/SL позиції) — адаптером за id біржі (правило trading-core)."""
        result: dict[str, Any] = {"exchange_order_id": order.exchange_order_id, "symbol": order.symbol}
        try:
            await asyncio.wait_for(
                self._adapter.cancel_order(
                    priority=RequestPriority.PROTECTION,
                    symbol=order.symbol,
                    exchange_order_id=order.exchange_order_id,
                ),
                CHECK_TIMEOUT_S,
            )
        except OrderNotActive:
            outcome = CancelOutcome.NOT_ACTIVE
        except (ExchangeError, TimeoutError) as exc:
            outcome = CancelOutcome.FAILED
            result["error_type"] = type(exc).__name__
        else:
            outcome = CancelOutcome.REQUESTED
        _LOG.warning(
            "emergency_cancel_unrecorded",
            account_id=str(self._account_id),
            outcome=outcome.value,
            client_order_id=order.client_order_id,
            **result,
        )
        return result | {"outcome": outcome.value}

    async def _cancel_recorded(self, drive: _Drive, order_id: uuid.UUID, symbol: str) -> dict[str, Any]:
        """Записаний ордер: `submission.cancel_order` і факт біржі (рев'ю 1/3, (а)–(б)).

        Після `REQUESTED` чи `NOT_ACTIVE` без факту — перечитати ордер за `clientOrderId` і застосувати факт, щоб
        `PENDING_CANCEL` не висів до WS; `ANOMALY` — тригер звірки; виконано більше, ніж fills у БД, — дозавантажити
        fills символу."""
        cancelled = await cancel_recorded_order(
            self._sessions, self._adapter, order_id, account_id=self._account_id, reason=EMERGENCY_REASON
        )
        result = cancelled.result
        fact = result.exchange_order
        applied = cancelled.applied
        if fact is None and result.outcome in (CancelOutcome.REQUESTED, CancelOutcome.NOT_ACTIVE):
            fact = await self._read_fact(order_id, symbol)
            if fact is not None:
                applied = await self._apply_fact(fact)
        await self._after_fact(drive, order_id, symbol, fact, applied)
        return {
            "order_id": str(order_id),
            "symbol": symbol,
            "outcome": result.outcome.value,
            "exchange_status": None if fact is None else fact.status.value,
            "applied": None if applied is None else applied.value,
        }

    async def _settle_db_entry(self, drive: _Drive, order_id: uuid.UUID, symbol: str) -> dict[str, Any]:
        """Вхід із БД, якого біржа не показала серед відкритих: спершу факт за `clientOrderId`.

        Живий — скасування; термінальний — застосувати факт (без зайвого запиту скасування після рестарту);
        біржа його не знає або факт не прочитано — нічого: невідправлений вхід розв'язує `submission` / звірка, а
        крок 6 його чекає."""
        fact = await self._read_fact(order_id, symbol)
        if fact is not None and fact.status in _LIVE_STATUSES:
            return await self._cancel_recorded(drive, order_id, symbol)
        applied = None if fact is None else await self._apply_fact(fact)
        await self._after_fact(drive, order_id, symbol, fact, applied)
        return {
            "order_id": str(order_id),
            "symbol": symbol,
            "outcome": "NOT_ON_EXCHANGE" if fact is None else "FACT_APPLIED",
            "exchange_status": None if fact is None else fact.status.value,
            "applied": None if applied is None else applied.value,
        }

    async def _after_fact(
        self,
        drive: _Drive,
        order_id: uuid.UUID,
        symbol: str,
        fact: ExchangeOrder | None,
        applied: OrderApplyOutcome | None,
    ) -> None:
        """`ANOMALY` — тригер звірки; біржа виконала більше, ніж fills у БД, — дозавантажити fills символу на кроці 6
        (не на шляху до закриття: рев'ю 2/3, В3)."""
        if applied is OrderApplyOutcome.ANOMALY:
            await self._trigger("emergency_order_anomaly")
        if fact is None or fact.filled_qty <= 0:
            return
        async with self._sessions() as session:
            row = await session.get(Order, order_id, populate_existing=True)
        if row is not None and row.filled_qty < fact.filled_qty:
            start = row.created_at_ms - FILLS_OVERLAP_MS
            drive.backfill[symbol] = min(start, drive.backfill.get(symbol, start))

    async def _read_fact(self, order_id: uuid.UUID, symbol: str) -> ExchangeOrder | None:
        async with self._sessions() as session:
            client_order_id = await session.scalar(select(Order.client_order_id).where(Order.id == order_id))
        if client_order_id is None:
            return None
        try:
            return await asyncio.wait_for(
                self._adapter.fetch_order_by_client_id(
                    priority=RequestPriority.PROTECTION, symbol=symbol, client_order_id=client_order_id
                ),
                CHECK_TIMEOUT_S,
            )
        except (ExchangeError, TimeoutError) as exc:
            _LOG.warning(
                "emergency_cancel_fact_unread", order_id=str(order_id), symbol=symbol, error_type=type(exc).__name__
            )
            return None

    async def _apply_fact(self, fact: ExchangeOrder) -> OrderApplyOutcome:
        for attempt in range(1, REQUEST_ATTEMPTS + 1):
            try:
                async with self._sessions() as session, session.begin():
                    return await apply_exchange_order(
                        session, account_id=self._account_id, order=fact, source="REST", reason=EMERGENCY_REASON
                    )
            except OrderConflict:
                if attempt == REQUEST_ATTEMPTS:
                    raise
        raise AssertionError("недосяжно")  # pragma: no cover

    async def _close(self, drive: _Drive, position: ExchangePosition, *, ioc: bool) -> dict[str, Any]:
        """Одне закриття позиції біржі розміром біржі; SL/TP позиції не чіпаються."""
        details: dict[str, Any] = _position_details(position) | {"ioc": ioc}
        try:
            bot_id, mode, position_id = await self._close_owner(position)
            price: Decimal | None = None
            if ioc:
                price = await self._ioc_price(position, mode)
                details["price"] = price
            order = NewOrder(
                account_id=self._account_id,
                mode=mode,
                bot_id=bot_id,
                origin="BOT",
                symbol=position.symbol,
                side=_CLOSE_SIDE[position.side],
                order_type="MARKET" if price is None else "LIMIT",
                reduce_only=True,
                qty=position.qty,
                position_id=position_id,
                price=price,
                time_in_force=None if price is None else "IOC",
            )
            async with self._sessions() as session:
                ref = await create_order(session, order, host_id=self._host_id)
                await session.commit()
            details["order_id"] = str(ref.id)
            result = await submit_order(
                self._sessions,
                self._adapter,
                ref,
                priority=RequestPriority.PROTECTION,
                policy=self._submission_policy,
                sleeper=self._sleep,
                host_id=self._host_id,
                reconcile=self._reconcile,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — закриття цієї позиції не вдалося; верифікація (крок 4) повторить
            self._record_error(drive, 3, exc)
            return details | {"error": type(exc).__name__}
        details["outcome"] = result.outcome.value
        (_LOG.warning if result.outcome in (SubmitOutcome.ACCEPTED, SubmitOutcome.FOUND) else _LOG.critical)(
            "emergency_close_sent",
            account_id=str(self._account_id),
            run_id=str(drive.run.id),
            client_order_id=result.order.client_order_id,
            **{key: str(value) for key, value in details.items()},
        )
        return details

    async def _close_owner(self, position: ExchangePosition) -> tuple[uuid.UUID, str, uuid.UUID | None]:
        """Бот і позиція в БД для ордера закриття: `OPEN`-позиція символу тієї самої сторони, інакше бот символу
        (спершу не `STOPPED`). Ручна позиція без бота символу в ціль не входить."""
        async with self._sessions() as session:
            row = (
                await session.execute(
                    select(Position)
                    .where(
                        Position.account_id == self._account_id,
                        Position.symbol == position.symbol,
                        Position.status == "OPEN",
                    )
                    .order_by(Position.opened_at_ms.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            if row is not None and row.side == position.side.value:
                return row.bot_id, row.mode, row.id
            bot = (
                await session.execute(
                    select(Bot)
                    .where(Bot.account_id == self._account_id, Bot.symbol == position.symbol)
                    .order_by(case((Bot.status == "STOPPED", 1), else_=0), Bot.updated_at_ms.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
        if bot is None:
            raise LookupError(f"немає бота символу {position.symbol} для ордера закриття")
        return bot.id, bot.mode, None

    async def _ioc_price(self, position: ExchangePosition, mode: str) -> Decimal:
        """Ціна агресивного limit IOC: лонг — bid × (1 − X/100) вниз до `tickSize`, шорт — ask × (1 + X/100) вгору.

        TODO(verify-bybit): межа ціни ордера Bybit (price limit / band від mark) може відхилити ціну далі за X% — тест
        на Testnet. Немає `tickSize` у кеші інструментів — `LookupError` (спроба кроку не вдалася)."""
        async with self._sessions() as session:
            tick = await session.scalar(
                select(InstrumentRow.tick_size).where(
                    InstrumentRow.exchange == _EXCHANGE,
                    InstrumentRow.mode == mode,
                    InstrumentRow.symbol == position.symbol,
                )
            )
        if tick is None:
            raise LookupError(f"немає tickSize {position.symbol} ({mode}) для ціни IOC")
        ticker = await asyncio.wait_for(
            self._adapter.fetch_ticker(priority=RequestPriority.PROTECTION, symbol=position.symbol), CHECK_TIMEOUT_S
        )
        share = self._policy.ioc_slippage_pct / Decimal(100)
        if position.side is PositionSide.LONG:
            price = floor_to_step(ticker.bid * (Decimal(1) - share), tick)
        else:
            price = ceil_to_step(ticker.ask * (Decimal(1) + share), tick)
        if price <= 0:
            raise ValueError(f"ціна IOC {price} ≤ 0")
        return price

    async def _backfill(self, symbols: Sequence[str], *, start_ms: int) -> None:
        """Дозавантажити fills символів (позиції й звіт). Збій — warning: звіт піде з тим, що є в БД."""
        for symbol in symbols:
            try:
                await backfill_fills(
                    self._sessions,
                    self._adapter,
                    account_id=self._account_id,
                    start_ms=max(0, start_ms),
                    symbol=symbol,
                    # Дозавантаження — не захисна дія (Б1 §8): не стоїть у черзі перед SL і закриттями.
                    priority=RequestPriority.RECONCILE,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — не блокує протокол; fills дозавантажить звірка
                _LOG.warning(
                    "emergency_backfill_failed",
                    account_id=str(self._account_id),
                    symbol=symbol,
                    error_type=type(exc).__name__,
                )

    async def _backfill_pending(self, drive: _Drive) -> None:
        pending, drive.backfill = drive.backfill, {}
        for symbol, start in sorted(pending.items()):
            await self._backfill([symbol], start_ms=start)

    async def _trigger(self, reason: str) -> None:
        if self._reconcile is None:
            _LOG.critical("emergency_reconcile_not_connected", account_id=str(self._account_id), reason=reason)
            return
        try:
            await self._reconcile(reason)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — тригер не спрацював: CRITICAL, протокол іде далі
            _LOG.critical(
                "emergency_reconcile_trigger_failed",
                account_id=str(self._account_id),
                reason=reason,
                error_type=type(exc).__name__,
            )

    # --- БД ---

    async def _target_symbols(self) -> list[str]:
        """Ціль (рішення 0031 п. 6): символи ботів акаунта в будь-якому статусі + символи `OPEN`-позицій у БД."""
        async with self._sessions() as session:
            bots = (await session.scalars(select(Bot.symbol).where(Bot.account_id == self._account_id))).all()
            positions = (
                await session.scalars(
                    select(Position.symbol).where(Position.account_id == self._account_id, Position.status == "OPEN")
                )
            ).all()
        return sorted(set(bots) | set(positions))

    async def _db_entries(self, *, exclude: set[uuid.UUID]) -> list[tuple[uuid.UUID, str]]:
        """Вхідні ордери акаунта, які ще можуть бути на біржі (`SUBMITTING`…`PENDING_CANCEL`)."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Order.id, Order.symbol)
                    .where(
                        Order.account_id == self._account_id,
                        Order.reduce_only.is_(False),
                        Order.state.in_(_CANCELLABLE_ENTRY_STATES),
                        Order.client_order_id.is_not(None),
                    )
                    .order_by(Order.created_at_ms)
                )
            ).all()
        return [(row.id, row.symbol) for row in rows if row.id not in exclude]

    async def _close_sends(self, run_id: uuid.UUID) -> int:
        """Скільки закритих спроб кроку 3 запуску відправили закриття (`details.sent` > 0: дійшло до `submit_order`):
        лише вони рахуються до `max_attempts` — спроба, що не прочитала позицій чи впала до відправки, не наближає limit
        IOC. З журналу — після рестарту лічильник той самий."""
        async with self._sessions() as session:
            count = await session.scalar(
                select(func.count()).where(
                    EmergencyStep.run_id == run_id,
                    EmergencyStep.step_no == 3,
                    EmergencyStep.status != "STARTED",
                    func.coalesce(EmergencyStep.details["sent"].as_integer(), 0) > 0,
                )
            )
        return int(count or 0)

    async def _bots_not_stopped(self) -> list[uuid.UUID]:
        """Боти акаунта не в `STOPPED` і не в `EMERGENCY_STOP` (крок 1 ще не дійшов до них) — `COMPLETED` не настає."""
        async with self._sessions() as session:
            return list(
                (
                    await session.scalars(
                        select(Bot.id).where(
                            Bot.account_id == self._account_id, Bot.status.not_in(("STOPPED", "EMERGENCY_STOP"))
                        )
                    )
                ).all()
            )

    async def _entries_in_flight(self) -> list[uuid.UUID]:
        async with self._sessions() as session:
            return list(
                (
                    await session.scalars(
                        select(Order.id).where(
                            Order.account_id == self._account_id,
                            Order.reduce_only.is_(False),
                            Order.state.in_(IN_FLIGHT_ENTRY_STATES),
                        )
                    )
                ).all()
            )

    async def _report(self, drive: _Drive, symbols: list[str]) -> dict[str, Any]:
        """Звіт (ТЗ §10.3 п. 6): позиції, fills, PnL, помилки — з БД від початку запуску і з цього виконання."""
        started = drive.run.started_at_ms
        async with self._sessions() as session:
            fills = (
                await session.execute(
                    select(func.count(), func.coalesce(func.sum(Fill.fee), 0)).where(
                        Fill.account_id == self._account_id, Fill.ts_ms >= started
                    )
                )
            ).one()
            pnl = (
                await session.execute(
                    select(func.count(), func.coalesce(func.sum(Position.realized_pnl), 0)).where(
                        Position.account_id == self._account_id,
                        Position.closed_at_ms.is_not(None),
                        Position.closed_at_ms >= started,
                    )
                )
            ).one()
            still_open = await session.scalar(
                select(func.count()).where(Position.account_id == self._account_id, Position.status == "OPEN")
            )
            attempts = (
                await session.execute(
                    select(EmergencyStep.step_no, func.count())
                    .where(EmergencyStep.run_id == drive.run.id)
                    .group_by(EmergencyStep.step_no)
                )
            ).all()
        return {
            "symbols": symbols,
            "closed": drive.closed,
            "fills": {"count": int(fills[0]), "fees": Decimal(fills[1])},
            "positions_closed": {"count": int(pnl[0]), "realized_pnl": Decimal(pnl[1])},
            # Позиції в БД, які PPM / звірка ще не фіналізували (біржа вже 0).
            "positions_open_in_db": int(still_open or 0),
            "attempts": {str(step_no): int(count) for step_no, count in attempts},
            "errors": drive.errors,
            "foreign_orders": sorted(
                exchange_id for run_id, exchange_id in self._foreign_reported if run_id == drive.run.id
            ),
        }

    async def _complete(self, run: ActiveRun, ref: StepRef, report: dict[str, Any]) -> None:
        """Спроба кроку 6 `SUCCEEDED` і запуск `COMPLETED` зі звітом — однією транзакцією (лише `emergency_*`)."""
        payload = _json_details(report)

        async def write(session: AsyncSession) -> None:
            ts = now_ms()
            done = (
                await session.execute(
                    update(EmergencyRun)
                    .where(EmergencyRun.id == run.id, EmergencyRun.status == "RUNNING")
                    .values(status="COMPLETED", completed_at_ms=ts, report=payload, current_step=6)
                    .returning(EmergencyRun.id)
                )
            ).scalar_one_or_none()
            if done is None:
                raise EmergencyRunNotRunning(f"запуск {run.id} уже не RUNNING")
            await session.execute(
                update(EmergencyStep)
                .where(EmergencyStep.id == ref.id, EmergencyStep.status == "STARTED")
                .values(status="SUCCEEDED", finished_at_ms=ts, details={"report": True})
            )

        await _retrying(self._sessions, write, event="emergency_complete_retry", run_id=run.id)


async def _gather_all(jobs: Sequence[Awaitable[_T]]) -> list[_T]:
    """Паралельно, як `gather`; якщо одна гілка кинула (`CancelledError` під час `stop()`), решта скасовується й
    дочікується — після збою протокол не лишає «осиротілих» скасувань чи закриттів."""
    tasks = [asyncio.ensure_future(job) for job in jobs]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def _reappeared(positions: list[ExchangePosition]) -> _Outcome:
    return _Outcome(
        ok=False,
        next_step=3,
        details={"open": [_position_details(position) for position in positions]},
        error="position_reappeared",
    )


def _position_details(position: ExchangePosition) -> dict[str, Any]:
    return {"symbol": position.symbol, "side": position.side.value, "qty": position.qty}
