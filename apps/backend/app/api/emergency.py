"""Emergency Stop з API (ТЗ §10, §16, T6.2 3/4, рішення 0054 п. 9–10).

`GET …/emergency-stop/steps` (T6.10) лише читає журнал активного запуску для UI.

Запуск для акаунта і «Зупинити все» підтвердження людини не потребують: зупинка лише зменшує ризик, а діалог
із токеном у паніці заважав би. Пишуться `Idempotency-Key` (без рядка в сховищі ключів — повтор продовжує
активний запуск) і `audit_log` без `confirmed`. Акаунти — лише цього `HOST_ID`. Задача протоколу шукається
в мить `wake` (після коміту запуску). Немає задачі — запуск усе одно записано (входи заблоковано), у відповіді
`unattended`: позиції закриває людина на біржі, доки процес не збере акаунт.

Вихід — лише з підтвердженням (`RELEASE EMERGENCY …` / `RELEASE EMERGENCY ALL`), окремий `audit_log`
`emergency.release` на кожен акаунт, і лише адаптером цього акаунта з реєстру. `EmergencyReleaseRefused`
стає кодом помилки; `left` — боти, що лишились `EMERGENCY_STOP`.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Mapping
from typing import Annotated, Any, Final

from fastapi import APIRouter, Depends, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.base import ApiModel
from app.api.common import AccountIdPath, audit_after, idempotency_key
from app.api.confirm import (
    MAX_CONFIRM_PHRASE_LEN,
    Confirmation,
    confirm_action,
    confirmation_headers,
    release_emergency_all_phrase,
    release_emergency_phrase,
)
from app.api.context import context, db_sessions, require_instance_lock
from app.api.control import TradingControl, require_assembled_adapter
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.models import (
    AUDIT_ACTION_EMERGENCY_RELEASE,
    AUDIT_ACTION_EMERGENCY_STOP,
    AUDIT_ACTION_EMERGENCY_STOP_ALL,
)
from app.core.logging import get_logger
from app.exchange.models import ExchangeAccount
from app.protection.emergency import (
    EmergencyReleaseRefused,
    EmergencyStopAllIncomplete,
    EmergencyWaker,
    LogOnlyEmergency,
    ReleaseResult,
    release_emergency_stop,
    request_emergency_stop,
    request_emergency_stop_all,
)
from app.risk.models import EmergencyRun, EmergencyStep

_log = get_logger("app.api")

router = APIRouter(prefix="/system", tags=["system"])

ConfirmationHeaders = Annotated[Confirmation, Depends(confirmation_headers)]

_TRIGGER = "UI"
_STOP_REASON = "ui"
_STOP_ALL_REASON = "ui_stop_all"
# The UI shows recent attempts, not the whole journal of a long outage.
_STEP_LIMIT: Final = 48
# Stored errors are short codes. Exception text can carry host details, so it stays out of the response.
_SAFE_STEP_ERROR: Final = re.compile(r"^[A-Za-z0-9_]{1,64}$")


class EmergencyStopStarted(ApiModel):
    account_id: uuid.UUID
    """Акаунт, для якого записано запуск."""
    run_id: uuid.UUID
    """Запуск Emergency Stop. Повторний тригер повертає той самий активний запуск."""
    unattended: bool
    """`true` — задачу протоколу не підключено: входи заблоковано, позиції цим процесом не закриваються."""


class StartedAccount(ApiModel):
    account_id: uuid.UUID
    """Акаунт, для якого запуск записано."""
    run_id: uuid.UUID
    """Його запуск."""


class FailedAccount(ApiModel):
    account_id: uuid.UUID
    """Акаунт, для якого запуск не записано."""
    error: str
    """Ім'я типу винятку, без тексту (текст може містити деталі з'єднання)."""


class EmergencyStopAllResult(ApiModel):
    started: list[StartedAccount]
    """Акаунти, для яких запуск записано."""
    failed: list[FailedAccount]
    """Акаунти, для яких запуск не записано. Решта вже зупиняється."""
    unattended: list[uuid.UUID]
    """Запуск записано, але задачі протоколу немає: позиції закрити вручну на біржі."""


class EmergencyReleased(ApiModel):
    account_id: uuid.UUID
    """Акаунт, що вийшов з Emergency Stop."""
    run_id: uuid.UUID
    """Запуск, переведений у `RELEASED`."""
    stopped: list[uuid.UUID]
    """Боти, що стали `STOPPED`."""
    left: list[uuid.UUID]
    """Боти, що лишились `EMERGENCY_STOP` (повтор — коли позицію фіналізовано)."""
    abandoned: list[uuid.UUID]
    """Невідправлені `CREATED`-ордери, закриті `NOT_SENT` під час виходу."""


class ReleaseRefusal(ApiModel):
    account_id: uuid.UUID
    """Акаунт, вихід якого відхилено."""
    problem: str
    """Код `EmergencyReleaseRefused.problem`."""
    details: dict[str, Any]
    """Деталі відмови (ідентифікатори), без тексту винятків біржі."""


class EmergencyReleaseAllResult(ApiModel):
    released: list[EmergencyReleased]
    """Акаунти, що вийшли."""
    refused: list[ReleaseRefusal]
    """Акаунти, чий вихід відхилено. Продовження — новий `Idempotency-Key`."""
    skipped: list[uuid.UUID]
    """Активний запуск є, але акаунт не зібраний: біржу цим процесом не перевірити."""


def _host_id(request: Request) -> str:
    host_id = context(request).settings.host_id
    if not host_id:
        raise ApiError(
            409,
            ErrorCode.HOST_ID_NOT_CONFIGURED,
            "HOST_ID не задано на цьому комп'ютері (ТЗ §6.4)",
        )
    return host_id


async def _own_account(session: AsyncSession, account_id: uuid.UUID, host_id: str) -> ExchangeAccount:
    account = await session.get(ExchangeAccount, account_id)
    if account is None:
        raise ApiError(404, ErrorCode.ACCOUNT_NOT_FOUND, "Акаунта немає")
    if account.allowed_host_id != host_id:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Акаунт іншого комп'ютера цей процес не зупиняє і не відпускає (ТЗ §6.4)",
            details={"command": "emergency", "reason": "foreign_host"},
        )
    return account


class _LateWaker:
    """Шукає задачу акаунта в мить `wake` (після коміту), а не коли натиснули кнопку."""

    def __init__(self, trading: TradingControl | None) -> None:
        self._trading = trading
        self.unattended: set[uuid.UUID] = set()

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        target: EmergencyWaker | None = None if self._trading is None else self._trading.emergency_waker(account_id)
        if target is None:
            self.unattended.add(account_id)
            target = LogOnlyEmergency(_TRIGGER)
        target.wake(account_id=account_id, run_id=run_id)


def _ids(values: list[uuid.UUID]) -> list[str]:
    return [str(item) for item in values]


def _phrase_or_422(phrase: str) -> str:
    if len(phrase) > MAX_CONFIRM_PHRASE_LEN:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Назва акаунта задовга для фрази підтвердження")
    return phrase


def _release_error(exc: EmergencyReleaseRefused, *, command: str) -> ApiError:
    details = {**exc.details, "command": command, "reason": exc.problem}
    if exc.problem == "confirmation_rejected":
        return ApiError(
            403,
            ErrorCode.CONFIRMATION_INVALID,
            "Підтвердження не підходить до цього виходу: зробіть його ще раз після завершення запуску",
            details=details,
        )
    return ApiError(409, ErrorCode.COMMAND_REFUSED, f"Вихід з Emergency Stop відхилено: {exc.problem}", details=details)


def _released(account_id: uuid.UUID, result: ReleaseResult) -> EmergencyReleased:
    return EmergencyReleased(
        account_id=account_id,
        run_id=result.run_id,
        stopped=list(result.stopped),
        left=list(result.left),
        abandoned=list(result.abandoned),
    )


def _stop_all_result(
    started: Mapping[uuid.UUID, uuid.UUID], failed: Mapping[uuid.UUID, str], unattended: set[uuid.UUID]
) -> EmergencyStopAllResult:
    return EmergencyStopAllResult(
        started=[StartedAccount(account_id=account_id, run_id=run_id) for account_id, run_id in started.items()],
        failed=[FailedAccount(account_id=account_id, error=error) for account_id, error in failed.items()],
        unattended=sorted(unattended, key=str),
    )


@router.post(
    "/accounts/{account_id}/emergency-stop",
    status_code=202,
    response_model=EmergencyStopStarted,
    summary="Emergency Stop акаунта",
    responses={
        404: {"model": ErrorResponse, "description": "Акаунта немає (ACCOUNT_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": "Акаунт іншого комп'ютера (COMMAND_REFUSED, foreign_host) або HOST_ID не задано",
        },
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "Крок 1 протоколу, тригер `UI`. Підтвердження людини не потрібне. Повтор (навіть з тим самим "
        "`Idempotency-Key`) продовжує активний запуск і не створює другого. Відповідь у сховищі ключів не "
        "зберігається: недоступне сховище зупинку не блокує. БД недоступна — закрити позиції вручну на біржі "
        "(рішення 0054 п. 10). Акаунт без задачі протоколу: запуск записано, позиції цим процесом не закриваються."
    ),
)
async def start_account_emergency_stop(account_id: AccountIdPath, request: Request) -> EmergencyStopStarted:
    sessions = db_sessions(request)
    host_id = _host_id(request)
    async with sessions() as session:
        await _own_account(session, account_id, host_id)
    waker = _LateWaker(context(request).trading)
    try:
        run_id = await asyncio.shield(
            request_emergency_stop(
                sessions,
                account_id=account_id,
                trigger=_TRIGGER,
                reason=_STOP_REASON,
                waker=waker,
            )
        )
    except LookupError as exc:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Немає стану акаунта: Emergency Stop не записано",
            details={"command": "emergency_stop", "reason": "system_state_missing"},
        ) from exc
    await audit_after(
        request,
        sessions,
        action=AUDIT_ACTION_EMERGENCY_STOP,
        account_id=account_id,
        target=str(run_id),
        result={"run_id": str(run_id), "trigger": _TRIGGER},
    )
    _log.critical(
        "api_emergency_stop",
        account_id=str(account_id),
        run_id=str(run_id),
        unattended=account_id in waker.unattended,
    )
    return EmergencyStopStarted(account_id=account_id, run_id=run_id, unattended=account_id in waker.unattended)


@router.post(
    "/emergency-stop",
    status_code=202,
    response_model=EmergencyStopAllResult,
    summary="Зупинити все на цьому комп'ютері",
    responses={
        409: {"model": ErrorResponse, "description": "HOST_ID не задано (HOST_ID_NOT_CONFIGURED)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "Крок 1 для кожного акаунта з `allowed_host_id` = `HOST_ID` цього комп'ютера, спільний `group_id`. "
        "Цикл не переривається обривом HTTP (`asyncio.shield`). Збій одного акаунта не зупиняє решту: "
        "`started` — записані запуски, `failed` — ні, `unattended` — задачу протоколу не підключено "
        "(позиції закрити на біржі). Підтвердження людини не потрібне, сховище ключів "
        "ідемпотентності не використовується. Акаунти інших комп'ютерів не чіпаються (ТЗ §6.4, §10.1)."
    ),
)
async def start_emergency_stop_all(request: Request) -> EmergencyStopAllResult:
    sessions = db_sessions(request)
    host_id = _host_id(request)
    async with sessions() as session:
        account_ids = list(
            (
                await session.scalars(
                    select(ExchangeAccount.id)
                    .where(ExchangeAccount.allowed_host_id == host_id)
                    .order_by(ExchangeAccount.name)
                )
            ).all()
        )
    waker = _LateWaker(context(request).trading)
    wakers = dict.fromkeys(account_ids, waker)

    async def _run() -> dict[uuid.UUID, uuid.UUID]:
        return await request_emergency_stop_all(
            sessions,
            trigger=_TRIGGER,
            reason=_STOP_ALL_REASON,
            wakers=wakers,
            account_ids=account_ids,
        )

    try:
        started = await asyncio.shield(_run())
        failed: dict[uuid.UUID, str] = {}
    except EmergencyStopAllIncomplete as exc:
        started = dict(exc.started)
        failed = dict(exc.failed)
    body = _stop_all_result(started, failed, waker.unattended)
    await audit_after(
        request,
        sessions,
        action=AUDIT_ACTION_EMERGENCY_STOP_ALL,
        target=host_id,
        result={
            "started": {str(item.account_id): str(item.run_id) for item in body.started},
            "failed": {str(item.account_id): item.error for item in body.failed},
            "unattended": _ids(list(body.unattended)),
        },
    )
    _log.critical(
        "api_emergency_stop_all",
        host_id=host_id,
        started=len(body.started),
        failed=len(body.failed),
        idempotency_key=idempotency_key(request),
    )
    return body


@router.post(
    "/accounts/{account_id}/emergency-stop/release",
    response_model=EmergencyReleased,
    summary="Вийти з Emergency Stop акаунта",
    responses={
        403: {
            "model": ErrorResponse,
            "description": (
                "Немає підтвердження — CONFIRMATION_REQUIRED (`details.phrase`); токен, фраза чи запис не "
                "підходять — CONFIRMATION_INVALID"
            ),
        },
        404: {"model": ErrorResponse, "description": "Акаунта немає (ACCOUNT_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": (
                "Вихід відхилено (COMMAND_REFUSED, `details.reason` — код EmergencyReleaseRefused) або акаунт "
                "не зібраний (ACCOUNT_NOT_ASSEMBLED)"
            ),
        },
        429: {"model": ErrorResponse, "description": "CONFIRMATION_LOCKED після невдалих токенів поспіль"},
        503: {
            "model": ErrorResponse,
            "description": ("БД не підключено, торговий процес недоступний, lock втрачено або CONFIRM_TOKEN не задано"),
        },
    },
    description=(
        "Лише після `COMPLETED`, чистої звірки і порожніх БД та біржі. Підтвердження в тому самому запиті: "
        "`X-Confirm-Token` і `X-Confirm-Phrase` = `RELEASE EMERGENCY <назва акаунта>`. Адаптер — зібраного "
        "акаунта з реєстру. `left` — боти, що лишились `EMERGENCY_STOP`. `HALTED` цей виклик не знімає."
    ),
)
async def release_account_emergency_stop(
    account_id: AccountIdPath, request: Request, confirmation: ConfirmationHeaders
) -> EmergencyReleased:
    return await _release_one(request, confirmation, account_id, phrase_for_all=False)


async def _release_one(
    request: Request,
    confirmation: Confirmation,
    account_id: uuid.UUID,
    *,
    phrase_for_all: bool,
) -> EmergencyReleased:
    sessions = db_sessions(request)
    ctx = context(request)
    host_id = _host_id(request)
    async with sessions() as session:
        account = await _own_account(session, account_id, host_id)
    adapter = require_assembled_adapter(ctx.trading, account_id)
    require_instance_lock(request)
    phrase = _phrase_or_422(
        release_emergency_all_phrase() if phrase_for_all else release_emergency_phrase(account.name)
    )
    audit_id = await confirm_action(
        request,
        sessions,
        confirmation,
        action=AUDIT_ACTION_EMERGENCY_RELEASE,
        phrase=phrase,
        account_id=account_id,
        target=account.name,
        payload={"scope": "all" if phrase_for_all else "account"},
    )
    try:
        result = await release_emergency_stop(
            sessions, adapter, account_id=account_id, audit_id=audit_id, host_id=host_id
        )
    except EmergencyReleaseRefused as exc:
        raise _release_error(exc, command="emergency_release") from exc
    _log.warning(
        "api_emergency_released",
        account_id=str(account_id),
        run_id=str(result.run_id),
        stopped=len(result.stopped),
        left=len(result.left),
    )
    return _released(account_id, result)


@router.post(
    "/emergency-stop/release",
    response_model=EmergencyReleaseAllResult,
    summary="Вийти з Emergency Stop на цьому комп'ютері",
    responses={
        403: {
            "model": ErrorResponse,
            "description": "CONFIRMATION_REQUIRED / CONFIRMATION_INVALID (фраза `RELEASE EMERGENCY ALL`)",
        },
        409: {
            "model": ErrorResponse,
            "description": (
                "Немає активного запуску, акаунт не зібраний, або частина виходів відхилена "
                "(`details.released` / `refused` / `skipped`)"
            ),
        },
        429: {"model": ErrorResponse, "description": "CONFIRMATION_LOCKED"},
        503: {
            "model": ErrorResponse,
            "description": "БД, торговий процес, lock або CONFIRM_TOKEN недоступні",
        },
    },
    description=(
        "Кожен акаунт цього `HOST_ID` з не-`RELEASED` запуском виходить окремо, зі своїм `audit_log` "
        "`emergency.release` після однієї фрази `RELEASE EMERGENCY ALL`. Не зібраний акаунт пропускається. "
        "Частковий результат — 409: продовження решти потребує нового `Idempotency-Key`."
    ),
)
async def release_emergency_stop_all(request: Request, confirmation: ConfirmationHeaders) -> EmergencyReleaseAllResult:
    sessions = db_sessions(request)
    ctx = context(request)
    host_id = _host_id(request)
    if ctx.trading is None:
        raise ApiError(503, ErrorCode.TRADING_UNAVAILABLE, "Торговий процес недоступний")
    accounts = await _active_own_accounts(sessions, host_id)
    if not accounts:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "На цьому комп'ютері немає активного Emergency Stop",
            details={"command": "emergency_release_all", "reason": "no_active_run"},
        )
    assembled = [account for account in accounts if account.id in ctx.trading.assembled]
    skipped = [account.id for account in accounts if account.id not in ctx.trading.assembled]
    if not assembled:
        raise ApiError(
            409,
            ErrorCode.ACCOUNT_NOT_ASSEMBLED,
            "Жоден акаунт з активним Emergency Stop не зібраний цим процесом",
            details={"command": "emergency_release_all", "reason": "not_assembled", "skipped": _ids(skipped)},
        )
    require_instance_lock(request)
    # Немає заголовків — одна відмова до будь-якого запису аудиту.
    phrase = release_emergency_all_phrase()
    if ctx.settings.confirm_token is None or not (confirmation.token and confirmation.phrase):
        await confirm_action(
            request,
            sessions,
            confirmation,
            action=AUDIT_ACTION_EMERGENCY_RELEASE,
            phrase=phrase,
            account_id=assembled[0].id,
            target=assembled[0].name,
        )
    released: list[EmergencyReleased] = []
    refused: list[ReleaseRefusal] = []
    for account in assembled:
        try:
            released.append(await _release_one(request, confirmation, account.id, phrase_for_all=True))
        except ApiError as exc:
            reason = exc.details.get("reason") if isinstance(exc.details, dict) else None
            # Хибний токен чи фраза — відмова всього запиту: перший акаунт ще нічого не відпустив.
            if exc.code == ErrorCode.CONFIRMATION_INVALID and reason != "confirmation_rejected":
                raise
            if exc.code == ErrorCode.ACCOUNT_NOT_ASSEMBLED:
                skipped.append(account.id)
                continue
            if reason == "confirmation_rejected" or (exc.status == 409 and reason not in (None, "foreign_host")):
                refused.append(
                    ReleaseRefusal(
                        account_id=account.id,
                        problem=str(reason),
                        details={
                            key: value for key, value in (exc.details or {}).items() if key not in ("command", "reason")
                        },
                    )
                )
                continue
            raise
    body = EmergencyReleaseAllResult(released=released, refused=refused, skipped=skipped)
    if refused or skipped:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Вихід з Emergency Stop виконано не для всіх акаунтів",
            details={
                "command": "emergency_release_all",
                "reason": "partial",
                "released": [item.model_dump(mode="json") for item in released],
                "refused": [item.model_dump(mode="json") for item in refused],
                "skipped": _ids(skipped),
            },
        )
    return body


async def _active_own_accounts(sessions: async_sessionmaker[AsyncSession], host_id: str) -> list[ExchangeAccount]:
    async with sessions() as session:
        rows = (
            await session.scalars(
                select(ExchangeAccount)
                .where(
                    ExchangeAccount.allowed_host_id == host_id,
                    ExchangeAccount.id.in_(select(EmergencyRun.account_id).where(EmergencyRun.status != "RELEASED")),
                )
                .order_by(ExchangeAccount.name)
            )
        ).all()
    return list(rows)


class EmergencyStepOut(ApiModel):
    step_no: int
    """Номер кроку протоколу, від 1 до 6 (ТЗ §10.3)."""
    attempt: int
    """Номер спроби цього кроку."""
    status: str
    """`STARTED` — триває; `SUCCEEDED` — крок пройдено; `FAILED` — спроба не вдалась."""
    error: str | None
    """Короткий код помилки. Довгий текст винятку не віддається (`null`)."""
    started_at_ms: int
    """Початок спроби, мс UTC."""
    finished_at_ms: int | None
    """Кінець спроби, мс UTC. `null`, доки статус `STARTED`."""


class EmergencyStepsOut(ApiModel):
    account_id: uuid.UUID
    """Акаунт, чий журнал прочитано."""
    run_id: uuid.UUID | None
    """Активний запуск (не `RELEASED`). `null` — такого немає."""
    status: str | None
    """`RUNNING` або `COMPLETED`. `null` — активного запуску немає."""
    current_step: int | None
    """Поточний крок активного запуску. `null` — запуску немає."""
    truncated: bool
    """`true` — спроб більше за віддані; у списку останні 48."""
    steps: list[EmergencyStepOut]
    """Спроби активного запуску від старіших до новіших."""


def _step_error(value: str | None) -> str | None:
    if value is None or _SAFE_STEP_ERROR.fullmatch(value) is None:
        return None
    return value


@router.get(
    "/accounts/{account_id}/emergency-stop/steps",
    response_model=EmergencyStepsOut,
    summary="Прогрес кроків Emergency Stop",
    responses={
        404: {"model": ErrorResponse, "description": "Акаунта немає (ACCOUNT_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "Журнал `emergency_steps` активного (не `RELEASED`) запуску: останні 48 спроб. "
        "Читання нічого не змінює. Довгий текст помилки не віддається. Запуску немає — порожній список."
    ),
)
async def list_emergency_steps(account_id: AccountIdPath, request: Request) -> EmergencyStepsOut:
    """Read-only progress for the risk screen. Does not wake the protocol or write audit."""
    sessions = db_sessions(request)
    async with sessions() as session:
        account = await session.get(ExchangeAccount, account_id)
        if account is None:
            raise ApiError(404, ErrorCode.ACCOUNT_NOT_FOUND, "Акаунта немає")
        run = await session.scalar(
            select(EmergencyRun).where(EmergencyRun.account_id == account.id, EmergencyRun.status != "RELEASED")
        )
        if run is None:
            return EmergencyStepsOut(
                account_id=account.id,
                run_id=None,
                status=None,
                current_step=None,
                truncated=False,
                steps=[],
            )
        rows = (
            await session.scalars(
                select(EmergencyStep)
                .where(EmergencyStep.run_id == run.id)
                .order_by(EmergencyStep.id.desc())
                .limit(_STEP_LIMIT + 1)
            )
        ).all()
        truncated = len(rows) > _STEP_LIMIT
        shown = list(reversed(rows[:_STEP_LIMIT]))
        return EmergencyStepsOut(
            account_id=account.id,
            run_id=run.id,
            status=run.status,
            current_step=run.current_step,
            truncated=truncated,
            steps=[
                EmergencyStepOut(
                    step_no=row.step_no,
                    attempt=row.attempt,
                    status=row.status,
                    error=_step_error(row.error),
                    started_at_ms=row.started_at_ms,
                    finished_at_ms=row.finished_at_ms,
                )
                for row in shown
            ],
        )
