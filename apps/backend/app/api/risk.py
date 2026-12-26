"""Група `/risk` (ТЗ §8, §16, T6.1 3/4): ліміти ризику акаунта і статус Risk Engine.

Ризик ведеться **окремо для кожного акаунта** (ТЗ §8.1), тож усе під `/risk/accounts/{account_id}`.

`PUT …/config` — нова версія лімітів через `save_risk_limits` (`app/risk/config.py`). Посилення пишеться без
підтвердження (`audit_log` `risk.config.save`). Послаблення (хоч одне поле ризиковіше за чинну версію, а для першої
версії — за дефолт `RiskLimits`) — у будь-якому режимі лише після `confirm_action` (`risk.config.loosen`, фраза
`LOOSEN RISK <назва акаунта>`, рішення 0054): без заголовків — 403 `CONFIRMATION_REQUIRED` з переліком полів і
фразою; токен чи фраза не збіглися — 403 `CONFIRMATION_INVALID`. Ті самі ліміти без змін нової версії не створюють.
Чинну версію не прочитати (зіпсований рядок, рішення 0079) — `GET` відповідає 409 `RISK_CONFIG_INVALID`, а будь-який
`PUT` потребує того самого підтвердження: 403 `CONFIRMATION_REQUIRED` з `reason` `risk_previous_unreadable`, усіма
полями й `unreadable_version` (він же — у `request` підтвердженого запису аудиту). Вміст рядка назовні не віддається.
Запис версії й `audit_log` `risk.config.save` — в одній транзакції. Номер версії — оцінена чинна + 1, тож версія, яка
з'явилась після оцінки, дає 409 `COMMAND_REFUSED` (`risk_config_conflict`): клієнт перечитує стан, а послаблення
оцінюється заново. Ліміти, що не збільшують експозицію, не
потребують lock-перевірки.

`GET …/status` — те, що пише монітор лімітів (`system_state`, `equity_snapshots`, `emergency_runs`); API нічого з цього
не змінює. `drawdown_pct` і `day_pnl_pct` — `drawdown_fraction` і `day_pnl_fraction` (`app/risk/limits.py`):
шість знаків до нуля, без порогів. Рішення про ліміти приймає лише `RiskGate`/монітор.

Схеми тіла й відповіді `limits` будуються з полів `RiskLimits` (`app/risk/limits.py`) — діапазони й значення за
замовчуванням у OpenAPI (для `<FieldHelp>`, ТЗ §16А) мають одне джерело. Тіло приймає `Decimal` рядком чи цілим;
`float` відхиляється (втрата точності, AGENTS.md інваріант 3).
"""

from __future__ import annotations

import json
import uuid
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, Final, get_args

from fastapi import APIRouter, Depends, Request
from pydantic import ConfigDict, Field, ValidationError, create_model, model_validator
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.base import ApiModel
from app.api.common import MAX_PAGE_LIMIT, AccountIdPath, DecimalStr, idempotency_key
from app.api.confirm import (
    MAX_CONFIRM_PHRASE_LEN,
    Confirmation,
    confirm_action,
    confirmation_headers,
    loosen_risk_phrase,
    release_halt_phrase,
    reset_anchors_phrase,
)
from app.api.context import context, db_sessions, require_instance_lock
from app.api.control import require_assembled_adapter
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.api.models import AUDIT_ACTION_RISK_ANCHORS_RESET, AUDIT_ACTION_RISK_HALTED_RELEASE, AUDIT_ACTION_RISK_LOOSEN
from app.core.logging import get_logger
from app.exchange.errors import ExchangeError
from app.exchange.models import ExchangeAccount
from app.risk.config import (
    LimitsChange,
    RiskConfigLooseningUnconfirmed,
    RiskConfigUnreadable,
    assess_limits_change,
    read_limits,
    save_risk_limits,
)
from app.risk.ledger import LedgerMismatch
from app.risk.limits import EquityAnchors, RiskLimits, day_pnl_fraction, drawdown_fraction
from app.risk.models import EmergencyRun, EquitySnapshot, RiskConfig, SystemState
from app.risk.monitor import RiskReleaseRefused, reanchor_equity, release_halted

_log = get_logger("app.api")

router = APIRouter(prefix="/risk", tags=["risk"])

# Дія `audit_log` збереженої версії лімітів без послаблення. Послаблення — підтверджений `AUDIT_ACTION_RISK_LOOSEN`.
AUDIT_ACTION_RISK_CONFIG_SAVE: Final = "risk.config.save"
ConfirmationHeaders = Annotated[Confirmation, Depends(confirmation_headers)]


def _reject_float(data: Any) -> Any:
    if isinstance(data, dict) and any(isinstance(value, float) for value in data.values()):
        raise ValueError('число-float не приймається: передавайте Decimal рядком (наприклад, "0.005")')
    return data


# Межі запису числа в тілі: `Decimal("1E+99999999")` валідний, але його текст займає сотні МБ (серіалізація відповіді
# блокує event loop торгового процесу, ТЗ §14, інваріант 9). Реальні ліміти вкладаються в цифри нижче з великим запасом.
MAX_DECIMAL_DIGITS: Final = 28
MAX_DECIMAL_EXPONENT: Final = 18


def _bounded_decimals(model: Any) -> Any:
    for name in type(model).model_fields:
        value = getattr(model, name)
        if not isinstance(value, Decimal):
            continue
        sign, digits, exponent = value.as_tuple()
        del sign
        if (
            not value.is_finite()
            or not isinstance(exponent, int)
            or len(digits) > MAX_DECIMAL_DIGITS
            or abs(exponent) > MAX_DECIMAL_EXPONENT
        ):
            raise ValueError(
                f"{name}: число поза межами запису (до {MAX_DECIMAL_DIGITS} цифр, порядок до {MAX_DECIMAL_EXPONENT})"
            )
    return model


def _build_models() -> tuple[Any, Any]:
    """`RiskLimitsIn` (діапазони й default з `RiskLimits`) і `RiskLimitsOut` (Decimal → рядок)."""
    incoming: dict[str, Any] = {}
    outgoing: dict[str, Any] = {}
    for name, info in RiskLimits.model_fields.items():
        incoming[name] = (info.annotation, info)
        optional = type(None) in get_args(info.annotation)
        kind: Any = int if info.annotation is int else (DecimalStr | None if optional else DecimalStr)
        outgoing[name] = (kind, Field(description=info.description))
    base_in = create_model("_RiskLimitsFields", __config__=ConfigDict(extra="forbid"), **incoming)
    # Тіло — не strict (рядок → Decimal), але без float; перевірка ширша за `RiskLimits`, бо та — для JSON-режиму.
    body = type(
        "RiskLimitsIn",
        (base_in,),
        {
            "_reject_float": model_validator(mode="before")(staticmethod(_reject_float)),
            "_bounded_decimals": model_validator(mode="after")(_bounded_decimals),
        },
    )
    out = create_model("RiskLimitsOut", **outgoing)
    return body, out


if TYPE_CHECKING:
    # Для типізації: за формою це `RiskLimits`; справжні класи будуються з його полів під час імпорту.
    RiskLimitsIn = RiskLimits
    RiskLimitsOut = RiskLimits
else:
    RiskLimitsIn, RiskLimitsOut = _build_models()


class RiskConfigOut(ApiModel):
    account_id: uuid.UUID
    """Акаунт біржі."""
    version: int
    """Версія лімітів акаунта (1, 2, …); чинна — найбільша. Її пише RiskGate у кожне рішення."""
    limits: RiskLimitsOut
    """Ліміти цієї версії (ТЗ §8.2)."""
    loosening: bool
    """Версія послабила ліміти відносно попередньої (можлива лише з підтвердженням людини, T6.2)."""
    created_at_ms: int
    """Час створення версії, мс UTC."""


class RiskConfigSaved(RiskConfigOut):
    changed: bool
    """`false` — ліміти збігаються з чинною версією: нової версії немає."""


class EquityOut(ApiModel):
    ts_ms: int
    """Час знімка, мс UTC."""
    equity: DecimalStr
    """Капітал (USDT)."""
    wallet_balance: DecimalStr
    """Баланс гаманця (USDT)."""
    unrealized_pnl: DecimalStr
    """Нереалізований PnL (USDT)."""
    peak_equity: DecimalStr
    """Пік капіталу (USDT)."""
    day_start_equity: DecimalStr
    """Капітал на 00:00 UTC (USDT)."""
    drawdown_pct: DecimalStr | None
    """Просадка від піку, частка від 1 (`0.1` = 10%), шість знаків до нуля; `null`, коли пік 0."""
    day_pnl_pct: DecimalStr | None
    """Результат від капіталу на 00:00 UTC, частка від 1, шість знаків до нуля; `null`, коли початок доби 0."""


class EmergencyStopOut(ApiModel):
    run_id: uuid.UUID
    """Ідентифікатор запуску Emergency Stop."""
    status: str
    """`RUNNING` — цикл до цільового стану; `COMPLETED` — позицій і ордерів немає, стан триває (ТЗ §10)."""
    trigger: str
    """Що запустило: `UI`, `RISK_HALTED`, `CRITICAL_ERROR` або `TELEGRAM`."""
    current_step: int
    """Поточний крок циклу аварійного закриття."""
    started_at_ms: int
    """Початок, мс UTC."""
    completed_at_ms: int | None
    """Завершення циклу, мс UTC; `null` — цикл триває."""


class RiskStatusOut(ApiModel):
    account_id: uuid.UUID
    """Акаунт біржі."""
    account_name: str
    """Назва акаунта."""
    mode: str
    """Режим акаунта: `demo` / `testnet` / `live`."""
    risk_status: str
    """`NORMAL` / `RESTRICTED` / `HALTED` (ТЗ §8.5). `HALTED` запускає Emergency Stop; вихід — лише людина (T6.2)."""
    risk_status_changed_at_ms: int
    """Коли `risk_status` змінився, мс UTC."""
    emergency_stop: EmergencyStopOut | None
    """Активний Emergency Stop акаунта; `null` — його немає."""
    last_reconcile_at_ms: int | None
    """Остання успішна звірка акаунта, мс UTC; `null` — ще не було (нові входи заблоковані)."""
    config_version: int | None
    """Остання записана версія лімітів; `null` — конфігу немає (нових входів немає). Чи вона читається, тут не
    перевірено: зіпсована версія не діє, `GET …/config` відповідає на неї 409 `RISK_CONFIG_INVALID`."""
    equity: EquityOut | None
    """Останній знімок капіталу; `null` — знімків ще немає."""


class RiskStatusList(ApiModel):
    accounts: list[RiskStatusOut]
    """Статус ризику кожного акаунта."""


def _limits_out(limits: RiskLimits) -> Any:
    return RiskLimitsOut.model_validate(limits.model_dump())


def _equity_out(snapshot: EquitySnapshot) -> EquityOut:
    return EquityOut(
        ts_ms=snapshot.ts_ms,
        equity=snapshot.equity,
        wallet_balance=snapshot.wallet_balance,
        unrealized_pnl=snapshot.unrealized_pnl,
        peak_equity=snapshot.peak_equity,
        day_start_equity=snapshot.day_start_equity,
        drawdown_pct=drawdown_fraction(equity=snapshot.equity, peak_equity=snapshot.peak_equity),
        day_pnl_pct=day_pnl_fraction(equity=snapshot.equity, day_start_equity=snapshot.day_start_equity),
    )


async def _account(session: AsyncSession, account_id: uuid.UUID) -> ExchangeAccount:
    account = await session.get(ExchangeAccount, account_id)
    if account is None:
        raise ApiError(404, ErrorCode.ACCOUNT_NOT_FOUND, "Акаунта немає")
    return account


async def _latest_config(session: AsyncSession, account_id: uuid.UUID) -> RiskConfig | None:
    return (
        await session.scalars(
            select(RiskConfig).where(RiskConfig.account_id == account_id).order_by(RiskConfig.version.desc()).limit(1)
        )
    ).one_or_none()


async def _require_latest(session: AsyncSession, account_id: uuid.UUID) -> RiskConfig:
    """Останній рядок, який ця транзакція щойно прочитала чи записала: його відсутність — збій цілісності."""
    row = await _latest_config(session, account_id)
    if row is None:
        raise RuntimeError("risk_config зник усередині транзакції")
    return row


def _config_out(row: RiskConfig) -> dict[str, Any]:
    return {
        "account_id": row.account_id,
        "version": row.version,
        "limits": _limits_out(read_limits(row.version, row.params)),
        "loosening": row.loosening,
        "created_at_ms": row.created_at_ms,
    }


@router.get(
    "/accounts/{account_id}/config",
    response_model=RiskConfigOut,
    summary="Чинні ліміти ризику акаунта",
    responses={
        404: {
            "model": ErrorResponse,
            "description": "Акаунта чи конфігу немає (ACCOUNT_NOT_FOUND, RISK_CONFIG_NOT_FOUND)",
        },
        409: {
            "model": ErrorResponse,
            "description": "Останню версію не прочитати: рядок зіпсовано (RISK_CONFIG_INVALID, `details.version`)",
        },
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "Остання версія `risk_config`. Без конфігу або із зіпсованою версією `RiskGate` нових входів не дає "
        "(fail-closed, ТЗ §8.1)."
    ),
)
async def get_config(account_id: AccountIdPath, request: Request) -> RiskConfigOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        await _account(session, account_id)
        row = await _latest_config(session, account_id)
    if row is None:
        raise ApiError(404, ErrorCode.RISK_CONFIG_NOT_FOUND, "У акаунта немає лімітів ризику: нових входів немає")
    try:
        return RiskConfigOut(**_config_out(row))
    except RiskConfigUnreadable as exc:
        _log.warning("api_risk_config_unreadable", account_id=str(account_id), version=exc.version)
        raise ApiError(
            409,
            ErrorCode.RISK_CONFIG_INVALID,
            "Записані ліміти ризику не прочитати: збережіть їх заново",
            details={"version": exc.version},
        ) from exc


@router.put(
    "/accounts/{account_id}/config",
    response_model=RiskConfigSaved,
    summary="Зберегти нову версію лімітів",
    responses={
        403: {
            "model": ErrorResponse,
            "description": (
                "Послаблення без підтвердження — CONFIRMATION_REQUIRED (`details.phrase`, `loosened_fields`; `reason` "
                "`risk_previous_unreadable` і `unreadable_version`, коли чинну версію не прочитати); "
                "токен чи фраза не збіглися — CONFIRMATION_INVALID"
            ),
        },
        404: {"model": ErrorResponse, "description": "Акаунта немає (ACCOUNT_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": "Одночасна зміна лімітів (COMMAND_REFUSED, `risk_config_conflict`)",
        },
        429: {
            "model": ErrorResponse,
            "description": "CONFIRMATION_LOCKED: підтвердження заблоковані після невдалих токенів поспіль",
        },
        503: {
            "model": ErrorResponse,
            "description": (
                "БД не підключено (DATABASE_UNAVAILABLE), процес втратив lock (INSTANCE_LOCK_LOST) або "
                "CONFIRM_TOKEN не задано (CONFIRMATION_UNAVAILABLE)"
            ),
        },
    },
    description=(
        "Повний набір лімітів (поля без значення за замовчуванням обов'язкові). Посилення — нова версія без "
        "підтвердження. Послаблення (поле ризиковіше за чинну версію, а для першої — за значення за замовчуванням, "
        "ТЗ §8.2; будь-який режим) — лише з підтвердженням людини в тому самому запиті: `X-Confirm-Token` і "
        "`X-Confirm-Phrase` = `LOOSEN RISK <назва акаунта>`. Чинну версію не прочитати (зіпсований рядок) — "
        "підтвердження потребує будь-яке збереження: порівняти немає з чим. Однакові ліміти нової версії не "
        "створюють. Нові значення діють з наступного рішення RiskGate."
    ),
)
async def put_config(
    account_id: AccountIdPath, body: RiskLimitsIn, request: Request, confirmation: ConfirmationHeaders
) -> RiskConfigSaved:
    sessions = db_sessions(request)
    try:
        limits = RiskLimits.model_validate_json(body.model_dump_json())
    except ValidationError as exc:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Ліміти не пройшли валідацію") from exc
    account_name, preview = await _preview_limits(sessions, account_id, limits)
    # Однаковий набір не є послабленням: підтвердження не питаємо і версію не пишемо (перевірка ще раз у транзакції).
    confirm_audit_id = (
        None
        if not preview.loosened
        else await _confirm_loosening(request, sessions, confirmation, account_id, account_name, preview, limits)
    )
    try:
        async with sessions() as session, session.begin():
            await _account(session, account_id)
            current = await assess_limits_change(session, account_id, limits)
            if current.previous is not None and current.previous.limits == limits:
                same = await _require_latest(session, account_id)
                if same.version != current.previous.version:
                    raise _config_conflict(account_id)
                return RiskConfigSaved(**_config_out(same), changed=False)
            loosened_now = current.loosened
            # Версія стала нечитною після попереднього читання: людина підтверджувала інше порівняння.
            newly_unreadable = (
                current.unreadable_version is not None and current.unreadable_version != preview.unreadable_version
            )
            if loosened_now and (confirm_audit_id is None or newly_unreadable):
                # Між читанням і записом ліміти стали послабленням: людину ще не питали.
                raise _loosening_refused(account_id, account_name, loosened_now, current.unreadable_version)
            try:
                saved = await save_risk_limits(
                    session,
                    account_id,
                    limits,
                    confirmed_audit_id=confirm_audit_id if loosened_now else None,
                )
            except RiskConfigLooseningUnconfirmed as exc:
                # Поля — з версії, яку побачив запис, а не з дефолтів і не зі знімка до гонки.
                raise _loosening_refused(account_id, account_name, exc.fields, exc.unreadable_version) from exc
            row = await _require_latest(session, account_id)
            if not (row.version == saved.version == current.next_version):
                # Чужа версія з'явилась після оцінки вище: перевірка й підтвердження стосувались не її. Або її номер
                # більший за наш (ручний запис із пропуском), і чинною стала б вона. Транзакція відкочується.
                raise _config_conflict(account_id)
            if not loosened_now:
                await context(request).audit.write(
                    session,
                    action=AUDIT_ACTION_RISK_CONFIG_SAVE,
                    account_id=account_id,
                    target=str(saved.version),
                    idempotency_key=idempotency_key(request),
                    request=json.loads(limits.model_dump_json()),
                    result={"version": saved.version, "loosening": False},
                )
            result = RiskConfigSaved(**_config_out(row), changed=True)
    except IntegrityError as exc:
        # `UNIQUE (account_id, version)`: паралельний запит записав ту саму версію першим.
        raise _config_conflict(account_id) from exc
    _log.info(
        "api_risk_config_saved",
        account_id=str(account_id),
        version=result.version,
        loosening=result.loosening,
    )
    return result


def _config_conflict(account_id: uuid.UUID) -> ApiError:
    _log.warning("api_risk_config_conflict", account_id=str(account_id))
    return ApiError(
        409,
        ErrorCode.COMMAND_REFUSED,
        "Ліміти акаунта щойно змінено іншим запитом: перечитайте конфіг і повторіть",
        details={"command": "risk_config_save", "reason": "risk_config_conflict"},
    )


async def _preview_limits(
    sessions: async_sessionmaker[AsyncSession], account_id: uuid.UUID, limits: RiskLimits
) -> tuple[str, LimitsChange]:
    """Назва акаунта і що `limits` змінює проти чинної версії. 404 — акаунта немає."""
    async with sessions() as session:
        account = await _account(session, account_id)
        return account.name, await assess_limits_change(session, account_id, limits)


async def _confirm_loosening(
    request: Request,
    sessions: async_sessionmaker[AsyncSession],
    confirmation: Confirmation,
    account_id: uuid.UUID,
    account_name: str,
    change: LimitsChange,
    limits: RiskLimits,
) -> int:
    """Підтвердження послаблення. Lock — до запису аудиту: процес, що втратив lock, ліміти не послаблює."""
    require_instance_lock(request)
    loosened = change.loosened
    payload: dict[str, Any] = {"loosened_fields": list(loosened), "limits": json.loads(limits.model_dump_json())}
    if change.unreadable_version is not None:
        # У журналі видно, що порівняти було немає з чим: `loosened_fields` тоді — усі поля.
        payload["unreadable_version"] = change.unreadable_version
    phrase = loosen_risk_phrase(account_name)
    if len(phrase) > MAX_CONFIRM_PHRASE_LEN:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Назва акаунта задовга для фрази підтвердження")
    # Немає `CONFIRM_TOKEN` — 503 з `confirm_action`, а не діалог, який людина не зможе завершити.
    if context(request).settings.confirm_token is None or (confirmation.token and confirmation.phrase):
        return await confirm_action(
            request,
            sessions,
            confirmation,
            action=AUDIT_ACTION_RISK_LOOSEN,
            phrase=phrase,
            account_id=account_id,
            target=",".join(loosened),
            payload=payload,
        )
    raise _loosening_refused(account_id, account_name, loosened, change.unreadable_version)


def _loosening_refused(
    account_id: uuid.UUID, account_name: str, fields: tuple[str, ...], unreadable_version: int | None
) -> ApiError:
    _log.warning(
        "api_risk_loosening_refused",
        account_id=str(account_id),
        fields=list(fields),
        unreadable_version=unreadable_version,
    )
    details: dict[str, Any] = {
        "command": "risk_config_save",
        "reason": "risk_loosening_unconfirmed",
        "loosened_fields": list(fields),
        "action": AUDIT_ACTION_RISK_LOOSEN,
        "phrase": loosen_risk_phrase(account_name),
    }
    message = "Послаблення лімітів ризику потребує підтвердження людини: токен підтвердження і фраза дії"
    if unreadable_version is not None:
        details |= {"reason": "risk_previous_unreadable", "unreadable_version": unreadable_version}
        message = (
            "Попередні ліміти не прочитати, порівняти немає з чим: збереження потребує підтвердження людини "
            "(токен підтвердження і фраза дії)"
        )
    return ApiError(403, ErrorCode.CONFIRMATION_REQUIRED, message, details=details)


async def _status(session: AsyncSession, account: ExchangeAccount) -> RiskStatusOut:
    state = await session.get(SystemState, account.id)
    if state is None:
        # Рядок створює тригер БД при вставці акаунта; без нього не вигадуємо `NORMAL` (fail-closed).
        raise ApiError(500, ErrorCode.INTERNAL_ERROR, "Немає стану Risk Engine акаунта")
    run = None if state.emergency_run_id is None else await session.get(EmergencyRun, state.emergency_run_id)
    config = await session.scalar(
        select(RiskConfig.version)
        .where(RiskConfig.account_id == account.id)
        .order_by(RiskConfig.version.desc())
        .limit(1)
    )
    snapshot = (
        await session.scalars(
            select(EquitySnapshot)
            .where(EquitySnapshot.account_id == account.id)
            .order_by(EquitySnapshot.ts_ms.desc())
            .limit(1)
        )
    ).one_or_none()
    return RiskStatusOut(
        account_id=account.id,
        account_name=account.name,
        mode=account.mode,
        risk_status=state.risk_status,
        risk_status_changed_at_ms=state.risk_status_changed_at_ms,
        emergency_stop=None
        if run is None
        else EmergencyStopOut(
            run_id=run.id,
            status=run.status,
            trigger=run.trigger,
            current_step=run.current_step,
            started_at_ms=run.started_at_ms,
            completed_at_ms=run.completed_at_ms,
        ),
        last_reconcile_at_ms=state.last_reconcile_at_ms,
        config_version=config,
        equity=None if snapshot is None else _equity_out(snapshot),
    )


@router.get(
    "/accounts/{account_id}/status",
    response_model=RiskStatusOut,
    summary="Статус Risk Engine акаунта",
    responses={
        404: {"model": ErrorResponse, "description": "Акаунта немає (ACCOUNT_NOT_FOUND)"},
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description="Статус, Emergency Stop, звірка, версія лімітів і останній знімок капіталу (ТЗ §8.1, §8.5, §10).",
)
async def get_status(account_id: AccountIdPath, request: Request) -> RiskStatusOut:
    sessions = db_sessions(request)
    async with sessions() as session:
        account = await _account(session, account_id)
        return await _status(session, account)


@router.get(
    "/status",
    response_model=RiskStatusList,
    summary="Статус Risk Engine усіх акаунтів",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description=f"Нові акаунти першими, не більше {MAX_PAGE_LIMIT}. Стан кожного акаунта окремий (ТЗ §8.1).",
)
async def list_status(request: Request) -> RiskStatusList:
    sessions = db_sessions(request)
    async with sessions() as session:
        accounts = (
            await session.scalars(
                select(ExchangeAccount).order_by(ExchangeAccount.created_at_ms.desc()).limit(MAX_PAGE_LIMIT)
            )
        ).all()
        return RiskStatusList(accounts=[await _status(session, account) for account in accounts])


class RiskAnchorsOut(ApiModel):
    account_id: uuid.UUID
    """Акаунт, чиї якорі перезакріплено."""
    peak_equity: DecimalStr
    """Новий пік капіталу, USDT."""
    day_start_equity: DecimalStr
    """Новий початок дня, USDT."""
    equity: DecimalStr
    """Equity біржі, на який закріплено якорі, USDT."""


def _anchors_out(account_id: uuid.UUID, anchors: EquityAnchors) -> RiskAnchorsOut:
    return RiskAnchorsOut(
        account_id=account_id,
        peak_equity=anchors.peak_equity,
        day_start_equity=anchors.day_start_equity,
        equity=anchors.equity,
    )


def _manual_refused(exc: RiskReleaseRefused, *, command: str) -> ApiError:
    details = {"command": command, "reason": exc.problem}
    if exc.problem == "confirmation_rejected":
        return ApiError(
            403,
            ErrorCode.CONFIRMATION_INVALID,
            "Підтвердження не підходить до цієї дії; підтвердіть її ще раз",
            details=details,
        )
    message = f"Дію відхилено: {exc.problem}"
    if exc.problem == "journal_behind":
        message = "Журнал біржі відстає від балансу: повторіть пізніше"
    return ApiError(409, ErrorCode.COMMAND_REFUSED, message, details=details)


async def _confirm_risk_manual(
    request: Request,
    sessions: async_sessionmaker[AsyncSession],
    confirmation: Confirmation,
    *,
    account_id: uuid.UUID,
    account_name: str,
    action: str,
    phrase: str,
) -> int:
    require_instance_lock(request)
    if len(phrase) > MAX_CONFIRM_PHRASE_LEN:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Назва акаунта задовга для фрази підтвердження")
    return await confirm_action(
        request,
        sessions,
        confirmation,
        action=action,
        phrase=phrase,
        account_id=account_id,
        target=account_name,
    )


@router.post(
    "/accounts/{account_id}/halt/release",
    response_model=RiskAnchorsOut,
    summary="Вийти з HALTED",
    responses={
        403: {
            "model": ErrorResponse,
            "description": "CONFIRMATION_REQUIRED (`RELEASE HALT <назва>`) або CONFIRMATION_INVALID",
        },
        404: {"model": ErrorResponse, "description": "Акаунта немає (ACCOUNT_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": ("Відмова RiskReleaseRefused (COMMAND_REFUSED) або акаунт не зібраний / іншого комп'ютера"),
        },
        429: {"model": ErrorResponse, "description": "CONFIRMATION_LOCKED"},
        503: {
            "model": ErrorResponse,
            "description": "БД, торговий процес, lock або CONFIRM_TOKEN недоступні",
        },
    },
    description=(
        "Лише після `RELEASED` Emergency Stop. Підтвердження: `X-Confirm-Phrase` = `RELEASE HALT <назва акаунта>`. "
        "Якорі капіталу стають поточним equity біржі, статус — `NORMAL`. Адаптер — зібраного акаунта з реєстру."
    ),
)
async def release_account_halt(
    account_id: AccountIdPath, request: Request, confirmation: ConfirmationHeaders
) -> RiskAnchorsOut:
    sessions = db_sessions(request)
    host_id = context(request).settings.host_id
    async with sessions() as session:
        account = await _account(session, account_id)
        _reject_foreign(account, host_id)
    adapter = require_assembled_adapter(context(request).trading, account_id)
    phrase = release_halt_phrase(account.name)
    audit_id = await _confirm_risk_manual(
        request,
        sessions,
        confirmation,
        account_id=account_id,
        account_name=account.name,
        action=AUDIT_ACTION_RISK_HALTED_RELEASE,
        phrase=phrase,
    )
    try:
        anchors = await release_halted(sessions, adapter, account_id=account_id, audit_id=audit_id)
    except RiskReleaseRefused as exc:
        raise _manual_refused(exc, command="risk_halt_release") from exc
    except (ExchangeError, TimeoutError, LedgerMismatch) as exc:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Біржа не відповіла: повторіть пізніше",
            details={
                "command": "risk_halt_release",
                "reason": "exchange_unavailable",
                "error_type": type(exc).__name__,
            },
        ) from exc
    _log.warning("api_halt_released", account_id=str(account_id), equity=str(anchors.equity))
    return _anchors_out(account_id, anchors)


@router.post(
    "/accounts/{account_id}/anchors/reset",
    response_model=RiskAnchorsOut,
    summary="Перезакріпити якорі капіталу",
    responses={
        403: {
            "model": ErrorResponse,
            "description": "CONFIRMATION_REQUIRED (`RESET ANCHORS <назва>`) або CONFIRMATION_INVALID",
        },
        404: {"model": ErrorResponse, "description": "Акаунта немає (ACCOUNT_NOT_FOUND)"},
        409: {
            "model": ErrorResponse,
            "description": "Відмова RiskReleaseRefused (COMMAND_REFUSED), зокрема journal_behind — повторити пізніше",
        },
        429: {"model": ErrorResponse, "description": "CONFIRMATION_LOCKED"},
        503: {
            "model": ErrorResponse,
            "description": "БД, торговий процес, lock або CONFIRM_TOKEN недоступні",
        },
    },
    description=(
        "Коли знімки капіталу зависли (`equity_snapshots_stalled`). Статус Risk Engine не змінюється. "
        "Підтвердження: `X-Confirm-Phrase` = `RESET ANCHORS <назва акаунта>`. Адаптер — зібраного акаунта."
    ),
)
async def reset_account_anchors(
    account_id: AccountIdPath, request: Request, confirmation: ConfirmationHeaders
) -> RiskAnchorsOut:
    sessions = db_sessions(request)
    host_id = context(request).settings.host_id
    async with sessions() as session:
        account = await _account(session, account_id)
        _reject_foreign(account, host_id)
    adapter = require_assembled_adapter(context(request).trading, account_id)
    phrase = reset_anchors_phrase(account.name)
    audit_id = await _confirm_risk_manual(
        request,
        sessions,
        confirmation,
        account_id=account_id,
        account_name=account.name,
        action=AUDIT_ACTION_RISK_ANCHORS_RESET,
        phrase=phrase,
    )
    try:
        anchors = await reanchor_equity(sessions, adapter, account_id=account_id, audit_id=audit_id)
    except RiskReleaseRefused as exc:
        raise _manual_refused(exc, command="risk_anchors_reset") from exc
    except (ExchangeError, TimeoutError, LedgerMismatch) as exc:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Біржа не відповіла: повторіть пізніше",
            details={
                "command": "risk_anchors_reset",
                "reason": "exchange_unavailable",
                "error_type": type(exc).__name__,
            },
        ) from exc
    _log.warning("api_anchors_reset", account_id=str(account_id), equity=str(anchors.equity))
    return _anchors_out(account_id, anchors)


def _reject_foreign(account: ExchangeAccount, host_id: str | None) -> None:
    if not host_id:
        raise ApiError(409, ErrorCode.HOST_ID_NOT_CONFIGURED, "HOST_ID не задано на цьому комп'ютері (ТЗ §6.4)")
    if account.allowed_host_id != host_id:
        raise ApiError(
            409,
            ErrorCode.COMMAND_REFUSED,
            "Акаунт іншого комп'ютера цей процес не змінює (ТЗ §6.4)",
            details={"command": "risk_manual", "reason": "foreign_host"},
        )


__all__: tuple[str, ...] = ("AUDIT_ACTION_RISK_CONFIG_SAVE", "RiskLimitsIn", "RiskLimitsOut", "router")
