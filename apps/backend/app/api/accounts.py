"""Акаунти біржі в `/system/accounts` (ТЗ §6.4, §16, T6.1 3/4): створення і список.

**Один акаунт — один комп'ютер** (ТЗ §6.4). Акаунт створюється лише з `allowed_host_id` = `HOST_ID` цього
комп'ютера, і тіло запиту його не приймає (`extra="forbid"`): змінити його через API не можна, перенесення акаунта на
інший комп'ютер — рішення людини поза API (ТЗ §6.4: «з перенесенням `allowed_host_id` вручну»). Набір ключів
(`env_key_set`) теж не з тіла: це `BYBIT_<MODE>` (`expected_key_set`), бо допуск ботів вимагає саме його. Ключів і
секретів API не бачить і не зберігає — лише назву набору змінних оточення (ТЗ §14).

Створення не запускає торгівлю: без перевірки ключа (старт процесу, `run_startup_key_checks`) акаунт не зібраний
(`assembled = false`), без `risk_config` (`PUT /risk/accounts/{id}/config`) нових входів немає (fail-closed).
`audit_log` `account.create` пишеться в тій самій транзакції, що й акаунт.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Final, Literal

from fastapi import APIRouter, Query, Request
from pydantic import ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    PageCursor,
    PageLimit,
    fetch_page,
    idempotency_key,
    one_of,
)
from app.api.context import context, db_sessions
from app.api.errors import ApiError, ErrorCode, ErrorResponse
from app.core.db import MODES
from app.core.logging import get_logger
from app.exchange.accounts import expected_key_set
from app.exchange.bybit import ExchangeMode
from app.exchange.models import ExchangeAccount

_log = get_logger("app.api")

router = APIRouter(prefix="/system/accounts", tags=["system"])

AUDIT_ACTION_ACCOUNT_CREATE: Final = "account.create"
NAME_MAX_LEN: Final = 64
_ACCOUNT_EXISTS: Final = "Акаунт з такою назвою чи таким набором ключів (режимом) уже є"


class AccountCreate(ApiModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=NAME_MAX_LEN, description="Назва акаунта (унікальна)")
    mode: Literal["demo", "testnet", "live"] = Field(
        description="Режим акаунта; набір ключів — `BYBIT_<MODE>` у змінних оточення, один акаунт на режим"
    )


class AccountOut(ApiModel):
    id: uuid.UUID
    """Ідентифікатор акаунта."""
    name: str
    """Назва акаунта (унікальна)."""
    exchange: str
    """Біржа (зараз лише `bybit`)."""
    mode: str
    """Режим акаунта: `demo` / `testnet` / `live`."""
    env_key_set: str
    """Набір змінних оточення (`BYBIT_DEMO`, …); самих ключів тут немає."""
    allowed_host_id: str
    """Комп'ютер, якому дозволено торгувати цим акаунтом (ТЗ §6.4); задається лише при створенні = `HOST_ID`."""
    this_host: bool
    """`allowed_host_id` збігається з `HOST_ID` цього комп'ютера."""
    key_check_result: str | None
    """Результат останньої перевірки дозволів ключа; `null` — ще не перевірявся."""
    key_check_at_ms: int | None
    """Час останньої перевірки дозволів ключа, мс UTC; `null` — ще не перевірявся."""
    created_at_ms: int
    """Час створення акаунта, мс UTC."""


class AccountListItem(AccountOut):
    assembled: bool | None
    """Торговий процес зібрав акаунт (ключ перевірено, потік і захист запущено); `null` — стан невідомий
    (процесу немає)."""


class AccountPage(ApiModel):
    items: list[AccountListItem]
    """Акаунти сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


def _out(account: ExchangeAccount, host_id: str | None) -> AccountOut:
    return AccountOut(
        id=account.id,
        name=account.name,
        exchange=account.exchange,
        mode=account.mode,
        env_key_set=account.env_key_set,
        allowed_host_id=account.allowed_host_id,
        this_host=host_id is not None and account.allowed_host_id == host_id,
        key_check_result=account.key_check_result,
        key_check_at_ms=account.key_check_at_ms,
        created_at_ms=account.created_at_ms,
    )


@router.post(
    "",
    status_code=201,
    response_model=AccountOut,
    summary="Створити акаунт біржі",
    responses={
        409: {
            "model": ErrorResponse,
            "description": "Акаунт уже є (ACCOUNT_EXISTS) або на комп'ютері не задано HOST_ID (HOST_ID_NOT_CONFIGURED)",
        },
        503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"},
    },
    description=(
        "`allowed_host_id` = `HOST_ID` цього комп'ютера (ТЗ §6.4), змінити його через API не можна. Ключі беруться зі "
        "змінних оточення `BYBIT_<MODE>_API_KEY` / `_API_SECRET` і перевіряються при старті процесу. Без `risk_config` "
        "(`PUT /risk/accounts/{id}/config`) нових входів немає."
    ),
)
async def create_account(body: AccountCreate, request: Request) -> AccountOut:
    ctx = context(request)
    sessions = db_sessions(request)
    host_id = ctx.settings.host_id
    if host_id is None:
        raise ApiError(
            409,
            ErrorCode.HOST_ID_NOT_CONFIGURED,
            "HOST_ID не задано на цьому комп'ютері: акаунт без власника-комп'ютера не створюється (ТЗ §6.4)",
        )
    account = ExchangeAccount(
        name=body.name,
        exchange="bybit",
        mode=body.mode,
        env_key_set=expected_key_set(ExchangeMode(body.mode)),
        allowed_host_id=host_id,
    )
    try:
        async with sessions() as session, session.begin():
            session.add(account)
            await session.flush()
            await ctx.audit.write(
                session,
                action=AUDIT_ACTION_ACCOUNT_CREATE,
                account_id=account.id,
                target=account.name,
                idempotency_key=idempotency_key(request),
                request=body.model_dump(mode="json"),
                result={"account_id": str(account.id), "allowed_host_id": host_id, "env_key_set": account.env_key_set},
            )
            created = _out(account, host_id)
    except IntegrityError as exc:
        # `name` і `env_key_set` унікальні; формати (`mode`, `name`) гарантує схема тіла, `allowed_host_id` — Settings.
        _log.warning("api_account_exists", name=body.name, mode=body.mode)
        raise ApiError(409, ErrorCode.ACCOUNT_EXISTS, _ACCOUNT_EXISTS) from exc
    _log.info("api_account_created", account_id=str(created.id), mode=created.mode, allowed_host_id=host_id)
    return created


@router.get(
    "",
    response_model=AccountPage,
    summary="Список акаунтів біржі",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими; сторінки за курсором `next_cursor`. Стан перевірки ключів — також `GET /system/keys`.",
)
async def list_accounts(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    mode: Annotated[str | None, Query(pattern=one_of(tuple(MODES)), description="Лише акаунти цього режиму")] = None,
) -> AccountPage:
    ctx = context(request)
    sessions = db_sessions(request)
    stmt = select(ExchangeAccount)
    if mode is not None:
        stmt = stmt.where(ExchangeAccount.mode == mode)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=ExchangeAccount.created_at_ms, id_col=ExchangeAccount.id, limit=limit, cursor=cursor
        )
    assembled = None if ctx.trading is None else ctx.trading.assembled
    items = [
        AccountListItem(
            **_out(row, ctx.settings.host_id).model_dump(),
            assembled=None if assembled is None else row.id in assembled,
        )
        for row in rows
    ]
    return AccountPage(items=items, next_cursor=next_cursor)
