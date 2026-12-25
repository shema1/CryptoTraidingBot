"""Спільні правила обробників API (T6.1, ТЗ §16): `Decimal` рядком, пагінація курсором, відмова команди → помилка.

- **Гроші, ціни, кількості** у JSON — рядок без експоненти (`DecimalStr`): `float` у відповіді втратив би точність
  (AGENTS.md, інваріант 3), а UI передає значення назад рядком.
- **Пагінація** — курсор за `(час створення, id)` у порядку «нові першими»; `limit` ≤ `MAX_PAGE_LIMIT`. Курсор — лише
  позиція в списку, не секрет і не права: непрозорий рядок, який клієнт повертає як є.
- **Відмова команди бота** (`BotControlRefused`, `app/trading/bot_control.py`) → `ApiError`: `bot_not_found` → 404,
  `confirmation_required` → 403 `CONFIRMATION_REQUIRED`, інші `confirmation_*` → 403 `CONFIRMATION_INVALID`
  (підтвердження — `app/api/confirm.py`, T6.2), решта → 409 `COMMAND_REFUSED` з `details.reason`.
"""

from __future__ import annotations

import base64
import binascii
import json
import uuid
from collections.abc import Mapping
from decimal import Decimal
from typing import Annotated, Any, Final

from fastapi import Path, Query, Request
from pydantic import PlainSerializer
from sqlalchemy import Select, literal, tuple_
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import InstrumentedAttribute

from app.api.context import context
from app.api.errors import ApiError, ErrorCode
from app.core.db import SYMBOL_RE
from app.core.logging import get_logger
from app.trading.bot_control import BotControlRefused

_log = get_logger("app.api")

MAX_PAGE_LIMIT: Final = 500
DEFAULT_PAGE_LIMIT: Final = 100


def _plain(value: Decimal) -> str:
    # `format(…, "f")` не дає експоненти (`1E+3` → `1000`); значущі нулі зберігаються (`65000.50`).
    return format(value, "f")


# Decimal у відповіді — рядок. У Python-дампі лишається `Decimal`.
DecimalStr = Annotated[Decimal, PlainSerializer(_plain, return_type=str, when_used="json")]

PageLimit = Annotated[
    int,
    Query(ge=1, le=MAX_PAGE_LIMIT, description=f"Розмір сторінки (1–{MAX_PAGE_LIMIT})"),
]
PageCursor = Annotated[
    str | None,
    Query(max_length=256, description="`next_cursor` попередньої сторінки; без нього — з початку"),
]

# Ідентифікатори в шляху й фільтри списків: однакові опис і форма в усіх групах (повноту перевіряє
# `tests/api/test_openapi_complete.py`).
BotIdPath = Annotated[uuid.UUID, Path(description="Ідентифікатор бота")]
AccountIdPath = Annotated[uuid.UUID, Path(description="Ідентифікатор акаунта біржі")]
JobIdPath = Annotated[uuid.UUID, Path(description="Ідентифікатор задачі воркера")]
PositionIdPath = Annotated[uuid.UUID, Path(description="Ідентифікатор позиції")]
OrderIdPath = Annotated[uuid.UUID, Path(description="Ідентифікатор ордера")]
BotIdFilter = Annotated[uuid.UUID | None, Query(description="Лише цього бота")]
AccountIdFilter = Annotated[uuid.UUID | None, Query(description="Лише цей акаунт біржі")]
PositionIdFilter = Annotated[uuid.UUID | None, Query(description="Лише ця позиція")]
SymbolFilter = Annotated[
    str | None, Query(pattern=SYMBOL_RE, description="Лише цей символ USDT-perpetual, напр. `BTC/USDT:USDT`")
]


def encode_cursor(created_at_ms: int, row_id: uuid.UUID | int | str) -> str:
    """Курсор за `(час, id)`. `id` — UUID чи текст (як рядок) або ціле (як число): тип відновлює `fetch_page`
    за типом стовпця, тож курсор іншої сутності відхиляється."""
    raw_id: int | str = row_id if type(row_id) is int else str(row_id)
    raw = json.dumps([created_at_ms, raw_id], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_raw(cursor: str) -> tuple[int, int | str]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        if not isinstance(data, list) or len(data) != 2:
            raise ValueError("форма")
        created, raw_id = data
        if type(created) is not int or created < 0 or type(raw_id) not in (int, str):
            raise ValueError("типи")
        return created, raw_id
    except (ValueError, binascii.Error, UnicodeError) as exc:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Некоректний cursor") from exc


def _typed_id(raw_id: int | str, kind: type[Any]) -> int | str | uuid.UUID:
    try:
        if kind is uuid.UUID and type(raw_id) is str:
            return uuid.UUID(raw_id)
        if kind is int and type(raw_id) is int and raw_id >= 0:
            return raw_id
        if kind is str and type(raw_id) is str:
            return raw_id
    except ValueError:
        pass
    raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Некоректний cursor")


def decode_cursor(cursor: str) -> tuple[int, uuid.UUID]:
    """Позиція зі `next_cursor` списку з UUID-ключем. Будь-що інше — 422 `VALIDATION_ERROR` (курсор не вгадують
    і не конструюють)."""
    created, raw_id = _decode_raw(cursor)
    try:
        if type(raw_id) is str:
            return created, uuid.UUID(raw_id)
    except ValueError:
        pass
    raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Некоректний cursor")


async def fetch_page(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    time_col: InstrumentedAttribute[int],
    id_col: InstrumentedAttribute[Any],
    limit: int,
    cursor: str | None,
) -> tuple[list[Any], str | None]:
    """Сторінка сутностей `stmt` у порядку «нові першими» (`time_col`, `id_col` за спаданням) і `next_cursor`.

    `id_col` — UUID, ціле чи текст (унікальний ключ сутності); курсор іншого типу — 422. Береться `limit + 1`
    рядків: зайвий лише показує, що далі є ще (курсор — позиція останнього рядка сторінки).
    """
    if cursor is not None:
        after_time, raw_id = _decode_raw(cursor)
        after_id = _typed_id(raw_id, id_col.type.python_type)
        stmt = stmt.where(tuple_(time_col, id_col) < tuple_(literal(after_time), literal(after_id)))
    rows = list((await session.scalars(stmt.order_by(time_col.desc(), id_col.desc()).limit(limit + 1))).all())
    if len(rows) <= limit:
        return rows, None
    rows = rows[:limit]
    last = rows[-1]
    return rows, encode_cursor(getattr(last, time_col.key), getattr(last, id_col.key))


def one_of(values: tuple[str, ...]) -> str:
    """Шаблон для `Query(pattern=)`: значення з відомого набору (в OpenAPI лишається `pattern`)."""
    return "^(" + "|".join(values) + ")$"


def refusal_error(refused: BotControlRefused, *, confirm: Mapping[str, str] | None = None) -> ApiError:
    """Відмова доменної команди → відповідь API (стан бота не змінено).

    `confirm` — `{action, phrase}` дії для `confirmation_required`: обробник не попросив підтвердження за станом
    бота, прочитаним до операції, а операція його вимагає (стан змінився між ними, рев'ю T6.2). З ними відповідь
    така сама, як 403 `CONFIRMATION_REQUIRED` з `confirm_action()`, і UI показує людині діалог з фразою."""
    if refused.reason == "bot_not_found":
        return ApiError(404, ErrorCode.BOT_NOT_FOUND, "Бота немає")
    if refused.reason == "confirmation_required":
        details = _details(refused)
        if confirm is not None:
            details = {**refused.details, **confirm, "command": refused.command, "reason": refused.reason}
        return ApiError(403, ErrorCode.CONFIRMATION_REQUIRED, "Дія потребує підтвердження людини", details=details)
    if refused.reason.startswith("confirmation_"):
        # Підтвердження не підходить до цієї дії: чуже, застаріле (> 10 хв), уже використане чи для іншого стану.
        return ApiError(
            403,
            ErrorCode.CONFIRMATION_INVALID,
            "Підтвердження не підходить до цієї дії; підтвердіть її ще раз",
            details=_details(refused),
        )
    return ApiError(409, ErrorCode.COMMAND_REFUSED, f"Команду відхилено: {refused.reason}", details=_details(refused))


def _details(refused: BotControlRefused) -> dict[str, Any]:
    # `command` і `reason` — після `details`: деталі домену не можуть їх перекрити.
    return {**refused.details, "command": refused.command, "reason": refused.reason}


def idempotency_key(request: Request) -> str | None:
    """Ключ дії, який поклало middleware ідемпотентності (`request.state.idempotency_key`)."""
    key = getattr(request.state, "idempotency_key", None)
    return key if isinstance(key, str) else None


async def audit_after(
    request: Request,
    sessions: async_sessionmaker[AsyncSession],
    *,
    action: str,
    account_id: uuid.UUID | None = None,
    bot_id: uuid.UUID | None = None,
    target: str | None = None,
    payload: Mapping[str, Any] | None = None,
    result: Mapping[str, Any] | None = None,
) -> None:
    """Запис `audit_log` після виконаної дії окремою транзакцією (для дій, чия операція має власну транзакцію).

    Збій запису не скасовує виконану дію (відповідь 5xx помилково казала б, що її не виконано): лише error-лог
    `api_audit_write_failed`. Дії, що пишуть свої рядки самі, записують аудит у тій самій транзакції (`AuditWriter`).
    """
    try:
        async with sessions() as session, session.begin():
            await context(request).audit.write(
                session,
                action=action,
                account_id=account_id,
                bot_id=bot_id,
                target=target,
                idempotency_key=idempotency_key(request),
                request=payload,
                result=result,
            )
    except Exception as exc:  # noqa: BLE001 — дію вже виконано: збій аудиту логуємо, а не видаємо за збій дії
        _log.error(
            "api_audit_write_failed",
            action=action,
            account_id=None if account_id is None else str(account_id),
            bot_id=None if bot_id is None else str(bot_id),
            error_type=type(exc).__name__,
        )
