"""Спільні правила обробників API (T6.1, ТЗ §16): `Decimal` рядком, пагінація курсором, відмова команди → помилка.

- **Гроші, ціни, кількості** у JSON — рядок без експоненти (`DecimalStr`): `float` у відповіді втратив би точність
  (AGENTS.md, інваріант 3), а UI передає значення назад рядком.
- **Пагінація** — курсор за `(час створення, id)` у порядку «нові першими»; `limit` ≤ `MAX_PAGE_LIMIT`. Курсор — лише
  позиція в списку, не секрет і не права: непрозорий рядок, який клієнт повертає як є.
- **Відмова команди бота** (`BotControlRefused`, `app/trading/bot_control.py`) → `ApiError`: `bot_not_found` → 404,
  `confirmation_*` → 403 (підтвердження Live — T6.2), решта → 409 `COMMAND_REFUSED` з `details.reason`.
"""

from __future__ import annotations

import base64
import binascii
import json
import uuid
from decimal import Decimal
from typing import Annotated, Any, Final

from fastapi import Query
from pydantic import PlainSerializer
from sqlalchemy import Select, literal, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from app.api.errors import ApiError, ErrorCode
from app.trading.bot_control import BotControlRefused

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


def encode_cursor(created_at_ms: int, row_id: uuid.UUID) -> str:
    raw = json.dumps([created_at_ms, str(row_id)], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[int, uuid.UUID]:
    """Позиція зі `next_cursor`. Будь-що інше — 422 `VALIDATION_ERROR` (курсор не вгадують і не конструюють)."""
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        if not isinstance(data, list) or len(data) != 2:
            raise ValueError("форма")
        created, raw_id = data
        if type(created) is not int or created < 0 or not isinstance(raw_id, str):
            raise ValueError("типи")
        return created, uuid.UUID(raw_id)
    except (ValueError, binascii.Error, UnicodeError) as exc:
        raise ApiError(422, ErrorCode.VALIDATION_ERROR, "Некоректний cursor") from exc


async def fetch_page(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    time_col: InstrumentedAttribute[int],
    id_col: InstrumentedAttribute[uuid.UUID],
    limit: int,
    cursor: str | None,
) -> tuple[list[Any], str | None]:
    """Сторінка сутностей `stmt` у порядку «нові першими» (`time_col`, `id_col` за спаданням) і `next_cursor`.

    Береться `limit + 1` рядків: зайвий лише показує, що далі є ще (курсор — позиція останнього рядка сторінки).
    """
    if cursor is not None:
        after_time, after_id = decode_cursor(cursor)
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


def refusal_error(refused: BotControlRefused) -> ApiError:
    """Відмова доменної команди → відповідь API (стан бота не змінено)."""
    if refused.reason == "bot_not_found":
        return ApiError(404, ErrorCode.BOT_NOT_FOUND, "Бота немає")
    if refused.reason.startswith("confirmation_"):
        return ApiError(
            403,
            ErrorCode.CONFIRMATION_REQUIRED,
            "Дія потребує підтвердження людини; підтвердження небезпечних дій — окрема функція API (T6.2)",
            details=_details(refused),
        )
    return ApiError(409, ErrorCode.COMMAND_REFUSED, f"Команду відхилено: {refused.reason}", details=_details(refused))


def _details(refused: BotControlRefused) -> dict[str, Any]:
    # `command` і `reason` — після `details`: деталі домену не можуть їх перекрити.
    return {**refused.details, "command": refused.command, "reason": refused.reason}
