"""Журнал рішень `decision_log` (ТЗ §12, §15, T6.7): сигнал → ризик → ордер → результат.

Лише читання. Числа — рядками, як у решті API. Екран нічого з них не перераховує.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Query, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.base import ApiModel
from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    BotIdFilter,
    DecimalStr,
    PageCursor,
    PageLimit,
    fetch_page,
    one_of,
)
from app.api.context import db_sessions
from app.api.errors import ErrorResponse
from app.trading.models import DECISION_STAGES, Bot, DecisionLog

router = APIRouter(prefix="/decisions", tags=["decisions"])


class DecisionOut(ApiModel):
    id: int
    """Ідентифікатор рядка журналу."""
    bot_id: uuid.UUID
    """Бот, якого стосується рішення."""
    symbol: str
    """Символ бота."""
    signal_id: uuid.UUID | None
    """Сигнал, якщо рядок до нього прив'язаний."""
    order_id: uuid.UUID | None
    """Ордер, якщо рядок до нього прив'язаний."""
    stage: str
    """`SIGNAL` / `RISK` / `ORDER` / `RESULT`."""
    decision: str
    """Рішення цього етапу (`ENTER`, `SKIP`, `APPROVE`, `REJECT`, …)."""
    reason_code: str | None
    """Код причини; `null` — причини немає."""
    probability: DecimalStr | None
    """Ймовірність моделі, якщо її записано; рядок."""
    expected_edge_atr: DecimalStr | None
    """Очікувана вигода в ATR, якщо її записано; рядок."""
    slippage_atr: DecimalStr | None
    """Фактичний slippage в ATR для рядка результату; рядок. `null` — не цей рядок."""
    details: dict[str, Any] | None
    """Деталі, як їх записав торговий процес. Секретів там немає."""
    ts_ms: int
    """Час запису, мс UTC."""


class DecisionPage(ApiModel):
    items: list[DecisionOut]
    """Рядки сторінки, нові першими."""
    next_cursor: str | None
    """`null` — це остання сторінка."""


@router.get(
    "",
    response_model=DecisionPage,
    summary="Журнал рішень",
    responses={503: {"model": ErrorResponse, "description": "БД не підключено до API (DATABASE_UNAVAILABLE)"}},
    description="Нові першими. Сторінки за курсором `next_cursor`. Екран показує рядки як є.",
)
async def list_decisions(
    request: Request,
    limit: PageLimit = DEFAULT_PAGE_LIMIT,
    cursor: PageCursor = None,
    bot_id: BotIdFilter = None,
    stage: Annotated[str | None, Query(pattern=one_of(DECISION_STAGES), description="Лише цей етап журналу")] = None,
) -> DecisionPage:
    sessions = db_sessions(request)
    stmt = select(DecisionLog)
    if bot_id is not None:
        stmt = stmt.where(DecisionLog.bot_id == bot_id)
    if stage is not None:
        stmt = stmt.where(DecisionLog.stage == stage)
    async with sessions() as session:
        rows, next_cursor = await fetch_page(
            session, stmt, time_col=DecisionLog.ts_ms, id_col=DecisionLog.id, limit=limit, cursor=cursor
        )
        symbols = await _symbols(session, {row.bot_id for row in rows})
    return DecisionPage(items=[_out(row, symbols[row.bot_id]) for row in rows], next_cursor=next_cursor)


async def _symbols(session: AsyncSession, bot_ids: set[uuid.UUID]) -> dict[uuid.UUID, str]:
    if not bot_ids:
        return {}
    rows = (await session.execute(select(Bot.id, Bot.symbol).where(Bot.id.in_(bot_ids)))).all()
    found: dict[uuid.UUID, str] = {}
    for bot_id, symbol in rows:
        found[bot_id] = symbol
    return found


def _out(row: DecisionLog, symbol: str) -> DecisionOut:
    details = row.details if isinstance(row.details, dict) else None
    return DecisionOut(
        id=row.id,
        bot_id=row.bot_id,
        symbol=symbol,
        signal_id=row.signal_id,
        order_id=row.order_id,
        stage=row.stage,
        decision=row.decision,
        reason_code=row.reason_code,
        probability=row.probability,
        expected_edge_atr=row.expected_edge_atr,
        slippage_atr=row.slippage_atr,
        details=details,
        ts_ms=row.ts_ms,
    )
