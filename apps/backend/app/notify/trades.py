"""INFO «угоду відкрито / закрито» (ТЗ §12, T5.6): read-only опитувач `positions` акаунтів цього комп'ютера.

Торгове ядро не чіпається: модуль лише читає. Стан — у пам'яті: позиція, відкрита до старту процесу, як нова не
оголошується (її закриття — оголошується); події, пропущені за час простою процесу, не відновлюються.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Any, Final, Protocol

from sqlalchemy import false, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.exchange.models import ExchangeAccount
from app.ml.models import MECHANICAL_KEY, ModelArtifact
from app.notify.center import Alert, Severity
from app.notify.display import local_time
from app.trading.models import Bot, Position

TRADES_POLL_MS: Final = 5000
# Запас на транзакцію, що закомітилась пізніше за свій `updated_at_ms`.
_OVERLAP_MS: Final = 60_000

# Угода механічного артефакту (рішення 0065): результат нічого не каже про модель.
MECHANICAL_LINE: Final = "Механічний бот: перевірка механіки, не модель"

_log = get_logger("app.notify")


class Publisher(Protocol):
    def publish(self, alert: Alert) -> str | None: ...


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


def _number(value: Decimal) -> str:
    return format(value.normalize(), "f")


class TradeNotifier:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        center: Publisher,
        *,
        host_id: str,
        started_at_ms: int,
        poll_ms: int = TRADES_POLL_MS,
        sleep: Callable[[int], Awaitable[None]] = _sleep_ms,
    ) -> None:
        self._sessions = sessions
        self._center = center
        self._host_id = host_id
        self._started_at_ms = started_at_ms
        self._poll_ms = poll_ms
        self._sleep = sleep
        self._since_ms = started_at_ms
        self._open: set[uuid.UUID] = set()
        self._done: set[uuid.UUID] = set()  # закриті, про які вже все сказано (одна угода — один id)
        self._failing = False

    async def run(self) -> None:
        """Опитувати, доки не скасують. Збій проходу — лог (раз на серію) і наступний прохід."""
        while True:
            try:
                await self.poll_once()
                self._failing = False
            except Exception as exc:  # noqa: BLE001 — INFO-сповіщення не критичні для торгівлі
                if not self._failing:
                    self._failing = True
                    _log.warning("telegram_trades_poll_failed", error_type=type(exc).__name__)
            await self._sleep(self._poll_ms)

    async def poll_once(self) -> None:
        polled_at_ms = now_ms()
        statement = (
            select(
                Position.id,
                Position.bot_id,
                Position.mode,
                Position.symbol,
                Position.side,
                Position.status,
                Position.qty,
                Position.entry_price,
                Position.realized_pnl,
                Position.close_reason,
                Position.opened_at_ms,
                Position.closed_at_ms,
                func.coalesce(ModelArtifact.metadata_json.has_key(MECHANICAL_KEY), false()).label("mechanical"),
            )
            .join(ExchangeAccount, ExchangeAccount.id == Position.account_id)
            .outerjoin(Bot, Bot.id == Position.bot_id)
            # Ручний тестовий ордер моделі не має: тоді — модель бота.
            .outerjoin(
                ModelArtifact,
                ModelArtifact.model_version == func.coalesce(Position.model_version, Bot.model_version),
            )
            .where(
                ExchangeAccount.allowed_host_id == self._host_id,
                or_(
                    Position.status == "OPEN",
                    Position.id.in_(self._open),
                    Position.updated_at_ms >= self._since_ms - _OVERLAP_MS,
                ),
            )
            .order_by(Position.opened_at_ms, Position.id)
        )
        async with self._sessions() as session:
            rows = (await session.execute(statement)).all()
        for row in rows:
            self._observe(row)
        self._since_ms = polled_at_ms

    def _observe(self, row: Any) -> None:
        if row.id in self._done:
            return
        known = row.id in self._open
        is_new = not known and row.opened_at_ms >= self._started_at_ms
        if is_new:
            self._publish("opened", row)
        if row.status == "OPEN":
            self._open.add(row.id)
            return
        # Закрита: оголошується, якщо бачили її відкритою або вона з'явилась уже за цього процесу.
        if known or is_new:
            self._publish("closed", row)
        self._open.discard(row.id)
        self._done.add(row.id)

    def _publish(self, kind: str, row: Any) -> None:
        lines = [
            "Угоду відкрито" if kind == "opened" else "Угоду закрито",
            f"{row.symbol} {row.side} ({row.mode})",
            f"Кількість: {_number(row.qty)}",
        ]
        if row.mechanical:
            lines.insert(1, MECHANICAL_LINE)
        if row.entry_price is not None:
            lines.append(f"Ціна входу: {_number(row.entry_price)}")
        if kind == "closed":
            if row.realized_pnl is not None:
                lines.append(f"PnL (чистий): {_number(row.realized_pnl)} USDT")
            if row.close_reason is not None:
                lines.append(f"Причина закриття: {row.close_reason}")
        at_ms = row.opened_at_ms if kind == "opened" else row.closed_at_ms
        if at_ms is not None:
            lines.append(f"Час: {local_time(at_ms)}")
        lines.append(f"bot_id: {row.bot_id}")
        self._center.publish(Alert(Severity.INFO, f"trade_{kind}|{row.id}", "\n".join(lines)))
