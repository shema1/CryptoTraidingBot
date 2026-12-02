"""Тайм-аут входу `entry_timeout_s` (ТЗ §7.1, §9.3; рішення 0027; `docs/architecture/b2-bot.md` §6; T5.2 5/5).

Залишок вхідного ордера бота, що не виконався за `entry_timeout_s` від переходу в `OPEN`, скасовується через
`submission.cancel_order` (write-ahead `OPEN → PENDING_CANCEL`, підтвердження `→ CANCELED` — факт біржі). Локального
`EXPIRED` немає: живий на біржі ордер випав би з активних, і новий вхід дав би другу позицію. Виконаний шматок
лишається позицією під SL (PPM). Пріоритет — `RECONCILE`, не `PROTECTION`.

Таймер живе в задачі бота (`BotLoop.run`), а не у звірці: звірку з непорожнім допуском акаунта крок 0 зупиняє. Окрема
задача поруч з очікуванням свічки, без локу бота: скасування не чекає ні свічки, ні `submit_order`, що тримає лок до
`unknown_escalation_s`; конкурентних писачів ордера розводить OCC графа. Статус бота не перевіряється: скасування
входу зменшує ризик і йде з `PAUSED` / `RECONCILING` / `STARTING` (b2 §5).

**Відлік.** Від першої події ордера в `OPEN` / `PARTIALLY_FILLED` (`order_events.ts_ms`); без такої події — від
`created_at_ms` (раніше, тобто суворіше). Пам'яті між рестартами таймер не має: на старті задачі бота
(`EntryTimeouts.check` у `run_bot`, до моделі й даних) відкрита решта, старша за тайм-аут, скасовується одразу — це і є
«вік ордера після рестарту».

**Повтор.** `PENDING_CANCEL`, що не підтвердився, скасовується ще раз через 5 с … 60 с (подвоєння, jitter ±20 %), без
межі кількості (скасування лише зменшує ризик); `CANCEL_ESCALATION_ATTEMPTS` спроб без підтвердження — CRITICAL
`entry_timeout_cancel_escalated` раз на ордер. Перший прохід процесу — одразу (`PENDING_CANCEL` після `FAILED` сам не
дорозв'язується, контракт `cancel_order`). Невизначеність — тригер звірки акаунта (`AccountStream.trigger`): запит не
вдався (`FAILED`), біржа не має ордера серед активних, а факту немає (або повтор знову бачить «немає серед активних», а
факт не застосовано: fills не дійшли), або факт суперечить БД (`ANOMALY`). Чисто застосований факт (`APPLIED`, напр.
`CANCELED`) звірки не тригерить. `OrderConflict` (стан змінили WS чи звірка) — warning, наступний тік. Інший виняток
(БД, помилка коду) летить далі: смерть задачі бота (`ERROR`, b2 §4).
"""

from __future__ import annotations

import random
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.config import ENTRY_TIMEOUT_MAX_S, ENTRY_TIMEOUT_MIN_S
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.protection.emergency import cancel_recorded_order
from app.reconcile.orders import OrderApplyOutcome
from app.trading.models import Order, OrderEvent
from app.trading.order_state import OrderConflict
from app.trading.submission import CancelOutcome

__all__ = [
    "CANCEL_ESCALATION_ATTEMPTS",
    "CANCEL_RETRY_INITIAL_MS",
    "CANCEL_RETRY_JITTER",
    "CANCEL_RETRY_MAX_MS",
    "ENTRY_TIMEOUT_REASON",
    "ENTRY_TIMEOUT_TICK_MS",
    "EntryTimeouts",
]

_LOG = get_logger(__name__)

# Крок таймера: точність скасування ±1 с на тайм-аут 5 … 60 с.
ENTRY_TIMEOUT_TICK_MS: Final = 1_000
# Повтор скасування `PENDING_CANCEL`, що не підтвердився: 5 с × 2ⁿ до 60 с, jitter ±20 %. Межі кількості немає:
# скасування лише зменшує ризик, а ордер може бути ще живий на біржі; натомість серія з `CANCEL_ESCALATION_ATTEMPTS`
# спроб без підтвердження (≈ 75 с) — CRITICAL раз на ордер.
CANCEL_RETRY_INITIAL_MS: Final = 5_000
CANCEL_RETRY_MAX_MS: Final = 60_000
CANCEL_RETRY_JITTER: Final = 0.2
CANCEL_ESCALATION_ATTEMPTS: Final = 5
ENTRY_TIMEOUT_REASON: Final = "ENTRY_TIMEOUT"
_STARTED_STATES: Final = ("OPEN", "PARTIALLY_FILLED")
_WATCHED_STATES: Final = ("OPEN", "PARTIALLY_FILLED", "PENDING_CANCEL")
_PRIORITY: Final = RequestPriority.RECONCILE


@dataclass(frozen=True, slots=True)
class _Retry:
    at_ms: int
    delay_ms: int
    attempts: int
    escalated: bool


def _jitter(delay_ms: int) -> int:
    factor = random.uniform(1 - CANCEL_RETRY_JITTER, 1 + CANCEL_RETRY_JITTER)  # noqa: S311 — jitter паузи, не криптографія
    return round(delay_ms * factor)


class EntryTimeouts:
    """Таймер `entry_timeout_s` вхідних ордерів одного бота. Див. docstring модуля."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        bot_id: uuid.UUID,
        account_id: uuid.UUID,
        timeout_s: int,
        reconcile: Callable[[str], Awaitable[None]],
        sleeper: Callable[[int], Awaitable[None]],
        jitter: Callable[[int], int] = _jitter,
    ) -> None:
        if type(timeout_s) is not int or not ENTRY_TIMEOUT_MIN_S <= timeout_s <= ENTRY_TIMEOUT_MAX_S:
            raise ValueError(f"entry_timeout_s має бути цілим у [{ENTRY_TIMEOUT_MIN_S}, {ENTRY_TIMEOUT_MAX_S}]")
        self._sessions = sessions
        self._adapter = adapter
        self._bot_id = bot_id
        self._account_id = account_id
        self._timeout_ms = timeout_s * 1_000
        self._reconcile = reconcile
        self._sleeper = sleeper
        self._jitter = jitter
        self._retries: dict[uuid.UUID, _Retry] = {}
        self._log = _LOG.bind(bot_id=str(bot_id), account_id=str(account_id))

    async def run(self) -> None:
        """Прохід кожні `ENTRY_TIMEOUT_TICK_MS`, доки задачу не скасують. Виняток проходу — далі (смерть задачі)."""
        while True:
            await self.check()
            await self._sleeper(ENTRY_TIMEOUT_TICK_MS)

    async def check(self) -> None:
        """Один прохід: скасувати вхідні ордери бота, відкриті довше за тайм-аут (див. docstring модуля)."""
        started = (
            select(func.min(OrderEvent.ts_ms))
            .where(OrderEvent.order_id == Order.id, OrderEvent.to_state.in_(_STARTED_STATES))
            .correlate(Order)
            .scalar_subquery()
        )
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Order.id, Order.state, Order.client_order_id, Order.created_at_ms, started.label("opened"))
                    .where(
                        Order.bot_id == self._bot_id,
                        Order.account_id == self._account_id,
                        Order.reduce_only.is_(False),
                        Order.state.in_(_WATCHED_STATES),
                    )
                    .order_by(Order.created_at_ms)
                )
            ).all()
        current = now_ms()
        watched = {row.id for row in rows}
        self._retries = {order_id: retry for order_id, retry in self._retries.items() if order_id in watched}
        for row in rows:
            opened_ms = row.opened if row.opened is not None else row.created_at_ms
            age_ms = current - opened_ms
            if age_ms < self._timeout_ms:
                continue
            retry = self._retries.get(row.id)
            if row.state == "PENDING_CANCEL" and retry is not None and current < retry.at_ms:
                continue
            await self._cancel(row.id, state=row.state, client_order_id=row.client_order_id, age_ms=age_ms)

    async def _cancel(self, order_id: uuid.UUID, *, state: str, client_order_id: str | None, age_ms: int) -> None:
        log = self._log.bind(order_id=str(order_id), client_order_id=client_order_id, state=state, age_ms=age_ms)
        previous = self._retries.get(order_id)
        delay_ms = CANCEL_RETRY_INITIAL_MS if previous is None else min(previous.delay_ms * 2, CANCEL_RETRY_MAX_MS)
        retry = _Retry(
            at_ms=now_ms() + self._jitter(delay_ms),
            delay_ms=delay_ms,
            attempts=1 if previous is None else previous.attempts + 1,
            escalated=previous is not None and previous.escalated,
        )
        self._retries[order_id] = retry
        try:
            done = await cancel_recorded_order(
                self._sessions,
                self._adapter,
                order_id,
                account_id=self._account_id,
                reason=ENTRY_TIMEOUT_REASON,
                priority=_PRIORITY,
            )
        except OrderConflict:
            # WS чи звірка змінили ордер між читанням і write-ahead: наступний тік перечитає стан.
            self._retries[order_id] = _Retry(
                at_ms=0, delay_ms=delay_ms, attempts=retry.attempts, escalated=retry.escalated
            )
            log.warning("entry_timeout_cancel_conflict")
            return
        outcome = done.result.outcome
        if outcome is CancelOutcome.ALREADY_TERMINAL or done.applied is OrderApplyOutcome.APPLIED:
            self._retries.pop(order_id, None)  # факт біржі вже в БД: ордер термінальний або перейде за fills
        # «Немає серед активних» з фактом `FILLED` правило лишає `fills` (`UNCHANGED`): fills зазвичай уже в дорозі по
        # WS, тож звірка — лише якщо й повтор через паузу бачить те саме (fills загублено, їх добирає звірка). Факт,
        # застосований чисто (`APPLIED`, напр. `CANCELED`), звірки не потребує.
        uncertain = (
            outcome is CancelOutcome.FAILED
            or (
                outcome is CancelOutcome.NOT_ACTIVE
                and (done.applied is None or (previous is not None and done.applied is not OrderApplyOutcome.APPLIED))
            )
            or done.applied is OrderApplyOutcome.ANOMALY
        )
        log.warning(
            "entry_timeout_cancel",
            outcome=outcome.value,
            applied=None if done.applied is None else done.applied.value,
            error_type=done.result.error_type,
            attempt=retry.attempts,
            retry_in_ms=delay_ms if order_id in self._retries else None,
            reconcile=uncertain,
        )
        if order_id in self._retries and retry.attempts >= CANCEL_ESCALATION_ATTEMPTS and not retry.escalated:
            self._retries[order_id] = _Retry(
                at_ms=retry.at_ms, delay_ms=retry.delay_ms, attempts=retry.attempts, escalated=True
            )
            log.critical(
                "entry_timeout_cancel_escalated",
                attempts=retry.attempts,
                hint="залишок входу не скасовано: перевірити ордер на біржі; повтори тривають, входів бота немає",
            )
        if uncertain:
            await self._reconcile(f"entry_timeout_cancel_{outcome.value.lower()}")
