"""Монітор лімітів акаунта: статус Risk Engine `NORMAL/RESTRICTED/HALTED` і паузи ботів (ТЗ §8.5; Б1 §6.1; рішення
0029, 0031, 0038; T4.2).

**Коли працює.** Лише на **узгодженому** знімку капіталу (`EquityRecorder`, `RECORDED`: журнал наздогнав баланс, якорі
— `next_anchors`) і **в тій самій транзакції**, що записує знімок (`evaluate`): жоден записаний знімок не лишається
неоціненим, а `BalanceUpdate` і живий баланс статус не змінюють. Інакше виведення при `JOURNAL_BEHIND` дало б хибний
`HALTED` (рішення 0029 п. 4).

**Статус** — ті самі чисті функції, що в бектесті (`limits.py`): спершу північ UTC (`risk_status_at_new_day`: доба
знімка пізніша за добу останньої зміни статусу → `RESTRICTED` знімається), потім `next_risk_status` за equity, піком і
початком дня знімка. У межах доби статус лише посилюється.
- **Просадка → `HALTED`.** `risk_status = HALTED`, запуск `emergency_runs` (`trigger = RISK_HALTED`; активний запуск
  — продовжується, другий не створюється) і `emergency_run_id` — в одній транзакції зі знімком (крок 1 Emergency Stop;
  тригер БД не дає `HALTED` без запуску). Після коміту — `EmergencyWaker.wake` (задача протоколу — T4.6). Вихід — лише
  `release_halted` (людина, після `RELEASED` Emergency Stop).
- **Денний ліміт → `RESTRICTED`.** Боти акаунта отримують `PAUSED` (`DAILY_LOSS`) — окремими транзакціями через
  модуль статусів, на кожному знімку (бот, стартований при `RESTRICTED`, теж). Без примусового закриття позицій
  (рішення власника 2026-11-21, 0038): тож і «наближений» початок дня після простою через північ (рішення 0029 п. 7)
  дає лише паузу.
- **Нова доба** → `NORMAL`, `DAILY_LOSS` знімається. `HALTED` північ не знімає.
- **Серія збитків** — область бота: `loss_streak` із закритих позицій бота (як `RiskGate`) і `check_cooldown` на
  відкритті поточного бару → `COOLDOWN` ставиться або знімається. Статус акаунта не змінює.

**Збої (fail-closed).** Немає рядка `system_state`, немає чи зіпсований `risk_config`, зіпсовані якорі (`ValueError`,
`LookupError`) — статус не змінюється, знімок записується, входи акаунта блокуються (`block_entries`) і CRITICAL.
Збій БД — виняток: транзакція знімка відкочується (`equity_snapshot_failed`), застарілий знімок блокує входи в
`RiskGate`.
Помилка паузи одного бота — CRITICAL, решта ботів обробляється, наступний знімок повторює. Поки журнал відстає
(`JOURNAL_BEHIND`), а живий equity уже за межею просадки — CRITICAL `risk_drawdown_unconfirmed` (не частіше ніж раз на
`EQUITY_STALL_ESCALATION_MS`); статус не змінюється, бо до узгодження це може бути виведення.

**Ручні дії** (підтвердження людини в `audit_log` пише API, T6.2; тригери БД перевіряють його ще раз):
- `release_halted` — вихід із `HALTED` у `NORMAL` зі скиданням піку й початку дня на поточний equity
  (`risk.halted.release`);
- `reanchor_equity` — перезакріплення якорів при зависанні знімків (`equity_snapshots_stalled`, `risk.anchors.reset`);
  статус не змінює (`RESTRICTED` лишається до півночі, `HALTED` — до `release_halted`).
Обидві пишуть знімок із `confirmed_audit_id` без звірки з журналом (курсор — останній рядок `ledger`) під тим самим
advisory-блокуванням, що й звичайні знімки.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Final, Protocol

from sqlalchemy import func, insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Balance, Timeframe
from app.risk.config import load_risk_limits
from app.risk.equity import (
    EQUITY_STALL_ESCALATION_MS,
    SETTLE_COIN,
    SnapshotOutcome,
    SnapshotResult,
    journal_wallets,
    utc_day_start_ms,
)
from app.risk.ledger import account_lock, sync_ledger
from app.risk.limits import (
    AccountRiskStatus,
    EquityAnchors,
    RiskLimits,
    check_cooldown,
    check_drawdown,
    loss_streak,
    next_risk_status,
    risk_status_at_new_day,
)
from app.risk.models import EmergencyRun, EquitySnapshot, LedgerEntry, RiskEvent, SystemState
from app.risk.reasons import RiskReason
from app.trading.bot_status import STATUS_WRITE_ATTEMPTS, add_pause_reason, remove_pause_reason
from app.trading.models import Bot
from app.trading.models import Position as PositionRow

__all__ = [
    "RISK_ANCHORS_RESET",
    "RISK_DAY_RESET",
    "RISK_HALT_RELEASED",
    "EmergencyWaker",
    "RiskEvaluation",
    "RiskMonitor",
    "RiskReleaseRefused",
    "reanchor_equity",
    "release_halted",
]

_LOG = get_logger("app.risk.monitor")

# Коди `risk_events` для змін статусу, що не є відмовою входу.
RISK_DAY_RESET: Final = "RISK_DAY_RESET"
RISK_HALT_RELEASED: Final = "RISK_HALT_RELEASED"
RISK_ANCHORS_RESET: Final = "RISK_ANCHORS_RESET"

_STATUS_REASON: Final = {
    AccountRiskStatus.HALTED: str(RiskReason.RISK_MAX_DRAWDOWN),
    AccountRiskStatus.RESTRICTED: str(RiskReason.RISK_DAILY_LOSS),
    AccountRiskStatus.NORMAL: RISK_DAY_RESET,
}
_CLOSED_POSITION: Final = ("CLOSED", "CLOSED_EXTERNALLY")
_DAILY_LOSS: Final = "DAILY_LOSS"
_COOLDOWN: Final = "COOLDOWN"
_FAILED: Final = "risk_monitor_failed"


class EmergencyWaker(Protocol):
    """Задача Emergency Stop акаунта (T4.6). Монітор лише будить її після коміту запуску; рестарт процесу задача
    продовжує сама з `current_step`."""

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None: ...


class _LogOnlyEmergency:
    """До T4.6 протоколу немає: запуск записано (входи заблоковано `emergency_run_id`), про нього — CRITICAL."""

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        _LOG.critical("emergency_stop_requested", account_id=str(account_id), run_id=str(run_id), trigger="RISK_HALTED")


class RiskReleaseRefused(Exception):
    """Ручну дію відхилено: `problem` — `not_halted`, `emergency_stop_active`, `confirmation_rejected`,
    `system_state_missing`, `equity_not_positive`, `snapshot_clock`, `journal_behind` (гаманець біржі ≠ `cash_balance`
    останнього запису журналу — повторити пізніше), `integrity_error`."""

    def __init__(self, problem: str) -> None:
        super().__init__(problem)
        self.problem = problem


@dataclass(frozen=True, slots=True)
class RiskEvaluation:
    """Результат оцінки знімка (у транзакції знімка); `apply` діє за ним після коміту."""

    account_id: uuid.UUID
    ts_ms: int
    status_before: AccountRiskStatus | None
    status_after: AccountRiskStatus | None
    # Запуск Emergency Stop, з яким акаунт щойно перейшов у `HALTED` (будити задачу).
    halted_run_id: uuid.UUID | None
    limits: RiskLimits | None
    error: str | None


class RiskMonitor:
    """Монітор лімітів одного акаунта. Див. docstring модуля."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        account_id: uuid.UUID,
        emergency: EmergencyWaker | None = None,
        block_entries: Callable[[str], None] | None = None,
        attempts: int = STATUS_WRITE_ATTEMPTS,
    ) -> None:
        if not isinstance(account_id, uuid.UUID):
            raise TypeError("account_id має бути UUID")
        self._sessions = sessions
        self._account_id = account_id
        self._emergency: EmergencyWaker = emergency if emergency is not None else _LogOnlyEmergency()
        self._block_entries = block_entries
        self._attempts = attempts
        self._last_unconfirmed_alert_ms: int | None = None

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    def bind_entry_block(self, block_entries: Callable[[str], None]) -> None:
        """Блок входів акаунта (`AccountStream.block_entries`) — для збою оцінки."""
        self._block_entries = block_entries

    # --- оцінка в транзакції знімка ---

    async def evaluate(self, session: AsyncSession, snapshot: SnapshotResult) -> RiskEvaluation:
        """Статус за щойно записаним узгодженим знімком — у транзакції викликача (тій самій, що пише знімок).

        Зіпсовані дані (`ValueError`, `LookupError`) — оцінка з `error`, статус не змінено, знімок лишається. Збій БД —
        виняток викликачу (транзакція знімка відкочується).
        """
        anchors = snapshot.anchors
        if snapshot.outcome is not SnapshotOutcome.RECORDED or anchors is None:
            raise ValueError("оцінюється лише записаний узгоджений знімок")
        ts = snapshot.ts_ms
        try:
            state = (
                await session.execute(
                    select(SystemState)
                    .where(SystemState.account_id == self._account_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if state is None:
                raise LookupError("немає рядка system_state")
            limits = (await load_risk_limits(session, self._account_id)).limits
            current = AccountRiskStatus(state.risk_status)
            rolled = current
            if utc_day_start_ms(ts) > utc_day_start_ms(state.risk_status_changed_at_ms):
                rolled = risk_status_at_new_day(current)
            status = next_risk_status(
                current=rolled,
                equity=anchors.equity,
                peak_equity=anchors.peak_equity,
                day_start_equity=anchors.day_start_equity,
                limits=limits,
            )
        except (ValueError, LookupError) as exc:
            return RiskEvaluation(
                account_id=self._account_id,
                ts_ms=ts,
                status_before=None,
                status_after=None,
                halted_run_id=None,
                limits=None,
                error=type(exc).__name__,
            )
        halted_run: uuid.UUID | None = None
        # Північ скинула RESTRICTED, а знімок знову за денним лімітом: статус той самий, але це вже нова доба —
        # час зміни треба оновити, інакше наступні знімки знову «скидали б» RESTRICTED і зняли б його в межах доби.
        if status is not current or rolled is not current:
            values: dict[str, object] = {
                "risk_status": status.value,
                "risk_status_changed_at_ms": ts,
                "version": state.version + 1,
                "updated_at_ms": ts,
            }
            if status is AccountRiskStatus.HALTED and current is not AccountRiskStatus.HALTED:
                # Лише активний запуск: прив'язаний id може вказувати на вже `RELEASED` (між зняттям і відв'язуванням).
                halted_run = await self._emergency_run(session, ts)
                values["emergency_run_id"] = halted_run
            written = (
                await session.execute(
                    update(SystemState)
                    .where(SystemState.account_id == self._account_id, SystemState.version == state.version)
                    .values(**values)
                    .returning(SystemState.version)
                )
            ).scalar_one_or_none()
            if written is None:  # pragma: no cover — рядок під FOR UPDATE; другий рубіж
                raise RuntimeError("system_state змінився під блокуванням")
            await session.execute(
                insert(RiskEvent).values(
                    account_id=self._account_id,
                    kind="STATUS_CHANGE",
                    reason_code=_STATUS_REASON[status],
                    details={
                        "from": current.value,
                        "to": status.value,
                        "equity": str(anchors.equity),
                        "peak_equity": str(anchors.peak_equity),
                        "day_start_equity": str(anchors.day_start_equity),
                        "emergency_run_id": None if halted_run is None else str(halted_run),
                    },
                    ts_ms=ts,
                )
            )
        return RiskEvaluation(
            account_id=self._account_id,
            ts_ms=ts,
            status_before=current,
            status_after=status,
            halted_run_id=halted_run,
            limits=limits,
            error=None,
        )

    async def _emergency_run(self, session: AsyncSession, ts: int) -> uuid.UUID:
        """Активний (не `RELEASED`) запуск акаунта продовжується; інакше — новий `RISK_HALTED` (Б1 §6.4)."""
        active = (
            await session.execute(
                select(EmergencyRun.id)
                .where(EmergencyRun.account_id == self._account_id, EmergencyRun.status != "RELEASED")
                .with_for_update()
            )
        ).scalar_one_or_none()
        if active is not None:
            return active
        run_id: uuid.UUID = (
            await session.execute(
                insert(EmergencyRun)
                .values(account_id=self._account_id, trigger="RISK_HALTED", started_at_ms=ts)
                .returning(EmergencyRun.id)
            )
        ).scalar_one()
        return run_id

    # --- дії після коміту ---

    async def apply(self, evaluation: RiskEvaluation) -> None:
        """Після коміту знімка: лог зміни статусу, Emergency Stop, паузи ботів. Не кидає винятків, крім скасування."""
        self._last_unconfirmed_alert_ms = None
        context = {"account_id": str(self._account_id), "ts_ms": evaluation.ts_ms}
        if evaluation.error is not None or evaluation.status_after is None or evaluation.limits is None:
            _LOG.critical(_FAILED, error_type=evaluation.error, **context)
            if self._block_entries is not None:
                self._block_entries(_FAILED)
            return
        before, after = evaluation.status_before, evaluation.status_after
        if before is not after:
            level = {
                AccountRiskStatus.HALTED: _LOG.critical,
                AccountRiskStatus.RESTRICTED: _LOG.warning,
                AccountRiskStatus.NORMAL: _LOG.info,
            }[after]
            level(
                "risk_status_changed",
                status_before=None if before is None else before.value,
                status_after=after.value,
                **context,
            )
        if evaluation.halted_run_id is not None:
            try:
                self._emergency.wake(account_id=self._account_id, run_id=evaluation.halted_run_id)
            except Exception as exc:  # noqa: BLE001 — запуск записано, входи заблоковано; задача підніметься при рестарті
                _LOG.critical("emergency_wake_failed", error_type=type(exc).__name__, **context)
        try:
            await self._pause_bots(evaluation.ts_ms, after, evaluation.limits)
        except Exception as exc:  # noqa: BLE001 — статус закомічено; паузи повторить наступний знімок
            _LOG.critical(
                "risk_bot_pause_failed", account_id=str(self._account_id), bot_id=None, error_type=type(exc).__name__
            )

    async def _pause_bots(self, ts: int, status: AccountRiskStatus, limits: RiskLimits) -> None:
        async with self._sessions() as session:
            bots = (
                await session.execute(
                    select(Bot.id, Bot.timeframe, Bot.pause_reasons)
                    .where(Bot.account_id == self._account_id, Bot.status != "STOPPED")
                    .order_by(Bot.id)
                )
            ).all()
        for bot_id, timeframe, reasons in bots:
            try:
                if status is AccountRiskStatus.RESTRICTED and _DAILY_LOSS not in reasons:
                    await self._reason(bot_id, _DAILY_LOSS, add=True, ts=ts)
                elif status is AccountRiskStatus.NORMAL and _DAILY_LOSS in reasons:
                    await self._reason(bot_id, _DAILY_LOSS, add=False, ts=ts)
                blocked = await self._cooldown(bot_id, timeframe, ts, limits)
                if blocked and _COOLDOWN not in reasons:
                    await self._reason(bot_id, _COOLDOWN, add=True, ts=ts)
                elif not blocked and _COOLDOWN in reasons:
                    await self._reason(bot_id, _COOLDOWN, add=False, ts=ts)
            except Exception as exc:  # noqa: BLE001 — інші боти обробляються; наступний знімок повторить
                _LOG.critical(
                    "risk_bot_pause_failed",
                    account_id=str(self._account_id),
                    bot_id=str(bot_id),
                    error_type=type(exc).__name__,
                )

    async def _cooldown(self, bot_id: uuid.UUID, timeframe: str, ts: int, limits: RiskLimits) -> bool:
        bar_ms = Timeframe(timeframe).duration_ms
        async with self._sessions() as session:
            rows = await session.execute(
                select(PositionRow.realized_pnl, PositionRow.closed_at_ms)
                .where(PositionRow.bot_id == bot_id, PositionRow.status.in_(_CLOSED_POSITION))
                .order_by(PositionRow.closed_at_ms, PositionRow.id)
            )
            closed: list[tuple[Decimal, int]] = []
            for pnl, closed_at in rows:
                if pnl is None or closed_at is None:
                    raise ValueError("закрита позиція бота без PnL або часу закриття")
                closed.append((pnl, closed_at))
        streak = loss_streak(closed, bar_ms=bar_ms, at_bar_open_ms=ts - ts % bar_ms)
        decision = check_cooldown(
            consecutive_losses=streak.consecutive_losses,
            bars_since_last_loss=streak.bars_since_last_loss,
            max_consecutive_losses=limits.max_consecutive_losses,
            cooldown_bars=limits.cooldown_bars,
        )
        return not decision.ok

    async def _reason(self, bot_id: uuid.UUID, reason: str, *, add: bool, ts: int) -> None:
        async with self._sessions() as session, session.begin():
            if add:
                change = await add_pause_reason(session, bot_id, reason, attempts=self._attempts, now_ms_value=ts)
            else:
                change = await remove_pause_reason(session, bot_id, reason, attempts=self._attempts, now_ms_value=ts)
            if change is not None and add and reason == _COOLDOWN:
                await session.execute(
                    insert(RiskEvent).values(
                        account_id=self._account_id,
                        bot_id=bot_id,
                        kind="LIMIT_TRIGGERED",
                        reason_code=str(RiskReason.RISK_COOLDOWN),
                        details=None,
                        ts_ms=ts,
                    )
                )
        if change is not None:
            _LOG.warning(
                "bot_pause_reason_added" if add else "bot_pause_reason_removed",
                account_id=str(self._account_id),
                bot_id=str(bot_id),
                reason=reason,
                status_before=change.status_before,
                status_after=change.status_after,
            )

    # --- журнал відстає ---

    async def check_unconfirmed(self, *, equity: Decimal) -> None:
        """Знімок не записано (`JOURNAL_BEHIND`), а живий equity уже за межею просадки від піку останнього знімка —
        CRITICAL (не частіше ніж раз на `EQUITY_STALL_ESCALATION_MS`). Статус не змінюється: до узгодження журналу
        це може бути виведення, а не збиток (залишковий ризик — Б1 §6.1). Не кидає винятків, крім скасування."""
        try:
            async with self._sessions() as session:
                peak = (
                    await session.execute(
                        select(EquitySnapshot.peak_equity)
                        .where(EquitySnapshot.account_id == self._account_id)
                        .order_by(EquitySnapshot.ts_ms.desc())
                        .limit(1)
                    )
                ).scalar_one_or_none()
                if peak is None or peak <= 0:
                    return
                limits = (await load_risk_limits(session, self._account_id)).limits
            if check_drawdown(equity=equity, peak_equity=peak, limit_pct=limits.max_drawdown_pct).ok:
                return
        except Exception as exc:  # noqa: BLE001 — лише сповіщення; входи вже блокує застарілий знімок
            _LOG.warning(
                "risk_unconfirmed_check_failed", account_id=str(self._account_id), error_type=type(exc).__name__
            )
            return
        now = now_ms()
        if (
            self._last_unconfirmed_alert_ms is not None
            and now - self._last_unconfirmed_alert_ms < EQUITY_STALL_ESCALATION_MS
        ):
            return
        self._last_unconfirmed_alert_ms = now
        _LOG.critical(
            "risk_drawdown_unconfirmed",
            account_id=str(self._account_id),
            equity=str(equity),
            peak_equity=str(peak),
        )


# --- ручні дії людини ---


async def release_halted(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    *,
    account_id: uuid.UUID,
    audit_id: int,
) -> EquityAnchors:
    """Вихід акаунта з `HALTED` у `NORMAL` зі скиданням піку й початку дня на поточний equity біржі.

    Лише після `RELEASED` Emergency Stop акаунта (рішення власника 2026-11-21) і з підтвердженим записом `audit_log`
    `risk.halted.release` (`audit_id`; перевіряють і тригери БД). Знімок і статус — однією транзакцією.
    `adapter` — адаптер **саме цього акаунта** (протокол адаптера акаунта не знає; прив'язку дає реєстр торгового
    процесу, T5.1/T6.2): чужий адаптер записав би в `ledger` акаунта чужий журнал.
    """
    return await _reanchor(sessions, adapter, account_id=account_id, audit_id=audit_id, release=True)


async def reanchor_equity(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    *,
    account_id: uuid.UUID,
    audit_id: int,
) -> EquityAnchors:
    """Ручне перезакріплення якорів при зависанні знімків (`equity_snapshots_stalled`, рішення 0029): знімок з
    піком і початком дня = equity біржі, курсор — останній рядок `ledger`. Статус Risk Engine не змінюється.
    Підтвердження — `audit_log` `risk.anchors.reset`. Якщо журнал біржі пізніше віддасть запис, уже врахований у
    цьому балансі, знімки зависнуть знову (CRITICAL) — потрібне нове перезакріплення."""
    return await _reanchor(sessions, adapter, account_id=account_id, audit_id=audit_id, release=False)


async def _reanchor(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    *,
    account_id: uuid.UUID,
    audit_id: int,
    release: bool,
) -> EquityAnchors:
    if not isinstance(account_id, uuid.UUID):
        raise TypeError("account_id має бути UUID")
    if type(audit_id) is not int or audit_id <= 0:
        raise ValueError("audit_id має бути додатний int")
    await sync_ledger(sessions, adapter, account_id=account_id)
    balance = await adapter.fetch_balance(priority=RequestPriority.RECONCILE)
    if type(balance) is not Balance or balance.coin != SETTLE_COIN:
        raise ValueError(f"баланс має бути Balance у {SETTLE_COIN}")
    if balance.equity <= 0:
        raise RiskReleaseRefused("equity_not_positive")
    ts = now_ms()
    anchors = EquityAnchors(peak_equity=balance.equity, day_start_equity=balance.equity, equity=balance.equity)
    try:
        async with sessions() as session, session.begin():
            await account_lock(session, account_id)
            state = (
                await session.execute(
                    select(SystemState)
                    .where(SystemState.account_id == account_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if state is None:
                raise RiskReleaseRefused("system_state_missing")
            if release and state.risk_status != AccountRiskStatus.HALTED.value:
                raise RiskReleaseRefused("not_halted")
            if release and (
                state.emergency_run_id is not None
                or await session.scalar(
                    select(EmergencyRun.id).where(
                        EmergencyRun.account_id == account_id, EmergencyRun.status != "RELEASED"
                    )
                )
                is not None
            ):
                raise RiskReleaseRefused("emergency_stop_active")
            latest = await session.scalar(
                select(func.max(EquitySnapshot.ts_ms)).where(EquitySnapshot.account_id == account_id)
            )
            if latest is not None and ts <= latest:
                raise RiskReleaseRefused("snapshot_clock")
            # Баланс не новіший за журнал (як для першого знімка, рішення 0029 п. 4): інакше рух гаманця між
            # `sync_ledger` і `fetch_balance` потрапив би в якорі без рядка журналу, і знімки зависли б знову.
            wallets = await journal_wallets(session, account_id)
            if wallets is not None and balance.wallet_balance not in wallets:
                raise RiskReleaseRefused("journal_behind")
            cursor = await session.scalar(select(func.max(LedgerEntry.id)).where(LedgerEntry.account_id == account_id))
            await session.execute(
                insert(EquitySnapshot).values(
                    account_id=account_id,
                    ts_ms=ts,
                    equity=balance.equity,
                    wallet_balance=balance.wallet_balance,
                    unrealized_pnl=balance.unrealized_pnl,
                    peak_equity=anchors.peak_equity,
                    day_start_equity=anchors.day_start_equity,
                    ledger_cursor_id=cursor,
                    confirmed_audit_id=audit_id,
                )
            )
            if release:
                await session.execute(
                    update(SystemState)
                    .where(SystemState.account_id == account_id, SystemState.version == state.version)
                    .values(
                        risk_status=AccountRiskStatus.NORMAL.value,
                        halt_release_audit_id=audit_id,
                        risk_status_changed_at_ms=ts,
                        version=state.version + 1,
                        updated_at_ms=ts,
                    )
                )
            await session.execute(
                insert(RiskEvent).values(
                    account_id=account_id,
                    kind="STATUS_CHANGE",
                    reason_code=RISK_HALT_RELEASED if release else RISK_ANCHORS_RESET,
                    details={
                        "audit_id": audit_id,
                        "risk_status": AccountRiskStatus.NORMAL.value if release else state.risk_status,
                        "equity": str(balance.equity),
                    },
                    ts_ms=ts,
                )
            )
    except IntegrityError as exc:
        # Тригери підтвердження (0010/0011) згадують audit_log; решта — інше обмеження (час знімка, пік ≥ equity).
        problem = "confirmation_rejected" if "audit" in str(exc.orig) else "integrity_error"
        _LOG.warning(
            "risk_manual_action_rejected",
            account_id=str(account_id),
            audit_id=audit_id,
            release=release,
            problem=problem,
        )
        raise RiskReleaseRefused(problem) from exc
    _LOG.warning(
        "risk_halt_released" if release else "risk_anchors_reset",
        account_id=str(account_id),
        audit_id=audit_id,
        equity=str(balance.equity),
        ts_ms=ts,
    )
    return anchors
