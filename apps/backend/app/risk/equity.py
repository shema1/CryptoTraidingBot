"""Знімки капіталу акаунта `equity_snapshots` (ТЗ §15; T3.4).

ТЗ §15: «Запис раз на хвилину та після кожного fill; equity береться з біржі, а не рахується локально» і «Поповнення
та виведення з `ledger` коригують `peak_equity` і `day_start_equity`, інакше внесок хибно зменшить просадку, а
виведення хибно її збільшить». Денний збиток і просадка рахуються з `total_equity` (ТЗ §8.3); ліміти — `limits.py`.

**Журнал узгоджений з балансом — інакше знімка немає** (рев'ю T3.4). Курсор знімка (`ledger_cursor_id`) — останній
рядок `ledger` будь-якого виду, врахований у знімку. Наступний знімок пишеться, лише коли приріст гаманця біржі
(`wallet_balance`) з попереднього знімка дорівнює сумі нових рядків журналу (id > курсора): кожен рух гаманця — запис
журналу, тож рівність означає, що журнал повний, **незалежно від `ts_ms` і порядку**, в якому біржа віддала записи
(запис не по порядку, кілька записів в одну мс, funding з меншим `transactionTime` після виконання). Перший знімок
(приросту ще немає) — гаманець має дорівнювати `cash_balance` останнього запису журналу (порожній журнал — без
перевірки). Без цього депозит, який баланс уже показує, а журнал ще ні, спершу був би «прибутком» (пік із депозитом),
а потім масштабував би пік ще раз — хибна просадка й `HALTED`. Неузгоджено — `JOURNAL_BEHIND`, знімок не пишеться,
повтор за `JOURNAL_RETRY_MS`; довше `EQUITY_STALL_ESCALATION_MS` без знімка — CRITICAL. Застарілий знімок блокує лише
нові входи (T4.1), захист і закриття — ні.

Якорі наступного знімка (`next_anchors`, чиста функція):
- перший знімок акаунта: пік і початок дня = equity; його курсор — останній потік акаунта (попередні вже в equity);
- депозити/виведення з `ledger` з id більшим за курсор попереднього знімка (`ledger_cursor_id`) — одним чистим потоком
  через `adjust_equity_anchors` (відсотки просадки й денного результату від потоку не змінюються). Порядок торгового
  PnL і потоку між знімками невідомий, тож рахуються обидва варіанти — «PnL до потоку» (`equity_after = equity`) і
  «потік до PnL» (`equity_after = попередній equity + потік`) — і береться **вищий** пік і **вищий** початок дня:
  жоден порядок не занижує ні просадку, ні денний збиток. Капітал до потоку 0 — якір скидається на equity
  (поповнення порожнього рахунку); варіант з від'ємним капіталом відкидається; обидва від'ємні — `ValueError`;
- пік — не нижчий за equity (`next_peak_equity`); початок дня 0 — equity;
- нова доба UTC — початок дня = більше з equity першого знімка доби і попереднього знімка, зсунутого на потоки:
  капітал на 00:00 між ними невідомий, а вищий початок дня не занижує денний збиток (збиток за час простою теж
  рахується денним — fail-closed для входів).

Курсор, а не час потоку: потік застосовується рівно один раз, навіть якщо запис з'явився пізніше за свій `ts_ms`.
Запис у `ledger` і знімок — під одним advisory-блокуванням акаунта (`ledger.account_lock`): знімок не прочитає
більший id, поки менший ще не закомічений. `ON CONFLICT (account_id, ts_ms) DO NOTHING`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING, Final

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Balance
from app.risk.ledger import CASHFLOW_KINDS, account_lock, sync_ledger
from app.risk.limits import EquityAnchors, adjust_equity_anchors, next_peak_equity
from app.risk.models import EquitySnapshot, LedgerEntry
from app.risk.numbers import fixed_context, require_decimal

if TYPE_CHECKING:  # монітор імпортує цей модуль; під час виконання циклу немає
    from app.risk.monitor import RiskEvaluation, RiskMonitor

_LOG = get_logger("app.risk.equity")

DAY_MS: Final = 86_400_000
# ТЗ §15: знімок раз на хвилину (і після кожного fill).
EQUITY_SNAPSHOT_INTERVAL_MS: Final = 60_000
# Без нового знімка довше за стільки (журнал не наздоганяє баланс, збої) — CRITICAL.
EQUITY_STALL_ESCALATION_MS: Final = 5 * EQUITY_SNAPSHOT_INTERVAL_MS
# Повтор знімка, коли журнал ще не наздогнав баланс (зазвичай — секунди після fill).
JOURNAL_RETRY_MS: Final = 5_000
# Скільки швидких повторів поспіль; далі — повний інтервал (тривала розбіжність — не затримка журналу).
JOURNAL_FAST_RETRIES: Final = 6
SETTLE_COIN: Final = "USDT"


@dataclass(frozen=True, slots=True)
class PreviousSnapshot:
    """Попередній знімок акаунта — база якорів наступного."""

    ts_ms: int
    equity: Decimal
    peak_equity: Decimal
    day_start_equity: Decimal


def utc_day_start_ms(ts_ms: int) -> int:
    """00:00 UTC доби, якій належить `ts_ms`."""
    if type(ts_ms) is not int or ts_ms < 0:
        raise ValueError("ts_ms має бути невід'ємний int мс")
    return ts_ms - ts_ms % DAY_MS


def _scaled(previous: PreviousSnapshot, *, equity_after: Decimal, flow: Decimal) -> EquityAnchors | None:
    """Якорі, зсунуті потоком `flow` при капіталі після потоку `equity_after`; `None` — варіант неможливий."""
    if equity_after < 0 or equity_after - flow < 0:
        return None
    if equity_after == 0 or equity_after - flow == 0:  # рахунок порожній до чи після потоку: якір з нуля
        return EquityAnchors(peak_equity=equity_after, day_start_equity=equity_after, equity=equity_after)
    return adjust_equity_anchors(
        equity_after=equity_after,
        cashflow=flow,
        peak_equity=previous.peak_equity,
        day_start_equity=previous.day_start_equity,
    )


@fixed_context
def next_anchors(
    *, previous: PreviousSnapshot | None, equity: Decimal, ts_ms: int, cashflows: Sequence[Decimal]
) -> EquityAnchors:
    """Пік і початок дня для знімка з `equity` (total equity з біржі) на `ts_ms` (див. docstring модуля).

    `cashflows` — депозити (> 0) і виведення (< 0) з `ledger`, ще не враховані в `previous`. Зіпсований вхід
    (від'ємний капітал, час не після попереднього, потік неможливий за обох порядків) — `ValueError`.
    """
    require_decimal("equity", equity, non_negative=True)
    day_start = utc_day_start_ms(ts_ms)
    flow = Decimal(0)
    for cashflow in cashflows:
        flow += require_decimal("cashflow", cashflow)
    if previous is None:
        return EquityAnchors(peak_equity=equity, day_start_equity=equity, equity=equity)
    if ts_ms <= previous.ts_ms:
        raise ValueError("знімок має бути пізнішим за попередній")
    if flow == 0:
        peak = next_peak_equity(previous.peak_equity, equity)
        day_start_equity = previous.day_start_equity
    else:
        # «PnL до потоку» і «потік до PnL»: беремо гірший для лімітів (вищий пік, вищий початок дня).
        variants = [
            variant
            for variant in (
                _scaled(previous, equity_after=equity, flow=flow),
                _scaled(previous, equity_after=previous.equity + flow, flow=flow),
            )
            if variant is not None
        ]
        if not variants:
            raise ValueError("потік неможливий за жодного порядку: журнал і баланс розійшлися")
        peak = max(variant.peak_equity for variant in variants)
        day_start_equity = max(variant.day_start_equity for variant in variants)
    if utc_day_start_ms(previous.ts_ms) != day_start:
        day_start_equity = max(equity, previous.equity + flow)
    elif day_start_equity == 0:
        day_start_equity = equity
    return EquityAnchors(peak_equity=max(peak, equity), day_start_equity=day_start_equity, equity=equity)


class SnapshotOutcome(StrEnum):
    RECORDED = "RECORDED"
    STALE = "STALE"  # не пізніший за останній знімок — не пишеться
    JOURNAL_BEHIND = "JOURNAL_BEHIND"  # гаманець біржі ≠ гаманцю за журналом — не пишеться


@dataclass(frozen=True, slots=True)
class SnapshotResult:
    outcome: SnapshotOutcome
    ts_ms: int
    anchors: EquityAnchors | None
    ledger_cursor_id: int | None


async def record_equity_snapshot(
    session: AsyncSession, *, account_id: uuid.UUID, balance: Balance, ts_ms: int
) -> SnapshotResult:
    """Записати знімок капіталу з балансу біржі `balance`, отриманого на `ts_ms` (транзакція й коміт — викликача).

    Advisory-блокування обліку акаунта до кінця транзакції (`ledger.account_lock`). Курсор знімка
    (`ledger_cursor_id`) — останній рядок `ledger` будь-якого виду, врахований у знімку. Узгодженість: гаманець біржі =
    гаманець попереднього знімка + сума рядків з id більшим за його курсор (перший знімок — гаманець після останнього
    запису журналу); інакше `JOURNAL_BEHIND` без запису. Потоки — рядки `DEPOSIT`/`WITHDRAWAL` серед нових.
    """
    if type(balance) is not Balance or balance.coin != SETTLE_COIN:
        raise ValueError(f"баланс має бути Balance у {SETTLE_COIN}")
    await account_lock(session, account_id)
    latest = (
        await session.execute(
            select(
                EquitySnapshot.ts_ms,
                EquitySnapshot.equity,
                EquitySnapshot.wallet_balance,
                EquitySnapshot.peak_equity,
                EquitySnapshot.day_start_equity,
                EquitySnapshot.ledger_cursor_id,
            )
            .where(EquitySnapshot.account_id == account_id)
            .order_by(EquitySnapshot.ts_ms.desc())
            .limit(1)
        )
    ).one_or_none()
    if latest is not None and ts_ms <= latest.ts_ms:
        _LOG.warning("equity_snapshot_stale", account_id=str(account_id), ts_ms=ts_ms, latest_ts_ms=latest.ts_ms)
        return SnapshotResult(outcome=SnapshotOutcome.STALE, ts_ms=ts_ms, anchors=None, ledger_cursor_id=None)
    previous: PreviousSnapshot | None = None
    cashflows: list[Decimal] = []
    if latest is None:
        # Перший знімок: приросту ще немає — гаманець має збігатися з гаманцем після останнього запису журналу
        # (порожній журнал — нічого звіряти). Курсор — останній рядок журналу: усе до нього вже в equity.
        wallets = await journal_wallets(session, account_id)
        consistent = wallets is None or balance.wallet_balance in wallets
        expected: Decimal | None = None
        cursor = (
            await session.execute(select(func.max(LedgerEntry.id)).where(LedgerEntry.account_id == account_id))
        ).scalar_one_or_none()
    else:
        # Приріст гаманця з попереднього знімка = сума нових рядків журналу (id > курсора), незалежно від їхнього
        # `ts_ms` і порядку надходження: пропущений запис (депозит, який журнал ще не віддав, запис не по порядку)
        # дає розбіжність, і знімка немає (рев'ю T3.4).
        rows = (
            await session.execute(
                select(LedgerEntry.id, LedgerEntry.kind, LedgerEntry.amount)
                .where(
                    LedgerEntry.account_id == account_id,
                    LedgerEntry.id > (latest.ledger_cursor_id if latest.ledger_cursor_id is not None else 0),
                )
                .order_by(LedgerEntry.id)
            )
        ).all()
        expected = latest.wallet_balance + sum((row.amount for row in rows), Decimal(0))
        consistent = balance.wallet_balance == expected
        cashflows = [row.amount for row in rows if row.kind in CASHFLOW_KINDS]
        cursor = rows[-1].id if rows else latest.ledger_cursor_id
        previous = PreviousSnapshot(
            ts_ms=latest.ts_ms,
            equity=latest.equity,
            peak_equity=latest.peak_equity,
            day_start_equity=latest.day_start_equity,
        )
    if not consistent:
        stalled = latest is not None and ts_ms - latest.ts_ms > EQUITY_STALL_ESCALATION_MS
        log = _LOG.critical if stalled else _LOG.warning
        log(
            "equity_journal_behind",
            account_id=str(account_id),
            wallet_balance=str(balance.wallet_balance),
            expected_wallet=None if expected is None else str(expected),
            last_snapshot_ts_ms=None if latest is None else latest.ts_ms,
            stalled=stalled,
        )
        return SnapshotResult(outcome=SnapshotOutcome.JOURNAL_BEHIND, ts_ms=ts_ms, anchors=None, ledger_cursor_id=None)
    anchors = next_anchors(previous=previous, equity=balance.equity, ts_ms=ts_ms, cashflows=cashflows)
    inserted = (
        await session.execute(
            pg_insert(EquitySnapshot)
            .values(
                account_id=account_id,
                ts_ms=ts_ms,
                equity=balance.equity,
                wallet_balance=balance.wallet_balance,
                unrealized_pnl=balance.unrealized_pnl,
                peak_equity=anchors.peak_equity,
                day_start_equity=anchors.day_start_equity,
                ledger_cursor_id=cursor,
            )
            .on_conflict_do_nothing(index_elements=["account_id", "ts_ms"])
            .returning(EquitySnapshot.id)
        )
    ).scalar_one_or_none()
    if inserted is None:  # pragma: no cover — під блокуванням і перевіркою часу недосяжно; ON CONFLICT — другий рубіж
        return SnapshotResult(outcome=SnapshotOutcome.STALE, ts_ms=ts_ms, anchors=None, ledger_cursor_id=None)
    _LOG.info(
        "equity_snapshot",
        account_id=str(account_id),
        ts_ms=ts_ms,
        equity=str(balance.equity),
        peak_equity=str(anchors.peak_equity),
        day_start_equity=str(anchors.day_start_equity),
        cashflows=len(cashflows),
    )
    return SnapshotResult(outcome=SnapshotOutcome.RECORDED, ts_ms=ts_ms, anchors=anchors, ledger_cursor_id=cursor)


async def journal_wallets(session: AsyncSession, account_id: uuid.UUID) -> frozenset[Decimal] | None:
    """Гаманець після останнього запису журналу акаунта; `None` — журнал порожній.

    Кілька записів з тим самим найбільшим `ts_ms` (виконання частинами в одну мс) — множина їхніх `cash_balance`:
    порядок усередині мілісекунди журнал не дає, а збіг з будь-яким із них означає, що баланс не новіший за журнал.
    """
    latest_ts = (
        await session.execute(
            select(func.max(LedgerEntry.ts_ms)).where(
                LedgerEntry.account_id == account_id, LedgerEntry.cash_balance.is_not(None)
            )
        )
    ).scalar_one_or_none()
    if latest_ts is None:
        return None
    rows = (
        await session.execute(
            select(LedgerEntry.cash_balance).where(
                LedgerEntry.account_id == account_id,
                LedgerEntry.ts_ms == latest_ts,
                LedgerEntry.cash_balance.is_not(None),
            )
        )
    ).scalars()
    return frozenset(value for value in rows if value is not None)


Waiter = Callable[[asyncio.Event, float], Awaitable[None]]


async def _wait_for_event(event: asyncio.Event, timeout_s: float) -> None:
    try:
        await asyncio.wait_for(event.wait(), timeout=timeout_s)
    except TimeoutError:
        return


class EquityRecorder:
    """Знімки капіталу одного акаунта: раз на `interval_ms` і позачергово після fill (`request()`, ТЗ §15).

    Кожен знімок: синхронізація журналу (`sync_ledger`) → `fetch_balance` (пріоритет `RECONCILE`) → запис. Збій
    будь-якого кроку — CRITICAL `equity_snapshot_failed` і пропуск знімка (якорі без потоку з журналу були б хибні):
    з монітором лімітів (`monitor`, T4.2) записаний знімок оцінюється в тій самій транзакції, а після коміту монітор
    ставить паузи ботів і будить Emergency Stop; при `JOURNAL_BEHIND` — лише сповіщення про живу просадку.
    застарілий знімок блокує нові входи (`RiskGate`, T4.1), захист і закриття не зачіпає. Журнал ще не наздогнав
    баланс (`JOURNAL_BEHIND`) — повтор через `JOURNAL_RETRY_MS`, а не через повний інтервал: запис `TRADE` з'являється
    в журналі за секунди після fill, і знімок «після fill» не чекає хвилину; після `JOURNAL_FAST_RETRIES` поспіль —
    знову повний інтервал (тривала розбіжність — не затримка журналу). Без записаного знімка довше
    `EQUITY_STALL_ESCALATION_MS` від старту чи останнього знімка — CRITICAL `equity_snapshots_stalled`, не частіше ніж
    раз на цей самий проміжок (і тоді, коли знімка ще не було взагалі). Цикл триває.
    """

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        interval_ms: int = EQUITY_SNAPSHOT_INTERVAL_MS,
        wait: Waiter = _wait_for_event,
        monitor: RiskMonitor | None = None,
    ) -> None:
        if type(interval_ms) is not int or interval_ms <= 0:
            raise ValueError("interval_ms має бути додатний int")
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._interval_ms = interval_ms
        self._wait = wait
        self._monitor = monitor
        self._wake = asyncio.Event()
        self._last_recorded_ms = now_ms()  # відлік зависання — від старту, поки знімка ще не було
        self._last_stall_alert_ms: int | None = None
        self._behind_in_row = 0

    def request(self) -> None:
        """Позачерговий знімок (після fill). Кілька запитів до наступного знімка — один знімок."""
        self._wake.set()

    async def snapshot_once(self) -> SnapshotResult:
        """Один знімок; виняток — викликачу (`run` його логує й продовжує). Невдача (виняток чи не `RECORDED`) довше
        `EQUITY_STALL_ESCALATION_MS` від останнього знімка — CRITICAL `equity_snapshots_stalled`."""
        try:
            await sync_ledger(self._sessions, self._adapter, account_id=self._account_id)
            balance = await self._adapter.fetch_balance(priority=RequestPriority.RECONCILE)
            ts_ms = now_ms()
            evaluation: RiskEvaluation | None = None
            async with self._sessions() as session, session.begin():
                result = await record_equity_snapshot(
                    session, account_id=self._account_id, balance=balance, ts_ms=ts_ms
                )
                if result.outcome is SnapshotOutcome.RECORDED and self._monitor is not None:
                    # Статус Risk Engine — у тій самій транзакції, що знімок (T4.2): записаний знімок завжди оцінений.
                    evaluation = await self._monitor.evaluate(session, result)
        except Exception:
            self._check_stall(outcome="FAILED")
            raise
        # Знімок уже закомічено: лічильники — до дій монітора, щоб збій тих дій не видавався за зависання знімків.
        if result.outcome is SnapshotOutcome.RECORDED:
            self._last_recorded_ms = result.ts_ms
            self._last_stall_alert_ms = None
            self._behind_in_row = 0
        else:
            self._behind_in_row += result.outcome is SnapshotOutcome.JOURNAL_BEHIND
            self._check_stall(outcome=result.outcome.value)
        if self._monitor is not None:
            try:
                if evaluation is not None:
                    await self._monitor.apply(evaluation)
                elif result.outcome is SnapshotOutcome.JOURNAL_BEHIND:
                    await self._monitor.check_unconfirmed(equity=balance.equity)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — статус уже закомічено; паузи повторить наступний знімок
                _LOG.critical(
                    "risk_monitor_apply_failed", account_id=str(self._account_id), error_type=type(exc).__name__
                )
        return result

    def _check_stall(self, *, outcome: str) -> None:
        """CRITICAL `equity_snapshots_stalled` — не частіше, ніж раз на `EQUITY_STALL_ESCALATION_MS` (без спаму
        сповіщень при тривалому зависанні)."""
        now = now_ms()
        since_ms = now - self._last_recorded_ms
        if since_ms <= EQUITY_STALL_ESCALATION_MS:
            return
        if self._last_stall_alert_ms is not None and now - self._last_stall_alert_ms < EQUITY_STALL_ESCALATION_MS:
            return
        self._last_stall_alert_ms = now
        _LOG.critical("equity_snapshots_stalled", account_id=str(self._account_id), outcome=outcome, since_ms=since_ms)

    async def run(self) -> None:
        """Цикл до скасування задачі."""
        while True:
            self._wake.clear()
            timeout_ms = self._interval_ms
            try:
                result = await self.snapshot_once()
                if result.outcome is SnapshotOutcome.JOURNAL_BEHIND and self._behind_in_row <= JOURNAL_FAST_RETRIES:
                    timeout_ms = min(JOURNAL_RETRY_MS, self._interval_ms)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — знімок пропущено (CRITICAL), цикл не зупиняється
                _LOG.critical("equity_snapshot_failed", account_id=str(self._account_id), error_type=type(exc).__name__)
            await self._wait(self._wake, timeout_ms / 1000)
