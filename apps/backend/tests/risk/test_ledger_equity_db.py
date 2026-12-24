"""`ledger` і `equity_snapshots` на тестовій БД (ТЗ §15; T3.4): мапінг журналу, дедуплікація, курсор потоків,
журнал, що відстає від балансу (депозит, виведення, через північ — рев'ю T3.4), `EquityRecorder` з фейковою біржею.

Журнали в тестах узгоджені: `cash_balance` кожного запису — гаманець після нього (`Journal`), баланс знімка —
гаманець біржі на той момент.
"""

from __future__ import annotations

import asyncio
import itertools
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, insert, select
from sqlalchemy.engine import URL
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.errors import MalformedResponse
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import AccountTransaction, Balance, Side, TransactionKind
from app.risk.equity import (
    DAY_MS,
    EQUITY_STALL_ESCALATION_MS,
    JOURNAL_FAST_RETRIES,
    JOURNAL_RETRY_MS,
    EquityRecorder,
    SnapshotOutcome,
    record_equity_snapshot,
)
from app.risk.ledger import (
    LEDGER_OVERLAP_MS,
    LedgerMismatch,
    ledger_rows,
    ledger_start_ms,
    record_transactions,
    sync_ledger,
)
from app.risk.limits import check_daily_loss, check_drawdown
from app.risk.models import EquitySnapshot, LedgerEntry
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.db.dbutil import make_engine
from tests.db.factories import make_account
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL, make_fake, market

__all__ = ["migrated_db", "owner_db", "test_db_lock", "test_db_url"]

D = Decimal
MIN = 60_000


def tx(kind: TransactionKind, *, ts: int = FAKE_NOW_MS, **values: Any) -> AccountTransaction:
    fields: dict[str, Any] = {
        "transaction_id": f"t-{uuid.uuid4().hex}",
        "kind": kind,
        "exchange_type": {
            TransactionKind.TRADE: "TRADE",
            TransactionKind.FUNDING: "SETTLEMENT",
            TransactionKind.TRANSFER: "TRANSFER_IN",
            TransactionKind.FEE_REFUND: "FEE_REFUND",
        }[kind],
        "symbol": SYMBOL if kind in (TransactionKind.TRADE, TransactionKind.FUNDING) else None,
        "currency": "USDT",
        "cash_flow": D(0),
        "funding": D(0),
        "fee": D(0),
        "change": D(0),
        "cash_balance": D(0),
        "exec_id": "e-1" if kind is TransactionKind.TRADE else None,
        "ts_ms": ts,
    }
    fields.update(values)
    return AccountTransaction(**fields)


@dataclass
class Journal:
    """Журнал біржі з послідовним гаманцем: кожен запис несе `cash_balance` після себе."""

    wallet: Decimal
    entries: list[AccountTransaction] = field(default_factory=list)

    def transfer(self, amount: str, ts: int) -> AccountTransaction:
        self.wallet += D(amount)
        entry = tx(
            TransactionKind.TRANSFER,
            ts=ts,
            exchange_type="TRANSFER_IN" if D(amount) > 0 else "TRANSFER_OUT",
            cash_flow=D(amount),
            change=D(amount),
            cash_balance=self.wallet,
        )
        self.entries.append(entry)
        return entry

    def trade(self, pnl: str, fee: str, ts: int) -> AccountTransaction:
        change = D(pnl) - D(fee)
        self.wallet += change
        entry = tx(
            TransactionKind.TRADE,
            ts=ts,
            cash_flow=D(pnl),
            fee=D(fee),
            change=change,
            cash_balance=self.wallet,
            exec_id=f"e-{uuid.uuid4().hex}",
        )
        self.entries.append(entry)
        return entry


# ================================================================ мапінг (без БД)


def test_ledger_rows_mapping() -> None:
    trade = tx(TransactionKind.TRADE, fee=D("0.33"), cash_flow=D("12.5"), change=D("12.17"), cash_balance=D(100))
    assert [(r.kind, r.amount, r.symbol, r.cash_balance) for r in ledger_rows(trade)] == [
        ("FEE", D("-0.33"), SYMBOL, D(100)),
        ("REALIZED_PNL", D("12.5"), SYMBOL, D(100)),
    ]
    assert ledger_rows(trade)[0].details == {"exchange_type": "TRADE", "exec_id": "e-1"}
    rebate = tx(TransactionKind.TRADE, fee=D("-0.01"), change=D("0.01"))
    assert [(r.kind, r.amount) for r in ledger_rows(rebate)] == [("FEE", D("0.01"))]  # PnL 0 — рядка немає
    funding = tx(TransactionKind.FUNDING, funding=D("-0.12"), change=D("-0.12"))
    assert [(r.kind, r.amount) for r in ledger_rows(funding)] == [("FUNDING", D("-0.12"))]
    deposit = tx(TransactionKind.TRANSFER, cash_flow=D(100), change=D(100))
    withdrawal = tx(TransactionKind.TRANSFER, exchange_type="TRANSFER_OUT", cash_flow=D(-40), change=D(-40))
    assert [(r.kind, r.amount, r.symbol) for r in ledger_rows(deposit)] == [("DEPOSIT", D(100), None)]
    assert [(r.kind, r.amount) for r in ledger_rows(withdrawal)] == [("WITHDRAWAL", D(-40))]
    refund = tx(TransactionKind.FEE_REFUND, change=D("0.5"))
    assert [(r.kind, r.amount) for r in ledger_rows(refund)] == [("FEE", D("0.5"))]
    assert ledger_rows(tx(TransactionKind.TRANSFER, exchange_type="BONUS")) == []
    assert {r.event_id for r in ledger_rows(trade)} == {trade.transaction_id}
    with pytest.raises(ValueError, match="AccountTransaction"):
        ledger_rows(object())  # type: ignore[arg-type]


def test_every_component_of_a_trade_is_kept_and_must_add_up_to_the_change() -> None:
    """Рев'ю T3.4: ненульовий funding у записі виконання не зникає мовчки; сума компонентів ≠ `change` — запис
    біржі неузгоджений, облік зупиняється (`LedgerMismatch`), а не вгадує."""
    mixed = tx(TransactionKind.TRADE, fee=D("0.1"), cash_flow=D("2"), funding=D("-0.3"), change=D("1.6"))
    assert [(r.kind, r.amount) for r in ledger_rows(mixed)] == [
        ("FEE", D("-0.1")),
        ("REALIZED_PNL", D("2")),
        ("FUNDING", D("-0.3")),
    ]
    with pytest.raises(LedgerMismatch, match="change"):
        ledger_rows(tx(TransactionKind.TRADE, fee=D("0.1"), cash_flow=D("2"), change=D("2")))
    with pytest.raises(LedgerMismatch, match="change"):
        ledger_rows(tx(TransactionKind.FUNDING, funding=D("-0.3"), change=D("0.3")))


# ================================================================ БД


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@dataclass
class World:
    sessions: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    account: uuid.UUID


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> World:
    async with engine.begin() as conn:
        account = await make_account(conn)
    return World(sessions=async_sessionmaker(engine, expire_on_commit=False), engine=engine, account=account)


def balance(equity: Decimal | str, wallet: Decimal | str | None = None) -> Balance:
    wallet_value = D(wallet) if wallet is not None else D(equity)
    return Balance(
        coin="USDT",
        wallet_balance=wallet_value,
        equity=D(equity),
        available_balance=D(equity),
        unrealized_pnl=D(equity) - wallet_value,
    )


async def _record(world: World, txs: list[AccountTransaction]) -> tuple[int, int]:
    async with world.sessions() as session, session.begin():
        return await record_transactions(session, account_id=world.account, transactions=txs)


async def _snapshot(world: World, equity: Decimal | str, ts: int, wallet: Decimal | str | None = None) -> Any:
    async with world.sessions() as session, session.begin():
        return await record_equity_snapshot(
            session, account_id=world.account, balance=balance(equity, wallet), ts_ms=ts
        )


async def _snapshots(world: World) -> list[Any]:
    async with world.engine.connect() as conn:
        return list(
            (
                await conn.execute(
                    select(
                        EquitySnapshot.ts_ms,
                        EquitySnapshot.equity,
                        EquitySnapshot.peak_equity,
                        EquitySnapshot.day_start_equity,
                        EquitySnapshot.ledger_cursor_id,
                    )
                    .where(EquitySnapshot.account_id == world.account)
                    .order_by(EquitySnapshot.ts_ms)
                )
            ).all()
        )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ledger_dedups_by_event_and_refuses_a_changed_amount(world: World) -> None:
    trade = tx(TransactionKind.TRADE, fee=D("0.33"), cash_flow=D("1"), change=D("0.67"))
    assert await _record(world, [trade]) == (2, 0)
    assert await _record(world, [trade, trade]) == (0, 4)
    changed = trade.model_copy(update={"fee": D("0.34"), "change": D("0.66")})
    with capture_logs() as logs, pytest.raises(LedgerMismatch):
        await _record(world, [changed])
    assert any(log["event"] == "ledger_mismatch" and log["log_level"] == "critical" for log in logs)
    async with world.engine.connect() as conn:
        count = (
            await conn.execute(
                select(func.count()).select_from(LedgerEntry).where(LedgerEntry.account_id == world.account)
            )
        ).scalar_one()
    assert count == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_sync_ledger_from_the_fake_exchange_and_overlap(world: World, fake_clock: FakeClock) -> None:
    fake = make_fake()
    await fake.place_order(market(Side.BUY, "0.010"), priority=RequestPriority.RECONCILE)
    fake_clock.advance(1_000)
    fake.transfer(D("250"))
    fake.settle_funding(SYMBOL, D("-0.5"))
    first = await sync_ledger(world.sessions, fake, account_id=world.account)
    assert first.start_ms == FAKE_NOW_MS + 1_000 - LEDGER_OVERLAP_MS  # порожній журнал: «зараз» − перекриття
    assert (first.inserted, first.duplicates) == (3, 0)  # FEE (PnL входу 0), DEPOSIT, FUNDING
    again = await sync_ledger(world.sessions, fake, account_id=world.account)
    assert (again.inserted, again.duplicates, again.start_ms) == (0, 3, FAKE_NOW_MS + 1_000 - LEDGER_OVERLAP_MS)
    assert [call.priority for call in fake.calls_to("fetch_transactions")] == [RequestPriority.RECONCILE] * 2
    async with world.engine.connect() as conn:
        rows = (
            await conn.execute(
                select(LedgerEntry.kind, LedgerEntry.amount, LedgerEntry.cash_balance)
                .where(LedgerEntry.account_id == world.account)
                .order_by(LedgerEntry.id)
            )
        ).all()
    fee = D("60000") * D("0.010") * D("0.00055")
    assert [tuple(row) for row in rows] == [
        ("FEE", -fee, D(10000) - fee),
        ("DEPOSIT", D(250), D(10250) - fee),
        ("FUNDING", D("-0.5"), D("10249.5") - fee),
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_sync_ledger_failure_writes_nothing(world: World) -> None:
    fake = make_fake()
    fake.transfer(D("10"))
    fake.fail_next("fetch_transactions", Fault.malformed())
    with pytest.raises(MalformedResponse):
        await sync_ledger(world.sessions, fake, account_id=world.account)
    async with world.sessions() as session:
        assert await ledger_start_ms(session, account_id=world.account) == FAKE_NOW_MS - LEDGER_OVERLAP_MS


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ledger_start_follows_the_last_snapshot_then_the_journal(world: World) -> None:
    await _snapshot(world, "1000", FAKE_NOW_MS - 5 * DAY_MS)
    async with world.sessions() as session:
        assert await ledger_start_ms(session, account_id=world.account) == FAKE_NOW_MS - 5 * DAY_MS - LEDGER_OVERLAP_MS
    journal = Journal(wallet=D(1000))
    await _record(world, [journal.trade("1", "0", ts=FAKE_NOW_MS - DAY_MS)])
    async with world.sessions() as session:
        assert await ledger_start_ms(session, account_id=world.account) == FAKE_NOW_MS - DAY_MS - LEDGER_OVERLAP_MS


# ================================================================ знімки: курсор і узгодженість журналу з балансом


@pytest.mark.integration
@pytest.mark.asyncio
async def test_each_flow_is_applied_exactly_once(world: World) -> None:
    """Перший знімок не застосовує потоків, що вже в його equity; депозит після нього — один раз, і не вдруге."""
    journal = Journal(wallet=D(0))
    await _record(world, [journal.transfer("1000", ts=FAKE_NOW_MS - DAY_MS)])
    first = await _snapshot(world, "1000", FAKE_NOW_MS)
    assert (first.outcome, first.anchors.peak_equity, first.anchors.day_start_equity) == (
        SnapshotOutcome.RECORDED,
        D(1000),
        D(1000),
    )
    await _record(world, [journal.trade("-100", "0", ts=FAKE_NOW_MS + 30_000)])
    second = await _snapshot(world, "900", FAKE_NOW_MS + MIN)  # торговий збиток: просадка 10%
    await _record(world, [journal.transfer("100", ts=FAKE_NOW_MS + 90_000)])
    third = await _snapshot(world, "1000", FAKE_NOW_MS + 2 * MIN)
    fourth = await _snapshot(world, "1000", FAKE_NOW_MS + 3 * MIN)
    assert second.anchors.peak_equity == D(1000)
    assert not check_drawdown(equity=D(1000), peak_equity=third.anchors.peak_equity, limit_pct=D("0.0999")).ok
    assert check_drawdown(equity=D(1000), peak_equity=third.anchors.peak_equity, limit_pct=D("0.1001")).ok
    assert fourth.anchors.peak_equity == third.anchors.peak_equity
    cursors = [row.ledger_cursor_id for row in await _snapshots(world)]
    assert cursors[0] is not None
    # курсор — останній рядок журналу будь-якого виду: депозит → збиток → депозит → без нових рядків
    assert cursors[0] < cursors[1] < cursors[2] == cursors[3]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_late_deposit_is_not_applied_twice(world: World, fake_clock: FakeClock) -> None:
    """Рев'ю T3.4 (блокер): депозит 1000 уже в балансі, а журнал його ще не віддав. Раніше знімок записувався (депозит
    як прибуток, пік 2000), а коли запис з'являвся — пік масштабувався вдруге до 4000: хибна просадка 50% → `HALTED`.
    Тепер поки журнал відстає — `JOURNAL_BEHIND` без запису; коли наздогнав — депозит застосовано рівно раз."""
    fake = make_fake(wallet_balance="1000")
    recorder = EquityRecorder(world.sessions, fake, account_id=world.account)
    fake.transfer(D("0.01"))  # перший запис журналу, щоб він не був порожнім
    assert (await recorder.snapshot_once()).outcome is SnapshotOutcome.RECORDED
    fake.hold_journal()
    fake.transfer(D("1000"))
    fake_clock.advance(MIN)
    with capture_logs() as logs:
        behind = await recorder.snapshot_once()
    assert behind.outcome is SnapshotOutcome.JOURNAL_BEHIND
    assert [log["log_level"] for log in logs if log["event"] == "equity_journal_behind"] == ["warning"]
    fake_clock.advance(MIN)
    fake.release_journal()
    caught_up = await recorder.snapshot_once()
    fake_clock.advance(MIN)
    later = await recorder.snapshot_once()
    assert caught_up.outcome is SnapshotOutcome.RECORDED
    assert caught_up.anchors is not None
    assert later.anchors is not None
    assert (caught_up.anchors.peak_equity, caught_up.anchors.day_start_equity) == (D("2000.01"), D("2000.01"))
    assert later.anchors.peak_equity == D("2000.01")
    assert check_drawdown(equity=D("2000.01"), peak_equity=later.anchors.peak_equity, limit_pct=D("0.10")).ok
    assert len(await _snapshots(world)) == 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_late_withdrawal_never_shows_up_as_a_loss(world: World, fake_clock: FakeClock) -> None:
    """Виведення 500 з 1000, журнал відстає: без перевірки знімок показав би 50% просадки (HALTED → Emergency Stop)."""
    fake = make_fake(wallet_balance="1000")
    recorder = EquityRecorder(world.sessions, fake, account_id=world.account)
    fake.transfer(D("0.01"))
    await recorder.snapshot_once()
    fake.hold_journal()
    fake.transfer(D("-500"))
    fake_clock.advance(MIN)
    assert (await recorder.snapshot_once()).outcome is SnapshotOutcome.JOURNAL_BEHIND
    fake.release_journal()
    fake_clock.advance(MIN)
    result = await recorder.snapshot_once()
    assert result.anchors is not None
    assert (result.anchors.equity, result.anchors.peak_equity, result.anchors.day_start_equity) == (
        D("500.01"),
        D("500.01"),
        D("500.01"),
    )
    assert check_drawdown(equity=result.anchors.equity, peak_equity=result.anchors.peak_equity, limit_pct=D("0.1")).ok


@pytest.mark.integration
@pytest.mark.asyncio
async def test_late_deposit_across_midnight_does_not_fake_a_daily_loss(world: World) -> None:
    """Рев'ю T3.4: депозит біля 00:00, журнал запізнюється. Раніше початок дня ставав 3000 при equity 2000 (хибний
    `RISK_DAILY_LOSS` 33%); тепер знімок чекає на журнал, а початок доби — 2000."""
    midnight = FAKE_NOW_MS - FAKE_NOW_MS % DAY_MS + DAY_MS
    journal = Journal(wallet=D(1000))
    await _record(world, [journal.trade("0", "0.01", ts=midnight - 2 * MIN)])
    await _snapshot(world, journal.wallet, midnight - 30_000)
    deposit = journal.transfer("1000", ts=midnight - 10_000)
    assert (await _snapshot(world, journal.wallet, midnight + 30_000)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    await _record(world, [deposit])
    result = await _snapshot(world, journal.wallet, midnight + 90_000)
    assert result.anchors.day_start_equity == journal.wallet
    assert check_daily_loss(
        equity=journal.wallet, day_start_equity=result.anchors.day_start_equity, limit_pct=D("0.02")
    ).ok


@pytest.mark.integration
@pytest.mark.asyncio
async def test_empty_journal_requires_an_unchanged_wallet(world: World) -> None:
    """Журнал порожній: гаманець, що змінився з попереднього знімка, — рух без запису журналу, знімка немає.
    Зміна лише нереалізованого PnL (equity ≠ wallet) — нормальний знімок."""
    assert (await _snapshot(world, "1000", FAKE_NOW_MS)).outcome is SnapshotOutcome.RECORDED
    moved = await _snapshot(world, "1500", FAKE_NOW_MS + MIN, wallet="1500")
    assert moved.outcome is SnapshotOutcome.JOURNAL_BEHIND
    floating = await _snapshot(world, "950", FAKE_NOW_MS + 2 * MIN, wallet="1000")
    assert (floating.outcome, floating.anchors.peak_equity) == (SnapshotOutcome.RECORDED, D(1000))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_first_snapshot_also_waits_for_the_journal(world: World) -> None:
    journal = Journal(wallet=D(1000))
    await _record(world, [journal.trade("0", "1", ts=FAKE_NOW_MS - MIN)])
    assert (await _snapshot(world, "1500", FAKE_NOW_MS)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    assert (await _snapshot(world, journal.wallet, FAKE_NOW_MS + 1)).outcome is SnapshotOutcome.RECORDED


@pytest.mark.integration
@pytest.mark.asyncio
async def test_several_entries_in_the_same_millisecond(world: World) -> None:
    """Виконання частинами в одну мс: перший знімок звіряється з будь-яким з гаманців цієї мс (порядок усередині
    мілісекунди журнал не дає); далі — сума: повернення гаманця «назад» без запису журналу — `JOURNAL_BEHIND`."""
    journal = Journal(wallet=D(1000))
    ts = FAKE_NOW_MS - 1
    await _record(world, [journal.trade("0", "0.2", ts=ts), journal.trade("0", "0.3", ts=ts)])
    assert (await _snapshot(world, journal.wallet, FAKE_NOW_MS)).outcome is SnapshotOutcome.RECORDED
    assert (await _snapshot(world, "999.8", FAKE_NOW_MS + 1)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    assert (await _snapshot(world, journal.wallet, FAKE_NOW_MS + 2)).outcome is SnapshotOutcome.RECORDED


@pytest.mark.integration
@pytest.mark.asyncio
async def test_out_of_order_journal_does_not_apply_a_deposit_twice(world: World) -> None:
    """Рев'ю T3.4, сценарій (а): журнал віддав пізніший запис (виконання, ts+40 с, його `cashBalance` уже з
    депозитом) раніше за депозит (ts+30 с). Перевірка «гаманець = останній запис» пропускала знімок, і депозит ставав
    прибутком, а потім застосовувався вдруге (пік 4000 при equity 2000). Сума нових рядків ≠ приросту — знімка немає,
    поки не прийде депозит; тоді — рівно раз."""
    journal = Journal(wallet=D(1000))
    await _record(world, [journal.trade("0", "0.1", ts=FAKE_NOW_MS - MIN)])
    await _snapshot(world, journal.wallet, FAKE_NOW_MS)
    deposit = journal.transfer("1000", ts=FAKE_NOW_MS + 30_000)
    fill = journal.trade("0", "0.1", ts=FAKE_NOW_MS + 40_000)
    await _record(world, [fill])  # депозит ще не віддано
    assert (await _snapshot(world, journal.wallet, FAKE_NOW_MS + MIN)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    await _record(world, [deposit])
    result = await _snapshot(world, journal.wallet, FAKE_NOW_MS + 2 * MIN)
    later = await _snapshot(world, journal.wallet, FAKE_NOW_MS + 3 * MIN)
    assert result.outcome is SnapshotOutcome.RECORDED
    # Депозит застосовано раз: пік ≈ 2000 (комісія в тому самому інтервалі — у гіршому з двох порядків), а не 4000.
    assert journal.wallet <= result.anchors.peak_equity < journal.wallet * D("1.001")
    assert later.anchors.peak_equity == result.anchors.peak_equity  # і не вдруге
    assert check_drawdown(equity=journal.wallet, peak_equity=later.anchors.peak_equity, limit_pct=D("0.01")).ok


@pytest.mark.integration
@pytest.mark.asyncio
async def test_journal_time_order_differs_from_processing_order(world: World) -> None:
    """Рев'ю T3.4, сценарій (б): funding з `transactionTime` ts+5 с оброблено після виконання з ts+10 с (його
    `cashBalance` — гаманець після обох). «Останній за часом запис» показував би старий гаманець, і знімки зависали б
    назавжди; сума рядків від порядку не залежить."""
    journal = Journal(wallet=D(1000))
    await _record(world, [journal.trade("0", "0.1", ts=FAKE_NOW_MS - MIN)])
    await _snapshot(world, journal.wallet, FAKE_NOW_MS)
    trade = journal.trade("0", "0.6", ts=FAKE_NOW_MS + 10_000)
    journal.wallet += D(2)
    funding = tx(
        TransactionKind.FUNDING, ts=FAKE_NOW_MS + 5_000, funding=D(2), change=D(2), cash_balance=journal.wallet
    )
    await _record(world, [trade, funding])
    result = await _snapshot(world, journal.wallet, FAKE_NOW_MS + MIN)
    assert result.outcome is SnapshotOutcome.RECORDED


@pytest.mark.integration
@pytest.mark.asyncio
async def test_deposit_in_one_millisecond_with_a_lagging_balance(world: World) -> None:
    """Рев'ю T3.4, сценарій (в): записи в одну мс, серед них депозит 900, а баланс відстає від журналу і збігається з
    проміжним гаманцем. Раніше знімок проходив і давав пік ×10 (просадка 90%); тепер сума ≠ приросту."""
    journal = Journal(wallet=D(100))
    await _record(world, [journal.trade("0", "0.1", ts=FAKE_NOW_MS - MIN)])
    await _snapshot(world, journal.wallet, FAKE_NOW_MS)
    ts = FAKE_NOW_MS + 10_000
    first = journal.trade("0", "0.1", ts=ts)
    lagging_wallet = journal.wallet
    await _record(world, [first, journal.transfer("900", ts=ts), journal.trade("0", "0.1", ts=ts)])
    assert (await _snapshot(world, lagging_wallet, FAKE_NOW_MS + MIN)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    result = await _snapshot(world, journal.wallet, FAKE_NOW_MS + 2 * MIN)
    assert journal.wallet <= result.anchors.peak_equity < journal.wallet * D("1.01")  # не ×10


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recorder_escalates_a_stall_even_without_any_snapshot(world: World, fake_clock: FakeClock) -> None:
    """Рев'ю T3.4: знімка ще не було, журнал не наздоганяє — CRITICAL після `EQUITY_STALL_ESCALATION_MS` від старту."""
    fake = make_fake(wallet_balance="1000")
    fake.transfer(D("1"))
    recorder = EquityRecorder(world.sessions, fake, account_id=world.account)
    await sync_ledger(world.sessions, fake, account_id=world.account)
    fake.hold_journal()
    fake.transfer(D("5"))
    with capture_logs() as logs:
        first = await recorder.snapshot_once()
        fake_clock.advance(EQUITY_STALL_ESCALATION_MS + 1)
        second = await recorder.snapshot_once()
    assert (first.outcome, second.outcome) == (SnapshotOutcome.JOURNAL_BEHIND, SnapshotOutcome.JOURNAL_BEHIND)
    assert [log["outcome"] for log in logs if log["event"] == "equity_snapshots_stalled"] == ["JOURNAL_BEHIND"]
    fake.release_journal()
    assert (await recorder.snapshot_once()).outcome is SnapshotOutcome.RECORDED


@pytest.mark.integration
@pytest.mark.asyncio
async def test_journal_behind_for_long_is_critical(world: World) -> None:
    journal = Journal(wallet=D(1000))
    await _record(world, [journal.trade("0", "1", ts=FAKE_NOW_MS - 1)])
    await _snapshot(world, journal.wallet, FAKE_NOW_MS)
    with capture_logs() as logs:
        await _snapshot(world, "5000", FAKE_NOW_MS + EQUITY_STALL_ESCALATION_MS)
        await _snapshot(world, "5000", FAKE_NOW_MS + EQUITY_STALL_ESCALATION_MS + 1)
    assert [(log["log_level"], log["stalled"]) for log in logs if log["event"] == "equity_journal_behind"] == [
        ("warning", False),
        ("critical", True),
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_stale_snapshot_is_not_written(world: World) -> None:
    await _snapshot(world, "100", FAKE_NOW_MS)
    with capture_logs() as logs:
        stale = await _snapshot(world, "100", FAKE_NOW_MS)
    assert (stale.outcome, stale.anchors) == (SnapshotOutcome.STALE, None)
    assert any(log["event"] == "equity_snapshot_stale" for log in logs)
    assert [row.equity for row in await _snapshots(world)] == [D(100)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_snapshot_refuses_another_coin(world: World) -> None:
    async with world.sessions() as session:
        with pytest.raises(ValueError, match="USDT"):
            await record_equity_snapshot(
                session,
                account_id=world.account,
                balance=Balance(
                    coin="USDC", wallet_balance=D(1), equity=D(1), available_balance=D(1), unrealized_pnl=D(0)
                ),
                ts_ms=FAKE_NOW_MS,
            )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cursor_must_point_into_the_same_account(world: World) -> None:
    async with world.engine.begin() as conn:
        other = await make_account(conn)
    await _record(world, [Journal(wallet=D(0)).transfer("1", ts=FAKE_NOW_MS)])
    async with world.engine.connect() as conn:
        foreign_id = (
            await conn.execute(select(func.max(LedgerEntry.id)).where(LedgerEntry.account_id == world.account))
        ).scalar_one()
        with pytest.raises(IntegrityError, match="fk_equity_snapshots_ledger_cursor"):
            await conn.execute(
                insert(EquitySnapshot).values(
                    account_id=other,
                    ts_ms=FAKE_NOW_MS,
                    equity=D(1),
                    wallet_balance=D(1),
                    unrealized_pnl=D(0),
                    peak_equity=D(1),
                    day_start_equity=D(1),
                    ledger_cursor_id=foreign_id,
                )
            )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_snapshots_compute_from_each_other(world: World) -> None:
    """Знімки «щохвилини» й «після fill» паралельно: advisory-блокування — другий рахує від першого. Пізніший за
    часом знімок записується завжди; ранішній — лише якщо встиг першим (інакше `STALE`)."""
    await _snapshot(world, "1000", FAKE_NOW_MS, wallet="1000")
    early, late = await asyncio.gather(
        _snapshot(world, "1100", FAKE_NOW_MS + 1, wallet="1000"),
        _snapshot(world, "1050", FAKE_NOW_MS + 2, wallet="1000"),
    )
    assert late.outcome is SnapshotOutcome.RECORDED
    assert early.outcome in (SnapshotOutcome.RECORDED, SnapshotOutcome.STALE)
    rows = await _snapshots(world)
    assert len(rows) == 2 + (early.outcome is SnapshotOutcome.RECORDED)
    for before, after in itertools.pairwise(rows):
        assert after.peak_equity == max(before.peak_equity, after.equity)


# ================================================================ EquityRecorder з фейковою біржею


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recorder_deposit_with_open_position_keeps_the_drawdown(world: World, fake_clock: FakeClock) -> None:
    """Готово, коли (T3.4): депозит не зменшує просадку хибно — наскрізно: біржа → журнал → `ledger` → знімок."""
    fake = make_fake(wallet_balance="1000")
    recorder = EquityRecorder(world.sessions, fake, account_id=world.account)
    await fake.place_order(market(Side.BUY, "0.010"), priority=RequestPriority.RECONCILE)
    first = await recorder.snapshot_once()
    fake_clock.advance(MIN)
    fake.set_price(SYMBOL, last=D("50000"), mark=D("50000"))  # −100 нереалізованого
    second = await recorder.snapshot_once()
    fake_clock.advance(MIN)
    fake.transfer(D("500"))
    third = await recorder.snapshot_once()

    assert first.anchors is not None
    assert second.anchors is not None
    assert third.anchors is not None
    dd_before = (second.anchors.peak_equity - second.anchors.equity) / second.anchors.peak_equity
    dd_after = (third.anchors.peak_equity - third.anchors.equity) / third.anchors.peak_equity
    assert dd_after >= dd_before - D("1e-24")
    assert dd_before > D("0.09")
    assert [call.priority for call in fake.calls_to("fetch_balance")] == [RequestPriority.RECONCILE] * 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recorder_skips_the_snapshot_when_the_journal_fails(world: World) -> None:
    fake = make_fake()
    fake.fail_next("fetch_transactions", Fault.unavailable())
    recorder = EquityRecorder(world.sessions, fake, account_id=world.account)
    with pytest.raises(Exception, match="injected"):
        await recorder.snapshot_once()
    assert fake.calls_to("fetch_balance") == []
    assert await _snapshots(world) == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_run_loop_logs_failures_continues_and_wakes_on_request(world: World, fake_clock: FakeClock) -> None:
    fake = make_fake()
    fake.fail_next("fetch_balance", Fault.timeout())
    waits: list[tuple[float, bool]] = []
    recorder: EquityRecorder

    async def wait(event: asyncio.Event, timeout_s: float) -> None:
        waits.append((timeout_s, event.is_set()))
        if len(waits) == 1:
            recorder.request()  # fill під час очікування — наступний знімок позачергово
        fake_clock.advance(1_000)
        if len(waits) == 3:
            raise asyncio.CancelledError

    recorder = EquityRecorder(world.sessions, fake, account_id=world.account, interval_ms=60_000, wait=wait)
    with capture_logs() as logs, pytest.raises(asyncio.CancelledError):
        await recorder.run()
    assert [log["error_type"] for log in logs if log["event"] == "equity_snapshot_failed"] == ["ExchangeTimeout"]
    assert waits == [(60.0, False), (60.0, False), (60.0, False)]
    assert len(await _snapshots(world)) == 2
    with pytest.raises(ValueError, match="interval_ms"):
        EquityRecorder(world.sessions, fake, account_id=world.account, interval_ms=0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_run_loop_retries_soon_while_the_journal_is_behind(world: World, fake_clock: FakeClock) -> None:
    """Знімок «після fill»: запис `TRADE` з'являється в журналі за секунди — повтор через `JOURNAL_RETRY_MS`, а не
    через повний інтервал (ТЗ §15: знімок після кожного fill)."""
    fake = make_fake()
    fake.transfer(D("1"))
    waits: list[float] = []

    async def wait(_event: asyncio.Event, timeout_s: float) -> None:
        waits.append(timeout_s)
        fake_clock.advance(int(timeout_s * 1000))
        if len(waits) == 1:
            fake.hold_journal()
            fake.transfer(D("5"))
        elif len(waits) == 2:
            fake.release_journal()
        else:
            raise asyncio.CancelledError

    recorder = EquityRecorder(world.sessions, fake, account_id=world.account, interval_ms=60_000, wait=wait)
    with pytest.raises(asyncio.CancelledError):
        await recorder.run()
    assert waits == [60.0, JOURNAL_RETRY_MS / 1000, 60.0]
    assert len(await _snapshots(world)) == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_long_stall_backs_off_and_alerts_rarely(world: World, fake_clock: FakeClock) -> None:
    """Тривала розбіжність (журнал так і не наздоганяє): після `JOURNAL_FAST_RETRIES` швидких повторів — знову повний
    інтервал, а CRITICAL `equity_snapshots_stalled` — не частіше ніж раз на `EQUITY_STALL_ESCALATION_MS`."""
    fake = make_fake()
    fake.transfer(D("1"))
    await sync_ledger(world.sessions, fake, account_id=world.account)
    fake.hold_journal()
    fake.transfer(D("5"))  # запис журналу не з'явиться
    waits: list[float] = []

    async def wait(_event: asyncio.Event, timeout_s: float) -> None:
        waits.append(timeout_s)
        fake_clock.advance(int(timeout_s * 1000))
        if len(waits) == JOURNAL_FAST_RETRIES + 12:
            raise asyncio.CancelledError

    recorder = EquityRecorder(world.sessions, fake, account_id=world.account, interval_ms=60_000, wait=wait)
    with capture_logs() as logs, pytest.raises(asyncio.CancelledError):
        await recorder.run()
    fast = JOURNAL_RETRY_MS / 1000
    assert waits == [fast] * JOURNAL_FAST_RETRIES + [60.0] * 12
    # ~12,5 хв зависання: CRITICAL після 5 хв і ще раз через 5 хв — а не на кожній із 18 спроб.
    assert len([log for log in logs if log["event"] == "equity_snapshots_stalled"]) == 2
    assert await _snapshots(world) == []
