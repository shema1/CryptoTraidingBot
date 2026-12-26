"""Монітор лімітів акаунта (ТЗ §8.5, Б1 §6.1, рішення 0029, 0031, 0038; T4.2).

Шлях — справжній: `FakeExchangeAdapter` (гаманець, журнал) → `EquityRecorder.snapshot_once()` → узгоджений знімок →
`RiskMonitor` у тій самій транзакції. Збиток задає `settle_funding` (рух гаманця з записом журналу, не потік капіталу),
депозит і виведення — `transfer`, відставання журналу — `hold_journal`.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.api.models import (
    AUDIT_ACTION_EMERGENCY_RELEASE,
    AUDIT_ACTION_RISK_ANCHORS_RESET,
    AUDIT_ACTION_RISK_HALTED_RELEASE,
    AUDIT_ACTION_RISK_LOOSEN,
)
from app.core.clock import FakeClock
from app.protection.emergency import RunClaim
from app.reconcile.stream import AccountStream
from app.risk.equity import DAY_MS, EQUITY_STALL_ESCALATION_MS, EquityRecorder, SnapshotOutcome, SnapshotResult
from app.risk.limits import AccountRiskStatus, EquityAnchors, next_risk_status, risk_status_at_new_day
from app.risk.models import EmergencyRun, EquitySnapshot, LedgerEntry, RiskEvent, SystemState
from app.risk.monitor import RiskEvaluation, RiskMonitor, RiskReleaseRefused, reanchor_equity, release_halted
from app.trading.models import Bot
from app.trading.models import Position as PositionRow
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.db.factories import add_risk_config_row, make_audit, make_bot, position_values
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.risk.gate_world import World, build_world, gate_engine, risk_limits

__all__ = ["gate_engine", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
MIN = 60_000
HOUR = 3_600_000


class Emergency:
    """Задача Emergency Stop акаунта (T4.6): монітор лише будить її."""

    def __init__(self) -> None:
        self.woken: list[tuple[uuid.UUID, uuid.UUID]] = []

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        self.woken.append((account_id, run_id))


class Harness:
    def __init__(self, world: World) -> None:
        self.world = world
        self.emergency = Emergency()
        self.blocked: list[str] = []
        self.monitor = RiskMonitor(
            world.sessions, account_id=world.account, emergency=self.emergency, block_entries=self.blocked.append
        )
        self.recorder = EquityRecorder(world.sessions, world.fake, account_id=world.account, monitor=self.monitor)

    async def snap(self, clock: FakeClock, *, advance_ms: int = MIN) -> SnapshotResult:
        clock.advance(advance_ms)
        return await self.recorder.snapshot_once()

    async def state(self) -> SystemState:
        async with self.world.sessions() as session:
            row = await session.get(SystemState, self.world.account, populate_existing=True)
            assert row is not None
            return row

    async def status(self) -> str:
        return (await self.state()).risk_status

    async def bot(self, bot: uuid.UUID | None = None) -> tuple[str, list[str]]:
        async with self.world.sessions() as session:
            row = await session.get(Bot, bot or self.world.bot, populate_existing=True)
            assert row is not None
            return row.status, list(row.pause_reasons)

    async def runs(self) -> list[tuple[str, str]]:
        async with self.world.sessions() as session:
            rows = await session.execute(
                select(EmergencyRun.trigger, EmergencyRun.status).where(EmergencyRun.account_id == self.world.account)
            )
            return [(row[0], row[1]) for row in rows]

    async def events(self) -> list[tuple[str, str]]:
        async with self.world.sessions() as session:
            rows = await session.execute(
                select(RiskEvent.kind, RiskEvent.reason_code)
                .where(RiskEvent.account_id == self.world.account)
                .order_by(RiskEvent.id)
            )
            return [(row[0], row[1]) for row in rows]

    def lose(self, amount: str) -> None:
        self.world.fake.settle_funding(SYMBOL, -D(amount))

    def gain(self, amount: str) -> None:
        self.world.fake.settle_funding(SYMBOL, D(amount))


@pytest_asyncio.fixture
async def h(gate_engine: AsyncEngine, fake_clock: FakeClock) -> Harness:
    harness = Harness(await build_world(gate_engine, snapshot=False))
    harness.world.fake.transfer(D("0.01"))  # перший запис журналу: знімки звіряються з ним
    first = await harness.snap(fake_clock)
    assert first.outcome is SnapshotOutcome.RECORDED
    return harness


async def _release_emergency(world: World) -> None:
    async with world.engine.begin() as conn:
        state = (await conn.execute(select(SystemState).where(SystemState.account_id == world.account))).one()
        audit = await make_audit(conn, AUDIT_ACTION_EMERGENCY_RELEASE, account_id=world.account)
        await conn.execute(
            update(EmergencyRun)
            .where(EmergencyRun.id == state.emergency_run_id)
            .values(
                status="RELEASED", completed_at_ms=FAKE_NOW_MS, released_at_ms=FAKE_NOW_MS, confirmed_audit_id=audit
            )
        )
        await conn.execute(
            update(SystemState).where(SystemState.account_id == world.account).values(emergency_run_id=None)
        )


async def _audit(world: World, action: str) -> int:
    async with world.engine.begin() as conn:
        return await make_audit(conn, action, account_id=world.account)


# ---------------------------------------------------------------- просадка → HALTED + Emergency Stop


async def test_drawdown_on_a_consistent_snapshot_halts_and_starts_emergency_stop_once(
    h: Harness, fake_clock: FakeClock
) -> None:
    h.lose("1000.01")  # 10000.01 → 9000: рівно 10% від піку
    with capture_logs() as logs:
        await h.snap(fake_clock)
    state = await h.state()
    assert state.risk_status == "HALTED"
    assert state.emergency_run_id is not None
    assert await h.runs() == [("RISK_HALTED", "RUNNING")]
    assert h.emergency.woken == [(h.world.account, state.emergency_run_id)]
    assert ("STATUS_CHANGE", "RISK_MAX_DRAWDOWN") in await h.events()
    assert any(log["event"] == "risk_status_changed" and log["log_level"] == "critical" for log in logs)
    # Наступні знімки: запуск той самий, задачу не будять вдруге, статус не слабшає навіть після відновлення.
    h.gain("5000")
    await h.snap(fake_clock)
    assert await h.runs() == [("RISK_HALTED", "RUNNING")]
    assert len(h.emergency.woken) == 1
    assert await h.status() == "HALTED"


async def test_drawdown_just_above_the_limit_is_not_halted(h: Harness, fake_clock: FakeClock) -> None:
    # Новий день, щоб денний ліміт не втручався: просадка 9,99% від піку, але початок дня — уже після збитку.
    h.lose("500")
    await h.snap(fake_clock)
    await h.snap(fake_clock, advance_ms=DAY_MS)
    assert await h.status() == "NORMAL"
    h.lose("499.01")  # 10000.01 → 9001.00: 9,99%
    await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"  # денний ≈5,3%, але не HALTED
    assert await h.runs() == []


async def test_halted_reuses_an_active_emergency_run(h: Harness, fake_clock: FakeClock) -> None:
    async with h.world.engine.begin() as conn:
        run = (
            await conn.execute(
                insert(EmergencyRun).values(account_id=h.world.account, trigger="UI").returning(EmergencyRun.id)
            )
        ).scalar_one()
        await conn.execute(
            update(SystemState).where(SystemState.account_id == h.world.account).values(emergency_run_id=run)
        )
    h.lose("2000")
    await h.snap(fake_clock)
    state = await h.state()
    assert (state.risk_status, state.emergency_run_id) == ("HALTED", run)
    assert await h.runs() == [("UI", "RUNNING")]


async def test_halted_survives_midnight(h: Harness, fake_clock: FakeClock) -> None:
    h.lose("2000")
    await h.snap(fake_clock)
    await h.snap(fake_clock, advance_ms=DAY_MS)
    assert await h.status() == "HALTED"


# ---------------------------------------------------------------- денний ліміт → RESTRICTED, DAILY_LOSS


async def test_daily_loss_restricts_and_pauses_the_bots_of_the_account(h: Harness, fake_clock: FakeClock) -> None:
    async with h.world.engine.begin() as conn:
        stopped = await make_bot(conn, h.world.account, status="STOPPED", symbol="ETH/USDT:USDT")
    h.lose("200.01")  # рівно 2% від 10000.01
    await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"
    assert await h.bot() == ("PAUSED", ["DAILY_LOSS"])
    assert await h.bot(stopped) == ("STOPPED", [])
    assert await h.runs() == []
    assert ("STATUS_CHANGE", "RISK_DAILY_LOSS") in await h.events()


async def test_daily_loss_just_below_the_limit_is_normal(h: Harness, fake_clock: FakeClock) -> None:
    h.lose("200")  # 1,99999%
    await h.snap(fake_clock)
    assert await h.status() == "NORMAL"
    assert await h.bot() == ("RUNNING", [])


async def test_restricted_holds_until_midnight_then_normal_and_bots_resume(h: Harness, fake_clock: FakeClock) -> None:
    async with h.world.engine.begin() as conn:
        manual = await make_bot(
            conn, h.world.account, status="PAUSED", symbol="ETH/USDT:USDT", pause_reasons=["MANUAL"]
        )
    h.lose("300")
    await h.snap(fake_clock)
    h.gain("300")  # капітал відновився — RESTRICTED до 00:00 UTC
    await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"
    assert await h.bot() == ("PAUSED", ["DAILY_LOSS"])
    assert await h.bot(manual) == ("PAUSED", ["MANUAL", "DAILY_LOSS"])
    # Північ: NORMAL, DAILY_LOSS знято; ручна причина лишається.
    await h.snap(fake_clock, advance_ms=DAY_MS)
    assert await h.status() == "NORMAL"
    assert await h.bot() == ("RUNNING", [])
    assert await h.bot(manual) == ("PAUSED", ["MANUAL"])
    assert ("STATUS_CHANGE", "RISK_DAY_RESET") in await h.events()


async def test_midnight_reset_then_breach_in_the_same_snapshot_is_persisted(h: Harness, fake_clock: FakeClock) -> None:
    """Північ скинула RESTRICTED, а той самий знімок нової доби знову за лімітом: час зміни статусу — нова доба, тож
    відновлення капіталу пізніше цієї ж доби RESTRICTED не знімає (інакше кожен знімок «скидав» би його знову)."""
    h.lose("300")
    await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"
    yesterday = (await h.state()).risk_status_changed_at_ms
    # Простій через північ зі збитком: початок нової доби — попередній знімок, збиток за простій — денний.
    h.lose("300")
    await h.snap(fake_clock, advance_ms=DAY_MS)
    state = await h.state()
    assert state.risk_status == "RESTRICTED"
    assert state.risk_status_changed_at_ms // DAY_MS == yesterday // DAY_MS + 1
    h.gain("1000")  # відновлення пізніше тієї ж доби
    await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"


async def test_bot_started_while_restricted_gets_daily_loss(h: Harness, fake_clock: FakeClock) -> None:
    h.lose("300")
    await h.snap(fake_clock)
    async with h.world.engine.begin() as conn:
        late = await make_bot(conn, h.world.account, symbol="ETH/USDT:USDT")
    await h.snap(fake_clock)
    assert await h.bot(late) == ("PAUSED", ["DAILY_LOSS"])


async def test_loss_through_a_gap_over_midnight_counts_for_the_new_day_but_only_pauses(
    h: Harness, fake_clock: FakeClock
) -> None:
    """Рішення 0029 п. 7 і 0038: процес лежав через північ, збиток за простій — денний (наближений початок дня),
    але це лише RESTRICTED/`DAILY_LOSS`, без закриття позицій і без HALTED."""
    h.lose("500")  # 5% — і денний, і просадка < 10%
    await h.snap(fake_clock, advance_ms=DAY_MS + 6 * HOUR)
    assert await h.status() == "RESTRICTED"
    assert await h.runs() == []


# ---------------------------------------------------------------- серія збитків → COOLDOWN


async def _close_losses(h: Harness, count: int, *, last_close_ms: int) -> None:
    async with h.world.engine.begin() as conn:
        for index in range(count):
            closed = last_close_ms - (count - 1 - index) * HOUR
            await conn.execute(
                insert(PositionRow).values(
                    position_values(
                        h.world.bot,
                        h.world.account,
                        status="CLOSED",
                        realized_pnl=D("-1"),
                        opened_at_ms=closed - HOUR + index,
                        closed_at_ms=closed,
                    )
                )
            )


async def test_loss_streak_pauses_the_bot_until_cooldown_bars_pass(h: Harness, fake_clock: FakeClock) -> None:
    await h.world.limits(risk_limits(max_consecutive_losses=2))  # посилення; cooldown — 8 барів за замовчуванням
    now = fake_clock.now_ms()
    await _close_losses(h, 2, last_close_ms=now - now % HOUR)
    await h.snap(fake_clock)
    assert await h.bot() == ("PAUSED", ["COOLDOWN"])
    assert ("LIMIT_TRIGGERED", "RISK_COOLDOWN") in await h.events()
    await h.snap(fake_clock, advance_ms=7 * HOUR)  # 7 барів з 8
    assert await h.bot() == ("PAUSED", ["COOLDOWN"])
    await h.snap(fake_clock, advance_ms=HOUR)  # 8 барів — пауза скінчилась
    assert await h.bot() == ("RUNNING", [])
    assert await h.status() == "NORMAL"  # серія — область бота, статус акаунта не змінює


async def test_closed_externally_counts_as_a_loss_even_with_positive_pnl(h: Harness, fake_clock: FakeClock) -> None:
    """Рішення власника 2026-11-25 (T4.5): `CLOSED_EXTERNALLY` у серії — завжди збиток; додатний funding (PnL лише з
    наявних fills) серію не скидає."""
    await h.world.limits(risk_limits(max_consecutive_losses=2))
    now = fake_clock.now_ms()
    bar = now - now % HOUR
    await _close_losses(h, 1, last_close_ms=bar - HOUR)
    async with h.world.engine.begin() as conn:
        await conn.execute(
            insert(PositionRow).values(
                position_values(
                    h.world.bot,
                    h.world.account,
                    status="CLOSED_EXTERNALLY",
                    close_reason="EXTERNAL",
                    realized_pnl=D("0.42"),
                    opened_at_ms=bar - HOUR + 1,
                    closed_at_ms=bar,
                )
            )
        )
    await h.snap(fake_clock)
    assert await h.bot() == ("PAUSED", ["COOLDOWN"])


async def test_short_streak_does_not_pause(h: Harness, fake_clock: FakeClock) -> None:
    now = fake_clock.now_ms()
    await _close_losses(h, 3, last_close_ms=now)  # ліміт за замовчуванням — 4
    await h.snap(fake_clock)
    assert await h.bot() == ("RUNNING", [])


# ---------------------------------------------------------------- збої: fail-closed


async def test_missing_risk_config_blocks_entries_and_keeps_the_snapshot(
    gate_engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    world = await build_world(gate_engine, config=False, snapshot=False)
    harness = Harness(world)
    with capture_logs() as logs:
        result = await harness.snap(fake_clock)
    assert result.outcome is SnapshotOutcome.RECORDED
    async with world.sessions() as session:
        assert await session.scalar(select(EquitySnapshot.id).where(EquitySnapshot.account_id == world.account))
    assert harness.blocked == ["risk_monitor_failed"]
    assert await harness.status() == "NORMAL"
    assert any(log["event"] == "risk_monitor_failed" and log["log_level"] == "critical" for log in logs)


async def test_unreadable_risk_config_stops_the_drawdown_check_until_it_is_repaired(
    h: Harness, fake_clock: FakeClock
) -> None:
    """T6.23: зіпсовані ліміти — знімок записано, входи заблоковано, але просадку оцінити нічим. Після збереження
    нових лімітів наступний же знімок дає `HALTED`, перезапуску для цього не треба (про це попереджає екран)."""
    async with h.world.engine.begin() as conn:
        await add_risk_config_row(conn, h.world.account, {"bogus": "1"})
    h.lose("2000")  # 20% від піку: межа за замовчуванням 10%
    with capture_logs() as logs:
        assert (await h.snap(fake_clock)).outcome is SnapshotOutcome.RECORDED
    assert (await h.status(), await h.runs()) == ("NORMAL", [])
    assert h.blocked == ["risk_monitor_failed"]
    assert any(log["event"] == "risk_monitor_failed" and log["log_level"] == "critical" for log in logs)
    await h.world.limits(risk_limits(), audit=await _audit(h.world, AUDIT_ACTION_RISK_LOOSEN))
    await h.snap(fake_clock)
    assert await h.status() == "HALTED"
    assert await h.runs() == [("RISK_HALTED", "RUNNING")]


async def test_journal_behind_never_changes_the_status_but_warns_once_about_a_live_drawdown(
    h: Harness, fake_clock: FakeClock
) -> None:
    h.world.fake.hold_journal()
    h.lose("2000")
    with capture_logs() as logs:
        for _ in range(3):
            assert (await h.snap(fake_clock)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    assert await h.status() == "NORMAL"
    assert await h.runs() == []
    assert [log["log_level"] for log in logs if log["event"] == "risk_drawdown_unconfirmed"] == ["critical"]
    # Журнал наздогнав — це справжній збиток: HALTED.
    h.world.fake.release_journal()
    await h.snap(fake_clock)
    assert await h.status() == "HALTED"


async def test_no_false_halted_after_a_withdrawal_while_the_journal_is_behind(
    h: Harness, fake_clock: FakeClock
) -> None:
    """Рев'ю T4.0: виведення 50% при `JOURNAL_BEHIND` не дає HALTED — ні до, ні після узгодження журналу."""
    h.world.fake.hold_journal()
    h.world.fake.transfer(D("-5000"))
    await h.snap(fake_clock)
    assert await h.status() == "NORMAL"
    h.world.fake.release_journal()
    assert (await h.snap(fake_clock)).outcome is SnapshotOutcome.RECORDED
    assert await h.status() == "NORMAL"
    assert await h.runs() == []


async def test_no_false_halted_after_a_deposit(h: Harness, fake_clock: FakeClock) -> None:
    h.world.fake.hold_journal()
    h.world.fake.transfer(D("10000"))
    await h.snap(fake_clock)
    h.world.fake.release_journal()
    await h.snap(fake_clock)
    h.lose("1000")  # 5% від подвоєного капіталу
    await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"  # денний 5%, просадка 5% — не HALTED


async def test_demo_halted_does_not_touch_live(gate_engine: AsyncEngine, fake_clock: FakeClock) -> None:
    demo = Harness(await build_world(gate_engine, snapshot=False))
    live = Harness(await build_world(gate_engine, mode="live", model_status="APPROVED", snapshot=False))
    for harness in (demo, live):
        harness.world.fake.transfer(D("0.01"))
        await harness.snap(fake_clock)
    demo.lose("3000")
    await demo.snap(fake_clock)
    await live.snap(fake_clock)
    assert (await demo.status(), await live.status()) == ("HALTED", "NORMAL")
    assert await live.bot() == ("RUNNING", [])
    assert await live.runs() == []
    assert len(live.emergency.woken) == 0


# ---------------------------------------------------------------- parity зі спільними функціями (як у бектесті)


async def test_status_sequence_equals_the_shared_functions_used_by_the_backtest(
    h: Harness, fake_clock: FakeClock
) -> None:
    steps: list[tuple[int, str]] = [
        (MIN, "-150"),
        (MIN, "-100"),  # RESTRICTED
        (MIN, "+400"),  # тримається до півночі
        (DAY_MS, "0"),  # NORMAL
        (MIN, "-50"),
        (DAY_MS, "-300"),  # знову день, RESTRICTED
        (MIN, "-1000"),  # HALTED
        (DAY_MS, "+3000"),  # HALTED лишається
    ]
    expected = AccountRiskStatus.NORMAL
    previous_ts = fake_clock.now_ms()
    for advance, change in steps:
        amount = D(change)
        if amount > 0:
            h.gain(change)
        elif amount < 0:
            h.lose(change.lstrip("-"))
        result = await h.snap(fake_clock, advance_ms=advance)
        assert result.anchors is not None
        if result.ts_ms // DAY_MS != previous_ts // DAY_MS:
            expected = risk_status_at_new_day(expected)
        expected = next_risk_status(
            current=expected,
            equity=result.anchors.equity,
            peak_equity=result.anchors.peak_equity,
            day_start_equity=result.anchors.day_start_equity,
            limits=risk_limits(),
        )
        previous_ts = result.ts_ms
        assert await h.status() == expected.value, (advance, change)


# ---------------------------------------------------------------- ручний вихід із HALTED і перезакріплення


async def test_release_halted_is_refused_while_the_emergency_stop_is_active(h: Harness, fake_clock: FakeClock) -> None:
    h.lose("2000")
    await h.snap(fake_clock)
    audit = await _audit(h.world, AUDIT_ACTION_RISK_HALTED_RELEASE)
    with pytest.raises(RiskReleaseRefused, match="emergency_stop_active"):
        await release_halted(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)
    assert await h.status() == "HALTED"


async def test_release_halted_is_refused_when_not_halted(h: Harness) -> None:
    audit = await _audit(h.world, AUDIT_ACTION_RISK_HALTED_RELEASE)
    with pytest.raises(RiskReleaseRefused, match="not_halted"):
        await release_halted(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)


async def test_release_halted_without_a_valid_confirmation_is_refused(h: Harness, fake_clock: FakeClock) -> None:
    h.lose("2000")
    await h.snap(fake_clock)
    await _release_emergency(h.world)
    audit = await _audit(h.world, AUDIT_ACTION_RISK_ANCHORS_RESET)  # не та дія
    fake_clock.advance(MIN)
    with pytest.raises(RiskReleaseRefused, match="confirmation_rejected"):
        await release_halted(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)
    assert await h.status() == "HALTED"


async def test_release_halted_resets_the_anchors_and_trading_snapshots_continue(
    h: Harness, fake_clock: FakeClock
) -> None:
    h.lose("2000")
    await h.snap(fake_clock)
    await _release_emergency(h.world)
    audit = await _audit(h.world, AUDIT_ACTION_RISK_HALTED_RELEASE)
    fake_clock.advance(MIN)
    snapshot = await release_halted(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)
    assert (snapshot.peak_equity, snapshot.day_start_equity, snapshot.equity) == (D("8000.01"),) * 3
    state = await h.state()
    assert (state.risk_status, state.halt_release_audit_id) == ("NORMAL", audit)
    async with h.world.sessions() as session:
        latest = (
            await session.execute(
                select(EquitySnapshot)
                .where(EquitySnapshot.account_id == h.world.account)
                .order_by(EquitySnapshot.ts_ms.desc())
                .limit(1)
            )
        ).scalar_one()
    assert latest.confirmed_audit_id == audit
    assert ("STATUS_CHANGE", "RISK_HALT_RELEASED") in await h.events()
    # Наступний звичайний знімок узгоджений з журналом і рахує просадку від нового піку.
    h.lose("100")
    result = await h.snap(fake_clock)
    assert result.outcome is SnapshotOutcome.RECORDED
    assert result.anchors is not None
    assert result.anchors.peak_equity == D("8000.01")
    assert await h.status() == "NORMAL"


async def test_reanchor_unsticks_stalled_snapshots_without_changing_the_status(
    h: Harness, fake_clock: FakeClock
) -> None:
    """Рішення 0029: приріст гаманця ніколи не сходиться з журналом (тут — зайвий рядок журналу, напр. дубль ключа
    іншої транзакції) — `equity_snapshots_stalled`; людина перезакріплює якорі; статус Risk Engine не послаблюється."""
    h.lose("300")
    await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"
    async with h.world.engine.begin() as conn:
        await conn.execute(
            insert(LedgerEntry).values(
                account_id=h.world.account,
                event_id="phantom",
                kind="FEE",
                amount=D("-1"),
                currency="USDT",
                ts_ms=FAKE_NOW_MS - HOUR,  # старіший: останній запис журналу (і його cash_balance) — біржовий
            )
        )
    assert (await h.snap(fake_clock)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    assert (await h.snap(fake_clock)).outcome is SnapshotOutcome.JOURNAL_BEHIND
    audit = await _audit(h.world, AUDIT_ACTION_RISK_ANCHORS_RESET)
    fake_clock.advance(MIN)
    snapshot = await reanchor_equity(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)
    assert snapshot.peak_equity == snapshot.day_start_equity == snapshot.equity == D("9700.01")
    assert await h.status() == "RESTRICTED"
    h.gain("10")
    assert (await h.snap(fake_clock)).outcome is SnapshotOutcome.RECORDED
    assert ("STATUS_CHANGE", "RISK_ANCHORS_RESET") in await h.events()


async def test_reanchor_is_refused_while_the_balance_is_ahead_of_the_journal(h: Harness, fake_clock: FakeClock) -> None:
    """Рев'ю T4.2: рух гаманця, якого журнал ще не віддав, не потрапляє в якорі без рядка журналу — людина повторює."""
    h.world.fake.hold_journal()
    h.gain("50")
    audit = await _audit(h.world, AUDIT_ACTION_RISK_ANCHORS_RESET)
    fake_clock.advance(MIN)
    with pytest.raises(RiskReleaseRefused, match="journal_behind"):
        await reanchor_equity(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)
    h.world.fake.release_journal()
    fake_clock.advance(MIN)
    await reanchor_equity(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)


async def test_manual_action_in_the_same_ms_as_the_last_snapshot_is_refused(h: Harness) -> None:
    audit = await _audit(h.world, AUDIT_ACTION_RISK_ANCHORS_RESET)
    with pytest.raises(RiskReleaseRefused, match="snapshot_clock"):
        await reanchor_equity(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)


async def test_manual_action_on_an_empty_account_is_refused(h: Harness, fake_clock: FakeClock) -> None:
    h.world.fake.transfer(-h.world.fake.wallet_balance)
    audit = await _audit(h.world, AUDIT_ACTION_RISK_ANCHORS_RESET)
    fake_clock.advance(MIN)
    with pytest.raises(RiskReleaseRefused, match="equity_not_positive"):
        await reanchor_equity(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)


async def test_reanchor_needs_a_confirmed_audit(h: Harness, fake_clock: FakeClock) -> None:
    async with h.world.engine.begin() as conn:
        audit = await make_audit(conn, AUDIT_ACTION_RISK_ANCHORS_RESET, account_id=h.world.account, confirmed=False)
    fake_clock.advance(MIN)
    with pytest.raises(RiskReleaseRefused, match="confirmation_rejected"):
        await reanchor_equity(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)


# ---------------------------------------------------------------- збої після рев'ю T4.2


class _FailingAfterRun(RiskMonitor):
    """Збій після вставки запуску Emergency Stop, але до коміту (напр. обрив БД)."""

    async def _emergency_run(self, session: Any, ts: int) -> RunClaim:
        await super()._emergency_run(session, ts)
        raise RuntimeError("обрив посеред транзакції знімка")


async def test_failure_inside_the_snapshot_transaction_rolls_back_snapshot_status_and_run(
    h: Harness, fake_clock: FakeClock
) -> None:
    monitor = _FailingAfterRun(h.world.sessions, account_id=h.world.account, emergency=h.emergency)
    recorder = EquityRecorder(h.world.sessions, h.world.fake, account_id=h.world.account, monitor=monitor)
    async with h.world.sessions() as session:
        before = await session.scalar(select(func.count()).where(EquitySnapshot.account_id == h.world.account))
    h.lose("2000")
    fake_clock.advance(MIN)
    with pytest.raises(RuntimeError, match="обрив"):
        await recorder.snapshot_once()
    async with h.world.sessions() as session:
        after = await session.scalar(select(func.count()).where(EquitySnapshot.account_id == h.world.account))
    assert after == before
    assert await h.status() == "NORMAL"
    assert await h.runs() == []
    assert h.emergency.woken == []
    # Наступний знімок (без збою) — HALTED із запуском.
    await h.snap(fake_clock)
    assert await h.status() == "HALTED"
    assert await h.runs() == [("RISK_HALTED", "RUNNING")]


async def test_corrupt_anchors_are_an_error_evaluation_not_a_status(h: Harness) -> None:
    corrupt = SnapshotResult(
        outcome=SnapshotOutcome.RECORDED,
        ts_ms=FAKE_NOW_MS + DAY_MS,
        anchors=EquityAnchors(peak_equity=D(100), day_start_equity=D(0), equity=D(100)),
        ledger_cursor_id=None,
    )
    async with h.world.sessions() as session, session.begin():
        evaluation = await h.monitor.evaluate(session, corrupt)
    assert evaluation.error == "ValueError"
    with capture_logs() as logs:
        await h.monitor.apply(evaluation)
    assert h.blocked == ["risk_monitor_failed"]
    assert [log["log_level"] for log in logs if log["event"] == "risk_monitor_failed"] == ["critical"]
    assert await h.status() == "NORMAL"


async def test_one_bot_failure_does_not_stop_the_others(h: Harness, fake_clock: FakeClock) -> None:
    async with h.world.engine.begin() as conn:
        other = await make_bot(conn, h.world.account, symbol="ETH/USDT:USDT")
        # Закрита позиція без PnL — серію не порахувати: CRITICAL, а не тиха відсутність COOLDOWN.
        await conn.execute(
            insert(PositionRow).values(
                position_values(h.world.bot, h.world.account, status="CLOSED", closed_at_ms=FAKE_NOW_MS)
            )
        )
    h.lose("300")
    with capture_logs() as logs:
        await h.snap(fake_clock)
    assert await h.status() == "RESTRICTED"
    assert await h.bot() == ("PAUSED", ["DAILY_LOSS"])
    assert await h.bot(other) == ("PAUSED", ["DAILY_LOSS"])
    assert [log["bot_id"] for log in logs if log["event"] == "risk_bot_pause_failed"] == [str(h.world.bot)]


async def test_emergency_wake_failure_is_critical_and_the_halt_stands(h: Harness, fake_clock: FakeClock) -> None:
    class Broken:
        def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
            raise RuntimeError("задача Emergency Stop недоступна")

    monitor = RiskMonitor(h.world.sessions, account_id=h.world.account, emergency=Broken())
    recorder = EquityRecorder(h.world.sessions, h.world.fake, account_id=h.world.account, monitor=monitor)
    h.lose("2000")
    fake_clock.advance(MIN)
    with capture_logs() as logs:
        await recorder.snapshot_once()
    assert await h.status() == "HALTED"
    assert [log["log_level"] for log in logs if log["event"] == "emergency_wake_failed"] == ["critical"]


async def test_apply_failure_after_commit_is_not_reported_as_a_failed_snapshot(
    h: Harness, fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*_: Any, **__: Any) -> None:
        raise RuntimeError("БД недоступна після коміту")

    monkeypatch.setattr(h.monitor, "_pause_bots", broken)
    h.lose("300")
    with capture_logs() as logs:
        result = await h.snap(fake_clock)
    assert result.outcome is SnapshotOutcome.RECORDED
    assert await h.status() == "RESTRICTED"
    events = [log["event"] for log in logs if log["log_level"] == "critical"]
    assert "risk_bot_pause_failed" in events
    assert "equity_snapshot_failed" not in events
    assert "equity_snapshots_stalled" not in events
    # Наступний знімок ставить паузи.
    monkeypatch.undo()
    await h.snap(fake_clock)
    assert await h.bot() == ("PAUSED", ["DAILY_LOSS"])


async def test_unconfirmed_drawdown_alert_repeats_after_the_escalation_interval(
    h: Harness, fake_clock: FakeClock
) -> None:
    h.world.fake.hold_journal()
    h.lose("2000")
    with capture_logs() as logs:
        for _ in range(3):
            await h.snap(fake_clock)
        await h.snap(fake_clock, advance_ms=EQUITY_STALL_ESCALATION_MS)
    assert [log["log_level"] for log in logs if log["event"] == "risk_drawdown_unconfirmed"] == ["critical"] * 2


# ---------------------------------------------------------------- підключення до супервізора акаунта


class _Recheck:
    def request_recheck(self, *, reason: str) -> None:
        return None


async def test_account_stream_binds_the_monitor_and_refuses_a_foreign_one(h: Harness) -> None:
    clock = _Recheck()
    monitor = RiskMonitor(h.world.sessions, account_id=h.world.account)
    stream = AccountStream(
        h.world.sessions, h.world.fake, account_id=h.world.account, clock=clock, risk_monitor=monitor
    )
    assert monitor._block_entries == stream.block_entries  # перевірка підключення
    # Поведінка: збій оцінки лімітів блокує входи акаунта в цьому супервізорі до рестарту процесу.
    assert stream._entries_blocked is None
    failed = RiskEvaluation(
        account_id=h.world.account,
        ts_ms=FAKE_NOW_MS,
        status_before=None,
        status_after=None,
        halted_run_id=None,
        limits=None,
        error="ValueError",
    )
    await monitor.apply(failed)
    assert stream._entries_blocked == "risk_monitor_failed"
    assert stream.entries_confirmed is False
    with pytest.raises(ValueError, match="іншого акаунта"):
        AccountStream(
            h.world.sessions,
            h.world.fake,
            account_id=uuid.uuid4(),
            clock=clock,
            risk_monitor=RiskMonitor(h.world.sessions, account_id=h.world.account),
        )
    with pytest.raises(ValueError, match="не передавайте equity"):
        AccountStream(
            h.world.sessions,
            h.world.fake,
            account_id=h.world.account,
            clock=clock,
            equity=h.recorder,
            risk_monitor=RiskMonitor(h.world.sessions, account_id=h.world.account),
        )


async def test_account_stream_without_a_monitor_warns(h: Harness) -> None:
    with capture_logs() as logs:
        AccountStream(h.world.sessions, h.world.fake, account_id=h.world.account, clock=_Recheck())
    assert [log["log_level"] for log in logs if log["event"] == "risk_monitor_absent"] == ["warning"]


async def test_halted_after_a_released_but_still_linked_run_starts_a_new_run(h: Harness, fake_clock: FakeClock) -> None:
    """Рев'ю T4.2, раунд 2: запуск уже `RELEASED`, а `emergency_run_id` ще не відв'язано (дві транзакції T4.6 або
    падіння між ними) — просадка дає новий запуск `RISK_HALTED`, а не прив'язку до знятого."""
    async with h.world.engine.begin() as conn:
        old = (
            await conn.execute(
                insert(EmergencyRun).values(account_id=h.world.account, trigger="UI").returning(EmergencyRun.id)
            )
        ).scalar_one()
        await conn.execute(
            update(SystemState).where(SystemState.account_id == h.world.account).values(emergency_run_id=old)
        )
        audit = await make_audit(conn, AUDIT_ACTION_EMERGENCY_RELEASE, account_id=h.world.account)
        await conn.execute(
            update(EmergencyRun)
            .where(EmergencyRun.id == old)
            .values(
                status="RELEASED", completed_at_ms=FAKE_NOW_MS, released_at_ms=FAKE_NOW_MS, confirmed_audit_id=audit
            )
        )
    h.lose("2000")
    await h.snap(fake_clock)
    state = await h.state()
    assert state.risk_status == "HALTED"
    assert state.emergency_run_id is not None
    assert state.emergency_run_id != old
    assert sorted(await h.runs()) == [("RISK_HALTED", "RUNNING"), ("UI", "RELEASED")]
    assert h.emergency.woken == [(h.world.account, state.emergency_run_id)]


async def test_release_halted_is_refused_while_an_unlinked_run_is_active(h: Harness, fake_clock: FakeClock) -> None:
    h.lose("2000")
    await h.snap(fake_clock)
    await _release_emergency(h.world)
    async with h.world.engine.begin() as conn:
        await conn.execute(insert(EmergencyRun).values(account_id=h.world.account, trigger="UI"))
    audit = await _audit(h.world, AUDIT_ACTION_RISK_HALTED_RELEASE)
    fake_clock.advance(MIN)
    with pytest.raises(RiskReleaseRefused, match="emergency_stop_active"):
        await release_halted(h.world.sessions, h.world.fake, account_id=h.world.account, audit_id=audit)
