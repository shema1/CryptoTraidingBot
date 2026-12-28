"""`GET /system/attention` на справжній БД (T6.17): штатний стан, межі «своїх» акаунтів, однаковість із `RiskGate`.

Світ — той самий, що в тестах gate (`tests/risk/gate_world.py`): стан за замовчуванням дозволяє вхід, тож кожен тест
ламає рівно одну умову й перевіряє обидва боки: gate відмовив — пункт є.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import delete, insert, text, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.api.attention_sources import SETTLE_GRACE_MS
from app.core.clock import FakeClock
from app.core.code_version import CodeVersion
from app.core.instance_lock import (
    COLLECTOR_APPLICATION_NAME_PREFIX,
    COLLECTOR_LOCK_ID,
    WORKER_APPLICATION_NAME_PREFIX,
    WORKER_LOCK_ID,
    InstanceLock,
)
from app.data.models import Candle, DataGap
from app.exchange.models import ExchangeAccount
from app.jobs.models import Job, ProcessStatus
from app.jobs.processes import record_process_start
from app.notify.center import QUIET_INTERVALS, Alert, AlertCenter, Severity
from app.risk.gate import EntryRejection
from app.risk.models import EquitySnapshot, SystemState
from app.risk.models import RiskConfig as RiskConfigRow
from app.risk.reasons import RiskReason
from app.trading.corridor import has_unevaluated_trades
from app.trading.model_swap import ModelSwap
from app.trading.models import ORDER_STATES, BotModelSwap, OrderEvent, Position
from tests.api.fakes import AUTH, BASE_URL, FakeAlerts, FakeKeyStatuses, FakeTrading, make_app, make_settings
from tests.api.test_risk_db import BASE
from tests.db.dbutil import owner_begin
from tests.db.factories import make_account, make_bot, make_order, position_values
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.risk.gate_world import World, build_world, force_bot, gate_engine, insert_model, instrument_upsert
from tests.rules_rejected import rejected_exit, restored_rules

__all__ = ["gate_engine"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# Комп'ютер лише цих тестів: акаунти попередніх тестів переїжджають на інший (`_fresh`).
HOST = "qz"
HOUR = 3_600_000
KINDS = ("backfill_candles",)


@dataclass
class Stand:
    world: World
    trading: FakeTrading
    settings: dict[str, Any]
    alerts: Any = field(default_factory=FakeAlerts)
    # Торговий процес стартував давно: недавній старт — окремий випадок.
    started_ms: int = FAKE_NOW_MS - 10 * 24 * HOUR

    async def get(self) -> dict[str, Any]:
        # Транзакції лише для читання (М8): будь-який запис зробив би джерело `db_error`.
        read_only = self.world.engine.execution_options(postgresql_readonly=True)
        app = make_app(
            settings=make_settings(**self.settings),
            sessions=async_sessionmaker(read_only, expire_on_commit=False),
            trading=self.trading,
            alerts=self.alerts,
            key_statuses=FakeKeyStatuses(),
            started_ms=self.started_ms,
        )
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL) as client:
            response = await client.get("/system/attention", headers=AUTH)
        assert response.status_code == 200, response.text
        return response.json()  # type: ignore[no-any-return]

    async def codes(self) -> list[tuple[str, str]]:
        body = await self.get()
        assert [row for row in body["sources"] if not row["checked"]] == []
        return [(item["source"], item["code"]) for item in body["items"]]


async def _candle(engine: AsyncEngine, open_ms: int, symbol: str = SYMBOL) -> None:
    price = Decimal("60000")
    async with owner_begin(engine) as conn:
        await conn.execute(delete(Candle).where(Candle.symbol == symbol, Candle.timeframe == "1h"))
        await conn.execute(
            insert(Candle).values(
                exchange="bybit",
                symbol=symbol,
                timeframe="1h",
                open_time_ms=open_ms,
                open=price,
                high=price,
                low=price,
                close=price,
                volume=Decimal(1),
            )
        )


async def _wipe(engine: AsyncEngine) -> None:
    async with owner_begin(engine) as conn:
        await conn.execute(delete(ProcessStatus))
        await conn.execute(delete(Job))
        await conn.execute(delete(DataGap))
        await conn.execute(delete(Candle).where(Candle.symbol == SYMBOL))
        await conn.execute(
            update(ExchangeAccount).where(ExchangeAccount.allowed_host_id == HOST).values(allowed_host_id="zz")
        )


@pytest_asyncio.fixture
async def stand(gate_engine: AsyncEngine, migrated_db: URL) -> AsyncIterator[Stand]:
    """Штатний стан: воркер і колектор теж «працюють» — справжні lock-и сесій БД і записи старту."""
    await _wipe(gate_engine)
    world = await build_world(gate_engine)
    world.host_id = HOST
    async with gate_engine.begin() as conn:
        await conn.execute(
            update(ExchangeAccount).where(ExchangeAccount.id == world.account).values(allowed_host_id=HOST)
        )
    await _candle(gate_engine, FAKE_NOW_MS - HOUR)
    worker = InstanceLock(migrated_db, lock_id=WORKER_LOCK_ID, application_name_prefix=WORKER_APPLICATION_NAME_PREFIX)
    collector = InstanceLock(
        migrated_db, lock_id=COLLECTOR_LOCK_ID, application_name_prefix=COLLECTOR_APPLICATION_NAME_PREFIX
    )
    version = CodeVersion(commit="a" * 40, dirty=False)
    try:
        await worker.acquire(wait_ms=0)
        await collector.acquire(wait_ms=0)
        assert worker.session_pid is not None
        assert collector.session_pid is not None
        assert await record_process_start(
            world.sessions, role="worker", session_pid=worker.session_pid, os_pid=1, version=version, job_kinds=KINDS
        )
        assert await record_process_start(
            world.sessions, role="collector", session_pid=collector.session_pid, os_pid=2, version=version
        )
        yield Stand(
            world=world,
            trading=FakeTrading(assembled=frozenset({world.account})),
            settings={"host_id": HOST},
        )
    finally:
        await worker.release()
        await collector.release()
        await _wipe(gate_engine)


async def _rejection(world: World) -> RiskReason | None:
    """Причина відмови gate; `None` — вхід дозволено."""
    async with world.gate().admit(world.request(await world.signal())) as outcome:
        return outcome.reason if isinstance(outcome, EntryRejection) else None


# ------------------------------------------------------------------ штатний стан


async def test_normal_state_is_all_clear_and_the_gate_admits(stand: Stand) -> None:
    body = await stand.get()
    assert [row for row in body["sources"] if not row["checked"]] == []
    assert (body["items"], body["all_clear"], body["no_accounts"]) == ([], True, False)
    assert await _rejection(stand.world) is None


# ------------------------------------------------------------------ однаковість із gate


async def test_parity_degraded_protection_while_the_database_says_protected(stand: Stand) -> None:
    world = stand.world
    world.protection.degraded_accounts.add(world.account)
    stand.trading.degraded = {world.account}
    assert await _rejection(world) is RiskReason.RISK_UNPROTECTED
    assert await stand.codes() == [("protection", "PROTECTION_DEGRADED")]


async def test_parity_position_without_a_stop(stand: Stand) -> None:
    world = stand.world
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(Position).values(
                position_values(
                    world.bot,
                    world.account,
                    protection_status="ENTRY_FILLED_UNPROTECTED",
                    unprotected_since_ms=FAKE_NOW_MS - 1,
                )
            )
        )
    assert await _rejection(world) is RiskReason.RISK_UNPROTECTED
    item = (await stand.get())["items"][0]
    assert (item["source"], item["code"], item["severity"], item["since_ms"]) == (
        "positions",
        "ENTRY_FILLED_UNPROTECTED",
        "CRITICAL",
        FAKE_NOW_MS - 1,
    )
    assert (item["object"]["symbol"], item["object"]["mode"]) == (SYMBOL, "demo")


async def test_parity_filled_entry_without_a_position(stand: Stand) -> None:
    world = stand.world
    old = await world.signal(entry_ms=FAKE_NOW_MS - 5 * HOUR)
    async with world.engine.begin() as conn:
        await make_order(
            conn, world.account, "demo", world.bot, signal_id=old, state="FILLED", filled_qty=Decimal("0.010")
        )
    assert await _rejection(world) is RiskReason.RISK_UNPROTECTED
    assert await stand.codes() == [("positions", "ENTRY_WITHOUT_POSITION")]


@pytest.mark.parametrize(("age_ms", "stale"), [(60_000, False), (60_001, True)])
async def test_parity_reconcile_age(stand: Stand, age_ms: int, stale: bool) -> None:
    world = stand.world
    await world.set_state(last_reconcile_at_ms=FAKE_NOW_MS - age_ms)
    assert await _rejection(world) is (RiskReason.RISK_RECONCILE_STALE if stale else None)
    assert await stand.codes() == ([("entry_blocks", "RECONCILE_STALE")] if stale else [])


async def test_parity_unconfirmed_reconcile_and_account_not_assembled(stand: Stand) -> None:
    world = stand.world
    world.stream.confirmed = False
    stand.trading.unconfirmed = {world.account}
    assert await _rejection(world) is RiskReason.RISK_RECONCILE_PENDING
    assert await stand.codes() == [("entry_blocks", "RECONCILE_NOT_CONFIRMED")]
    stand.trading.assembled = frozenset()
    item = (await stand.get())["items"][0]
    # Звірку може зробити лише процес, що зібрав акаунт: кнопки немає.
    assert (item["code"], item["actions"]) == ("RECONCILE_NOT_CONFIRMED", [])


@pytest.mark.parametrize("age_ms", [None, 1], ids=["none", "yesterday"])
async def test_parity_equity_snapshot(stand: Stand, age_ms: int | None) -> None:
    """Зараз 00:00 UTC, тож знімок мілісекунду тому — учорашній: gate не пускає, пункт є; без знімка — так само."""
    world = stand.world
    async with owner_begin(world.engine) as conn:
        await conn.execute(delete(EquitySnapshot).where(EquitySnapshot.account_id == world.account))
    if age_ms is not None:
        await world.snapshot(ts=FAKE_NOW_MS - age_ms)
    assert await _rejection(world) is not None
    assert await stand.codes() == [("entry_blocks", "EQUITY_SNAPSHOT_STALE")]


async def test_parity_instrument_and_its_pause_is_not_repeated(stand: Stand) -> None:
    world = stand.world
    async with world.engine.begin() as conn:
        await conn.execute(instrument_upsert("demo", status="PreLaunch", updated_at_ms=FAKE_NOW_MS))
    try:
        assert await _rejection(world) is RiskReason.RISK_INSTRUMENT
        assert await stand.codes() == [("entry_blocks", "INSTRUMENT_NOT_TRADING")]
        await force_bot(world.engine, world.bot, status="PAUSED", pause_reasons=["INSTRUMENT_NOT_TRADING"])
        assert [s for s, _ in await stand.codes()] == ["bots"]
    finally:
        async with world.engine.begin() as conn:
            await conn.execute(instrument_upsert("demo", status="Trading", updated_at_ms=FAKE_NOW_MS))


@pytest.mark.parametrize("minutes", [240, None], ids=["240", "unknown"])
async def test_parity_funding_interval(stand: Stand, minutes: int | None) -> None:
    """T2.31: інтервал funding не 8 год або невідомий закриває вхід у gate — і видно причину на «Огляді»."""
    world = stand.world
    async with world.engine.begin() as conn:
        await conn.execute(
            instrument_upsert("demo", status="Trading", updated_at_ms=FAKE_NOW_MS, funding_interval_min=minutes)
        )
    try:
        assert await _rejection(world) is RiskReason.RISK_INSTRUMENT
        assert await stand.codes() == [("entry_blocks", "INSTRUMENT_FUNDING_INTERVAL")]
    finally:
        async with world.engine.begin() as conn:
            await conn.execute(instrument_upsert("demo", status="Trading", updated_at_ms=FAKE_NOW_MS))


async def test_parity_rejected_rules(stand: Stand, fake_clock: FakeClock) -> None:
    """T3.14: біржа відхилила ордер через правила — вхід чекає нового читання, і це видно на «Огляді»."""
    world = stand.world
    async with restored_rules(world.engine):
        await rejected_exit(world.sessions, world.fake, account=world.account, bot=world.bot, host_id=HOST)
        assert await _rejection(world) is RiskReason.RISK_INSTRUMENT
        assert await stand.codes() == [("entry_blocks", "INSTRUMENT_RULES_REJECTED")]


async def test_parity_open_gap(stand: Stand) -> None:
    world = stand.world
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(DataGap).values(
                source="open_interest",
                exchange="bybit",
                symbol=SYMBOL,
                timeframe="1h",
                from_ms=FAKE_NOW_MS - 3 * HOUR,
                to_ms=FAKE_NOW_MS - 2 * HOUR,
                detected_at_ms=FAKE_NOW_MS - HOUR,
            )
        )
    assert await _rejection(world) is RiskReason.RISK_DATA_GAP
    assert await stand.codes() == [("entry_gaps", "open_interest")]


async def test_parity_corrupted_and_missing_risk_config(stand: Stand) -> None:
    world = stand.world
    async with owner_begin(world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        await conn.execute(
            update(RiskConfigRow).where(RiskConfigRow.account_id == world.account).values(params={"bogus": "1"})
        )
    assert await _rejection(world) is not None
    assert await stand.codes() == [("risk", "RISK_CONFIG_INVALID")]
    # Екран «Ризики» бачить стабільний код, а збереження — лише з підтвердженням (`app/api/risk.py`, рішення 0079).
    assert await _risk_config_statuses(world) == (409, 403)
    async with owner_begin(world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        await conn.execute(delete(RiskConfigRow).where(RiskConfigRow.account_id == world.account))
    assert await stand.codes() == [("risk", "RISK_CONFIG")]


async def _risk_config_statuses(world: World) -> tuple[int, int]:
    app = make_app(settings=make_settings(host_id=HOST), sessions=world.sessions)
    path = f"/risk/accounts/{world.account}/config"
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url=BASE_URL) as client:
        read = await client.get(path, headers=AUTH)
        saved = await client.put(path, headers={**AUTH, "Idempotency-Key": str(uuid.uuid4())}, json=BASE)
    return read.status_code, saved.status_code


async def test_missing_system_state_is_critical(stand: Stand) -> None:
    async with owner_begin(stand.world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        await conn.execute(delete(SystemState).where(SystemState.account_id == stand.world.account))
    items = (await stand.get())["items"]
    assert ("risk", "SYSTEM_STATE_MISSING", "CRITICAL") in [(i["source"], i["code"], i["severity"]) for i in items]


async def test_halted_and_an_active_emergency_stop(stand: Stand) -> None:
    world = stand.world
    await world.halt()
    assert await _rejection(world) is RiskReason.RISK_HALTED
    assert await stand.codes() == [("risk", "HALTED")]


# ------------------------------------------------------------------ боти й ордери


async def test_stopped_bot_gives_only_the_two_dangerous_pauses(stand: Stand) -> None:
    world = stand.world
    # Даних, моделі й звірки зупинений бот теж не потребує.
    await _candle(world.engine, FAKE_NOW_MS - 100 * HOUR)
    await world.set_state(last_reconcile_at_ms=None)
    await force_bot(world.engine, world.bot, status="STOPPED", pause_reasons=["DRIFT"], model_version=None)
    assert await stand.codes() == []
    await force_bot(world.engine, world.bot, pause_reasons=["DRIFT", "UNKNOWN_POSITION"])
    assert await stand.codes() == [("bots", "UNKNOWN_POSITION")]


async def test_running_bot_without_a_model_makes_the_gap_check_impossible(stand: Stand) -> None:
    await force_bot(stand.world.engine, stand.world.bot, status="ERROR", model_version=None)
    body = await stand.get()
    assert [(row["source"], row["reason"]) for row in body["sources"] if not row["checked"]] == [
        ("entry_gaps", "gap_check_failed")
    ]
    assert body["all_clear"] is False
    assert [i["code"] for i in body["items"]] == ["ERROR"]


async def test_unknown_and_stuck_submissions(stand: Stand) -> None:
    world = stand.world
    limit = make_settings().unknown_escalation_s * 1000
    async with world.engine.begin() as conn:
        common = {"origin": "MANUAL_TEST", "reduce_only": False}
        fresh = await make_order(conn, world.account, "demo", world.bot, state="SUBMITTING", **common)
        stuck = await make_order(conn, world.account, "demo", world.bot, state="SUBMITTING", **common)
        unknown = await make_order(conn, world.account, "demo", world.bot, state="SUBMISSION_UNKNOWN", **common)
    async with owner_begin(world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        for order, updated in ((fresh, FAKE_NOW_MS - limit), (stuck, FAKE_NOW_MS - limit - 1), (unknown, FAKE_NOW_MS)):
            await conn.execute(
                text("UPDATE orders SET updated_at_ms = :at WHERE id = :id"), {"at": updated, "id": order}
            )
    items = [i for i in (await stand.get())["items"] if i["source"] == "orders"]
    assert {(i["code"], i["object"]["id"]) for i in items} == {
        ("SUBMITTING", str(stuck)),
        ("SUBMISSION_UNKNOWN", str(unknown)),
    }


# ------------------------------------------------------------------ стани, про які CRITICAL пишеться раз на серію


async def _position(world: World, **values: Any) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(insert(Position).values(position_values(world.bot, world.account, **values)))


async def _after_forgotten_alert(stand: Stand, clock: FakeClock, event: str) -> None:
    """CRITICAL події підтверджено, і він замовк: `active_critical` його вже не повертає (рев'ю GEN-253, п. A)."""
    center = AlertCenter(_NoSender(), repeat_s=300)
    alert_id = center.publish(Alert(Severity.CRITICAL, f"{event}|account_id={stand.world.account}", event))
    assert alert_id is not None
    assert center.acknowledge(alert_id)
    clock.advance(QUIET_INTERVALS * 300_000)
    assert center.active_critical() == ()
    stand.alerts = center


class _NoSender:
    async def send_message(self, text: str, *, buttons: object = ()) -> int:
        raise AssertionError("доставка тут не йде")


async def _critical(stand: Stand, source: str) -> list[tuple[str, str]]:
    return [(i["code"], i["severity"]) for i in (await stand.get())["items"] if i["source"] == source]


async def test_overdue_position_stays_after_its_alert_is_acknowledged_and_forgotten(
    stand: Stand, fake_clock: FakeClock
) -> None:
    """`time_stop_rejected` пишеться раз на серію, а позиція далі висить довше за `max_hold_bars`."""
    await _position(stand.world, opened_at_ms=FAKE_NOW_MS - 5 * HOUR, max_hold_bars=3)
    await _after_forgotten_alert(stand, fake_clock, "time_stop_rejected")
    body = await stand.get()
    item = next(i for i in body["items"] if i["source"] == "positions")
    assert (item["code"], item["severity"], item["object"]["symbol"]) == ("TIME_STOP_OVERDUE", "CRITICAL", SYMBOL)
    assert body["all_clear"] is False


@pytest.mark.parametrize(("late_ms", "overdue"), [(0, False), (SETTLE_GRACE_MS - 1, False), (SETTLE_GRACE_MS, True)])
async def test_normal_close_by_time_is_not_an_item(
    stand: Stand, fake_clock: FakeClock, late_ms: int, overdue: bool
) -> None:
    """Виконавець закриває за секунди після межі: хвилину пункту немає, далі позиція справді прострочена."""
    await _position(stand.world, opened_at_ms=FAKE_NOW_MS - 3 * HOUR, max_hold_bars=3)
    fake_clock.advance(late_ms)
    assert await _critical(stand, "positions") == ([("TIME_STOP_OVERDUE", "CRITICAL")] if overdue else [])


async def test_fresh_position_with_a_time_limit_is_not_an_item(stand: Stand) -> None:
    await _position(stand.world, opened_at_ms=FAKE_NOW_MS - 1, max_hold_bars=3)
    assert await _critical(stand, "positions") == []


async def test_position_whose_closing_time_cannot_be_computed(stand: Stand, fake_clock: FakeClock) -> None:
    """`time_stop_check_failed`: свічка входу в майбутньому — межу не порахувати, позиція не закриється за часом."""
    await _position(stand.world, opened_at_ms=FAKE_NOW_MS + 5 * HOUR, max_hold_bars=3)
    await _after_forgotten_alert(stand, fake_clock, "time_stop_check_failed")
    assert await _critical(stand, "positions") == [("TIME_STOP_UNKNOWN", "CRITICAL")]


async def test_position_of_a_signal_without_a_time_limit(stand: Stand) -> None:
    """`position_max_hold_bars_unknown`: у позиції із сигналом межі немає. Ручна позиція без сигналу — штатна."""
    world = stand.world
    await _position(world, max_hold_bars=None)
    assert await _critical(stand, "positions") == []
    signal = await world.signal(entry_ms=FAKE_NOW_MS - 5 * HOUR)
    async with world.engine.begin() as conn:
        await conn.execute(update(Position).where(Position.bot_id == world.bot).values(signal_id=signal))
    assert await _critical(stand, "positions") == [("TIME_STOP_UNKNOWN", "CRITICAL")]


async def _closed_trade(world: World, closed_at_ms: int) -> None:
    signal = await world.signal(entry_ms=closed_at_ms - closed_at_ms % HOUR - 5 * HOUR)
    await _position(
        world,
        status="CLOSED",
        qty=Decimal(0),
        signal_id=signal,
        realized_pnl=Decimal(1),
        opened_at_ms=closed_at_ms - HOUR,
        closed_at_ms=closed_at_ms,
    )


async def test_closed_trade_that_is_not_evaluated_blocks_entries_and_is_an_item(
    stand: Stand, fake_clock: FakeClock
) -> None:
    """`CORRIDOR_PENDING`: вхід заблоковано в циклі бота (`bot_loop._refusal`), решта джерел про це не знає."""
    await _closed_trade(stand.world, FAKE_NOW_MS - HOUR - 1)
    async with stand.world.sessions() as session:
        assert await has_unevaluated_trades(session, stand.world.bot)
    await _after_forgotten_alert(stand, fake_clock, "corridor_evaluation_failed")
    # Поруч — застарілі звірка й знімок капіталу: годинник пішов уперед, а їх ніхто не оновив.
    assert ("CORRIDOR_PENDING", "WARNING") in await _critical(stand, "entry_blocks")
    await force_bot(stand.world.engine, stand.world.bot, status="STOPPED")
    assert await _critical(stand, "entry_blocks") == []


@pytest.mark.parametrize(("late_ms", "pending"), [(0, False), (SETTLE_GRACE_MS, False), (SETTLE_GRACE_MS + 1, True)])
async def test_trade_waits_for_the_next_candle_without_an_item(
    stand: Stand, fake_clock: FakeClock, late_ms: int, pending: bool
) -> None:
    """Оцінка йде на найближчій закритій свічці, тож до неї (і хвилину після) неоцінена угода — штатний стан."""
    await _closed_trade(stand.world, FAKE_NOW_MS - HOUR + 1)
    fake_clock.advance(late_ms)
    assert (("CORRIDOR_PENDING", "WARNING") in await _critical(stand, "entry_blocks")) is pending


@pytest.mark.parametrize(("state", "age_ms", "stuck"), [("OPEN", 0, False), ("OPEN", 1, True), ("CANCELED", 1, False)])
async def test_entry_that_outlived_its_timeout(stand: Stand, state: str, age_ms: int, stuck: bool) -> None:
    """`entry_timeout_cancel_escalated` — раз на ордер; ордер живий на біржі довше за тайм-аут входу."""
    world = stand.world
    signal = await world.signal(entry_ms=FAKE_NOW_MS - 5 * HOUR)
    opened = FAKE_NOW_MS - make_settings().entry_timeout_s * 1000 - SETTLE_GRACE_MS - age_ms
    async with world.engine.begin() as conn:
        order = await make_order(conn, world.account, "demo", world.bot, signal_id=signal, state="OPEN")
        await conn.execute(
            insert(OrderEvent).values(
                order_id=order, from_state="SUBMITTING", to_state="OPEN", source="REST", ts_ms=opened
            )
        )
    async with owner_begin(world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        await conn.execute(text("UPDATE orders SET state = :s WHERE id = :id"), {"s": state, "id": order})
    assert await _critical(stand, "orders") == ([("ENTRY_NOT_CANCELLED", "CRITICAL")] if stuck else [])


@pytest.mark.parametrize("reduce_only", [False, True], ids=["entry", "exit"])
@pytest.mark.parametrize("state", ["OPEN", "PARTIALLY_FILLED", "PENDING_CANCEL"])
async def test_every_live_state_of_an_entry_counts_from_its_creation_without_an_open_event(
    stand: Stand, state: str, reduce_only: bool
) -> None:
    """Події `OPEN` немає — відлік від створення ордера. Вихід (`reduce_only`) тайм-ауту входу не має."""
    world = stand.world
    signal = await world.signal(entry_ms=FAKE_NOW_MS - 5 * HOUR)
    limit = make_settings().entry_timeout_s * 1000 + SETTLE_GRACE_MS
    async with world.engine.begin() as conn:
        order = await make_order(conn, world.account, "demo", world.bot, signal_id=signal, state="OPEN")
    for created, stuck in ((FAKE_NOW_MS - limit, False), (FAKE_NOW_MS - limit - 1, True)):
        async with owner_begin(world.engine) as conn:
            await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
            await conn.execute(
                text("UPDATE orders SET state = :s, created_at_ms = :c, reduce_only = :r WHERE id = :id"),
                {"s": state, "c": created, "r": reduce_only, "id": order},
            )
        expected = [("ENTRY_NOT_CANCELLED", "CRITICAL")] if stuck and not reduce_only else []
        assert await _critical(stand, "orders") == expected


# ------------------------------------------------------------------ заміна моделі, що не застосовується


SWAP = ("MODEL_SWAP_OVERDUE", "WARNING")


async def _pending(world: World, requested_ms: int) -> None:
    """Людина призначила боту іншу модель (`bot_control._write_swap`: рядок запиту й pending)."""
    async with world.engine.begin() as conn:
        target = await insert_model(conn)
        await conn.execute(
            insert(BotModelSwap).values(
                bot_id=world.bot,
                account_id=world.account,
                mode=world.mode,
                kind="SET",
                model_version=target,
                from_model_version=world.model,
                requested_at_ms=requested_ms,
            )
        )
    await force_bot(world.engine, world.bot, pending_model_version=target)


@pytest.mark.parametrize("event", ["model_swap_failed", "model_swap_stuck"])
async def test_swap_that_does_not_happen_stays_after_its_alert_is_forgotten(
    stand: Stand, fake_clock: FakeClock, event: str
) -> None:
    await _pending(stand.world, FAKE_NOW_MS - 10 * HOUR)
    await _after_forgotten_alert(stand, fake_clock, event)
    body = await stand.get()
    item = next(i for i in body["items"] if i["source"] == "bots")
    assert (item["code"], item["severity"]) == SWAP
    assert (item["object"]["symbol"], item["since_ms"]) == (SYMBOL, FAKE_NOW_MS - 10 * HOUR)
    assert body["all_clear"] is False


@pytest.mark.parametrize(("late_ms", "overdue"), [(0, False), (SETTLE_GRACE_MS, False), (SETTLE_GRACE_MS + 1, True)])
@pytest.mark.parametrize("requested_ms", [FAKE_NOW_MS - 2 * HOUR, FAKE_NOW_MS - HOUR - 1], ids=["on_close", "before"])
async def test_swap_has_two_candle_closes_before_it_is_an_item(
    stand: Stand, fake_clock: FakeClock, requested_ms: int, late_ms: int, overdue: bool
) -> None:
    """Заміна йде на закритті свічки: перша межа після запиту може відкластися штатно, друга — вже ні."""
    await _pending(stand.world, requested_ms)
    fake_clock.advance(late_ms)
    assert await _critical(stand, "bots") == ([SWAP] if overdue else [])


async def test_swap_waits_from_the_last_closed_trade_and_from_the_start_of_the_process(stand: Stand) -> None:
    """Під позицією модель не міняють, а без процесу міняти нікому: обидва випадки штатні. Угода — за сигналом до
    запиту (6 годин тому), хоч і відкрита після нього."""
    world = stand.world
    await _pending(world, FAKE_NOW_MS - 5 * HOUR)
    assert await _critical(stand, "bots") == [SWAP]
    stand.started_ms = FAKE_NOW_MS - HOUR
    assert await _critical(stand, "bots") == []
    stand.started_ms = FAKE_NOW_MS - 10 * HOUR
    await _closed_trade(world, FAKE_NOW_MS - HOUR)
    assert await _critical(stand, "bots") == []


async def _trade(world: World, entry_ms: int, *, closed_at_ms: int | None = None, linked: bool = True) -> None:
    """Угода бота за сигналом межі `entry_ms`: відкрита або закрита в `closed_at_ms`."""
    signal = await world.signal(entry_ms=entry_ms) if linked else None
    values: dict[str, Any] = {"signal_id": signal, "opened_at_ms": entry_ms + 1_000}
    if closed_at_ms is not None:
        values |= {"status": "CLOSED", "qty": Decimal(0), "realized_pnl": Decimal(1), "closed_at_ms": closed_at_ms}
    await _position(world, **values)


@pytest.mark.parametrize("status", ["RUNNING", "PAUSED"])
@pytest.mark.parametrize("closed_at_ms", [None, FAKE_NOW_MS - 1], ids=["open", "just-closed"])
async def test_trade_on_the_old_model_after_the_request_is_an_item_at_once(
    stand: Stand, closed_at_ms: int | None, status: str
) -> None:
    """Заміна йде перед входом того самого проходу, тож угода за пізнішим сигналом — на старій моделі. Бот, що торгує
    часто, двох вільних свічок не має ніколи. Перезапуск процесу цього доказу не стирає."""
    world = stand.world
    stand.started_ms = FAKE_NOW_MS - 1
    await _pending(world, FAKE_NOW_MS - 3 * HOUR - HOUR // 2)
    assert await _critical(stand, "bots") == []
    await _trade(world, FAKE_NOW_MS - 3 * HOUR, closed_at_ms=closed_at_ms)
    reasons = ["MANUAL"] if status == "PAUSED" else []
    await force_bot(world.engine, world.bot, status=status, pause_reasons=reasons)
    assert SWAP in await _critical(stand, "bots")


@pytest.mark.parametrize(
    ("ahead_ms", "missed"), [(-1, False), (0, False), (SETTLE_GRACE_MS, False), (SETTLE_GRACE_MS + 1, True)]
)
async def test_request_just_before_the_boundary_does_not_blame_the_trade_of_that_boundary(
    stand: Stand, ahead_ms: int, missed: bool
) -> None:
    """`requested_at_ms` — початок команди, а pending видно лише з її коміту (між ними читаються файли моделі): прохід
    цієї межі міг штатно його не побачити, і пункт висів би до кінця угоди. `-1` — запит уже після межі."""
    entry = FAKE_NOW_MS - 3 * HOUR
    await _pending(stand.world, entry - ahead_ms)
    await _trade(stand.world, entry)
    assert await _critical(stand, "bots") == ([SWAP] if missed else [])


async def test_only_a_trade_by_a_signal_after_the_request_proves_the_missed_swap(stand: Stand) -> None:
    """Лімітний вхід, поставлений до запиту, виконується й пізніше; позиція без сигналу про модель не каже нічого."""
    world = stand.world
    await _pending(world, FAKE_NOW_MS - 3 * HOUR - HOUR // 2)
    await _trade(world, FAKE_NOW_MS - HOUR, closed_at_ms=FAKE_NOW_MS - 2, linked=False)
    signal = await world.signal(entry_ms=FAKE_NOW_MS - 4 * HOUR)
    await _position(world, signal_id=signal, opened_at_ms=FAKE_NOW_MS - 3 * HOUR + 1_000)
    assert await _critical(stand, "bots") == []


async def test_applied_or_newer_swap_is_not_blamed_for_an_earlier_trade(stand: Stand) -> None:
    world = stand.world
    await _pending(world, FAKE_NOW_MS - 10 * HOUR)
    await _trade(world, FAKE_NOW_MS - 3 * HOUR)
    assert await _critical(stand, "bots") == [SWAP]
    await _pending(world, FAKE_NOW_MS - 2 * HOUR)  # людина призначила ще іншу модель: відлік — від нового запиту
    assert await _critical(stand, "bots") == []
    await force_bot(world.engine, world.bot, pending_model_version=None)  # `write_model_swap` очищає pending
    assert await _critical(stand, "bots") == []


async def test_trade_of_another_bot_proves_nothing(stand: Stand) -> None:
    world = stand.world
    await _pending(world, FAKE_NOW_MS - 3 * HOUR - HOUR // 2)
    stand.started_ms = FAKE_NOW_MS - 1
    other = await world.add_bot("ETH/USDT:USDT")
    signal = await world.signal(bot=other, entry_ms=FAKE_NOW_MS - 3 * HOUR)
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(Position).values(position_values(other, world.account, symbol="ETH/USDT:USDT", signal_id=signal))
        )
    assert SWAP not in await _critical(stand, "bots")


async def test_bot_that_has_just_left_reconciling_shows_a_long_pending_swap_at_once(stand: Stand) -> None:
    """Під час звірки модель не міняють. Окремого відліку від її кінця немає (часу переходу БД не зберігає): пункт
    видно одразу, до найближчого закриття свічки він може виявитися передчасним."""
    world = stand.world
    await _pending(world, FAKE_NOW_MS - 10 * HOUR)
    await force_bot(world.engine, world.bot, status="RECONCILING")
    assert SWAP not in await _critical(stand, "bots")
    await force_bot(world.engine, world.bot, status="RUNNING")
    assert await _critical(stand, "bots") == [SWAP]


@pytest.mark.parametrize("status", ["RUNNING", "PAUSED", "STARTING", "RECONCILING", "ERROR", "EMERGENCY_STOP"])
async def test_swap_is_expected_only_from_a_working_bot(stand: Stand, status: str) -> None:
    await _pending(stand.world, FAKE_NOW_MS - 10 * HOUR)
    reasons = ["MANUAL"] if status == "PAUSED" else []
    await force_bot(stand.world.engine, stand.world.bot, status=status, pause_reasons=reasons)
    assert (SWAP in await _critical(stand, "bots")) is (status in ("RUNNING", "PAUSED"))


@pytest.mark.parametrize("state", [None, *ORDER_STATES])
@pytest.mark.parametrize("reduce_only", [False, True], ids=["entry", "exit"])
@pytest.mark.parametrize("filled", ["0", "0.010"])
async def test_parity_with_what_the_swap_procedure_waits_for(
    stand: Stand, state: str | None, reduce_only: bool, filled: str
) -> None:
    """Що відкладає процедуру (`ModelSwap._db_blocker`), те гасить і пункт. `None` — відкрита позиція."""
    world = stand.world
    await _pending(world, FAKE_NOW_MS - 10 * HOUR)
    if state is None:
        await _position(world)
    else:
        signal = await world.signal(entry_ms=FAKE_NOW_MS - 5 * HOUR)
        async with world.engine.begin() as conn:
            order = await make_order(conn, world.account, "demo", world.bot, signal_id=signal, state="OPEN")
        async with owner_begin(world.engine) as conn:
            await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
            await conn.execute(
                text("UPDATE orders SET state = :s, reduce_only = :r, filled_qty = :f WHERE id = :id"),
                {"s": state, "r": reduce_only, "f": Decimal(filled), "id": order},
            )
    procedure: Any = SimpleNamespace(_bot_id=world.bot)
    async with world.sessions() as session:
        blocker = await ModelSwap._db_blocker(procedure, session, allow_cancellable=False)
    assert (SWAP in await _critical(stand, "bots")) is (blocker is None)


async def test_stale_reconcile_with_a_position_of_a_stopped_bot(stand: Stand) -> None:
    """`reconcile_escalated` — раз на серію: позиція є, звірки немає, а працюючих ботів на акаунті немає."""
    world = stand.world
    await force_bot(world.engine, world.bot, status="STOPPED")
    await world.set_state(last_reconcile_at_ms=FAKE_NOW_MS - 60_001)
    assert await _critical(stand, "entry_blocks") == []
    async with owner_begin(world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        await conn.execute(insert(Position).values(position_values(world.bot, world.account)))
    assert await _critical(stand, "entry_blocks") == [("RECONCILE_STALE", "WARNING")]


# ------------------------------------------------------------------ чужі акаунти


@pytest.mark.parametrize("mode", ["demo", "live"])
async def test_state_of_a_foreign_account_is_not_shown(stand: Stand, mode: str) -> None:
    world = stand.world
    async with world.engine.begin() as conn:
        foreign = await make_account(conn, mode, host_id="zz")
        bot = await make_bot(conn, foreign, mode, status="STOPPED")
        await conn.execute(
            insert(Position).values(
                position_values(
                    bot, foreign, mode=mode, protection_status="ENTRY_FILLED_UNPROTECTED", unprotected_since_ms=1
                )
            )
        )
    await force_bot(world.engine, bot, status="ERROR", pause_reasons=["UNKNOWN_POSITION"])
    assert await stand.codes() == []


# ------------------------------------------------------------------ дані


@pytest.mark.parametrize(
    ("behind_h", "interval_s", "expected"),
    [(1, 600, []), (2, 600, []), (3, 600, ["DATA_DELAY"]), (3, 7200, [])],
    ids=["fresh", "just-closed", "hour-late", "long-interval"],
)
async def test_candle_delay_follows_the_backfill_interval(
    stand: Stand, behind_h: int, interval_s: int, expected: list[str]
) -> None:
    await _candle(stand.world.engine, FAKE_NOW_MS - behind_h * HOUR)
    stand.settings["backfill_interval_s"] = interval_s
    assert [code for source, code in await stand.codes() if source == "data_delay"] == expected


async def test_series_without_candles_and_testnet_symbol_that_is_not_backfilled(stand: Stand) -> None:
    world = stand.world
    async with owner_begin(world.engine) as conn:
        await conn.execute(delete(Candle).where(Candle.symbol == SYMBOL))
    assert await stand.codes() == [("data_delay", "DATA_MISSING")]
    # Той самий символ лише в Testnet-бота й поза RESEARCH_SYMBOLS: цей комп'ютер його не качає (рішення 0044).
    await force_bot(world.engine, world.bot, mode="testnet")
    defaults = make_settings().research_symbols
    assert SYMBOL in defaults
    stand.settings["research_symbols"] = tuple("ZZZ/USDT:USDT" if s == SYMBOL else s for s in defaults)
    codes = [code for source, code in await stand.codes() if source == "data_delay"]
    assert codes == []


# ------------------------------------------------------------------ задачі й процеси


async def _job(engine: AsyncEngine, status: str, finished: int | None, error: str | None, **kw: Any) -> None:
    values: dict[str, Any] = {
        "kind": "backfill_candles",
        "params": {},
        "status": status,
        "finished_at_ms": finished,
        "error": error,
    }
    values.update(kw)
    async with engine.begin() as conn:
        await conn.execute(insert(Job).values(values))


async def test_failed_jobs_of_the_last_day_are_grouped_and_a_later_success_does_not_hide_them(stand: Stand) -> None:
    engine, day = stand.world.engine, 86_400_000
    for age in (0, 5, day):
        await _job(engine, "FAILED", FAKE_NOW_MS - age, "STALE_HEARTBEAT", dedup_key="same")
    await _job(engine, "FAILED", FAKE_NOW_MS - day - 1, "OLD_ERROR")
    await _job(engine, "DONE", FAKE_NOW_MS, None, dedup_key="same")
    items = (await stand.get())["items"]
    assert [(i["code"], i["count"], i["object"]["name"]) for i in items] == [("STALE_HEARTBEAT", 3, "backfill_candles")]


async def test_queued_job_that_the_worker_does_not_know(stand: Stand) -> None:
    await _job(stand.world.engine, "QUEUED", None, None, kind="drift_check")
    assert await stand.codes() == [("processes", "QUEUED_UNKNOWN_KIND")]


async def test_stopped_worker_is_a_warning_and_the_collector_is_information(gate_engine: AsyncEngine) -> None:
    await _wipe(gate_engine)
    world = await build_world(gate_engine)
    stand = Stand(world, FakeTrading(assembled=frozenset({world.account})), {"host_id": HOST})
    items = [i for i in (await stand.get())["items"] if i["source"] == "processes"]
    assert [(i["code"], i["severity"]) for i in items] == [
        ("WORKER_NOT_RUNNING", "WARNING"),
        ("COLLECTOR_NOT_RUNNING", "INFO"),
    ]


async def test_response_has_no_connection_details(stand: Stand) -> None:
    raw = json.dumps(await stand.get())
    for secret in ("postgres", "5433", str(stand.world.engine.url.password)):
        assert secret not in raw
