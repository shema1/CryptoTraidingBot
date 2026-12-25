"""`GET /system/attention` на справжній БД (T6.17): штатний стан, межі «своїх» акаунтів, однаковість із `RiskGate`.

Світ — той самий, що в тестах gate (`tests/risk/gate_world.py`): стан за замовчуванням дозволяє вхід, тож кожен тест
ламає рівно одну умову й перевіряє обидва боки: gate відмовив — пункт є.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import delete, insert, text, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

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
from app.risk.gate import EntryRejection
from app.risk.models import EquitySnapshot, SystemState
from app.risk.models import RiskConfig as RiskConfigRow
from app.risk.reasons import RiskReason
from app.trading.models import Position
from tests.api.fakes import AUTH, BASE_URL, FakeAlerts, FakeKeyStatuses, FakeTrading, make_app, make_settings
from tests.db.dbutil import owner_begin
from tests.db.factories import make_account, make_bot, make_order, position_values
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.risk.gate_world import World, build_world, force_bot, gate_engine, instrument_upsert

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

    async def get(self) -> dict[str, Any]:
        # Транзакції лише для читання (М8): будь-який запис зробив би джерело `db_error`.
        read_only = self.world.engine.execution_options(postgresql_readonly=True)
        app = make_app(
            settings=make_settings(**self.settings),
            sessions=async_sessionmaker(read_only, expire_on_commit=False),
            trading=self.trading,
            alerts=FakeAlerts(),
            key_statuses=FakeKeyStatuses(),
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
    assert await stand.codes() == [("risk", "RISK_CONFIG")]
    async with owner_begin(world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        await conn.execute(delete(RiskConfigRow).where(RiskConfigRow.account_id == world.account))
    assert await stand.codes() == [("risk", "RISK_CONFIG")]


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
