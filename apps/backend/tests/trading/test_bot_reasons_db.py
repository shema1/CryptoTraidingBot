"""Ручне зняття причин паузи «лише вручну» і звірка drift зі стартом бота (T6.2 1/4; ТЗ §6.1, §5.7, §14; рішення
0049 п. 12).

- `release_pause_reason` знімає лише `DRIFT`, `MODEL_UNDERPERFORMS`, `UNKNOWN_POSITION`, `FOREIGN_HOST_ORDERS`; Live —
  з одноразовим свіжим підтвердженням людини, прив'язаним до бота, причини й версії рядка бота.
- `DRIFT` не знімається і бот не стартує, поки останній рядок `drift_checks` моделі має `paused` (серія триває).
- Щоденна перевірка drift і старт/зняття серіалізуються advisory-локом моделі: пауза, записана посеред старту, не
  губиться.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import insert, select, text, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine

from app.api.models import AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE, AUDIT_ACTION_BOT_START_LIVE
from app.core.clock import FakeClock, SystemClock, now_ms, use_clock
from app.jobs.drift import record_drift_check
from app.ml.drift import DriftMeasurement, FeatureDrift
from app.ml.models import DriftCheck
from app.trading.bot_control import LIVE_START_CONFIRM_MAX_AGE_MS, release_pause_reason
from app.trading.bot_status import MANUAL_RELEASE_REASONS
from app.trading.drift_guard import drift_lock_key
from app.trading.models import Bot
from tests.db.dbutil import make_engine
from tests.trading.test_bot_control_db import SETTINGS, World, _refused, _set_key_result, _world
from tests.trading.test_bot_model_db import _model, _rollback, _set, _set_previous, _swaps

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

DAY_MS = 86_400_000


@pytest.fixture(autouse=True)
def real_clock(fake_clock: FakeClock) -> Iterator[None]:
    """Свіжість підтвердження Live — за часом БД, тож годинник процесу справжній (як у `test_bot_control_db`)."""
    with use_clock(SystemClock()):
        yield


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(migrated_db)
    try:
        yield eng
    finally:
        await eng.dispose()


# --- зняття причини в БД (чиста функція `release_manual_reason` — `tests/trading/test_bot_status.py`) ---


async def _version(world: World) -> int:
    return int((await world.row()).version)


async def _release_audit(world: World, reason: str, version: int, **kw: Any) -> int:
    values: dict[str, Any] = {
        "action": AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE,
        "target": f"{reason}@{version}",
    }
    values.update(kw)
    return await world.audit(**values)


async def _release(world: World, reason: str, **kw: Any) -> Any:
    kw.setdefault("settings", SETTINGS)
    kw.setdefault("checked_since_ms", world.checked_since_ms)
    return await release_pause_reason(world.sessions, kw.pop("bot", world.bot), reason, **kw)


@pytest.mark.parametrize("reason", sorted(MANUAL_RELEASE_REASONS - {"DRIFT"}))
async def test_demo_release_without_confirmation_resumes_the_bot(engine: AsyncEngine, reason: str) -> None:
    world = await _world(engine, status="PAUSED", reasons=(reason,))
    change = await _release(world, reason)
    assert change is not None
    assert (change.status_before, change.status_after, change.reasons_after) == ("PAUSED", "RUNNING", ())
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("RUNNING", [])


async def test_release_keeps_the_pause_while_other_reasons_stand(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("UNKNOWN_POSITION", "COOLDOWN"))
    await _release(world, "UNKNOWN_POSITION")
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("PAUSED", ["COOLDOWN"])


async def test_release_on_a_stopped_bot_clears_the_leftover_reason(engine: AsyncEngine) -> None:
    world = await _world(engine, status="STOPPED")
    await world.sql(update(Bot).where(Bot.id == world.bot).values(pause_reasons=["FOREIGN_HOST_ORDERS"]))
    await _release(world, "FOREIGN_HOST_ORDERS")
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("STOPPED", [])


async def test_release_of_an_absent_reason_is_a_no_op(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("MANUAL",))
    before = await _version(world)
    assert await _release(world, "UNKNOWN_POSITION") is None
    assert await _version(world) == before


@pytest.mark.parametrize("reason", ["MANUAL", "DAILY_LOSS", "LEVERAGE_MISMATCH", "NOPE"])
async def test_release_refuses_reasons_that_are_not_manual_only(engine: AsyncEngine, reason: str) -> None:
    world = await _world(engine, status="PAUSED", reasons=("MANUAL",))
    refused = await _refused(_release(world, reason))
    assert refused.reason == "reason_not_releasable"
    assert list((await world.row()).pause_reasons) == ["MANUAL"]


async def test_release_of_an_unknown_bot_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine)
    refused = await _refused(_release(world, "UNKNOWN_POSITION", bot=uuid.uuid4()))
    assert refused.reason == "bot_not_found"


async def test_release_to_running_is_refused_while_the_account_is_blocked(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("UNKNOWN_POSITION",))
    refused = await _refused(_release(world, "UNKNOWN_POSITION", checked_since_ms=now_ms() + 60_000))
    assert refused.reason == "trading_blocked"
    assert list((await world.row()).pause_reasons) == ["UNKNOWN_POSITION"]


async def test_release_to_running_is_refused_while_the_key_lacks_a_trade_permission(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("UNKNOWN_POSITION",))
    await _set_key_result(world, "TRADE_PERMISSION_MISSING")
    refused = await _refused(_release(world, "UNKNOWN_POSITION"))
    assert refused.reason == "trading_blocked"
    assert refused.details["block"] == "KEY_CHECK"
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("PAUSED", ["UNKNOWN_POSITION"])


async def test_live_release_requires_a_confirmation(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="PAUSED", reasons=("UNKNOWN_POSITION",))
    refused = await _refused(_release(world, "UNKNOWN_POSITION"))
    assert refused.reason == "confirmation_required"
    assert list((await world.row()).pause_reasons) == ["UNKNOWN_POSITION"]


async def test_live_release_with_a_fresh_confirmation_resumes(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="PAUSED", reasons=("UNKNOWN_POSITION",))
    audit = await _release_audit(world, "UNKNOWN_POSITION", await _version(world))
    change = await _release(world, "UNKNOWN_POSITION", confirm_audit_id=audit)
    assert change is not None
    assert change.status_after == "RUNNING"


@pytest.mark.parametrize(
    "case", ["other_action", "not_confirmed", "other_bot", "other_account", "other_reason", "stale_version", "old"]
)
async def test_live_release_with_a_wrong_confirmation_is_refused(engine: AsyncEngine, case: str) -> None:
    world = await _world(engine, mode="live", status="PAUSED", reasons=("UNKNOWN_POSITION",))
    other = await _world(engine, mode="demo")
    version = await _version(world)
    cases: dict[str, dict[str, Any]] = {
        "other_action": {"action": AUDIT_ACTION_BOT_START_LIVE},
        "not_confirmed": {"confirmed": False},
        "other_bot": {"bot_id": other.bot},
        "other_account": {"account_id": other.account},
        "other_reason": {"target": f"FOREIGN_HOST_ORDERS@{version}"},
        "stale_version": {"target": f"UNKNOWN_POSITION@{version - 1}"},
        "old": {"ts_ms": now_ms() - LIVE_START_CONFIRM_MAX_AGE_MS - 1_000},
    }
    overrides = cases[case]
    audit = await _release_audit(world, "UNKNOWN_POSITION", version, **overrides)
    refused = await _refused(_release(world, "UNKNOWN_POSITION", confirm_audit_id=audit))
    assert refused.reason == "confirmation_rejected"
    assert list((await world.row()).pause_reasons) == ["UNKNOWN_POSITION"]


async def test_live_release_confirmation_is_single_use(engine: AsyncEngine) -> None:
    """Підтвердження прив'язане до версії рядка бота: після зняття версія інша, і повторно воно не діє."""
    world = await _world(engine, mode="live", status="PAUSED", reasons=("UNKNOWN_POSITION",))
    audit = await _release_audit(world, "UNKNOWN_POSITION", await _version(world))
    await _release(world, "UNKNOWN_POSITION", confirm_audit_id=audit)
    await world.sql(update(Bot).where(Bot.id == world.bot).values(status="PAUSED", pause_reasons=["UNKNOWN_POSITION"]))
    refused = await _refused(_release(world, "UNKNOWN_POSITION", confirm_audit_id=audit))
    assert refused.reason == "confirmation_rejected"


async def test_demo_release_rejects_a_passed_foreign_confirmation(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("UNKNOWN_POSITION",))
    audit = await _release_audit(world, "UNKNOWN_POSITION", await _version(world), confirmed=False)
    refused = await _refused(_release(world, "UNKNOWN_POSITION", confirm_audit_id=audit))
    assert refused.reason == "confirmation_rejected"


# --- drift: зняття `DRIFT` і старт ---


async def _drift_check(
    world: World, *, day: int, paused: bool, breach: bool | None = None, model: str | None = None
) -> None:
    breach = paused if breach is None else breach
    await world.sql(
        insert(DriftCheck).values(
            model_version=model or world.model,
            day_ms=day * DAY_MS,
            outcome="MEASURED",
            reason=None,
            max_psi=Decimal("0.4") if breach else Decimal("0.01"),
            breach=breach,
            breach_streak=3 if breach else 0,
            paused=paused,
            details={"pause_cause": "BREACH_STREAK"} if paused else {},
            checked_at_ms=now_ms(),
        )
    )


async def test_drift_is_not_released_while_the_latest_check_paused_the_model(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("DRIFT",))
    await _drift_check(world, day=20_000, paused=True)
    refused = await _refused(_release(world, "DRIFT"))
    assert refused.reason == "drift_paused"
    assert refused.details["pause_cause"] == "BREACH_STREAK"
    assert list((await world.row()).pause_reasons) == ["DRIFT"]


async def test_drift_is_released_once_a_later_check_did_not_pause(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("DRIFT",))
    await _drift_check(world, day=20_000, paused=True)
    await _drift_check(world, day=20_001, paused=False)
    change = await _release(world, "DRIFT")
    assert change is not None
    assert change.status_after == "RUNNING"


async def test_start_is_refused_while_the_latest_drift_check_paused_the_model(engine: AsyncEngine) -> None:
    world = await _world(engine)
    await _drift_check(world, day=20_000, paused=True)
    refused = await _refused(world.start())
    assert refused.reason == "drift_paused"
    assert (await world.row()).status == "STOPPED"
    assert await world.starts() == []


async def test_start_goes_once_a_later_drift_check_did_not_pause(engine: AsyncEngine) -> None:
    world = await _world(engine)
    await _drift_check(world, day=20_000, paused=True)
    await _drift_check(world, day=20_001, paused=False)
    started = await world.start()
    assert started.change.status_after == "STARTING"


@pytest.mark.parametrize("command", ["set", "rollback"])
async def test_pending_to_a_drift_paused_model_is_refused(engine: AsyncEngine, command: str) -> None:
    """Рев'ю T6.2: модель на паузі drift не стає моделлю бота і через pending (інакше `MODEL_SWAP` обходив би п. 12
    рішення 0049 — щоденна перевірка ставить `DRIFT` лише ботам, у яких модель уже чинна)."""
    world = await _world(engine, status="RUNNING")
    target = await _model(world)
    if command == "rollback":
        await _set_previous(world, target)
    swaps_before = await _swaps(world)
    await _drift_check(world, day=20_000, paused=True, model=target)
    refused = await _refused(_set(world, target) if command == "set" else _rollback(world))
    assert refused.reason == "drift_paused"
    assert refused.details["pause_cause"] == "BREACH_STREAK"
    async with engine.connect() as conn:
        assert await conn.scalar(select(Bot.pending_model_version).where(Bot.id == world.bot)) is None
    assert await _swaps(world) == swaps_before
    await _drift_check(world, day=20_001, paused=False, model=target)
    change = await (_set(world, target) if command == "set" else _rollback(world))
    assert change.model_version == target


async def _wait_for_advisory_waiter(engine: AsyncEngine, count: int = 1) -> None:
    """Чекати, доки `count` інших сесій стануть у чергу на advisory-лок (без `sleep` як синхронізації: перевірка
    стану)."""
    for _ in range(500):
        async with engine.connect() as conn:
            # `pg_locks` — на весь кластер: лише ця БД (паралельні воркери pytest мають власні БД).
            waiting = await conn.scalar(
                text(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
                    " AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
                )
            )
        if waiting and waiting >= count:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("ніхто не чекає на advisory-лок моделі")


@pytest.mark.parametrize("command", ["start", "release", "pending"])
async def test_a_drift_pause_committed_during_the_command_is_not_lost(engine: AsyncEngine, command: str) -> None:
    """Щоденна перевірка тримає advisory-лок моделі (`drift_lock_key`) від рядка `drift_checks` до паузи ботів;
    старт, зняття `DRIFT` і запит pending (лок цільової моделі) беруть той самий лок і після нього перечитують
    останній рядок."""
    model: str
    if command == "start":
        world = await _world(engine)
        model = world.model
    elif command == "release":
        world = await _world(engine, status="PAUSED", reasons=("DRIFT",))
        model = world.model
    else:
        world = await _world(engine, status="RUNNING")
        model = await _model(world)
    async with engine.connect() as holder:
        tx = await holder.begin()
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": drift_lock_key(model)}
        )
        if command == "start":
            task = asyncio.create_task(world.start())
        elif command == "release":
            task = asyncio.create_task(_release(world, "DRIFT"))
        else:
            task = asyncio.create_task(_set(world, model))
        await _wait_for_advisory_waiter(engine)
        await holder.execute(
            insert(DriftCheck).values(
                model_version=model,
                day_ms=20_000 * DAY_MS,
                outcome="MEASURED",
                max_psi=Decimal("0.4"),
                breach=True,
                breach_streak=3,
                paused=True,
                details={"pause_cause": "BREACH_STREAK"},
                checked_at_ms=now_ms(),
            )
        )
        await tx.commit()
    refused = await _refused(task)
    assert refused.reason == "drift_paused"
    row = await world.row()
    if command == "start":
        assert row.status == "STOPPED"
    elif command == "release":
        assert list(row.pause_reasons) == ["DRIFT"]
    else:
        assert await _swaps(world) == []
        async with engine.connect() as conn:
            assert await conn.scalar(select(Bot.pending_model_version).where(Bot.id == world.bot)) is None


async def test_a_bot_started_while_the_daily_check_waits_is_paused_by_it(engine: AsyncEngine) -> None:
    """Зворотна гонка (рев'ю T6.2): старт закомітився під локом моделі, поки щоденна перевірка, що доводить серію до
    паузи, чекала на той самий лок. Після нього перевірка читає ботів заново й ставить `DRIFT` уже стартованому боту.
    Черга advisory-локу — FIFO: старт став у неї першим."""
    world = await _world(engine)
    # Остання виміряна перевірка — порушення з серією 2: наступне порушення доводить серію до паузи.
    await world.sql(
        insert(DriftCheck).values(
            model_version=world.model,
            day_ms=20_000 * DAY_MS,
            outcome="MEASURED",
            max_psi=Decimal("0.4"),
            breach=True,
            breach_streak=2,
            paused=False,
            details={},
            checked_at_ms=now_ms(),
        )
    )
    async with engine.connect() as holder:
        tx = await holder.begin()
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": drift_lock_key(world.model)}
        )
        start = asyncio.create_task(world.start())
        await _wait_for_advisory_waiter(engine)
        check = asyncio.create_task(
            record_drift_check(
                world.sessions,
                model_version=world.model,
                day_ms=20_001 * DAY_MS,
                measurement=_breach(),
                now_ms_value=now_ms(),
            )
        )
        await _wait_for_advisory_waiter(engine, count=2)
        await tx.rollback()
    started = await start
    assert started.change.status_after == "STARTING"
    result = await check
    assert (result.recorded, result.paused, result.paused_bots) == (True, True, (world.bot,))
    assert "DRIFT" in list((await world.row()).pause_reasons)


def _breach() -> DriftMeasurement:
    """Вимір із порушенням: одна ключова фіча з PSI вище порогу 0.25."""
    feature = FeatureDrift("atr_pct", 5.0, Decimal("0.4"), 10, Decimal("0.1"), Decimal("0.25"), Decimal("8.283089"))
    return DriftMeasurement(
        "MEASURED", None, (feature,), 800, 720, (0, 1), (20_000 * DAY_MS, 20_001 * DAY_MS), null_windows=61
    )


async def test_the_daily_drift_check_takes_the_model_lock(engine: AsyncEngine) -> None:
    """`record_drift_check` бере той самий лок: поки його тримає інша сесія, запис перевірки чекає."""
    world = await _world(engine, status="RUNNING")
    sessions = world.sessions
    measurement = DriftMeasurement(
        outcome="UNMEASURABLE",
        reason="current_rows",
        features=(),
        reference_rows=0,
        current_rows=0,
        reference_ms=(0, 0),
        current_ms=(0, 0),
    )
    async with engine.connect() as holder:
        tx = await holder.begin()
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": drift_lock_key(world.model)}
        )
        task = asyncio.create_task(
            record_drift_check(
                sessions,
                model_version=world.model,
                day_ms=20_002 * DAY_MS,
                measurement=measurement,
                now_ms_value=now_ms(),
            )
        )
        await _wait_for_advisory_waiter(engine)
        assert not task.done()
        await tx.rollback()
    result = await task
    assert result.recorded is True
    async with engine.connect() as conn:
        assert await conn.scalar(select(DriftCheck.id).where(DriftCheck.model_version == world.model)) is not None
