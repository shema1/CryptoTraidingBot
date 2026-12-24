"""Бот із механічним артефактом (T5.18, рішення 0065, ТЗ §13): Demo і Testnet торгують, Live відмовляє завжди.

Рубежі Live перевіряються окремо: гард БД не дає Live-боту такої моделі, тож для рубежів коду стан записується повз
тригери (`force_bot`), а для наступного рубежу попередній вимикається. Мережі й ключів немає: біржа —
`FakeExchangeAdapter`, усе, крім меж процесу, — справжнє.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import select, text, update
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

import app.ml.artifacts as artifacts
from app.api.models import AUDIT_ACTION_BOT_MODEL_SWAP_LIVE
from app.core.clock import FakeClock, SystemClock, use_clock
from app.exchange.types import PositionSide
from app.ml.artifacts import GitState, create_mechanical_model, load_registered_model
from app.ml.features import feature_columns
from app.ml.models import ModelArtifact
from app.ml.strategy import EMA_CROSS
from app.risk.models import SystemState
from app.risk.reasons import RiskReason
from app.trading import bot_control
from app.trading.bot_loop import LoadedBotModel
from app.trading.models import Bot, BotModelSwap
from tests.db.dbutil import make_engine, owner_begin
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL, make_fake
from tests.risk.gate_world import (
    StubClock,
    StubLock,
    StubProtection,
    StubStream,
    build_world,
    force_bot,
    insert_model,
    instrument_upsert,
    risk_limits,
)
from tests.risk.gate_world import World as GateWorld
from tests.risk.test_gate_db import admitted, rejected
from tests.trading.test_bot_control_db import HOST, World, _loaded, _refused, _world
from tests.trading.test_bot_loop import Harness, StubModel, T, _candle

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(migrated_db)
    try:
        yield eng
    finally:
        await eng.dispose()


@pytest.fixture
def real_clock(fake_clock: FakeClock) -> Iterator[None]:
    """Свіжість підтвердження Live тригер БД рахує за часом БД, тож годинник процесу — справжній (як у роботі)."""
    with use_clock(SystemClock()):
        yield


async def _passes(*_args: Any, **_kwargs: Any) -> None:
    """Вимкнений рубіж: дійти до наступного."""


@asynccontextmanager
async def _guard_off(engine: AsyncEngine, off: bool) -> AsyncIterator[None]:
    """Вимкнути гард БД: `UPDATE bots` у записі йде раніше за повторну перевірку коду, і тригер її випередив би."""
    if not off:
        yield
        return
    async with owner_begin(engine) as conn:
        await conn.execute(text("ALTER TABLE bots DISABLE TRIGGER trg_bots_mechanical_guard"))
    try:
        yield
    finally:
        async with owner_begin(engine) as conn:
            await conn.execute(text("ALTER TABLE bots ENABLE TRIGGER trg_bots_mechanical_guard"))


async def _mechanical(engine: AsyncEngine) -> str:
    async with engine.begin() as conn:
        return await insert_model(conn, status="MECHANICAL")


async def _models(engine: AsyncEngine, bot: uuid.UUID) -> Any:
    async with engine.connect() as conn:
        return (
            await conn.execute(select(Bot.status, Bot.model_version, Bot.pending_model_version).where(Bot.id == bot))
        ).one()


# --- Demo і Testnet: від артефакту до допуску RiskGate ---


@pytest.mark.parametrize("mode", ["demo", "testnet"])
async def test_created_artifact_starts_the_bot_and_its_signal_is_admitted(
    engine: AsyncEngine, real_clock: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Справжній каталог артефакту, справжнє завантаження (файли = БД), старт, рішення моделі й допуск gate."""
    monkeypatch.setattr(artifacts, "read_git_state", lambda _root: GitState(commit="a1b2c3d", dirty=False))
    world = await _world(engine, mode=mode)
    version = await create_mechanical_model(world.sessions, spec=EMA_CROSS, trade_symbol=SYMBOL, root=tmp_path)
    await world.sql(update(Bot).where(Bot.id == world.bot).values(model_version=version))

    started = await world.start(model_loader=load_registered_model)
    assert started.change.status_after == "STARTING"
    assert await world.starts() == [(mode, version, None)]
    await world.sql(update(Bot).where(Bot.id == world.bot).values(status="RUNNING"))

    async with world.sessions() as session:
        model = LoadedBotModel(await load_registered_model(session, version), mode=mode)
    assert (model.mechanical, model.sources, model.horizon_bars) == (True, frozenset(), 24)

    with use_clock(FakeClock(FAKE_NOW_MS)):
        gate = GateWorld(
            engine=engine,
            sessions=world.sessions,
            fake=make_fake(wallet_balance="10000"),
            account=world.account,
            bot=world.bot,
            model=version,
            stream=StubStream(world.account),
            clock=StubClock(),
            lock=StubLock(),
            protection=StubProtection(),
            mode=mode,
            host_id=HOST,
            columns=feature_columns(()),
        )
        await world.sql(
            update(SystemState).where(SystemState.account_id == world.account).values(last_reconcile_at_ms=FAKE_NOW_MS)
        )
        await world.sql(instrument_upsert(mode, status="Trading", updated_at_ms=FAKE_NOW_MS))
        await gate.limits(risk_limits())
        await gate.snapshot()
        permit = await admitted(gate, await gate.signal())
    assert permit.side is PositionSide.LONG
    # Вхід захищений так само, як у звичайної моделі: стоп на 1 ATR, ціль на 2 ATR.
    assert permit.take_profit_price is not None
    assert permit.stop_price < permit.entry_price < permit.take_profit_price


@pytest.mark.parametrize("mode", ["demo", "testnet"])
async def test_mechanical_model_becomes_pending_in_demo_and_testnet(
    engine: AsyncEngine, real_clock: None, mode: str
) -> None:
    world = await _world(engine, mode=mode, status="RUNNING")
    new = await _mechanical(engine)
    await bot_control.set_pending_model(world.sessions, world.bot, new, model_loader=_loaded)
    assert (await _models(engine, world.bot)).pending_model_version == new


async def test_demo_bot_switches_to_a_mechanical_model_and_its_log_says_so(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    fake_clock.set_now(T + 300)
    harness = Harness(await build_world(engine), fake_clock)
    new = await _mechanical(engine)
    await harness.set_bot(pending_model_version=new)
    harness.models[new] = StubModel(new)
    harness.models[new].mechanical = True
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    assert (await _models(engine, harness.world.bot)).model_version == new
    [swapped] = [entry for entry in logs if entry["event"] == "bot_model_swapped"]
    assert swapped["mechanical"] is True


# --- Live: старт ---


@pytest.mark.parametrize("barrier", ["check_model", "recheck_in_the_write", "database"])
async def test_live_start_is_refused_at_every_barrier(
    engine: AsyncEngine, real_clock: None, monkeypatch: pytest.MonkeyPatch, barrier: str
) -> None:
    """Навіть із чинним підтвердженням людини саме на цю модель."""
    world = await _world(engine, mode="live")
    world.model = await _mechanical(engine)
    await force_bot(engine, world.bot, model_version=world.model)
    audit = await world.audit()
    if barrier != "check_model":
        monkeypatch.setattr(bot_control, "_check_model", _passes)
    if barrier == "database":
        monkeypatch.setattr(bot_control, "require_model_for_start", _passes)
        with pytest.raises(DBAPIError, match="cannot use mechanical model"):
            await world.start(confirm_audit_id=audit)
    else:
        async with _guard_off(engine, barrier == "recheck_in_the_write"):
            refused = await _refused(world.start(confirm_audit_id=audit))
        assert refused.reason == "model_not_tradable"
    assert (await world.row()).status == "STOPPED"
    assert await world.starts() == []


# --- Live: призначення й відкат моделі ---


async def _swap_audit(world: World, model: str) -> int:
    return await world.audit(action=AUDIT_ACTION_BOT_MODEL_SWAP_LIVE, target=model)


@pytest.mark.parametrize("barrier", ["check_model", "recheck_in_the_write", "database"])
async def test_live_never_gets_a_mechanical_pending_model(
    engine: AsyncEngine, real_clock: None, monkeypatch: pytest.MonkeyPatch, barrier: str
) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _mechanical(engine)
    audit = await _swap_audit(world, new)
    request = {"model_loader": _loaded, "confirm_audit_id": audit}
    if barrier != "check_model":
        monkeypatch.setattr(bot_control, "_check_model", _passes)
    if barrier == "database":
        monkeypatch.setattr(bot_control, "require_model_for_start", _passes)
        with pytest.raises(DBAPIError, match="cannot use mechanical model"):
            await bot_control.set_pending_model(world.sessions, world.bot, new, **request)  # type: ignore[arg-type]
    else:
        async with _guard_off(engine, barrier == "recheck_in_the_write"):
            refused = await _refused(
                bot_control.set_pending_model(world.sessions, world.bot, new, **request)  # type: ignore[arg-type]
            )
        assert refused.reason == "model_not_tradable"
    assert (await _models(engine, world.bot)).pending_model_version is None
    async with engine.connect() as conn:
        assert (await conn.execute(select(BotModelSwap.id).where(BotModelSwap.bot_id == world.bot))).all() == []


async def test_live_rollback_to_a_mechanical_model_is_refused(engine: AsyncEngine, real_clock: None) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    previous = await _mechanical(engine)
    await force_bot(engine, world.bot, previous_model_version=previous)
    audit = await _swap_audit(world, previous)
    refused = await _refused(
        bot_control.rollback_model(world.sessions, world.bot, model_loader=_loaded, confirm_audit_id=audit)
    )
    assert refused.reason == "model_not_tradable"
    assert (await _models(engine, world.bot)).pending_model_version is None


async def test_db_guard_lets_a_live_bot_stop_without_reading_models(engine: AsyncEngine, real_clock: None) -> None:
    """Зупинка не чекає на `models` (міграція під час роботи тримає її): гард читає таблицю лише для нової моделі."""
    world = await _world(engine, mode="live", status="RUNNING")
    async with engine.begin() as holder:
        await holder.execute(text("LOCK TABLE models IN ACCESS EXCLUSIVE MODE"))
        for status, reasons in (("PAUSED", ["MANUAL"]), ("EMERGENCY_STOP", []), ("STOPPED", [])):
            # Кожен перехід — своя транзакція, як у роботі: другий запис рядка в тій самій знову перевіряв би FK.
            async with engine.begin() as conn:
                await conn.execute(text("SET LOCAL lock_timeout = '500ms'"))
                await conn.execute(update(Bot).where(Bot.id == world.bot).values(status=status, pause_reasons=reasons))
    assert (await _models(engine, world.bot)).status == "STOPPED"


# --- Live: процедура MODEL_SWAP і RiskGate ---


@pytest.mark.parametrize("barrier", ["prepare", "write", "database"])
async def test_live_swap_never_switches_to_a_mechanical_model(
    engine: AsyncEngine, fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch, barrier: str
) -> None:
    """Pending записано повз гард БД. Стара модель лишається чинною за будь-якого рубежу."""
    fake_clock.set_now(T + 300)
    harness = Harness(await build_world(engine, mode="live", model_status="APPROVED"), fake_clock)
    old = harness.world.model
    new = await _mechanical(engine)
    await force_bot(engine, harness.world.bot, pending_model_version=new)
    skipped = {"prepare": 0, "write": 1, "database": 2}[barrier]
    real = artifacts.require_model_for_start
    calls = 0

    async def after_skipped(session: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return None if calls <= skipped else await real(session, **kwargs)

    monkeypatch.setattr("app.trading.model_swap.require_model_for_start", after_skipped)
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    bot = await _models(engine, harness.world.bot)
    assert (bot.model_version, loop.model_version) == (old, old)
    assert not [entry for entry in logs if entry["event"] == "bot_model_swapped"]
    if barrier == "database":
        # Запис відхилив тригер: для процедури це збій БД, наступна межа свічки повторить і відмовить у `_prepare`.
        assert calls == 2
        return
    [rejected] = [entry for entry in logs if entry["event"] == "model_swap_rejected"]
    assert (rejected["reason"], rejected["log_level"]) == ("model_not_tradable", "critical")
    assert bot.pending_model_version is None


async def test_live_gate_never_admits_a_mechanical_model(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    fake_clock.set_now(FAKE_NOW_MS)
    world = await build_world(engine, mode="live", model_status="APPROVED")
    world.model = await _mechanical(engine)
    await force_bot(engine, world.bot, model_version=world.model)
    assert await rejected(world, await world.signal()) is RiskReason.RISK_MODEL_STATUS


@pytest.mark.parametrize("mode", ["demo", "testnet"])
async def test_gate_blocks_entries_after_the_mechanical_model_retired(
    engine: AsyncEngine, fake_clock: FakeClock, mode: str
) -> None:
    fake_clock.set_now(FAKE_NOW_MS)
    world = await build_world(engine, mode=mode, model_status="MECHANICAL")
    signal = await world.signal()
    await admitted(world, signal)
    async with engine.begin() as conn:
        await conn.execute(
            update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(status="RETIRED")
        )
    assert await rejected(world, signal) is RiskReason.RISK_MODEL_STATUS
