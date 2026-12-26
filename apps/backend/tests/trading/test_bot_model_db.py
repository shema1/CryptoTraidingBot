"""Призначення pending-моделі, відкат і скасування pending (T5.4 1/3; ТЗ §5.4.1, `docs/architecture/b2-bot.md` §7).

Операції людини лише готують перемикання: `model_version` змінює процедура `MODEL_SWAP` на межі свічки (T5.4 2/3).
Live — підтвердження `bot.model.swap.live` цього бота й нової моделі, свіже й одноразове (`bot_model_swaps`,
`UNIQUE (confirmed_audit_id)`; рішення власника 2026-12-02, рішення 0047). БД — другий рубіж: гард
`ctb_bot_model_guard` (міграція 0014) не дає Live-боту pending без рядка `bot_model_swaps` цієї транзакції, а активному
боту будь-якого режиму — змінити модель повз pending.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from app.api.models import (
    AUDIT_ACTION_BOT_MODEL_SWAP_LIVE,
    AUDIT_ACTION_BOT_START_LIVE,
)
from app.core.clock import FakeClock, SystemClock, now_ms, use_clock
from app.ml.artifacts import ArtifactError
from app.ml.features import DERIVATIVE_SOURCES
from app.ml.models import ModelArtifact
from app.trading.bot_control import (
    LIVE_START_CONFIRM_MAX_AGE_MS,
    BotControlRefused,
    PendingModelChange,
    clear_pending_model,
    pause_bot,
    rollback_model,
    set_pending_model,
    stop_bot,
)
from app.trading.bot_status import mark_emergency_released, mark_error, mark_reconciling
from app.trading.models import Bot, BotModelSwap
from tests.db.dbutil import make_engine
from tests.exchange.factories import OTHER_SYMBOL
from tests.risk.gate_world import insert_model, invalidate_model_trial
from tests.trading.test_bot_control_db import World, _model_stub, _refused
from tests.trading.test_bot_control_db import _world as _control_world

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.fixture(autouse=True)
def real_clock(fake_clock: FakeClock) -> Iterator[None]:
    """Свіжість підтвердження Live тригер БД рахує за часом БД, тож годинник процесу — справжній (як у роботі)."""
    with use_clock(SystemClock()):
        yield


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(migrated_db)
    try:
        yield eng
    finally:
        await eng.dispose()


async def _world(engine: AsyncEngine, **kw: Any) -> World:
    """Бот для операцій pending — за замовчуванням `RUNNING`: зупиненому боту pending не призначається (рішення
    власника 2026-12-03, доповнення 0047, CHECK `ck_bots_stopped_has_no_pending`). `STOPPED` — лише явно."""
    kw.setdefault("status", "RUNNING")
    return await _control_world(engine, **kw)


async def _loaded(session: AsyncSession, model_version: str) -> object:
    """Підставний `load_registered_model`: файлів моделі в тестовій БД немає (межа — файли артефакту)."""
    return _model_stub()


async def _model(world: World, *, status: str | None = None) -> str:
    async with world.engine.begin() as conn:
        return await insert_model(conn, status=status or ("APPROVED" if world.mode == "live" else "CANDIDATE"))


async def _set(world: World, model_version: str, **kw: Any) -> PendingModelChange:
    kw.setdefault("model_loader", _loaded)
    return await set_pending_model(world.sessions, world.bot, model_version, **kw)


async def _rollback(world: World, **kw: Any) -> PendingModelChange:
    kw.setdefault("model_loader", _loaded)
    return await rollback_model(world.sessions, world.bot, **kw)


async def _swap_audit(world: World, model_version: str, **kw: Any) -> int:
    kw.setdefault("action", AUDIT_ACTION_BOT_MODEL_SWAP_LIVE)
    kw.setdefault("target", model_version)
    return await world.audit(**kw)


async def _bot(world: World) -> Any:
    async with world.engine.connect() as conn:
        return (
            await conn.execute(
                select(
                    Bot.status,
                    Bot.pause_reasons,
                    Bot.model_version,
                    Bot.pending_model_version,
                    Bot.previous_model_version,
                    Bot.version,
                ).where(Bot.id == world.bot)
            )
        ).one()


async def _swaps(world: World) -> list[Any]:
    async with world.engine.connect() as conn:
        return list(
            (
                await conn.execute(
                    select(
                        BotModelSwap.kind,
                        BotModelSwap.mode,
                        BotModelSwap.model_version,
                        BotModelSwap.from_model_version,
                        BotModelSwap.confirmed_audit_id,
                    )
                    .where(BotModelSwap.bot_id == world.bot)
                    .order_by(BotModelSwap.id)
                )
            ).all()
        )


async def _set_previous(world: World, previous: str) -> None:
    """Попередня модель бота — як після двох перемикань (запис кроку 4 процедури, 2/3): `previous`, потім назад."""
    for target, old in ((previous, world.model), (world.model, previous)):
        kw: dict[str, Any] = {}
        if world.mode == "live":
            kw["confirm_audit_id"] = await _swap_audit(world, target)
        await _set(world, target, **kw)
        await world.sql(
            update(Bot)
            .where(Bot.id == world.bot)
            .values(model_version=target, pending_model_version=None, previous_model_version=old)
        )


async def _assert_unchanged(world: World, before: Any) -> None:
    after = await _bot(world)
    assert after == before


# --- призначення pending: щасливий шлях ---


# `STOPPED` прибрано свідомо (рішення власника 2026-12-03, доповнення 0047): pending зупиненому боту пережив би новий
# старт і виконався б за старим підтвердженням Live — тепер відмова `stopped` (тест нижче).
@pytest.mark.parametrize("status", ["STARTING", "RUNNING", "PAUSED", "RECONCILING"])
async def test_set_pending_records_the_request_and_leaves_the_model(engine: AsyncEngine, status: str) -> None:
    world = await _world(engine, status=status)
    new = await _model(world)
    before = await _bot(world)
    change = await _set(world, new)
    after = await _bot(world)
    assert change.model_version == new
    assert change.kind == "SET"
    assert after.model_version == world.model  # модель міняє лише процедура на межі свічки (2/3)
    assert after.pending_model_version == new
    assert (after.status, list(after.pause_reasons)) == (before.status, list(before.pause_reasons))
    assert after.version == before.version + 1  # OCC: писач статусу перечитає рядок
    assert await _swaps(world) == [("SET", "demo", new, world.model, None)]


async def test_set_pending_replaces_an_earlier_pending(engine: AsyncEngine) -> None:
    world = await _world(engine)
    first, second = await _model(world), await _model(world)
    await _set(world, first)
    await _set(world, second)
    assert (await _bot(world)).pending_model_version == second
    assert [row.model_version for row in await _swaps(world)] == [first, second]


async def test_set_pending_with_a_rule_only_model(engine: AsyncEngine) -> None:
    world = await _world(engine)
    async with engine.begin() as conn:
        new = await insert_model(conn, label_type="rule_only")
    await _set(world, new)
    assert (await _bot(world)).pending_model_version == new


# --- призначення pending: відмови ---


async def test_set_pending_to_the_current_model_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine)
    before = await _bot(world)
    refused = await _refused(_set(world, world.model))
    assert refused.reason == "same_model"
    await _assert_unchanged(world, before)
    assert await _swaps(world) == []


@pytest.mark.parametrize("status", ["ERROR", "EMERGENCY_STOP"])
async def test_set_pending_is_refused_for_a_bot_in_error_or_emergency_stop(engine: AsyncEngine, status: str) -> None:
    world = await _world(engine, status=status)
    new = await _model(world)
    refused = await _refused(_set(world, new))
    assert refused.reason == "not_active"
    assert (await _bot(world)).pending_model_version is None


async def test_set_pending_is_refused_without_a_current_model(engine: AsyncEngine) -> None:
    world = await _world(engine, with_model=False)
    new = await _model(world)
    refused = await _refused(_set(world, new))
    assert refused.reason == "no_model"


async def test_set_pending_for_an_unknown_bot_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine)
    refused = await _refused(set_pending_model(world.sessions, uuid.uuid4(), world.model, model_loader=_loaded))
    assert refused.reason == "bot_not_found"


@pytest.mark.parametrize(
    ("mode", "model_status"),
    [("demo", "TRAINED"), ("demo", "RETIRED"), ("testnet", "TRAINED"), ("live", "CANDIDATE"), ("live", "TRAINED")],
)
async def test_set_pending_is_refused_for_a_model_not_tradable_in_the_bot_mode(
    engine: AsyncEngine, mode: str, model_status: str
) -> None:
    world = await _world(engine, mode=mode)
    new = await _model(world, status=model_status)
    kw: dict[str, Any] = {}
    if mode == "live":
        kw["confirm_audit_id"] = await _swap_audit(world, new)
    refused = await _refused(_set(world, new, **kw))
    assert refused.reason == "model_not_tradable"
    assert (await _bot(world)).pending_model_version is None
    assert await _swaps(world) == []


async def test_set_pending_is_refused_for_a_direct_model(engine: AsyncEngine) -> None:
    world = await _world(engine)
    async with engine.begin() as conn:
        new = await insert_model(conn, label_type="direct")
    refused = await _refused(_set(world, new))
    assert refused.reason == "model_not_tradable"


async def test_set_pending_is_refused_for_an_unknown_model(engine: AsyncEngine) -> None:
    world = await _world(engine)
    refused = await _refused(_set(world, "m-missing"))
    assert refused.reason == "model_not_tradable"


async def test_set_pending_is_refused_when_the_model_files_do_not_load(engine: AsyncEngine) -> None:
    world = await _world(engine)
    new = await _model(world)

    async def broken(session: AsyncSession, model_version: str) -> object:
        raise ArtifactError("хеш файлу моделі не збігається з БД")

    refused = await _refused(_set(world, new, model_loader=broken))
    assert refused.reason == "model_not_tradable"
    assert (await _bot(world)).pending_model_version is None


async def test_set_pending_on_testnet_is_refused_for_a_liquidations_model(engine: AsyncEngine) -> None:
    """Ліквідацій поза mainnet немає (рішення 0044): така модель на Testnet не перемкнеться, як і не стартує."""
    world = await _world(engine, mode="testnet")
    new = await _model(world)

    async def with_liquidations(session: AsyncSession, model_version: str) -> object:
        return _model_stub(frozenset(DERIVATIVE_SOURCES))

    refused = await _refused(_set(world, new, model_loader=with_liquidations))
    assert refused.reason == "liquidations_unavailable_for_mode"
    assert (await _bot(world)).pending_model_version is None


async def test_set_pending_rechecks_the_model_status_under_the_lock(engine: AsyncEngine) -> None:
    """Модель зняли (`RETIRED`) між першою перевіркою і записом — відмова, pending не записано."""
    world = await _world(engine)
    new = await _model(world)

    async def retire_then_load(session: AsyncSession, model_version: str) -> object:
        await world.sql(update(ModelArtifact).where(ModelArtifact.model_version == new).values(status="RETIRED"))
        return _model_stub()

    refused = await _refused(_set(world, new, model_loader=retire_then_load))
    assert refused.reason == "model_not_tradable"
    assert (await _bot(world)).pending_model_version is None
    assert await _swaps(world) == []


async def test_set_pending_is_refused_when_the_bot_changed_after_the_checks(engine: AsyncEngine) -> None:
    """Бот змінився між перевірками й записом. Раніше — модель зупиненого бота (сирий SQL); зупиненому боту pending
    більше не призначається (доповнення 0047), а модель активного бота змінює лише перемикання, тож зміна тут —
    зупинка посеред операції: `STOPPED` pending не отримує. Запису немає, рядка журналу теж."""
    world = await _world(engine)
    new = await _model(world)

    async def stop_then_load(session: AsyncSession, model_version: str) -> object:
        await world.sql(update(Bot).where(Bot.id == world.bot).values(status="STOPPED"))
        return _model_stub()

    refused = await _refused(_set(world, new, model_loader=stop_then_load))
    assert refused.reason == "bot_changed"
    after = await _bot(world)
    assert (after.status, after.model_version, after.pending_model_version) == ("STOPPED", world.model, None)
    assert await _swaps(world) == []


async def test_set_pending_is_refused_when_a_swap_changed_the_model_after_the_checks(engine: AsyncEngine) -> None:
    """Рев'ю T5.4 (`/safety-check`): людина ставить pending B, бачачи модель M, а процедура тим часом перемикає M → A
    (запис кроку 4 — сирим SQL, як його пропускає гард 0014). Запис pending — лише на ту модель, яку бачив запит
    (`expect_model`): `bot_changed`, pending B не ляже на модель A, рядка журналу з хибною `from_model_version`
    немає."""
    world = await _world(engine)
    new, swapped = await _model(world), await _model(world)

    async def swap_then_load(session: AsyncSession, model_version: str) -> object:
        await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=swapped))
        await world.sql(
            update(Bot)
            .where(Bot.id == world.bot)
            .values(model_version=swapped, pending_model_version=None, previous_model_version=world.model)
        )
        return _model_stub()

    refused = await _refused(_set(world, new, model_loader=swap_then_load))
    assert refused.reason == "bot_changed"
    after = await _bot(world)
    assert (after.model_version, after.pending_model_version, after.previous_model_version) == (
        swapped,
        None,
        world.model,
    )
    assert await _swaps(world) == []


async def test_set_pending_and_rollback_are_refused_for_a_stopped_bot(engine: AsyncEngine) -> None:
    """Рішення власника 2026-12-03 (доповнення 0047, рев'ю T5.4 `/safety-check`): зупиненому боту pending не
    призначається — інакше Live-бот, стартований з підтвердженням поточної моделі, на першій пласкій межі перемкнувся
    б за підтвердженням pending, якому можуть бути дні. Відмова `stopped`, без запису й без рядка журналу."""
    world = await _world(engine, mode="live", status="STOPPED")
    new = await _model(world)
    refused = await _refused(_set(world, new, confirm_audit_id=await _swap_audit(world, new)))
    assert refused.reason == "stopped"
    # Попередня модель зупиненого бота (модель `STOPPED`-бота гард не тримає) — відкат так само відмовляє.
    await world.sql(update(Bot).where(Bot.id == world.bot).values(previous_model_version=new))
    refused = await _refused(_rollback(world, confirm_audit_id=await _swap_audit(world, new)))
    assert refused.reason == "stopped"
    bot = await _bot(world)
    assert (bot.status, bot.pending_model_version) == ("STOPPED", None)
    assert await _swaps(world) == []


async def test_db_refuses_a_pending_model_on_a_stopped_bot(engine: AsyncEngine) -> None:
    """Другий рубіж (міграція 0015, CHECK `ck_bots_stopped_has_no_pending`): ні pending зупиненому боту, ні зупинка з
    pending повз `bot_status` (сирий SQL)."""
    world = await _world(engine, status="STOPPED")
    other = await _model(world)
    with pytest.raises(DBAPIError, match="ck_bots_stopped_has_no_pending"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=other))
    running = await _world(engine)
    await _set(running, await _model(running))
    with pytest.raises(DBAPIError, match="ck_bots_stopped_has_no_pending"):
        await running.sql(update(Bot).where(Bot.id == running.bot).values(status="STOPPED"))


# --- Live: підтвердження людини, прив'язане й одноразове ---


async def test_live_set_pending_with_a_fresh_confirmation_records_it(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    audit = await _swap_audit(world, new)
    await _set(world, new, confirm_audit_id=audit)
    assert (await _bot(world)).pending_model_version == new
    assert await _swaps(world) == [("SET", "live", new, world.model, audit)]


async def test_live_set_pending_without_confirmation_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    before = await _bot(world)
    refused = await _refused(_set(world, new))
    assert refused.reason == "confirmation_required"
    await _assert_unchanged(world, before)


@pytest.mark.parametrize(
    "case",
    ["other_bot", "other_model", "unconfirmed", "start_action", "stale", "future", "other_account", "missing"],
)
async def test_live_set_pending_with_a_wrong_confirmation_is_refused(engine: AsyncEngine, case: str) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    cases: dict[str, dict[str, Any]] = {
        "other_bot": {"bot_id": uuid.uuid4()},
        "other_model": {"target": world.model},
        "unconfirmed": {"confirmed": False},
        # Підтвердження старту не підтверджує перемикання: інша дія.
        "start_action": {"action": AUDIT_ACTION_BOT_START_LIVE},
        "stale": {"ts_ms": now_ms() - LIVE_START_CONFIRM_MAX_AGE_MS - 1_000},
        "future": {"ts_ms": now_ms() + 60_000},
        "other_account": {"account_id": uuid.uuid4()},
        "missing": {},
    }
    audit = await _swap_audit(world, new, **cases[case])
    before = await _bot(world)
    refused = await _refused(_set(world, new, confirm_audit_id=audit + 10_000_000 if case == "missing" else audit))
    assert refused.reason == "confirmation_rejected"
    await _assert_unchanged(world, before)
    assert await _swaps(world) == []


async def test_live_swap_confirmation_is_single_use(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    audit = await _swap_audit(world, new)
    await _set(world, new, confirm_audit_id=audit)
    await clear_pending_model(world.sessions, world.bot)
    refused = await _refused(_set(world, new, confirm_audit_id=audit))
    assert refused.reason == "confirmation_rejected"
    assert (await _bot(world)).pending_model_version is None
    assert len(await _swaps(world)) == 1


async def test_demo_set_pending_rejects_a_wrong_confirmation(engine: AsyncEngine) -> None:
    """Demo/Testnet підтвердження не потребують; передане чуже — однаково відмова (не мовчазне ігнорування)."""
    world = await _world(engine)
    new = await _model(world)
    other = await _swap_audit(world, new, bot_id=uuid.uuid4())
    refused = await _refused(_set(world, new, confirm_audit_id=other))
    assert refused.reason == "confirmation_rejected"
    assert (await _bot(world)).pending_model_version is None


async def test_two_concurrent_live_set_pending_with_one_confirmation_record_once(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    audit = await _swap_audit(world, new)
    results = await asyncio.gather(
        _set(world, new, confirm_audit_id=audit), _set(world, new, confirm_audit_id=audit), return_exceptions=True
    )
    assert sum(isinstance(result, PendingModelChange) for result in results) == 1
    refusals = [result for result in results if isinstance(result, BotControlRefused)]
    assert len(refusals) == 1
    assert refusals[0].reason in ("confirmation_rejected", "bot_changed", "locked")
    assert (await _bot(world)).pending_model_version == new
    assert len(await _swaps(world)) == 1


# --- відкат однією дією ---


async def test_rollback_puts_the_previous_model_into_pending(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    previous = await _model(world)
    await _set_previous(world, previous)
    change = await _rollback(world)
    after = await _bot(world)
    assert (change.kind, change.model_version) == ("ROLLBACK", previous)
    assert after.model_version == world.model  # під позицією модель не підміняється: міняє лише процедура (2/3)
    assert after.pending_model_version == previous
    assert (await _swaps(world))[-1] == ("ROLLBACK", "demo", previous, world.model, None)


async def test_rollback_without_a_previous_model_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    before = await _bot(world)
    refused = await _refused(_rollback(world))
    assert refused.reason == "no_previous_model"
    await _assert_unchanged(world, before)


async def test_rollback_to_a_model_no_longer_tradable_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    previous = await _model(world)
    await _set_previous(world, previous)
    await world.sql(update(ModelArtifact).where(ModelArtifact.model_version == previous).values(status="RETIRED"))
    refused = await _refused(_rollback(world))
    assert refused.reason == "model_not_tradable"
    assert (await _bot(world)).pending_model_version is None


async def test_rollback_to_a_model_of_an_invalidated_trial_is_refused(engine: AsyncEngine) -> None:
    """T2.32, рішення 0077: відкат не повертає модель, чию спробу за цей час позначили недійсною."""
    world = await _world(engine, status="RUNNING")
    previous = await _model(world, status="APPROVED")
    await _set_previous(world, previous)
    await invalidate_model_trial(engine, previous)
    refused = await _refused(_rollback(world))
    assert refused.reason == "trial_invalidated"
    assert (await _bot(world)).pending_model_version is None


@pytest.mark.parametrize("while_setting", [False, True], ids=["before", "between-check-and-write"])
@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
async def test_set_pending_is_refused_for_a_model_of_an_invalidated_trial(
    engine: AsyncEngine, mode: str, while_setting: bool
) -> None:
    world = await _world(engine, mode=mode)
    new = await _model(world, status="APPROVED")
    kw: dict[str, Any] = {"confirm_audit_id": await _swap_audit(world, new)} if mode == "live" else {}

    async def marked_while_loading(session: AsyncSession, model_version: str) -> object:
        await invalidate_model_trial(engine, model_version)
        return _model_stub()

    if while_setting:
        kw["model_loader"] = marked_while_loading
    else:
        await invalidate_model_trial(engine, new)
    refused = await _refused(_set(world, new, **kw))
    assert refused.reason == "trial_invalidated"
    assert (await _bot(world)).pending_model_version is None
    assert await _swaps(world) == []


async def test_live_rollback_needs_a_confirmation_of_the_previous_model(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    previous = await _model(world)
    await _set_previous(world, previous)
    assert (await _refused(_rollback(world))).reason == "confirmation_required"
    wrong = await _swap_audit(world, world.model)  # підтвердження поточної, а не попередньої моделі
    assert (await _refused(_rollback(world, confirm_audit_id=wrong))).reason == "confirmation_rejected"
    audit = await _swap_audit(world, previous)
    await _rollback(world, confirm_audit_id=audit)
    assert (await _bot(world)).pending_model_version == previous
    assert (await _swaps(world))[-1] == ("ROLLBACK", "live", previous, world.model, audit)


# --- скасування pending ---


@pytest.mark.parametrize("mode", ["demo", "live"])
async def test_clear_pending_needs_no_confirmation(engine: AsyncEngine, mode: str) -> None:
    """Скасування pending лише зменшує ризик: модель лишається та, з якою бот стартував."""
    world = await _world(engine, mode=mode, status="RUNNING")
    new = await _model(world)
    kw: dict[str, Any] = {}
    if mode == "live":
        kw["confirm_audit_id"] = await _swap_audit(world, new)
    await _set(world, new, **kw)
    change = await clear_pending_model(world.sessions, world.bot)
    assert change is not None
    assert (change.kind, change.model_version) == ("CLEAR", None)
    after = await _bot(world)
    assert (after.pending_model_version, after.model_version) == (None, world.model)


async def test_clear_pending_without_pending_changes_nothing(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    before = await _bot(world)
    assert await clear_pending_model(world.sessions, world.bot) is None
    await _assert_unchanged(world, before)


async def test_clear_pending_for_an_unknown_bot_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine)
    refused = await _refused(clear_pending_model(world.sessions, uuid.uuid4()))
    assert refused.reason == "bot_not_found"


# --- гард БД `ctb_bot_model_guard`: другий рубіж ---


async def _insert_swap(world: World, model_version: str, **kw: Any) -> None:
    values: dict[str, Any] = {
        "bot_id": world.bot,
        "account_id": world.account,
        "mode": world.mode,
        "kind": "SET",
        "model_version": model_version,
        "from_model_version": world.model,
        "confirmed_audit_id": None,
        "requested_at_ms": now_ms(),
    }
    values.update(kw)
    await world.sql(insert(BotModelSwap).values(values))


async def test_db_live_pending_requires_a_swap_row_of_the_same_transaction(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    with pytest.raises(DBAPIError, match="requires a bot_model_swaps row"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=new))
    audit = await _swap_audit(world, new)
    await _insert_swap(world, new, confirmed_audit_id=audit)  # інша транзакція — не годиться
    with pytest.raises(DBAPIError, match="requires a bot_model_swaps row"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=new))
    assert (await _bot(world)).pending_model_version is None


async def test_db_live_pending_row_must_carry_the_pending_model(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new, other = await _model(world), await _model(world)
    audit = await _swap_audit(world, other)

    async def pending_with_other_row() -> None:
        async with engine.begin() as conn:
            await conn.execute(
                insert(BotModelSwap).values(
                    bot_id=world.bot,
                    account_id=world.account,
                    mode="live",
                    kind="SET",
                    model_version=other,
                    from_model_version=world.model,
                    confirmed_audit_id=audit,
                    requested_at_ms=now_ms(),
                )
            )
            await conn.execute(update(Bot).where(Bot.id == world.bot).values(pending_model_version=new))

    with pytest.raises(DBAPIError, match="requires a bot_model_swaps row"):
        await pending_with_other_row()


async def test_db_live_bot_is_not_created_with_a_pending_model(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live")
    new = await _model(world)
    with pytest.raises(DBAPIError, match="pending"):
        await world.sql(
            insert(Bot).values(
                account_id=world.account,
                mode="live",
                symbol="ETH/USDT:USDT",
                timeframe="1h",
                model_version=world.model,
                pending_model_version=new,
            )
        )


@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
@pytest.mark.parametrize("status", ["STARTING", "RUNNING", "PAUSED", "RECONCILING", "ERROR", "EMERGENCY_STOP"])
async def test_db_active_bot_changes_its_model_only_to_the_pending_one(
    engine: AsyncEngine, mode: str, status: str
) -> None:
    world = await _world(engine, mode=mode, status=status)
    other = await _model(world)
    with pytest.raises(DBAPIError, match="only to its pending model"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(model_version=other))
    assert (await _bot(world)).model_version == world.model


async def test_db_swap_to_the_pending_model_keeps_the_previous_one(engine: AsyncEngine) -> None:
    """Крок 4 процедури (2/3) одним записом: `previous ← model_version`, `model_version ← pending`, pending NULL."""
    world = await _world(engine, mode="live", status="PAUSED", reasons=("MODEL_SWAP",))
    new = await _model(world)
    await _set(world, new, confirm_audit_id=await _swap_audit(world, new))
    await world.sql(
        update(Bot)
        .where(Bot.id == world.bot)
        .values(model_version=new, pending_model_version=None, previous_model_version=world.model)
    )
    after = await _bot(world)
    assert (after.model_version, after.pending_model_version, after.previous_model_version) == (new, None, world.model)


@pytest.mark.parametrize("case", ["keeps_pending", "wrong_previous", "keeps_previous"])
async def test_db_swap_must_clear_pending_and_remember_the_old_model(engine: AsyncEngine, case: str) -> None:
    world = await _world(engine, status="RUNNING")
    new = await _model(world)
    await _set(world, new)
    cases: dict[str, dict[str, Any]] = {
        "keeps_pending": {"model_version": new, "previous_model_version": world.model},
        "wrong_previous": {"model_version": new, "pending_model_version": None, "previous_model_version": None},
        "keeps_previous": {"model_version": new, "pending_model_version": None},
    }
    values = cases[case]
    with pytest.raises(DBAPIError):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(**values))
    assert (await _bot(world)).model_version == world.model


async def test_db_active_bot_previous_model_changes_only_with_a_swap(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    other = await _model(world)
    with pytest.raises(DBAPIError, match="previous_model_version"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(previous_model_version=other))


async def test_db_stopped_bot_model_changes_freely(engine: AsyncEngine) -> None:
    """`STOPPED`-бот не торгує: модель, з якою він стартує, підтверджує старт (`bot.start.live` для Live)."""
    world = await _world(engine, mode="live", status="STOPPED")
    other = await _model(world)
    await world.sql(update(Bot).where(Bot.id == world.bot).values(model_version=other))
    assert (await _bot(world)).model_version == other


async def test_db_previous_model_differs_from_the_current_one(engine: AsyncEngine) -> None:
    world = await _world(engine, status="STOPPED")
    with pytest.raises(DBAPIError, match="ck_bots_previous_model_differs"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(previous_model_version=world.model))


@pytest.mark.parametrize("case", ["no_audit", "other_bot", "other_model", "unconfirmed", "stale", "start_action"])
async def test_db_rejects_a_live_swap_row_without_a_matching_fresh_confirmation(engine: AsyncEngine, case: str) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    cases: dict[str, dict[str, Any]] = {
        "other_bot": {"bot_id": uuid.uuid4()},
        "other_model": {"target": world.model},
        "unconfirmed": {"confirmed": False},
        "stale": {"ts_ms": now_ms() - LIVE_START_CONFIRM_MAX_AGE_MS - 1_000},
        "start_action": {"action": AUDIT_ACTION_BOT_START_LIVE},
    }
    audit = None if case == "no_audit" else await _swap_audit(world, new, **cases.get(case, {}))
    with pytest.raises(DBAPIError):
        await _insert_swap(world, new, confirmed_audit_id=audit)


async def test_db_live_swap_confirmation_is_unique(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live", status="RUNNING")
    new = await _model(world)
    audit = await _swap_audit(world, new)
    await _insert_swap(world, new, confirmed_audit_id=audit)
    with pytest.raises(DBAPIError, match="uq_bot_model_swaps_confirmed_audit_id"):
        await _insert_swap(world, new, confirmed_audit_id=audit)


async def test_db_bot_model_swaps_are_append_only(engine: AsyncEngine) -> None:
    world = await _world(engine)
    new = await _model(world)
    await _insert_swap(world, new)
    with pytest.raises(DBAPIError):
        await world.sql(update(BotModelSwap).where(BotModelSwap.bot_id == world.bot).values(requested_at_ms=1))


async def test_db_bot_model_swap_mode_must_match_the_bot(engine: AsyncEngine) -> None:
    world = await _world(engine)
    new = await _model(world)
    with pytest.raises(DBAPIError):
        await _insert_swap(world, new, mode="testnet")


# --- pending не переживає `STOPPED` (рішення власника 2026-12-03, рев'ю T5.4 3/3) ---


async def _pending_for(world: World) -> str:
    new = await _model(world)
    kw: dict[str, Any] = {}
    if world.mode == "live":
        kw["confirm_audit_id"] = await _swap_audit(world, new)
    await _set(world, new, **kw)
    assert (await _bot(world)).pending_model_version == new
    return new


@pytest.mark.parametrize("mode", ["demo", "live"])
@pytest.mark.parametrize("status", ["RUNNING", "PAUSED", "ERROR"])
async def test_stop_clears_the_pending_model(engine: AsyncEngine, mode: str, status: str) -> None:
    """Зупинка (і вихід з `ERROR`, що теж іде через `STOPPED`) очищає pending: підтвердження Live не переживає
    зупинку, після нового старту pending призначається заново з новим підтвердженням. Модель бота не змінюється."""
    world = await _world(engine, mode=mode, status="RUNNING")
    await _pending_for(world)
    if status != "RUNNING":
        reasons = ["MANUAL"] if status == "PAUSED" else []
        await world.sql(update(Bot).where(Bot.id == world.bot).values(status=status, pause_reasons=reasons))
    change = await stop_bot(world.sessions, world.bot)
    assert change is not None
    assert change.pending_cleared is True
    bot = await _bot(world)
    assert (bot.status, bot.model_version, bot.pending_model_version) == ("STOPPED", world.model, None)
    # Журнал запитів людини лишається (append-only), але pending за ним уже не виконається.
    assert len(await _swaps(world)) == 1


@pytest.mark.parametrize("mode", ["demo", "live"])
async def test_release_from_emergency_stop_clears_the_pending_model(engine: AsyncEngine, mode: str) -> None:
    """Вихід з `EMERGENCY_STOP` у `STOPPED` (`mark_emergency_released`) очищає pending так само, як зупинка."""
    world = await _world(engine, mode=mode, status="RUNNING")
    await _pending_for(world)
    await world.sql(update(Bot).where(Bot.id == world.bot).values(status="EMERGENCY_STOP"))
    async with world.sessions() as session, session.begin():
        change = await mark_emergency_released(session, world.bot)
    assert change is not None
    assert (change.status_after, change.pending_cleared) == ("STOPPED", True)
    bot = await _bot(world)
    assert (bot.status, bot.model_version, bot.pending_model_version) == ("STOPPED", world.model, None)


async def test_stop_without_pending_reports_nothing_cleared(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    change = await stop_bot(world.sessions, world.bot)
    assert change is not None
    assert (change.status_after, change.pending_cleared) == ("STOPPED", False)


async def test_status_change_other_than_stop_keeps_the_pending_model(engine: AsyncEngine) -> None:
    """Звірка і `ERROR` pending не чіпають (як і решта переходів, крім `STOPPED`): перемикання чекає виходу в
    `RUNNING`/`PAUSED`."""
    world = await _world(engine, status="RUNNING")
    new = await _pending_for(world)
    async with world.sessions() as session, session.begin():
        for mark in (mark_reconciling, mark_error):
            change = await mark(session, world.bot)
            assert change is not None
            assert change.pending_cleared is False
    assert (await _bot(world)).pending_model_version == new


# --- модель іншого ринку (T5.19) ---


FOREIGN_MARKETS = [
    pytest.param({"symbol": OTHER_SYMBOL}, "symbol", id="symbol"),
    pytest.param({"timeframe": "4h"}, "timeframe", id="timeframe"),
]


async def _foreign_model(world: World, market: dict[str, Any]) -> str:
    async with world.engine.begin() as conn:
        return await insert_model(conn, status="APPROVED" if world.mode == "live" else "CANDIDATE", **market)


@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
@pytest.mark.parametrize(("market", "field"), FOREIGN_MARKETS)
async def test_set_pending_is_refused_for_a_model_of_another_market(
    engine: AsyncEngine, mode: str, market: dict[str, str], field: str
) -> None:
    world = await _world(engine, mode=mode)
    new = await _foreign_model(world, market)
    before = await _bot(world)
    kw: dict[str, Any] = {"confirm_audit_id": await _swap_audit(world, new)} if mode == "live" else {}
    refused = await _refused(_set(world, new, **kw))
    assert (refused.command, refused.reason) == ("set_pending_model", "model_market_differs")
    assert (refused.details["field"], refused.details["model_version"]) == (field, new)
    await _assert_unchanged(world, before)
    assert await _swaps(world) == []  # підтвердження Live не витрачене


async def test_refused_foreign_model_keeps_the_previous_pending(engine: AsyncEngine) -> None:
    world = await _world(engine)
    good = await _model(world)
    await _set(world, good)
    refused = await _refused(_set(world, await _foreign_model(world, {"symbol": OTHER_SYMBOL})))
    assert refused.reason == "model_market_differs"
    assert (await _bot(world)).pending_model_version == good


@pytest.mark.parametrize("command", ["set", "rollback"])
async def test_pending_rechecks_the_model_market_under_the_lock(engine: AsyncEngine, command: str) -> None:
    world = await _world(engine)
    new = await _model(world)
    if command == "rollback":
        await _set_previous(world, new)
    before, swaps = await _bot(world), await _swaps(world)

    async def move_then_load(session: AsyncSession, model_version: str) -> object:
        await world.sql(
            update(ModelArtifact).where(ModelArtifact.model_version == new).values(trade_symbol=OTHER_SYMBOL)
        )
        return _model_stub()

    request = _set(world, new, model_loader=move_then_load) if command == "set" else None
    refused = await _refused(request or _rollback(world, model_loader=move_then_load))
    assert refused.reason == "model_market_differs"
    await _assert_unchanged(world, before)
    assert await _swaps(world) == swaps


@pytest.mark.parametrize("mode", ["demo", "live"])
@pytest.mark.parametrize(
    ("market", "field"), [({"trade_symbol": OTHER_SYMBOL}, "symbol"), ({"timeframe": "4h"}, "timeframe")]
)
async def test_rollback_to_a_model_of_another_market_is_refused(
    engine: AsyncEngine, mode: str, market: dict[str, str], field: str
) -> None:
    world = await _world(engine, mode=mode)
    previous = await _model(world)
    await _set_previous(world, previous)
    await world.sql(update(ModelArtifact).where(ModelArtifact.model_version == previous).values(**market))
    before, swaps = await _bot(world), await _swaps(world)
    kw: dict[str, Any] = {"confirm_audit_id": await _swap_audit(world, previous)} if mode == "live" else {}
    refused = await _refused(_rollback(world, **kw))
    assert (refused.reason, refused.details["field"]) == ("model_market_differs", field)
    await _assert_unchanged(world, before)
    assert await _swaps(world) == swaps


async def test_foreign_pending_does_not_block_pause_clear_or_stop(engine: AsyncEngine) -> None:
    """Чужий pending міг лишитися з часів до T5.19: команди, що зменшують ризик, моделі не читають."""
    world = await _world(engine)
    foreign = await _foreign_model(world, {"symbol": OTHER_SYMBOL})
    await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=foreign))
    await pause_bot(world.sessions, world.bot)
    assert ((await _bot(world)).status, (await _bot(world)).pending_model_version) == ("PAUSED", foreign)
    await clear_pending_model(world.sessions, world.bot)
    assert (await _bot(world)).pending_model_version is None
    await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=foreign))
    await stop_bot(world.sessions, world.bot)
    assert ((await _bot(world)).status, (await _bot(world)).pending_model_version) == ("STOPPED", None)
