"""Операції життєвого циклу бота в БД (T5.1, `docs/architecture/b2-bot.md` §3–4, ТЗ §6.1, §6.2, §6.4, §14).

Старт (`STOPPED → STARTING`) — лише за всіх умов «Старт одного бота»; Live — з одноразовим свіжим підтвердженням,
прив'язаним до бота й моделі (`bot_starts`, `UNIQUE (confirmed_audit_id)`, тригер `ctb_require_confirmed_audit`).
Ручна пауза, зняття `MANUAL`, зупинка. Конкурентні команди — OCC `bots.version` без втрачених змін.

Дані комітяться (`engine`): конкурентні команди потребують окремих з'єднань. Кожен тест — свої акаунти й боти.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy import Text, func, insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

import app.trading.bot_control as bot_control
from app.api.models import AUDIT_ACTION_BOT_START_LIVE, AUDIT_ACTION_EMERGENCY_RELEASE, AuditLog
from app.core.clock import FakeClock, SystemClock, now_ms, use_clock
from app.core.config import Settings
from app.exchange.key_check import key_fingerprint
from app.exchange.models import ExchangeAccount
from app.ml.artifacts import ArtifactError
from app.ml.features import DERIVATIVE_SOURCES, SOURCE_LIQUIDATIONS, feature_columns
from app.ml.models import ModelArtifact
from app.risk.models import EmergencyRun, SystemState
from app.trading.bot_control import (
    LIVE_START_CONFIRM_MAX_AGE_MS,
    BotControlRefused,
    pause_bot,
    resume_bot,
    start_bot,
    stop_bot,
)
from app.trading.bot_status import mark_bot_start, remove_pause_reason
from app.trading.models import Bot, BotStart, Position
from tests.db.dbutil import make_engine
from tests.db.factories import SYMBOL, make_account, make_bot, make_order, position_values
from tests.risk.gate_world import insert_model, invalidate_model_trial

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOST = "t5"
KEY = "T5keyForBotControlTest1"
SECRET = "T5secretForBotControlTest0123456789"  # noqa: S105 — вигаданий рядок
OTHER_SYMBOL = "ETH/USDT:USDT"


def _settings() -> Settings:
    values: dict[str, Any] = {"host_id": HOST}
    for mode in ("demo", "testnet", "live"):
        values[f"bybit_{mode}_api_key"] = SecretStr(KEY)
        values[f"bybit_{mode}_api_secret"] = SecretStr(SECRET)
    return Settings(_env_file=None, **values)  # type: ignore[arg-type]


SETTINGS = _settings()


def _model_stub(sources: frozenset[str] = frozenset(DERIVATIVE_SOURCES) - {SOURCE_LIQUIDATIONS}) -> object:
    """Завантажена модель: старт читає з неї лише метадані (колонки фіч → джерела даних)."""
    return SimpleNamespace(
        metadata={"label_type": "meta", "recipe": {"feature_columns": list(feature_columns(sources))}}
    )


async def _loaded(session: AsyncSession, model_version: str) -> object:
    """Підставний `load_registered_model`: файлів моделі в тестовій БД немає (межа — файли артефакту)."""
    return _model_stub()


@dataclass
class World:
    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    account: uuid.UUID
    bot: uuid.UUID
    model: str
    mode: str
    checked_since_ms: int

    async def start(self, **kw: Any) -> Any:
        kw.setdefault("settings", SETTINGS)
        kw.setdefault("checked_since_ms", self.checked_since_ms)
        kw.setdefault("assembled", {self.account})
        kw.setdefault("model_loader", _loaded)
        return await start_bot(self.sessions, kw.pop("bot", self.bot), **kw)

    async def row(self, bot: uuid.UUID | None = None) -> Any:
        async with self.engine.connect() as conn:
            return (
                await conn.execute(
                    select(Bot.status, Bot.pause_reasons, Bot.version).where(Bot.id == (bot or self.bot))
                )
            ).one()

    async def starts(self, bot: uuid.UUID | None = None) -> list[Any]:
        async with self.engine.connect() as conn:
            return list(
                (
                    await conn.execute(
                        select(BotStart.mode, BotStart.model_version, BotStart.confirmed_audit_id).where(
                            BotStart.bot_id == (bot or self.bot)
                        )
                    )
                ).all()
            )

    async def sql(self, stmt: Any) -> Any:
        async with self.engine.begin() as conn:
            return await conn.execute(stmt)

    async def audit(self, **kw: Any) -> int:
        values: dict[str, Any] = {
            "actor": "api",
            "action": AUDIT_ACTION_BOT_START_LIVE,
            "confirmed": True,
            "account_id": self.account,
            "bot_id": self.bot,
            "target": self.model,
        }
        values.update(kw)
        result = await self.sql(insert(AuditLog).values(values).returning(AuditLog.id))
        return int(result.scalar_one())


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


async def _world(
    engine: AsyncEngine,
    *,
    mode: str = "demo",
    model_status: str | None = None,
    host: str = HOST,
    status: str = "STOPPED",
    with_model: bool = True,
    key_checked: bool = True,
    reasons: tuple[str, ...] | None = None,
    linked: bool | None = None,
) -> World:
    checked_at = now_ms()
    async with engine.begin() as conn:
        # `env_key_set` унікальний, а допуск вимагає саме `BYBIT_<MODE>`: акаунти попередніх тестів цього воркера
        # звільняють набір (дані закомічені, а `bot_starts` append-only — видалити їх не можна).
        await conn.execute(
            update(ExchangeAccount)
            .where(ExchangeAccount.env_key_set == f"BYBIT_{mode.upper()}")
            .values(env_key_set="BYBIT_OLD_" + func.upper(func.left(func.md5(func.cast(ExchangeAccount.id, Text)), 12)))
        )
        account = await make_account(conn, mode, host_id=host)
        await conn.execute(
            update(ExchangeAccount)
            .where(ExchangeAccount.id == account)
            .values(
                env_key_set=f"BYBIT_{mode.upper()}",
                key_check_result="OK" if key_checked else None,
                key_check_at_ms=checked_at if key_checked else None,
                key_check_details={"key_fingerprint": key_fingerprint(SecretStr(KEY))} if key_checked else None,
            )
        )
        status_for_model = model_status or ("APPROVED" if mode == "live" else "CANDIDATE")
        model = await insert_model(conn, status=status_for_model, linked=linked)
        if reasons is None:
            reasons = ("MANUAL",) if status == "PAUSED" else ()
        bot = await make_bot(
            conn,
            account,
            mode,
            status=status,
            model_version=model if with_model else None,
            pause_reasons=list(reasons),
        )
    return World(
        engine=engine,
        sessions=async_sessionmaker(engine, expire_on_commit=False),
        account=account,
        bot=bot,
        model=model,
        mode=mode,
        checked_since_ms=checked_at,
    )


async def _refused(coro: Any) -> BotControlRefused:
    with pytest.raises(BotControlRefused) as refused:
        await coro
    return refused.value


# --- старт: щасливий шлях ---


async def test_demo_start_goes_to_starting_and_records_the_start(engine: AsyncEngine) -> None:
    world = await _world(engine)
    started = await world.start()
    assert started.change.status_before == "STOPPED"
    assert started.change.status_after == "STARTING"
    assert started.daily_loss is False
    row = await world.row()
    assert (row.status, list(row.pause_reasons), row.version) == ("STARTING", [], 2)
    assert await world.starts() == [("demo", world.model, None)]


async def test_start_keeps_reasons_left_after_a_stop(engine: AsyncEngine) -> None:
    world = await _world(engine)
    await world.sql(update(Bot).where(Bot.id == world.bot).values(pause_reasons=["UNKNOWN_POSITION"]))
    await world.start()
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("STARTING", ["UNKNOWN_POSITION"])


async def test_start_under_restricted_adds_daily_loss_at_once(engine: AsyncEngine) -> None:
    world = await _world(engine)
    await world.sql(update(SystemState).where(SystemState.account_id == world.account).values(risk_status="RESTRICTED"))
    started = await world.start()
    assert started.daily_loss is True
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("STARTING", ["DAILY_LOSS"])


# --- старт: відмови (бот лишається STOPPED, `bot_starts` порожня) ---


async def _assert_still_stopped(world: World) -> None:
    row = await world.row()
    assert row.status == "STOPPED"
    assert await world.starts() == []


async def test_start_is_refused_on_a_foreign_host_id(engine: AsyncEngine) -> None:
    """ТЗ §6.4: бот на комп'ютері, відмінному від `allowed_host_id` акаунта, не стартує."""
    world = await _world(engine, host="zz")
    refused = await _refused(world.start())
    assert refused.reason == "trading_blocked"
    assert refused.details["block"] == "HOST_ID_MISMATCH"
    await _assert_still_stopped(world)


async def test_start_is_refused_for_an_account_this_process_did_not_assemble(engine: AsyncEngine) -> None:
    world = await _world(engine)
    refused = await _refused(world.start(assembled=set()))
    assert refused.reason == "account_not_assembled"
    await _assert_still_stopped(world)


@pytest.mark.parametrize("case", ["not_checked_by_this_process", "never_checked"])
async def test_start_is_refused_while_the_key_is_not_checked(engine: AsyncEngine, case: str) -> None:
    world = await _world(engine, key_checked=case != "never_checked")
    since = world.checked_since_ms + 1 if case == "not_checked_by_this_process" else world.checked_since_ms
    refused = await _refused(world.start(checked_since_ms=since))
    assert refused.reason == "trading_blocked"
    assert refused.details["block"] == "KEY_NOT_CHECKED"
    await _assert_still_stopped(world)


async def _set_key_result(world: World, result: str) -> None:
    await world.sql(update(ExchangeAccount).where(ExchangeAccount.id == world.account).values(key_check_result=result))


async def test_start_is_refused_while_the_key_lacks_a_trade_permission(engine: AsyncEngine) -> None:
    """T3.12: ключ без «Ордерів», «Позицій» чи `DerivativesTrade` — боти режиму не стартують (ТЗ §14)."""
    world = await _world(engine)
    await _set_key_result(world, "TRADE_PERMISSION_MISSING")
    refused = await _refused(world.start())
    assert refused.reason == "trading_blocked"
    assert refused.details["block"] == "KEY_CHECK"
    await _assert_still_stopped(world)


async def test_start_is_refused_while_an_emergency_run_is_active(engine: AsyncEngine) -> None:
    world = await _world(engine)
    run = (
        await world.sql(insert(EmergencyRun).values(account_id=world.account, trigger="UI").returning(EmergencyRun.id))
    ).scalar_one()
    await world.sql(update(SystemState).where(SystemState.account_id == world.account).values(emergency_run_id=run))
    refused = await _refused(world.start())
    assert refused.reason == "emergency_active"
    await _assert_still_stopped(world)


async def test_start_is_refused_while_the_account_is_halted(engine: AsyncEngine) -> None:
    """`HALTED` після `RELEASED` запуску (вихід з `HALTED` — окремо, `release_halted`)."""
    world = await _world(engine)
    run = (
        await world.sql(
            insert(EmergencyRun).values(account_id=world.account, trigger="RISK_HALTED").returning(EmergencyRun.id)
        )
    ).scalar_one()
    await world.sql(
        update(SystemState)
        .where(SystemState.account_id == world.account)
        .values(risk_status="HALTED", emergency_run_id=run, risk_status_changed_at_ms=now_ms())
    )
    audit = await world.audit(action=AUDIT_ACTION_EMERGENCY_RELEASE, bot_id=None, target=None)
    ts = now_ms()
    await world.sql(
        update(EmergencyRun)
        .where(EmergencyRun.id == run)
        .values(status="RELEASED", completed_at_ms=ts, released_at_ms=ts, confirmed_audit_id=audit)
    )
    await world.sql(update(SystemState).where(SystemState.account_id == world.account).values(emergency_run_id=None))
    refused = await _refused(world.start())
    assert refused.reason == "risk_halted"
    await _assert_still_stopped(world)


@pytest.mark.parametrize(("mode", "status"), [("demo", "TRAINED"), ("demo", "RETIRED"), ("live", "CANDIDATE")])
async def test_start_is_refused_for_a_model_not_tradable_in_this_mode(
    engine: AsyncEngine, mode: str, status: str
) -> None:
    world = await _world(engine, mode=mode, model_status=status)
    refused = await _refused(world.start(confirm_audit_id=await world.audit() if mode == "live" else None))
    assert refused.reason == "model_not_tradable"
    await _assert_still_stopped(world)


@pytest.mark.parametrize("while_starting", [False, True], ids=["before", "between-check-and-write"])
@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
async def test_start_is_refused_when_the_trial_of_the_model_was_invalidated(
    engine: AsyncEngine, mode: str, while_starting: bool
) -> None:
    """T2.32, рішення 0077: допущена модель, чию спробу людина позначила недійсною, не стартує в жодному режимі."""
    world = await _world(engine, mode=mode, model_status="APPROVED")
    kw: dict[str, Any] = {"confirm_audit_id": await world.audit()} if mode == "live" else {}

    async def marked_while_loading(session: AsyncSession, model_version: str) -> object:
        await invalidate_model_trial(engine, model_version)
        return _model_stub()

    if while_starting:
        kw["model_loader"] = marked_while_loading
    else:
        await invalidate_model_trial(engine, world.model)
    refused = await _refused(world.start(**kw))
    assert refused.reason == "trial_invalidated"
    await _assert_still_stopped(world)


async def test_start_in_live_is_refused_for_a_model_without_an_admission(engine: AsyncEngine) -> None:
    """Рішення 0077: статус `APPROVED` без зв'язку з допуском hold-out Live не відкриває."""
    world = await _world(engine, mode="live", linked=False)
    refused = await _refused(world.start(confirm_audit_id=await world.audit()))
    assert refused.reason == "model_not_tradable"
    await _assert_still_stopped(world)


async def test_start_is_refused_when_the_model_files_do_not_load(engine: AsyncEngine) -> None:
    world = await _world(engine)

    async def broken(session: AsyncSession, model_version: str) -> object:
        raise ArtifactError("хеш файлу моделі не збігається з БД")

    refused = await _refused(world.start(model_loader=broken))
    assert refused.reason == "model_not_tradable"
    await _assert_still_stopped(world)


async def test_a_testnet_bot_with_a_liquidations_model_is_refused(engine: AsyncEngine) -> None:
    """Рішення 0044 (власник 2026-11-29): ліквідацій testnet-хоста немає ні в БД, ні в REST — вікна не буде ніколи."""
    world = await _world(engine, mode="testnet")

    async def with_liquidations(session: AsyncSession, model_version: str) -> object:
        return _model_stub(frozenset(DERIVATIVE_SOURCES))

    refused = await _refused(world.start(model_loader=with_liquidations))
    assert refused.reason == "liquidations_unavailable_for_mode"
    await _assert_still_stopped(world)


@pytest.mark.parametrize("mode", ["demo", "testnet"])
async def test_a_model_without_liquidations_starts_in_any_mode(engine: AsyncEngine, mode: str) -> None:
    world = await _world(engine, mode=mode)
    started = await world.start()
    assert started.change.status_after == "STARTING"


async def test_a_demo_bot_with_a_liquidations_model_starts(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="demo")

    async def with_liquidations(session: AsyncSession, model_version: str) -> object:
        return _model_stub(frozenset(DERIVATIVE_SOURCES))

    started = await world.start(model_loader=with_liquidations)
    assert started.change.status_after == "STARTING"


async def test_a_model_with_unknown_feature_columns_is_not_tradable(engine: AsyncEngine) -> None:
    world = await _world(engine)

    async def foreign(session: AsyncSession, model_version: str) -> object:
        return SimpleNamespace(metadata={"label_type": "meta", "recipe": {"feature_columns": ["alien", "log_ret_1"]}})

    refused = await _refused(world.start(model_loader=foreign))
    assert refused.reason == "model_not_tradable"
    await _assert_still_stopped(world)


async def test_start_is_refused_without_a_model(engine: AsyncEngine) -> None:
    world = await _world(engine, with_model=False)
    refused = await _refused(world.start())
    assert refused.reason == "no_model"
    await _assert_still_stopped(world)


@pytest.mark.parametrize("status", ["STARTING", "RUNNING", "ERROR", "EMERGENCY_STOP"])
async def test_start_is_refused_unless_stopped(engine: AsyncEngine, status: str) -> None:
    world = await _world(engine, status=status)
    refused = await _refused(world.start())
    assert refused.reason == "not_stopped"
    assert (await world.row()).status == status


async def test_second_active_bot_on_the_symbol_is_refused(engine: AsyncEngine) -> None:
    """ТЗ §6.2: один не-`STOPPED` бот на `(account_id, symbol)`; другий лишається `STOPPED`."""
    world = await _world(engine)
    async with engine.begin() as conn:
        await make_bot(conn, world.account, "demo", status="PAUSED", pause_reasons=["MANUAL"])
    refused = await _refused(world.start())
    assert refused.reason == "symbol_busy"
    await _assert_still_stopped(world)


async def test_unknown_bot_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine)
    refused = await _refused(world.start(bot=uuid.uuid4()))
    assert refused.reason == "bot_not_found"


# --- старт Live: підтвердження людини, одноразове й прив'язане ---


async def test_live_start_with_a_fresh_confirmation_records_it(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live")
    audit = await world.audit()
    await world.start(confirm_audit_id=audit)
    assert (await world.row()).status == "STARTING"
    assert await world.starts() == [("live", world.model, audit)]


async def test_live_start_without_confirmation_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live")
    refused = await _refused(world.start())
    assert refused.reason == "confirmation_required"
    await _assert_still_stopped(world)


@pytest.mark.parametrize(
    "case", ["other_bot", "other_model", "unconfirmed", "other_action", "stale", "other_account", "missing"]
)
async def test_live_start_with_a_wrong_confirmation_is_refused(engine: AsyncEngine, case: str) -> None:
    world = await _world(engine, mode="live")
    cases: dict[str, dict[str, Any]] = {
        "other_bot": {"bot_id": uuid.uuid4()},
        "other_model": {"target": "m-other"},
        "unconfirmed": {"confirmed": False},
        "other_action": {"action": AUDIT_ACTION_EMERGENCY_RELEASE},
        "stale": {"ts_ms": now_ms() - LIVE_START_CONFIRM_MAX_AGE_MS - 1_000},
        "other_account": {"account_id": uuid.uuid4()},
        "missing": {},
    }
    overrides = cases[case]
    audit = await world.audit(**overrides)
    refused = await _refused(world.start(confirm_audit_id=audit + 10_000_000 if case == "missing" else audit))
    assert refused.reason == "confirmation_rejected"
    await _assert_still_stopped(world)


async def test_live_confirmation_is_single_use(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live")
    audit = await world.audit()
    await world.start(confirm_audit_id=audit)
    await stop_bot(world.sessions, world.bot)
    refused = await _refused(world.start(confirm_audit_id=audit))
    assert refused.reason == "confirmation_rejected"
    assert (await world.row()).status == "STOPPED"
    assert len(await world.starts()) == 1


async def test_demo_start_ignores_no_confirmation_but_rejects_a_wrong_one(engine: AsyncEngine) -> None:
    """Demo/Testnet підтвердження не потребують; передане чуже — однаково відмова (не мовчазне ігнорування)."""
    world = await _world(engine)
    other = await world.audit(bot_id=uuid.uuid4())
    refused = await _refused(world.start(confirm_audit_id=other))
    assert refused.reason == "confirmation_rejected"
    await _assert_still_stopped(world)


# --- тригер БД: другий рубіж для Live ---


async def _insert_start(world: World, **kw: Any) -> None:
    values: dict[str, Any] = {
        "bot_id": world.bot,
        "account_id": world.account,
        "mode": world.mode,
        "model_version": world.model,
        "confirmed_audit_id": None,
        "started_at_ms": now_ms(),
    }
    values.update(kw)
    await world.sql(insert(BotStart).values(values))


@pytest.mark.parametrize(
    "case", ["no_audit", "other_bot", "other_model", "unconfirmed", "stale", "reused", "other_action"]
)
async def test_db_rejects_a_live_start_without_a_matching_fresh_confirmation(engine: AsyncEngine, case: str) -> None:
    world = await _world(engine, mode="live")
    cases: dict[str, dict[str, Any]] = {
        "other_bot": {"bot_id": uuid.uuid4()},
        "other_model": {"target": "m-other"},
        "unconfirmed": {"confirmed": False},
        "stale": {"ts_ms": now_ms() - LIVE_START_CONFIRM_MAX_AGE_MS - 1_000},
        "other_action": {"action": AUDIT_ACTION_EMERGENCY_RELEASE},
    }
    overrides = cases.get(case, {})
    audit = None if case == "no_audit" else await world.audit(**overrides)
    if case == "reused":
        await _insert_start(world, confirmed_audit_id=audit)
    with pytest.raises(DBAPIError):
        await _insert_start(world, confirmed_audit_id=audit)


async def test_db_bot_starts_are_append_only(engine: AsyncEngine) -> None:
    world = await _world(engine)
    await _insert_start(world)
    with pytest.raises(DBAPIError):
        await world.sql(update(BotStart).where(BotStart.bot_id == world.bot).values(started_at_ms=1))


async def test_db_bot_start_mode_must_match_the_bot(engine: AsyncEngine) -> None:
    world = await _world(engine)
    with pytest.raises(DBAPIError):
        await _insert_start(world, mode="testnet")


# --- ручна пауза, зняття MANUAL, зупинка ---


async def test_pause_and_resume_a_running_bot(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    change = await pause_bot(world.sessions, world.bot)
    assert change is not None
    assert (change.status_after, change.reasons_after) == ("PAUSED", ("MANUAL",))
    assert await pause_bot(world.sessions, world.bot) is None  # повтор нічого не змінює
    resumed = await resume_bot(world.sessions, world.bot, settings=SETTINGS, checked_since_ms=world.checked_since_ms)
    assert resumed is not None
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("RUNNING", [])


async def test_resume_keeps_the_pause_while_an_auto_reason_stands(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED", reasons=("MANUAL", "DAILY_LOSS"))
    await resume_bot(world.sessions, world.bot, settings=SETTINGS, checked_since_ms=world.checked_since_ms)
    assert list((await world.row()).pause_reasons) == ["DAILY_LOSS"]
    async with world.sessions() as session, session.begin():
        await remove_pause_reason(session, world.bot, "DAILY_LOSS")
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("RUNNING", [])


async def test_resume_to_running_is_refused_while_the_account_is_blocked(engine: AsyncEngine) -> None:
    """`PAUSED → RUNNING` — лише при порожньому допуску акаунта (b2 §4); інакше бот лишається `PAUSED`."""
    world = await _world(engine, status="PAUSED")
    refused = await _refused(
        resume_bot(world.sessions, world.bot, settings=SETTINGS, checked_since_ms=world.checked_since_ms + 1)
    )
    assert refused.reason == "trading_blocked"
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("PAUSED", ["MANUAL"])


async def test_resume_to_running_is_refused_while_the_key_lacks_a_trade_permission(engine: AsyncEngine) -> None:
    world = await _world(engine, status="PAUSED")
    await _set_key_result(world, "TRADE_PERMISSION_MISSING")
    refused = await _refused(
        resume_bot(world.sessions, world.bot, settings=SETTINGS, checked_since_ms=world.checked_since_ms)
    )
    assert refused.reason == "trading_blocked"
    assert refused.details["block"] == "KEY_CHECK"
    row = await world.row()
    assert (row.status, list(row.pause_reasons)) == ("PAUSED", ["MANUAL"])


@pytest.mark.parametrize("status", ["STOPPED", "ERROR", "EMERGENCY_STOP"])
async def test_pause_is_refused_for_inactive_bots(engine: AsyncEngine, status: str) -> None:
    world = await _world(engine, status=status)
    refused = await _refused(pause_bot(world.sessions, world.bot))
    assert refused.reason == "not_active"


@pytest.mark.parametrize("status", ["STARTING", "RUNNING", "PAUSED", "RECONCILING", "ERROR"])
async def test_stop(engine: AsyncEngine, status: str) -> None:
    world = await _world(engine, status=status)
    change = await stop_bot(world.sessions, world.bot)
    assert change is not None
    assert (await world.row()).status == "STOPPED"


async def test_stop_is_refused_from_emergency_stop(engine: AsyncEngine) -> None:
    world = await _world(engine, status="EMERGENCY_STOP")
    refused = await _refused(stop_bot(world.sessions, world.bot))
    assert refused.reason == "emergency_stop"
    assert (await world.row()).status == "EMERGENCY_STOP"


@pytest.mark.parametrize("state", ["SUBMITTING", "SUBMISSION_UNKNOWN"])
async def test_stop_from_error_is_refused_while_a_submission_is_unresolved(engine: AsyncEngine, state: str) -> None:
    world = await _world(engine, status="ERROR")
    async with engine.begin() as conn:
        await make_order(conn, world.account, "demo", world.bot, state=state)
    refused = await _refused(stop_bot(world.sessions, world.bot))
    assert refused.reason == "orders_in_flight"
    assert (await world.row()).status == "ERROR"


async def test_stop_with_an_open_position_is_refused_and_does_not_close_it(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    await world.sql(insert(Position).values(position_values(world.bot, world.account)))
    refused = await _refused(stop_bot(world.sessions, world.bot))
    assert refused.reason == "position_open"
    assert (await world.row()).status == "RUNNING"
    async with engine.connect() as conn:
        assert (await conn.execute(select(Position.status).where(Position.bot_id == world.bot))).scalar_one() == "OPEN"


async def test_stop_with_an_open_order_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    async with engine.begin() as conn:
        await make_order(conn, world.account, "demo", world.bot, state="OPEN", exchange_order_id="ex-t5")
    refused = await _refused(stop_bot(world.sessions, world.bot))
    assert refused.reason == "orders_in_flight"
    assert (await world.row()).status == "RUNNING"


# --- конкурентні команди: OCC без втрачених змін ---


async def test_two_concurrent_starts_start_the_bot_once(engine: AsyncEngine) -> None:
    world = await _world(engine)
    results = await asyncio.gather(world.start(), world.start(), return_exceptions=True)
    refused = [r for r in results if isinstance(r, BotControlRefused)]
    assert len(refused) == 1, results
    assert refused[0].reason == "not_stopped"
    assert (await world.row()).status == "STARTING"
    assert len(await world.starts()) == 1


async def test_two_concurrent_live_starts_with_one_confirmation_start_once(engine: AsyncEngine) -> None:
    world = await _world(engine, mode="live")
    audit = await world.audit()
    results = await asyncio.gather(
        world.start(confirm_audit_id=audit), world.start(confirm_audit_id=audit), return_exceptions=True
    )
    assert sum(isinstance(r, BotControlRefused) for r in results) == 1, results
    assert await world.starts() == [("live", world.model, audit)]


async def test_concurrent_pause_and_stop_both_apply(engine: AsyncEngine) -> None:
    world = await _world(engine, status="RUNNING")
    results = await asyncio.gather(
        pause_bot(world.sessions, world.bot), stop_bot(world.sessions, world.bot), return_exceptions=True
    )
    row = await world.row()
    assert row.status == "STOPPED"
    paused = results[0]
    if isinstance(paused, BotControlRefused):
        # Зупинка встигла першою: пауза `STOPPED`-бота не має сенсу.
        assert paused.reason == "not_active"
        assert (list(row.pause_reasons), row.version) == ([], 2)
    else:
        assert list(row.pause_reasons) == ["MANUAL"]
        assert row.version == 3


async def test_concurrent_start_and_pause_never_lose_a_change(engine: AsyncEngine) -> None:
    world = await _world(engine)
    results = await asyncio.gather(world.start(), pause_bot(world.sessions, world.bot), return_exceptions=True)
    assert not isinstance(results[0], BaseException), results
    row = await world.row()
    assert row.status == "STARTING"
    if isinstance(results[1], BotControlRefused):
        assert (list(row.pause_reasons), row.version) == ([], 2)
    else:
        assert (list(row.pause_reasons), row.version) == (["MANUAL"], 3)


async def test_a_concurrent_status_write_is_retried_on_the_fresh_row(engine: AsyncEngine) -> None:
    """Програна гонка OCC: інший писач дописав причину між читанням і записом — старт застосовується до свіжого
    рядка, причина не губиться."""
    world = await _world(engine)
    raced = [False]

    class _Racing(AsyncSession):
        async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:  # type: ignore[override]
            table = getattr(statement, "table", None)
            if not raced[0] and getattr(table, "name", None) == "bots" and statement.is_dml:
                raced[0] = True
                async with engine.begin() as other:
                    await other.execute(
                        update(Bot)
                        .where(Bot.id == world.bot)
                        .values(version=Bot.version + 1, pause_reasons=["UNKNOWN_POSITION"])
                    )
            return await super().execute(statement, *args, **kwargs)

    world.sessions = async_sessionmaker(engine, class_=_Racing, expire_on_commit=False)
    await world.start()
    assert raced[0]
    row = await world.row()
    assert (row.status, list(row.pause_reasons), row.version) == ("STARTING", ["UNKNOWN_POSITION"], 3)


async def test_other_symbol_bot_of_the_same_account_starts(engine: AsyncEngine) -> None:
    world = await _world(engine)
    async with engine.begin() as conn:
        await make_bot(conn, world.account, "demo", status="RUNNING")
        model = await insert_model(conn, symbol=OTHER_SYMBOL)  # модель торгує лише свій символ (T5.19)
        other = await make_bot(conn, world.account, "demo", status="STOPPED", symbol=OTHER_SYMBOL, model_version=model)
    assert SYMBOL != OTHER_SYMBOL
    await world.start(bot=other)
    assert (await world.row(other)).status == "STARTING"


# --- гард БД: вихід зі STOPPED лише з рядком `bot_starts` цієї транзакції ---

LIVE = "live"


@pytest.mark.parametrize("mode", ["demo", LIVE])
@pytest.mark.parametrize("status", ["STARTING", "RUNNING", "PAUSED", "RECONCILING"])
async def test_db_refuses_a_raw_activation_without_a_start_row(engine: AsyncEngine, mode: str, status: str) -> None:
    world = await _world(engine, mode=mode)
    values: dict[str, Any] = {"status": status}
    if status == "PAUSED":
        values["pause_reasons"] = ["MANUAL"]
    expected = "requires a bot_starts row" if status == "STARTING" else "STOPPED -> STARTING only"
    with pytest.raises(DBAPIError, match=expected):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(**values))
    await _assert_still_stopped(world)


@pytest.mark.parametrize("status", ["RUNNING", "PAUSED", "RECONCILING"])
async def test_db_start_never_jumps_past_starting_even_with_a_start_row(engine: AsyncEngine, status: str) -> None:
    world = await _world(engine)
    values: dict[str, Any] = {"status": status}
    if status == "PAUSED":
        values["pause_reasons"] = ["MANUAL"]

    async def jump() -> None:
        async with engine.begin() as conn:
            await conn.execute(
                insert(BotStart).values(
                    bot_id=world.bot,
                    account_id=world.account,
                    mode="demo",
                    model_version=world.model,
                    started_at_ms=now_ms(),
                )
            )
            await conn.execute(update(Bot).where(Bot.id == world.bot).values(**values))

    with pytest.raises(DBAPIError, match="STOPPED -> STARTING only"):
        await jump()
    await _assert_still_stopped(world)


@pytest.mark.parametrize("mode", ["demo", LIVE])
@pytest.mark.parametrize("before", ["ERROR", "EMERGENCY_STOP"])
@pytest.mark.parametrize("after", ["STARTING", "RUNNING", "RECONCILING"])
async def test_db_never_activates_a_bot_from_error_or_emergency_stop(
    engine: AsyncEngine, mode: str, before: str, after: str
) -> None:
    """Сирий шлях `STOPPED → ERROR → активний` чи `EMERGENCY_STOP → RUNNING` повз старт — відмова БД."""
    world = await _world(engine, mode=mode, status=before)
    with pytest.raises(DBAPIError, match="only to STOPPED"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(status=after))
    assert (await world.row()).status == before


@pytest.mark.parametrize("status", ["STARTING", "RUNNING", "ERROR", "EMERGENCY_STOP"])
async def test_db_refuses_to_create_an_active_live_bot(engine: AsyncEngine, status: str) -> None:
    world = await _world(engine, mode=LIVE)
    stmt = insert(Bot).values(
        account_id=world.account,
        mode=world.mode,
        symbol=OTHER_SYMBOL,
        timeframe="1h",
        status=status,
        model_version=world.model,
    )
    with pytest.raises(DBAPIError, match="created STOPPED"):
        await world.sql(stmt)


async def test_db_allows_creating_an_active_demo_bot(engine: AsyncEngine) -> None:
    """Обмеження вставки — лише для Live (Demo/Testnet-фікстури й далі створюють активних ботів)."""
    world = await _world(engine)
    async with engine.begin() as conn:
        bot = await make_bot(conn, world.account, "demo", status="RUNNING", symbol=OTHER_SYMBOL)
    assert (await world.row(bot)).status == "RUNNING"


async def test_start_is_refused_while_a_filled_entry_has_no_position_yet(engine: AsyncEngine) -> None:
    """Вхід виконався, бота зупинили до того, як PPM зв'язав позицію: старт чекає звірки (`ERROR` для людини)."""
    world = await _world(engine, status="RUNNING")
    async with engine.begin() as conn:
        await make_order(
            conn,
            world.account,
            "demo",
            world.bot,
            state="FILLED",
            exchange_order_id="ex-t5-f",
            filled_qty=Decimal("0.010"),
        )
    await stop_bot(world.sessions, world.bot)
    refused = await _refused(world.start())
    assert refused.reason == "orders_in_flight"
    await _assert_still_stopped(world)


async def test_db_refuses_activation_with_a_start_row_of_another_transaction(engine: AsyncEngine) -> None:
    """Рядок `bot_starts` попереднього старту (інша транзакція) не дає повторно активувати бота."""
    world = await _world(engine)
    await _insert_start(world)
    with pytest.raises(DBAPIError, match="requires a bot_starts row"):
        await world.sql(update(Bot).where(Bot.id == world.bot).values(status="STARTING"))


async def test_db_refuses_the_status_writer_without_the_start_operation(engine: AsyncEngine) -> None:
    """`mark_bot_start` напряму (повз `start_bot`) Live-бота не запускає: перехід прив'язаний до `bot_starts`."""
    world = await _world(engine, mode=LIVE)
    with pytest.raises(DBAPIError, match="requires a bot_starts row"):
        async with world.sessions() as session, session.begin():
            await mark_bot_start(session, world.bot)
    await _assert_still_stopped(world)


async def test_db_allows_stopped_to_error(engine: AsyncEngine) -> None:
    """`STOPPED → ERROR` (OPEN-позиція `STOPPED`-бота, стартова звірка T4.4) — не старт, гард не заважає."""
    world = await _world(engine)
    await world.sql(update(Bot).where(Bot.id == world.bot).values(status="ERROR"))
    assert (await world.row()).status == "ERROR"


async def _other_model(world: World) -> str:
    async with world.engine.begin() as conn:
        return await insert_model(conn)


async def test_db_start_row_must_carry_the_bot_model(engine: AsyncEngine) -> None:
    world = await _world(engine)
    other = await _other_model(world)

    async def start_with_other_model() -> None:
        async with engine.begin() as conn:
            await conn.execute(
                insert(BotStart).values(
                    bot_id=world.bot, account_id=world.account, mode="demo", model_version=other, started_at_ms=now_ms()
                )
            )
            await conn.execute(update(Bot).where(Bot.id == world.bot).values(status="STARTING"))

    with pytest.raises(DBAPIError, match="requires a bot_starts row"):
        await start_with_other_model()
    await _assert_still_stopped(world)


# --- свіжість: не з майбутнього, не за часом викликача ---


async def test_live_confirmation_from_the_future_is_refused(engine: AsyncEngine) -> None:
    world = await _world(engine, mode=LIVE)
    audit = await world.audit(ts_ms=now_ms() + 60_000)
    refused = await _refused(world.start(confirm_audit_id=audit))
    assert refused.reason == "confirmation_rejected"
    await _assert_still_stopped(world)


async def test_db_freshness_uses_db_time_not_the_callers_started_at(engine: AsyncEngine) -> None:
    """Старе підтвердження з `started_at_ms`, підігнаним під нього, тригер однаково відхиляє."""
    world = await _world(engine, mode=LIVE)
    old = now_ms() - 3 * 86_400_000
    audit = await world.audit(ts_ms=old)
    with pytest.raises(DBAPIError):
        await _insert_start(world, confirmed_audit_id=audit, started_at_ms=old + 1)


async def test_db_rejects_a_confirmation_from_the_future(engine: AsyncEngine) -> None:
    world = await _world(engine, mode=LIVE)
    audit = await world.audit(ts_ms=now_ms() + 60_000)
    with pytest.raises(DBAPIError):
        await _insert_start(world, confirmed_audit_id=audit)


# --- стан змінився між читанням і записом: повторні перевірки в транзакції запису ---


def _loader_doing(action: Any) -> Any:
    """`model_loader` іде після всіх перевірок читання і до транзакції запису — місце для гонки."""

    async def loader(session: AsyncSession, model_version: str) -> object:
        await action()
        return _model_stub()

    return loader


async def test_emergency_stop_after_the_checks_refuses_the_start(engine: AsyncEngine) -> None:
    world = await _world(engine)

    async def emergency() -> None:
        run = (
            await world.sql(
                insert(EmergencyRun).values(account_id=world.account, trigger="UI").returning(EmergencyRun.id)
            )
        ).scalar_one()
        await world.sql(update(SystemState).where(SystemState.account_id == world.account).values(emergency_run_id=run))

    refused = await _refused(world.start(model_loader=_loader_doing(emergency)))
    assert refused.reason == "emergency_active"
    await _assert_still_stopped(world)


async def test_restricted_after_the_checks_adds_daily_loss(engine: AsyncEngine) -> None:
    world = await _world(engine)

    async def restricted() -> None:
        await world.sql(
            update(SystemState).where(SystemState.account_id == world.account).values(risk_status="RESTRICTED")
        )

    started = await world.start(model_loader=_loader_doing(restricted))
    assert started.daily_loss is True
    assert list((await world.row()).pause_reasons) == ["DAILY_LOSS"]


async def test_another_bot_on_the_symbol_after_the_checks_refuses_the_start(engine: AsyncEngine) -> None:
    world = await _world(engine)

    async def other_bot() -> None:
        async with engine.begin() as conn:
            await make_bot(conn, world.account, "demo", status="RUNNING")

    refused = await _refused(world.start(model_loader=_loader_doing(other_bot)))
    assert refused.reason == "symbol_busy"
    await _assert_still_stopped(world)


async def test_model_retired_after_the_checks_refuses_the_start(engine: AsyncEngine) -> None:
    world = await _world(engine)

    async def retire() -> None:
        await world.sql(
            update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(status="RETIRED")
        )

    refused = await _refused(world.start(model_loader=_loader_doing(retire)))
    assert refused.reason == "model_not_tradable"
    await _assert_still_stopped(world)


async def test_bot_model_changed_after_the_checks_refuses_the_start(engine: AsyncEngine) -> None:
    world = await _world(engine)
    other = await _other_model(world)

    async def change() -> None:
        await world.sql(update(Bot).where(Bot.id == world.bot).values(model_version=other))

    refused = await _refused(world.start(model_loader=_loader_doing(change)))
    assert refused.reason == "bot_changed"
    await _assert_still_stopped(world)


@pytest.mark.parametrize("leftover", ["position", "order"])
async def test_start_is_refused_while_the_stopped_bot_has_its_own_position_or_order(
    engine: AsyncEngine, leftover: str
) -> None:
    """Пізній fill після зупинки: позицію `STOPPED`-бота аналізує людина (`ERROR` стартової звірки), не старт."""
    world = await _world(engine)
    async with engine.begin() as conn:
        if leftover == "position":
            await conn.execute(insert(Position).values(position_values(world.bot, world.account)))
        else:
            await make_order(
                conn, world.account, "demo", world.bot, state="OPEN", exchange_order_id="ex-t5", reduce_only=True
            )
    refused = await _refused(world.start())
    assert refused.reason == ("position_open" if leftover == "position" else "orders_in_flight")
    await _assert_still_stopped(world)


async def test_start_gives_up_when_the_risk_state_is_locked(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Монітор тримає `system_state FOR UPDATE` довше за межу — `locked`, бот лишається `STOPPED`."""
    monkeypatch.setattr(bot_control, "COMMAND_LOCK_TIMEOUT_MS", 200)
    world = await _world(engine)
    async with engine.connect() as holder:
        await holder.begin()
        await holder.execute(
            select(SystemState.account_id).where(SystemState.account_id == world.account).with_for_update()
        )
        refused = await _refused(world.start())
        await holder.rollback()
    assert refused.reason == "locked"
    await _assert_still_stopped(world)


# --- модель іншого ринку (T5.19) ---


FOREIGN_MARKETS = [
    pytest.param({"trade_symbol": OTHER_SYMBOL}, "symbol", id="symbol"),
    pytest.param({"timeframe": "4h"}, "timeframe", id="timeframe"),
]


async def _to_foreign_market(world: World, market: dict[str, str]) -> None:
    await world.sql(update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(**market))


@pytest.mark.parametrize("mode", ["demo", "testnet", LIVE])
@pytest.mark.parametrize(("market", "field"), FOREIGN_MARKETS)
async def test_start_is_refused_for_a_model_of_another_market(
    engine: AsyncEngine, mode: str, market: dict[str, str], field: str
) -> None:
    """Раніше бот стартував, а gate мовчки відхиляв кожен сигнал. Файли моделі не читаються; підтвердження Live
    лишається невикористаним."""
    world = await _world(engine, mode=mode)
    await _to_foreign_market(world, market)

    async def never(session: AsyncSession, model_version: str) -> object:
        raise AssertionError("файли моделі чужого ринку читати нема чого")

    audit = await world.audit() if mode == LIVE else None
    refused = await _refused(world.start(confirm_audit_id=audit, model_loader=never))
    assert refused.reason == "model_market_differs"
    assert refused.details["field"] == field
    assert refused.details["model_version"] == world.model
    assert refused.details["model_value"] == next(iter(market.values()))
    assert refused.details["bot_value"] == {"symbol": SYMBOL, "timeframe": "1h"}[field]
    assert await world.starts() == []
    await _assert_still_stopped(world)


@pytest.mark.parametrize(("market", "field"), FOREIGN_MARKETS)
async def test_start_rechecks_the_model_market_in_the_write(
    engine: AsyncEngine, market: dict[str, str], field: str
) -> None:
    world = await _world(engine)
    refused = await _refused(world.start(model_loader=_loader_doing(lambda: _to_foreign_market(world, market))))
    assert (refused.reason, refused.details["field"]) == ("model_market_differs", field)
    assert await world.starts() == []
    await _assert_still_stopped(world)


async def test_untradable_status_is_reported_before_the_market(engine: AsyncEngine) -> None:
    world = await _world(engine, model_status="RETIRED")
    await _to_foreign_market(world, {"trade_symbol": OTHER_SYMBOL})
    assert (await _refused(world.start())).reason == "model_not_tradable"
