"""Версії `risk_config` (ТЗ §8.1, §8.2; T4.1): послаблення лише з підтвердженням, strict JSON, акаунти окремо."""

from __future__ import annotations

import json
import traceback
import uuid
from collections.abc import AsyncIterator
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from pydantic import ValidationError
from sqlalchemy import insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.models import AUDIT_ACTION_RISK_LOOSEN
from app.risk import config as config_module
from app.risk.config import (
    LOOSER_WHEN,
    LimitsChange,
    Looser,
    RiskConfigLooseningUnconfirmed,
    RiskConfigMissing,
    RiskConfigUnreadable,
    assess_limits_change,
    load_risk_limits,
    loosened_fields,
    read_limits,
    save_risk_limits,
)
from app.risk.limits import RiskLimits
from app.risk.models import RiskConfig
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.db.dbutil import make_engine
from tests.db.factories import add_risk_config_row, make_account, make_audit
from tests.risk.conftest import limits

__all__ = ["migrated_db", "owner_db", "test_db_lock", "test_db_url"]

D = Decimal


# ---------------------------------------------------------------- чиста логіка послаблення


def test_every_limit_field_has_a_direction() -> None:
    assert set(LOOSER_WHEN) == set(RiskLimits.model_fields)


def test_identical_limits_are_not_loosening() -> None:
    assert loosened_fields(limits(), limits()) == ()


def _step(name: str, value: Decimal | int) -> tuple[Decimal | int, Decimal | int]:
    """Значення на крок вище й нижче за `value` з урахуванням типу поля."""
    if isinstance(value, int):
        return value + 1, value - 1
    return value * D("1.1"), value * D("0.9")


_BASE = limits(max_funding_rate_abs=D("0.001"))


@pytest.mark.parametrize("name", sorted(LOOSER_WHEN), ids=sorted(LOOSER_WHEN))
def test_each_field_loosens_only_in_its_direction(name: str) -> None:
    value = getattr(_BASE, name)
    higher, lower = _step(name, value)
    up = _BASE.model_copy(update={name: higher})
    down = _BASE.model_copy(update={name: lower})
    RiskLimits.model_validate(up.model_dump())
    RiskLimits.model_validate(down.model_dump())
    looser, tighter = (up, down) if LOOSER_WHEN[name] is Looser.HIGHER else (down, up)
    assert loosened_fields(_BASE, looser) == (name,)
    assert loosened_fields(_BASE, tighter) == ()


def test_disabling_funding_check_is_loosening_and_enabling_is_not() -> None:
    on = limits(max_funding_rate_abs=D("0.001"))
    off = limits()
    assert loosened_fields(on, off) == ("max_funding_rate_abs",)
    assert loosened_fields(off, on) == ()


def test_first_version_is_compared_with_defaults_except_required_fields() -> None:
    assert loosened_fields(None, limits(min_equity_usd=D("1"), max_notional_per_symbol_usd=D("10000000"))) == ()
    assert loosened_fields(None, limits(risk_per_trade_pct=D("0.01"))) == ("risk_per_trade_pct",)
    assert loosened_fields(None, limits(cooldown_bars=4, max_leverage=D(5))) == ("max_leverage", "cooldown_bars")
    assert loosened_fields(None, limits(risk_per_trade_pct=D("0.004"), cooldown_bars=10)) == ()


# ---------------------------------------------------------------- БД


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def sessions(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def _account(engine: AsyncEngine) -> uuid.UUID:
    async with engine.begin() as conn:
        return await make_account(conn)


async def _audit(engine: AsyncEngine, account: uuid.UUID, *, confirmed: bool = True) -> int:
    async with engine.begin() as conn:
        return await make_audit(conn, AUDIT_ACTION_RISK_LOOSEN, confirmed=confirmed, account_id=account)


@pytest.mark.asyncio
async def test_missing_config_is_an_error_not_defaults(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    account = await _account(engine)
    async with sessions() as session:
        with pytest.raises(RiskConfigMissing):
            await load_risk_limits(session, account)


@pytest.mark.asyncio
async def test_versions_grow_and_latest_round_trips_exactly(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    account = await _account(engine)
    first = limits(max_funding_rate_abs=D("0.00075"))
    second = first.model_copy(update={"risk_per_trade_pct": D("0.0025")})
    async with sessions() as session, session.begin():
        saved = await save_risk_limits(session, account, first)
    assert saved.version == 1
    async with sessions() as session, session.begin():
        saved = await save_risk_limits(session, account, second)
    assert saved.version == 2
    async with sessions() as session:
        current = await load_risk_limits(session, account)
        rows = (await session.execute(select(RiskConfig).where(RiskConfig.account_id == account))).scalars().all()
    assert current.version == 2
    assert current.limits == second
    assert type(current.limits.risk_per_trade_pct) is Decimal
    assert [(row.version, row.loosening, row.confirmed_audit_id) for row in rows] == [
        (1, False, None),
        (2, False, None),
    ]
    # Decimal зберігається рядком, без float.
    assert rows[1].params["risk_per_trade_pct"] == "0.0025"


@pytest.mark.asyncio
async def test_loosening_without_confirmation_writes_nothing(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    account = await _account(engine)
    async with sessions() as session, session.begin():
        await save_risk_limits(session, account, limits())
    async with sessions() as session, session.begin():
        with pytest.raises(RiskConfigLooseningUnconfirmed, match="max_open_positions") as caught:
            await save_risk_limits(session, account, limits(max_open_positions=5))
        assert caught.value.fields == ("max_open_positions",)
    async with sessions() as session:
        assert (await load_risk_limits(session, account)).version == 1


@pytest.mark.asyncio
async def test_loosening_with_confirmed_audit_of_the_account_is_recorded(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    account = await _account(engine)
    audit = await _audit(engine, account)
    async with sessions() as session, session.begin():
        await save_risk_limits(session, account, limits())
        saved = await save_risk_limits(session, account, limits(max_open_positions=5), confirmed_audit_id=audit)
    async with sessions() as session:
        row = (
            await session.execute(
                select(RiskConfig).where(RiskConfig.account_id == account, RiskConfig.version == saved.version)
            )
        ).scalar_one()
    assert (row.loosening, row.confirmed_audit_id) == (True, audit)


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", ["unconfirmed", "other_account"])
async def test_database_rejects_bad_confirmation(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], problem: str
) -> None:
    account = await _account(engine)
    other = await _account(engine)
    audit = await _audit(engine, other if problem == "other_account" else account, confirmed=problem != "unconfirmed")
    async with sessions() as session:
        with pytest.raises(DBAPIError, match=AUDIT_ACTION_RISK_LOOSEN):
            async with session.begin():
                await save_risk_limits(session, account, limits(max_open_positions=5), confirmed_audit_id=audit)


@pytest.mark.asyncio
async def test_accounts_are_independent(engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]) -> None:
    demo = await _account(engine)
    live = await _account(engine)
    async with sessions() as session, session.begin():
        await save_risk_limits(session, demo, limits(risk_per_trade_pct=D("0.002")))
        await save_risk_limits(session, demo, limits(risk_per_trade_pct=D("0.001")))
        await save_risk_limits(session, live, limits())
    async with sessions() as session:
        assert (await load_risk_limits(session, demo)).version == 2
        live_current = await load_risk_limits(session, live)
    assert (live_current.version, live_current.limits.risk_per_trade_pct) == (1, D("0.005"))


@pytest.mark.asyncio
async def test_corrupt_params_fail_validation(engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]) -> None:
    account = await _account(engine)
    async with sessions() as session, session.begin():
        await save_risk_limits(session, account, limits())
    # append-only: зіпсувати рядок неможливо — тому нова версія напряму, в обхід `save_risk_limits`: значення поза
    # межами схеми і зайве поле.
    async with sessions() as session, session.begin():
        params = (await session.execute(select(RiskConfig.params).where(RiskConfig.account_id == account))).scalar_one()
        bad = {**params, "risk_per_trade_pct": "0.5", "unknown": "1"}
        await session.execute(insert(RiskConfig).values(account_id=account, version=2, params=bad, loosening=False))
    async with sessions() as session:
        with pytest.raises(ValidationError):
            await load_risk_limits(session, account)


def test_unreadable_error_is_not_a_missing_config_and_hides_the_row() -> None:
    """Монітор ловить `ValueError`, а `RiskConfigMissing` дав би поблажку першої версії."""
    assert issubclass(RiskConfigUnreadable, ValueError)
    assert not issubclass(RiskConfigUnreadable, RiskConfigMissing | ValidationError)
    value = str(D("98765") / 100_000)  # не літералом: рядок коду тесту потрапляє в трасування
    with pytest.raises(RiskConfigUnreadable) as caught:
        read_limits(7, {"risk_per_trade_pct": value})
    assert caught.value.version == 7
    assert value not in "".join(traceback.format_exception(caught.value))


@pytest.mark.asyncio
@pytest.mark.parametrize("readable_before", [True, False], ids=["after-a-readable-version", "only-row"])
@pytest.mark.parametrize(
    "new",
    [
        limits(),
        limits(risk_per_trade_pct=D("0.0001"), max_leverage=D(1)),
        limits(max_notional_per_symbol_usd=D(10**12)),
    ],
    ids=["defaults", "tight", "huge-notional"],
)
async def test_save_over_an_unreadable_version_needs_confirmation(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], readable_before: bool, new: RiskLimits
) -> None:
    account = await _account(engine)
    if readable_before:
        async with sessions() as session, session.begin():
            await save_risk_limits(session, account, limits())
    async with engine.begin() as conn:
        broken = await add_risk_config_row(conn, account, {"bogus": "1"})
    async with sessions() as session, session.begin():
        change = await assess_limits_change(session, account, new)
        with pytest.raises(RiskConfigLooseningUnconfirmed) as caught:
            await save_risk_limits(session, account, new)
    assert (change.previous, change.unreadable_version, change.loosened) == (None, broken, tuple(LOOSER_WHEN))
    assert (caught.value.fields, caught.value.unreadable_version) == (tuple(LOOSER_WHEN), broken)
    audit = await _audit(engine, account)
    async with sessions() as session, session.begin():
        saved = await save_risk_limits(session, account, new, confirmed_audit_id=audit)
    async with sessions() as session:
        current = await load_risk_limits(session, account)
        rows = (
            await session.execute(
                select(RiskConfig.loosening, RiskConfig.confirmed_audit_id)
                .where(RiskConfig.account_id == account)
                .order_by(RiskConfig.version.desc())
            )
        ).all()
    assert (saved.version, current.version, current.limits) == (broken + 1, broken + 1, new)
    assert tuple(rows[0]) == (True, audit)


def _params(value: RiskLimits) -> dict[str, Any]:
    params: dict[str, Any] = json.loads(value.model_dump_json())
    return params


@pytest.mark.asyncio
@pytest.mark.parametrize("has_version", [True, False], ids=["over-v1", "first-version"])
@pytest.mark.parametrize(
    "rival",
    [{"bogus": "1"}, _params(limits(risk_per_trade_pct=D("0.001")))],
    ids=["unreadable", "stricter"],
)
async def test_version_committed_between_read_and_write_is_a_conflict_not_a_silent_loosening(
    engine: AsyncEngine,
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    rival: dict[str, Any],
    has_version: bool,
) -> None:
    """Послаблення рахується за однією версією, а поверх уже інша: запис без підтвердження — конфлікт `UNIQUE`."""
    account = await _account(engine)
    if has_version:
        async with sessions() as session, session.begin():
            await save_risk_limits(session, account, limits())
    original = config_module.assess_limits_change

    async def assess_then_lose_the_race(session: AsyncSession, account_id: uuid.UUID, new: RiskLimits) -> LimitsChange:
        change = await original(session, account_id, new)
        async with engine.begin() as conn:
            await add_risk_config_row(conn, account, rival)
        return change

    new = limits(risk_per_trade_pct=D("0.004"))  # посилення проти v1 і дефолтів, послаблення проти суперника
    with monkeypatch.context() as patch:
        patch.setattr(config_module, "assess_limits_change", assess_then_lose_the_race)
        with pytest.raises(IntegrityError, match="uq_risk_config"):
            async with sessions() as session, session.begin():
                await save_risk_limits(session, account, new)
    async with sessions() as session:
        rows = (await session.scalars(select(RiskConfig.version).where(RiskConfig.account_id == account))).all()
    assert sorted(rows) == ([1, 2] if has_version else [1])
    # Повтор оцінює послаблення заново — вже проти версії суперника.
    async with sessions() as session, session.begin():
        with pytest.raises(RiskConfigLooseningUnconfirmed):
            await save_risk_limits(session, account, new)


@pytest.mark.asyncio
async def test_gap_in_versions_does_not_break_the_next_one(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Пропуск номерів можливий лише від ручного запису: наступна — від найбільшої, вона й стає чинною."""
    account = await _account(engine)
    async with sessions() as session, session.begin():
        await save_risk_limits(session, account, limits())
        await session.execute(
            insert(RiskConfig).values(account_id=account, version=5, params=_params(limits()), loosening=False)
        )
    new = limits(risk_per_trade_pct=D("0.004"))
    async with sessions() as session, session.begin():
        saved = await save_risk_limits(session, account, new)
    async with sessions() as session:
        current = await load_risk_limits(session, account)
    assert (saved.version, current.version, current.limits) == (6, 6, new)


@pytest.mark.asyncio
async def test_config_rows_are_append_only(engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]) -> None:
    account = await _account(engine)
    async with sessions() as session, session.begin():
        await save_risk_limits(session, account, limits())
    async with sessions() as session:
        with pytest.raises(DBAPIError):
            async with session.begin():
                await session.execute(
                    update(RiskConfig).where(RiskConfig.account_id == account).values(params={"x": "1"})
                )
