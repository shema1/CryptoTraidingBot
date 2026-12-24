"""Міграція 0010 (T4.2): рядок `system_state` на кожен акаунт, `HALTED` лише з Emergency Stop, вихід із `HALTED` лише
людиною після `RELEASED`, перезакріплення якорів лише з підтвердженням (ТЗ §8.5, рішення 0029, 0031, 0038)."""

from __future__ import annotations

import uuid
from decimal import Decimal

import pytest
from sqlalchemy import delete, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncConnection
from sqlalchemy.sql.base import Executable

from app.api.models import (
    AUDIT_ACTION_EMERGENCY_RELEASE,
    AUDIT_ACTION_RISK_ANCHORS_RESET,
    AUDIT_ACTION_RISK_HALTED_RELEASE,
)
from app.exchange.models import ExchangeAccount
from app.risk.models import EmergencyRun, EquitySnapshot, SystemState
from tests.db.factories import T0, expect_violation, make_account, make_audit, ok

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

_GUARD = "system_state"


async def _state(conn: AsyncConnection, account: uuid.UUID) -> SystemState:
    row = (await conn.execute(select(SystemState).where(SystemState.account_id == account))).one()
    return row  # type: ignore[return-value]


async def _halted(conn: AsyncConnection, account: uuid.UUID, *, changed_at: int = T0) -> uuid.UUID:
    """Акаунт у `HALTED` з активним запуском Emergency Stop (як робить монітор лімітів)."""
    run = await ok(
        conn, insert(EmergencyRun).values(account_id=account, trigger="RISK_HALTED").returning(EmergencyRun.id)
    )
    await conn.execute(
        update(SystemState)
        .where(SystemState.account_id == account)
        .values(risk_status="HALTED", emergency_run_id=run, risk_status_changed_at_ms=changed_at)
    )
    return run  # type: ignore[no-any-return]


async def _release_emergency(conn: AsyncConnection, account: uuid.UUID, run: uuid.UUID) -> None:
    audit = await make_audit(conn, AUDIT_ACTION_EMERGENCY_RELEASE, account_id=account)
    await conn.execute(
        update(EmergencyRun)
        .where(EmergencyRun.id == run)
        .values(status="RELEASED", completed_at_ms=T0, released_at_ms=T0, confirmed_audit_id=audit)
    )
    await conn.execute(update(SystemState).where(SystemState.account_id == account).values(emergency_run_id=None))


def _release(account: uuid.UUID, audit: int | None, status: str = "NORMAL") -> Executable:
    return (
        update(SystemState)
        .where(SystemState.account_id == account)
        .values(risk_status=status, halt_release_audit_id=audit, risk_status_changed_at_ms=T0 + 1)
    )


# ---------------------------------------------------------------- рядок на акаунт


async def test_new_account_gets_a_normal_system_state_row(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    state = await _state(conn, account)
    assert (state.risk_status, state.emergency_run_id, state.halt_release_audit_id) == ("NORMAL", None, None)
    assert state.risk_status_changed_at_ms > 0


async def test_system_state_row_cannot_be_deleted_or_truncated(owner_conn: AsyncConnection) -> None:
    conn = owner_conn  # перевіряється сам тригер: у `ctb_app` права `DELETE` немає взагалі
    account = await make_account(conn)
    await expect_violation(conn, delete(SystemState).where(SystemState.account_id == account), _GUARD)
    await expect_violation(conn, text("TRUNCATE system_state CASCADE"), "system_state: TRUNCATE is forbidden")


async def test_account_without_history_is_deleted_with_its_row(owner_conn: AsyncConnection) -> None:
    conn = owner_conn  # акаунт видаляє людина від власника: `ctb_app` не має `DELETE`
    account = await make_account(conn)
    await conn.execute(delete(ExchangeAccount).where(ExchangeAccount.id == account))
    assert (await conn.execute(select(SystemState).where(SystemState.account_id == account))).first() is None


async def test_account_id_is_immutable(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    await expect_violation(
        conn,
        update(SystemState).where(SystemState.account_id == account).values(account_id=uuid.uuid4()),
        "account_id is immutable",
    )


# ---------------------------------------------------------------- вхід у HALTED


async def test_halted_without_an_emergency_run_is_rejected(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    await expect_violation(
        conn,
        update(SystemState).where(SystemState.account_id == account).values(risk_status="HALTED"),
        "HALTED requires an active Emergency Stop run",
    )


async def test_restricted_and_back_to_normal_needs_no_confirmation(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    for status in ("RESTRICTED", "NORMAL", "RESTRICTED"):
        await conn.execute(update(SystemState).where(SystemState.account_id == account).values(risk_status=status))
    assert (await _state(conn, account)).risk_status == "RESTRICTED"


async def test_restricted_to_halted_with_a_run(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    await conn.execute(update(SystemState).where(SystemState.account_id == account).values(risk_status="RESTRICTED"))
    await _halted(conn, account)
    assert (await _state(conn, account)).risk_status == "HALTED"


# ---------------------------------------------------------------- вихід із HALTED


async def test_leaving_halted_needs_the_emergency_stop_released_first(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    await _halted(conn, account)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await expect_violation(conn, _release(account, audit), "release the Emergency Stop before HALTED")


async def test_leaving_halted_with_a_confirmed_release_after_the_emergency_stop(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    run = await _halted(conn, account)
    await _release_emergency(conn, account, run)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await conn.execute(_release(account, audit))
    state = await _state(conn, account)
    assert (state.risk_status, state.halt_release_audit_id) == ("NORMAL", audit)


@pytest.mark.parametrize(
    "problem",
    ["missing", "unconfirmed", "other_action", "other_account", "older_than_halt"],
    ids=["missing", "unconfirmed", "other-action", "other-account", "older-than-halt"],
)
async def test_leaving_halted_without_a_valid_confirmation_is_rejected(conn: AsyncConnection, problem: str) -> None:
    account = await make_account(conn)
    other = await make_account(conn)
    # Вхід у HALTED «у майбутньому» відносно запису audit_log — підтвердження старше за зупинку.
    halted_at = T0 if problem != "older_than_halt" else 10**15
    run = await _halted(conn, account, changed_at=halted_at)
    await _release_emergency(conn, account, run)
    audit: int | None
    if problem == "missing":
        audit = None
    elif problem == "unconfirmed":
        audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account, confirmed=False)
    elif problem == "other_action":
        audit = await make_audit(conn, AUDIT_ACTION_RISK_ANCHORS_RESET, account_id=account)
    elif problem == "other_account":
        audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=other)
    else:
        audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await expect_violation(conn, _release(account, audit), "leaving HALTED needs a new confirmed")


async def test_halted_is_released_only_to_normal(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    run = await _halted(conn, account)
    await _release_emergency(conn, account, run)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await expect_violation(conn, _release(account, audit, status="RESTRICTED"), "released only to NORMAL")


async def test_one_confirmation_releases_only_one_halt(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    run = await _halted(conn, account)
    await _release_emergency(conn, account, run)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await conn.execute(_release(account, audit))
    # Друга зупинка: те саме підтвердження (лишилось у рядку) і старше (менший id) — не підходять.
    run = await _halted(conn, account, changed_at=T0)
    await _release_emergency(conn, account, run)
    await expect_violation(conn, _release(account, audit), "leaving HALTED needs a new confirmed")
    newer = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await conn.execute(_release(account, newer))
    assert (await _state(conn, account)).halt_release_audit_id == newer


async def test_release_confirmation_cannot_be_set_outside_a_release(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await expect_violation(
        conn,
        update(SystemState).where(SystemState.account_id == account).values(halt_release_audit_id=audit),
        "halt_release_audit_id changes only when leaving HALTED",
    )


async def test_demo_halted_does_not_touch_live(conn: AsyncConnection) -> None:
    demo = await make_account(conn, "demo")
    live = await make_account(conn, "live")
    await _halted(conn, demo)
    assert (await _state(conn, demo)).risk_status == "HALTED"
    assert (await _state(conn, live)).risk_status == "NORMAL"


# ---------------------------------------------------------------- перезакріплення якорів


def _snapshot(account: uuid.UUID, audit: int | None, ts: int = T0) -> Executable:
    value = Decimal(1000)
    return insert(EquitySnapshot).values(
        account_id=account,
        ts_ms=ts,
        equity=value,
        wallet_balance=value,
        unrealized_pnl=Decimal(0),
        peak_equity=value,
        day_start_equity=value,
        confirmed_audit_id=audit,
    )


@pytest.mark.parametrize("action", [AUDIT_ACTION_RISK_ANCHORS_RESET, AUDIT_ACTION_RISK_HALTED_RELEASE])
async def test_reanchored_snapshot_with_a_confirmed_audit(conn: AsyncConnection, action: str) -> None:
    account = await make_account(conn)
    if action == AUDIT_ACTION_RISK_HALTED_RELEASE:
        await _halted(conn, account)  # підтвердження виходу з HALTED перезакріплює лише акаунт у HALTED
    audit = await make_audit(conn, action, account_id=account)
    await conn.execute(_snapshot(account, audit))
    with pytest.raises(Exception, match="uq_equity_snapshots_confirmed_audit_id"):
        async with conn.begin_nested():
            await conn.execute(_snapshot(account, audit, ts=T0 + 1))


@pytest.mark.parametrize(
    "problem", ["unconfirmed", "other_action", "other_account"], ids=["unconfirmed", "other-action", "other-account"]
)
async def test_reanchored_snapshot_without_a_valid_confirmation_is_rejected(
    conn: AsyncConnection, problem: str
) -> None:
    account = await make_account(conn)
    other = await make_account(conn)
    if problem == "unconfirmed":
        audit = await make_audit(conn, AUDIT_ACTION_RISK_ANCHORS_RESET, account_id=account, confirmed=False)
    elif problem == "other_action":
        audit = await make_audit(conn, AUDIT_ACTION_EMERGENCY_RELEASE, account_id=account)
    else:
        audit = await make_audit(conn, AUDIT_ACTION_RISK_ANCHORS_RESET, account_id=other)
    await expect_violation(conn, _snapshot(account, audit), "equity_snapshots: confirmed_audit_id")


async def test_ordinary_snapshot_needs_no_confirmation(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    await conn.execute(_snapshot(account, None))


# ---------------------------------------------------------------- міграція 0011 (рев'ю T4.2): обходи тригера


async def test_leaving_halted_with_an_active_run_detached_in_the_same_update_is_rejected(
    conn: AsyncConnection,
) -> None:
    """Один UPDATE «NORMAL + emergency_run_id = NULL + підтвердження», поки запуск ще RUNNING, — відмова."""
    account = await make_account(conn)
    run = await _halted(conn, account)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    stmt = (
        update(SystemState)
        .where(SystemState.account_id == account)
        .values(risk_status="NORMAL", emergency_run_id=None, halt_release_audit_id=audit)
    )
    await expect_violation(conn, stmt, "emergency_run_id of an active run is cleared only after RELEASED")
    assert (await _state(conn, account)).emergency_run_id == run


async def test_active_run_cannot_be_detached_without_release(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    run = await ok(conn, insert(EmergencyRun).values(account_id=account, trigger="UI").returning(EmergencyRun.id))
    await conn.execute(update(SystemState).where(SystemState.account_id == account).values(emergency_run_id=run))
    await expect_violation(
        conn,
        update(SystemState).where(SystemState.account_id == account).values(emergency_run_id=None),
        "cleared only after RELEASED",
    )


async def test_leaving_halted_while_any_run_of_the_account_is_active_is_rejected(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    run = await _halted(conn, account)
    await _release_emergency(conn, account, run)
    # Новий запуск (напр., з UI), ще не прив'язаний до system_state.
    await conn.execute(insert(EmergencyRun).values(account_id=account, trigger="UI"))
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await expect_violation(conn, _release(account, audit), "release the Emergency Stop before HALTED")


async def test_halted_cannot_point_to_a_released_run(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    run = await _halted(conn, account)
    await _release_emergency(conn, account, run)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await conn.execute(_release(account, audit))
    await expect_violation(
        conn,
        update(SystemState).where(SystemState.account_id == account).values(risk_status="HALTED", emergency_run_id=run),
        "must reference an active Emergency Stop run",
    )


async def test_halt_time_is_frozen_while_halted(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    await _halted(conn, account, changed_at=T0 + 1_000)
    await expect_violation(
        conn,
        update(SystemState).where(SystemState.account_id == account).values(risk_status_changed_at_ms=T0),
        "frozen while HALTED",
    )


async def test_reanchored_snapshot_must_have_equal_anchors(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_ANCHORS_RESET, account_id=account)
    value = Decimal(1000)
    stmt = insert(EquitySnapshot).values(
        account_id=account,
        ts_ms=T0,
        equity=value,
        wallet_balance=value,
        unrealized_pnl=Decimal(0),
        peak_equity=Decimal(1200),
        day_start_equity=value,
        confirmed_audit_id=audit,
    )
    await expect_violation(conn, stmt, "peak_equity = day_start_equity = equity")


async def test_halt_release_confirmation_reanchors_only_a_halted_account(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=account)
    await expect_violation(conn, _snapshot(account, audit), "equity_snapshots: confirmed_audit_id")


async def test_halted_cannot_reuse_a_released_run_still_linked(conn: AsyncConnection) -> None:
    """Рев'ю T4.2, раунд 2: між `RELEASED` запуску і відв'язуванням `emergency_run_id` вхід у `HALTED` зі старим id
    (id не змінюється) — відмова: `HALTED` без активного Emergency Stop."""
    account = await make_account(conn)
    run = await ok(conn, insert(EmergencyRun).values(account_id=account, trigger="UI").returning(EmergencyRun.id))
    await conn.execute(update(SystemState).where(SystemState.account_id == account).values(emergency_run_id=run))
    audit = await make_audit(conn, AUDIT_ACTION_EMERGENCY_RELEASE, account_id=account)
    await conn.execute(
        update(EmergencyRun)
        .where(EmergencyRun.id == run)
        .values(status="RELEASED", completed_at_ms=T0, released_at_ms=T0, confirmed_audit_id=audit)
    )
    await expect_violation(
        conn,
        update(SystemState).where(SystemState.account_id == account).values(risk_status="HALTED"),
        "HALTED requires an active Emergency Stop run",
    )
