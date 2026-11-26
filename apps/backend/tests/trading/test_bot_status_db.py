"""Запис статусу бота: OCC за `bots.version`, повтор на свіжому рядку, область акаунта (рішення 0031; T3.5)."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from sqlalchemy.sql.dml import Update

from app.trading.bot_status import (
    BotStatusChange,
    BotStatusConflict,
    add_pause_reason,
    mark_account_emergency_stop,
    mark_account_reconciling,
    mark_error,
    mark_process_start,
    mark_reconciling,
    remove_pause_reason,
    resume_from_reconcile,
)
from app.trading.models import Bot
from tests.db.factories import SYMBOL, make_account, make_bot

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

NOW = 1_800_000_000_000


def _sessions(
    conn: AsyncConnection, *, races: int = 0, bot_id: uuid.UUID | None = None
) -> async_sessionmaker[AsyncSession]:
    """Перед кожним із перших `races` записів у `bots` інший процес ставить бота на `MANUAL` і бере нову версію."""
    left = [races]

    class _Racing(AsyncSession):
        async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:  # type: ignore[override]
            table = statement.table if isinstance(statement, Update) else None
            if left[0] and getattr(table, "name", None) == Bot.__tablename__:
                left[0] -= 1
                await super().execute(
                    update(Bot)
                    .where(Bot.id == bot_id)
                    .values(version=Bot.version + 1, status="PAUSED", pause_reasons=["MANUAL"])
                )
            return await super().execute(statement, *args, **kwargs)

    return async_sessionmaker(
        bind=conn, class_=_Racing, expire_on_commit=False, join_transaction_mode="create_savepoint"
    )


async def _state(conn: AsyncConnection, bot_id: uuid.UUID) -> tuple[str, list[str], int, int]:
    row = (
        await conn.execute(
            select(Bot.status, Bot.pause_reasons, Bot.version, Bot.updated_at_ms).where(Bot.id == bot_id)
        )
    ).one()
    return row.status, list(row.pause_reasons), row.version, row.updated_at_ms


async def test_reconcile_trigger_bumps_the_version_and_returns_the_change(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    async with _sessions(conn)() as session, session.begin():
        change = await mark_reconciling(session, bot, now_ms_value=NOW)
    assert change == BotStatusChange(
        bot_id=bot,
        account_id=account,
        symbol=SYMBOL,
        status_before="RUNNING",
        status_after="RECONCILING",
        reasons_before=(),
        reasons_after=(),
        version_after=2,
    )
    assert await _state(conn, bot) == ("RECONCILING", [], 2, NOW)


@pytest.mark.parametrize("status", ["ERROR", "EMERGENCY_STOP", "STOPPED", "STARTING", "RECONCILING"])
async def test_a_trigger_that_changes_nothing_does_not_touch_the_row(conn: AsyncConnection, status: str) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account, status=status)
    before = await _state(conn, bot)
    async with _sessions(conn)() as session, session.begin():
        assert await mark_reconciling(session, bot, now_ms_value=NOW) is None
    assert await _state(conn, bot) == before


async def test_a_missing_bot_is_none(conn: AsyncConnection) -> None:
    async with _sessions(conn)() as session, session.begin():
        assert await mark_error(session, uuid.uuid4(), now_ms_value=NOW) is None


async def test_a_lost_race_is_retried_on_the_fresh_row(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    async with _sessions(conn, races=1, bot_id=bot)() as session, session.begin():
        change = await mark_reconciling(session, bot, now_ms_value=NOW)
    # Повтор перечитав рядок: пауза іншого процесу лишилась, звірка лягла поверх неї.
    assert change is not None
    assert (change.status_before, change.reasons_before) == ("PAUSED", ("MANUAL",))
    assert await _state(conn, bot) == ("RECONCILING", ["MANUAL"], 3, NOW)


async def test_races_beyond_the_attempts_are_a_conflict(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    with pytest.raises(BotStatusConflict) as info:
        async with _sessions(conn, races=2, bot_id=bot)() as session, session.begin():
            await add_pause_reason(session, bot, "INSTRUMENT_NOT_TRADING", attempts=2, now_ms_value=NOW)
    assert info.value.bot_id == bot


async def test_account_trigger_moves_only_running_and_paused_bots_of_that_account(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    other = await make_account(conn)
    running = await make_bot(conn, account, symbol="BTC/USDT:USDT")
    paused = await make_bot(conn, account, symbol="ETH/USDT:USDT", status="PAUSED", pause_reasons=["DAILY_LOSS"])
    error = await make_bot(conn, account, symbol="SOL/USDT:USDT", status="ERROR")
    stopped = await make_bot(conn, account, symbol="XRP/USDT:USDT", status="STOPPED")
    foreign = await make_bot(conn, other, symbol="BTC/USDT:USDT")
    untouched = {bot: await _state(conn, bot) for bot in (error, stopped, foreign)}
    async with _sessions(conn)() as session, session.begin():
        changes = await mark_account_reconciling(session, account, now_ms_value=NOW)
    assert {c.bot_id for c in changes} == {running, paused}
    assert (await _state(conn, running))[:2] == ("RECONCILING", [])
    assert (await _state(conn, paused))[:2] == ("RECONCILING", ["DAILY_LOSS"])
    assert {bot: await _state(conn, bot) for bot in untouched} == untouched


async def test_resume_goes_back_to_paused_with_the_same_reasons(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account, status="RECONCILING", pause_reasons=["UNKNOWN_POSITION"])
    async with _sessions(conn)() as session, session.begin():
        await resume_from_reconcile(session, bot, now_ms_value=NOW)
    assert (await _state(conn, bot))[:2] == ("PAUSED", ["UNKNOWN_POSITION"])


async def test_error_keeps_the_reasons(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account, status="PAUSED", pause_reasons=["MANUAL"])
    async with _sessions(conn)() as session, session.begin():
        await mark_error(session, bot, now_ms_value=NOW)
    assert (await _state(conn, bot))[:3] == ("ERROR", ["MANUAL"], 2)


async def test_removing_the_last_auto_reason_resumes_running(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account, status="PAUSED", pause_reasons=["INSTRUMENT_NOT_TRADING"])
    async with _sessions(conn)() as session, session.begin():
        await remove_pause_reason(session, bot, "INSTRUMENT_NOT_TRADING", now_ms_value=NOW)
    assert (await _state(conn, bot))[:2] == ("RUNNING", [])


async def test_a_manual_reason_is_not_removed_and_nothing_is_written(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    bot = await make_bot(conn, account, status="PAUSED", pause_reasons=["MANUAL"])
    with pytest.raises(ValueError, match="вручну"):
        async with _sessions(conn)() as session, session.begin():
            await remove_pause_reason(session, bot, "MANUAL", now_ms_value=NOW)
    assert (await _state(conn, bot))[:3] == ("PAUSED", ["MANUAL"], 1)


async def test_process_start_moves_active_bots_of_that_account_to_starting(conn: AsyncConnection) -> None:
    """Старт процесу (T4.4): `RUNNING`/`PAUSED`/`RECONCILING` акаунта → `STARTING` з тими самими причинами, кожен —
    з новою версією; `STARTING`, `ERROR`, `EMERGENCY_STOP`, `STOPPED` і боти іншого акаунта не змінюються."""
    account = await make_account(conn)
    other = await make_account(conn)
    running = await make_bot(conn, account, symbol="BTC/USDT:USDT")
    paused = await make_bot(conn, account, symbol="ETH/USDT:USDT", status="PAUSED", pause_reasons=["UNKNOWN_POSITION"])
    reconciling = await make_bot(conn, account, symbol="SOL/USDT:USDT", status="RECONCILING")
    starting = await make_bot(conn, account, symbol="XRP/USDT:USDT", status="STARTING")
    error = await make_bot(conn, account, symbol="ADA/USDT:USDT", status="ERROR")
    emergency = await make_bot(conn, account, symbol="DOT/USDT:USDT", status="EMERGENCY_STOP")
    stopped = await make_bot(conn, account, symbol="LTC/USDT:USDT", status="STOPPED")
    foreign = await make_bot(conn, other, symbol="BTC/USDT:USDT")
    versions = {bot: (await _state(conn, bot))[2] for bot in (running, paused, reconciling)}
    untouched = {bot: await _state(conn, bot) for bot in (starting, error, emergency, stopped, foreign)}
    async with _sessions(conn)() as session, session.begin():
        changes = await mark_process_start(session, account, now_ms_value=NOW)
    assert {c.bot_id for c in changes} == {running, paused, reconciling}
    assert all(c.status_after == "STARTING" for c in changes)
    assert (await _state(conn, running))[:2] == ("STARTING", [])
    assert (await _state(conn, paused))[:2] == ("STARTING", ["UNKNOWN_POSITION"])
    assert (await _state(conn, reconciling))[:2] == ("STARTING", [])
    for bot, version in versions.items():
        assert (await _state(conn, bot))[2:] == (version + 1, NOW)
    assert {bot: await _state(conn, bot) for bot in untouched} == untouched


async def test_process_start_retries_a_lost_race_on_the_fresh_row(conn: AsyncConnection) -> None:
    """Програна гонка OCC: інший писач поставив `PAUSED` (`MANUAL`) — старт застосовується до свіжого рядка."""
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    async with _sessions(conn, races=1, bot_id=bot)() as session, session.begin():
        changes = await mark_process_start(session, account, now_ms_value=NOW)
    assert [c.bot_id for c in changes] == [bot]
    assert (await _state(conn, bot))[:2] == ("STARTING", ["MANUAL"])


async def test_emergency_stop_moves_every_bot_of_that_account_except_stopped(conn: AsyncConnection) -> None:
    """Emergency Stop, крок 1 (Б1 §6.4, T4.6): усі не-`STOPPED` боти акаунта → `EMERGENCY_STOP` з тими самими
    причинами, кожен із новою версією; `STOPPED`, уже `EMERGENCY_STOP` і боти іншого акаунта не змінюються."""
    account = await make_account(conn)
    other = await make_account(conn)
    running = await make_bot(conn, account, symbol="BTC/USDT:USDT")
    paused = await make_bot(conn, account, symbol="ETH/USDT:USDT", status="PAUSED", pause_reasons=["DAILY_LOSS"])
    reconciling = await make_bot(conn, account, symbol="SOL/USDT:USDT", status="RECONCILING")
    starting = await make_bot(conn, account, symbol="XRP/USDT:USDT", status="STARTING")
    error = await make_bot(conn, account, symbol="ADA/USDT:USDT", status="ERROR")
    emergency = await make_bot(conn, account, symbol="DOT/USDT:USDT", status="EMERGENCY_STOP")
    stopped = await make_bot(conn, account, symbol="LTC/USDT:USDT", status="STOPPED")
    foreign = await make_bot(conn, other, symbol="BTC/USDT:USDT")
    moved = (running, paused, reconciling, starting, error)
    versions = {bot: (await _state(conn, bot))[2] for bot in moved}
    untouched = {bot: await _state(conn, bot) for bot in (emergency, stopped, foreign)}
    async with _sessions(conn)() as session, session.begin():
        changes = await mark_account_emergency_stop(session, account, now_ms_value=NOW)
    assert {c.bot_id for c in changes} == set(moved)
    assert all(c.status_after == "EMERGENCY_STOP" for c in changes)
    assert (await _state(conn, paused))[:2] == ("EMERGENCY_STOP", ["DAILY_LOSS"])
    for bot, version in versions.items():
        assert (await _state(conn, bot))[2:] == (version + 1, NOW)
    assert {bot: await _state(conn, bot) for bot in untouched} == untouched


async def test_emergency_stop_retries_a_lost_race_on_the_fresh_row(conn: AsyncConnection) -> None:
    """Програна гонка OCC: інший писач поставив `PAUSED` (`MANUAL`) — Emergency Stop застосовується до свіжого рядка."""
    account = await make_account(conn)
    bot = await make_bot(conn, account)
    async with _sessions(conn, races=1, bot_id=bot)() as session, session.begin():
        changes = await mark_account_emergency_stop(session, account, now_ms_value=NOW)
    assert [c.bot_id for c in changes] == [bot]
    assert (await _state(conn, bot))[:2] == ("EMERGENCY_STOP", ["MANUAL"])
