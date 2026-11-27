"""Emergency Stop: повернення `COMPLETED` → крок 2 і ручний вихід (ТЗ §10.4; Б1 §6.3, §6.4; T4.6, 3/3).

- `reopen_completed_run`: `COMPLETED` → `RUNNING` з кроку 2 (запис у журналі), протокол знову доводить ціль;
- `release_emergency_stop`: лише `COMPLETED`, звірка після `completed_at_ms`, порожні БД і біржа, підтверджений
  `audit_log` `emergency.release`; `RELEASED` і `emergency_run_id = NULL` однією транзакцією, боти → `STOPPED`;
  застарілий `CREATED`-вихід (рев'ю 2/3, Д8) закривається `NOT_SENT`.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.api.models import AUDIT_ACTION_EMERGENCY_RELEASE, AUDIT_ACTION_RISK_HALTED_RELEASE, AuditLog
from app.core.clock import FakeClock
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import OrderType, PositionSide, Side
from app.protection.emergency import (
    RELEASE_CREATED_MAX_AGE_MS,
    REOPENED,
    EmergencyReleaseRefused,
    claim_run,
    load_active_run,
    release_emergency_stop,
    reopen_completed_run,
    request_emergency_stop,
    stop_released_bots,
)
from app.reconcile.periodic import CREATED_ENTRY_MAX_AGE_MS
from app.risk.models import EmergencyRun, SystemState
from app.trading.models import Bot, BotStart, Order, Position
from app.trading.order_state import NewOrder, create_order
from app.trading.submission import NOT_SENT_CODE, SubmitOutcome, abandon_created
from tests.db.factories import make_account, make_audit, make_bot, make_model
from tests.exchange.factories import OTHER_SYMBOL, SYMBOL
from tests.protection.test_emergency_stop_db import (
    FOREIGN_ID,
    HOST,
    POLICY,
    Env,
    _bot_statuses,
    _closes,
    _env,
    _manual_position,
    _order_state,
    _scenario,
    _steps,
    engine,
)

__all__ = ["engine"]  # фікстура зі `test_emergency_stop_db`

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal


# --- допоміжне ---


async def _completed(env: Env) -> uuid.UUID:
    """Запуск, доведений протоколом до `COMPLETED` (позиція з SL і ручні ордери на символі бота)."""
    await _scenario(env)
    final = await env.protocol().run_active()
    assert final is not None
    assert final.status == "COMPLETED"
    return final.id


async def _reconciled(env: Env, *, after_ms: int = 1) -> None:
    """Підтверджений прохід звірки після `completed_at_ms` (`system_state.last_reconcile_at_ms`)."""
    run = await load_active_run(env.sessions, env.account)
    assert run is not None
    assert run.completed_at_ms is not None
    async with env.sessions() as session, session.begin():
        await session.execute(
            update(SystemState)
            .where(SystemState.account_id == env.account)
            .values(last_reconcile_at_ms=run.completed_at_ms + after_ms)
        )


async def _audit(env: Env, engine: AsyncEngine, action: str = AUDIT_ACTION_EMERGENCY_RELEASE, **kwargs: Any) -> int:
    async with engine.begin() as conn:
        return await make_audit(conn, action, account_id=kwargs.pop("account_id", env.account), **kwargs)


async def _release(env: Env, audit_id: int, adapter: object | None = None) -> Any:
    return await release_emergency_stop(
        env.sessions,
        adapter if adapter is not None else env.fake,  # type: ignore[arg-type]
        account_id=env.account,
        audit_id=audit_id,
        host_id=HOST,
    )


async def _run_row(env: Env, run_id: uuid.UUID) -> EmergencyRun:
    async with env.sessions() as session:
        return (await session.execute(select(EmergencyRun).where(EmergencyRun.id == run_id))).scalar_one()


async def _system_state(env: Env) -> SystemState:
    async with env.sessions() as session:
        return (await session.execute(select(SystemState).where(SystemState.account_id == env.account))).scalar_one()


async def _refused(env: Env, audit_id: int, problem: str, adapter: object | None = None) -> EmergencyReleaseRefused:
    with pytest.raises(EmergencyReleaseRefused) as excinfo:
        await _release(env, audit_id, adapter)
    assert excinfo.value.problem == problem
    return excinfo.value


async def _created_exit(env: Env, *, qty: str = "0.01") -> uuid.UUID:
    """Вихід бота, що лишився `CREATED` («kill -9» між `create_order` і `begin_submission`, рев'ю 2/3, Д8)."""
    order = NewOrder(
        account_id=env.account,
        mode="demo",
        bot_id=env.bot,
        origin="BOT",
        symbol=SYMBOL,
        side="SELL",
        order_type="MARKET",
        reduce_only=True,
        qty=D(qty),
    )
    async with env.sessions() as session:
        ref = await create_order(session, order, host_id=HOST)
        await session.commit()
    return ref.id


async def _assert_nothing_released(env: Env, run_id: uuid.UUID) -> None:
    run = await _run_row(env, run_id)
    assert run.status in ("COMPLETED", "RUNNING")
    assert run.confirmed_audit_id is None
    assert (await _system_state(env)).emergency_run_id == run_id
    assert (await _bot_statuses(env))[env.bot] == "EMERGENCY_STOP"


# --- ручний вихід ---


async def test_release_after_completion_and_clean_reconcile(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    audit_id = await _audit(env, engine)
    state_before = await _system_state(env)

    with capture_logs() as logs:
        result = await _release(env, audit_id)

    assert result.run_id == run_id
    assert result.stopped == (env.bot,)
    assert result.left == ()
    run = await _run_row(env, run_id)
    assert (run.status, run.confirmed_audit_id) == ("RELEASED", audit_id)
    assert run.released_at_ms is not None
    state = await _system_state(env)
    assert state.emergency_run_id is None
    assert state.version == state_before.version + 1
    # `risk_status` вихід з Emergency Stop не змінює (вихід із `HALTED` — окремо, `release_halted`).
    assert state.risk_status == state_before.risk_status
    assert (await _bot_statuses(env))[env.bot] == "STOPPED"
    assert await load_active_run(env.sessions, env.account) is None
    # Свіже читання біржі — лише з пріоритетом звірки; ордери чужого HOST_ID на символі вихід не блокують.
    assert [o.client_order_id for o in await env.fake.fetch_open_orders(priority=RequestPriority.PROTECTION)].count(
        FOREIGN_ID
    ) == 1
    events = [entry["event"] for entry in logs]
    assert "emergency_stop_released" in events
    assert "emergency_release_bots_stopped" in events


async def test_release_refused_while_the_run_is_running(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    audit_id = await _audit(env, engine)

    error = await _refused(env, audit_id, "not_completed")

    assert error.details["status"] == "RUNNING"
    assert (await _run_row(env, run_id)).status == "RUNNING"
    assert env.fake.calls == []


async def test_release_without_any_run_is_refused(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    await _refused(env, await _audit(env, engine), "no_active_run")


@pytest.mark.parametrize("after_ms", [None, 0, -1], ids=["never", "same_ms", "before"])
async def test_release_needs_a_reconcile_after_completion(
    engine: AsyncEngine, fake_clock: FakeClock, after_ms: int | None
) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    if after_ms is not None:
        await _reconciled(env, after_ms=after_ms)

    await _refused(env, await _audit(env, engine), "reconcile_not_clean")

    await _assert_nothing_released(env, run_id)


async def test_release_refused_when_the_exchange_is_not_flat(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Позиція чи ордер на символі цілі після `COMPLETED` (REST позицій відстає, рев'ю 2/3, Д4) — вихід ні."""
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    await _manual_position(env.fake)
    audit_id = await _audit(env, engine)

    error = await _refused(env, audit_id, "exchange_not_flat")

    assert error.details["positions"] == [f"{SYMBOL}:LONG:0.01"]
    await _assert_nothing_released(env, run_id)


async def test_release_refused_on_a_manual_order_in_the_target(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    manual = env.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("40000"))

    error = await _refused(env, await _audit(env, engine), "exchange_not_flat")

    assert error.details["orders"] == [manual.exchange_order_id]
    await _assert_nothing_released(env, run_id)


@pytest.mark.parametrize(
    "audit",
    [
        {"action": AUDIT_ACTION_RISK_HALTED_RELEASE},
        {"confirmed": False},
        {"account_id": "other"},
    ],
    ids=["wrong_action", "not_confirmed", "other_account"],
)
async def test_release_needs_a_confirmed_audit_of_this_account(
    engine: AsyncEngine, fake_clock: FakeClock, audit: dict[str, Any]
) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    kwargs = dict(audit)
    action = kwargs.pop("action", AUDIT_ACTION_EMERGENCY_RELEASE)
    if kwargs.get("account_id") == "other":
        async with engine.begin() as conn:
            kwargs["account_id"] = await make_account(conn)

    await _refused(env, await _audit(env, engine, action, **kwargs), "confirmation_rejected")

    await _assert_nothing_released(env, run_id)


async def _reactivate(env: Any, status: str) -> None:
    """Бот після `RELEASED` знову активний. У роботі — лише через старт: гард `ctb_bot_start_guard` (міграція 0012)
    пускає зі `STOPPED` лише в `STARTING` і з рядком `bot_starts` тієї самої транзакції й моделі бота."""
    async with env.sessions() as session, session.begin():
        bot = await session.get(Bot, env.bot)
        assert bot is not None
        model = bot.model_version or await make_model(await session.connection())
        await session.execute(
            insert(BotStart).values(
                bot_id=bot.id, account_id=bot.account_id, mode=bot.mode, model_version=model, started_at_ms=0
            )
        )
        await session.execute(update(Bot).where(Bot.id == env.bot).values(status="STARTING", model_version=model))
        await session.execute(update(Bot).where(Bot.id == env.bot).values(status=status))


async def test_one_audit_entry_releases_only_one_run(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    await _completed(env)
    await _reconciled(env)
    audit_id = await _audit(env, engine)
    await _release(env, audit_id)
    # Новий запуск того самого акаунта — той самий запис підтвердження вже використано.
    await _reactivate(env, "RUNNING")
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="again")
    final = await env.protocol().run_active()
    assert final is not None
    assert final.status == "COMPLETED"
    await _reconciled(env)

    await _refused(env, audit_id, "confirmation_rejected")

    await _assert_nothing_released(env, run_id)


async def test_release_refused_while_db_has_an_open_position(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """`OPEN`-позицію в БД фіналізує PPM / звірка; бот з нею не може стати `STOPPED` (`ctb_bots_guard`)."""
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    async with env.sessions() as session, session.begin():
        position = Position(
            account_id=env.account,
            bot_id=env.bot,
            mode="demo",
            symbol=SYMBOL,
            side="LONG",
            qty=D("0.01"),
            entry_price=D("50000"),
            status="OPEN",
            protection_status="PROTECTED",
            opened_at_ms=fake_clock.now_ms(),
        )
        session.add(position)

    await _refused(env, await _audit(env, engine), "positions_open")

    await _assert_nothing_released(env, run_id)


async def test_stale_created_exit_is_closed_not_sent_and_the_bot_stops(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Рев'ю 2/3, Д8: вихід у `CREATED` після «kill -9» у кроці 3 не відправиться ніколи — вихід закриває його
    `NOT_SENT` без запиту до біржі, інакше `ctb_bots_guard` не дав би зупинити бота."""
    env = await _env(engine, fake_clock)
    await _completed(env)
    await _reconciled(env)
    exit_id = await _created_exit(env)
    fake_clock.advance(RELEASE_CREATED_MAX_AGE_MS + 1)
    places = len(env.fake.calls_to("place_order"))

    result = await _release(env, await _audit(env, engine))

    assert result.abandoned == (exit_id,)
    assert result.stopped == (env.bot,)
    async with env.sessions() as session:
        row = (await session.execute(select(Order).where(Order.id == exit_id))).scalar_one()
    assert (row.state, row.reject_code) == ("REJECTED", NOT_SENT_CODE)
    assert len(env.fake.calls_to("place_order")) == places


async def test_fresh_created_exit_blocks_release(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    exit_id = await _created_exit(env)

    error = await _refused(env, await _audit(env, engine), "orders_in_flight")

    assert error.details["orders"] == [str(exit_id)]
    assert await _order_state(env, exit_id) == "CREATED"
    await _assert_nothing_released(env, run_id)


class _ReopenWhileReading:
    """Адаптер, на першому читанні позицій якого звірка повертає запуск на крок 2 (гонка «вихід ↔ повернення»)."""

    def __init__(self, env: Env, run_id: uuid.UUID) -> None:
        self._env = env
        self._run_id = run_id
        self._done = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._env.fake, name)

    async def fetch_positions(self, **kwargs: Any) -> Any:
        if not self._done:
            self._done = True
            assert await reopen_completed_run(
                self._env.sessions, account_id=self._env.account, run_id=self._run_id, reason="test"
            )
        return await self._env.fake.fetch_positions(**kwargs)


async def test_release_loses_the_race_with_a_reopen(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)

    await _refused(env, await _audit(env, engine), "run_changed", _ReopenWhileReading(env, run_id))

    run = await _run_row(env, run_id)
    assert (run.status, run.current_step) == ("RUNNING", 2)
    await _assert_nothing_released(env, run_id)


async def test_stop_released_bots_refuses_while_a_run_is_active(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    await _completed(env)

    with pytest.raises(EmergencyReleaseRefused) as excinfo:
        await stop_released_bots(env.sessions, env.account)

    assert excinfo.value.problem == "emergency_stop_active"
    assert (await _bot_statuses(env))[env.bot] == "EMERGENCY_STOP"


async def test_bot_that_cannot_stop_is_left_and_retried(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Бот із нетермінальним ордером (`ctb_bots_guard`) лишається `EMERGENCY_STOP` з CRITICAL; повтор зупиняє його."""
    env = await _env(engine, fake_clock)
    await _completed(env)
    await _reconciled(env)
    await _release(env, await _audit(env, engine))
    await _reactivate(env, "EMERGENCY_STOP")
    exit_id = await _created_exit(env)

    with capture_logs() as logs:
        stopped, left = await stop_released_bots(env.sessions, env.account)

    assert (stopped, left) == ((), (env.bot,))
    assert [e["log_level"] for e in logs if e["event"] == "emergency_release_bot_not_stopped"] == ["critical"]
    fake_clock.advance(RELEASE_CREATED_MAX_AGE_MS + 1)
    await abandon_created(env.sessions, exit_id, created_before_ms=fake_clock.now_ms(), reason="test")
    assert await stop_released_bots(env.sessions, env.account) == ((env.bot,), ())


# --- повернення `COMPLETED` → крок 2 ---


async def test_reopen_returns_a_completed_run_to_step_2_and_the_protocol_closes_again(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Б1 §6.3/§6.4: позиція з'явилась після `COMPLETED` — той самий запуск продовжується з кроку 2."""
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    completed_at = (await _run_row(env, run_id)).completed_at_ms
    await _manual_position(env.fake)
    closes_before = len(_closes(env.fake))

    with capture_logs() as logs:
        assert await reopen_completed_run(
            env.sessions, account_id=env.account, run_id=run_id, reason="test", details={"positions": ["x"]}
        )

    run = await _run_row(env, run_id)
    assert (run.status, run.current_step, run.completed_at_ms) == ("RUNNING", 2, None)
    reopened = [s for s in await _steps(env, run_id) if s.error == REOPENED]
    assert [(s.step_no, s.status) for s in reopened] == [(6, "FAILED")]
    assert reopened[0].details is not None
    assert {k: v for k, v in reopened[0].details.items() if k != "previous_report"} == {
        "reason": "test",
        "positions": ["x"],
        "previous_completed_at_ms": completed_at,
    }
    # Звіт попереднього `COMPLETED` зберігається в журналі: новий `COMPLETED` перепише `emergency_runs.report`.
    assert reopened[0].details["previous_report"]["symbols"] == [SYMBOL]
    assert [e["log_level"] for e in logs if e["event"] == "emergency_stop_reopened"] == ["critical"]

    final = await env.protocol().run_active()

    assert final is not None
    assert (final.id, final.status) == (run_id, "COMPLETED")
    assert len(_closes(env.fake)) == closes_before + 1
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []
    # Продовження — з кроку 2: крок 1 вдруге не виконувався.
    after = [s for s in await _steps(env, run_id) if s.id > reopened[0].id]
    assert after[0].step_no == 2
    assert all(s.step_no != 1 for s in after)


@pytest.mark.parametrize("status", ["RUNNING", "RELEASED"])
async def test_reopen_ignores_a_run_that_is_not_completed(
    engine: AsyncEngine, fake_clock: FakeClock, status: str
) -> None:
    env = await _env(engine, fake_clock)
    if status == "RUNNING":
        run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    else:
        run_id = await _completed(env)
        await _reconciled(env)
        await _release(env, await _audit(env, engine))
    before = await _run_row(env, run_id)

    assert not await reopen_completed_run(env.sessions, account_id=env.account, run_id=run_id, reason="test")

    after = await _run_row(env, run_id)
    assert (after.status, after.current_step) == (before.status, before.current_step)


async def test_reopen_of_another_accounts_run_does_nothing(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    async with engine.begin() as conn:
        other = await make_account(conn)

    assert not await reopen_completed_run(env.sessions, account_id=other, run_id=run_id, reason="test")

    assert (await _run_row(env, run_id)).status == "COMPLETED"


# --- `submission.abandon_created` ---


async def test_abandon_created_needs_the_order_to_be_old_and_created(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    exit_id = await _created_exit(env)

    with pytest.raises(ValueError, match="нещодавно"):
        await abandon_created(env.sessions, exit_id, created_before_ms=fake_clock.now_ms(), reason="test")
    assert await _order_state(env, exit_id) == "CREATED"

    fake_clock.advance(1)
    first = await abandon_created(env.sessions, exit_id, created_before_ms=fake_clock.now_ms(), reason="test")
    again = await abandon_created(env.sessions, exit_id, created_before_ms=fake_clock.now_ms(), reason="test")

    assert (first.outcome, again.outcome) == (SubmitOutcome.NOT_SENT, SubmitOutcome.ALREADY_RESOLVED)
    assert await _order_state(env, exit_id) == "REJECTED"
    assert env.fake.calls_to("place_order") == []


async def test_release_age_matches_the_reconcile_created_age() -> None:
    """Одне число для «`CREATED` уже не відправиться» (`reconcile.periodic` і вихід з Emergency Stop)."""
    assert RELEASE_CREATED_MAX_AGE_MS == CREATED_ENTRY_MAX_AGE_MS


# --- регресії рев'ю 3/3 ---


async def test_new_trigger_on_a_completed_run_returns_it_to_step_2(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Рев'ю 3/3, п. 1: новий тригер (PPM `CRITICAL_ERROR`, UI, `RISK_HALTED`) при `COMPLETED`-запуску не губиться —
    той самий запуск повертається на крок 2 у транзакції тригера, і `wake` веде його до цілі без звірки."""
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _manual_position(env.fake)

    with capture_logs() as logs:
        again = await request_emergency_stop(
            env.sessions, account_id=env.account, trigger="CRITICAL_ERROR", reason="protection_force_close_failed"
        )

    assert again == run_id
    run = await _run_row(env, run_id)
    assert (run.status, run.current_step, run.completed_at_ms) == ("RUNNING", 2, None)
    reopened = [s for s in await _steps(env, run_id) if s.error == REOPENED]
    assert reopened[0].details is not None
    assert reopened[0].details["reason"] == "trigger_critical_error"
    assert reopened[0].details["previous_report"]["symbols"] == [SYMBOL]
    assert [e["log_level"] for e in logs if e["event"] == "emergency_stop_reopened"] == ["critical"]

    final = await env.protocol().run_active()

    assert final is not None
    assert (final.id, final.status) == (run_id, "COMPLETED")
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []


async def test_close_attempts_count_again_after_a_reopen(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Рев'ю 3/3, п. 2: спроби попередніх циклів не ведуть нову позицію одразу в limit IOC."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    env.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010"))
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)
    first = await env.protocol().run_active()
    assert first is not None
    assert first.status == "COMPLETED"
    assert [c.order_type for c in _closes(env.fake)][-1] is OrderType.LIMIT
    await _manual_position(env.fake)
    assert await reopen_completed_run(env.sessions, account_id=env.account, run_id=run_id, reason="test")
    before = len(_closes(env.fake))

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert [c.order_type for c in _closes(env.fake)[before:]] == [OrderType.MARKET]


async def test_release_refused_while_a_bot_can_trade(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Рев'ю 3/3, п. 4: бот, що став активним під час `COMPLETED`, отримав би входи після зняття `emergency_run_id`."""
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    # Інший бот акаунта став активним (з `EMERGENCY_STOP` в активний статус гард БД не пускає, міграція 0012).
    async with engine.begin() as conn:
        active = await make_bot(conn, env.account, "demo", status="STARTING", symbol=OTHER_SYMBOL)

    error = await _refused(env, await _audit(env, engine), "bots_active")

    assert error.details["bots"] == [str(active)]
    run = await _run_row(env, run_id)
    assert (run.status, run.confirmed_audit_id) == ("COMPLETED", None)
    assert (await _system_state(env)).emergency_run_id == run_id


async def test_confirmation_made_before_completion_is_rejected(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Рев'ю 3/3, п. 6: підтвердження — саме цього виходу; запис, зроблений до `COMPLETED` (напр. для попереднього
    циклу після повернення на крок 2), не підходить. Нічого не записано, навіть застарілий `CREATED`."""
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    completed_at = (await _run_row(env, run_id)).completed_at_ms
    assert completed_at is not None
    async with engine.begin() as conn:
        audit_id = (
            await conn.execute(
                insert(AuditLog)
                .values(
                    actor="user",
                    action=AUDIT_ACTION_EMERGENCY_RELEASE,
                    confirmed=True,
                    account_id=env.account,
                    ts_ms=completed_at - 1,
                )
                .returning(AuditLog.id)
            )
        ).scalar_one()
    exit_id = await _created_exit(env)
    fake_clock.advance(RELEASE_CREATED_MAX_AGE_MS + 1)

    await _refused(env, audit_id, "confirmation_rejected")

    await _assert_nothing_released(env, run_id)
    assert await _order_state(env, exit_id) == "CREATED"


async def test_release_refused_when_the_exchange_cannot_be_read(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)
    await _reconciled(env)
    env.fake.fail_next("fetch_positions", Fault.unavailable())

    error = await _refused(env, await _audit(env, engine), "exchange_unavailable")

    assert error.details["error_type"] == "ExchangeUnavailable"
    await _assert_nothing_released(env, run_id)


async def test_activity_outside_the_target_does_not_block_release(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    await _completed(env)
    await _reconciled(env)
    env.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.LONG, qty=D("0.01"))

    result = await _release(env, await _audit(env, engine))

    assert result.stopped == (env.bot,)


async def test_reopen_by_a_trigger_rolls_back_with_its_transaction(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Рев'ю 3/3 (повторне), Д1: `claim_run` повертає запуск на крок 2 у транзакції тригера (монітор лімітів:
    транзакція знімка) — відкат транзакції лишає запуск `COMPLETED`; ознака `reopened` — для логу після коміту."""
    env = await _env(engine, fake_clock)
    run_id = await _completed(env)

    async with env.sessions() as session, session.begin():
        await session.execute(select(SystemState).where(SystemState.account_id == env.account).with_for_update())
        claim = await claim_run(session, account_id=env.account, trigger="RISK_HALTED", ts_ms=fake_clock.now_ms())
        assert (claim.id, claim.reopened) == (run_id, True)
        await session.rollback()

    run = await _run_row(env, run_id)
    assert (run.status, run.current_step) == ("COMPLETED", 6)
    assert [s for s in await _steps(env, run_id) if s.error == REOPENED] == []

    async with env.sessions() as session, session.begin():
        await session.execute(select(SystemState).where(SystemState.account_id == env.account).with_for_update())
        claim = await claim_run(session, account_id=env.account, trigger="RISK_HALTED", ts_ms=fake_clock.now_ms())
    assert claim.reopened
    assert (await _run_row(env, run_id)).status == "RUNNING"
    async with env.sessions() as session, session.begin():
        await session.execute(select(SystemState).where(SystemState.account_id == env.account).with_for_update())
        again = await claim_run(session, account_id=env.account, trigger="UI", ts_ms=fake_clock.now_ms())
    assert (again.id, again.reopened) == (run_id, False)
