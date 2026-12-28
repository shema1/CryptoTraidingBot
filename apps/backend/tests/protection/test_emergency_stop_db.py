"""Протокол Emergency Stop акаунта — кроки 1–6 на `FakeExchangeAdapter` і тестовій БД (ТЗ §10.3–§10.4; T4.6, 2/3).

Головна властивість (ТЗ §10.2): протокол ідемпотентний і відновлюваний — «рестарт» (нова інстанція `EmergencyStop`)
після будь-якого виклику біржі доводить запуск до тієї самої цілі без подвійних закриттів і скасувань.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, cast

import pytest
import pytest_asyncio
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.adapter import ExchangeAdapter
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    OrderType,
    PlaceOrderRequest,
    PositionProtection,
    PositionSide,
    Side,
    StopOrderType,
    TimeInForce,
)
from app.protection.emergency import (
    EmergencyPolicy,
    EmergencyStop,
    EmergencyStopAllIncomplete,
    load_active_run,
    request_emergency_stop,
    request_emergency_stop_all,
)
from app.risk.models import EmergencyRun, EmergencyStep
from app.trading.models import Bot, Order
from app.trading.order_state import NewOrder, OrderRef, begin_submission, create_order
from app.trading.submission import SubmissionPolicy, SubmitOutcome, order_request, submit_order
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_bot, make_model
from tests.exchange.factories import INSTRUMENT, OTHER_INSTRUMENT, OTHER_SYMBOL, SYMBOL, make_fake
from tests.permits import permit_for
from tests.rules_rejected import restored_rules, rules_cache

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
HOST = "aa"
FOREIGN_ID = "tbzz" + "0123456789abcdef" * 2
MALFORMED_ID = "tbX-manual-1"
SUBMISSION = SubmissionPolicy(recv_window_ms=5_000, escalation_ms=60_000)
POLICY = EmergencyPolicy(max_attempts=3, alert_interval_ms=60_000, ioc_slippage_pct=D("1"))


class _Crash(BaseException):
    """«kill -9» посеред кроку: не ловиться жодним `except Exception` протоколу."""


class _CrashingAdapter:
    """Пропускає виклики до Fake, а на виклику № `crash_at` (з 1) «падає»: до відправки запиту або (`after`) після
    того, як біржа його виконала (відповідь втрачено разом із процесом)."""

    def __init__(self, inner: FakeExchangeAdapter, crash_at: int | None, *, after: bool = False) -> None:
        self._inner = inner
        self._crash_at = crash_at
        self._after = after
        self.count = 0

    def __getattr__(self, name: str) -> Any:
        target = getattr(self._inner, name)
        if not callable(target) or name.startswith("_"):
            return target

        async def call(*args: Any, **kwargs: Any) -> Any:
            self.count += 1
            if self.count == self._crash_at and not self._after:
                raise _Crash(name)
            result = await target(*args, **kwargs)
            if self.count == self._crash_at:
                raise _Crash(name)
            return result

        return call


@dataclass
class Env:
    sessions: async_sessionmaker[AsyncSession]
    account: uuid.UUID
    bot: uuid.UUID
    fake: FakeExchangeAdapter
    clock: FakeClock
    sleeps: list[int] = field(default_factory=list)
    triggers: list[str] = field(default_factory=list)
    on_sleep: Callable[[int], Awaitable[None]] | None = None

    async def sleep(self, ms: int) -> None:
        self.sleeps.append(ms)
        self.clock.advance(ms)
        if self.on_sleep is not None:
            await self.on_sleep(ms)

    async def trigger(self, reason: str) -> None:
        self.triggers.append(reason)

    def protocol(
        self,
        adapter: object | None = None,
        *,
        policy: EmergencyPolicy = POLICY,
        on_task_died: Callable[[], None] | None = None,
    ) -> EmergencyStop:
        return EmergencyStop(
            self.sessions,
            cast(ExchangeAdapter, self.fake if adapter is None else adapter),
            account_id=self.account,
            host_id=HOST,
            policy=policy,
            submission_policy=SUBMISSION,
            sleeper=self.sleep,
            reconcile=self.trigger,
            rng=random.Random(7),  # noqa: S311 — детермінований jitter
            on_task_died=on_task_died,
        )


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


async def _env(engine: AsyncEngine, clock: FakeClock, *, bot_status: str = "RUNNING") -> Env:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model, status=bot_status)
        for instrument in (INSTRUMENT, OTHER_INSTRUMENT):
            await conn.execute(
                pg_insert(InstrumentRow)
                .values(
                    exchange="bybit",
                    mode="demo",
                    symbol=instrument.symbol,
                    tick_size=instrument.tick_size,
                    qty_step=instrument.qty_step,
                    min_qty=instrument.min_qty,
                    min_notional=instrument.min_notional,
                    max_qty=instrument.max_qty,
                    max_leverage=instrument.max_leverage,
                    launch_time_ms=instrument.launch_time_ms,
                    status=instrument.status,
                    updated_at_ms=clock.now_ms(),
                )
                .on_conflict_do_nothing()
            )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    return Env(sessions=sessions, account=account, bot=bot, fake=make_fake(), clock=clock)


async def _resting_entry(env: Env, *, price: str = "50000", symbol: str = SYMBOL) -> OrderRef:
    """Вхід бота (LIMIT GTC нижче ринку), прийнятий біржею: `OPEN` у БД і на Fake."""
    order = NewOrder(
        account_id=env.account,
        mode="demo",
        bot_id=env.bot,
        origin="MANUAL_TEST",
        symbol=symbol,
        side="BUY",
        order_type="LIMIT",
        reduce_only=False,
        qty=D("0.01"),
        price=D(price),
        sl_price=D(price) - D("1000"),
        tp_price=D(price) + D("2000"),
    )
    permit = permit_for(order)
    async with env.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    result = await submit_order(
        env.sessions,
        env.fake,
        ref,
        priority=RequestPriority.RECONCILE,
        policy=SUBMISSION,
        sleeper=env.sleep,
        host_id=HOST,
        permit=permit,
        reconcile=env.trigger,
    )
    assert result.outcome is SubmitOutcome.ACCEPTED
    return result.order


async def _manual_position(fake: FakeExchangeAdapter, *, symbol: str = SYMBOL, sl: str = "59000") -> None:
    fake.open_external_position(symbol=symbol, side=PositionSide.LONG, qty=D("0.01"))
    await fake.set_position_protection(
        PositionProtection(symbol=symbol, position_side=PositionSide.LONG, stop_loss=D(sl))
    )


async def _scenario(env: Env) -> dict[str, str]:
    """Типова ціль: позиція з SL, наш вхід, ручний вхід, ручний reduceOnly, ордери чужого `HOST_ID` і зіпсований."""
    await _manual_position(env.fake)
    entry = await _resting_entry(env)
    manual_entry = env.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("40000"))
    manual_exit = env.fake.place_external_order(
        symbol=SYMBOL, side=Side.SELL, qty=D("0.01"), price=D("70000"), reduce_only=True
    )
    env.fake.place_external_order(
        symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("41000"), client_order_id=FOREIGN_ID
    )
    env.fake.place_external_order(
        symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("42000"), client_order_id=MALFORMED_ID
    )
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    assert entry.client_order_id is not None
    return {
        "entry": entry.client_order_id,
        "entry_id": str(entry.id),
        "manual_entry": manual_entry.exchange_order_id,
        "manual_exit": manual_exit.exchange_order_id,
    }


async def _order_state(env: Env, order_id: uuid.UUID) -> str:
    async with env.sessions() as session:
        return (await session.execute(select(Order.state).where(Order.id == order_id))).scalar_one()


async def _steps(env: Env, run_id: uuid.UUID) -> list[EmergencyStep]:
    async with env.sessions() as session:
        rows = await session.execute(
            select(EmergencyStep).where(EmergencyStep.run_id == run_id).order_by(EmergencyStep.id)
        )
        return list(rows.scalars())


async def _bot_statuses(env: Env) -> dict[uuid.UUID, str]:
    async with env.sessions() as session:
        rows = await session.execute(select(Bot.id, Bot.status).where(Bot.account_id == env.account))
        return {row.id: row.status for row in rows}


def _closes(fake: FakeExchangeAdapter) -> list[PlaceOrderRequest]:
    requests = [cast(PlaceOrderRequest, call.args["request"]) for call in fake.calls_to("place_order")]
    return [request for request in requests if request.reduce_only]


def _cancel_keys(fake: FakeExchangeAdapter) -> list[str]:
    return [
        cast(str, call.args["client_order_id"] or call.args["exchange_order_id"])
        for call in fake.calls_to("cancel_order")
    ]


async def _assert_target_reached(env: Env, run_id: uuid.UUID) -> None:
    run = await load_active_run(env.sessions, env.account)
    assert run is not None
    assert (run.id, run.status) == (run_id, "COMPLETED")
    assert run.completed_at_ms is not None
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []
    left = await env.fake.fetch_open_orders(priority=RequestPriority.PROTECTION, symbol=SYMBOL)
    assert sorted(order.client_order_id or "" for order in left) == sorted([FOREIGN_ID, MALFORMED_ID])


# --- щасливий шлях ---


async def test_protocol_reaches_the_target_and_completes(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    ids = await _scenario(env)
    run = await load_active_run(env.sessions, env.account)
    assert run is not None

    with capture_logs() as logs:
        final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    await _assert_target_reached(env, run.id)
    assert await _order_state(env, uuid.UUID(ids["entry_id"])) == "CANCELED"
    assert (await _bot_statuses(env))[env.bot] == "EMERGENCY_STOP"
    closes = _closes(env.fake)
    assert [(c.symbol, c.side, c.order_type, c.qty) for c in closes] == [
        (SYMBOL, Side.SELL, OrderType.MARKET, D("0.01"))
    ]
    # Кожен ордер скасовано рівно раз; чужі не чіпались.
    cancels = Counter(_cancel_keys(env.fake))
    assert cancels == Counter({ids["entry"]: 1, ids["manual_entry"]: 1, ids["manual_exit"]: 1})
    # Порядок: вхідні — до закриття (крок 2), ручний reduceOnly — після (крок 5).
    order = [
        (call.method, call.args.get("client_order_id") or call.args.get("exchange_order_id"))
        for call in env.fake.calls
        if call.method in ("cancel_order", "place_order")
    ]
    close_at = next(i for i, (method, _) in enumerate(order) if method == "place_order" and i > 0)
    assert order.index(("cancel_order", ids["entry"])) < close_at
    assert order.index(("cancel_order", ids["manual_entry"])) < close_at
    assert order.index(("cancel_order", ids["manual_exit"])) > close_at
    # Журнал: кроки 1–6, кожен по разу, успішно.
    steps = await _steps(env, run.id)
    assert [(s.step_no, s.attempt, s.status) for s in steps] == [(n, 1, "SUCCEEDED") for n in range(1, 7)]
    # Ордери чужого HOST_ID / зіпсований префікс — один CRITICAL на ордер за запуск (бачать кроки 2, 5, 6).
    foreign = [entry for entry in logs if entry["event"] == "emergency_foreign_host_order"]
    assert sorted(entry["client_order_id"] for entry in foreign) == sorted([FOREIGN_ID, MALFORMED_ID])
    assert all(entry["log_level"] == "critical" for entry in foreign)
    completed = [entry for entry in logs if entry["event"] == "emergency_stop_completed"]
    assert len(completed) == 1
    assert completed[0]["log_level"] == "critical"
    async with env.sessions() as session:
        report = (await session.execute(select(EmergencyRun.report).where(EmergencyRun.id == run.id))).scalar_one()
    assert report is not None
    assert report["symbols"] == [SYMBOL]
    assert [(c["symbol"], c["side"], c["qty"]) for c in report["closed"]] == [(SYMBOL, "LONG", "0.01")]
    assert report["fills"]["count"] >= 1
    assert sorted(report["foreign_orders"]) == sorted(
        o.exchange_order_id
        for o in await env.fake.fetch_open_orders(priority=RequestPriority.PROTECTION, symbol=SYMBOL)
    )
    assert report["attempts"] == {str(n): 1 for n in range(1, 7)}
    # Захисні виклики — лише з пріоритетом PROTECTION.
    protocol_calls = [call for call in env.fake.calls if call.method in ("fetch_open_orders", "fetch_positions")]
    assert {call.priority for call in protocol_calls} == {RequestPriority.PROTECTION}


async def test_position_stop_orders_are_left_until_the_position_is_closed(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    stops = await env.fake.fetch_open_orders(priority=RequestPriority.PROTECTION, symbol=SYMBOL)
    assert [order.stop_order_type is not None for order in stops] == [True]
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    # SL позиції ніхто не скасовував: Bybit деактивує його сам після закриття (рішення 0035).
    assert stops[0].exchange_order_id not in _cancel_keys(env.fake)
    assert len(_closes(env.fake)) == 1


async def test_without_target_symbols_activity_the_run_completes_at_once(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    final = await env.protocol().run_active()

    assert final is not None
    assert (final.id, final.status) == (run_id, "COMPLETED")
    assert env.fake.calls_to("place_order") == []
    assert env.fake.calls_to("cancel_order") == []


async def test_no_active_run_does_nothing(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    assert await env.protocol().run_active() is None
    assert env.fake.calls == []


# --- рестарт ---


async def _crash_once(env: Env, crash_at: int, *, after: bool = False) -> int:
    crashing = _CrashingAdapter(env.fake, crash_at, after=after)
    with pytest.raises(_Crash):
        await env.protocol(crashing).run_active()
    return crashing.count


@pytest.mark.slow
@pytest.mark.parametrize("after", [False, True], ids=["before-call", "after-call"])
async def test_restart_after_any_exchange_call_reaches_the_target_without_double_actions(
    engine: AsyncEngine, fake_clock: FakeClock, after: bool
) -> None:
    """«kill -9» перед кожним викликом біржі або одразу після того, як біржа його виконала (посеред кожного кроку й
    між кроками) → нова інстанція продовжує з `current_step` і доходить до тієї самої цілі: одне закриття, кожен
    ордер скасовано не більше разу."""
    baseline = await _env(engine, fake_clock)
    await _scenario(baseline)
    counting = _CrashingAdapter(baseline.fake, None)
    await baseline.protocol(counting).run_active()
    total = counting.count
    assert total > 10

    for crash_at in range(1, total + 1):
        env = await _env(engine, fake_clock)
        ids = await _scenario(env)
        run = await load_active_run(env.sessions, env.account)
        assert run is not None
        before = len(env.fake.calls)
        await _crash_once(env, crash_at, after=after)
        crashed_step = (await load_active_run(env.sessions, env.account)).current_step  # type: ignore[union-attr]

        final = await env.protocol().run_active()

        assert final is not None, crash_at
        assert final.status == "COMPLETED", crash_at
        await _assert_target_reached(env, run.id)
        assert len(_closes(env.fake)) == 1, crash_at
        cancels = Counter(_cancel_keys(env.fake))
        assert max(cancels.values()) == 1, (crash_at, cancels)
        assert set(cancels) == {ids["entry"], ids["manual_entry"], ids["manual_exit"]}, crash_at
        assert await _order_state(env, uuid.UUID(ids["entry_id"])) == "CANCELED"
        # Перервана спроба закрита як `interrupted`, наступна — того самого кроку (продовження з `current_step`).
        steps = await _steps(env, run.id)
        interrupted = [i for i, s in enumerate(steps) if s.error == "interrupted"]
        assert len(interrupted) == 1, crash_at
        assert steps[interrupted[0]].step_no == steps[interrupted[0] + 1].step_no == crashed_step, crash_at
        assert len(env.fake.calls) > before


# --- закриття: повтори й limit IOC ---


async def test_market_close_rejected_max_attempts_times_escalates_to_limit_ioc(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    env.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)

    with capture_logs() as logs:
        final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    closes = _closes(env.fake)
    assert [c.order_type for c in closes] == [OrderType.MARKET] * POLICY.max_attempts + [OrderType.LIMIT]
    ioc = closes[-1]
    # Лонг: bid × (1 − 1%) = 59390.1, вниз до tickSize 0.1.
    assert (ioc.side, ioc.price, ioc.time_in_force, ioc.qty) == (Side.SELL, D("59390.1"), TimeInForce.IOC, D("0.01"))
    async with env.sessions() as session:
        report = (await session.execute(select(EmergencyRun.report).where(EmergencyRun.id == final.id))).scalar_one()
    assert report is not None
    # Відхилені закриття у звіт «закрито» не потрапляють (рев'ю 2/3, Д2).
    assert [(c["ioc"], c["outcome"]) for c in report["closed"]] == [(True, "ACCEPTED")]
    escalated = [entry for entry in logs if entry["event"] == "emergency_close_escalated_ioc"]
    assert len(escalated) == 1
    assert escalated[0]["log_level"] == "critical"
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []
    # Після вичерпання market-спроб верифікація чекає паузою перед наступною спробою.
    assert any(ms >= 400 for ms in env.sleeps if ms != 500)


async def test_ioc_rejected_over_the_price_step_is_sent_again_by_the_new_rules(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """T3.14: біржа збільшила крок ціни, IOC за старим кроком відхилено. Правила перечитано — новий ордер за новим."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    env.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010"))
    env.fake.update_instrument(INSTRUMENT.model_copy(update={"tick_size": D("5")}))
    cache = rules_cache(env.sessions, env.fake, env.account)

    async def reread(_ms: int) -> None:
        # Задача процесу (`runtime._instrument_rejections`) робить те саме між спробами закриття.
        await cache.refresh_after_rejection()

    try:
        async with restored_rules(engine):
            await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
            env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)
            env.fake.fail_next("place_order", Fault.rejected(code="10001", reason="price step"))
            # Між двома IOC — market (рішення 0083); він теж не проходить.
            env.fake.fail_next("place_order", Fault.rejected())
            env.on_sleep = reread
            final = await env.protocol().run_active()
    finally:
        async with engine.begin() as conn:
            await conn.execute(
                update(InstrumentRow).where(InstrumentRow.symbol == SYMBOL).values(tick_size=INSTRUMENT.tick_size)
            )

    assert final is not None
    assert final.status == "COMPLETED"
    limits = [c for c in _closes(env.fake) if c.order_type is OrderType.LIMIT]
    # bid × (1 − 1%) = 59390.1: старий крок 0.1, новий 5 — вниз до 59390.
    assert [c.price for c in limits] == [D("59390.1"), D("59390")]
    assert len({c.client_order_id for c in limits}) == 2


async def test_short_position_ioc_price_is_ask_plus_slippage_rounded_up(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    env.fake.open_external_position(symbol=SYMBOL, side=PositionSide.SHORT, qty=D("0.02"))
    env.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010.03"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    env.fake.fail_next("place_order", Fault.rejected(), times=1)

    final = await env.protocol(policy=EmergencyPolicy(1, 60_000, D("0.5"))).run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    ioc = _closes(env.fake)[-1]
    # 60010.03 × 1.005 = 60310.08015 → вгору до 0.1 = 60310.1.
    assert (ioc.side, ioc.order_type, ioc.price) == (Side.BUY, OrderType.LIMIT, D("60310.1"))


async def test_close_failures_before_escalation_do_not_count_unsent_attempts(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Спроба кроку 3, що не прочитала позицій, не наближає limit IOC: лічильник — лише відправлені закриття."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    # Крок 2 не читає позицій; перші 5 читань (крок 3) падають — більше за max_attempts.
    env.fake.fail_next("fetch_positions", Fault.unavailable(), times=5)

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert [c.order_type for c in _closes(env.fake)] == [OrderType.MARKET]


# --- недоступна біржа ---


async def test_exchange_unavailable_retries_with_backoff_and_reminders(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    env.fake.fail_next("fetch_open_orders", Fault.unavailable(), times=1)
    env.fake.fail_next("fetch_positions", Fault.timeout(), times=7)

    with capture_logs() as logs:
        final = await env.protocol(policy=EmergencyPolicy(3, 5_000, D("1"))).run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert len(_closes(env.fake)) == 1
    # Паузи ростуть (backoff із jitter ±20 %) і обмежені.
    retry_sleeps = [ms for ms in env.sleeps if ms != 500]
    assert len(retry_sleeps) >= 6
    assert retry_sleeps[3] > retry_sleeps[0]
    assert max(env.sleeps) <= 36_000
    reminders = [entry for entry in logs if entry["event"] == "emergency_stop_reminder"]
    assert reminders
    assert all(entry["log_level"] == "critical" for entry in reminders)
    assert all(entry["run_id"] == str(run_id) for entry in reminders)
    # Не частіше ніж раз на інтервал: за ~сумою пауз — не більше за (сума / інтервал) + 1.
    assert len(reminders) <= sum(env.sleeps) // 5_000 + 1
    step3 = [s for s in await _steps(env, run_id) if s.step_no == 3]
    assert [s.status for s in step3][:7] == ["FAILED"] * 7
    assert {s.error for s in step3[:7]} == {"ExchangeTimeout"} or {s.error for s in step3[:7]} == {"TimeoutError"}


# --- пізній вхід (T4.0, рев'ю) ---


async def test_entry_queued_after_the_send_check_blocks_completion_until_resolved(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Вхід пройшов перевірку перед відправкою і стоїть у черзі лімітера (`SUBMITTING`), а тоді — Emergency Stop.
    `COMPLETED` не настає, поки вхід у дорозі; коли запит «виходить» з черги і виконується — позицію закрито."""
    env = await _env(engine, fake_clock)
    order = NewOrder(
        account_id=env.account,
        mode="demo",
        bot_id=env.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="BUY",
        order_type="MARKET",
        reduce_only=False,
        qty=D("0.01"),
        sl_price=D("59000"),
        tp_price=D("62000"),
    )
    permit = permit_for(order)
    async with env.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    ref = await begin_submission(env.sessions, ref, permit=permit)
    assert ref.state == "SUBMITTING"
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    released: list[str] = []

    async def release(ms: int) -> None:
        if ms < 800 or released:
            return
        run = await load_active_run(env.sessions, env.account)
        assert run is not None
        assert run.status == "RUNNING"
        async with env.sessions() as session:
            row = await session.get(Order, ref.id)
            assert row is not None
            await env.fake.place_order(order_request(row), priority=RequestPriority.RECONCILE)
        released.append(row.client_order_id or "")

    env.on_sleep = release

    final = await env.protocol().run_active()

    assert released, "крок 6 мав чекати вхід у дорозі"
    assert final is not None
    assert final.status == "COMPLETED"
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []
    assert await _order_state(env, ref.id) == "FILLED"
    assert len(_closes(env.fake)) == 1
    waited = [s for s in await _steps(env, run_id) if s.step_no == 6 and s.status == "FAILED"]
    assert waited
    assert waited[0].details is not None
    assert waited[0].details["entries_in_flight"] == [str(ref.id)]


async def test_pending_cancel_left_after_a_failed_cancel_is_cancelled_again(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    entry = await _resting_entry(env)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    env.fake.fail_next("cancel_order", Fault.unavailable(), times=1)

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert _cancel_keys(env.fake) == [entry.client_order_id, entry.client_order_id]
    assert await _order_state(env, entry.id) == "CANCELED"


async def test_filled_while_cancelling_loads_fills_and_closes_the_position(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Вхід, що встиг виконатися до скасування (`NOT_ACTIVE` + `FILLED`): fills дозавантажено, позицію закрито."""
    env = await _env(engine, fake_clock)
    entry = await _resting_entry(env)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    env.fake.set_price(SYMBOL, last=D("49990"))
    assert entry.client_order_id is not None
    env.fake.fill_order(client_order_id=entry.client_order_id)

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert await _order_state(env, entry.id) == "FILLED"
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []
    assert [(c.side, c.qty) for c in _closes(env.fake)] == [(Side.SELL, D("0.01"))]


# --- боти й ціль ---


async def test_stopped_and_active_bots_on_one_symbol_and_a_stopped_only_symbol(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    async with engine.begin() as conn:
        model = await make_model(conn)
        stopped_same = await make_bot(conn, env.account, model_version=model, status="STOPPED")
        stopped_other = await make_bot(conn, env.account, model_version=model, status="STOPPED", symbol=OTHER_SYMBOL)
    env.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    env.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.SHORT, qty=D("0.1"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert await _bot_statuses(env) == {
        env.bot: "EMERGENCY_STOP",
        stopped_same: "STOPPED",
        stopped_other: "STOPPED",
    }
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []
    async with env.sessions() as session:
        rows = await session.execute(
            select(Order.symbol, Order.bot_id).where(Order.account_id == env.account, Order.reduce_only.is_(True))
        )
        owners = {row.symbol: row.bot_id for row in rows}
    # Активний бот символу — власник закриття; символ лише зі STOPPED-ботом — теж ціль.
    assert owners == {SYMBOL: env.bot, OTHER_SYMBOL: stopped_other}


async def test_manual_position_outside_the_target_is_not_touched(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    env.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.LONG, qty=D("0.1"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert [p.symbol for p in await env.fake.fetch_positions(priority=RequestPriority.PROTECTION)] == [OTHER_SYMBOL]
    assert _closes(env.fake) == []


async def test_accounts_are_isolated(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    other = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    other_entry = await _resting_entry(other)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    await env.protocol().run_active()

    assert await _order_state(other, other_entry.id) == "OPEN"
    assert (await _bot_statuses(other))[other.bot] == "RUNNING"
    assert await load_active_run(other.sessions, other.account) is None


# --- задача, пробудження, «Зупинити все» ---


async def test_task_processes_the_run_on_start_and_on_wake(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    protocol = env.protocol()
    protocol.start()
    task = protocol._task
    protocol.start()
    assert protocol._task is task
    try:
        await protocol.wait_idle()  # запуску немає — нічого
        assert env.fake.calls == []
        await _manual_position(env.fake)
        with capture_logs() as logs:
            protocol.wake(account_id=uuid.uuid4(), run_id=uuid.uuid4())  # чужий акаунт — лише error
        assert [entry["event"] for entry in logs] == ["emergency_wake_wrong_account"]
        # Тригер (PPM / монітор лімітів) будить задачу через `EmergencyWaker`.
        run_id = await request_emergency_stop(
            env.sessions, account_id=env.account, trigger="CRITICAL_ERROR", reason="test", waker=protocol
        )
        await protocol.wait_idle()
        run = await load_active_run(env.sessions, env.account)
        assert run is not None
        assert (run.id, run.status) == (run_id, "COMPLETED")
        assert len(_closes(env.fake)) == 1
    finally:
        await protocol.stop()
    assert task is not None
    assert task.done()


async def test_a_dead_task_calls_the_death_hook_and_can_be_started_again(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """T5.1 3/3: смерть задачі (не через `stop()`) — CRITICAL і хук нагляду акаунта (блок входів, перезапуск).
    `stop()` хук не кличе. Збій самого хука не ламає колбек."""
    env = await _env(engine, fake_clock)
    died: list[str] = []
    protocol = env.protocol(on_task_died=lambda: died.append("died"))
    protocol.start()
    first = protocol._task
    assert first is not None
    await protocol.wait_idle()
    with capture_logs() as logs:
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        await asyncio.sleep(0)
    assert died == ["died"]
    assert [e["log_level"] for e in logs if e["event"] == "emergency_stop_task_died"] == ["critical"]
    protocol.start()  # перезапуск нагляду
    second = protocol._task
    assert second is not None
    assert second is not first
    assert not second.done()
    await protocol.stop()
    await asyncio.sleep(0)
    assert died == ["died"]


async def test_a_failing_death_hook_is_logged(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)

    def broken() -> None:
        raise RuntimeError("hook bug")

    protocol = env.protocol(on_task_died=broken)
    protocol.start()
    task = protocol._task
    assert task is not None
    with capture_logs() as logs:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
    assert [e["log_level"] for e in logs if e["event"] == "emergency_stop_death_hook_failed"] == ["critical"]
    await protocol.stop()


async def test_task_resumes_an_interrupted_run_after_restart(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    await _scenario(env)
    await _crash_once(env, 4)
    protocol = env.protocol()
    protocol.start()
    try:
        await protocol.wait_idle()
    finally:
        await protocol.stop()
    run = await load_active_run(env.sessions, env.account)
    assert run is not None
    assert run.status == "COMPLETED"


async def test_stop_all_starts_one_run_per_account_with_a_shared_group(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    first = await _env(engine, fake_clock)
    second = await _env(engine, fake_clock)
    bystander = await _env(engine, fake_clock)
    active = await request_emergency_stop(first.sessions, account_id=first.account, trigger="UI", reason="earlier")
    woken: list[tuple[uuid.UUID, uuid.UUID]] = []

    class Waker:
        def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
            woken.append((account_id, run_id))

    started = await request_emergency_stop_all(
        first.sessions,
        trigger="UI",
        reason="stop all",
        wakers={first.account: Waker(), second.account: Waker()},
        account_ids=[first.account, second.account],
    )

    assert set(started) == {first.account, second.account}
    assert started[first.account] == active  # активний запуск продовжується
    async with first.sessions() as session:
        runs = {
            row.account_id: row
            for row in (
                await session.execute(select(EmergencyRun).where(EmergencyRun.id.in_(list(started.values()))))
            ).scalars()
        }
    assert runs[first.account].group_id is None  # групу активного запуску не переписано
    assert runs[second.account].group_id is not None
    assert sorted(woken) == sorted([(first.account, active), (second.account, started[second.account])])
    assert await load_active_run(bystander.sessions, bystander.account) is None  # не з переліку — не зачеплено


async def test_stop_all_gives_new_runs_one_shared_group(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    first = await _env(engine, fake_clock)
    second = await _env(engine, fake_clock)

    started = await request_emergency_stop_all(
        first.sessions, trigger="UI", reason="stop all", account_ids=[first.account, second.account]
    )

    async with first.sessions() as session:
        groups = (
            await session.scalars(select(EmergencyRun.group_id).where(EmergencyRun.id.in_(list(started.values()))))
        ).all()
    assert len(groups) == 2
    assert groups[0] is not None
    assert groups[0] == groups[1]


async def test_stop_all_continues_past_a_failed_account(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    env = await _env(engine, fake_clock)
    missing = uuid.uuid4()  # немає рядка system_state — крок 1 не вдається

    class Broken:
        def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
            raise RuntimeError("waker")

    with capture_logs() as logs, pytest.raises(EmergencyStopAllIncomplete) as caught:
        await request_emergency_stop_all(
            env.sessions, trigger="UI", reason="x", wakers={env.account: Broken()}, account_ids=[missing, env.account]
        )
    assert caught.value.failed == {missing: "LookupError"}
    run = await load_active_run(env.sessions, env.account)
    assert run is not None
    # Збій пробудження після коміту — не «не запущено»: запуск записано, задача підхопить його сама.
    assert caught.value.started == {env.account: run.id}
    assert [entry["log_level"] for entry in logs if entry["event"] == "emergency_wake_failed"] == ["critical"]


async def test_policy_from_settings_and_bounds() -> None:
    from app.core.config import Settings

    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    policy = EmergencyPolicy.from_settings(settings)
    assert (policy.max_attempts, policy.alert_interval_ms, policy.ioc_slippage_pct) == (
        settings.emergency_max_attempts,
        settings.emergency_alert_interval_s * 1_000,
        settings.emergency_ioc_slippage_pct,
    )
    with pytest.raises(ValueError, match="max_attempts"):
        EmergencyPolicy(0, 1_000, D("1"))
    with pytest.raises(ValueError, match="ioc_slippage_pct"):
        EmergencyPolicy(1, 1_000, 1.0)  # type: ignore[arg-type]


# --- регресії рев'ю частини 2/3 ---


class _Hooked:
    """Пропускає виклики до Fake; `before(name)` — перед кожним викликом (сценарій гонки), `fail(name)` — збій."""

    def __init__(
        self,
        inner: FakeExchangeAdapter,
        *,
        before: Callable[[str, int], None] | None = None,
        fail: Callable[[str], Exception | None] | None = None,
    ) -> None:
        self._inner = inner
        self._before = before
        self._fail = fail
        self.empty_position_reads = 0

    def __getattr__(self, name: str) -> Any:
        target = getattr(self._inner, name)
        if not callable(target) or name.startswith("_"):
            return target

        async def call(*args: Any, **kwargs: Any) -> Any:
            if self._before is not None:
                self._before(name, self.empty_position_reads)
            if self._fail is not None and (error := self._fail(name)) is not None:
                raise error
            result = await target(*args, **kwargs)
            if name == "fetch_positions" and result == []:
                self.empty_position_reads += 1
            return result

        return call


async def test_step5_keeps_the_stop_loss_of_a_position_that_appeared_after_the_flat_read(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Рев'ю 2/3, Б1: позиція з SL з'являється між читанням позицій кроку 5 і читанням ордерів (вхід виконався, REST
    позицій відстає). SL живої позиції не скасовується; позицію закриває новий прохід."""
    env = await _env(engine, fake_clock)
    env.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    appeared: list[str] = []

    def before(name: str, empty_reads: int) -> None:
        # Крок 4 і крок 5 прочитали «0 позицій» — і саме тоді вхід виконується.
        if name == "fetch_open_orders" and empty_reads == 2 and not appeared:
            env.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.02"))
            env.fake._positions[SYMBOL].stop_loss = D("58000")
            env.fake._sync_position_stops(SYMBOL)
            appeared.extend(
                o.exchange_order_id
                for o in env.fake.all_orders()
                if o.stop_order_type is not None and o.status.value == "UNTRIGGERED"
            )

    final = await env.protocol(_Hooked(env.fake, before=before)).run_active()

    assert appeared, "сценарій гонки не відбувся"
    assert final is not None
    assert final.status == "COMPLETED"
    assert not set(appeared) & set(_cancel_keys(env.fake))  # SL живої позиції ніхто не скасовував
    assert [c.qty for c in _closes(env.fake)] == [D("0.01"), D("0.02")]
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []


async def test_manual_conditional_entry_is_cancelled_before_the_close(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Рев'ю 2/3, В1: ручний умовний вхід (без id і без `reduceOnly`) — не TP/SL позиції, скасовується на кроці 2."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    stop_entry = env.fake.place_external_order(
        symbol=SYMBOL,
        side=Side.BUY,
        qty=D("0.01"),
        price=D("61000"),
        stop_order_type=StopOrderType.CONDITIONAL,
        trigger_price=D("61000"),
    )
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    calls = [
        (call.method, call.args.get("exchange_order_id"))
        for call in env.fake.calls
        if call.method in ("cancel_order", "place_order")
    ]
    assert calls.index(("cancel_order", stop_entry.exchange_order_id)) < calls.index(("place_order", None))


async def test_our_order_live_on_exchange_but_created_in_db_is_cancelled_and_does_not_block_closing(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Рев'ю 2/3, Б2/В2: біржа має наш ордер, а БД — `CREATED` (відновлення з бекапу). Скасування — адаптером за id
    біржі, CRITICAL і звірка; закриття позицій не блокується (раніше крок 2 повторювався вічно)."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    order = NewOrder(
        account_id=env.account,
        mode="demo",
        bot_id=env.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side="BUY",
        order_type="LIMIT",
        reduce_only=False,
        qty=D("0.01"),
        price=D("50000"),
        sl_price=D("49000"),
        tp_price=D("52000"),
    )
    permit = permit_for(order)
    async with env.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
        row = await session.get(Order, ref.id)
        assert row is not None
        await env.fake.place_order(order_request(row), priority=RequestPriority.RECONCILE)
    live = next(o for o in env.fake.all_orders() if o.client_order_id == ref.client_order_id)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    async def stop_on_pass_wait(ms: int) -> None:
        if ms >= 800:  # CREATED-вхід лишається «в дорозі» до звірки: COMPLETED тут не настає
            raise _Crash("pass")

    env.on_sleep = stop_on_pass_wait
    with capture_logs() as logs, pytest.raises(_Crash):
        await env.protocol().run_active()

    assert live.exchange_order_id in _cancel_keys(env.fake)
    assert "emergency_order_anomaly" in env.triggers
    assert [e["log_level"] for e in logs if e["event"] == "emergency_order_state_contradicts_exchange"] == ["critical"]
    assert len(_closes(env.fake)) == 1
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []


async def test_unexpected_cancel_errors_do_not_block_closing(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Рев'ю 2/3, Б2: не-біржовий збій скасування (`RateLimiterError` — `RuntimeError`) — кроки 3–4 однаково йдуть."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    manual = env.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.01"), price=D("40000"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    failures = [RuntimeError("limiter closed"), RuntimeError("limiter closed")]

    def fail(name: str) -> Exception | None:
        return failures.pop() if name == "cancel_order" and failures else None

    final = await env.protocol(_Hooked(env.fake, fail=fail)).run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert _cancel_keys(env.fake) == [manual.exchange_order_id]
    run_steps = await _steps(env, final.id)
    assert (run_steps[1].step_no, run_steps[1].status, run_steps[1].error) == (2, "FAILED", "cancel_incomplete")
    assert run_steps[2].step_no == 3  # закриття не чекало на скасування


async def test_bot_started_during_the_run_blocks_completion_until_marked(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Рев'ю 2/3, Д3: `COMPLETED` лише коли всі не-`STOPPED` боти акаунта в `EMERGENCY_STOP`."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    late: list[uuid.UUID] = []

    async def add_bot(ms: int) -> None:
        if not late:
            async with engine.begin() as conn:
                model = await make_model(conn)
                late.append(await make_bot(conn, env.account, model_version=model, symbol=OTHER_SYMBOL))

    env.on_sleep = add_bot

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    assert (await _bot_statuses(env))[late[0]] == "EMERGENCY_STOP"
    waited = [s for s in await _steps(env, final.id) if s.step_no == 6 and s.status == "FAILED"]
    assert waited
    assert waited[0].details is not None
    assert waited[0].details["bots_not_stopped"] == [str(late[0])]


async def test_concurrent_run_active_calls_run_one_pass(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Рев'ю 2/3, В4: два виклики `run_active` одного протоколу не дублюють кроків."""
    env = await _env(engine, fake_clock)
    await _manual_position(env.fake)
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    protocol = env.protocol()

    results = await asyncio.gather(protocol.run_active(), protocol.run_active())

    assert [run.status for run in results if run is not None] == ["COMPLETED", "COMPLETED"]
    steps = await _steps(env, run_id)
    assert [(s.step_no, s.attempt, s.status) for s in steps] == [(n, 1, "SUCCEEDED") for n in range(1, 7)]
    assert len(_closes(env.fake)) == 1


async def test_position_stop_type_without_reduce_only_is_kept_until_the_close(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Повторне рев'ю 2/3: TP/SL позиції (без id, тип TP/SL) крок 2 не знімає навіть із `reduceOnly=false`."""
    env = await _env(engine, fake_clock)
    env.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    stop = env.fake.place_external_order(
        symbol=SYMBOL,
        side=Side.SELL,
        qty=D("0.01"),
        price=D("58000"),
        stop_order_type=StopOrderType.STOP_LOSS,
        trigger_price=D("58000"),
    )
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")

    final = await env.protocol().run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    calls = [
        (call.method, call.args.get("exchange_order_id"))
        for call in env.fake.calls
        if call.method in ("cancel_order", "place_order")
    ]
    assert calls.index(("place_order", None)) < calls.index(("cancel_order", stop.exchange_order_id))


async def test_whole_step2_failure_goes_on_to_closing(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Повторне рев'ю 2/3: непередбачений збій усього кроку 2 (не біржовий) — далі крок 3, а не повтор кроку 2."""
    env = await _env(engine, fake_clock)
    env.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.01"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    failures = [RuntimeError("limiter closed")]

    def fail(name: str) -> Exception | None:
        return failures.pop() if name == "fetch_open_orders" and failures else None

    final = await env.protocol(_Hooked(env.fake, fail=fail)).run_active()

    assert final is not None
    assert final.status == "COMPLETED"
    run_steps = await _steps(env, final.id)
    assert (run_steps[1].step_no, run_steps[1].status, run_steps[1].error) == (2, "FAILED", "RuntimeError")
    assert run_steps[2].step_no == 3
    assert len(_closes(env.fake)) == 1
