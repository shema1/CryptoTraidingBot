"""Виконавець time-stop акаунта (ТЗ §6.6, §7.2; T5.3 частина 2/3; документ блоку `docs/architecture/b2-bot.md` §6).

`FakeExchangeAdapter` (обгортка тестів звірки: гачок перечитування позиції, підміна розміру) + справжня тестова БД +
підмінний годинник. Світ — той самий, що в `tests/reconcile/test_periodic.py`: тести кроку 7а, що закривав позиції
до T5.3, перенесено сюди без послаблення (крок 7а тепер лише будить виконавця). Очікування — умова стану, не `sleep`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any

import pytest
from sqlalchemy import insert, select, update

import app.trading.time_stop as time_stop_module
from app.core.clock import CLOCK_DRIFT_LIMIT_MS
from app.exchange.errors import ExchangeUnavailable
from app.exchange.fake import Fault
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import OrderType, Side
from app.protection.emergency import request_emergency_stop
from app.reconcile.periodic import CREATED_ENTRY_MAX_AGE_MS
from app.reconcile.startup import StartupReconcile
from app.trading.models import Bot, Order, Position
from app.trading.order_state import NewOrder, OrderRef, begin_submission, create_order, transition_order
from app.trading.submission import NOT_SENT_CODE, SubmissionPolicy, abandon_created, order_request, submit_order
from app.trading.time_stop import (
    CREATED_EXIT_MAX_AGE_MS,
    REJECT_BACKOFF_MAX_MS,
    REJECT_BACKOFF_MIN_MS,
    TIME_STOP_EXIT_REASON,
    TIME_STOP_TICK_MS,
    TimeStopExecutor,
)
from tests.db.factories import HOUR_MS, make_bot, make_model, position_values
from tests.exchange.factories import OTHER_SYMBOL, SYMBOL
from tests.reconcile.test_periodic import (
    World,
    _aged_position,
    _bot,
    _bot_position,
    _closes,
    _created,
    _exchange_qty,
    _set_bot,
    _submitting,
    _until,
    world,
)
from tests.reconcile.test_startup import HOST, D, _events, engine, logs

__all__ = ["engine", "logs", "world"]  # фікстури зі світу звірки

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


# --- допоміжне ---


def _executor(
    world: World,
    *,
    waiter: Callable[[asyncio.Event, int], Awaitable[None]] | None = None,
    tick_ms: int = TIME_STOP_TICK_MS,
) -> TimeStopExecutor:
    return TimeStopExecutor(
        world.sessions,
        world.fake,
        account_id=world.account,
        host_id=HOST,
        policy=SubmissionPolicy.from_settings(world.settings),
        sleeper=world.sleep,
        reconcile=world.stream.trigger,
        process_started_at_ms=world.process_started_at_ms,
        tick_ms=tick_ms,
        waiter=waiter,
        jitter=lambda delay_ms: delay_ms,  # backoff без випадковості: пауза рівно номінальна
    )


async def _pass(executor: TimeStopExecutor) -> Any:
    report = await executor.run_pass()
    await executor.settle()
    return report


async def _orders(world: World, *, reduce_only: bool = True) -> list[Order]:
    async with world.sessions() as session:
        return list(
            (
                await session.scalars(
                    select(Order)
                    .where(Order.account_id == world.account, Order.reduce_only.is_(reduce_only))
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        )


async def _order(world: World, client_order_id: str) -> Order:
    async with world.sessions() as session:
        return (await session.execute(select(Order).where(Order.client_order_id == client_order_id))).scalar_one()


async def _position_row(world: World, position_id: uuid.UUID) -> Position:
    async with world.sessions() as session:
        return (await session.execute(select(Position).where(Position.id == position_id))).scalar_one()


def _close_order(world: World, position_id: uuid.UUID, *, exit_reason: str | None, side: str = "SELL") -> NewOrder:
    return NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=world.bot,
        origin="BOT",
        symbol=SYMBOL,
        side=side,
        order_type="MARKET",
        reduce_only=True,
        qty=D("0.010"),
        position_id=position_id,
        exit_reason=exit_reason,
    )


async def _time_stop_exit(
    world: World,
    position_id: uuid.UUID,
    *,
    state: str,
    previous_process: bool = False,
    age_ms: int = 0,
) -> OrderRef:
    """Власний time-stop-вихід позиції у стані `state` (`CREATED` / `SUBMITTING` / `SUBMISSION_UNKNOWN`), без задачі,
    що його веде (її обірвано або це попередній процес)."""
    async with world.sessions() as session:
        ref = await create_order(
            session, _close_order(world, position_id, exit_reason=TIME_STOP_EXIT_REASON), host_id=HOST
        )
        await session.commit()
    if state != "CREATED":
        ref = await begin_submission(world.sessions, ref)
    if state == "SUBMISSION_UNKNOWN":
        async with world.sessions() as session:
            ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
            await session.commit()
    created_at = world.process_started_at_ms - 1 if previous_process else world.clock.now_ms() - age_ms
    async with world.engine.begin() as conn:
        await conn.execute(update(Order).where(Order.id == ref.id).values(created_at_ms=created_at))
    return ref


async def _set_key_check(world: World, result: str) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(
            update(ExchangeAccount).where(ExchangeAccount.id == world.account).values(key_check_result=result)
        )


# --- закриття: LONG / SHORT, межа віку ---


async def test_position_past_its_time_stop_is_closed_by_a_reduce_only_market_order(world: World) -> None:
    """Вік ≥ `max_hold_bars` від свічки входу сигналу, позиція на біржі є, виходу в дорозі немає → `reduceOnly`
    market на розмір позиції, пріоритет `PROTECTION`, ознака `TIME_STOP` на ордері."""
    position_id = await _aged_position(world, age_bars=2)
    report = await _pass(_executor(world))
    assert report.due == (position_id,)
    assert report.started == (position_id,)
    closes = _closes(world)
    assert len(closes) == 1
    request, priority = closes[0]
    assert (request.side, request.order_type, request.qty) == (Side.SELL, OrderType.MARKET, D("0.010"))
    assert priority is RequestPriority.PROTECTION
    assert await _exchange_qty(world) == D("0")
    order = await _order(world, request.client_order_id)
    assert (order.origin, order.reduce_only, order.position_id, order.bot_id, order.exit_reason) == (
        "BOT",
        True,
        position_id,
        world.bot,
        TIME_STOP_EXIT_REASON,
    )


async def test_short_position_past_its_time_stop_is_closed_by_a_buy(world: World) -> None:
    position_id = await _aged_position(world, age_bars=2, side="SELL")
    report = await _pass(_executor(world))
    assert [(request.side, request.qty) for request, _ in _closes(world)] == [(Side.BUY, D("0.010"))]
    assert report.started == (position_id,)
    assert await _exchange_qty(world) == D("0")


async def test_position_younger_than_its_time_stop_is_left_alone(world: World) -> None:
    await _aged_position(world, age_bars=1)
    report = await _pass(_executor(world))
    assert _closes(world) == []
    assert report.due == ()
    assert await _exchange_qty(world) == D("0.010")


@pytest.mark.parametrize(("age_bars", "closed"), [(2, True), (1, False)], ids=["due", "not-due"])
async def test_time_stop_without_a_signal_counts_from_the_bar_of_opening(
    world: World, age_bars: int, closed: bool
) -> None:
    """Без сигналу — `opened_at_ms`, округлений вниз до таймфрейму бота: fill через 10 хв після відкриття свічки не
    зсуває межу на 10 хв (інакше time-stop запізнився б на бар, ТЗ §5.2.1)."""
    await _aged_position(world, age_bars=age_bars, signal=False, opened_offset_ms=10 * 60_000)
    report = await _pass(_executor(world))
    assert bool(_closes(world)) is closed
    assert bool(report.due) is closed


async def test_position_without_max_hold_bars_has_no_time_stop(world: World) -> None:
    position_id = await _bot_position(world)
    async with world.engine.begin() as conn:
        await conn.execute(update(Position).where(Position.id == position_id).values(opened_at_ms=0))
    await _set_bot(world, "RECONCILING")
    report = await _pass(_executor(world))
    assert _closes(world) == []
    assert report.due == ()


async def test_time_stop_closes_whatever_the_bot_status(world: World) -> None:
    """Виходи не чекають «зручного» статусу (b2 §5): бот `ERROR` — time-stop однаково закриває."""
    await _aged_position(world, age_bars=2)
    await _set_bot(world, "ERROR")
    await _pass(_executor(world))
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


async def test_time_stop_closes_a_position_of_a_bot_with_a_pending_model_of_another_market(world: World) -> None:
    """T5.19: відмова `model_market_differs` стосується лише нової моделі, а не виходів."""
    await _aged_position(world, age_bars=2)
    async with world.engine.begin() as conn:
        foreign = await make_model(conn, trade_symbol=OTHER_SYMBOL)
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(pending_model_version=foreign))
    await _pass(_executor(world))
    [(request, priority)] = _closes(world)
    assert (request.reduce_only, priority) == (True, RequestPriority.PROTECTION)
    assert await _exchange_qty(world) == D("0")


async def test_future_entry_candle_is_critical_once(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    """`check_time_stop` → `ValueError` (свічка входу в майбутньому): не «не закривати назавжди», а CRITICAL раз на
    позицію й повтор на наступному проході."""
    position_id = await _aged_position(world, age_bars=2, signal=False)
    async with world.engine.begin() as conn:
        await conn.execute(
            update(Position).where(Position.id == position_id).values(opened_at_ms=world.clock.now_ms() + 2 * HOUR_MS)
        )
    executor = _executor(world)
    await _pass(executor)
    await _pass(executor)
    assert len(_events(logs, "time_stop_check_failed", "critical")) == 1
    assert len(_events(logs, "time_stop_check_failed", "warning")) == 1
    assert _closes(world) == []


# --- повтор після REJECTED і невизначеність ---


async def test_rejected_time_stop_close_is_repeated_with_a_new_client_order_id(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """ТЗ §6.6: закриття за time-stop, що стало `REJECTED`, повторюється наступним проходом новим ордером (новий
    `clientOrderId`, та сама ознака `TIME_STOP`): старий термінальний не тримає частковий UNIQUE."""
    await _aged_position(world, age_bars=2)
    world.fake.fail_next("place_order", Fault.rejected(code="110017", reason="injected"))
    executor = _executor(world)
    await _pass(executor)
    first = _closes(world)
    assert len(first) == 1
    assert await _exchange_qty(world) == D("0.010")
    assert len(_events(logs, "time_stop_rejected", "critical")) == 1
    # T5.12: повтор — не на наступному ж проході, а після паузи backoff (перша — `REJECT_BACKOFF_MIN_MS`).
    world.clock.advance(REJECT_BACKOFF_MIN_MS)
    await _pass(executor)
    second = _closes(world)
    assert len(second) == 2
    assert second[1][0].client_order_id != first[0][0].client_order_id
    assert await _exchange_qty(world) == D("0")
    # Fills у цьому світі ніхто не застосовує (потоку немає): прийнятий ордер лишається `OPEN`.
    rejected, accepted = [await _order(world, request.client_order_id) for request, _ in second]
    assert (rejected.state, rejected.exit_reason) == ("REJECTED", TIME_STOP_EXIT_REASON)
    assert (accepted.state, accepted.exit_reason) == ("OPEN", TIME_STOP_EXIT_REASON)


async def test_unknown_close_not_found_is_retried_with_the_time_stop_mark(world: World) -> None:
    """Відправка без відповіді → `SUBMISSION_UNKNOWN` → «не знайдено» → `REJECTED`; повтор усередині `submit_order`
    (`_exit_retry`) переносить ознаку `TIME_STOP` — інакше повтор випав би з UNIQUE (b2 §6)."""
    await _aged_position(world, age_bars=2)
    world.fake.fail_next("place_order", Fault.timeout())
    await _pass(_executor(world))
    assert await _exchange_qty(world) == D("0")
    orders = await _orders(world)
    assert [(order.state, order.exit_reason) for order in orders] == [
        ("REJECTED", TIME_STOP_EXIT_REASON),
        ("OPEN", TIME_STOP_EXIT_REASON),
    ]
    assert orders[0].client_order_id != orders[1].client_order_id


async def test_restart_with_time_stop_exit_submitting_and_key_check_closes_the_position(world: World) -> None:
    """b2 §6: рестарт із time-stop-виходом у `SUBMITTING` плюс `KEY_CHECK` (звірки на кроці 0 біржу не опитують) —
    виконавець сам розв'язує свій вихід (`process_restarted=True`), повтор із тією самою ознакою закриває позицію."""
    position_id = await _aged_position(world, age_bars=3)
    stale = await _time_stop_exit(world, position_id, state="SUBMITTING", previous_process=True)
    await _set_key_check(world, "CHECK_FAILED")
    periodic = world.reconcile()
    blocked = await periodic.run_pass()
    assert not blocked.admitted
    await _pass(_executor(world))
    assert await _exchange_qty(world) == D("0")
    orders = await _orders(world)
    assert orders[0].id == stale.id
    assert (orders[0].state, orders[0].reject_code) == ("REJECTED", "NOT_FOUND")
    assert [(order.state, order.exit_reason) for order in orders[1:]] == [("OPEN", TIME_STOP_EXIT_REASON)]


async def test_unknown_exit_of_this_process_waits_for_the_escalation_window(world: World) -> None:
    """Невизначений time-stop-вихід живого процесу без задачі-власника: до `unknown_escalation_s` його розв'язують
    `submit_order` / крок 4 звірки, виконавець не дублює; після — розв'язує сам і повторює вихід."""
    position_id = await _aged_position(world, age_bars=3)
    unknown = await _time_stop_exit(world, position_id, state="SUBMISSION_UNKNOWN")
    executor = _executor(world)
    await _pass(executor)
    assert _closes(world) == []
    assert world.fake.calls_to("fetch_order_by_client_id") == []
    world.clock.advance(world.settings.unknown_escalation_s * 1_000)
    await _pass(executor)
    assert await _exchange_qty(world) == D("0")
    assert (await _order(world, str(unknown.client_order_id))).state == "REJECTED"


async def test_submitting_exit_of_this_process_is_left_in_flight_within_the_escalation_window(world: World) -> None:
    """`SUBMITTING` живого процесу, молодший за `unknown_escalation_s` від переходу в `SUBMITTING`: відправка може
    бути ще в польоті — не розв'язувати й нового не слати. Відлік — від події `→ SUBMITTING`, а не від створення:
    давно створений ордер, що щойно пішов у write-ahead, ще в дорозі (T5.12, рішення 0052)."""
    position_id = await _aged_position(world, age_bars=3)
    window_ms = world.settings.unknown_escalation_s * 1_000
    created = await _time_stop_exit(world, position_id, state="CREATED")  # створено вже в цьому процесі
    world.clock.advance(2 * window_ms)
    ref = await begin_submission(world.sessions, created)
    world.clock.advance(window_ms - 1)
    await _pass(_executor(world))
    assert _closes(world) == []
    assert world.fake.calls_to("fetch_order_by_client_id") == []
    assert (await _order(world, str(ref.client_order_id))).state == "SUBMITTING"


async def test_submitting_exit_of_this_process_without_its_task_is_resolved_after_the_escalation_window(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """T5.12 п. 3 (рев'ю T5.3; рішення власника 2026-12-05, рішення 0052): власний time-stop-вихід живого процесу
    лишився `SUBMITTING` без задачі-власника (напр. `submission_record_failed` після `place_order`). Через
    `unknown_escalation_s` від переходу в `SUBMITTING` виконавець розв'язує його як після рестарту
    (`process_restarted=True`): «не знайдено» → `REJECTED`, повтор із тією самою ознакою закриває позицію."""
    position_id = await _aged_position(world, age_bars=3)
    ref = await _time_stop_exit(world, position_id, state="SUBMITTING")
    world.clock.advance(world.settings.unknown_escalation_s * 1_000)
    await _pass(_executor(world))
    assert await _exchange_qty(world) == D("0")
    orders = await _orders(world)
    assert orders[0].id == ref.id
    assert (orders[0].state, orders[0].reject_code) == ("REJECTED", "NOT_FOUND")
    assert [(order.state, order.exit_reason) for order in orders[1:]] == [("OPEN", TIME_STOP_EXIT_REASON)]
    resolving = _events(logs, "time_stop_resolving_exit", "warning")
    assert [(e["state"], e["previous_process"], e["stale_submitting"]) for e in resolving] == [
        ("SUBMITTING", False, True)
    ]


async def test_submitting_exit_accepted_by_the_exchange_but_not_recorded_is_found_without_a_second_exit(
    world: World,
) -> None:
    """Сценарій п. 3 рев'ю T5.3: `place_order` пройшов (позицію закрито на біржі), а запис результату впав
    (`submission_record_failed`) — ордер у БД лишився `SUBMITTING`. Після вікна виконавець знаходить його на біржі за
    `clientOrderId` (`FOUND` → `FILLED`) і другого виходу не шле."""
    position_id = await _aged_position(world, age_bars=3)
    ref = await _time_stop_exit(world, position_id, state="SUBMITTING")
    row = await _order(world, str(ref.client_order_id))
    await world.fake.place_order(order_request(row), priority=RequestPriority.PROTECTION)  # дійшов, не записаний
    assert await _exchange_qty(world) == D("0")
    world.clock.advance(world.settings.unknown_escalation_s * 1_000)
    await _pass(_executor(world))
    assert len(_closes(world)) == 1
    orders = await _orders(world)
    assert [(order.id, order.state) for order in orders] == [(ref.id, "FILLED")]


async def test_retry_of_a_resolved_exit_is_not_sent_when_the_position_is_closed(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Невизначений вихід позиції, вже закритої в БД: розв'язання дає «повтор», бо на біржі є позиція тієї самої
    сторони (нова), — виконавець повтор не пише й не шле (спільний `create_exit_retry`): закриття старої не має
    зачепити нову."""
    position_id = await _aged_position(world, age_bars=3)
    await _time_stop_exit(world, position_id, state="SUBMITTING", previous_process=True)
    async with world.engine.begin() as conn:
        await conn.execute(
            update(Position)
            .where(Position.id == position_id)
            .values(status="CLOSED", closed_at_ms=world.clock.now_ms(), realized_pnl=D("0"))
        )
    await _pass(_executor(world))
    assert _closes(world) == []
    assert await _exchange_qty(world) == D("0.010")
    skipped = _events(logs, "exit_retry_skipped_position_closed", "warning")
    assert [(e["position_id"], e["position_status"]) for e in skipped] == [(str(position_id), "CLOSED")]
    assert len(await _orders(world)) == 1


async def test_wake_while_the_position_task_runs_gives_one_more_pass_after_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю T5.12: пробудження (напр. повтор, відданий звіркою) прийшло, поки задача позиції ще йде, — прохід її
    пропускає, а щойно вона завершиться, виконавець проходить ще раз, не чекаючи тіку (до 15 с)."""
    position_id = await _aged_position(world, age_bars=3)
    release = asyncio.Event()
    entered = asyncio.Event()
    real_place = world.fake.place_order

    async def queued_place(request: Any, *, priority: RequestPriority) -> Any:
        entered.set()
        await release.wait()
        return await real_place(request, priority=priority)

    monkeypatch.setattr(world.fake, "place_order", queued_place)
    executor = _executor(world)
    assert (await executor.run_pass()).started == (position_id,)
    await asyncio.wait_for(entered.wait(), 5)
    assert (await executor.run_pass()).started == ()
    assert not executor.wake_pending
    release.set()
    await executor.settle()
    assert executor.wake_pending


async def test_pass_without_a_skipped_task_does_not_request_another(world: World) -> None:
    """Без пропущеної задачі завершення задачі позиції нового проходу не просить (без циклу проходів)."""
    await _aged_position(world, age_bars=3)
    executor = _executor(world)
    await _pass(executor)
    assert not executor.wake_pending


async def test_submitting_exit_sent_by_the_executor_itself_is_never_resolved_under_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Відправка задачі самого виконавця стоїть у черзі (напр. IP-бан) довше `unknown_escalation_s`: задача позиції
    ще живе, тож прохід задачу не запускає і ордер з-під неї не розв'язує (рішення 0052)."""
    position_id = await _aged_position(world, age_bars=3)
    release = asyncio.Event()
    entered = asyncio.Event()
    real_place = world.fake.place_order

    async def queued_place(request: Any, *, priority: RequestPriority) -> Any:
        entered.set()
        await release.wait()
        return await real_place(request, priority=priority)

    monkeypatch.setattr(world.fake, "place_order", queued_place)
    executor = _executor(world)
    first = await executor.run_pass()
    assert first.started == (position_id,)
    await asyncio.wait_for(entered.wait(), 5)
    world.clock.advance(3 * world.settings.unknown_escalation_s * 1_000)
    second = await executor.run_pass()
    assert second.started == ()
    assert world.fake.calls_to("fetch_order_by_client_id") == []
    (own,) = await _orders(world)
    assert own.state == "SUBMITTING"
    release.set()
    await executor.settle()
    assert (await _order(world, str(own.client_order_id))).state == "OPEN"
    assert await _exchange_qty(world) == D("0")


# --- T5.12 (варіант A власника): повтор time-stop-виходу шле лише виконавець; крок 4 звірок — лише будить ---


class _Waker:
    """Виконавець, якого будить звірка (лише записує причини)."""

    def __init__(self) -> None:
        self.reasons: list[str] = []

    def wake(self, reason: str, *, exchange_ms: int | None = None) -> None:
        self.reasons.append(reason)


def _startup(world: World, *, time_stop: _Waker | None) -> StartupReconcile:
    return StartupReconcile(
        world.sessions,
        world.fake,
        account_id=world.account,
        settings=world.settings,
        account_check=world.check,
        clock=world.guard,
        stream=world.stream,
        process_started_at_ms=world.process_started_at_ms,
        protection=world.protection,
        sleeper=world.sleep,
        time_stop=time_stop,
    )


async def test_step_4_of_the_periodic_reconcile_leaves_the_time_stop_retry_to_the_executor(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Рішення власника 2026-12-05 (варіант A, рев'ю T5.12; рішення 0052): крок 4 періодичної звірки розв'язує власний
    time-stop-вихід («не знайдено» → `REJECTED`), але `Resolution.retry` не пише й не шле — лише будить виконавця.
    Time-stop-ордери відправляє тільки виконавець: його реєстр задач — повний, і завислий `SUBMITTING` він ніколи не
    розв'яже з-під чужої живої відправки. Наступний прохід виконавця закриває позицію."""
    position_id = await _aged_position(world, age_bars=3)
    own = await _time_stop_exit(world, position_id, state="SUBMISSION_UNKNOWN")
    waker = _Waker()
    reconcile = world.reconcile(time_stop=waker)
    await reconcile.run_pass()
    await reconcile.settle()
    assert _closes(world) == []
    assert [(order.id, order.state) for order in await _orders(world)] == [(own.id, "REJECTED")]
    left = _events(logs, "periodic_time_stop_retry_left_to_executor", "info")
    assert [(e["position_id"], e["executor_woken"]) for e in left] == [(str(position_id), True)]
    assert "reconcile_retry" in waker.reasons
    assert [e for e in logs if e["event"] in ("periodic_exit_retried", "exit_retry_superseded")] == []
    await _pass(_executor(world))
    assert [(request.side, request.qty) for request, _ in _closes(world)] == [(Side.SELL, D("0.010"))]
    assert await _exchange_qty(world) == D("0")
    assert [(order.state, order.exit_reason) for order in (await _orders(world))[1:]] == [
        ("OPEN", TIME_STOP_EXIT_REASON)
    ]


async def test_step_4_of_the_startup_reconcile_leaves_the_time_stop_retry_to_the_executor(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Те саме для стартової звірки: `SUBMITTING` попереднього процесу розв'язано, повтор — лише через виконавця.
    Без виконавця (`time_stop=None`) повтор однаково не шлеться: виконавець підхопить позицію на своєму тіку (15 с)."""
    position_id = await _aged_position(world, age_bars=3)
    own = await _time_stop_exit(world, position_id, state="SUBMITTING", previous_process=True)
    waker = _Waker()
    report = await _startup(world, time_stop=waker).run()
    assert [resolution.retry is not None for resolution in report.resolutions] == [True]
    assert _closes(world) == []
    assert [(order.id, order.state) for order in await _orders(world)] == [(own.id, "REJECTED")]
    left = _events(logs, "startup_time_stop_retry_left_to_executor", "info")
    assert [(e["position_id"], e["executor_woken"]) for e in left] == [(str(position_id), True)]
    assert waker.reasons == ["reconcile_retry"]
    await _pass(_executor(world))
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


async def test_startup_without_the_executor_still_does_not_send_the_time_stop_retry(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    position_id = await _aged_position(world, age_bars=3)
    await _time_stop_exit(world, position_id, state="SUBMITTING", previous_process=True)
    await _startup(world, time_stop=None).run()
    assert _closes(world) == []
    left = _events(logs, "startup_time_stop_retry_left_to_executor", "warning")
    assert [e["executor_woken"] for e in left] == [False]


async def test_step_4_still_retries_an_exit_without_the_time_stop_mark(world: World) -> None:
    """Повтори інших виходів (PPM, Emergency Stop, без ознаки) крок 4 звірки шле, як і раніше (ТЗ §7.2 крок 5)."""
    position_id = await _aged_position(world, age_bars=1)  # не на time-stop: виконавець позицію не закриває
    async with world.sessions() as session:
        plain = await create_order(session, _close_order(world, position_id, exit_reason=None), host_id=HOST)
        await session.commit()
    plain = await begin_submission(world.sessions, plain)
    async with world.sessions() as session:
        plain = await transition_order(session, plain, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
        await session.commit()
    waker = _Waker()
    reconcile = world.reconcile(time_stop=waker)
    await reconcile.run_pass()
    await reconcile.settle()
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")
    orders = await _orders(world)
    assert [(order.state, order.exit_reason) for order in orders] == [("REJECTED", None), ("OPEN", None)]


async def test_step_4_retry_of_a_position_closed_in_the_db_is_not_sent(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """T5.12 п. 4: позицію невизначеного виходу (без ознаки time-stop: PPM, Emergency Stop) у БД уже закрито, а на
    біржі за символом — позиція тієї самої сторони (нова). Крок 4 звірки розв'язує вихід, але повтор не пише й не шле:
    закриття старої не має зачепити нову (`create_exit_retry`)."""
    position_id = await _aged_position(world, age_bars=1)
    async with world.sessions() as session:
        plain = await create_order(session, _close_order(world, position_id, exit_reason=None), host_id=HOST)
        await session.commit()
    plain = await begin_submission(world.sessions, plain)
    async with world.sessions() as session:
        plain = await transition_order(session, plain, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
        await session.commit()
    async with world.engine.begin() as conn:
        await conn.execute(
            update(Position)
            .where(Position.id == position_id)
            .values(status="CLOSED", closed_at_ms=world.clock.now_ms(), realized_pnl=D("0"))
        )
    reconcile = world.reconcile()
    await reconcile.run_pass()
    await reconcile.settle()
    assert _closes(world) == []
    assert await _exchange_qty(world) == D("0.010")
    skipped = _events(logs, "exit_retry_skipped_position_closed", "warning")
    assert [(e["position_id"], e["position_status"]) for e in skipped] == [(str(position_id), "CLOSED")]
    assert [(order.id, order.state) for order in await _orders(world)] == [(plain.id, "REJECTED")]


async def test_own_unknown_exit_resolved_at_once_by_the_executor_and_step_4_gives_one_close(world: World) -> None:
    """Рев'ю T5.3: власний `SUBMISSION_UNKNOWN` time-stop-вихід (старший за `unknown_escalation_s`) одночасно
    розв'язують виконавець і крок 4 періодичної звірки. Перехід у `REJECTED` виграє один (OCC графа), другий —
    `ALREADY_RESOLVED`; звірка повтору не шле в жодному разі (варіант A). Рівно одне закриття: його шле виконавець —
    у тому самому проході, якщо він виграв, інакше на наступному."""
    position_id = await _aged_position(world, age_bars=3)
    own = await _time_stop_exit(world, position_id, state="SUBMISSION_UNKNOWN")
    world.clock.advance(world.settings.unknown_escalation_s * 1_000)
    world.hold = asyncio.Event()  # обидва розв'язання стають на першу паузу й далі йдуть пліч-о-пліч
    reconcile = world.reconcile(time_stop=_Waker())
    executor = _executor(world)
    report = await reconcile.run_pass()
    assert report.resolving == (own.id,)
    assert (await executor.run_pass()).started == (position_id,)
    await _until(lambda: len(world.sleeps) >= 2, "обидва розв'язання на паузі")
    world.hold.set()
    await asyncio.gather(reconcile.settle(), executor.settle())
    await _pass(executor)  # якщо `REJECTED` записала звірка — закриття на цьому проході
    assert await _exchange_qty(world) == D("0")
    assert len(_closes(world)) == 1
    orders = await _orders(world)
    assert orders[0].id == own.id
    assert (orders[0].state, orders[0].reject_code) == ("REJECTED", "NOT_FOUND")
    assert [(order.state, order.exit_reason) for order in orders[1:]] == [("OPEN", TIME_STOP_EXIT_REASON)]
    assert (await _bot(world))[0] != "ERROR"


# --- одна відправка: реєстрація задачі, UNIQUE, вихід у дорозі ---


async def test_two_wakes_at_the_same_instant_give_one_exit(world: World) -> None:
    """Свічка бота й крок 7а будять виконавця в одну мить: задача на позицію реєструється синхронно — один вихід."""
    await _aged_position(world, age_bars=2)
    executor = _executor(world)
    reports = await asyncio.gather(executor.run_pass(), executor.run_pass())
    await executor.settle()
    assert sum(len(report.started) for report in reports) >= 1
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


async def test_candle_and_periodic_wake_give_one_exit(world: World) -> None:
    """Пробудження від свічки (`wake`) і від кроку 7а (`PeriodicReconcile(time_stop=)`) в одну мить: один вихід."""
    await _aged_position(world, age_bars=2)
    executor = _executor(world, tick_ms=3_600_000)
    executor.wake("candle")
    report = await world.reconcile(time_stop=executor).run_pass()
    assert report.time_stops != ()
    task = asyncio.ensure_future(executor.run())
    try:
        await _until(lambda: len(_closes(world)) == 1, "один вихід")
        await _until(lambda: not executor.closing, "задача позиції завершилась")
        for _ in range(20):
            await asyncio.sleep(0)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


async def test_second_time_stop_insert_is_an_integrity_error_and_nothing_is_sent(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Інший живий time-stop-вихід тієї самої позиції з'явився між перевіркою і вставкою (другий процес на тій самій
    БД, гонка поза пам'яттю процесу): частковий UNIQUE дає `IntegrityError`, ордер не шлеться."""
    position_id = await _aged_position(world, age_bars=2)
    inserted: list[OrderRef] = []

    async def concurrent_exit() -> None:
        if not inserted:
            async with world.sessions() as session:
                ref = await create_order(
                    session, _close_order(world, position_id, exit_reason=TIME_STOP_EXIT_REASON), host_id=HOST
                )
                await session.commit()
            inserted.append(ref)

    world.fake.on_reread.append(concurrent_exit)
    await _pass(_executor(world))
    assert _closes(world) == []
    assert _events(logs, "time_stop_exit_exists")
    orders = await _orders(world)
    assert [(order.id, order.state) for order in orders] == [(inserted[0].id, "CREATED")]


async def test_time_stop_in_flight_does_not_block_the_ppm_or_emergency_close(world: World) -> None:
    """Частковий UNIQUE — лише на time-stop-виходи: закриття PPM / Emergency Stop тієї самої позиції (вихід без
    ознаки) вставляється й відправляється, поки time-stop висить невизначеним (інваріант 6)."""
    position_id = await _aged_position(world, age_bars=3)
    await _time_stop_exit(world, position_id, state="SUBMISSION_UNKNOWN")
    async with world.sessions() as session:
        ref = await create_order(session, _close_order(world, position_id, exit_reason=None), host_id=HOST)
        await session.commit()
    result = await submit_order(
        world.sessions,
        world.fake,
        ref,
        priority=RequestPriority.PROTECTION,
        policy=SubmissionPolicy.from_settings(world.settings),
        sleeper=world.sleep,
        host_id=HOST,
        reconcile=world.stream.trigger,
    )
    assert result.order.state == "OPEN" or result.order.state == "FILLED"
    assert await _exchange_qty(world) == D("0")


async def test_time_stop_waits_for_an_exit_already_in_flight(world: World) -> None:
    """Вихід на символі в дорозі (тут — `SUBMITTING` без ознаки: PPM / Emergency Stop) — нового не шлемо."""
    await _aged_position(world, age_bars=3)
    exit_ref = await _submitting(world, reduce_only=True, side="SELL")
    before = len(world.fake.calls_to("place_order"))
    report = await _pass(_executor(world))
    assert _closes(world, before) == []
    assert report.due != ()
    async with world.sessions() as session:
        state = await session.scalar(select(Order.state).where(Order.id == exit_ref.id))
    assert state == "SUBMITTING"


@pytest.mark.parametrize(
    ("age_ms", "closed"), [(CREATED_ENTRY_MAX_AGE_MS + 1, True), (1_000, False)], ids=["stale", "fresh"]
)
async def test_foreign_created_exit_waits_only_while_it_is_fresh(
    world: World, logs: list[MutableMapping[str, Any]], age_ms: int, closed: bool
) -> None:
    """`CREATED`-вихід без ознаки (PPM / Emergency Stop), старший за межу, не відправлений і нічий: time-stop його не
    чекає (інакше вимкнувся б назавжди), CRITICAL раз на ордер; чужий ордер виконавець не знімає."""
    await _aged_position(world, age_bars=2)
    foreign = await _created(world, reduce_only=True, age_ms=age_ms)
    executor = _executor(world)
    await _pass(executor)
    await _pass(executor)
    assert len(_closes(world)) == (1 if closed else 0)
    assert len(_events(logs, "time_stop_created_exit_stale", "critical")) == (1 if closed else 0)
    async with world.sessions() as session:
        assert await session.scalar(select(Order.state).where(Order.id == foreign.id)) == "CREATED"


@pytest.mark.parametrize(
    ("age_ms", "closed"), [(CREATED_EXIT_MAX_AGE_MS + 1, True), (1_000, False)], ids=["stale", "fresh"]
)
async def test_own_stale_created_exit_is_abandoned_before_a_new_one(
    world: World, logs: list[MutableMapping[str, Any]], age_ms: int, closed: bool
) -> None:
    """Власний `CREATED` time-stop-вихід без задачі (обірвано до write-ahead), старший за межу: `abandon_created`
    (`NOT_SENT`) і CRITICAL, далі — новий вихід (символ навічно не блокується UNIQUE). Свіжий — чекаємо."""
    position_id = await _aged_position(world, age_bars=2)
    own = await _time_stop_exit(world, position_id, state="CREATED", age_ms=age_ms)
    await _pass(_executor(world))
    assert len(_closes(world)) == (1 if closed else 0)
    row = await _order(world, str(own.client_order_id))
    if closed:
        assert (row.state, row.reject_code) == ("REJECTED", NOT_SENT_CODE)
        assert len(_events(logs, "time_stop_created_exit_abandoned", "critical")) == 1
        assert await _exchange_qty(world) == D("0")
    else:
        assert row.state == "CREATED"


async def test_stale_created_exit_already_moved_on_is_not_reported_as_abandoned(
    world: World, logs: list[MutableMapping[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю T5.3: власний `CREATED` устиг у `SUBMITTING` між читанням і `abandon_created` (`ALREADY_RESOLVED`) —
    нічого не знято: без CRITICAL `time_stop_created_exit_abandoned` і без нового виходу (старий у дорозі)."""
    position_id = await _aged_position(world, age_bars=2)
    own = await _time_stop_exit(world, position_id, state="CREATED", age_ms=CREATED_EXIT_MAX_AGE_MS + 1_000)

    # Гонка без підміни логіки: справжній `abandon_created`, але перед ним «інший обробник» (власник задачі, що ще
    # живий) встигає write-ahead `CREATED → SUBMITTING`; перший `SELECT` виконавця вже бачив `CREATED`.
    real_abandon = abandon_created

    async def abandon_after_move(*args: Any, **kwargs: Any) -> Any:
        await begin_submission(world.sessions, own)
        return await real_abandon(*args, **kwargs)

    monkeypatch.setattr(time_stop_module, "abandon_created", abandon_after_move)
    await _pass(_executor(world))
    assert _events(logs, "time_stop_created_exit_abandoned", "critical") == []
    assert _closes(world) == []
    assert (await _order(world, str(own.client_order_id))).state == "SUBMITTING"


# --- не слати: Emergency Stop, розмір, позиція закрита ---


async def test_time_stop_is_left_to_an_active_emergency_stop(world: World) -> None:
    """Активний Emergency Stop закриває позиції сам (протокол T4.6): ні нового виходу, ні розв'язання своїх."""
    position_id = await _aged_position(world, age_bars=5)
    await _time_stop_exit(world, position_id, state="SUBMITTING", previous_process=True)
    await request_emergency_stop(world.sessions, account_id=world.account, trigger="UI", reason="test")
    report = await _pass(_executor(world))
    assert report.emergency_run_id is not None
    assert report.started == ()
    assert _closes(world) == []
    assert world.fake.calls_to("fetch_order_by_client_id") == []
    assert await _exchange_qty(world) == D("0.010")


async def test_time_stop_skips_a_size_mismatch(world: World, logs: list[MutableMapping[str, Any]]) -> None:
    """Розмір біржі ≠ розміру з fills (дірка звірки, `POSITION_SIZE_MISMATCH`): чужу частину не закриваємо."""
    await _aged_position(world, age_bars=2)
    world.fake.position_overrides[SYMBOL] = {"qty": D("0.015")}
    await _pass(_executor(world))
    assert _closes(world) == []
    assert _events(logs, "time_stop_size_mismatch", "warning")
    assert await _exchange_qty(world) == D("0.015")


async def test_time_stop_does_not_close_a_position_closed_after_the_snapshot(world: World) -> None:
    """Позицію закрили (і відкрили нову) між знімком проходу й відправкою: стару перечитуємо після читання біржі."""
    position_id = await _aged_position(world, age_bars=2)

    async def close_in_db() -> None:
        async with world.engine.begin() as conn:
            await conn.execute(
                update(Position)
                .where(Position.id == position_id)
                .values(status="CLOSED", closed_at_ms=world.clock.now_ms(), realized_pnl=D("0"))
            )

    world.fake.on_reread.append(close_in_db)
    await _pass(_executor(world))
    assert _closes(world) == []
    assert await _exchange_qty(world) == D("0.010")


async def test_exchange_position_is_read_with_protection_priority(world: World) -> None:
    """Читання біржі виконавця — `PROTECTION`: пауза 429 / `10006` акаунта time-stop не тримає (рішення 0042)."""
    await _aged_position(world, age_bars=2)
    await _pass(_executor(world))
    reads = world.fake.calls_to("fetch_positions")
    assert reads
    assert {call.priority for call in reads} == {RequestPriority.PROTECTION}


# --- незалежність від звірки ---


@pytest.mark.parametrize("failure", ["step5", "key_check"], ids=["pass-failed-at-step-5", "admission-blocked"])
async def test_time_stop_closes_although_the_reconcile_pass_fails(world: World, failure: str) -> None:
    """Прохід звірки впав на кроці 5 (fills, 5xx) або зупинився на кроці 0 (непорожній допуск): time-stop однаково
    закриває — виконавцю досить адаптера, що підписує запити (рішення 0043)."""
    await _aged_position(world, age_bars=2)
    executor = _executor(world)
    if failure == "step5":
        world.fake.fail_next("fetch_executions", Fault.unavailable(), times=10)
    else:
        await _set_key_check(world, "CHECK_FAILED")
    report = await world.reconcile(time_stop=executor).run_pass()
    assert not report.ok
    await _pass(executor)
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


# --- збої виконавця ---


async def test_expected_failure_is_a_warning_and_the_next_pass_closes(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    await _aged_position(world, age_bars=2)

    async def unavailable() -> None:
        raise ExchangeUnavailable("injected")

    world.fake.on_reread.append(unavailable)
    executor = _executor(world)
    await _pass(executor)
    assert _events(logs, "time_stop_failed", "warning")
    assert _closes(world) == []
    world.fake.on_reread.clear()
    await _pass(executor)
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


async def test_unexpected_failure_kills_the_executor_for_the_supervisor(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Непередбачений збій — CRITICAL і виняток з `run()`: нагляд акаунта блокує входи й перезапускає виконавця
    (b2 §4 «Ізоляція»), а не переводить ботів у `ERROR`."""
    await _aged_position(world, age_bars=2)

    async def defect() -> None:
        raise RuntimeError("injected defect")

    world.fake.on_reread.append(defect)
    executor = _executor(world, tick_ms=3_600_000)
    with pytest.raises(RuntimeError, match="injected defect"):
        await asyncio.wait_for(executor.run(), 10)
    assert _events(logs, "time_stop_crashed", "critical")
    async with world.sessions() as session:
        status = await session.scalar(select(Bot.status).where(Bot.id == world.bot))
    assert status != "ERROR"
    assert not executor.closing


async def test_crash_of_one_position_does_not_cancel_the_close_of_another(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Рев'ю T5.3: непередбачений збій задачі однієї позиції (ETH) не скасовує закриття іншої (BTC), що вже йде —
    `run()` дочікується сусідніх задач і лише потім віддає виняток нагляду. Інакше позиція, що стабільно падає,
    скасовувала б time-stop усіх позицій акаунта на кожному перезапуску (серія `SUBMISSION_UNKNOWN`)."""
    btc = await _aged_position(world, age_bars=2)
    entry_ms = world.clock.now_ms() - world.clock.now_ms() % HOUR_MS - 2 * HOUR_MS
    async with world.engine.begin() as conn:
        eth_bot = await make_bot(conn, world.account, symbol=OTHER_SYMBOL)
        eth: uuid.UUID = (
            await conn.execute(
                insert(Position)
                .values(
                    position_values(eth_bot, world.account, symbol=OTHER_SYMBOL, max_hold_bars=2, opened_at_ms=entry_ms)
                )
                .returning(Position.id)
            )
        ).scalar_one()

    async def defect_for_eth() -> None:
        task = asyncio.current_task()
        if task is not None and task.get_name() == f"time-stop-{eth}":
            raise RuntimeError("injected defect")

    world.fake.on_reread.append(defect_for_eth)
    world.hold = asyncio.Event()  # розв'язання виходу BTC «в польоті»
    world.fake.fail_next("place_order", Fault.timeout())
    executor = _executor(world, tick_ms=3_600_000)
    task = asyncio.ensure_future(executor.run())
    try:
        await _until(lambda: bool(_events(logs, "time_stop_crashed", "critical")), "збій задачі ETH")
        await _until(lambda: executor.closing == frozenset({btc}), "задача BTC висить у розв'язанні")
        assert not task.done()  # виконавець не помер, доки BTC не закінчив
        world.hold.set()
        with pytest.raises(RuntimeError, match="injected defect"):
            await asyncio.wait_for(task, 10)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    # BTC закрито до кінця (не скасовано посеред розв'язання): «не знайдено» → новий вихід з ознакою time-stop.
    assert await _exchange_qty(world) == D("0")
    states = {order.state for order in await _orders(world) if order.position_id == btc}
    assert "SUBMISSION_UNKNOWN" not in states


# --- run(): інтервал, пробудження, зупинка ---


async def test_run_passes_on_wake_and_on_its_own_interval(world: World) -> None:
    waits: list[int] = []
    gate = asyncio.Event()

    async def waiter(event: asyncio.Event, timeout_ms: int) -> None:
        waits.append(timeout_ms)
        await gate.wait()
        gate.clear()

    executor = _executor(world, waiter=waiter, tick_ms=7_000)
    task = asyncio.ensure_future(executor.run())
    try:
        await _until(lambda: len(waits) == 1, "перший прохід і очікування")
        assert waits == [7_000]
        await _aged_position(world, age_bars=2)
        gate.set()  # інтервал вийшов
        await _until(lambda: len(_closes(world)) == 1, "закриття на проході за інтервалом")
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_wake_sets_the_event_and_stop_cancels_the_position_tasks(world: World) -> None:
    await _aged_position(world, age_bars=2)
    world.hold = asyncio.Event()  # сон розв'язання «в польоті»: задача позиції висить
    world.fake.fail_next("place_order", Fault.timeout())
    executor = _executor(world, tick_ms=3_600_000)
    task = asyncio.ensure_future(executor.run())
    try:
        await _until(lambda: bool(executor.closing), "задача позиції стартувала")
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert not executor.closing


@pytest.mark.parametrize("unused", [None])
async def test_created_exit_age_limit_matches_the_reconcile_one(unused: None) -> None:
    """Межа «застарілого `CREATED`» виконавця — та сама, що у звірки (`CREATED_ENTRY_MAX_AGE_MS`): одне число."""
    assert CREATED_EXIT_MAX_AGE_MS == CREATED_ENTRY_MAX_AGE_MS


# --- T5.12: backoff після прямої відмови біржі (рев'ю T5.3) ---


def _rejected(world: World, times: int) -> None:
    world.fake.fail_next("place_order", Fault.rejected(code="110017", reason="injected"), times=times)


async def test_stable_rejection_is_backed_off_with_one_critical_per_series(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Стабільна відмова біржі: виконавець прокидається кожні 15 с (свічка, крок 7а, власний інтервал), але шле не
    частіше за backoff позиції — 15 с, ×2, до `REJECT_BACKOFF_MAX_MS`; CRITICAL — один на серію, далі warning.
    Запити йдуть із `PROTECTION`, що не чекає паузи 429 акаунта, тож без backoff — новий ордер на кожному проході."""
    position_id = await _aged_position(world, age_bars=2)
    _rejected(world, times=100)
    executor = _executor(world)
    for _ in range(41):  # 10 хв проходів кожні 15 с
        await _pass(executor)
        world.clock.advance(TIME_STOP_TICK_MS)
    # Відправки на 0, 15, 45, 105, 225, 465 с (паузи 15, 30, 60, 120, 240, далі 300 — межа).
    assert len(_closes(world)) == 6
    assert len(_events(logs, "time_stop_rejected", "critical")) == 1
    again = _events(logs, "time_stop_rejected_again", "warning")
    assert [event["retry_in_ms"] for event in again] == [30_000, 60_000, 120_000, 240_000, REJECT_BACKOFF_MAX_MS]
    assert [event["attempt"] for event in again] == [2, 3, 4, 5, 6]
    assert _events(logs, "time_stop_rejected", "critical")[0]["retry_in_ms"] == REJECT_BACKOFF_MIN_MS
    assert executor.backing_off == frozenset({position_id})
    assert await _exchange_qty(world) == D("0.010")  # позиція під біржовим SL


async def test_backoff_is_not_bypassed_by_a_candle_or_the_periodic_wake(world: World) -> None:
    """Пауза — на позицію: пробудження від свічки бота чи кроку 7а її не обходить (інакше кожна свічка — запит)."""
    position_id = await _aged_position(world, age_bars=2)
    _rejected(world, times=10)
    executor = _executor(world)
    await _pass(executor)
    assert len(_closes(world)) == 1
    world.clock.advance(REJECT_BACKOFF_MIN_MS - 1)
    executor.wake("candle", exchange_ms=world.clock.now_ms())
    report = await _pass(executor)
    executor.wake("periodic")
    report_periodic = await _pass(executor)
    assert len(_closes(world)) == 1
    assert (report.backoff, report.started) == ((position_id,), ())
    assert (report_periodic.backoff, report_periodic.started) == ((position_id,), ())
    world.clock.advance(1)
    report = await _pass(executor)
    assert report.started == (position_id,)
    assert len(_closes(world)) == 2


async def test_backoff_jitter_is_applied_to_the_nominal_pause(world: World) -> None:
    """Jitter — на номінальну паузу (`jitter(delay_ms)`): тест підміняє його, як `EntryTimeouts`."""
    seen: list[int] = []

    def jitter(delay_ms: int) -> int:
        seen.append(delay_ms)
        return delay_ms + 1_000

    await _aged_position(world, age_bars=2)
    _rejected(world, times=10)
    executor = TimeStopExecutor(
        world.sessions,
        world.fake,
        account_id=world.account,
        host_id=HOST,
        policy=SubmissionPolicy.from_settings(world.settings),
        sleeper=world.sleep,
        reconcile=world.stream.trigger,
        process_started_at_ms=world.process_started_at_ms,
        jitter=jitter,
    )
    await _pass(executor)
    world.clock.advance(REJECT_BACKOFF_MIN_MS)
    await _pass(executor)
    assert len(_closes(world)) == 1  # номінальні 15 с ще не досить
    world.clock.advance(1_000)
    await _pass(executor)
    assert len(_closes(world)) == 2
    assert seen == [REJECT_BACKOFF_MIN_MS, 2 * REJECT_BACKOFF_MIN_MS]


async def test_backoff_series_ends_when_the_exit_is_accepted(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    await _aged_position(world, age_bars=2)
    _rejected(world, times=1)
    executor = _executor(world)
    await _pass(executor)
    assert executor.backing_off
    world.clock.advance(REJECT_BACKOFF_MIN_MS)
    await _pass(executor)
    assert executor.backing_off == frozenset()
    assert await _exchange_qty(world) == D("0")
    assert len(_events(logs, "time_stop_rejected", "critical")) == 1
    assert _events(logs, "time_stop_rejected_again", "warning") == []


async def test_new_series_after_the_position_left_the_time_stop_is_critical_again(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Серія закінчується, коли позиція вже не на time-stop (тут — `max_hold_bars` бота подовжено): нова відмова
    пізніше — нова серія і знову CRITICAL, з першою паузою."""
    position_id = await _aged_position(world, age_bars=2)
    _rejected(world, times=2)
    executor = _executor(world)
    await _pass(executor)
    async with world.engine.begin() as conn:
        await conn.execute(update(Position).where(Position.id == position_id).values(max_hold_bars=5))
    report = await _pass(executor)
    assert report.due == ()
    assert executor.backing_off == frozenset()
    async with world.engine.begin() as conn:
        await conn.execute(update(Position).where(Position.id == position_id).values(max_hold_bars=2))
    await _pass(executor)  # пауза попередньої серії не тримає: серії немає
    assert len(_closes(world)) == 2
    critical = _events(logs, "time_stop_rejected", "critical")
    assert [event["retry_in_ms"] for event in critical] == [REJECT_BACKOFF_MIN_MS, REJECT_BACKOFF_MIN_MS]


# --- T5.12: межа свічки в `wake` (рев'ю T5.3) ---


async def _just_before_the_hour(world: World, before_ms: int) -> int:
    """Локальний годинник — за `before_ms` до межі години; повертає межу."""
    now = world.clock.now_ms()
    world.clock.advance((HOUR_MS - before_ms - now % HOUR_MS) % HOUR_MS)
    return world.clock.now_ms() + before_ms


async def test_candle_boundary_closes_the_position_on_this_candle(world: World) -> None:
    """WS `confirm` за часом біржі може прийти, коли локальний годинник ще до межі (дрейф < 1 с): межа свічки в
    `wake` — і позиція, чия межа time-stop саме ця свічка, закривається на ній, а не через тік до 15 с."""
    boundary = await _just_before_the_hour(world, 500)
    position_id = await _aged_position(world, age_bars=1)  # вхід годину тому, `max_hold_bars` = 2: межа — `boundary`
    executor = _executor(world)
    report = await _pass(executor)
    assert (report.due, _closes(world)) == ((), [])  # за локальним годинником ще рано
    executor.wake("candle", exchange_ms=boundary)
    report = await _pass(executor)
    assert report.due == (position_id,)
    assert len(_closes(world)) == 1
    assert await _exchange_qty(world) == D("0")


async def test_boundary_too_far_ahead_of_the_local_clock_is_ignored(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """Межа, що випереджає локальний годинник більше ніж на `CLOCK_DRIFT_LIMIT_MS`, — збій годинника (його ловить
    `ClockGuard`): warning і рахунок за локальним часом, як свічку з таким кінцем не приймає `on_closed`."""
    boundary = await _just_before_the_hour(world, CLOCK_DRIFT_LIMIT_MS + 1)
    await _aged_position(world, age_bars=1)
    executor = _executor(world)
    executor.wake("candle", exchange_ms=boundary)
    report = await _pass(executor)
    assert (report.due, _closes(world)) == ((), [])
    assert _events(logs, "time_stop_exchange_time_ignored", "warning")


async def test_boundary_counts_only_up_to_the_drift_limit_later(world: World) -> None:
    """Збережена межа не «тягне» час уперед, якщо локальний годинник потім стрибнув назад: щоразу —
    `min(межа, now + CLOCK_DRIFT_LIMIT_MS)`."""
    boundary = await _just_before_the_hour(world, 500)
    await _aged_position(world, age_bars=1)
    executor = _executor(world)
    executor.wake("candle", exchange_ms=boundary)
    world.clock.jump_wall(-5_000)
    report = await _pass(executor)
    assert (report.due, _closes(world)) == ((), [])


# --- T5.12: непідтримуваний таймфрейм бота (рев'ю T5.3) ---


async def test_unsupported_bot_timeframe_is_a_check_failure_not_a_crash(
    world: World, logs: list[MutableMapping[str, Any]]
) -> None:
    """`Timeframe(bot.timeframe)` поза `try` валив прохід виконавця, звірки й slippage: тепер — `failed` (CRITICAL раз
    на позицію), решта позицій акаунта закривається."""
    position_id = await _aged_position(world, age_bars=2)
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(timeframe="2w"))
    executor = _executor(world)
    report = await _pass(executor)
    await _pass(executor)
    assert report.due == ()
    assert _closes(world) == []
    critical = _events(logs, "time_stop_check_failed", "critical")
    assert [event["position_id"] for event in critical] == [str(position_id)]
