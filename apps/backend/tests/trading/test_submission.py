"""Відправка ордера й розв'язання `SUBMISSION_UNKNOWN` (ТЗ §7.2, рішення 0028; T3.3).

`FakeExchangeAdapter` з ін'єкцією збоїв + справжня тестова БД (коміти в окремих транзакціях, як у проді) + підмінний
годинник: пауза між перевірками рухає `FakeClock`, тож час видно в тестах без `sleep`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import event, func, insert, select, text, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session
from structlog.testing import capture_logs

from app.core.clock import CLOCK_DRIFT_LIMIT_MS, FakeClock
from app.exchange.errors import ExchangeOutcomeUnknown, ExchangeUnavailable
from app.exchange.fake import FakeExchangeAdapter, Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    ExchangeOrderStatus,
    OrderType,
    PlaceOrderRequest,
    PositionSide,
    Side,
    TimeInForce,
    TriggerBy,
)
from app.exchange.types import Order as ExchangeOrder
from app.risk.models import EmergencyRun, SystemState
from app.risk.permit import EntryPermit
from app.trading.models import EXCHANGE_CODE_KEY, Bot, DecisionLog, Order, OrderEvent, Position, Signal
from app.trading.order_state import (
    NewOrder,
    OrderConflict,
    OrderRef,
    SubmissionBlocked,
    begin_submission,
    create_order,
    record_exchange_order_id,
    transition_order,
)
from app.trading.submission import (
    CHECK_TIMEOUT_S,
    ENTRY_SEND_TIMEOUT_MS,
    FINAL_CHECK_MARGIN_MS,
    MAX_EXIT_RETRIES,
    NOT_FOUND_CODE,
    NOT_SENT_CODE,
    CancelOutcome,
    ResolutionOutcome,
    SubmissionPolicy,
    SubmitOutcome,
    SubmitResult,
    cancel_order,
    order_request,
    resolve_unknown,
    submit_order,
)
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_bot, make_model, make_signal, position_values
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL, make_fake
from tests.permits import permit_for

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOST = "aa"
RECV_WINDOW_MS = 5_000
POLICY = SubmissionPolicy(checks=3, check_interval_ms=2_500, recv_window_ms=RECV_WINDOW_MS, escalation_ms=60_000)
QTY = Decimal("0.010")


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@dataclass
class World:
    sessions: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    account: uuid.UUID
    bot: uuid.UUID
    model: str
    fake: FakeExchangeAdapter
    clock: FakeClock
    sleeps: list[int] = field(default_factory=list)
    # Допуски входів за id ордера (рішення 0036): тести машини станів, не RiskGate — `tests/permits.py`.
    permits: dict[uuid.UUID, EntryPermit] = field(default_factory=dict)

    async def sleep(self, ms: int) -> None:
        self.sleeps.append(ms)
        self.clock.advance(ms)


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> World:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model)
    return World(
        sessions=async_sessionmaker(engine, expire_on_commit=False),
        engine=engine,
        account=account,
        bot=bot,
        model=model,
        fake=make_fake(),
        clock=fake_clock,
    )


async def _signal(world: World, *, entry_ms: int = FAKE_NOW_MS) -> uuid.UUID:
    async with world.engine.begin() as conn:
        return await make_signal(conn, world.bot, world.model, entry_ms=entry_ms)


async def _create(world: World, order: NewOrder) -> OrderRef:
    permit = None if order.reduce_only else permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    if permit is not None:
        world.permits[ref.id] = permit
    return ref


def _entry(world: World, signal: uuid.UUID | None, **overrides: object) -> NewOrder:
    fields: dict[str, object] = {
        "account_id": world.account,
        "mode": "demo",
        "bot_id": world.bot,
        "origin": "BOT",
        "symbol": SYMBOL,
        "side": "BUY",
        "order_type": "MARKET",
        "reduce_only": False,
        "qty": QTY,
        "signal_id": signal,
        "sl_price": Decimal("58000"),
        "tp_price": Decimal("64000"),
    }
    fields.update(overrides)
    return NewOrder(**fields)  # type: ignore[arg-type]


def _exit(world: World, **overrides: object) -> NewOrder:
    fields: dict[str, object] = {
        "account_id": world.account,
        "mode": "demo",
        "bot_id": world.bot,
        "origin": "BOT",
        "symbol": SYMBOL,
        "side": "SELL",
        "order_type": "MARKET",
        "reduce_only": True,
        "qty": QTY,
    }
    fields.update(overrides)
    return NewOrder(**fields)  # type: ignore[arg-type]


async def _submit(
    world: World,
    ref: OrderRef,
    *,
    priority: RequestPriority = RequestPriority.DATA,
    reconcile: Callable[[str], Awaitable[None]] | None = None,
) -> SubmitResult:
    return await submit_order(
        world.sessions,
        world.fake,
        ref,
        priority=priority,
        policy=POLICY,
        sleeper=world.sleep,
        host_id=HOST,
        permit=world.permits.get(ref.id),
        reconcile=reconcile,
    )


class _Trigger:
    """Тригер звірки акаунта (`AccountStream.trigger`): записує причину і стан ордера в БД на момент виклику."""

    def __init__(self, world: World, order_id: uuid.UUID | None = None, *, error: BaseException | None = None) -> None:
        self.world = world
        self.order_id = order_id
        self.error = error
        self.calls: list[tuple[str, str | None]] = []

    async def __call__(self, reason: str) -> None:
        state = None if self.order_id is None else (await _order(self.world, self.order_id)).state
        self.calls.append((reason, state))
        if self.error is not None:
            raise self.error


async def _order(world: World, order_id: uuid.UUID) -> Order:
    async with world.sessions() as session:
        row = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()
    return row


async def _bot_orders(world: World) -> list[Order]:
    async with world.sessions() as session:
        rows = (
            (await session.execute(select(Order).where(Order.bot_id == world.bot).order_by(Order.created_at_ms)))
            .scalars()
            .all()
        )
    return list(rows)


async def _bot_status(world: World) -> str:
    async with world.sessions() as session:
        return (await session.execute(select(Bot.status).where(Bot.id == world.bot))).scalar_one()


async def _signal_status(world: World, signal: uuid.UUID) -> str:
    async with world.sessions() as session:
        return (await session.execute(select(Signal.status).where(Signal.id == signal))).scalar_one()


async def _events(world: World, order_id: uuid.UUID) -> list[tuple[str | None, str, str, str | None]]:
    async with world.sessions() as session:
        rows = (
            await session.execute(
                select(OrderEvent.from_state, OrderEvent.to_state, OrderEvent.source, OrderEvent.reason)
                .where(OrderEvent.order_id == order_id)
                .order_by(OrderEvent.id)
            )
        ).all()
    return [tuple(row) for row in rows]  # type: ignore[misc]


def _places(world: World) -> int:
    return len(world.fake.calls_to("place_order"))


# --- Запит будується з наміру в БД ---


async def test_request_is_built_from_the_recorded_intent(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(
        world,
        _entry(world, signal, order_type="LIMIT", price=Decimal("59000"), time_in_force="IOC"),
    )
    request = order_request(await _order(world, ref.id))
    assert request.client_order_id == ref.client_order_id
    assert (request.symbol, request.side, request.order_type) == (SYMBOL, Side.BUY, OrderType.LIMIT)
    assert (request.qty, request.price, request.time_in_force) == (QTY, Decimal("59000"), TimeInForce.IOC)
    assert request.reduce_only is False
    assert (request.stop_loss, request.take_profit) == (Decimal("58000"), Decimal("64000"))
    # Тригери — за ТЗ §9.1: SL — mark, TP — last.
    assert (request.sl_trigger_by, request.tp_trigger_by) == (TriggerBy.MARK_PRICE, TriggerBy.LAST_PRICE)


# --- Пряма відповідь біржі ---


@pytest.mark.parametrize("code", ["10001", "30208", "30209", "110120", "110121"])
async def test_an_entry_rejected_over_the_rules_is_never_sent_again(world: World, code: str) -> None:
    """T3.14: правила перечитає інша задача, а цей вхід закрито — новий можливий лише з новим сигналом."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.rejected(code=code, reason="rules"))
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.REJECTED
    assert (await _order(world, ref.id)).reject_code == code
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"
    assert len(await _bot_orders(world)) == _places(world) == 1


async def test_the_code_of_an_unknown_outcome_is_kept_in_the_event(world: World) -> None:
    """`30228` лишається невизначеним (`SUBMISSION_UNKNOWN`), але його код потрібен, щоб перечитати правила."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.outcome_unknown(code="30228"))
    await _submit(world, ref)
    assert _places(world) == 1
    async with world.sessions() as session:
        payload = await session.scalar(
            select(OrderEvent.payload).where(OrderEvent.order_id == ref.id, OrderEvent.to_state == "SUBMISSION_UNKNOWN")
        )
    assert payload == {EXCHANGE_CODE_KEY: "30228"}


async def test_acknowledged_order_becomes_open_with_the_exchange_id(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    result = await _submit(world, ref)
    row = await _order(world, ref.id)
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert row.state == "OPEN"
    assert row.exchange_order_id is not None
    assert [(f, t, s) for f, t, s, _ in await _events(world, ref.id)] == [
        (None, "CREATED", "LOCAL"),
        ("CREATED", "SUBMITTING", "LOCAL"),
        ("SUBMITTING", "OPEN", "REST"),
    ]
    assert world.sleeps == []


async def test_definite_rejection_is_rejected_with_the_code_and_never_retried(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.rejected(code="110007", reason="insufficient"))
    result = await _submit(world, ref)
    row = await _order(world, ref.id)
    assert result.outcome is SubmitOutcome.REJECTED
    assert (row.state, row.reject_code) == ("REJECTED", "110007")
    assert _places(world) == 1
    assert world.fake.calls_to("fetch_order_by_client_id") == []


# --- Вхід: «прийнято, відповідь втрачено» і «не прийнято» ---


async def test_entry_accepted_but_answer_lost_is_found_on_the_exchange(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.timeout(applied=True))
    result = await _submit(world, ref)
    row = await _order(world, ref.id)
    assert result.outcome is SubmitOutcome.FOUND
    # MARKET на фейку виконується одразу: стан — факт біржі, з `exchange_order_id`, з REST.
    assert row.state == "FILLED"
    assert row.exchange_order_id is not None
    events = await _events(world, ref.id)
    assert events[-2][:3] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL")
    assert events[-1][:3] == ("SUBMISSION_UNKNOWN", "FILLED", "REST")
    assert _places(world) == 1
    assert await _signal_status(world, signal) == "NEW"


async def test_entry_not_accepted_is_rejected_after_the_window_and_never_retried(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    started = world.clock.now_ms()
    result = await _submit(world, ref)
    row = await _order(world, ref.id)
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert (row.state, row.reject_code) == ("REJECTED", NOT_FOUND_CODE)
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"
    assert _places(world) == 1
    # Три перевірки з інтервалом 2,5 с; остання — не раніше відправки + recv_window + 1 с + запас (рішення 0028, 2а).
    checks = world.fake.calls_to("fetch_order_by_client_id")
    assert len(checks) == 3
    assert checks[-1].ts_ms >= started + RECV_WINDOW_MS + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS
    assert all(ms == 2_500 for ms in world.sleeps[:2])
    # Перед «не існує» — звірка позиції (рішення 0028, 2в).
    assert len(world.fake.calls_to("fetch_positions")) == 1
    assert (await _events(world, ref.id))[-1][:3] == ("SUBMISSION_UNKNOWN", "REJECTED", "LOCAL")


async def test_final_check_waits_for_a_long_recv_window(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    policy = SubmissionPolicy(checks=3, check_interval_ms=2_500, recv_window_ms=10_000, escalation_ms=60_000)
    started = world.clock.now_ms()
    result = await submit_order(
        world.sessions,
        world.fake,
        ref,
        priority=RequestPriority.DATA,
        policy=policy,
        sleeper=world.sleep,
        host_id=HOST,
        permit=world.permits.get(ref.id),
    )
    assert result.outcome is SubmitOutcome.NOT_FOUND
    checks = world.fake.calls_to("fetch_order_by_client_id")
    assert checks[-1].ts_ms >= started + 10_000 + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS
    # Додаткова перевірка не робиться заради паузи: «не знайдено» востаннє — саме на межі вікна.
    assert len(checks) == 3


async def test_failed_checks_are_not_counted_as_not_found(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    world.fake.fail_next("fetch_order_by_client_id", Fault.timeout(), times=2)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert len(world.fake.calls_to("fetch_order_by_client_id")) == 5


async def test_entry_not_found_but_a_position_exists_is_escalated_not_rejected(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    with capture_logs() as logs:
        result = await _submit(world, ref)
    row = await _order(world, ref.id)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert row.state == "SUBMISSION_UNKNOWN"
    assert await _bot_status(world) == "ERROR"
    assert await _signal_status(world, signal) == "NEW"
    critical = [entry for entry in logs if entry["event"] == "submission_unknown_escalated"]
    assert [entry["log_level"] for entry in critical] == ["critical"]
    assert critical[0]["reason"] == "position_without_order"


# --- Вихід ---


async def test_exit_accepted_but_answer_lost_is_found_and_not_repeated(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.timeout(applied=True))
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.FOUND
    assert (await _order(world, ref.id)).state == "FILLED"
    assert _places(world) == 1
    assert await world.fake.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[SYMBOL]) == []


async def test_exit_not_accepted_is_repeated_with_a_new_client_order_id(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    orders = await _bot_orders(world)
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert [(o.state, o.reduce_only) for o in orders] == [("REJECTED", True), ("OPEN", True)]
    assert orders[0].reject_code == NOT_FOUND_CODE
    assert orders[1].client_order_id != orders[0].client_order_id
    assert (orders[1].side, orders[1].qty, orders[1].origin) == ("SELL", QTY, "BOT")
    assert result.order.id == orders[1].id
    assert _places(world) == 2
    # Повтор — з тим самим пріоритетом.
    assert [call.priority for call in world.fake.calls_to("place_order")] == [RequestPriority.PROTECTION] * 2
    assert await world.fake.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[SYMBOL]) == []


async def test_exit_retry_takes_the_smaller_of_the_old_qty_and_the_position(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=Decimal("0.004"))
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    await _submit(world, ref, priority=RequestPriority.PROTECTION)
    orders = await _bot_orders(world)
    assert [o.qty for o in orders] == [QTY, Decimal("0.004")]


async def test_exit_not_accepted_without_a_position_is_not_repeated(world: World) -> None:
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert [o.state for o in await _bot_orders(world)] == ["REJECTED"]
    assert _places(world) == 1


async def test_exit_retries_are_bounded_and_then_escalated(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable(), times=MAX_EXIT_RETRIES + 1)
    with capture_logs() as logs:
        result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert _places(world) == MAX_EXIT_RETRIES + 1
    assert [o.state for o in await _bot_orders(world)] == ["REJECTED"] * (MAX_EXIT_RETRIES + 1)
    assert await _bot_status(world) == "ERROR"
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["exit_retries_exhausted"]


async def _position(world: World) -> uuid.UUID:
    async with world.engine.begin() as conn:
        return (
            await conn.execute(
                insert(Position).values(position_values(world.bot, world.account)).returning(Position.id)
            )
        ).scalar_one()


async def test_time_stop_exit_retry_keeps_the_time_stop_mark(world: World) -> None:
    """Повтор виходу після «не знайдено» (`_exit_retry`) переносить `exit_reason`: інакше повтор time-stop випав би з
    часткового UNIQUE «один живий time-stop-вихід на позицію» (b2 §6, T5.3 2/3)."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    position = await _position(world)
    ref = await _create(world, _exit(world, position_id=position, exit_reason="TIME_STOP"))
    world.fake.fail_next("place_order", Fault.unavailable())
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    orders = await _bot_orders(world)
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert [(o.state, o.exit_reason, o.position_id) for o in orders] == [
        ("REJECTED", "TIME_STOP", position),
        ("OPEN", "TIME_STOP", position),
    ]


async def test_resolution_retry_of_a_time_stop_exit_keeps_the_mark(world: World) -> None:
    """`Resolution.retry` (звірка виконує його сама) несе ту саму ознаку; вихід без ознаки — без неї."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    position = await _position(world)
    marked = await _make_unknown(
        world, await _create(world, _exit(world, position_id=position, exit_reason="TIME_STOP"))
    )
    resolution = await resolve_unknown(world.sessions, world.fake, marked.id, policy=POLICY, sleeper=world.sleep)
    assert resolution.retry is not None
    assert (resolution.retry.exit_reason, resolution.retry.position_id) == ("TIME_STOP", position)
    plain = await _make_unknown(world, await _create(world, _exit(world)))
    resolution = await resolve_unknown(world.sessions, world.fake, plain.id, policy=POLICY, sleeper=world.sleep)
    assert resolution.retry is not None
    assert resolution.retry.exit_reason is None


async def test_time_stop_retry_superseded_by_a_live_time_stop_exit_is_not_an_error(world: World) -> None:
    """Повтор time-stop-виходу впирається в UNIQUE (інший живий time-stop-вихід тієї самої позиції вже створено —
    виконавець акаунта): повтор не потрібен, це не `exit_retry_failed` і не бот `ERROR`."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    position = await _position(world)
    ref = await _create(world, _exit(world, position_id=position, exit_reason="TIME_STOP"))
    world.fake.fail_next("place_order", Fault.unavailable())
    hooks = FlakySessions(world.sessions)
    original = world.fake.fetch_positions
    competitor: list[OrderRef] = []

    async def insert_competitor() -> None:
        competitor.append(await _create(world, _exit(world, position_id=position, exit_reason="TIME_STOP")))

    async def then_competitor(*, priority: RequestPriority, symbols: object = None) -> object:
        # Читання позицій — останнє перед «не знайдено → REJECTED»: наступна сесія після цього коміту — створення
        # повтору, і конкурент вставляється якраз перед нею.
        hooks.after_commit = lambda: setattr(hooks, "before_next", insert_competitor)
        return await original(priority=priority, symbols=symbols)  # type: ignore[arg-type]

    world.fake.fetch_positions = then_competitor  # type: ignore[assignment,method-assign]
    with capture_logs() as logs:
        result = await submit_order(
            hooks,  # type: ignore[arg-type]
            world.fake,
            ref,
            priority=RequestPriority.PROTECTION,
            policy=POLICY,
            sleeper=world.sleep,
            host_id=HOST,
        )
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert result.order.id == ref.id
    assert len(competitor) == 1
    assert [e["log_level"] for e in logs if e["event"] == "exit_retry_superseded"] == ["warning"]
    assert not [e for e in logs if e["event"] == "exit_retry_failed"]
    assert await _bot_status(world) == "RUNNING"
    assert [(o.id, o.state) for o in await _bot_orders(world)] == [(ref.id, "REJECTED"), (competitor[0].id, "CREATED")]


@pytest.mark.parametrize("exit_reason", [None, "TIME_STOP"], ids=["plain", "time_stop"])
async def test_exit_retry_of_a_position_closed_in_the_db_is_not_written(world: World, exit_reason: str | None) -> None:
    """T5.12 п. 4 (рев'ю T5.3): між «не знайдено → REJECTED» і повтором позицію виходу в БД закрито, а на біржі за
    символом — позиція тієї самої сторони (нова, напр. ручна). Повтор закрив би чужу позицію: його не пишуть і не
    шлють — warning `exit_retry_skipped_position_closed`, не `exit_retry_failed` і не бот `ERROR`. Позиція повтору
    читається в тій самій транзакції, що вставка (`create_exit_retry`)."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    position = await _position(world)
    ref = await _create(world, _exit(world, position_id=position, exit_reason=exit_reason))
    world.fake.fail_next("place_order", Fault.unavailable())
    hooks = FlakySessions(world.sessions)
    original = world.fake.fetch_positions

    async def close_position() -> None:
        async with world.engine.begin() as conn:
            await conn.execute(
                update(Position)
                .where(Position.id == position)
                .values(status="CLOSED", closed_at_ms=world.clock.now_ms(), realized_pnl=Decimal("0"))
            )

    async def then_closed(*, priority: RequestPriority, symbols: object = None) -> object:
        # Читання позицій — останнє перед «не знайдено → REJECTED»; наступна сесія після коміту — запис повтору.
        hooks.after_commit = lambda: setattr(hooks, "before_next", close_position)
        return await original(priority=priority, symbols=symbols)  # type: ignore[arg-type]

    world.fake.fetch_positions = then_closed  # type: ignore[assignment,method-assign]
    with capture_logs() as logs:
        result = await submit_order(
            hooks,  # type: ignore[arg-type]
            world.fake,
            ref,
            priority=RequestPriority.PROTECTION,
            policy=POLICY,
            sleeper=world.sleep,
            host_id=HOST,
        )
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert result.order.id == ref.id
    assert _places(world) == 1
    skipped = [e for e in logs if e["event"] == "exit_retry_skipped_position_closed"]
    assert [(e["log_level"], e["position_id"], e["position_status"]) for e in skipped] == [
        ("warning", str(position), "CLOSED")
    ]
    assert not [e for e in logs if e["event"] in ("exit_retry_failed", "exit_retried")]
    assert await _bot_status(world) == "RUNNING"
    assert [(o.id, o.state) for o in await _bot_orders(world)] == [(ref.id, "REJECTED")]


async def test_exit_retry_of_an_open_position_is_written_and_sent(world: World) -> None:
    """Позиція повтору в БД `OPEN` — повтор пишеться й шлеться, як і раніше (перевірка не зупиняє закриття)."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    position = await _position(world)
    ref = await _create(world, _exit(world, position_id=position))
    world.fake.fail_next("place_order", Fault.unavailable())
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert [(o.state, o.position_id) for o in await _bot_orders(world)] == [
        ("REJECTED", position),
        ("OPEN", position),
    ]
    assert _places(world) == 2


# --- Біржа недоступна, невідомий статус, невідповідність, WS ---


async def test_exchange_unavailable_for_two_minutes_escalates_then_resolves(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.timeout(applied=True))
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable(), times=1_000)
    started = world.clock.now_ms()
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert (await _order(world, ref.id)).state == "SUBMISSION_UNKNOWN"
    assert await _bot_status(world) == "ERROR"
    assert world.clock.now_ms() - started >= POLICY.escalation_ms
    assert world.clock.now_ms() - started < POLICY.escalation_ms + POLICY.check_interval_ms
    critical = [e for e in logs if e["event"] == "submission_unknown_escalated"]
    assert [(e["log_level"], e["reason"]) for e in critical] == [("critical", "exchange_unavailable")]
    # Біржа повернулась через 2 хв: повторний виклик розв'язує той самий ордер, вхід не повторюється.
    world.clock.advance(60_000)
    world.fake.clear_faults()
    resolution = await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert resolution.outcome is ResolutionOutcome.FOUND
    assert (await _order(world, ref.id)).state == "FILLED"
    assert _places(world) == 1


async def test_unknown_exchange_status_is_not_found_and_escalates(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    assert ref.client_order_id is not None
    world.fake.place_external_order(
        symbol=SYMBOL,
        side=Side.BUY,
        qty=QTY,
        price=Decimal("30000"),
        client_order_id=ref.client_order_id,
        status=ExchangeOrderStatus.UNKNOWN,
    )
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert (await _order(world, ref.id)).state == "SUBMISSION_UNKNOWN"
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["undecidable_status"]


async def test_found_order_that_differs_from_the_intent_is_escalated_without_a_transition(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    assert ref.client_order_id is not None
    world.fake.place_external_order(
        symbol=SYMBOL, side=Side.SELL, qty=QTY, price=Decimal("90000"), client_order_id=ref.client_order_id
    )
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert (await _order(world, ref.id)).state == "SUBMISSION_UNKNOWN"
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["intent_mismatch"]


async def test_order_resolved_elsewhere_is_left_alone(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    ref = await begin_submission(world.sessions, ref, permit=world.permits.get(ref.id))
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
        # WS (T3.5) устиг: ордер прийнято.
        await transition_order(session, ref, "OPEN", source="WS", exchange_order_id="ex-ws-1")
        await session.commit()
    resolution = await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert resolution.outcome is ResolutionOutcome.ALREADY_RESOLVED
    assert world.fake.calls_to("fetch_order_by_client_id") == []
    assert (await _order(world, ref.id)).state == "OPEN"


async def test_submitting_is_resolved_only_after_a_restart(world: World) -> None:
    """`SUBMITTING` у живому процесі — відправка може бути ще в польоті (черга лімітера, таймаут HTTP): не чіпати.
    Після рестарту (звірка T4.4) відправки цього процесу вже немає — розв'язання як невідомого."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    await begin_submission(world.sessions, ref, permit=world.permits.get(ref.id))
    world.clock.advance(60_000)
    with pytest.raises(ValueError, match="в польоті"):
        await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert world.fake.calls_to("fetch_order_by_client_id") == []
    resolution = await resolve_unknown(
        world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep, process_restarted=True
    )
    assert resolution.outcome is ResolutionOutcome.NOT_FOUND
    events = await _events(world, ref.id)
    assert events[-2] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "stale_submitting")
    assert events[-1][:3] == ("SUBMISSION_UNKNOWN", "REJECTED", "LOCAL")
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"


async def test_escalation_does_not_overwrite_emergency_stop(world: World) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status="EMERGENCY_STOP"))
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable(), times=1_000)
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert await _bot_status(world) == "EMERGENCY_STOP"


# --- Блок нових входів (рішення 0028, 1) ---


async def test_new_entry_is_blocked_while_another_order_is_unknown_but_exits_are_not(world: World) -> None:
    first = await _signal(world)
    stuck = await _create(world, _entry(world, first))
    stuck = await begin_submission(world.sessions, stuck, permit=world.permits.get(stuck.id))
    async with world.sessions() as session:
        await transition_order(session, stuck, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
        await session.commit()

    second = await _signal(world, entry_ms=FAKE_NOW_MS + 3_600_000)
    entry = await _create(world, _entry(world, second))
    result = await _submit(world, entry)
    row = await _order(world, entry.id)
    # Заблокований вхід не «висить» у CREATED: `CREATED → REJECTED` (`NOT_SENT`), сигнал закрито (рішення 0028).
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (row.state, row.reject_code, row.submitted_at_ms) == ("REJECTED", NOT_SENT_CODE, None)
    assert (await _events(world, entry.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "unresolved_order")
    assert await _signal_status(world, second) == "EXPIRED_UNEXECUTED"
    assert _places(world) == 0

    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    exit_ = await _create(world, _exit(world))
    result = await _submit(world, exit_, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ACCEPTED


async def test_a_submitting_order_also_blocks_entries_and_other_bots_are_not_affected(world: World) -> None:
    first = await _signal(world)
    in_flight = await _create(world, _entry(world, first))
    await begin_submission(world.sessions, in_flight, permit=world.permits.get(in_flight.id))
    second = await _signal(world, entry_ms=FAKE_NOW_MS + 3_600_000)
    blocked = await _create(world, _entry(world, second))
    with pytest.raises(SubmissionBlocked):
        await begin_submission(world.sessions, blocked, permit=world.permits.get(blocked.id))

    async with world.engine.begin() as conn:
        other_bot = await make_bot(conn, world.account, symbol="ETH/USDT:USDT", model_version=world.model)
        other_signal = await make_signal(conn, other_bot, world.model)
    other = await _create(
        world,
        _entry(
            world,
            other_signal,
            bot_id=other_bot,
            symbol="ETH/USDT:USDT",
            sl_price=Decimal("2900"),
            tp_price=Decimal("3200"),
        ),
    )
    assert (await begin_submission(world.sessions, other, permit=world.permits.get(other.id))).state == "SUBMITTING"


async def test_two_concurrent_entries_of_one_bot_one_is_blocked(world: World) -> None:
    signals = [await _signal(world, entry_ms=FAKE_NOW_MS + k * 3_600_000) for k in range(2)]
    refs = [await _create(world, _entry(world, s)) for s in signals]
    results = await asyncio.gather(
        *(begin_submission(world.sessions, r, permit=world.permits.get(r.id)) for r in refs), return_exceptions=True
    )
    assert sorted(type(r).__name__ for r in results) == ["OrderRef", "SubmissionBlocked"]
    async with world.sessions() as session:
        states = (
            (
                await session.execute(
                    select(Order.state, func.count()).where(Order.bot_id == world.bot).group_by(Order.state)
                )
            )
            .tuples()
            .all()
        )
    assert dict(states) == {"SUBMITTING": 1, "CREATED": 1}


# --- Вхід ніколи не повторюється, за будь-якої послідовності збоїв ---


@pytest.mark.parametrize(
    "faults",
    [
        [("place_order", Fault.timeout(applied=True), 1)],
        [("place_order", Fault.timeout(), 1)],
        [("place_order", Fault.unavailable(applied=True), 1), ("fetch_order_by_client_id", Fault.timeout(), 3)],
        [("place_order", Fault.malformed(), 1), ("fetch_positions", Fault.unavailable(), 2)],
        [("place_order", Fault.rate_limited(), 1)],
        [("place_order", Fault.unavailable(), 1), ("fetch_order_by_client_id", Fault.unavailable(), 1_000)],
    ],
)
async def test_an_entry_is_sent_at_most_once(world: World, faults: list[tuple[str, Fault, int]]) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    for method, fault, times in faults:
        world.fake.fail_next(method, fault, times=times)  # type: ignore[arg-type]
    await _submit(world, ref)
    assert _places(world) == 1
    entries = [o for o in await _bot_orders(world) if not o.reduce_only]
    assert len(entries) == 1


async def test_exit_found_rejected_by_the_exchange_is_repeated_while_the_position_is_open(world: World) -> None:
    """ТЗ §7.2 крок 5: вихід, що виявився `REJECTED` (тут — біржею), повторюється новим ордером, якщо позиція є.

    Фейк не зберігає відхилених ордерів, тож підмінено лише межу адаптера: пошук першого виходу повертає `REJECTED`.
    """
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    original = world.fake.fetch_order_by_client_id

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        if client_order_id != ref.client_order_id:
            return await original(priority=priority, symbol=symbol, client_order_id=client_order_id)
        return ExchangeOrder(
            symbol=SYMBOL,
            exchange_order_id="ex-rejected",
            client_order_id=client_order_id,
            side=Side.SELL,
            order_type=OrderType.MARKET,
            status=ExchangeOrderStatus.REJECTED,
            qty=QTY,
            filled_qty=Decimal(0),
            avg_fill_price=None,
            price=None,
            time_in_force=TimeInForce.IOC,
            reduce_only=True,
            reject_reason="110017",
            created_at_ms=world.clock.now_ms(),
            updated_at_ms=world.clock.now_ms(),
        )

    world.fake.fetch_order_by_client_id = lookup  # type: ignore[method-assign]
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    orders = await _bot_orders(world)
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert [(o.state, o.reject_code) for o in orders] == [("REJECTED", "110017"), ("OPEN", None)]
    assert orders[0].exchange_order_id == "ex-rejected"
    assert await world.fake.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[SYMBOL]) == []


# --- Знахідки рев'ю T3.3 ---


async def test_timeouts_fit_the_http_attempts_of_the_adapter() -> None:
    """Пошук ордера в Bybit — два приватні запити (realtime, history), кожен до HTTP_TIMEOUT_MS + 1 с."""
    from app.exchange.bybit import HTTP_TIMEOUT_MS

    assert CHECK_TIMEOUT_S * 1_000 > 2 * (HTTP_TIMEOUT_MS + 1_000)
    assert ENTRY_SEND_TIMEOUT_MS > HTTP_TIMEOUT_MS + 1_000
    # Ескалація за замовчуванням має вміщати хоча б одну повну перевірку після вікна.
    assert CHECK_TIMEOUT_S * 1_000 < 60_000


async def test_policy_validation_and_settings() -> None:
    from app.core.config import Settings

    policy = SubmissionPolicy.from_settings(Settings(_env_file=None, recv_window_ms=7_000, unknown_escalation_s=90))
    assert (policy.recv_window_ms, policy.escalation_ms, policy.checks) == (7_000, 90_000, 3)
    bad: list[dict[str, int]] = [
        {"checks": 2},
        {"check_interval_ms": 1_999},
        {"check_interval_ms": 3_001},
        {"recv_window_ms": 10_001},
        {"escalation_ms": RECV_WINDOW_MS + CLOCK_DRIFT_LIMIT_MS},
    ]
    for override in bad:
        fields = {"recv_window_ms": RECV_WINDOW_MS, "escalation_ms": 60_000, **override}
        with pytest.raises(ValueError):  # noqa: PT011 — кожне поле має свій текст; важливо, що відмова
            SubmissionPolicy(**fields)


async def test_window_is_anchored_at_the_failed_send_not_at_the_write_ahead(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю T3.3, блокер: запит, що 30 с стояв у черзі лімітера, підписано пізно — вікно рахується від невдачі."""
    policy = SubmissionPolicy(recv_window_ms=10_000, escalation_ms=60_000)
    ref = await _create(world, _exit(world))
    failed_at: list[int] = []

    async def queued_then_lost(request: object, *, priority: RequestPriority) -> object:
        world.clock.advance(30_000)
        failed_at.append(world.clock.now_ms())
        raise ExchangeUnavailable("lost after a long queue")

    monkeypatch.setattr(world.fake, "place_order", queued_then_lost)
    result = await submit_order(
        world.sessions,
        world.fake,
        ref,
        priority=RequestPriority.PROTECTION,
        policy=policy,
        sleeper=world.sleep,
        host_id=HOST,
        permit=world.permits.get(ref.id),
    )
    assert result.outcome is SubmitOutcome.NOT_FOUND
    checks = world.fake.calls_to("fetch_order_by_client_id")
    assert checks[-1].ts_ms >= failed_at[0] + 10_000 + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS


async def test_entry_stuck_before_the_exchange_is_not_sent_late(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Вхід, що не дійшов до біржі за `ENTRY_SEND_TIMEOUT_MS`, не відправляється пізніше: «не існує»."""
    from app.trading import submission as module

    monkeypatch.setattr(module, "ENTRY_SEND_TIMEOUT_MS", 10)
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))

    async def stuck_in_queue(request: object, *, priority: RequestPriority) -> object:
        await asyncio.Event().wait()
        raise AssertionError("недосяжно")

    monkeypatch.setattr(world.fake, "place_order", stuck_in_queue)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.NOT_FOUND
    events = await _events(world, ref.id)
    assert events[-2] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "TimeoutError")
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"


async def test_a_hanging_check_does_not_delay_the_escalation(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.trading import submission as module

    monkeypatch.setattr(module, "CHECK_TIMEOUT_S", 0.01)
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())

    async def hang(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        await asyncio.Event().wait()
        raise AssertionError("недосяжно")

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", hang)
    started = world.clock.now_ms()
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert POLICY.escalation_ms <= world.clock.now_ms() - started < POLICY.escalation_ms + POLICY.check_interval_ms
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["exchange_unavailable"]


async def test_cancelled_task_leaves_the_order_unknown_not_submitting(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    ref = await _create(world, _exit(world))
    entered = asyncio.Event()

    async def slow(request: object, *, priority: RequestPriority) -> object:
        entered.set()
        await asyncio.Event().wait()
        raise AssertionError("недосяжно")

    monkeypatch.setattr(world.fake, "place_order", slow)
    task = asyncio.create_task(_submit(world, ref, priority=RequestPriority.PROTECTION))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await _events(world, ref.id))[-1] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "cancelled")


# --- T4.5: тригер звірки при `SUBMISSION_UNKNOWN` (ТЗ §6.1, §11.2; Б1 §2, §4) ---


@pytest.mark.parametrize("entry", [True, False], ids=["entry", "exit"])
async def test_submission_unknown_triggers_the_account_reconcile_before_resolution(world: World, entry: bool) -> None:
    """Невизначеність — тригер звірки акаунта (бот → `RECONCILING`) одразу після запису `SUBMISSION_UNKNOWN`, ще до
    розв'язання: входи акаунта заблоковані, поки звірка не пройде."""
    if entry:
        ref = await _create(world, _entry(world, await _signal(world)))
    else:
        world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
        ref = await _create(world, _exit(world))
    trigger = _Trigger(world, ref.id)
    world.fake.fail_next("place_order", Fault.timeout(applied=True))
    result = await _submit(world, ref, reconcile=trigger)
    assert result.outcome is SubmitOutcome.FOUND
    assert trigger.calls == [("submission_unknown", "SUBMISSION_UNKNOWN")]


@pytest.mark.parametrize(
    "fault",
    [None, Fault.rejected(code="110007", reason="insufficient")],
    ids=["accepted", "definite-rejection"],
)
async def test_known_answer_does_not_trigger_a_reconcile(world: World, fault: Fault | None) -> None:
    ref = await _create(world, _entry(world, await _signal(world)))
    if fault is not None:
        world.fake.fail_next("place_order", fault)
    trigger = _Trigger(world)
    await _submit(world, ref, reconcile=trigger)
    assert trigger.calls == []


async def test_not_sent_entry_does_not_trigger_a_reconcile(world: World) -> None:
    ref = await _create(world, _entry(world, await _signal(world)))
    world.permits.clear()  # без допуску — `NOT_SENT`, на біржу не йшло
    trigger = _Trigger(world)
    result = await _submit(world, ref, reconcile=trigger)
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert trigger.calls == []


async def test_cancelled_send_still_triggers_the_reconcile(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Скасування посеред відправки лишає `SUBMISSION_UNKNOWN`, який розв'язує звірка: тригер — і тут."""
    ref = await _create(world, _exit(world))
    entered = asyncio.Event()

    async def slow(request: object, *, priority: RequestPriority) -> object:
        entered.set()
        await asyncio.Event().wait()
        raise AssertionError("недосяжно")

    monkeypatch.setattr(world.fake, "place_order", slow)
    trigger = _Trigger(world, ref.id)
    task = asyncio.create_task(_submit(world, ref, priority=RequestPriority.PROTECTION, reconcile=trigger))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert trigger.calls == [("submission_unknown", "SUBMISSION_UNKNOWN")]


async def test_failing_trigger_does_not_stop_the_resolution(world: World) -> None:
    """Тригер не блокує розв'язання: збій — CRITICAL, а входи однаково блокує gate (невизначений ордер акаунта)."""
    ref = await _create(world, _entry(world, await _signal(world)))
    world.fake.fail_next("place_order", Fault.timeout(applied=True))
    trigger = _Trigger(world, error=RuntimeError("boom"))
    with capture_logs() as logs:
        result = await _submit(world, ref, reconcile=trigger)
    assert result.outcome is SubmitOutcome.FOUND
    failed = [item for item in logs if item["event"] == "submission_reconcile_trigger_failed"]
    assert [item["log_level"] for item in failed] == ["critical"]


async def test_unknown_without_a_reconcile_trigger_is_critical(world: World) -> None:
    ref = await _create(world, _entry(world, await _signal(world)))
    world.fake.fail_next("place_order", Fault.timeout(applied=True))
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.FOUND
    missing = [item for item in logs if item["event"] == "submission_reconcile_not_connected"]
    assert [item["log_level"] for item in missing] == ["critical"]


async def test_a_bug_while_sending_is_an_unknown_not_a_rejection(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    original = world.fake.place_order

    async def sent_then_bug(request: PlaceOrderRequest, *, priority: RequestPriority) -> object:
        await original(request, priority=priority)
        raise RuntimeError("bug after the request left")

    monkeypatch.setattr(world.fake, "place_order", sent_then_bug)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.FOUND
    assert (await _order(world, ref.id)).state == "FILLED"


async def test_a_database_failure_after_the_send_is_critical_and_stops_the_bot(world: World) -> None:
    """Збій БД на межі (фабрика сесій), а не підміна внутрішньої функції: запит пішов, а запис — ні."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    flaky = FlakySessions(world.sessions)
    original = world.fake.place_order

    async def sent_then_db_down(request: PlaceOrderRequest, *, priority: RequestPriority) -> object:
        ack = await original(request, priority=priority)
        flaky.fail = 1
        return ack

    world.fake.place_order = sent_then_db_down  # type: ignore[assignment,method-assign]
    with capture_logs() as logs, pytest.raises(OSError, match="database went away"):
        await submit_order(
            flaky,  # type: ignore[arg-type]
            world.fake,
            ref,
            priority=RequestPriority.DATA,
            policy=POLICY,
            sleeper=world.sleep,
            host_id=HOST,
            permit=world.permits.get(ref.id),
        )
    assert [e["log_level"] for e in logs if e["event"] == "submission_record_failed"] == ["critical"]
    assert (await _order(world, ref.id)).state == "SUBMITTING"
    # Позиція на біржі є, у БД — ні: бот зупиняється, щоб ніхто не діяв поверх цього.
    assert await _bot_status(world) == "ERROR"


async def test_an_order_seen_once_on_the_exchange_never_becomes_not_found(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    answers: list[ExchangeOrder | None] = [_exchange_order(ref, status=ExchangeOrderStatus.UNKNOWN), None, None, None]

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        return answers.pop(0) if answers else None

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert (await _order(world, ref.id)).state == "SUBMISSION_UNKNOWN"
    assert await _signal_status(world, signal) == "NEW"
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["seen_then_missing"]


async def test_exit_with_a_direct_rejection_is_not_repeated(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.rejected(code="110017", reason="truncated to zero"))
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.REJECTED
    assert [o.state for o in await _bot_orders(world)] == ["REJECTED"]
    assert _places(world) == 1


async def test_exit_is_not_repeated_against_a_position_of_the_other_side(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.SHORT, qty=QTY)
    ref = await _create(world, _exit(world))  # SELL закриває LONG, а позиція — SHORT
    world.fake.fail_next("place_order", Fault.unavailable())
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert _places(world) == 1


async def test_escalation_from_paused_keeps_the_reasons_and_bumps_the_version(world: World) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status="PAUSED", pause_reasons=["MANUAL"]))
        version = (await conn.execute(select(Bot.version).where(Bot.id == world.bot))).scalar_one()
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable(), times=1_000)
    await _submit(world, ref, priority=RequestPriority.PROTECTION)
    async with world.sessions() as session:
        bot = (await session.execute(select(Bot).where(Bot.id == world.bot))).scalar_one()
    assert (bot.status, bot.pause_reasons, bot.version) == ("ERROR", ["MANUAL"], version + 1)


async def test_entry_of_a_bot_that_is_not_running_is_not_sent(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status="RECONCILING"))
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (await _events(world, ref.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "bot_not_running")
    assert [e["bot_status"] for e in logs if e["event"] == "entry_blocked"] == ["RECONCILING"]
    assert _places(world) == 0


@pytest.mark.parametrize(
    ("values", "reason"),
    [
        ({"risk_status": "RESTRICTED"}, "risk_restricted"),
        ({"emergency_run_id": "run"}, "emergency_stop"),
    ],
    ids=["restricted", "emergency-stop"],
)
async def test_entry_is_not_sent_once_the_account_left_normal_after_the_gate(
    world: World, values: dict[str, object], reason: str
) -> None:
    """T4.2, рев'ю: gate допустив вхід, а монітор лімітів закомітив `RESTRICTED` / `HALTED` + Emergency Stop до
    write-ahead — вхід не стає `SUBMITTING` (рядок `system_state` `FOR SHARE` у транзакції write-ahead)."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    async with world.engine.begin() as conn:
        if "emergency_run_id" in values:
            run = (
                await conn.execute(
                    insert(EmergencyRun).values(account_id=world.account, trigger="UI").returning(EmergencyRun.id)
                )
            ).scalar_one()
            values = {"emergency_run_id": run}
        await conn.execute(update(SystemState).where(SystemState.account_id == world.account).values(**values))
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (await _events(world, ref.id))[-1] == ("CREATED", "REJECTED", "LOCAL", reason)
    assert _places(world) == 0
    # Вихід (`reduceOnly`) статус акаунта не блокує.
    exit_ref = await _create(world, _exit(world))
    await _submit(world, exit_ref, priority=RequestPriority.PROTECTION)
    assert _places(world) == 1


async def test_order_resolved_by_another_handler_between_checks(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())

    async def ws_wins(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        row = await _order(world, ref.id)
        if row.state == "SUBMISSION_UNKNOWN":
            async with world.sessions() as session:
                current = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
                await transition_order(session, current, "OPEN", source="WS", exchange_order_id="ex-ws-2")
                await session.commit()
        return None

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", ws_wins)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ALREADY_RESOLVED
    assert (await _order(world, ref.id)).state == "OPEN"
    assert await _signal_status(world, signal) == "NEW"


async def test_order_resolved_by_another_handler_just_before_the_rejection(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    original = world.fake.fetch_positions

    async def ws_wins(*, priority: RequestPriority, symbols: object = None) -> object:
        row = await _order(world, ref.id)
        async with world.sessions() as session:
            current = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
            await transition_order(session, current, "OPEN", source="WS", exchange_order_id="ex-ws-3")
            await session.commit()
        return await original(priority=priority, symbols=symbols)  # type: ignore[arg-type]

    monkeypatch.setattr(world.fake, "fetch_positions", ws_wins)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ALREADY_RESOLVED
    assert (await _order(world, ref.id)).state == "OPEN"
    assert await _signal_status(world, signal) == "NEW"


def _exchange_order(
    ref: OrderRef,
    *,
    status: ExchangeOrderStatus,
    side: Side = Side.BUY,
    reduce_only: bool = False,
    filled_qty: Decimal = Decimal(0),
    exchange_order_id: str = "ex-seen",
    reject_reason: str | None = None,
    qty: Decimal = QTY,
) -> ExchangeOrder:
    assert ref.client_order_id is not None
    return ExchangeOrder(
        symbol=SYMBOL,
        exchange_order_id=exchange_order_id,
        client_order_id=ref.client_order_id,
        side=side,
        order_type=OrderType.MARKET,
        status=status,
        qty=qty,
        filled_qty=filled_qty,
        avg_fill_price=Decimal("60000") if filled_qty > 0 else None,
        price=None,
        time_in_force=TimeInForce.IOC,
        reduce_only=reduce_only,
        reject_reason=reject_reason,
        created_at_ms=FAKE_NOW_MS,
        updated_at_ms=FAKE_NOW_MS,
    )


class FlakySessions:
    """Фабрика сесій з гачками на межі БД (без підміни коду торгового ядра):
    `fail` — скільки наступних викликів фабрики падають (збій БД); `before_next` — корутина, що виконується перед
    наступною сесією (інший обробник встигає першим); `after_commit` — одноразова дія після наступного коміту."""

    def __init__(self, real: async_sessionmaker[AsyncSession]) -> None:
        self.real = real
        self.fail = 0
        self.before_next: Callable[[], Awaitable[None]] | None = None
        self.after_commit: Callable[[], None] | None = None

    def __call__(self) -> _HookedSession:
        if self.fail > 0:
            self.fail -= 1
            raise OSError("database went away")
        hook, self.before_next = self.before_next, None
        return _HookedSession(self, self.real(), hook)

    def _committed(self, session: Session) -> None:
        # Лише коміт транзакції, не savepoint (`check_entry_allowed` у write-ahead): «після коміту» — після запису.
        if session.in_nested_transaction():
            return
        action, self.after_commit = self.after_commit, None
        if action is not None:
            action()


class _HookedSession:
    def __init__(self, owner: FlakySessions, session: AsyncSession, hook: Callable[[], Awaitable[None]] | None) -> None:
        self.owner, self.session, self.hook = owner, session, hook

    async def __aenter__(self) -> AsyncSession:
        if self.hook is not None:
            await self.hook()
        event.listen(self.session.sync_session, "after_commit", self.owner._committed)
        return await self.session.__aenter__()

    async def __aexit__(self, *exc: object) -> None:
        await self.session.__aexit__(*exc)  # type: ignore[arg-type]


async def _decisions(world: World) -> list[tuple[str, str, str | None]]:
    """Рішення відправки. Рядок `RISK`/`APPROVE`, що пише `create_order` з допуском (T4.1), сюди не входить."""
    async with world.sessions() as session:
        rows = (
            await session.execute(
                select(DecisionLog.stage, DecisionLog.decision, DecisionLog.reason_code)
                .where(DecisionLog.bot_id == world.bot, DecisionLog.stage != "RISK")
                .order_by(DecisionLog.id)
            )
        ).all()
    return [tuple(row) for row in rows]  # type: ignore[misc]


async def _make_unknown(world: World, ref: OrderRef) -> OrderRef:
    ref = await begin_submission(world.sessions, ref, permit=world.permits.get(ref.id))
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
        await session.commit()
    return ref


# --- T3.10: Bybit урізає `qty` reduceOnly до розміру позиції (`docs/bybit-assumptions.md`, розділ 3) ---


def _lookup_returning(answer: ExchangeOrder) -> Callable[..., Awaitable[ExchangeOrder | None]]:
    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        return answer

    return lookup


async def test_an_exit_truncated_by_the_exchange_is_resolved_without_escalation(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    ref = await _make_unknown(world, await _create(world, _exit(world)))
    truncated = Decimal("0.004")
    found = _exchange_order(
        ref, status=ExchangeOrderStatus.FILLED, side=Side.SELL, reduce_only=True, qty=truncated, filled_qty=truncated
    )
    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", _lookup_returning(found))
    with capture_logs() as logs:
        resolution = await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert (resolution.outcome, resolution.retry) == (ResolutionOutcome.FOUND, None)
    row = await _order(world, ref.id)
    # `qty` наміру не змінюється (тригер БД): урізання видно з fills і з події.
    assert (row.state, row.qty, row.exchange_order_id) == ("FILLED", QTY, "ex-seen")
    assert [e for e in logs if e["event"] == "submission_unknown_escalated"] == []
    assert await _bot_status(world) != "ERROR"
    assert (await _last_payload(world, ref.id))["exchange_qty"] == str(truncated)


async def _last_payload(world: World, order_id: uuid.UUID) -> dict[str, object]:
    async with world.sessions() as session:
        payload = (
            await session.execute(
                select(OrderEvent.payload)
                .where(OrderEvent.order_id == order_id)
                .order_by(OrderEvent.id.desc())
                .limit(1)
            )
        ).scalar_one()
    assert isinstance(payload, dict)
    return payload


async def test_an_exit_larger_than_the_position_whose_answer_was_lost_is_found_filled(world: World) -> None:
    """Наскрізно на фейку (рев'ю T3.10): вихід 0,010 при позиції 0,004, відповідь втрачено — біржа урізала `qty`, ордер
    знайдено `FILLED`, без ескалації й без повтору."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=Decimal("0.004"))
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.timeout(applied=True))
    with capture_logs() as logs:
        result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.FOUND
    row = await _order(world, ref.id)
    assert (row.state, row.qty) == ("FILLED", QTY)
    assert (await _last_payload(world, ref.id))["exchange_qty"] == "0.004"
    assert [e for e in logs if e["event"] == "submission_unknown_escalated"] == []
    assert _places(world) == 1
    assert await world.fake.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[SYMBOL]) == []


@pytest.mark.parametrize(
    ("reduce_only", "found_qty"),
    [(True, QTY + Decimal("0.001")), (False, Decimal("0.004")), (False, QTY + Decimal("0.001"))],
    ids=["exit-larger", "entry-smaller", "entry-larger"],
)
async def test_a_found_order_with_another_qty_is_a_mismatch(
    world: World, monkeypatch: pytest.MonkeyPatch, reduce_only: bool, found_qty: Decimal
) -> None:
    if reduce_only:
        ref = await _create(world, _exit(world))
        side = Side.SELL
    else:
        ref = await _create(world, _entry(world, await _signal(world)))
        side = Side.BUY
    ref = await _make_unknown(world, ref)
    found = _exchange_order(
        ref, status=ExchangeOrderStatus.FILLED, side=side, reduce_only=reduce_only, qty=found_qty, filled_qty=found_qty
    )
    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", _lookup_returning(found))
    with capture_logs() as logs:
        resolution = await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert resolution.outcome is ResolutionOutcome.ESCALATED
    assert (await _order(world, ref.id)).state == "SUBMISSION_UNKNOWN"
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["intent_mismatch"]


# --- Знахідки другого рев'ю T3.3 ---


async def test_a_seen_order_stays_seen_across_calls_and_restarts(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Рев'ю 2, №1: факт «бачили на біржі» живе в БД, а не в локальній змінній одного виклику."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    answers: list[ExchangeOrder | None] = [_exchange_order(ref, status=ExchangeOrderStatus.UNKNOWN)]

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        return answers.pop(0) if answers else None

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    first = await _submit(world, ref)
    assert first.outcome is SubmitOutcome.ESCALATED
    assert (await _order(world, ref.id)).exchange_order_id == "ex-seen"
    # Звірка (або рестарт) розв'язує той самий ордер ще раз: біржа його вже «не бачить», позиції немає.
    with capture_logs() as logs:
        again = await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    row = await _order(world, ref.id)
    assert again.outcome is ResolutionOutcome.ESCALATED
    assert (row.state, row.reject_code) == ("SUBMISSION_UNKNOWN", None)
    assert await _signal_status(world, signal) == "NEW"
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["seen_then_missing"]
    # Запис id — не перехід: подій після `→ SUBMISSION_UNKNOWN` немає.
    assert (await _events(world, ref.id))[-1][:2] == ("SUBMITTING", "SUBMISSION_UNKNOWN")


async def test_an_order_with_another_exchange_id_is_a_mismatch(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    answers = [
        _exchange_order(ref, status=ExchangeOrderStatus.UNKNOWN, exchange_order_id="ex-1"),
        _exchange_order(ref, status=ExchangeOrderStatus.NEW, exchange_order_id="ex-2"),
    ]

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        return answers.pop(0)

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    with capture_logs() as logs:
        result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ESCALATED
    row = await _order(world, ref.id)
    assert (row.state, row.exchange_order_id) == ("SUBMISSION_UNKNOWN", "ex-1")
    assert [e["reason"] for e in logs if e["event"] == "submission_unknown_escalated"] == ["intent_mismatch"]


async def test_a_stale_created_entry_is_not_sent(world: World) -> None:
    """Рев'ю 2, №2: вхід, що пролежав у `CREATED` довше межі (рестарт, ТЗ §6.3), не відправляється на старих SL/TP."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.clock.advance(ENTRY_SEND_TIMEOUT_MS)
    result = await _submit(world, ref)
    row = await _order(world, ref.id)
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (row.state, row.reject_code, row.submitted_at_ms) == ("REJECTED", NOT_SENT_CODE, None)
    assert (await _events(world, ref.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "entry_stale")
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"
    assert await _decisions(world) == [("ORDER", "EXPIRED_UNEXECUTED", NOT_SENT_CODE)]
    assert _places(world) == 0


async def test_a_stale_exit_is_still_sent(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.clock.advance(10 * ENTRY_SEND_TIMEOUT_MS)
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ACCEPTED


async def test_an_entry_does_not_wait_long_for_a_locked_bot(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Рев'ю 2, №2: рядок бота тримає інша транзакція — старт входу чекає обмежено і не відправляє вхід."""
    from app.trading import order_state

    monkeypatch.setattr(order_state, "ENTRY_LOCK_TIMEOUT_MS", 50)
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    async with world.engine.connect() as holder:
        # Як паралельний старт входу чи зміна статусу бота: `FOR NO KEY UPDATE` (вставки з FK на бота не чекають).
        await holder.execute(select(Bot.id).where(Bot.id == world.bot).with_for_update(key_share=True))
        with capture_logs() as logs:
            result = await _submit(world, ref)
        await holder.rollback()
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (await _events(world, ref.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "bot_locked")
    assert [e["reason"] for e in logs if e["event"] == "entry_blocked"] == ["bot_locked"]
    assert _places(world) == 0


async def test_an_entry_waits_for_the_limit_monitor_and_sees_its_restricted(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю T4.2, раунд 2: монітор лімітів тримає `system_state FOR UPDATE` і пише `RESTRICTED`; write-ahead входу
    чекає на `FOR SHARE` і після коміту монітора бачить новий статус — вхід не стає `SUBMITTING`."""
    from app.trading import order_state

    monkeypatch.setattr(order_state, "ENTRY_LOCK_TIMEOUT_MS", 30_000)
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    # Лише сесії тестової БД цього воркера (xdist): очікування блокування рядка.
    waiting = text(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    async with world.engine.connect() as monitor:
        await monitor.execute(
            select(SystemState.account_id).where(SystemState.account_id == world.account).with_for_update()
        )
        await monitor.execute(
            update(SystemState).where(SystemState.account_id == world.account).values(risk_status="RESTRICTED")
        )
        task = asyncio.create_task(_submit(world, ref))
        async with world.engine.connect() as probe:
            for _ in range(2_000):  # чекаємо, поки вхід стане в чергу на рядок (запит до БД, а не sleep)
                found = (await probe.execute(waiting)).scalar_one()
                await probe.rollback()  # статистика — знімок на транзакцію: нова транзакція — свіжий знімок
                if found:
                    break
                await asyncio.sleep(0)
            else:
                raise AssertionError("вхід не чекав на рядок system_state")
        await monitor.commit()
    result = await task
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (await _events(world, ref.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "risk_restricted")
    assert _places(world) == 0


async def test_an_entry_does_not_wait_long_for_a_locked_account_state(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.trading import order_state

    monkeypatch.setattr(order_state, "ENTRY_LOCK_TIMEOUT_MS", 50)
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    async with world.engine.connect() as holder:
        await holder.execute(
            select(SystemState.account_id).where(SystemState.account_id == world.account).with_for_update()
        )
        result = await _submit(world, ref)
        await holder.rollback()
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (await _events(world, ref.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "risk_state_locked")
    assert _places(world) == 0


async def test_a_cancelled_entry_send_leaves_the_order_unknown(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    entered = asyncio.Event()

    async def slow(request: object, *, priority: RequestPriority) -> object:
        entered.set()
        await asyncio.Event().wait()
        raise AssertionError("недосяжно")

    monkeypatch.setattr(world.fake, "place_order", slow)
    task = asyncio.create_task(_submit(world, ref))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await _events(world, ref.id))[-1] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "cancelled")
    assert await _signal_status(world, signal) == "NEW"


async def test_an_unexpected_check_error_is_a_failed_check_not_a_crash(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю 2, №4: не лише `ExchangeError` — будь-який збій перевірки (баг розбору, ліміт) не є «не знайдено»."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    original = world.fake.fetch_order_by_client_id
    broken = [KeyError("retCode"), RuntimeError("limiter closed")]

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        if broken:
            raise broken.pop(0)
        return await original(priority=priority, symbol=symbol, client_order_id=client_order_id)

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    with capture_logs() as logs:
        result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ACCEPTED  # вихід повторено після «не знайдено»
    failed = [e for e in logs if e["event"] == "submission_check_failed"]
    assert [(e["log_level"], e["error_type"]) for e in failed] == [("error", "KeyError"), ("error", "RuntimeError")]
    assert all(e["bot_id"] == str(world.bot) for e in failed)


async def test_a_database_failure_during_resolution_is_critical_and_stops_the_bot(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    signal = await _signal(world)
    ref = await _make_unknown(world, await _create(world, _entry(world, signal)))
    flaky = FlakySessions(world.sessions)

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        flaky.fail = 1  # наступне читання ордера з БД впаде
        return None

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    with capture_logs() as logs, pytest.raises(OSError, match="database went away"):
        await resolve_unknown(flaky, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)  # type: ignore[arg-type]
    assert [e["log_level"] for e in logs if e["event"] == "submission_resolution_failed"] == ["critical"]
    assert await _bot_status(world) == "ERROR"
    assert (await _order(world, ref.id)).state == "SUBMISSION_UNKNOWN"


@pytest.mark.parametrize(
    ("status", "filled", "state"),
    [
        (ExchangeOrderStatus.NEW, Decimal(0), "OPEN"),
        (ExchangeOrderStatus.PARTIALLY_FILLED, Decimal("0.004"), "PARTIALLY_FILLED"),
        (ExchangeOrderStatus.CANCELED, Decimal(0), "CANCELED"),
    ],
)
async def test_an_entry_found_in_any_known_status_takes_that_state(
    world: World, monkeypatch: pytest.MonkeyPatch, status: ExchangeOrderStatus, filled: Decimal, state: str
) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        return _exchange_order(ref, status=status, filled_qty=filled)

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.FOUND
    assert (await _order(world, ref.id)).state == state
    assert (await _events(world, ref.id))[-1][:3] == ("SUBMISSION_UNKNOWN", state, "REST")
    assert _places(world) == 1


async def test_an_entry_found_rejected_expires_the_signal_and_is_not_repeated(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        return _exchange_order(ref, status=ExchangeOrderStatus.REJECTED, reject_reason="110007")

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    result = await _submit(world, ref)
    row = await _order(world, ref.id)
    assert result.outcome is SubmitOutcome.FOUND
    assert (row.state, row.reject_code) == ("REJECTED", "110007")
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"
    # Код біржі не має формату `reason_code` — у журналі загальний код, точний — у `details`.
    assert await _decisions(world) == [("ORDER", "EXPIRED_UNEXECUTED", "EXCHANGE_REJECTED")]
    assert _places(world) == 1
    assert world.fake.calls_to("fetch_positions") == []


async def test_a_not_found_entry_is_recorded_in_the_decision_log(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    await _submit(world, ref)
    assert await _decisions(world) == [("ORDER", "EXPIRED_UNEXECUTED", NOT_FOUND_CODE)]


async def test_a_short_exit_is_repeated_as_a_buy(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.SHORT, qty=QTY)
    ref = await _create(world, _exit(world, side="BUY"))
    world.fake.fail_next("place_order", Fault.unavailable())
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    orders = await _bot_orders(world)
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert [(o.state, o.side, o.reduce_only) for o in orders] == [("REJECTED", "BUY", True), ("OPEN", "BUY", True)]
    assert await world.fake.fetch_positions(priority=RequestPriority.RECONCILE, symbols=[SYMBOL]) == []


async def test_an_exit_after_a_recv_window_error_is_repeated_once_the_checks_work(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """retCode 10002 (час підпису поза вікном) адаптер віддає як `ExchangeOutcomeUnknown` (T3.2): вихід розв'язується
    як невизначений, і коли перевірки знову працюють (годинник виправлено), повторюється новим ордером зі свіжим
    підписом (рішення 0028, 10)."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    original = world.fake.place_order
    calls = 0

    async def clock_ahead_once(request: PlaceOrderRequest, *, priority: RequestPriority) -> object:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ExchangeOutcomeUnknown("retCode 10002")
        return await original(request, priority=priority)

    monkeypatch.setattr(world.fake, "place_order", clock_ahead_once)
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable(), times=2)
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    orders = await _bot_orders(world)
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert [(o.state, o.reject_code) for o in orders] == [("REJECTED", NOT_FOUND_CODE), ("OPEN", None)]


@pytest.mark.parametrize("status", ["STARTING", "RECONCILING", "RUNNING"])
async def test_escalation_stops_the_bot_from_any_working_status(world: World, status: str) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status=status))
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable(), times=1_000)
    result = await _submit(world, ref, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ESCALATED
    assert await _bot_status(world) == "ERROR"


async def test_a_manual_test_entry_without_a_signal_is_resolved(world: World) -> None:
    ref = await _create(world, _entry(world, None, origin="MANUAL_TEST", signal_id=None))
    world.fake.fail_next("place_order", Fault.unavailable())
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert (await _order(world, ref.id)).reject_code == NOT_FOUND_CODE
    assert await _decisions(world) == []


async def test_two_concurrent_resolutions_repeat_an_exit_once(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _make_unknown(world, await _create(world, _exit(world)))
    results = await asyncio.gather(
        *(resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep) for _ in range(2))
    )
    retries = [r.retry for r in results if r.retry is not None]
    assert len(retries) == 1
    assert sorted(r.outcome.value for r in results) == ["ALREADY_RESOLVED", "NOT_FOUND"]


async def test_a_wall_clock_jump_does_not_stretch_the_checks(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Рев'ю 2, №7: стрибок системного часу назад на годину не перетворює паузу на годину без перевірок."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    original = world.fake.fetch_order_by_client_id
    jumped = False

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        nonlocal jumped
        if not jumped:
            jumped = True
            world.clock.jump_wall(-3_600_000)
        return await original(priority=priority, symbol=symbol, client_order_id=client_order_id)

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert max(world.sleeps) <= RECV_WINDOW_MS + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS


async def test_recording_the_exchange_id_is_guarded(world: World) -> None:
    signal = await _signal(world)
    created = await _create(world, _entry(world, signal))
    async with world.sessions() as session:
        with pytest.raises(ValueError, match="SUBMISSION_UNKNOWN"):
            await record_exchange_order_id(session, created, "ex-1")
    unknown = await _make_unknown(world, created)
    async with world.sessions() as session:
        with pytest.raises(ValueError, match="непорожнім"):
            await record_exchange_order_id(session, unknown, "")
        seen = await record_exchange_order_id(session, unknown, "ex-1")
        await session.commit()
    assert (seen.state, seen.version) == ("SUBMISSION_UNKNOWN", unknown.version + 1)
    async with world.sessions() as session:
        # Застарілий ref і вже записаний id — програна гонка, а не перезапис.
        with pytest.raises(OrderConflict):
            await record_exchange_order_id(session, unknown, "ex-2")
        with pytest.raises(OrderConflict):
            await record_exchange_order_id(session, seen, "ex-2")
    assert (await _order(world, created.id)).exchange_order_id == "ex-1"


# --- Знахідки третього раунду рев'ю T3.3 ---


async def _drain_until(world: World, order_id: uuid.UUID, *, not_state: str) -> Order:
    """Дочекатися запису, який довершує окрема (shield) задача: лише запити до БД, без `sleep`."""
    for _ in range(200):
        row = await _order(world, order_id)
        if row.state != not_state:
            return row
    raise AssertionError(f"ордер лишився {not_state}")


async def test_ws_resolving_right_after_the_exchange_id_is_recorded_wins(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю 3, №1: WS (T3.5) розв'язав ордер між записом id біржі й перечитуванням — його стан лишається."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())
    hooks = FlakySessions(world.sessions)

    async def ws_fills() -> None:
        row = await _order(world, ref.id)
        async with world.sessions() as session:
            current = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
            await transition_order(session, current, "FILLED", source="WS", exchange_order_id="ex-seen")
            await session.commit()

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        # Наступний коміт — запис id біржі; одразу після нього WS встигає першим.
        hooks.after_commit = lambda: setattr(hooks, "before_next", ws_fills)
        return _exchange_order(ref, status=ExchangeOrderStatus.FILLED, filled_qty=QTY)

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    with capture_logs() as logs:
        result = await submit_order(
            hooks,  # type: ignore[arg-type]
            world.fake,
            ref,
            priority=RequestPriority.DATA,
            policy=POLICY,
            sleeper=world.sleep,
            host_id=HOST,
            permit=world.permits.get(ref.id),
            reconcile=_Trigger(world),  # як у торговому процесі (T4.5): без тригера — CRITICAL «не підключено»
        )
    assert result.outcome is SubmitOutcome.ALREADY_RESOLVED
    assert (await _order(world, ref.id)).state == "FILLED"
    assert (await _events(world, ref.id))[-1][:3] == ("SUBMISSION_UNKNOWN", "FILLED", "WS")
    assert await _bot_status(world) == "RUNNING"
    assert not [e for e in logs if e["log_level"] == "critical"]


async def test_ws_resolving_before_the_exchange_id_is_recorded_wins(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.fake.fail_next("place_order", Fault.unavailable())

    async def lookup(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        row = await _order(world, ref.id)
        if row.state == "SUBMISSION_UNKNOWN":
            async with world.sessions() as session:
                current = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
                await transition_order(session, current, "OPEN", source="WS", exchange_order_id="ex-seen")
                await session.commit()
        return _exchange_order(ref, status=ExchangeOrderStatus.NEW)

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", lookup)
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ALREADY_RESOLVED
    assert (await _order(world, ref.id)).state == "OPEN"


async def test_a_cancel_while_recording_the_acknowledgement_still_records_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю 3, №2: задачу скасовано, коли біржа вже прийняла ордер, а `OPEN` ще пишеться, — запис доводиться."""
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    original = world.fake.place_order

    async def accepted_then_cancelled(request: PlaceOrderRequest, *, priority: RequestPriority) -> object:
        ack = await original(request, priority=priority)
        task = asyncio.current_task()
        assert task is not None
        task.cancel()  # скасування прийде на наступному `await` — під час запису результату
        return ack

    monkeypatch.setattr(world.fake, "place_order", accepted_then_cancelled)
    with pytest.raises(asyncio.CancelledError):
        await _submit(world, ref, priority=RequestPriority.PROTECTION)
    row = await _drain_until(world, ref.id, not_state="SUBMITTING")
    assert row.state == "OPEN"
    assert row.exchange_order_id is not None


@pytest.mark.parametrize("db_down", [False, True])
async def test_a_cancel_right_after_the_write_ahead_commit(world: World, db_down: bool) -> None:
    """Рев'ю 3, №3: скасування після коміту write-ahead, але до відправки: `SUBMITTING` не лишається «тихо»."""
    ref = await _create(world, _exit(world))
    hooks = FlakySessions(world.sessions)
    task: asyncio.Task[SubmitResult] | None = None

    def cancel_now() -> None:
        assert task is not None
        task.cancel()
        if db_down:
            hooks.fail = 1  # і запис невизначеності не вдається

    hooks.after_commit = cancel_now
    task = asyncio.create_task(
        submit_order(
            hooks,  # type: ignore[arg-type]
            world.fake,
            ref,
            priority=RequestPriority.PROTECTION,
            policy=POLICY,
            sleeper=world.sleep,
            host_id=HOST,
            permit=world.permits.get(ref.id),
        )
    )
    with capture_logs() as logs, pytest.raises(asyncio.CancelledError):
        await task
    assert _places(world) == 0
    if db_down:
        assert [e["log_level"] for e in logs if e["event"] == "submission_cancel_record_failed"] == ["critical"]
        assert (await _order(world, ref.id)).state == "SUBMITTING"
    else:
        assert (await _events(world, ref.id))[-1] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "cancelled")


async def test_a_cancel_while_the_entry_waits_for_the_bot_lock_is_not_sent(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.trading import order_state

    monkeypatch.setattr(order_state, "ENTRY_LOCK_TIMEOUT_MS", 30_000)
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    async with world.engine.connect() as holder:
        await holder.execute(select(Bot.id).where(Bot.id == world.bot).with_for_update(key_share=True))
        holder_pid = await holder.scalar(text("SELECT pg_backend_pid()"))
        task = asyncio.create_task(_submit(world, ref))
        async with world.engine.connect() as observer:
            for _ in range(500):  # чекаємо, поки старт входу стане в чергу саме на блокування `holder`
                # `pg_locks` — на весь кластер (паралельні воркери pytest мають власні БД), а фільтр за `database`, як у
                # advisory-локів, тут не підходить: очікування рядка — це лок `transactionid`, де `database` NULL.
                waiting = await observer.scalar(
                    text("SELECT count(*) FROM pg_locks WHERE NOT granted AND :holder = ANY(pg_blocking_pids(pid))"),
                    {"holder": holder_pid},
                )
                if waiting:
                    break
                await asyncio.sleep(0.01)
            assert waiting
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await holder.rollback()
    row = await _order(world, ref.id)
    assert (row.state, row.reject_code) == ("REJECTED", NOT_SENT_CODE)
    assert (await _events(world, ref.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "cancelled")
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"
    assert _places(world) == 0


async def test_an_entry_out_of_time_after_the_write_ahead_is_not_sent(world: World) -> None:
    """Залишок часу ≤ 0 після write-ahead (довге блокування, повільна БД): вхід не відправляється, а розв'язується."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    hooks = FlakySessions(world.sessions)
    hooks.after_commit = lambda: world.clock.advance(ENTRY_SEND_TIMEOUT_MS)
    result = await submit_order(
        hooks,  # type: ignore[arg-type]
        world.fake,
        ref,
        priority=RequestPriority.DATA,
        policy=POLICY,
        sleeper=world.sleep,
        host_id=HOST,
        permit=world.permits.get(ref.id),
    )
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert _places(world) == 0
    assert (await _events(world, ref.id))[-2] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "TimeoutError")


async def test_an_invalid_request_is_not_sent(world: World) -> None:
    signal = await _signal(world)
    entry = await _create(world, _entry(world, signal, time_in_force="BOGUS"))
    with capture_logs() as logs:
        result = await _submit(world, entry)
    assert result.outcome is SubmitOutcome.NOT_SENT
    assert (await _events(world, entry.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "invalid_request")
    assert [e["log_level"] for e in logs if e["event"] == "order_request_invalid"] == ["critical"]
    # Вихід з некоректним запитом — виняток викликачу (PPM вирішує), а не тихе «не відправлено».
    exit_ = await _create(world, _exit(world, time_in_force="BOGUS"))
    with pytest.raises(ValueError, match="BOGUS"):
        await _submit(world, exit_, priority=RequestPriority.PROTECTION)
    assert (await _order(world, exit_.id)).state == "CREATED"
    assert _places(world) == 0


async def test_an_entry_with_protection_priority_is_refused_and_not_sent(world: World) -> None:
    """Вхід не має права на `PROTECTION` (T4.8, рішення 0042): цей пріоритет не чекає паузу 429 / `10006` акаунта.
    Дефект викликача — `ValueError`, але `CREATED` не лишається: вхід закривається `NOT_SENT`, сигнал протухає."""
    signal = await _signal(world)
    entry = await _create(world, _entry(world, signal))
    with capture_logs() as logs, pytest.raises(ValueError, match="PROTECTION"):
        await _submit(world, entry, priority=RequestPriority.PROTECTION)
    assert _places(world) == 0
    assert (await _events(world, entry.id))[-1] == ("CREATED", "REJECTED", "LOCAL", "entry_priority_protection")
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"
    assert [e["log_level"] for e in logs if e["event"] == "entry_priority_protection"] == ["critical"]
    # Вихід із `PROTECTION` — як і раніше.
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    exit_ = await _create(world, _exit(world))
    result = await _submit(world, exit_, priority=RequestPriority.PROTECTION)
    assert result.outcome is SubmitOutcome.ACCEPTED


@pytest.mark.parametrize("bot_error_recorded", [True, False])
async def test_a_failure_to_create_the_exit_retry_is_critical(world: World, bot_error_recorded: bool) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _create(world, _exit(world))
    world.fake.fail_next("place_order", Fault.unavailable())
    hooks = FlakySessions(world.sessions)
    original = world.fake.fetch_positions

    async def then_db_down(*, priority: RequestPriority, symbols: object = None) -> object:
        # Наступний коміт — «не знайдено → REJECTED»; після нього БД відмовляє (створення повтору, і, можливо, ERROR).
        hooks.after_commit = lambda: setattr(hooks, "fail", 1 if bot_error_recorded else 2)
        return await original(priority=priority, symbols=symbols)  # type: ignore[arg-type]

    world.fake.fetch_positions = then_db_down  # type: ignore[assignment,method-assign]
    with capture_logs() as logs, pytest.raises(OSError, match="database went away"):
        await submit_order(
            hooks,  # type: ignore[arg-type]
            world.fake,
            ref,
            priority=RequestPriority.PROTECTION,
            policy=POLICY,
            sleeper=world.sleep,
            host_id=HOST,
            permit=world.permits.get(ref.id),
        )
    assert [e["log_level"] for e in logs if e["event"] == "exit_retry_failed"] == ["critical"]
    assert [o.state for o in await _bot_orders(world)] == ["REJECTED"]
    if bot_error_recorded:
        assert await _bot_status(world) == "ERROR"
    else:
        assert [e["log_level"] for e in logs if e["event"] == "bot_error_not_recorded"] == ["critical"]
        assert await _bot_status(world) == "RUNNING"


async def test_a_hanging_check_near_the_deadline_is_cut_to_the_remaining_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю 3, №4: перевірка, що висить біля дедлайну, не відсуває ескалацію на весь `CHECK_TIMEOUT_S`."""
    from app.trading import submission as module

    monkeypatch.setattr(module, "CHECK_TIMEOUT_S", 30.0)
    monkeypatch.setattr(module, "CHECK_TIMEOUT_MIN_S", 0.01)
    signal = await _signal(world)
    ref = await _make_unknown(world, await _create(world, _entry(world, signal)))
    # Після першої паузи до дедлайну лишається 0,5 с: перевірка обрізається до них, а не до 30 с.
    world.clock.advance(POLICY.escalation_ms - POLICY.check_interval_ms - 500)

    async def hang(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        world.clock.advance(600)  # поки запит висить, час іде: таймаут (0,5 с) закінчиться вже після дедлайну
        await asyncio.Event().wait()
        raise AssertionError("недосяжно")

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", hang)
    loop = asyncio.get_running_loop()
    started = loop.time()
    resolution = await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert resolution.outcome is ResolutionOutcome.ESCALATED
    assert loop.time() - started < 5.0  # не 30 с


async def test_the_final_pause_is_bounded_by_the_window(world: World) -> None:
    """Рев'ю 3, №6: якір у майбутньому (годинник поспішав, потім виправлено) не дає паузи завдовжки зі зсув."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    world.clock.jump_wall(3_600_000)
    ref = await _make_unknown(world, ref)
    world.clock.jump_wall(-3_600_000)
    await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert max(world.sleeps) <= RECV_WINDOW_MS + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS


async def test_the_entry_lock_timeout_restores_the_callers_setting(world: World) -> None:
    from app.trading.order_state import check_entry_allowed

    async with world.sessions() as session, session.begin():
        await session.execute(text("SET LOCAL lock_timeout = 1234"))
        await check_entry_allowed(session, world.bot)
        assert (await session.execute(text("SHOW lock_timeout"))).scalar_one() == "1234ms"


async def test_a_later_pass_after_the_deadline_gives_a_slow_exchange_the_full_check_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Рев'ю 4, №1: звірка над ордером, старшим за дедлайн ескалації, не обрізає перевірку до `CHECK_TIMEOUT_MIN_S` —
    повільна (тут 50 мс > нижньої межі 10 мс), але жива біржа розв'язує ордер, а не дає ще одну ескалацію."""
    from app.trading import submission as module

    monkeypatch.setattr(module, "CHECK_TIMEOUT_S", 5.0)
    monkeypatch.setattr(module, "CHECK_TIMEOUT_MIN_S", 0.01)
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=QTY)
    ref = await _make_unknown(world, await _create(world, _exit(world)))
    world.clock.advance(POLICY.escalation_ms + 10_000)
    original = world.fake.fetch_order_by_client_id

    async def slow(*, priority: RequestPriority, symbol: str, client_order_id: str) -> ExchangeOrder | None:
        answered = asyncio.Event()
        asyncio.get_running_loop().call_later(0.05, answered.set)  # затримка мережі на межі адаптера
        await answered.wait()
        return await original(priority=priority, symbol=symbol, client_order_id=client_order_id)

    monkeypatch.setattr(world.fake, "fetch_order_by_client_id", slow)
    resolution = await resolve_unknown(world.sessions, world.fake, ref.id, policy=POLICY, sleeper=world.sleep)
    assert resolution.outcome is ResolutionOutcome.NOT_FOUND
    assert resolution.retry is not None


# --- Повторна перевірка перед відправкою входу (Б1 §2, §6.4 «Пізній вхід»; T4.6) ---


async def _activate_emergency(world: World) -> uuid.UUID:
    async with world.engine.begin() as conn:
        run = (
            await conn.execute(
                insert(EmergencyRun).values(account_id=world.account, trigger="UI").returning(EmergencyRun.id)
            )
        ).scalar_one()
        await conn.execute(
            update(SystemState).where(SystemState.account_id == world.account).values(emergency_run_id=run)
        )
    return run


async def _submit_via(world: World, sessions: object, ref: OrderRef, *, reconcile: object = None) -> SubmitResult:
    return await submit_order(
        sessions,  # type: ignore[arg-type]
        world.fake,
        ref,
        priority=RequestPriority.RECONCILE,
        policy=POLICY,
        sleeper=world.sleep,
        host_id=HOST,
        permit=world.permits.get(ref.id),
        reconcile=reconcile,  # type: ignore[arg-type]
    )


def _after_write_ahead(flaky: FlakySessions, action: Callable[[], Awaitable[None]]) -> None:
    """Інший писач (монітор лімітів, UI, модуль статусів) комітить зміну одразу після коміту write-ahead — до
    наступної сесії `submission` (вікно між write-ahead і `place_order`)."""
    flaky.after_commit = lambda: setattr(flaky, "before_next", action)


async def _set_bot_status(world: World, status: str) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(status=status))


async def _set_restricted(world: World) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(
            update(SystemState).where(SystemState.account_id == world.account).values(risk_status="RESTRICTED")
        )


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("emergency", "emergency_stop"),
        ("bot_emergency_stop", "bot_not_running"),
        ("bot_error", "bot_not_running"),
        ("restricted", "risk_restricted"),
    ],
    ids=["emergency-run", "bot-emergency-stop", "bot-error", "restricted"],
)
async def test_entry_is_not_sent_when_the_account_stops_between_the_write_ahead_and_the_send(
    world: World, change: str, reason: str
) -> None:
    """Вхід пройшов write-ahead, а до `place_order` акаунт отримав Emergency Stop (чи бот вийшов із `RUNNING`, чи акаунт
    — з `NORMAL`): запит не йде на біржу. Ордер уже `SUBMITTING` — розв'язується як невизначений («не знайдено» →
    `REJECTED`), вхід не повторюється, сигнал `EXPIRED_UNEXECUTED`, тригер звірки — як завжди."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    flaky = FlakySessions(world.sessions)

    async def act() -> None:
        if change == "emergency":
            await _activate_emergency(world)
        elif change == "bot_emergency_stop":
            await _set_bot_status(world, "EMERGENCY_STOP")
        elif change == "bot_error":
            await _set_bot_status(world, "ERROR")
        else:
            await _set_restricted(world)

    _after_write_ahead(flaky, act)
    trigger = _Trigger(world, ref.id)
    with capture_logs() as logs:
        result = await _submit_via(world, flaky, ref, reconcile=trigger)
    assert _places(world) == 0
    assert result.outcome is SubmitOutcome.NOT_FOUND
    events = await _events(world, ref.id)
    assert events[:3] == [
        (None, "CREATED", "LOCAL", None),
        ("CREATED", "SUBMITTING", "LOCAL", events[1][3]),
        ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", reason),
    ]
    assert events[-1][1] == "REJECTED"
    assert await _signal_status(world, signal) == "EXPIRED_UNEXECUTED"
    assert trigger.calls == [("submission_unknown", "SUBMISSION_UNKNOWN")]
    blocked = [e for e in logs if e["event"] == "entry_not_sent_after_write_ahead"]
    assert [(e["log_level"], e["reason"]) for e in blocked] == [("warning", reason)]
    # Вхід ніколи не повторюється.
    assert len(await _bot_orders(world)) == 1
    async with world.sessions() as session:
        payload = (
            await session.execute(
                select(OrderEvent.payload).where(
                    OrderEvent.order_id == ref.id, OrderEvent.to_state == "SUBMISSION_UNKNOWN"
                )
            )
        ).scalar_one()
    assert payload == {"sent": False}


async def test_emergency_stop_of_another_account_does_not_hold_back_an_entry(world: World) -> None:
    """Ізоляція акаунтів (rules/risk-and-protection.md): Emergency Stop і `RESTRICTED` акаунта B не зупиняють вхід A."""
    async with world.engine.begin() as conn:
        other = await make_account(conn)
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    flaky = FlakySessions(world.sessions)

    async def act() -> None:
        async with world.engine.begin() as conn:
            run = (
                await conn.execute(
                    insert(EmergencyRun).values(account_id=other, trigger="UI").returning(EmergencyRun.id)
                )
            ).scalar_one()
            await conn.execute(
                update(SystemState)
                .where(SystemState.account_id == other)
                .values(emergency_run_id=run, risk_status="RESTRICTED")
            )

    _after_write_ahead(flaky, act)
    result = await _submit_via(world, flaky, ref, reconcile=_Trigger(world))
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert _places(world) == 1


async def test_cancelled_task_during_the_check_before_the_send_leaves_an_unknown_not_a_send(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    flaky = FlakySessions(world.sessions)

    async def cancelled() -> None:
        raise asyncio.CancelledError

    _after_write_ahead(flaky, cancelled)
    with pytest.raises(asyncio.CancelledError):
        await _submit_via(world, flaky, ref, reconcile=_Trigger(world))
    assert _places(world) == 0
    assert (await _events(world, ref.id))[-1] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "cancelled")


async def test_entry_is_not_sent_when_the_check_before_the_send_fails(world: World) -> None:
    """Fail-closed: перевірку перед відправкою не вдалося виконати (збій БД) — вхід не відправляється."""
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    flaky = FlakySessions(world.sessions)
    # Наступна сесія після коміту write-ahead — перевірка перед відправкою: вона й падає.
    flaky.after_commit = lambda: setattr(flaky, "fail", 1)
    with capture_logs() as logs:
        result = await _submit_via(world, flaky, ref, reconcile=_Trigger(world))
    assert _places(world) == 0
    assert result.outcome is SubmitOutcome.NOT_FOUND
    assert (await _events(world, ref.id))[2] == ("SUBMITTING", "SUBMISSION_UNKNOWN", "LOCAL", "send_check_failed")
    failed = [e for e in logs if e["event"] == "entry_send_check_failed"]
    assert [(e["log_level"], e["error_type"]) for e in failed] == [("error", "OSError")]


async def test_entry_is_sent_when_nothing_changed_after_the_write_ahead(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(world, _entry(world, signal))
    result = await _submit_via(world, FlakySessions(world.sessions), ref, reconcile=_Trigger(world))
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert _places(world) == 1


async def test_an_exit_is_sent_even_when_emergency_stop_starts_after_its_write_ahead(world: World) -> None:
    """Emergency Stop ніколи не блокує закриття (інваріант 6): перевірка — лише для входів."""
    await world.fake.place_order(
        PlaceOrderRequest(
            symbol=SYMBOL,
            client_order_id=f"tb{HOST}{uuid.uuid4().hex}",
            side=Side.BUY,
            order_type=OrderType.MARKET,
            qty=QTY,
            reduce_only=False,
        ),
        priority=RequestPriority.PROTECTION,
    )
    ref = await _create(world, _exit(world))
    flaky = FlakySessions(world.sessions)

    async def act() -> None:
        await _activate_emergency(world)
        await _set_bot_status(world, "EMERGENCY_STOP")

    _after_write_ahead(flaky, act)
    result = await submit_order(
        flaky,  # type: ignore[arg-type]
        world.fake,
        ref,
        priority=RequestPriority.PROTECTION,
        policy=POLICY,
        sleeper=world.sleep,
        host_id=HOST,
        reconcile=_Trigger(world),
    )
    assert result.outcome is SubmitOutcome.ACCEPTED
    assert _places(world) == 2


# --- Скасування з write-ahead (`cancel_order`, ТЗ §7.1 `→ PENDING_CANCEL`; T4.6) ---

RESTING = Decimal("50000")  # LIMIT BUY нижче last (60000) — стоїть на Fake, доки не скасують
RESTING_SL = Decimal("48000")
RESTING_TP = Decimal("56000")


async def _resting_entry(world: World) -> OrderRef:
    signal = await _signal(world)
    ref = await _create(
        world, _entry(world, signal, order_type="LIMIT", price=RESTING, sl_price=RESTING_SL, tp_price=RESTING_TP)
    )
    result = await _submit(world, ref)
    assert result.outcome is SubmitOutcome.ACCEPTED
    return result.order


async def _cancel(world: World, order_id: uuid.UUID) -> object:
    return await cancel_order(
        world.sessions, world.fake, order_id, priority=RequestPriority.PROTECTION, reason="emergency_stop"
    )


def _fake_order(world: World, client_order_id: str | None) -> ExchangeOrder:
    return next(o for o in world.fake.all_orders() if o.client_order_id == client_order_id)


async def test_cancel_commits_pending_cancel_before_the_request(world: World) -> None:
    ref = await _resting_entry(world)
    seen: list[str] = []
    original = world.fake.cancel_order

    async def observing(**kwargs: object) -> None:
        seen.append((await _order(world, ref.id)).state)
        await original(**kwargs)  # type: ignore[arg-type]

    world.fake.cancel_order = observing  # type: ignore[assignment,method-assign]
    result = await _cancel(world, ref.id)
    assert seen == ["PENDING_CANCEL"]
    assert result.outcome is CancelOutcome.REQUESTED  # type: ignore[attr-defined]
    assert result.exchange_order is None  # type: ignore[attr-defined]
    # Підтвердження скасування — факт біржі (WS/REST), а не відповідь на запит.
    assert (await _order(world, ref.id)).state == "PENDING_CANCEL"
    assert (await _events(world, ref.id))[-1] == ("OPEN", "PENDING_CANCEL", "LOCAL", "emergency_stop")
    assert _fake_order(world, ref.client_order_id).status is ExchangeOrderStatus.CANCELED


async def test_cancel_goes_through_the_protection_queue_by_client_order_id(world: World) -> None:
    ref = await _resting_entry(world)
    await _cancel(world, ref.id)
    calls = world.fake.calls_to("cancel_order")
    assert len(calls) == 1
    assert calls[0].priority is RequestPriority.PROTECTION
    assert calls[0].args == {"symbol": SYMBOL, "client_order_id": ref.client_order_id, "exchange_order_id": None}


async def test_cancel_of_a_partially_filled_order_keeps_the_fill(world: World) -> None:
    ref = await _resting_entry(world)
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "PARTIALLY_FILLED", source="WS")
        await session.commit()
    result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.REQUESTED  # type: ignore[attr-defined]
    assert (await _events(world, ref.id))[-1] == ("PARTIALLY_FILLED", "PENDING_CANCEL", "LOCAL", "emergency_stop")


async def test_repeated_cancel_resends_without_a_new_transition_and_reads_the_fact(world: World) -> None:
    """Повтор (попередній запит не підтвердився, рестарт): `PENDING_CANCEL` не переходить удруге, запит іде ще раз;
    біржа відповідає «не серед активних» — факт читається за `clientOrderId`, стан застосовує викликач."""
    ref = await _resting_entry(world)
    await _cancel(world, ref.id)
    events = await _events(world, ref.id)
    result = await _cancel(world, ref.id)
    assert await _events(world, ref.id) == events
    assert len(world.fake.calls_to("cancel_order")) == 2
    assert result.outcome is CancelOutcome.NOT_ACTIVE  # type: ignore[attr-defined]
    assert result.exchange_order is not None  # type: ignore[attr-defined]
    assert result.exchange_order.status is ExchangeOrderStatus.CANCELED  # type: ignore[attr-defined]
    assert (await _order(world, ref.id)).state == "PENDING_CANCEL"


async def test_cancel_of_an_order_that_filled_meanwhile_returns_the_fill(world: World) -> None:
    """ТЗ §7.1: `PENDING_CANCEL → FILLED` легальний — ордер встиг виконатися."""
    ref = await _resting_entry(world)
    world.fake.fill_order(client_order_id=ref.client_order_id)
    result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.NOT_ACTIVE  # type: ignore[attr-defined]
    assert result.exchange_order.status is ExchangeOrderStatus.FILLED  # type: ignore[attr-defined]
    assert (await _order(world, ref.id)).state == "PENDING_CANCEL"


async def test_cancel_not_active_and_the_fact_unreadable_returns_no_fact(world: World) -> None:
    ref = await _resting_entry(world)
    world.fake.fill_order(client_order_id=ref.client_order_id)
    world.fake.fail_next("fetch_order_by_client_id", Fault.unavailable())
    result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.NOT_ACTIVE  # type: ignore[attr-defined]
    assert result.exchange_order is None  # type: ignore[attr-defined]
    assert result.error_type == "ExchangeUnavailable"  # type: ignore[attr-defined]


@pytest.mark.parametrize("fault", [Fault.timeout(), Fault.unavailable(), Fault.rate_limited()], ids=["t", "u", "429"])
async def test_failed_cancel_leaves_pending_cancel_for_a_retry(world: World, fault: Fault) -> None:
    ref = await _resting_entry(world)
    world.fake.fail_next("cancel_order", fault)
    with capture_logs() as logs:
        result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.FAILED  # type: ignore[attr-defined]
    assert result.error_type is not None  # type: ignore[attr-defined]
    assert (await _order(world, ref.id)).state == "PENDING_CANCEL"
    assert [e["log_level"] for e in logs if e["event"] == "cancel_failed"] == ["warning"]
    # Ордер на біржі ще живий — повтор його скасує.
    assert (await _cancel(world, ref.id)).outcome is CancelOutcome.REQUESTED  # type: ignore[attr-defined]
    assert _fake_order(world, ref.client_order_id).status is ExchangeOrderStatus.CANCELED


async def test_cancel_of_a_terminal_order_does_not_call_the_exchange(world: World) -> None:
    ref = await _resting_entry(world)
    async with world.sessions() as session:
        await transition_order(session, ref, "CANCELED", source="WS")
        await session.commit()
    result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.ALREADY_TERMINAL  # type: ignore[attr-defined]
    assert world.fake.calls_to("cancel_order") == []


async def test_cancel_of_an_unknown_order_is_requested_without_a_local_transition(world: World) -> None:
    """`SUBMISSION_UNKNOWN`: графа `→ PENDING_CANCEL` немає, а ордер може бути на біржі — запит іде за `clientOrderId`
    без запису; стан розв'яже звірка чи `resolve_unknown`."""
    signal = await _signal(world)
    ref = await _create(
        world, _entry(world, signal, order_type="LIMIT", price=RESTING, sl_price=RESTING_SL, tp_price=RESTING_TP)
    )
    ref = await begin_submission(world.sessions, ref, permit=world.permits[ref.id])
    await world.fake.place_order(order_request(await _order(world, ref.id)), priority=RequestPriority.RECONCILE)
    async with world.sessions() as session:
        ref = await transition_order(session, ref, "SUBMISSION_UNKNOWN", source="LOCAL", reason="timeout")
        await session.commit()
    events = await _events(world, ref.id)
    result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.REQUESTED  # type: ignore[attr-defined]
    assert await _events(world, ref.id) == events
    assert _fake_order(world, ref.client_order_id).status is ExchangeOrderStatus.CANCELED


async def test_cancel_refuses_an_order_that_was_not_sent(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(
        world, _entry(world, signal, order_type="LIMIT", price=RESTING, sl_price=RESTING_SL, tp_price=RESTING_TP)
    )
    with pytest.raises(ValueError, match="CREATED"):
        await _cancel(world, ref.id)
    assert world.fake.calls_to("cancel_order") == []


async def test_cancel_of_a_submitting_order_is_requested_without_a_local_transition(world: World) -> None:
    """Рев'ю T4.6: процес упав після write-ahead, запит пішов, ордер стоїть на біржі; Emergency Stop після рестарту не
    чекає звірки — скасування за `clientOrderId` без переходу (експозицію не збільшує)."""
    signal = await _signal(world)
    ref = await _create(
        world, _entry(world, signal, order_type="LIMIT", price=RESTING, sl_price=RESTING_SL, tp_price=RESTING_TP)
    )
    ref = await begin_submission(world.sessions, ref, permit=world.permits[ref.id])
    await world.fake.place_order(order_request(await _order(world, ref.id)), priority=RequestPriority.RECONCILE)
    events = await _events(world, ref.id)
    result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.REQUESTED  # type: ignore[attr-defined]
    assert await _events(world, ref.id) == events
    assert (await _order(world, ref.id)).state == "SUBMITTING"
    assert _fake_order(world, ref.client_order_id).status is ExchangeOrderStatus.CANCELED


async def test_cancel_of_a_submitting_order_not_yet_on_the_exchange_is_not_active_without_a_fact(world: World) -> None:
    signal = await _signal(world)
    ref = await _create(
        world, _entry(world, signal, order_type="LIMIT", price=RESTING, sl_price=RESTING_SL, tp_price=RESTING_TP)
    )
    await begin_submission(world.sessions, ref, permit=world.permits[ref.id])
    result = await _cancel(world, ref.id)
    assert result.outcome is CancelOutcome.NOT_ACTIVE  # type: ignore[attr-defined]
    assert result.exchange_order is None  # type: ignore[attr-defined]
    assert result.error_type is None  # type: ignore[attr-defined]
    assert (await _order(world, ref.id)).state == "SUBMITTING"


async def test_cancel_is_only_a_protection_or_reconcile_request(world: World) -> None:
    ref = await _resting_entry(world)
    with pytest.raises(ValueError, match="PROTECTION"):
        await cancel_order(world.sessions, world.fake, ref.id, priority=RequestPriority.DATA, reason="x")
    assert world.fake.calls_to("cancel_order") == []
    assert (await _order(world, ref.id)).state == "OPEN"


async def test_unexpected_adapter_error_propagates_after_the_write_ahead(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Не мережева відмова (помилка коду) не маскується під `FAILED`: виняток далі, `PENDING_CANCEL` лишається."""
    ref = await _resting_entry(world)

    async def broken(**kwargs: object) -> None:
        raise RuntimeError("bug")

    monkeypatch.setattr(world.fake, "cancel_order", broken)
    with pytest.raises(RuntimeError, match="bug"):
        await _cancel(world, ref.id)
    assert (await _order(world, ref.id)).state == "PENDING_CANCEL"
