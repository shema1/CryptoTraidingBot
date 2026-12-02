"""Запис fills (ТЗ §7.2, §11.2; T3.4): дедуплікація WS + REST, стан ордера від fill, ордери біржі, розбіжності,
конкурентні fills, повтор при взаємному блокуванні, дозавантаження з фейкової біржі й PnL з `fills`.

Справжня тестова БД (коміти в окремих транзакціях, як у проді) + `FakeExchangeAdapter` на межі біржі.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import ExecType, PositionProtection, PositionSide, Side, StopOrderType
from app.exchange.types import Fill as ExchangeFill
from app.trading.fills import (
    INGEST_ATTEMPTS,
    FillIngestError,
    FillMismatch,
    FillOutcome,
    backfill_fills,
    ingest_fill,
    load_fill_legs,
    record_fill,
)
from app.trading.models import Fill, Order, OrderEvent
from app.trading.order_state import (
    FillOverflow,
    NewOrder,
    OrderRef,
    begin_submission,
    create_order,
    record_exchange_order_id,
    transition_order,
)
from app.trading.pnl import fills_pnl
from tests.db.dbutil import make_engine
from tests.db.factories import make_account, make_bot, make_model
from tests.exchange.factories import FAKE_NOW_MS, OTHER_SYMBOL, SYMBOL, make_fake, market
from tests.permits import permit_for

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
HOST = "aa"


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


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> World:
    async with engine.begin() as conn:
        account = await make_account(conn)
        model = await make_model(conn)
        bot = await make_bot(conn, account, model_version=model)
    return World(sessions=async_sessionmaker(engine, expire_on_commit=False), engine=engine, account=account, bot=bot)


async def _order(world: World, *, side: str = "BUY", qty: str = "0.010", path: tuple[str, ...] = ("OPEN",)) -> OrderRef:
    """Ордер бота (ручний тестовий вхід Demo), доведений графом до останнього стану `path`. Id біржі — `ex-<id>`."""
    order = NewOrder(
        account_id=world.account,
        mode="demo",
        bot_id=world.bot,
        origin="MANUAL_TEST",
        symbol=SYMBOL,
        side=side,
        order_type="MARKET",
        reduce_only=False,
        qty=D(qty),
    )
    permit = permit_for(order)
    async with world.sessions() as session:
        ref = await create_order(session, order, host_id=HOST, permit=permit)
        await session.commit()
    ref = await begin_submission(world.sessions, ref, permit=permit)
    exchange_id = f"ex-{ref.id.hex}"
    async with world.sessions() as session:
        for state in path:
            first_fact = ref.state in ("SUBMITTING", "SUBMISSION_UNKNOWN") and state not in ("SUBMISSION_UNKNOWN",)
            ref = await transition_order(
                session,
                ref,
                state,
                source="LOCAL" if state in ("SUBMISSION_UNKNOWN", "PENDING_CANCEL", "REJECTED") else "REST",
                exchange_order_id=exchange_id if first_fact and state != "REJECTED" else None,
                reject_code="NOT_FOUND" if state == "REJECTED" else None,
            )
        await session.commit()
    return ref


def _fill(ref: OrderRef | None, **overrides: Any) -> ExchangeFill:
    fields: dict[str, Any] = {
        "exec_id": f"e-{uuid.uuid4().hex}",
        "symbol": SYMBOL,
        "exchange_order_id": f"ex-{ref.id.hex}" if ref is not None else f"ex-{uuid.uuid4().hex}",
        "client_order_id": None if ref is None else ref.client_order_id,
        "side": Side.BUY,
        "price": D("60000"),
        "qty": D("0.010"),
        "fee": D("0.33"),
        "fee_currency": "USDT",
        "is_maker": False,
        "exec_type": ExecType.TRADE,
        "ts_ms": FAKE_NOW_MS,
    }
    fields.update(overrides)
    return ExchangeFill(**fields)


async def _row(world: World, order_id: uuid.UUID) -> Any:
    async with world.engine.connect() as conn:
        return (
            await conn.execute(
                select(Order.state, Order.qty, Order.filled_qty, Order.exchange_order_id, Order.version).where(
                    Order.id == order_id
                )
            )
        ).one()


async def _events(world: World, order_id: uuid.UUID) -> list[tuple[str, str]]:
    async with world.engine.connect() as conn:
        rows = await conn.execute(
            select(OrderEvent.to_state, OrderEvent.source)
            .where(OrderEvent.order_id == order_id)
            .order_by(OrderEvent.id)
        )
        return [(row.to_state, row.source) for row in rows]


async def _fill_count(world: World, **where: Any) -> int:
    async with world.engine.connect() as conn:
        query = select(func.count()).select_from(Fill)
        for key, value in where.items():
            query = query.where(getattr(Fill, key) == value)
        return int((await conn.execute(query)).scalar_one())


# ================================================================ дедуплікація


async def test_same_fill_from_ws_and_rest_is_one_row(world: World) -> None:
    """Готово, коли (T3.4): дубль fill з WS і REST → один запис, кеш і стан — один раз."""
    ref = await _order(world)
    fill = _fill(ref)
    first = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="WS")
    second = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="REST")
    assert (first.outcome, second.outcome) == (FillOutcome.RECORDED, FillOutcome.DUPLICATE)
    assert (first.order_id, second.order_id, second.order_state) == (ref.id, ref.id, "FILLED")
    assert await _fill_count(world, exec_id=fill.exec_id) == 1
    row = await _row(world, ref.id)
    assert (row.state, row.filled_qty) == ("FILLED", D("0.010"))
    assert await _events(world, ref.id) == [
        ("CREATED", "LOCAL"),
        ("SUBMITTING", "LOCAL"),
        ("OPEN", "REST"),
        ("FILLED", "WS"),
    ]


async def test_same_exec_id_with_other_content_is_a_mismatch(world: World) -> None:
    ref = await _order(world, qty="0.020")
    fill = _fill(ref)
    await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="WS")
    changed = fill.model_copy(update={"price": D("60001")})
    with capture_logs() as logs, pytest.raises(FillMismatch, match="exec_id"):
        await ingest_fill(world.sessions, account_id=world.account, fill=changed, source="REST")
    assert any(log["event"] == "fill_mismatch" and log["log_level"] == "critical" for log in logs)
    assert any(log["event"] == "fill_ingest_failed" for log in logs)
    row = await _row(world, ref.id)
    assert (row.state, row.filled_qty) == ("PARTIALLY_FILLED", D("0.010"))


# ================================================================ стан ордера від fill


async def test_partial_fills_accumulate_then_fill(world: World) -> None:
    ref = await _order(world, qty="0.030")
    for n, qty in enumerate(("0.010", "0.015", "0.005")):
        await ingest_fill(
            world.sessions, account_id=world.account, fill=_fill(ref, qty=D(qty), ts_ms=FAKE_NOW_MS + n), source="WS"
        )
    row = await _row(world, ref.id)
    assert (row.state, row.qty, row.filled_qty) == ("FILLED", D("0.030"), D("0.030"))
    assert [state for state, _ in await _events(world, ref.id)][-2:] == ["PARTIALLY_FILLED", "FILLED"]


async def test_fill_before_ack_moves_submitting_through_open(world: World) -> None:
    """WS-fill прийшов раніше за відповідь `place_order`: `SUBMITTING → OPEN → FILLED`, id біржі — з fill."""
    ref = await _order(world, path=())
    assert ref.state == "SUBMITTING"
    fill = _fill(ref)
    result = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="WS")
    assert result.order_state == "FILLED"
    row = await _row(world, ref.id)
    assert (row.state, row.exchange_order_id) == ("FILLED", fill.exchange_order_id)
    assert await _events(world, ref.id) == [
        ("CREATED", "LOCAL"),
        ("SUBMITTING", "LOCAL"),
        ("OPEN", "WS"),
        ("FILLED", "WS"),
    ]


async def test_fill_resolves_submission_unknown_with_exchange_id(world: World) -> None:
    ref = await _order(world, path=("SUBMISSION_UNKNOWN",))
    fill = _fill(ref, qty=D("0.004"))
    result = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="REST")
    row = await _row(world, ref.id)
    assert (result.order_state, row.state, row.exchange_order_id) == (
        "PARTIALLY_FILLED",
        "PARTIALLY_FILLED",
        fill.exchange_order_id,
    )


async def test_fill_during_pending_cancel_is_a_legal_fill(world: World) -> None:
    ref = await _order(world, path=("OPEN", "PENDING_CANCEL"))
    await ingest_fill(world.sessions, account_id=world.account, fill=_fill(ref), source="WS")
    assert (await _row(world, ref.id)).state == "FILLED"


async def test_late_fill_of_a_canceled_partial_keeps_the_terminal_state(world: World) -> None:
    ref = await _order(world, qty="0.020", path=("OPEN", "PARTIALLY_FILLED", "CANCELED"))
    with capture_logs() as logs:
        result = await ingest_fill(world.sessions, account_id=world.account, fill=_fill(ref), source="REST")
    row = await _row(world, ref.id)
    assert (result.outcome, row.state, row.filled_qty) == (FillOutcome.RECORDED, "CANCELED", D("0.010"))
    assert result.contradicts_order_state is False
    assert not any(log["log_level"] == "critical" for log in logs)


async def test_fill_of_a_rejected_order_is_recorded_and_critical(world: World) -> None:
    """«Не знайдено → REJECTED», а ордер виконався: fill пишеться (PnL і позиція — лише з fills), стан не міняється,
    CRITICAL — далі звірка (T0.4, T4.4)."""
    ref = await _order(world, path=("SUBMISSION_UNKNOWN", "REJECTED"))
    fill = _fill(ref)
    with capture_logs() as logs:
        result = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="REST")
    row = await _row(world, ref.id)
    assert (result.outcome, result.order_state, row.state, row.filled_qty) == (
        FillOutcome.RECORDED,
        "REJECTED",
        "REJECTED",
        D("0.010"),
    )
    assert [log["order_state"] for log in logs if log["event"] == "fill_contradicts_order_state"] == ["REJECTED"]
    assert result.contradicts_order_state is True


async def test_fill_after_seen_on_exchange_resolves_submission_unknown(world: World) -> None:
    """Рев'ю T3.4 (блокер): розв'язання вже записало id біржі (`record_exchange_order_id`), ордер лишився в
    `SUBMISSION_UNKNOWN` (статус невідомий / ескалація / гонка з WS). Fill цього ордера записується і переводить його
    в `FILLED` — раніше перехід падав на «exchange_order_id обов'язковий», і fill губився."""
    ref = await _order(world, path=("SUBMISSION_UNKNOWN",))
    async with world.sessions() as session:
        ref = await record_exchange_order_id(session, ref, f"ex-{ref.id.hex}")
        await session.commit()
    result = await ingest_fill(world.sessions, account_id=world.account, fill=_fill(ref), source="WS")
    row = await _row(world, ref.id)
    assert (result.outcome, result.contradicts_order_state) == (FillOutcome.RECORDED, False)
    assert (row.state, row.filled_qty, row.exchange_order_id) == ("FILLED", D("0.010"), f"ex-{ref.id.hex}")
    assert (await _events(world, ref.id))[-1] == ("FILLED", "WS")


async def test_fill_that_completes_a_canceled_order_is_a_contradiction(world: World) -> None:
    """Біржа сказала «скасовано», а fills дають повну кількість: стан не змінюється, але це CRITICAL і звірка."""
    ref = await _order(world, path=("OPEN", "CANCELED"))
    with capture_logs() as logs:
        result = await ingest_fill(world.sessions, account_id=world.account, fill=_fill(ref), source="REST")
    assert (result.order_state, result.contradicts_order_state) == ("CANCELED", True)
    assert [log["order_state"] for log in logs if log["event"] == "fill_contradicts_order_state"] == ["CANCELED"]


async def test_fills_beyond_order_qty_are_refused_and_nothing_is_written(world: World) -> None:
    ref = await _order(world, qty="0.010")
    await ingest_fill(world.sessions, account_id=world.account, fill=_fill(ref, qty=D("0.006")), source="WS")
    with capture_logs() as logs, pytest.raises(FillOverflow):
        await ingest_fill(world.sessions, account_id=world.account, fill=_fill(ref, qty=D("0.006")), source="WS")
    assert any(log["event"] == "fill_overflow" and log["log_level"] == "critical" for log in logs)
    assert await _fill_count(world, order_id=ref.id) == 1
    assert (await _row(world, ref.id)).filled_qty == D("0.006")


# ================================================================ ордер біржі й невідомі ордери


async def test_exchange_created_order_is_imported_and_its_qty_grows(world: World) -> None:
    """Спрацювання SL позиції: біржа створила ордер без `clientOrderId` — ордер `EXCHANGE` бота символу, `FILLED`;
    наступний fill того самого ордера збільшує його `qty` (тригер дозволяє лише для `EXCHANGE`)."""
    sl_order = f"ex-sl-{uuid.uuid4().hex}"
    first = _fill(None, exchange_order_id=sl_order, side=Side.SELL, qty=D("0.006"))
    second = _fill(None, exchange_order_id=sl_order, side=Side.SELL, qty=D("0.004"), ts_ms=FAKE_NOW_MS + 1)
    result = await ingest_fill(world.sessions, account_id=world.account, fill=first, source="WS")
    await ingest_fill(world.sessions, account_id=world.account, fill=second, source="WS")
    assert result.order_id is not None
    async with world.engine.connect() as conn:
        row = (
            await conn.execute(
                select(
                    Order.origin,
                    Order.bot_id,
                    Order.client_order_id,
                    Order.state,
                    Order.qty,
                    Order.filled_qty,
                    Order.reduce_only,
                    Order.order_type,
                ).where(Order.id == result.order_id)
            )
        ).one()
    assert tuple(row) == ("EXCHANGE", world.bot, None, "FILLED", D("0.010"), D("0.010"), False, "MARKET")
    assert await _events(world, result.order_id) == [("FILLED", "WS")]


@pytest.mark.parametrize(
    ("stop_order_type", "expected"),
    [(StopOrderType.STOP_LOSS, "STOP_LOSS"), (StopOrderType.TAKE_PROFIT, "TAKE_PROFIT"), (None, None)],
    ids=["sl", "tp", "none"],
)
async def test_exchange_order_import_keeps_the_stop_order_type_of_its_first_fill(
    world: World, stop_order_type: StopOrderType | None, expected: str | None
) -> None:
    """Тип умовного ордера біржі (`stopOrderType` виконання) — у `payload` події імпорту: за ним цикл бота відрізняє
    спрацювання SL від TP і від ручного закриття (slippage, T5.3 3/3). Окремої колонки немає."""
    fill = _fill(None, side=Side.SELL, stop_order_type=stop_order_type)
    result = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="WS")
    async with world.engine.connect() as conn:
        payload = (
            await conn.execute(select(OrderEvent.payload).where(OrderEvent.order_id == result.order_id))
        ).scalar_one()
    assert payload == {"exec_id": fill.exec_id, "exec_type": "TRADE", "stop_order_type": expected}


async def test_liquidation_fill_is_imported_as_reduce_only(world: World) -> None:
    fill = _fill(None, exec_type=ExecType.BUST_TRADE, side=Side.SELL, is_maker=True)
    result = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="REST")
    async with world.engine.connect() as conn:
        row = (
            await conn.execute(
                select(Order.reduce_only, Order.order_type, Order.price).where(Order.id == result.order_id)
            )
        ).one()
    assert tuple(row) == (True, "LIMIT", fill.price)


async def test_fill_of_an_unknown_order_with_client_id_is_not_written(world: World) -> None:
    """Ручний ордер чи ордер іншого комп'ютера: fill не пишеться, CRITICAL — рішення за звіркою (ТЗ §11.4)."""
    fill = _fill(None, client_order_id="manual-123")
    with capture_logs() as logs:
        result = await ingest_fill(world.sessions, account_id=world.account, fill=fill, source="WS")
    assert (result.outcome, result.order_id) == (FillOutcome.UNKNOWN_ORDER, None)
    assert any(log["event"] == "fill_unknown_order" and log["log_level"] == "critical" for log in logs)
    assert await _fill_count(world, exec_id=fill.exec_id) == 0


@pytest.mark.parametrize(
    ("overrides", "problem"),
    [
        ({"side": Side.SELL}, "сторона"),
        ({"symbol": OTHER_SYMBOL}, "символ"),
        ({"exchange_order_id": "ex-other"}, "id ордера біржі"),
    ],
)
async def test_fill_that_contradicts_its_order_is_refused(
    world: World, overrides: dict[str, Any], problem: str
) -> None:
    ref = await _order(world)
    with pytest.raises(FillMismatch, match=problem):
        await ingest_fill(world.sessions, account_id=world.account, fill=_fill(ref, **overrides), source="WS")
    assert (await _row(world, ref.id)).filled_qty == D(0)


async def test_fill_matched_to_an_order_of_another_account_is_refused(world: World) -> None:
    ref = await _order(world)
    async with world.engine.begin() as conn:
        other = await make_account(conn)
    fill = _fill(ref, exchange_order_id="ex-unseen")
    with pytest.raises(FillMismatch, match="іншого акаунта"):
        await ingest_fill(world.sessions, account_id=other, fill=fill, source="WS")


async def test_bad_input_is_refused_before_any_write(world: World) -> None:
    async with world.sessions() as session:
        with pytest.raises(ValueError, match="WS/REST"):
            await record_fill(session, account_id=world.account, fill=_fill(None), source="LOCAL")
        with pytest.raises(LookupError, match="акаунта"):
            await record_fill(session, account_id=uuid.uuid4(), fill=_fill(None), source="WS")


# ================================================================ конкурентність і повтори


async def _wait_until_blocked(observer: Any, pid: int) -> None:
    for _ in range(2_000):
        await observer.execute(text("SELECT pg_stat_clear_snapshot()"))
        waiting = await observer.scalar(
            text("SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = :pid"), {"pid": pid}
        )
        if waiting:
            return
    pytest.fail(f"сесія {pid} так і не стала чекати на блокування")


async def test_concurrent_fills_of_one_order_are_both_counted(world: World) -> None:
    """WS і REST одночасно пишуть різні fills одного ордера: другий чекає на блокування рядка ордера й бачить перший
    (READ COMMITTED), тож кеш — сума обох, а не «останній переміг»."""
    ref = await _order(world, qty="0.030")
    async with world.sessions() as first, world.engine.connect() as observer:
        await record_fill(first, account_id=world.account, fill=_fill(ref, qty=D("0.010")), source="WS")
        second_session = world.sessions()
        pid = (await second_session.execute(text("SELECT pg_backend_pid()"))).scalar_one()

        async def second() -> None:
            async with second_session:  # транзакція вже почалась запитом pid
                await record_fill(
                    second_session,
                    account_id=world.account,
                    fill=_fill(ref, qty=D("0.015"), ts_ms=FAKE_NOW_MS + 1),
                    source="REST",
                )
                await second_session.commit()

        task = asyncio.create_task(second())
        await _wait_until_blocked(observer, pid)
        await first.commit()
        await task
    row = await _row(world, ref.id)
    assert (row.state, row.filled_qty) == ("PARTIALLY_FILLED", D("0.025"))


class _Deadlock(Exception):
    sqlstate = "40P01"


class _FlakySessions:
    """Фабрика сесій, у якій перші `fail` транзакцій падають з deadlock на першому запиті (межа БД, не ядро)."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], fail: int) -> None:
        self._sessions = sessions
        self.fail = fail
        self.opened = 0

    def __call__(self) -> AsyncSession:
        session = self._sessions()
        self.opened += 1
        if self.opened <= self.fail:
            original = session.execute

            async def execute(*args: Any, **kwargs: Any) -> Any:
                raise DBAPIError("SELECT", {}, _Deadlock("deadlock detected"))

            session.execute = execute  # type: ignore[method-assign]
            _ = original
        return session


async def test_concurrent_import_of_one_exchange_order_retries_on_unique_violation(world: World) -> None:
    """Два fills нового ордера біржі (без `clientOrderId`) одночасно з WS і REST: обидва не бачать ордера, обидва
    імпортують; другий чекає на унікальному індексі `(account_id, exchange_order_id)`, після коміту першого отримує
    23505, повторює транзакцію і пише свій fill у вже імпортований ордер — один ордер, два fills, кеш — сума."""
    sl_order = f"ex-sl-{uuid.uuid4().hex}"
    first_fill = _fill(None, exchange_order_id=sl_order, side=Side.SELL, qty=D("0.006"))
    second_fill = _fill(None, exchange_order_id=sl_order, side=Side.SELL, qty=D("0.004"), ts_ms=FAKE_NOW_MS + 1)
    async with world.sessions() as first, world.engine.connect() as observer:
        await record_fill(first, account_id=world.account, fill=first_fill, source="WS")
        task = asyncio.create_task(
            ingest_fill(world.sessions, account_id=world.account, fill=second_fill, source="REST")
        )
        for _ in range(2_000):
            await observer.execute(text("SELECT pg_stat_clear_snapshot()"))
            waiting = await observer.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                    " AND datname = current_database() AND pid <> pg_backend_pid()"
                )
            )
            if waiting:
                break
        else:
            pytest.fail("друга транзакція так і не стала чекати на унікальному індексі")
        with capture_logs() as logs:
            await first.commit()
            result = await task
    assert result.outcome is FillOutcome.RECORDED
    assert [log["sqlstate"] for log in logs if log["event"] == "fill_ingest_retry"] == ["23505"]
    async with world.engine.connect() as conn:
        orders = (
            await conn.execute(select(Order.id, Order.qty, Order.filled_qty).where(Order.exchange_order_id == sl_order))
        ).all()
    assert [(row.qty, row.filled_qty) for row in orders] == [(D("0.010"), D("0.010"))]
    assert await _fill_count(world, order_id=orders[0].id) == 2


async def test_deadlock_is_retried_then_succeeds(world: World) -> None:
    ref = await _order(world)
    flaky = _FlakySessions(world.sessions, fail=INGEST_ATTEMPTS - 1)
    with capture_logs() as logs:
        result = await ingest_fill(flaky, account_id=world.account, fill=_fill(ref), source="WS")  # type: ignore[arg-type]
    assert (result.outcome, flaky.opened) == (FillOutcome.RECORDED, INGEST_ATTEMPTS)
    assert [log["attempt"] for log in logs if log["event"] == "fill_ingest_retry"] == [1, 2]


async def test_deadlock_on_every_attempt_is_critical(world: World) -> None:
    ref = await _order(world)
    flaky = _FlakySessions(world.sessions, fail=INGEST_ATTEMPTS)
    with capture_logs() as logs, pytest.raises(DBAPIError):
        await ingest_fill(flaky, account_id=world.account, fill=_fill(ref), source="WS")  # type: ignore[arg-type]
    assert flaky.opened == INGEST_ATTEMPTS
    assert any(log["event"] == "fill_ingest_failed" and log["log_level"] == "critical" for log in logs)


# ================================================================ дозавантаження і PnL


async def test_backfill_from_the_exchange_and_pnl_matches_the_hand_calculation(
    world: World, fake_clock: FakeClock
) -> None:
    """Вхід ботом, SL позиції спрацьовує на біржі (ордер біржі), дозавантаження з REST двічі: другий раз — лише дублі.
    PnL з `fills` = ручний розрахунок: (59000 − 60000) × 0.010 = −10; комісії (60000 + 59000) × 0.010 × 0.00055."""
    fake = make_fake()
    ref = await _order(world, path=())
    ack = await fake.place_order(
        market(Side.BUY, "0.010", client_order_id=ref.client_order_id), priority=RequestPriority.RECONCILE
    )
    async with world.sessions() as session:
        await transition_order(session, ref, "OPEN", source="REST", exchange_order_id=ack.exchange_order_id)
        await session.commit()
    await fake.set_position_protection(
        PositionProtection(symbol=SYMBOL, position_side=PositionSide.LONG, stop_loss=D("59000"))
    )
    fake_clock.advance(60_000)
    fake.set_price(SYMBOL, last=D("59000"), mark=D("59000"))  # SL спрацював: біржа закрила позицію своїм ордером
    calls: list[int] = []

    result = await backfill_fills(
        world.sessions, fake, account_id=world.account, start_ms=0, on_recorded=lambda: calls.append(1)
    )
    again = await backfill_fills(
        world.sessions, fake, account_id=world.account, start_ms=0, on_recorded=lambda: calls.append(1)
    )
    assert (result.recorded, result.duplicates, result.unknown_orders) == (2, 0, 0)
    assert (again.recorded, again.duplicates) == (0, 2)
    assert result.last_ts_ms == FAKE_NOW_MS + 60_000
    assert calls == [1]
    assert [call.priority for call in fake.calls_to("fetch_executions")] == [RequestPriority.RECONCILE] * 2
    assert (await _row(world, ref.id)).state == "FILLED"

    async with world.sessions() as session:
        legs = await load_fill_legs(session, account_id=world.account, symbol=SYMBOL)
    pnl = fills_pnl(legs)
    fees = (D("60000") + D("59000")) * D("0.010") * D("0.00055")
    assert (pnl.side, pnl.realized_pnl, pnl.fees) == (None, D("-10.000"), fees)
    assert pnl.net_pnl() == D("-10.000") - fees
    async with world.sessions() as session:
        later = await load_fill_legs(session, account_id=world.account, symbol=SYMBOL, start_ms=FAKE_NOW_MS + 1)
        earlier = await load_fill_legs(session, account_id=world.account, symbol=SYMBOL, end_ms=FAKE_NOW_MS + 1)
    assert [leg.side for leg in later] == ["SELL"]
    assert [leg.side for leg in earlier] == ["BUY"]


async def test_backfill_records_the_rest_and_reports_the_failed(world: World) -> None:
    """Один зіпсований fill не зупиняє запис інших; після всіх — `FillIngestError` з його `exec_id`."""
    fake = make_fake()
    good = await _order(world)
    bad = await _order(world)
    good_fill = _fill(good)
    bad_fill = _fill(bad, side=Side.SELL)  # «біржа» віддає fill з іншою стороною, ніж в ордера

    async def executions(**_kwargs: Any) -> list[ExchangeFill]:
        return [bad_fill, good_fill]

    fake.fetch_executions = executions  # type: ignore[method-assign]
    with pytest.raises(FillIngestError) as raised:
        await backfill_fills(world.sessions, fake, account_id=world.account, start_ms=0)
    assert raised.value.failed == (bad_fill.exec_id,)
    assert raised.value.earliest_ts_ms == bad_fill.ts_ms
    assert await _fill_count(world, exec_id=good_fill.exec_id) == 1


async def test_backfill_counts_fills_that_contradict_their_order(world: World) -> None:
    """T3.5: дозавантаження теж повідомляє про fill, що суперечить стану ордера (ордер у `REJECTED` виконався) —
    супервізор акаунта переводить акаунт у звірку, як для WS-події (рішення 0031 п. 7)."""
    fake = make_fake()
    rejected = await _order(world, path=("SUBMISSION_UNKNOWN", "REJECTED"))
    fine = await _order(world)
    fills = [_fill(rejected), _fill(fine)]

    async def executions(**_kwargs: Any) -> list[ExchangeFill]:
        return fills

    fake.fetch_executions = executions  # type: ignore[method-assign]
    result = await backfill_fills(world.sessions, fake, account_id=world.account, start_ms=0)
    assert (result.recorded, result.contradictions) == (2, 1)


async def test_backfill_reports_each_new_fill_to_the_caller(world: World) -> None:
    """T3.5: кожен записаний fill дозавантаження — викликачу (PPM символу, T4.3), дублі — ні."""
    fake = make_fake()
    ref = await _order(world)
    fill = _fill(ref)

    async def executions(**_kwargs: Any) -> list[ExchangeFill]:
        return [fill, fill]

    fake.fetch_executions = executions  # type: ignore[method-assign]
    seen: list[tuple[str, FillOutcome]] = []
    await backfill_fills(
        world.sessions,
        fake,
        account_id=world.account,
        start_ms=0,
        on_result=lambda item, result: seen.append((item.exec_id, result.outcome)),
    )
    assert seen == [(fill.exec_id, FillOutcome.RECORDED)]


async def test_backfill_reports_each_unknown_order_fill_to_the_caller(world: World) -> None:
    """T4.4: fill з нашим `clientOrderId` без ордера в БД не пишеться — викликач (стартова звірка) отримує його, щоб
    знайти й імпортувати ордер-сироту; записані fills у `on_unknown` не потрапляють."""
    fake = make_fake()
    ref = await _order(world)
    known = _fill(ref)
    orphan = _fill(None, client_order_id="tbaa" + uuid.uuid4().hex)

    async def executions(**_kwargs: Any) -> list[ExchangeFill]:
        return [known, orphan]

    fake.fetch_executions = executions  # type: ignore[method-assign]
    unknown: list[str] = []
    result = await backfill_fills(
        world.sessions, fake, account_id=world.account, start_ms=0, on_unknown=lambda item: unknown.append(item.exec_id)
    )
    assert (result.recorded, result.unknown_orders) == (1, 1)
    assert unknown == [orphan.exec_id]
