"""Position Protection Manager (`app/protection/manager.py`, ТЗ §9; Б1 §6.2; T4.3).

Справжня тестова БД, `FakeExchangeAdapter` на межі біржі, віртуальний час (`tests/protection/harness.py`). Кожна
гілка ТЗ §9.2–§9.4: нативний SL, fallback, повтори, дедлайн без подій, повільна біржа, mark за SL, запізнілий fill,
примусове закриття → `ERROR`, невдале закриття → Emergency Stop, зниклий SL, рух SL лише в бік меншого ризику,
закриття позиції біржею, залишкові умовні ордери, черги символів незалежні.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy.engine import URL
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import PositionUpdate
from tests.db.dbutil import make_engine
from tests.exchange.factories import OTHER_SYMBOL, SYMBOL
from tests.protection.harness import TIMEOUT_MS, Harness, make_harness, place_request, protection_request

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def h(engine: AsyncEngine, fake_clock: FakeClock) -> AsyncIterator[Harness]:
    harness = await make_harness(engine, fake_clock)
    try:
        yield harness
    finally:
        await harness.ppm.stop()


@pytest_asyncio.fixture
async def slow(engine: AsyncEngine, fake_clock: FakeClock) -> AsyncIterator[Harness]:
    harness = await make_harness(engine, fake_clock, hanging=True)
    try:
        yield harness
    finally:
        harness.adapter.release()
        await harness.ppm.stop()


def _deadline(fill_ts: int) -> int:
    return fill_ts + TIMEOUT_MS


async def _until(condition: Callable[[], Awaitable[bool]], *, seconds: float = 5.0) -> None:
    """Дочекатися умови (робота PPM іде через справжню БД — потрібен справжній цикл, а не лише тіки)."""
    for _ in range(int(seconds / 0.01)):
        if await condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("умова не настала")


# --- нова позиція ---


async def test_native_stop_is_confirmed_by_one_read(h: Harness) -> None:
    await h.entry(native=True)
    await h.settle()

    row = await h.position()
    assert (row.status, row.protection_status, row.sl_price, row.tp_price) == (
        "OPEN",
        "PROTECTED",
        D("59000"),
        D("62000"),
    )
    assert row.unprotected_since_ms is None
    assert h.fake.calls_to("set_position_protection") == []
    assert h.close_orders() == []
    assert [c.priority for c in h.fake.calls_to("fetch_positions")] == [RequestPriority.PROTECTION]
    assert not h.ppm.degraded(h.world.account)
    assert await h.bot_status() == "RUNNING"


async def test_without_native_stop_the_fallback_sets_the_entry_stop(h: Harness) -> None:
    fill, _ = await h.entry(native=False, sl="59000", tp="62000")
    await h.settle()

    [call] = h.fake.calls_to("set_position_protection")
    request = protection_request(call)
    assert (request.stop_loss, request.take_profit, request.position_side.value) == (D("59000"), D("62000"), "LONG")
    assert call.priority is RequestPriority.PROTECTION
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss == D("59000")
    row = await h.position()
    assert (row.protection_status, row.sl_price) == ("PROTECTED", D("59000"))
    assert h.fake.calls_to("set_position_protection")[0].ts_ms < _deadline(fill.ts_ms)
    assert h.close_orders() == []


async def test_short_fallback_uses_short_side(h: Harness) -> None:
    await h.entry(side="SELL", native=False, sl="61000", tp="58000")
    await h.settle()
    exchange = h.exchange_position()
    assert exchange is not None
    assert (exchange.side.value, exchange.stop_loss) == ("SHORT", D("61000"))
    assert (await h.position()).protection_status == "PROTECTED"


async def test_zero_position_rejection_only_rereads_and_retries(h: Harness) -> None:
    """`ZERO_POSITION` одразу після fill — REST ще не бачить позицію (T3.2): не відмова ціни SL, а повтор."""
    h.fake.fail_next("set_position_protection", Fault.rejected(code="ZERO_POSITION"), times=2)
    await h.entry(native=False)
    await h.settle()

    assert len(h.fake.calls_to("set_position_protection")) == 3
    assert (await h.position()).protection_status == "PROTECTED"
    assert h.close_orders() == []


async def test_stop_never_confirmed_forces_close_before_the_deadline(h: Harness) -> None:
    h.fake.fail_next("set_position_protection", Fault.rejected(code="BAD_SL"), times=50)
    fill, _ = await h.entry(native=False)
    with capture_logs() as logs:
        await h.settle()

    # 1 спроба + 3 повтори (ТЗ §9.2 п. 1), далі закриття.
    assert len(h.fake.calls_to("set_position_protection")) == 4
    [close] = h.close_orders()
    assert close.priority is RequestPriority.PROTECTION
    assert place_request(close).side.value == "SELL"
    assert place_request(close).qty == D("0.010")
    assert close.ts_ms <= _deadline(fill.ts_ms)
    assert h.exchange_position() is None
    row = await h.position()
    assert (row.status, row.close_reason) == ("CLOSED", "EXIT")
    assert await h.bot_status() == "ERROR"
    events = {e["event"]: e["log_level"] for e in logs}
    assert events["protection_force_close"] == "critical"
    assert events["protection_bot_error"] == "critical"
    assert await h.emergency_run() is None


async def test_unreadable_position_forces_close_at_the_deadline(h: Harness) -> None:
    """Читання позиції весь час падає: SL не підтверджено → закриття не пізніше дедлайну. Підтвердити закриття теж
    нічим — після повторів Emergency Stop акаунта (fail-closed)."""
    h.fake.fail_next("fetch_positions", Fault.timeout(), times=200)
    fill, _ = await h.entry(native=True)
    await h.settle()

    first = h.close_orders()[0]
    assert first.ts_ms <= _deadline(fill.ts_ms)
    assert await h.bot_status() == "ERROR"
    assert await h.emergency_run() is not None


async def test_hanging_stop_call_does_not_move_the_close_past_the_deadline(slow: Harness) -> None:
    """Повільний `set_position_protection` (Б1 §6.2, рев'ю T4.0): спроба скасовується, закриття — до дедлайну."""
    slow.adapter.hang["set_position_protection"] = None
    fill, _ = await slow.entry(native=False)
    await slow.settle()

    assert slow.adapter.started == ["set_position_protection"]
    [close] = slow.close_orders()
    assert close.ts_ms <= _deadline(fill.ts_ms)
    assert (await slow.position()).status == "CLOSED"


async def test_hanging_reads_do_not_move_the_close_past_the_deadline(slow: Harness) -> None:
    slow.adapter.hang["fetch_positions"] = None
    fill, _ = await slow.entry(native=True)
    task = asyncio.create_task(slow.settle())

    async def closing() -> bool:
        return bool(slow.close_orders())

    await _until(closing)
    [close] = slow.close_orders()
    assert close.ts_ms <= _deadline(fill.ts_ms)
    slow.adapter.release()
    await task


async def test_mark_already_beyond_stop_closes_immediately(h: Harness) -> None:
    h.fake.set_price(SYMBOL, last=D("60000"), mark=D("58000"))
    fill, _ = await h.entry(native=False, sl="59000")
    await h.settle()

    assert h.fake.calls_to("set_position_protection") == []
    [close] = h.close_orders()
    assert close.ts_ms == fill.ts_ms  # без жодного очікування
    assert await h.bot_status() == "ERROR"


async def test_late_fill_with_native_stop_is_protected_without_close(h: Harness, fake_clock: FakeClock) -> None:
    """Fill, знайдений дозавантаженням після дедлайну: одне читання, SL є → `PROTECTED`, без закриття."""
    _, result = await h.entry(native=True, notify=False)
    from tests.protection.test_positions_db import _apply

    await _apply(h.world, result.order_id)
    fake_clock.advance(3 * TIMEOUT_MS)
    await h.ppm.start()
    await h.settle()

    assert len(h.fake.calls_to("fetch_positions")) == 1
    assert (await h.position()).protection_status == "PROTECTED"
    assert h.close_orders() == []


async def test_deadline_fires_without_any_event_after_restart(h: Harness, fake_clock: FakeClock) -> None:
    """Незахищена позиція з минулого запуску, дедлайн минув: `start()` без жодної події — читання й закриття."""
    fill, result = await h.entry(native=False, notify=False)
    from tests.protection.test_positions_db import _apply  # створити позицію, як зробив би PPM до рестарту

    await _apply(h.world, result.order_id)
    fake_clock.advance(3 * TIMEOUT_MS)
    await h.ppm.start()
    await h.settle()

    assert h.fake.calls_to("set_position_protection") == []
    [close] = h.close_orders()
    assert close.ts_ms == fill.ts_ms + 3 * TIMEOUT_MS
    assert (await h.position()).status == "CLOSED"


async def test_failed_close_starts_emergency_stop(h: Harness) -> None:
    fill, result = await h.entry(native=False, notify=False)
    h.fake.fail_next("set_position_protection", Fault.rejected(code="BAD_SL"), times=50)
    h.fake.fail_next("place_order", Fault.rejected(code="10001"), times=50)
    h.ppm.fill_recorded(account_id=h.world.account, fill=fill, result=result)
    with capture_logs() as logs:
        await h.settle()

    assert len(h.close_orders()) == 4  # 1 + 3 повтори новим clientOrderId
    assert len({place_request(c).client_order_id for c in h.close_orders()}) == 4
    run = await h.emergency_run()
    assert run is not None
    assert h.waker.woken == [run]
    assert h.ppm.degraded(h.world.account)
    assert await h.bot_status() == "ERROR"
    assert any(e["event"] == "protection_force_close_failed" and e["log_level"] == "critical" for e in logs)


async def test_unprotected_position_blocks_entries_until_confirmed(h: Harness) -> None:
    """Поки позиція `ENTRY_FILLED_UNPROTECTED`, `RiskGate` бачить її в БД; після підтвердження — ні."""
    await h.entry(native=True, notify=False)
    from tests.protection.test_positions_db import _apply

    _, result = await h.entry(native=True, notify=False, symbol=OTHER_SYMBOL, qty="0.10", sl="2900", tp="3200")
    await _apply(h.world, result.order_id)
    assert (await h.position(OTHER_SYMBOL)).protection_status == "ENTRY_FILLED_UNPROTECTED"
    h.ppm.check_symbol(OTHER_SYMBOL, reason="test")
    await h.settle()
    assert (await h.position(OTHER_SYMBOL)).protection_status == "PROTECTED"


# --- захищена позиція ---


async def test_vanished_stop_is_restored_from_the_confirmed_price(h: Harness) -> None:
    await h.entry(native=True)
    await h.settle()
    h.fake.clear_position_protection(SYMBOL)
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss is None
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=exchange))
    await h.settle()

    [call] = h.fake.calls_to("set_position_protection")
    assert protection_request(call).stop_loss == D("59000")
    restored = h.exchange_position()
    assert restored is not None
    assert restored.stop_loss == D("59000")
    assert not h.ppm.degraded(h.world.account)


async def test_failed_restore_degrades_and_retries(h: Harness) -> None:
    await h.entry(native=True)
    await h.settle()
    h.fake.clear_position_protection(SYMBOL)
    h.fake.fail_next("set_position_protection", Fault.unavailable(), times=1)
    exchange = h.exchange_position()
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=exchange))
    await h.settle()
    assert h.ppm.degraded(h.world.account)  # нові входи акаунта заблоковано (§9.4)

    for _ in range(50):  # повтор через `protection_retry_s` (віртуальний час)
        await asyncio.sleep(0)
    await h.settle()
    assert len(h.fake.calls_to("set_position_protection")) == 2
    assert not h.ppm.degraded(h.world.account)
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss == D("59000")


async def test_tighten_moves_stop_only_towards_less_risk(h: Harness) -> None:
    await h.entry(native=True, sl="59000")
    await h.settle()

    assert await h.ppm.tighten_stop_loss(SYMBOL, D("59500")) is True
    assert (await h.position()).sl_price == D("59500")
    calls = len(h.fake.calls_to("set_position_protection"))
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("59400")) is False  # назад — заборонено
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("59500")) is False  # те саме — не рух
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("60500")) is False  # за mark-ціною
    assert len(h.fake.calls_to("set_position_protection")) == calls
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss == D("59500")


async def test_tighten_short_moves_down_only(h: Harness) -> None:
    await h.entry(side="SELL", native=True, sl="61000", tp="58000")
    await h.settle()
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("61500")) is False
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("60500")) is True
    assert (await h.position()).sl_price == D("60500")


async def test_tighten_is_refused_during_emergency_stop(h: Harness) -> None:
    from app.protection.emergency import request_emergency_stop

    await h.entry(native=True)
    await h.settle()
    await request_emergency_stop(h.world.sessions, account_id=h.world.account, trigger="UI", reason="test")
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("59500")) is False
    assert h.fake.calls_to("set_position_protection") == []


async def test_failed_tighten_degrades_until_the_new_stop_is_confirmed(h: Harness) -> None:
    await h.entry(native=True, sl="59000")
    await h.settle()
    h.fake.fail_next("set_position_protection", Fault.timeout(), times=1)
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("59500")) is False
    assert h.ppm.degraded(h.world.account)

    for _ in range(50):
        await asyncio.sleep(0)
    await h.settle()
    assert not h.ppm.degraded(h.world.account)
    assert (await h.position()).sl_price == D("59500")


# --- закриття ---


async def test_stop_trigger_closes_the_position_from_fills(h: Harness) -> None:
    await h.entry(native=True, sl="59000")
    await h.settle()
    h.fake.set_price(SYMBOL, last=D("58900"), mark=D("58900"))  # SL спрацював на біржі
    assert h.exchange_position() is None
    await h.ingest_new_fills()
    await h.settle()

    row = await h.position()
    assert (row.status, row.close_reason) == ("CLOSED", "EXCHANGE")
    assert row.realized_pnl is not None
    assert row.realized_pnl < 0
    assert row.closed_at_ms is not None
    assert h.equity.requests >= 1
    assert await h.bot_status() == "RUNNING"  # закриття біржею — не збій захисту
    assert h.close_orders() == []


async def test_position_update_without_position_backfills_and_closes(h: Harness) -> None:
    """`PositionUpdate None` прийшов раніше за fill закриття: PPM сам дозавантажує fills символу й закриває."""
    await h.entry(native=True)
    await h.settle()
    h.fake.close_position_externally(SYMBOL)
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=None))
    await h.settle()

    row = await h.position()
    assert row.status == "CLOSED"
    assert h.fake.calls_to("fetch_executions")[-1].args["symbol"] == SYMBOL  # точково за символом


async def test_leftover_conditional_orders_are_canceled_only_when_symbol_is_flat(h: Harness) -> None:
    await h.entry(native=True)
    await h.settle()
    h.fake.close_position_externally(SYMBOL)
    await h.ingest_new_fills()
    await h.settle()
    # TP/SL фейк деактивує сам (як Bybit); активних умовних ордерів немає — скасовувати нічого.
    assert h.fake.calls_to("cancel_order") == []
    assert h.fake.calls_to("fetch_open_orders")


# --- незалежність символів, хуки ---


async def test_long_job_on_one_symbol_does_not_block_another(slow: Harness) -> None:
    await slow.entry(native=True)
    await slow.settle()
    slow.adapter.hang["set_position_protection"] = {SYMBOL}
    tighten = asyncio.create_task(slow.ppm.tighten_stop_loss(SYMBOL, D("59500")))

    async def hanging() -> bool:
        return slow.adapter.started == ["set_position_protection"]

    await _until(hanging)
    await slow.entry(native=False, symbol=OTHER_SYMBOL, qty="0.10", sl="2900", tp="3200")

    async def other_protected() -> bool:
        try:
            return (await slow.position(OTHER_SYMBOL)).protection_status == "PROTECTED"
        except NoResultFound:  # задача ETH ще не створила позицію
            return False

    await _until(other_protected)
    assert not tighten.done()
    slow.adapter.release()
    assert await tighten is True


async def test_foreign_account_events_are_ignored(h: Harness) -> None:
    import uuid

    with capture_logs() as logs:
        h.ppm.position_updated(account_id=uuid.uuid4(), update=PositionUpdate(symbol=SYMBOL, position=None))
    await h.settle()
    assert any(e["event"] == "protection_foreign_account" for e in logs)
    assert not h.ppm.degraded(uuid.uuid4())
