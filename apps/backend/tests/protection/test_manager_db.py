"""Position Protection Manager (`app/protection/manager.py`, ТЗ §9; Б1 §6.2; T4.3).

Справжня тестова БД, `FakeExchangeAdapter` на межі біржі, віртуальний час (`tests/protection/harness.py`). Кожна
гілка ТЗ §9.2–§9.4: нативний SL, fallback, повтори, дедлайн без подій, повільна біржа, mark за SL, запізнілий fill,
примусове закриття → `ERROR`, невдале закриття → Emergency Stop, зниклий SL, застарілий кадр без SL (T4.10),
рух SL лише в бік меншого ризику, закриття позиції біржею, залишкові умовні ордери, черги символів незалежні.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy.engine import URL
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    FillUpdate,
    OrderType,
    PlaceOrderRequest,
    PositionProtection,
    PositionSide,
    PositionUpdate,
    Side,
    new_client_order_id,
)
from app.exchange.types import Position as ExchangePosition
from app.protection.manager import _STOP_RECHECK, STOP_RECHECK_MS, _CheckJob
from app.trading.fills import ingest_fill
from app.trading.order_state import begin_submission
from tests.db.dbutil import make_engine
from tests.db.factories import make_bot, make_model
from tests.exchange.factories import FAKE_NOW_MS, OTHER_SYMBOL, SYMBOL
from tests.protection.harness import TIMEOUT_MS, Harness, make_harness, place_request, protection_request
from tests.protection.world import created_order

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


# --- нагляд воркера символу (T5.1, частина 3/3) ---


async def test_a_dead_worker_calls_the_hook_and_is_restarted(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Воркер символу, що завершився не через `stop()`: CRITICAL, хук нагляду акаунта (блок входів) і новий воркер
    тієї самої черги з паузою, що росте (`_retry`). `stop()` хук не кличе."""
    died: list[str] = []
    harness = await make_harness(engine, fake_clock, on_worker_died=died.append)
    try:
        await harness.entry(native=True)
        await harness.settle()
        state = harness.ppm._symbols[SYMBOL]
        worker = state.task
        assert worker is not None
        with capture_logs() as logs:
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
            await asyncio.sleep(0)
        assert died == [SYMBOL]
        assert [e["log_level"] for e in logs if e["event"] == "protection_worker_died"] == ["critical"]

        async def restarted() -> bool:
            return state.task is not None and state.task is not worker

        await _until(restarted)
        harness.ppm.check_symbol(SYMBOL, reason="test")
        await harness.settle()
        assert (await harness.position()).protection_status == "PROTECTED"
    finally:
        await harness.ppm.stop()
    assert died == [SYMBOL]


async def test_a_failing_worker_hook_is_logged(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    def broken(symbol: str) -> None:
        raise RuntimeError("hook bug")

    harness = await make_harness(engine, fake_clock, on_worker_died=broken)
    try:
        harness.ppm.check_symbol(SYMBOL, reason="test")
        worker = harness.ppm._symbols[SYMBOL].task
        assert worker is not None
        with capture_logs() as logs:
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
            await asyncio.sleep(0)
        assert [e["log_level"] for e in logs if e["event"] == "protection_worker_hook_failed"] == ["critical"]
    finally:
        await harness.ppm.stop()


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

    async def restored() -> bool:  # повтор через `protection_retry_s` (віртуальний час)
        return not h.ppm.degraded(h.world.account)

    await _until(restored)
    await h.settle()
    assert len(h.fake.calls_to("set_position_protection")) == 2
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss == D("59000")


# --- кадр без SL для захищеної позиції: рішення — за свіжим REST-читанням (T4.10, рішення 0072) ---


@dataclass(frozen=True)
class _Side:
    order: str
    sl: str
    tp: str
    beyond: str  # mark-ціна за стопом
    tighter: str  # SL, ближчий до ціни
    opposite: PositionSide


_LONG = _Side("BUY", "59000", "62000", "58500", "59500", PositionSide.SHORT)
_SHORT = _Side("SELL", "61000", "58000", "61500", "60500", PositionSide.LONG)
_both_sides = pytest.mark.parametrize("side", [_LONG, _SHORT], ids=["long", "short"])


async def _protected(h: Harness, side: _Side) -> ExchangePosition:
    """Захищена позиція з нативним SL; повертає її поточний знімок."""
    await h.entry(side=side.order, native=True, sl=side.sl, tp=side.tp)
    await h.settle()
    assert (await h.position()).protection_status == "PROTECTED"
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss == D(side.sl)
    return exchange


def _send_frame(h: Harness, snapshot: ExchangePosition, *, mark: str = "60000") -> None:
    """Кадр WS без SL (знято до постановки SL або після його зникнення)."""
    frame = snapshot.model_copy(update={"stop_loss": None, "take_profit": None, "mark_price": D(mark)})
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=frame))


async def _settle_recheck(h: Harness) -> None:
    """Черга порожня, і відкладена перевірка символу (якщо була) теж відпрацювала. Перевірки, що планують одна одну
    без кінця, — помилка, а не зависання тесту."""

    async def done() -> bool:
        await asyncio.wait_for(h.settle(), timeout=10)
        recheck = h.ppm._symbols[SYMBOL].recheck
        return (recheck is None or recheck.done()) and h.ppm._symbols[SYMBOL].queue.empty()

    await _until(done)
    await asyncio.wait_for(h.settle(), timeout=10)


def _logged(logs: Sequence[Mapping[str, Any]], *names: str) -> list[str]:
    return [e["event"] for e in logs if e["event"] in names]


def _criticals(logs: Sequence[Mapping[str, Any]]) -> list[str]:
    return [e["event"] for e in logs if e["log_level"] == "critical"]


def _stop(h: Harness) -> Decimal | None:
    exchange = h.exchange_position()
    assert exchange is not None
    return exchange.stop_loss


@_both_sides
@pytest.mark.parametrize("beyond", [False, True], ids=["mark_ok", "frame_mark_beyond"])
async def test_stale_frame_without_stop_changes_nothing(h: Harness, side: _Side, beyond: bool) -> None:
    """Кадр знято до постановки SL, а оброблено після підтвердження: ні CRITICAL, ні блоку входів, ні другої
    постановки, ні закриття за mark-ціною старого кадру."""
    snapshot = await _protected(h, side)
    with capture_logs() as logs:
        _send_frame(h, snapshot, mark=side.beyond if beyond else "60000")
        await _settle_recheck(h)

    # `degraded` змінює лише `_degrade`, і кожен вхід у деградацію пише `protection_degraded`.
    assert _logged(logs, "protection_degraded") == []
    assert _criticals(logs) == []
    assert not h.ppm.degraded(h.world.account)
    assert h.fake.calls_to("set_position_protection") == []
    assert h.close_orders() == []
    assert await h.bot_status() == "RUNNING"
    row = await h.position()
    assert (row.status, row.protection_status, row.sl_price) == ("OPEN", "PROTECTED", D(side.sl))
    checks = [e for e in logs if e["event"] == "protection_frame_without_stop"]
    assert [(e["log_level"], e["outcome"]) for e in checks] == [("info", "stop_present")] * 2


@_both_sides
async def test_real_vanished_stop_is_critical_once_and_restored(h: Harness, side: _Side) -> None:
    """Справжнє зникнення: один CRITICAL, SL — з `positions.sl_price`. Дубль того самого кадру після відновлення
    другого CRITICAL не дає."""
    snapshot = await _protected(h, side)
    h.fake.clear_position_protection(SYMBOL)
    with capture_logs() as logs:
        _send_frame(h, snapshot)
        await h.settle()
        assert _stop(h) == D(side.sl)
        _send_frame(h, snapshot)
        await _settle_recheck(h)

    assert _criticals(logs) == ["protection_degraded"]
    assert _logged(logs, "protection_degraded", "protection_recovered") == [
        "protection_degraded",
        "protection_recovered",
    ]
    [call] = h.fake.calls_to("set_position_protection")
    assert protection_request(call).stop_loss == D(side.sl)
    assert _stop(h) == D(side.sl)
    assert not h.ppm.degraded(h.world.account)
    assert h.close_orders() == []


@_both_sides
async def test_vanished_stop_with_fresh_mark_beyond_closes(h: Harness, side: _Side) -> None:
    """SL зник, mark кадру ще нормальна, а свіжа вже за стопом: одне закриття одразу, без спроби поставити SL."""
    snapshot = await _protected(h, side)
    h.fake.clear_position_protection(SYMBOL)
    h.fake.set_price(SYMBOL, last=D(side.beyond), mark=D(side.beyond))
    _send_frame(h, snapshot)
    await _settle_recheck(h)

    assert len(h.close_orders()) == 1
    assert h.fake.calls_to("set_position_protection") == []
    assert (await h.position()).status == "CLOSED"
    assert await h.bot_status() == "ERROR"


@_both_sides
async def test_vanished_stop_with_only_frame_mark_beyond_is_restored(h: Harness, side: _Side) -> None:
    """SL зник, mark кадру за стопом, але ціна вже повернулась: SL відновлено, позицію не закрито."""
    snapshot = await _protected(h, side)
    h.fake.clear_position_protection(SYMBOL)
    _send_frame(h, snapshot, mark=side.beyond)
    await _settle_recheck(h)

    assert h.close_orders() == []
    assert _stop(h) == D(side.sl)
    assert await h.bot_status() == "RUNNING"
    assert not h.ppm.degraded(h.world.account)


@_both_sides
async def test_vanished_stop_is_found_when_rest_lags_behind_the_frame(slow: Harness, side: _Side) -> None:
    """REST ще показує SL, якого вже немає: одна відкладена перевірка знаходить це без звірки, не пізніше
    `protection_timeout_s` від кадру."""
    snapshot = await _protected(slow, side)
    slow.fake.clear_position_protection(SYMBOL)
    slow.adapter.lagging_reads = [snapshot]
    sent_at = slow.clock.now_ms()
    with capture_logs() as logs:
        _send_frame(slow, snapshot)
        await _settle_recheck(slow)

    [call] = slow.fake.calls_to("set_position_protection")
    assert protection_request(call).stop_loss == D(side.sl)
    assert STOP_RECHECK_MS <= call.ts_ms - sent_at <= TIMEOUT_MS
    assert _criticals(logs) == ["protection_degraded"]
    assert _stop(slow) == D(side.sl)
    assert not slow.ppm.degraded(slow.world.account)
    assert slow.reconciles == []


@pytest.mark.parametrize("planned_first", [True, False], ids=["earlier_exists", "earlier_replaces"])
async def test_an_earlier_check_does_not_swallow_the_stop_recheck(slow: Harness, planned_first: bool) -> None:
    """На символ — одна відкладена перевірка, раніша заміняє пізнішу. Раніша (250 мс після дозавантаження) читає
    REST, який ще відстає, тож перевірка SL через `STOP_RECHECK_MS` від кадру все одно має відбутися."""
    snapshot = await _protected(slow, _LONG)
    slow.fake.clear_position_protection(SYMBOL)
    slow.adapter.lagging_reads = [snapshot, snapshot]
    released = asyncio.Event()
    slow.sleep.held = {250: released, STOP_RECHECK_MS: released}
    sent_at = slow.clock.now_ms()
    if planned_first:
        slow.ppm._schedule_check(SYMBOL, "backfill_recorded", delay_ms=250)
    _send_frame(slow, snapshot)
    await slow.settle()
    if not planned_first:
        slow.ppm._schedule_check(SYMBOL, "backfill_recorded", delay_ms=250)
    released.set()

    async def restored() -> bool:
        return _stop(slow) is not None

    await _until(restored)
    await _settle_recheck(slow)
    [call] = slow.fake.calls_to("set_position_protection")
    assert STOP_RECHECK_MS <= call.ts_ms - sent_at <= TIMEOUT_MS
    assert slow.reconciles == []


async def test_stop_recheck_survives_a_failed_read(slow: Harness) -> None:
    """Перше читання не вдалося (деградація й повтор через 250 мс), повтор прочитав REST, який ще відстає: деградацію
    знято, але перевірка SL через `STOP_RECHECK_MS` від кадру не губиться."""
    snapshot = await _protected(slow, _LONG)
    slow.fake.clear_position_protection(SYMBOL)
    slow.fake.fail_next("fetch_positions", Fault.timeout())
    slow.adapter.lagging_reads = [snapshot]
    sent_at = slow.clock.now_ms()
    with capture_logs() as logs:
        _send_frame(slow, snapshot)

        async def restored() -> bool:
            return _stop(slow) is not None

        await _until(restored)
        await _settle_recheck(slow)

    [call] = slow.fake.calls_to("set_position_protection")
    assert STOP_RECHECK_MS <= call.ts_ms - sent_at <= TIMEOUT_MS
    reasons = [e["reason"] for e in logs if e["event"] == "protection_degraded"]
    assert reasons == ["position_unreadable", "stop_loss_missing"]
    assert not slow.ppm.degraded(slow.world.account)
    assert slow.reconciles == []


async def test_stop_recheck_works_for_the_next_position_of_the_symbol(slow: Harness, fake_clock: FakeClock) -> None:
    """Перша позиція закрилась між кадром і читанням, тож її повторна перевірка не знадобилась. Для наступної позиції
    символу кадр без SL знову планує свою."""
    first = await _protected(slow, _LONG)
    slow.fake.close_position_externally(SYMBOL)
    await slow.ingest_new_fills(notify=False)  # fill закриття вже в БД: дозавантаження нової перевірки не планує
    _send_frame(slow, first)
    await _settle_recheck(slow)
    assert (await slow.position()).status == "CLOSED"

    fake_clock.advance(60_000)
    snapshot = await _protected(slow, _LONG)
    slow.fake.clear_position_protection(SYMBOL)
    slow.adapter.lagging_reads = [snapshot]
    sent_at = slow.clock.now_ms()
    _send_frame(slow, snapshot)
    await _settle_recheck(slow)

    [call] = slow.fake.calls_to("set_position_protection")
    assert STOP_RECHECK_MS <= call.ts_ms - sent_at <= TIMEOUT_MS
    assert _stop(slow) == D("59000")
    assert slow.reconciles == []


@_both_sides
async def test_stop_vanishing_soon_after_a_stale_frame_is_found(slow: Harness, side: _Side) -> None:
    """Застарілий кадр у T0; SL справді зникає у T0 + 1,9 с, приходить другий кадр, а REST ще відстає. Перевірка, що
    лишилася від першого кадру (T0 + 2 с), теж бачить старий SL — другий кадр має отримати свою повну паузу."""
    snapshot = await _protected(slow, side)
    released = asyncio.Event()
    slow.sleep.held = {STOP_RECHECK_MS: released}
    _send_frame(slow, snapshot)
    await slow.settle()
    slow.clock.advance(1_900)
    slow.fake.clear_position_protection(SYMBOL)
    slow.adapter.lagging_reads = [snapshot, snapshot]
    vanished_at = slow.clock.now_ms()
    with capture_logs() as logs:
        _send_frame(slow, snapshot)
        await slow.settle()
        released.set()
        await _settle_recheck(slow)

    [call] = slow.fake.calls_to("set_position_protection")
    assert protection_request(call).stop_loss == D(side.sl)
    assert STOP_RECHECK_MS <= call.ts_ms - vanished_at <= TIMEOUT_MS
    assert _criticals(logs) == ["protection_degraded"]
    assert _stop(slow) == D(side.sl)
    assert slow.ppm._symbols[SYMBOL].stop_recheck_ms is None
    assert slow.reconciles == []


async def test_an_old_recheck_does_not_settle_a_newer_frame(slow: Harness) -> None:
    """Повторна перевірка старого кадру вже стояла в черзі за новішим кадром, і REST ще відстає: пауза новішого кадру
    лишається чинною, навіть коли його відкладену перевірку заміняє раніша."""
    snapshot = await _protected(slow, _LONG)
    slow.fake.clear_position_protection(SYMBOL)
    slow.adapter.lagging_reads = [snapshot, snapshot, snapshot]
    released = asyncio.Event()
    slow.sleep.held = {250: released, STOP_RECHECK_MS: released}
    sent_at = slow.clock.now_ms()
    _send_frame(slow, snapshot)
    slow.ppm._enqueue(SYMBOL, _CheckJob(_STOP_RECHECK))
    await slow.settle()
    slow.ppm._schedule_check(SYMBOL, "backfill_recorded", delay_ms=250)
    released.set()
    await _settle_recheck(slow)

    [call] = slow.fake.calls_to("set_position_protection")
    assert STOP_RECHECK_MS <= call.ts_ms - sent_at <= TIMEOUT_MS
    assert slow.reconciles == []


async def test_next_position_does_not_inherit_the_stop_recheck(h: Harness) -> None:
    """Позиція закрилась між кадром і читанням; нова позиція символу відкрита ще до кінця паузи — чужої перевірки SL
    вона не отримує."""
    first = await _protected(h, _LONG)
    h.fake.close_position_externally(SYMBOL)
    await h.ingest_new_fills(notify=False)
    _send_frame(h, first)
    await _settle_recheck(h)
    assert (await h.position()).status == "CLOSED"
    assert h.ppm._symbols[SYMBOL].stop_recheck_ms is None

    h.clock.advance(100)
    await _protected(h, _LONG)
    with capture_logs() as logs:
        h.ppm.check_symbol(SYMBOL, reason="test")
        await _settle_recheck(h)
    assert _logged(logs, "protection_frame_without_stop") == []


@_both_sides
async def test_stop_recheck_pause_counts_from_the_frame(slow: Harness, side: _Side) -> None:
    """Перше читання тривало 1,5 с: до повторної перевірки лишається 0,5 с, а не повні 2 с."""
    snapshot = await _protected(slow, side)
    slow.fake.clear_position_protection(SYMBOL)
    slow.adapter.lagging_reads = [snapshot]
    slow.adapter.during_read = lambda: slow.clock.advance(1_500)
    sent_at = slow.clock.now_ms()
    _send_frame(slow, snapshot)
    await _settle_recheck(slow)

    [call] = slow.fake.calls_to("set_position_protection")
    assert call.ts_ms - sent_at == STOP_RECHECK_MS
    assert slow.sleep.slept.count(500) == 1


@_both_sides
async def test_frame_without_stop_and_a_loosened_stop_in_the_read(h: Harness, side: _Side) -> None:
    """Кадр без SL, а читання показує SL далі за підтверджений: діє наявна гілка — повернення до підтвердженого, не
    закриття."""
    snapshot = await _protected(h, side)
    looser = {"BUY": "57000", "SELL": "63000"}[side.order]
    await h.fake.set_position_protection(
        PositionProtection(symbol=SYMBOL, position_side=snapshot.side, stop_loss=D(looser))
    )
    with capture_logs() as logs:
        _send_frame(h, snapshot, mark=side.beyond)
        await _settle_recheck(h)

    assert [e["reason"] for e in logs if e["event"] == "protection_degraded"] == ["stop_loss_loosened"]
    _, restore = h.fake.calls_to("set_position_protection")  # перший виклик — саме віддалення
    assert protection_request(restore).stop_loss == D(side.sl)
    assert (await h.position()).sl_price == D(side.sl)
    assert _stop(h) == D(side.sl)
    assert h.close_orders() == []
    assert not h.ppm.degraded(h.world.account)


async def test_size_mismatch_does_not_lose_the_stop_recheck(slow: Harness) -> None:
    """Кадр без SL і розмір, що не збігається з fills: швидкі повтори розбіжності читають REST, який ще відстає, але
    зникнення SL усе одно знайдено за паузою кадру."""
    await _protected(slow, _LONG)
    slow.fake.place_external_order(
        symbol=SYMBOL, side=Side.BUY, qty=D("0.005"), price=D("60000"), client_order_id="manual-1"
    )
    slow.fake.fill_order(client_order_id="manual-1")
    snapshot = slow.exchange_position()
    assert snapshot is not None
    assert snapshot.qty == D("0.015")
    slow.fake.clear_position_protection(SYMBOL)
    # Повтори розбіжності — через 250, 750 і 1750 мс від кадру, усі до кінця паузи. Решта паузи після кожного читання
    # (2000, 1750, 1250 мс) довша за повтор, тож він її заміняє: у стенді вона не має закінчитися під час запиту до БД.
    slow.adapter.lagging_reads = [snapshot] * 4
    slow.sleep.held = dict.fromkeys((2_000, 1_750, 1_250), asyncio.Event())
    sent_at = slow.clock.now_ms()
    _send_frame(slow, snapshot)

    async def restored() -> bool:
        return _stop(slow) is not None

    await _until(restored)
    [call] = slow.fake.calls_to("set_position_protection")
    assert protection_request(call).stop_loss == D("59000")
    assert call.ts_ms - sent_at == STOP_RECHECK_MS
    assert slow.close_orders() == []


async def test_stop_recheck_survives_a_wall_clock_step_back(slow: Harness) -> None:
    """Системний годинник відступив на годину: повторна перевірка не чекає годину й не повторюється без кінця."""
    snapshot = await _protected(slow, _LONG)
    slow.fake.clear_position_protection(SYMBOL)
    slow.adapter.lagging_reads = [snapshot]
    slow.adapter.during_read = lambda: slow.clock.jump_wall(-3_600_000)
    started = slow.clock.monotonic_ms()
    reads = len(slow.fake.calls_to("fetch_positions"))
    _send_frame(slow, snapshot)
    await _settle_recheck(slow)
    assert _stop(slow) == D("59000")
    assert slow.clock.monotonic_ms() - started <= TIMEOUT_MS
    assert len(slow.fake.calls_to("fetch_positions")) == reads + 3  # кадр, повторна перевірка, підтвердження SL

    # SL на місці, а годинник відступив уже після планування: одна зайва перевірка, далі — тиша.
    released = asyncio.Event()
    slow.sleep.held = {STOP_RECHECK_MS: released}
    reads = len(slow.fake.calls_to("fetch_positions"))
    _send_frame(slow, snapshot)
    await slow.settle()
    slow.clock.jump_wall(-3_600_000)
    released.set()
    await _settle_recheck(slow)
    assert len(slow.fake.calls_to("fetch_positions")) == reads + 3
    assert slow.ppm._symbols[SYMBOL].stop_recheck_ms is None


async def test_several_stale_frames_give_one_deferred_check(h: Harness) -> None:
    snapshot = await _protected(h, _LONG)
    released = asyncio.Event()
    h.sleep.held = {STOP_RECHECK_MS: released}
    reads = len(h.fake.calls_to("fetch_positions"))
    for _ in range(4):
        _send_frame(h, snapshot)
    await h.settle()
    assert len(h.fake.calls_to("fetch_positions")) == reads + 4
    pending = [t for t in asyncio.all_tasks() if t.get_name() == f"ppm-recheck:{SYMBOL}" and not t.done()]
    assert len(pending) == 1

    released.set()
    await _settle_recheck(h)
    # Відкладена перевірка одна й нової за собою не планує.
    assert len(h.fake.calls_to("fetch_positions")) == reads + 5
    assert h.ppm._symbols[SYMBOL].recheck_due_ms is None
    assert h.fake.calls_to("set_position_protection") == []


@_both_sides
@pytest.mark.parametrize("vanished", [False, True], ids=["stop_present", "stop_vanished"])
@pytest.mark.parametrize("failure", ["timeout", "unavailable", "hang"])
async def test_unreadable_position_after_a_frame_without_stop(
    slow: Harness, side: _Side, vanished: bool, failure: str
) -> None:
    """Кадр без SL (ще й з mark за стопом), а REST не відповідає: деградація (входи заблоковано), але жодної сліпої
    постановки SL і жодного закриття. REST ожив — рішення за ним."""
    snapshot = await _protected(slow, side)
    if vanished:
        slow.fake.clear_position_protection(SYMBOL)
    if failure == "hang":
        slow.adapter.hang["fetch_positions"] = None
    else:
        fault = Fault.timeout() if failure == "timeout" else Fault.unavailable()
        slow.fake.fail_next("fetch_positions", fault, times=10_000)
    with capture_logs() as logs:
        _send_frame(slow, snapshot, mark=side.beyond)

        async def retried() -> bool:
            return slow.ppm._symbols[SYMBOL].streak >= 3

        await _until(retried)
        assert slow.ppm.degraded(slow.world.account)
        assert slow.fake.calls_to("set_position_protection") == []
        assert slow.close_orders() == []
        assert [e["reason"] for e in logs if e["event"] == "protection_degraded"] == ["position_unreadable"]

        slow.adapter.release()
        slow.fake.clear_faults()

        async def recovered() -> bool:
            return not slow.ppm.degraded(slow.world.account)

        await _until(recovered)
        await _settle_recheck(slow)

    assert _logged(logs, "protection_recovered") == ["protection_recovered"]
    assert len(slow.fake.calls_to("set_position_protection")) == int(vanished)
    assert _stop(slow) == D(side.sl)
    assert slow.close_orders() == []
    assert await slow.bot_status() == "RUNNING"


@_both_sides
async def test_stale_frame_does_not_loosen_a_manually_tightened_stop(h: Harness, side: _Side) -> None:
    """Після знятого кадру власник підтягнув SL на біржі: стоп не повертається до старого підтвердженого."""
    snapshot = await _protected(h, side)
    await h.fake.set_position_protection(
        PositionProtection(symbol=SYMBOL, position_side=snapshot.side, stop_loss=D(side.tighter))
    )
    _send_frame(h, snapshot)
    await _settle_recheck(h)

    assert _stop(h) == D(side.tighter)
    assert (await h.position()).sl_price == D(side.tighter)
    assert len(h.fake.calls_to("set_position_protection")) == 1  # лише ручна зміна
    assert not h.ppm.degraded(h.world.account)


@_both_sides
async def test_position_closed_between_the_frame_and_the_read(h: Harness, side: _Side) -> None:
    snapshot = await _protected(h, side)
    h.fake.close_position_externally(SYMBOL)
    _send_frame(h, snapshot, mark=side.beyond)
    await _settle_recheck(h)

    row = await h.position()
    assert row.status == "CLOSED"
    assert row.realized_pnl is not None
    assert h.fake.calls_to("set_position_protection") == []
    assert h.close_orders() == []
    assert await h.bot_status() == "RUNNING"
    assert not h.ppm.degraded(h.world.account)


@_both_sides
async def test_opposite_side_in_the_fresh_read_sends_nothing(slow: Harness, side: _Side) -> None:
    """Свіже читання показує протилежну сторону: наявна гілка — CRITICAL і звірка, без ордерів і постановки SL."""
    snapshot = await _protected(slow, side)
    slow.adapter.lagging_reads = [snapshot.model_copy(update={"side": side.opposite, "stop_loss": None})]
    with capture_logs() as logs:
        _send_frame(slow, snapshot, mark=side.beyond)
        await _settle_recheck(slow)

    assert [e["reason"] for e in logs if e["event"] == "protection_degraded"] == ["side_mismatch"]
    assert slow.reconciles == ["position_side_mismatch"]
    assert slow.fake.calls_to("set_position_protection") == []
    assert slow.close_orders() == []
    assert await slow.bot_status() == "RUNNING"
    assert not slow.ppm.degraded(slow.world.account)  # наступне читання знову показує свою сторону і SL


@_both_sides
async def test_stale_frame_during_emergency_stop_sends_no_close(h: Harness, side: _Side) -> None:
    from app.protection.emergency import request_emergency_stop

    snapshot = await _protected(h, side)
    await request_emergency_stop(h.world.sessions, account_id=h.world.account, trigger="UI", reason="test")
    _send_frame(h, snapshot, mark=side.beyond)
    await _settle_recheck(h)
    assert h.close_orders() == []
    assert h.fake.calls_to("set_position_protection") == []
    assert await h.bot_status() == "RUNNING"


async def test_frame_without_stop_after_a_failed_close_sends_no_new_close(h: Harness) -> None:
    """Закриття вже не вдалося й запущено Emergency Stop: нові кадри без SL нових закриттів PPM не дають."""
    snapshot = await _protected(h, _LONG)
    h.fake.clear_position_protection(SYMBOL)
    h.fake.set_price(SYMBOL, last=D("58500"), mark=D("58500"))
    h.fake.fail_next("place_order", Fault.rejected(code="10001"), times=50)
    _send_frame(h, snapshot)
    await h.settle()
    assert len(h.close_orders()) == 4
    assert await h.emergency_run() is not None

    reads = len(h.fake.calls_to("fetch_positions"))
    _send_frame(h, snapshot, mark="58500")
    _send_frame(h, snapshot, mark="58500")

    async def checked() -> bool:
        return len(h.fake.calls_to("fetch_positions")) >= reads + 3

    await _until(checked)
    assert len(h.close_orders()) == 4
    assert h.ppm.degraded(h.world.account)


@_both_sides
async def test_fallback_stop_is_set_once_with_real_stream_frames(h: Harness, side: _Side) -> None:
    """Наскрізно через потік фейку: вхід без нативного SL → fill і кадр позиції без SL; PPM ставить SL рівно раз."""
    positions: list[ExchangePosition | None] = []

    async def pump() -> None:
        async for event in h.fake.subscribe_private_stream():
            if isinstance(event, FillUpdate):
                result = await ingest_fill(h.world.sessions, account_id=h.world.account, fill=event.fill, source="WS")
                h.ppm.fill_recorded(account_id=h.world.account, fill=event.fill, result=result)
            elif isinstance(event, PositionUpdate):
                positions.append(event.position)
                h.ppm.position_updated(account_id=h.world.account, update=event)

    task = asyncio.create_task(pump())
    try:

        async def subscribed() -> bool:
            return h.fake.stream_subscribers == 1

        await _until(subscribed)
        ref, permit = await created_order(
            h.world, side=side.order, qty="0.010", reduce_only=False, sl=side.sl, tp=side.tp
        )
        ref = await begin_submission(h.world.sessions, ref, permit=permit)
        assert ref.client_order_id is not None
        with capture_logs() as logs:
            await h.fake.place_order(
                PlaceOrderRequest(
                    symbol=SYMBOL,
                    client_order_id=ref.client_order_id,
                    side=Side(side.order),
                    order_type=OrderType.MARKET,
                    qty=D("0.010"),
                    reduce_only=False,
                ),
                priority=RequestPriority.RECONCILE,
            )

            async def both_frames() -> bool:  # кадр fill (без SL) і кадр постановки SL
                return len(positions) >= 2

            await _until(both_frames)
            await _settle_recheck(h)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    assert [None if p is None else p.stop_loss for p in positions] == [None, D(side.sl)]
    [call] = h.fake.calls_to("set_position_protection")
    assert protection_request(call).stop_loss == D(side.sl)
    assert _criticals(logs) == []
    assert "protection_frame_without_stop" in [e["event"] for e in logs]
    assert (await h.position()).protection_status == "PROTECTED"
    assert h.close_orders() == []


async def test_leaving_the_degraded_state_is_logged_once(h: Harness) -> None:
    """`protection_recovered` знімає сповіщення `protection_degraded` (T5.6): рівно раз і лише після деградації."""
    with capture_logs() as logs:
        await h.entry(native=True, sl="59000")
        await h.settle()
    assert [e for e in logs if e["event"] == "protection_recovered"] == []

    with capture_logs() as logs:
        h.fake.fail_next("set_position_protection", Fault.timeout(), times=1)
        assert await h.ppm.tighten_stop_loss(SYMBOL, D("59500")) is False

        async def confirmed() -> bool:
            return not h.ppm.degraded(h.world.account)

        await _until(confirmed)
        await h.settle()
    events = [e["event"] for e in logs if e["event"] in ("protection_degraded", "protection_recovered")]
    assert events == ["protection_degraded", "protection_recovered"]
    [recovered] = [e for e in logs if e["event"] == "protection_recovered"]
    assert (recovered["account_id"], recovered["symbol"]) == (str(h.world.account), SYMBOL)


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

    async def confirmed() -> bool:
        return not h.ppm.degraded(h.world.account)

    await _until(confirmed)
    await h.settle()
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
    """Примусове закриття BTC зависло на відправці (черга лімітера, мережа) — нова позиція ETH захищається, не чекаючи
    (Б1 §6.2, рев'ю T4.0)."""
    fill, result = await slow.entry(native=False, notify=False)
    slow.fake.fail_next("set_position_protection", Fault.rejected(code="BAD_SL"), times=4)
    slow.adapter.hang["place_order"] = {SYMBOL}
    slow.ppm.fill_recorded(account_id=slow.world.account, fill=fill, result=result)

    async def closing() -> bool:
        return slow.adapter.started == ["place_order"]

    await _until(closing)
    async with slow.world.engine.begin() as conn:
        model = await make_model(conn)
        eth_bot = await make_bot(conn, slow.world.account, model_version=model, symbol=OTHER_SYMBOL)
    await slow.entry(native=False, symbol=OTHER_SYMBOL, qty="0.10", sl="2900", tp="3200", bot=eth_bot)

    async def other_protected() -> bool:
        try:
            return (await slow.position(OTHER_SYMBOL)).protection_status == "PROTECTED"
        except NoResultFound:  # задача ETH ще не створила позицію
            return False

    await _until(other_protected)
    assert (await slow.position()).status == "OPEN"  # BTC ще закривається
    slow.adapter.release()
    await slow.settle()
    assert (await slow.position()).status == "CLOSED"


async def test_foreign_account_events_are_ignored(h: Harness) -> None:
    import uuid

    with capture_logs() as logs:
        h.ppm.position_updated(account_id=uuid.uuid4(), update=PositionUpdate(symbol=SYMBOL, position=None))
    await h.settle()
    assert any(e["event"] == "protection_foreign_account" for e in logs)
    assert not h.ppm.degraded(uuid.uuid4())


# --- рев'ю T4.3: блокери й важливі зауваження ---


async def test_late_fill_with_realistic_read_latency_is_not_closed(slow: Harness, fake_clock: FakeClock) -> None:
    """Дедлайн уже минув (рестарт / запізнілий fill), читання позиції триває ~300 мс: повний бюджет читання —
    нативний SL підтверджено, примусового закриття немає (блокер 3 рев'ю)."""
    from tests.protection.test_positions_db import _apply

    _, result = await slow.entry(native=True, notify=False)
    await _apply(slow.world, result.order_id)
    slow.adapter.read_latency_ticks = 30
    fake_clock.advance(3 * TIMEOUT_MS)
    await slow.ppm.start()
    await slow.settle()

    assert (await slow.position()).protection_status == "PROTECTED"
    assert slow.close_orders() == []
    assert await slow.bot_status() == "RUNNING"


async def test_fresh_fill_with_read_latency_is_protected_by_native_stop(slow: Harness) -> None:
    slow.adapter.read_latency_ticks = 30
    await slow.entry(native=True)
    await slow.settle()
    assert (await slow.position()).protection_status == "PROTECTED"
    assert slow.close_orders() == []


async def test_entry_fill_without_position_is_adopted_at_start(h: Harness) -> None:
    """Fill входу записано, а позицію — ні (рестарт між транзакціями): `start()` створює позицію й захищає її
    (блокер 2 рев'ю)."""
    fill, _ = await h.entry(native=False, notify=False)
    await h.ppm.start()
    await h.settle()

    row = await h.position()
    assert (row.status, row.protection_status) == ("OPEN", "PROTECTED")
    [call] = h.fake.calls_to("set_position_protection")
    assert call.ts_ms <= _deadline(fill.ts_ms)


async def test_failed_job_is_retried_and_the_position_still_protected(h: Harness) -> None:
    """Збій БД у задачі fill: CRITICAL, повторна перевірка символу через `SL_BACKOFF_MS` створює позицію й ставить
    SL до дедлайну (блокер 1 рев'ю)."""
    fill, result = await h.entry(native=False, notify=False)
    h.flaky.fail_next(1)
    with capture_logs() as logs:
        h.ppm.fill_recorded(account_id=h.world.account, fill=fill, result=result)

        async def protected() -> bool:
            try:
                return (await h.position()).protection_status == "PROTECTED"
            except NoResultFound:
                return False

        await _until(protected)
        await h.settle()
    assert any(e["event"] == "protection_job_failed" and e["log_level"] == "critical" for e in logs)
    assert h.reconciles == ["protection_job_failed"]
    assert h.fake.calls_to("set_position_protection")[0].ts_ms <= _deadline(fill.ts_ms)
    assert h.close_orders() == []
    assert not h.ppm.degraded(h.world.account)


async def test_failed_backfill_never_finalizes_a_flip(h: Harness) -> None:
    """Виходи за fills більші за входи, а дозавантаження впало: позиція лишається `OPEN`,
    не `FLIPPED` (зауваження 6)."""
    from tests.protection.test_positions_db import _apply
    from tests.protection.world import exchange_fill, open_order, record

    entry = await open_order(h.world, side="BUY", qty="0.010")
    opened = await record(h.world, exchange_fill(entry, side="BUY", qty="0.004"))
    await _apply(h.world, opened.order_id)
    exit_order = await open_order(h.world, side="SELL", qty="0.010", reduce_only=True)
    closing_fill = exchange_fill(exit_order, side="SELL", qty="0.010", ts=FAKE_NOW_MS + 10)
    closing = await record(h.world, closing_fill)
    h.fake.fail_next("fetch_executions", Fault.unavailable(), times=5)
    h.ppm.fill_recorded(account_id=h.world.account, fill=closing_fill, result=closing)
    await h.settle()

    row = await h.position()
    assert row.status == "OPEN"
    assert row.close_reason is None


async def test_stop_behind_the_confirmed_one_is_not_recorded_and_is_restored(h: Harness) -> None:
    """Застарілий кадр чи ручне віддалення: SL біржі далі за підтверджений — `positions.sl_price` не регресує, SL
    повертається до підтвердженого (зауваження 9)."""
    await h.entry(native=True, sl="59000")
    await h.settle()
    assert await h.ppm.tighten_stop_loss(SYMBOL, D("59500")) is True
    exchange = h.exchange_position()
    assert exchange is not None
    stale = exchange.model_copy(update={"stop_loss": D("59000")})
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=stale))
    await h.settle()

    assert (await h.position()).sl_price == D("59500")
    restored = h.exchange_position()
    assert restored is not None
    assert restored.stop_loss == D("59500")
    assert not h.ppm.degraded(h.world.account)


async def test_rejected_take_profit_does_not_block_the_stop(h: Harness) -> None:
    """Біржа відхилила `trading-stop` (напр. ціна вже пройшла TP): наступна спроба — лише SL (зауваження 11)."""
    fill, result = await h.entry(native=False, notify=False)
    h.fake.fail_next("set_position_protection", Fault.rejected(code="TP_INVALID"))
    h.ppm.fill_recorded(account_id=h.world.account, fill=fill, result=result)
    await h.settle()

    first, second = h.fake.calls_to("set_position_protection")
    assert protection_request(first).take_profit == D("62000")
    assert protection_request(second).take_profit is None
    assert (await h.position()).protection_status == "PROTECTED"


async def test_after_failed_close_the_manager_keeps_trying_the_stop(h: Harness) -> None:
    """Закриття не вдалося → Emergency Stop; далі PPM лише ставить SL і досягає `PROTECTED` (зауваження 8)."""
    fill, result = await h.entry(native=False, notify=False)
    h.fake.fail_next("set_position_protection", Fault.rejected(code="BAD_SL"), times=4)
    h.fake.fail_next("place_order", Fault.rejected(code="10001"), times=4)
    h.ppm.fill_recorded(account_id=h.world.account, fill=fill, result=result)

    async def protected() -> bool:
        try:
            return (await h.position()).protection_status == "PROTECTED"
        except NoResultFound:  # задача fill ще не створила позицію
            return False

    await _until(protected, seconds=15)
    await h.settle()
    assert await h.emergency_run() is not None
    assert len(h.close_orders()) == 4  # після Emergency Stop нових закриттів PPM не відправляє
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.stop_loss == D("59000")


async def test_late_close_fill_of_a_force_closed_position_is_not_critical(h: Harness) -> None:
    """Fill закриття приходить з WS після того, як PPM уже закрив позицію дозавантаженням: штатно, без CRITICAL
    (зауваження 12)."""
    from app.trading.fills import FillOutcome, FillResult

    h.fake.fail_next("set_position_protection", Fault.rejected(code="BAD_SL"), times=50)
    await h.entry(native=False)
    await h.settle()
    assert (await h.position()).status == "CLOSED"
    close_fill = next(
        f
        for f in await h.fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0)
        if f.client_order_id == place_request(h.close_orders()[0]).client_order_id
    )
    async with h.world.sessions() as session:
        from sqlalchemy import select

        from app.trading.models import Order

        order_id = (
            await session.execute(select(Order.id).where(Order.client_order_id == close_fill.client_order_id))
        ).scalar_one()
    with capture_logs() as logs:
        h.ppm.fill_recorded(
            account_id=h.world.account,
            fill=close_fill,
            result=FillResult(
                outcome=FillOutcome.RECORDED, exec_id=close_fill.exec_id, order_id=order_id, order_state="FILLED"
            ),
        )
        await h.settle()
    assert not [e for e in logs if e["log_level"] == "critical"]
    assert any(e["event"] == "fill_of_closed_position" for e in logs)


async def test_stop_resolves_queued_tighten_waiters(slow: Harness) -> None:
    await slow.entry(native=True)
    await slow.settle()
    slow.adapter.hang["set_position_protection"] = {SYMBOL}
    first = asyncio.create_task(slow.ppm.tighten_stop_loss(SYMBOL, D("59500")))
    second = asyncio.create_task(slow.ppm.tighten_stop_loss(SYMBOL, D("59600")))

    async def hanging() -> bool:
        return bool(slow.adapter.started)

    await _until(hanging)
    await slow.ppm.stop()
    assert await first is False
    assert await second is False


# --- друге рев'ю T4.3 ---


async def test_single_opposite_side_read_does_not_stop_the_timer(slow: Harness) -> None:
    """Одне читання з протилежною стороною (застарілий стан) — опитування триває, SL ставиться (рев'ю 2, п. 1)."""
    slow.adapter.flip_side_reads = 1
    await slow.entry(native=False)
    await slow.settle()
    assert (await slow.position()).protection_status == "PROTECTED"
    assert slow.close_orders() == []


async def test_persistent_opposite_side_sends_no_close_and_asks_reconcile(slow: Harness) -> None:
    slow.adapter.flip_side_reads = 10_000
    await slow.entry(native=False)
    await slow.settle()
    assert slow.close_orders() == []
    assert "position_side_mismatch" in slow.reconciles
    assert slow.ppm.degraded(slow.world.account)


async def test_repeated_job_failures_back_off_and_reconcile_once(h: Harness) -> None:
    """Збій БД кілька разів поспіль: пауза повтору росте, тригер звірки — один на серію (рев'ю 2, п. 2)."""
    fill, result = await h.entry(native=True, notify=False)
    h.flaky.fail_next(4)
    h.ppm.fill_recorded(account_id=h.world.account, fill=fill, result=result)

    async def protected() -> bool:
        try:
            return (await h.position()).protection_status == "PROTECTED"
        except NoResultFound:
            return False

    await _until(protected, seconds=15)
    await h.settle()
    assert h.reconciles == ["protection_job_failed"]
    backoffs = [ms for ms in h.sleep.slept if ms in (250, 500, 1000, 2000)]
    assert backoffs[:4] == [250, 500, 1000, 2000]
    assert h.close_orders() == []


async def test_orphan_entry_anomaly_is_reported_once(h: Harness) -> None:
    """Вхід `ORPHAN` без бота з fills: позицію PPM не створює, CRITICAL і звірка — один раз (рев'ю 2, п. 3)."""
    from tests.db.factories import make_order
    from tests.protection.world import exchange_fill, record

    cid = new_client_order_id("aa")
    async with h.world.engine.begin() as conn:
        await make_order(
            conn,
            h.world.account,
            "demo",
            None,
            origin="ORPHAN",
            state="OPEN",
            exchange_order_id="ex-orphan",
            client_order_id=cid,
        )
    await record(
        h.world, exchange_fill(None, side="BUY", qty="0.010", exchange_order_id="ex-orphan", client_order_id=cid)
    )
    with capture_logs() as logs:
        await h.ppm.start()
        await h.settle()
        h.ppm.check_symbol(SYMBOL, reason="test")
        await h.settle()
        await h.ppm.start()
        await h.settle()
    anomalies = [e for e in logs if e["event"] == "protection_position_anomaly" and e["log_level"] == "critical"]
    assert len(anomalies) == 1
    assert h.reconciles == ["position_anomaly"]


async def test_leftover_conditional_orders_filter(slow: Harness) -> None:
    """Скасовуються лише умовні ордери біржі (без `clientOrderId`), створені не пізніше закриття (рев'ю 2)."""
    from app.exchange.types import ExchangeOrderStatus, OrderType, Side, StopOrderType, TimeInForce
    from app.exchange.types import Order as ExchangeOrder

    await slow.entry(native=True, sl="59000")
    await slow.settle()
    slow.fake.set_price(SYMBOL, last=D("58900"), mark=D("58900"))  # SL спрацював
    closed_at = slow.clock.now_ms()

    def conditional(order_id: str, *, created: int, client: str | None) -> ExchangeOrder:
        return ExchangeOrder(
            symbol=SYMBOL,
            exchange_order_id=order_id,
            client_order_id=client,
            side=Side.SELL,
            order_type=OrderType.MARKET,
            status=ExchangeOrderStatus.UNTRIGGERED,
            qty=D("0.010"),
            filled_qty=D(0),
            avg_fill_price=None,
            price=None,
            trigger_price=D("62000"),
            stop_order_type=StopOrderType.TAKE_PROFIT,
            time_in_force=TimeInForce.IOC,
            reduce_only=True,
            created_at_ms=created,
            updated_at_ms=created,
        )

    slow.adapter.extra_open_orders = [
        conditional("left-old", created=closed_at - 1_000, client=None),
        conditional("new-position", created=closed_at + 1_000, client=None),
        conditional("manual", created=closed_at - 1_000, client=new_client_order_id("aa")),
    ]
    await slow.ingest_new_fills()
    await slow.settle()

    assert (await slow.position()).status == "CLOSED"
    canceled = [c.args["exchange_order_id"] for c in slow.fake.calls_to("cancel_order")]
    assert canceled == ["left-old"]


async def test_failed_close_of_protected_position_is_not_repeated_after_emergency(h: Harness) -> None:
    """SL зник, mark уже за SL, закриття не вдалося → Emergency Stop; повторні перевірки нових закриттів не шлють
    (рев'ю 2, п. 7)."""
    await h.entry(native=True, sl="59000")
    await h.settle()
    h.fake.clear_position_protection(SYMBOL)
    h.fake.set_price(SYMBOL, last=D("58500"), mark=D("58500"))
    h.fake.fail_next("place_order", Fault.rejected(code="10001"), times=50)
    exchange = h.exchange_position()
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=exchange))
    await h.settle()
    assert len(h.close_orders()) == 4
    assert await h.emergency_run() is not None

    # Далі PPM перевіряє символ кожні `protection_retry_s` безкінечно (лише SL): `settle()` не дочекається порожньої
    # черги, тож чекаємо кількох повторних перевірок.
    reads = len(h.fake.calls_to("fetch_positions"))

    async def rechecked() -> bool:
        return len(h.fake.calls_to("fetch_positions")) >= reads + 3

    h.ppm.check_symbol(SYMBOL, reason="test")
    await _until(rechecked)
    assert len(h.close_orders()) == 4


async def test_real_loosened_stop_with_mark_beyond_confirmed_closes(h: Harness) -> None:
    """SL на біржі віддалено вручну, а mark уже за підтвердженим SL: ризик більший за розрахований — закриття."""
    from app.exchange.types import PositionProtection, PositionSide

    await h.entry(native=True, sl="59000")
    await h.settle()
    await h.fake.set_position_protection(
        PositionProtection(symbol=SYMBOL, position_side=PositionSide.LONG, stop_loss=D("57000"))
    )
    h.fake.set_price(SYMBOL, last=D("58500"), mark=D("58500"))
    exchange = h.exchange_position()
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=exchange))
    await h.settle()
    assert len(h.close_orders()) == 1
    assert (await h.position()).status == "CLOSED"


@pytest.mark.parametrize("native", [False, True], ids=["fallback", "native"])
async def test_minimal_timeout_still_protects_or_closes_in_time(
    engine: AsyncEngine, fake_clock: FakeClock, native: bool
) -> None:
    """`protection_timeout_s = 3`: вікно спроб 500 мс — хоч одна спроба SL; закриття — до дедлайну."""
    h = await make_harness(engine, fake_clock, timeout_ms=3_000)
    try:
        await h.entry(native=native)
        await h.settle()
        assert (await h.position()).protection_status == "PROTECTED"
        if not native:
            assert h.fake.calls_to("set_position_protection")
        failing = await make_harness(engine, fake_clock, timeout_ms=3_000)
        failing.fake.fail_next("set_position_protection", Fault.rejected(code="BAD_SL"), times=50)
        bad_fill, _ = await failing.entry(native=False)
        await failing.settle()
        [close] = failing.close_orders()
        assert close.ts_ms <= bad_fill.ts_ms + 3_000
        await failing.ppm.stop()
    finally:
        await h.ppm.stop()


async def test_flat_on_exchange_retries_back_off_and_reconcile_once(h: Harness) -> None:
    """Біржа не бачить позиції, а fills закриття не записуються: повтори рідшають до `protection_retry_s`, звірка — один
    раз, без закриттів і `ERROR` (рев'ю 3, п. 1)."""
    _, result = await h.entry(native=False, notify=False)
    from tests.protection.test_positions_db import _apply

    await _apply(h.world, result.order_id)
    h.fake.close_position_externally(SYMBOL)
    h.fake.fail_next("fetch_executions", Fault.unavailable(), times=10_000)
    h.ppm.check_symbol(SYMBOL, reason="test")

    async def slowed_down() -> bool:
        return h.sleep.slept.count(5_000) >= 3

    await _until(slowed_down, seconds=20)
    # Опитування у вікні дедлайну — по 250 мс; далі повторні перевірки: 250 → 500 → 1000 → 2000 → 4000 → 5000.
    growth = [h.sleep.slept.index(ms) for ms in (500, 1_000, 2_000, 4_000, 5_000)]
    assert growth == sorted(growth)
    assert h.reconciles == ["position_flat_on_exchange"]
    assert h.close_orders() == []
    assert await h.bot_status() == "RUNNING"


async def test_persistent_size_mismatch_backs_off_and_reconciles_once(h: Harness) -> None:
    """Розмір біржі ≠ fills назавжди (ручна угода з власним id — fill не пишеться): повтори рідшають, звірка —
    одна на серію (рев'ю 4, п. 1)."""
    from app.exchange.types import Side

    await h.entry(native=True)
    await h.settle()
    h.fake.place_external_order(
        symbol=SYMBOL, side=Side.BUY, qty=D("0.005"), price=D("60000"), client_order_id="manual-1"
    )
    h.fake.fill_order(client_order_id="manual-1")
    exchange = h.exchange_position()
    assert exchange is not None
    assert exchange.qty == D("0.015")
    h.ppm.position_updated(account_id=h.world.account, update=PositionUpdate(symbol=SYMBOL, position=exchange))

    async def slowed_down() -> bool:
        return h.sleep.slept.count(5_000) >= 3

    await _until(slowed_down, seconds=20)
    growth = [h.sleep.slept.index(ms) for ms in (250, 500, 1_000, 2_000, 4_000, 5_000)]
    assert growth == sorted(growth)
    assert h.reconciles == ["position_size_mismatch"]


async def test_failing_adoption_next_to_protected_position_backs_off(h: Harness) -> None:
    """Вхід без позиції, який детерміновано не вдається усиновити (комісія не в USDT), поруч із захищеною позицією:
    CRITICAL один раз, повтори рідшають (рев'ю 4, п. 2)."""
    from tests.protection.world import exchange_fill, open_order, record

    await h.entry(native=True)
    await h.settle()
    other = await open_order(h.world, side="BUY", qty="0.001")
    await record(h.world, exchange_fill(other, side="BUY", qty="0.001", fee_currency="BTC", ts=FAKE_NOW_MS + 5))
    with capture_logs() as logs:
        h.ppm.check_symbol(SYMBOL, reason="test")

        async def slowed_down() -> bool:
            return h.sleep.slept.count(5_000) >= 3

        await _until(slowed_down, seconds=20)
    failed = [e for e in logs if e["event"] == "protection_adopt_failed"]
    assert [e["log_level"] for e in failed][:2] == ["critical", "warning"]
    growth = [h.sleep.slept.index(ms) for ms in (250, 500, 1_000, 2_000, 4_000, 5_000)]
    assert growth == sorted(growth)


async def test_failing_adoption_without_position_backs_off(h: Harness) -> None:
    """Вхід без позиції, який детерміновано не вдається усиновити, а позиції на символі немає: серія не скидається,
    CRITICAL один раз, повтори рідшають (рев'ю 5)."""
    from tests.protection.world import exchange_fill, open_order, record

    entry = await open_order(h.world, side="BUY", qty="0.001")
    await record(h.world, exchange_fill(entry, side="BUY", qty="0.001", fee_currency="BTC"))
    with capture_logs() as logs:
        h.ppm.check_symbol(SYMBOL, reason="test")

        async def slowed_down() -> bool:
            return h.sleep.slept.count(5_000) >= 2

        await _until(slowed_down, seconds=20)
    levels = [e["log_level"] for e in logs if e["event"] == "protection_adopt_failed"]
    assert levels[0] == "critical"
    assert set(levels[1:]) == {"warning"}
    assert h.ppm.degraded(h.world.account)
