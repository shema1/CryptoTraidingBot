"""Emergency Stop: закриття не застрягає на limit IOC (T4.12, рішення 0083; ТЗ §10.3 п. 4).

Після `max_attempts` невдалих market-закриттів символу limit IOC чергується з market; ціни для IOC немає — market у тій
самій спробі. Спроби рахуються окремо для символу, з журналу, тож рестарт лічильника не скидає.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from typing import Any

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.bybit_codes import error_for
from app.exchange.errors import is_definite_rejection
from app.exchange.fake import Fault
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import OrderType, PlaceOrderRequest, PositionSide, TimeInForce
from app.protection.emergency import VERIFY_DELAY_MS, request_emergency_stop
from app.risk.models import EmergencyRun
from app.trading.models import Position
from tests.db.factories import make_bot, make_model
from tests.exchange.factories import OTHER_SYMBOL, SYMBOL
from tests.protection.test_emergency_stop_db import POLICY, D, Env, _closes, _Crash, _env, _steps, engine

__all__ = ["engine"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

RUN_TIMEOUT_S = 30
GONE = "GONE/USDT:USDT"
MARKET, LIMIT = OrderType.MARKET, OrderType.LIMIT
FIRST_MARKETS = [MARKET] * POLICY.max_attempts

BOTH_SIDES = pytest.mark.parametrize("side", list(PositionSide), ids=lambda side: side.value)


class _Stuck(BaseException):
    """Протокол зациклився: понад `MAX_SLEEPS` пауз. Не ловиться `except Exception`."""


MAX_SLEEPS = 80


class _Exchange:
    """Фейкова біржа, що відхиляє закриття за правилом `reject` (`unknown` — кодом, якого адаптер не знає); `crash_at` —
    «kill -9» перед ордером з цим номером, `crash_after` — одразу після відповіді на нього; `fault` — інша відповідь."""

    def __init__(
        self,
        env: Env,
        reject: Callable[[PlaceOrderRequest], bool],
        *,
        crash_at: int | None = None,
        crash_after: int | None = None,
        unknown: bool = False,
        fault: Fault | None = None,
    ) -> None:
        self._env = env
        self._reject = reject
        self._crash_at = crash_at
        self._crash_after = crash_after
        # 110003 — ціна поза дозволеним діапазоном: точна відмова й у справжньому адаптері (`bybit_codes.py`).
        self._fault = Fault.outcome_unknown(code="999999") if unknown else Fault.rejected(code="110003", reason="x")
        if fault is not None:
            self._fault = fault
        self.placed = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._env.fake, name)

    async def place_order(self, request: PlaceOrderRequest, **kwargs: Any) -> Any:
        self.placed += 1
        if self.placed == self._crash_at:
            raise _Crash("place_order")
        if self._reject(request):
            self._env.fake.fail_next("place_order", self._fault)
        number = self.placed
        try:
            return await self._env.fake.place_order(request, **kwargs)
        finally:
            if number == self._crash_after:
                raise _Crash("place_order")


def _reject_first(count: int, *, limits: bool) -> Callable[[PlaceOrderRequest], bool]:
    """Відхиляти перші `count` закриттів, а з `limits` — ще й кожен limit IOC (межа ціни біржі)."""
    seen = 0

    def reject(request: PlaceOrderRequest) -> bool:
        nonlocal seen
        seen += 1
        return seen <= count or (limits and request.order_type is LIMIT)

    return reject


async def _start(env: Env, side: PositionSide = PositionSide.LONG) -> uuid.UUID:
    env.fake.open_external_position(symbol=SYMBOL, side=side, qty=D("0.01"))
    env.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010"))
    return await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")


async def _add_other_bot(env: Env, engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        model = await make_model(conn)
        await make_bot(conn, env.account, model_version=model, status="STOPPED", symbol=OTHER_SYMBOL)
    env.fake.set_quote(OTHER_SYMBOL, bid=D("2999"), ask=D("3001"))


async def _run(env: Env, adapter: object) -> None:
    before = env.on_sleep
    start = len(env.sleeps)

    async def guard(ms: int) -> None:
        if len(env.sleeps) - start > MAX_SLEEPS:
            raise _Stuck(f"понад {MAX_SLEEPS} пауз")
        if before is not None:
            await before(ms)

    env.on_sleep = guard
    try:
        final = await asyncio.wait_for(env.protocol(adapter).run_active(), RUN_TIMEOUT_S)
    finally:
        env.on_sleep = before
    assert final is not None
    assert final.status == "COMPLETED"
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []


def _types(env: Env, symbol: str = SYMBOL) -> list[OrderType]:
    return [close.order_type for close in _closes(env.fake) if close.symbol == symbol]


async def _attempts(env: Env, run_id: uuid.UUID) -> list[dict[str, Any]]:
    """Спроби кроку 3, що дочитали позиції й щось закривали."""
    details = [s.details for s in await _steps(env, run_id) if s.step_no == 3]
    return [item for item in details if item is not None and item.get("closes")]


# --- ціни для IOC немає ---


@BOTH_SIDES
@pytest.mark.parametrize("fault", [Fault.timeout(), Fault.unavailable(), Fault.malformed()], ids=lambda f: f.kind.value)
async def test_long_quote_outage_never_leaves_an_attempt_without_an_order(
    engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide, fault: Fault
) -> None:
    """Котирувань немає взагалі, біржа відхиляє перші 7 закриттів: кожна спроба все одно відправляє market."""
    env = await _env(engine, fake_clock)
    run_id = await _start(env, side)
    env.fake.fail_next("fetch_close_quote", fault, times=50)

    with capture_logs() as logs:
        await _run(env, _Exchange(env, _reject_first(7, limits=False)))

    closes = _closes(env.fake)
    assert [c.order_type for c in closes] == [MARKET] * 8
    assert all(c.reduce_only and c.price is None and c.qty == D("0.01") for c in closes)
    assert len({c.client_order_id for c in closes}) == 8
    assert [d["sent"] for d in await _attempts(env, run_id)] == [1] * 8
    # Спроби 4, 6 і 8 хотіли IOC: причина заміни видна в журналі й у лозі, але це не CRITICAL.
    missing = [e for e in logs if e["event"] == "emergency_ioc_price_unavailable"]
    assert [(e["log_level"], e["symbol"]) for e in missing] == [("warning", SYMBOL)] * 3


async def _rename_rules(engine: AsyncEngine, old: str, new: str) -> None:
    """Прибрати правила символу з кешу: видаляти рядки роль застосунку не може."""
    async with engine.begin() as conn:
        done = await conn.execute(
            update(InstrumentRow)
            .where(InstrumentRow.exchange == "bybit", InstrumentRow.mode == "demo", InstrumentRow.symbol == old)
            .values(symbol=new)
        )
    assert done.rowcount == 1


@BOTH_SIDES
async def test_missing_tick_size_sends_market(engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide) -> None:
    """У кеші немає правил символу: ціну IOC не порахувати, закриває market. Це не збій біржі: CRITICAL і звіт."""
    env = await _env(engine, fake_clock)
    run_id = await _start(env, side)
    await _rename_rules(engine, SYMBOL, GONE)
    try:
        with capture_logs() as logs:
            await _run(env, _Exchange(env, _reject_first(POLICY.max_attempts, limits=False)))
    finally:
        await _rename_rules(engine, GONE, SYMBOL)

    assert _types(env) == [*FIRST_MARKETS, MARKET]
    last = (await _attempts(env, run_id))[-1]["closes"][0]
    assert (last["ioc"], last["ioc_unavailable"], last["outcome"]) == (False, "LookupError", "ACCEPTED")
    missing = [e for e in logs if e["event"] == "emergency_ioc_price_unavailable"]
    assert [(e["log_level"], e["symbol"]) for e in missing] == [("critical", SYMBOL)]
    async with env.sessions() as session:
        report = (await session.execute(select(EmergencyRun.report).where(EmergencyRun.id == run_id))).scalar_one()
    assert report is not None
    assert [(e["step_no"], e["error_type"]) for e in report["errors"]] == [(3, "LookupError")]


# --- біржа відхиляє сам IOC ---


@BOTH_SIDES
async def test_ioc_rejected_over_the_price_limit_goes_back_to_market(
    engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide
) -> None:
    """Кожен limit IOC поза межею ціни біржі: наступна спроба — market, і вона закриває."""
    env = await _env(engine, fake_clock)
    await _start(env, side)

    await _run(env, _Exchange(env, _reject_first(POLICY.max_attempts, limits=True)))

    assert _types(env) == [*FIRST_MARKETS, LIMIT, MARKET]


def _bybit_fault(code: str) -> Fault:
    """Збій фейка того класу, який для цього коду дає справжній перелік Bybit."""
    error = error_for("place", code, "price limitation")
    assert error is not None
    return Fault.rejected(code=code, reason="x") if is_definite_rejection(error) else Fault.outcome_unknown(code=code)


@pytest.mark.parametrize(
    ("side", "code"),
    [(PositionSide.LONG, "110120"), (PositionSide.SHORT, "110121")],
    ids=["sell-below-limit", "buy-above-limit"],
)
async def test_bybit_price_limit_codes_do_not_repeat_the_same_ioc(
    engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide, code: str
) -> None:
    """Коди межі ціни Bybit — точна відмова: IOC відправлено один раз, далі одразу market (GEN-362)."""
    env = await _env(engine, fake_clock)
    await _start(env, side)
    env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)

    await _run(env, _Exchange(env, lambda request: request.order_type is LIMIT, fault=_bybit_fault(code)))

    assert _types(env) == [*FIRST_MARKETS, LIMIT, MARKET]


async def test_ioc_with_an_unknown_reject_code_still_goes_back_to_market(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Код відмови IOC адаптеру невідомий: `submit_order` повторює той самий IOC (ТЗ §7.2), а далі закриває market."""
    env = await _env(engine, fake_clock)
    run_id = await _start(env)

    env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)

    await _run(env, _Exchange(env, lambda request: request.order_type is LIMIT, unknown=True))

    types = _types(env)
    limits = types.count(LIMIT)
    assert limits > 1
    assert types == [*FIRST_MARKETS, *[LIMIT] * limits, MARKET]
    # Повтори одного IOC — одна спроба протоколу, тож черговість не збивається.
    assert [d["ioc"] for d in await _attempts(env, run_id)] == [False] * 3 + [True, False]


async def test_rest_of_a_partially_filled_ioc_is_closed_by_market(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """IOC виконався частково: наступна спроба закриває market залишок за розміром біржі, а не початковий розмір."""
    env = await _env(engine, fake_clock)
    await _start(env)
    env.fake.partial_fill_next(D("0.004"))

    await _run(env, _Exchange(env, _reject_first(POLICY.max_attempts, limits=False)))

    assert [(c.order_type, c.qty) for c in _closes(env.fake)][-2:] == [(LIMIT, D("0.01")), (MARKET, D("0.006"))]
    assert _types(env) == [*FIRST_MARKETS, LIMIT, MARKET]


async def test_ioc_and_market_alternate_until_the_position_is_closed(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    env = await _env(engine, fake_clock)
    run_id = await _start(env)

    with capture_logs() as logs:
        await _run(env, _Exchange(env, _reject_first(7, limits=False)))

    assert _types(env) == [*FIRST_MARKETS, LIMIT, MARKET, LIMIT, MARKET, LIMIT]
    limits = [c for c in _closes(env.fake) if c.order_type is LIMIT]
    assert {(c.price, c.time_in_force, c.reduce_only) for c in limits} == {(D("59390.1"), TimeInForce.IOC, True)}
    assert [d["ioc"] for d in await _attempts(env, run_id)] == [False] * 3 + [True, False, True, False, True]
    # Перехід — одне CRITICAL на символ, а не на кожну спробу.
    escalated = [e for e in logs if e["event"] == "emergency_close_escalated_ioc"]
    assert [(e["log_level"], e["symbols"]) for e in escalated] == [("critical", [SYMBOL])]
    # Після вичерпання market-спроб кожна наступна чекає паузою.
    assert len([ms for ms in env.sleeps if ms != VERIFY_DELAY_MS]) == 5


# --- лічильник на символ ---


async def test_a_new_symbol_starts_with_market_while_another_is_escalated(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """BTC уже на IOC, і тут з'являється позиція ETH: її перші спроби — market, без паузи BTC."""
    env = await _env(engine, fake_clock)
    await _add_other_bot(env, engine)
    await _start(env)
    opened_after = POLICY.max_attempts + 1
    sleeps_with_eth: list[int] = []

    async def open_eth(ms: int) -> None:
        if len(_types(env)) == opened_after and not sleeps_with_eth:
            env.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.SHORT, qty=D("0.1"))
        if len(_types(env)) >= opened_after:
            sleeps_with_eth.append(ms)

    env.on_sleep = open_eth
    seen = {SYMBOL: 0, OTHER_SYMBOL: 0}
    limit = {SYMBOL: 9, OTHER_SYMBOL: 2}

    def reject(request: PlaceOrderRequest) -> bool:
        seen[request.symbol] += 1
        return seen[request.symbol] <= limit[request.symbol]

    with capture_logs() as logs:
        await _run(env, _Exchange(env, reject))

    assert _types(env, OTHER_SYMBOL) == [MARKET] * 3
    assert _types(env)[: opened_after + 1] == [*FIRST_MARKETS, LIMIT, MARKET]
    # Поки ETH має market-спроби, пауза спроби BTC її не тримає: лише пауза верифікації.
    assert sleeps_with_eth[:3] == [VERIFY_DELAY_MS] * 3
    escalated = [e["symbols"] for e in logs if e["event"] == "emergency_close_escalated_ioc"]
    assert escalated == [[SYMBOL]]


async def test_rejections_of_one_symbol_do_not_move_the_other_to_ioc(
    engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Обидві позиції від початку: відмови BTC не заважають ETH закритися першим market."""
    env = await _env(engine, fake_clock)
    await _add_other_bot(env, engine)
    env.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.LONG, qty=D("0.1"))
    await _start(env)
    seen = 0

    def reject(request: PlaceOrderRequest) -> bool:
        nonlocal seen
        if request.symbol == OTHER_SYMBOL:
            return False
        seen += 1
        return seen <= POLICY.max_attempts

    await _run(env, _Exchange(env, reject))

    assert _types(env, OTHER_SYMBOL) == [MARKET]
    assert _types(env) == [*FIRST_MARKETS, LIMIT]


# --- рестарт ---


@pytest.mark.parametrize("crash_at", range(2, 8), ids=lambda n: f"before-order-{n}")
async def test_restart_keeps_the_attempt_count_and_the_order_of_types(
    engine: AsyncEngine, fake_clock: FakeClock, crash_at: int
) -> None:
    """«kill -9» перед відправкою: перервана спроба не рахується, після рестарту — той самий тип ордера."""
    env = await _env(engine, fake_clock)
    await _start(env)
    reject = _reject_first(6, limits=False)
    with pytest.raises(_Crash):
        await env.protocol(_Exchange(env, reject, crash_at=crash_at)).run_active()
    assert len(_types(env)) == crash_at - 1

    await _run(env, _Exchange(env, reject))

    assert _types(env) == [*FIRST_MARKETS, LIMIT, MARKET, LIMIT, MARKET]


@pytest.mark.parametrize("number", range(1, 7), ids=lambda n: f"after-order-{n}")
async def test_restart_after_the_answer_repeats_the_interrupted_type(
    engine: AsyncEngine, fake_clock: FakeClock, number: int
) -> None:
    """«kill -9» після відмови біржі, до запису спроби: вона не рахується, тож той самий тип повторюється один раз і
    далі черговість та сама; `clientOrderId` не повторюються."""
    env = await _env(engine, fake_clock)
    await _start(env)
    reject = _reject_first(6, limits=False)
    with pytest.raises(_Crash):
        await env.protocol(_Exchange(env, reject, crash_after=number)).run_active()

    await _run(env, _Exchange(env, reject))

    types = [*FIRST_MARKETS, LIMIT, MARKET, LIMIT, MARKET]
    assert _types(env) == [*types[:number], *types[number - 1 :]][:7]
    assert len({c.client_order_id for c in _closes(env.fake)}) == 7


# --- закриття, яке не вдається відправити ---


async def test_a_close_that_cannot_be_sent_backs_off(engine: AsyncEngine, fake_clock: FakeClock) -> None:
    """Ордер не вдається створити (позиція БД — іншої сторони, бота символу немає): спроби йдуть із паузою, що росте,
    а не щопівсекунди."""
    env = await _env(engine, fake_clock)
    async with env.sessions() as session, session.begin():
        session.add(
            Position(
                account_id=env.account,
                bot_id=env.bot,
                mode="demo",
                symbol=OTHER_SYMBOL,
                side="SHORT",
                qty=D("0.1"),
                entry_price=D("3000"),
                status="OPEN",
                protection_status="PROTECTED",
                opened_at_ms=fake_clock.now_ms(),
            )
        )
    env.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.LONG, qty=D("0.1"))
    await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    pauses: list[int] = []

    async def close_by_hand(ms: int) -> None:
        if ms != VERIFY_DELAY_MS:
            pauses.append(ms)
            if len(pauses) == 4:
                env.fake.close_position_externally(OTHER_SYMBOL)

    env.on_sleep = close_by_hand
    await _run(env, env.fake)

    assert _closes(env.fake) == []
    assert len(pauses) == 4
    assert pauses[3] > 2 * pauses[0]
