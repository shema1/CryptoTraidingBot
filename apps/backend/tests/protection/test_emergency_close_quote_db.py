"""Emergency Stop: ціна limit IOC береться лише з потрібної сторони книги (T4.11, рішення 0078; ТЗ §10.3 п. 4).

Market-закриття відхилено `max_attempts` разів, далі — limit IOC. Котирування розбирає справжній `BybitAdapter` з сирого
рядка: порожня ставка funding, порожня протилежна сторона, `lastPrice` чи `markPrice` закриттю не заважають, а без
потрібної сторони ордера немає і протокол пробує знову.
"""

from __future__ import annotations

import asyncio
import uuid
from collections import Counter
from collections.abc import Callable
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import OrderType, PlaceOrderRequest, PositionSide, Side, TimeInForce
from app.protection import emergency
from app.protection.emergency import ActiveRun, request_emergency_stop
from tests.exchange.factories import SYMBOL
from tests.exchange.raw_quotes import ABSENT, raw_quotes, ticker_row, tickers_body
from tests.protection.test_emergency_stop_db import POLICY, D, Env, _closes, _env, _manual_position, _steps, engine

__all__ = ["engine"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

RUN_TIMEOUT_S = 30

BOTH_SIDES = pytest.mark.parametrize("side", list(PositionSide), ids=lambda side: side.value)
# (сторона закриття, ціна IOC): bid 59990 × 0.99 вниз і ask 60010 × 1.01 вгору до `tickSize` 0.1.
IOC = {PositionSide.LONG: (Side.SELL, D("59390.1")), PositionSide.SHORT: (Side.BUY, D("60610.1"))}
# Сторона книги, у яку закривається позиція, і протилежна.
NEEDED = {PositionSide.LONG: "bid1Price", PositionSide.SHORT: "ask1Price"}
OPPOSITE = {PositionSide.LONG: "ask1Price", PositionSide.SHORT: "bid1Price"}


async def _open_position(env: Env, side: PositionSide) -> uuid.UUID:
    """Позиція на біржі й активний Emergency Stop, у якого всі market-закриття будуть відхилені."""
    if side is PositionSide.LONG:
        await _manual_position(env.fake)
    else:
        env.fake.open_external_position(symbol=SYMBOL, side=side, qty=D("0.01"))
    run_id = await request_emergency_stop(env.sessions, account_id=env.account, trigger="UI", reason="test")
    env.fake.fail_next("place_order", Fault.rejected(), times=POLICY.max_attempts)
    return run_id


async def _run(env: Env, adapter: object | None = None) -> ActiveRun:
    final = await asyncio.wait_for(env.protocol(adapter).run_active(), RUN_TIMEOUT_S)
    assert final is not None
    assert final.status == "COMPLETED"
    assert await env.fake.fetch_positions(priority=RequestPriority.PROTECTION) == []
    return final


async def _close_details(env: Env, run_id: uuid.UUID) -> list[dict[str, Any]]:
    """Спроби кроку 3 за порядком: `details` журналу разом із помилкою кроку."""
    return [{**(s.details or {}), "error": s.error} for s in await _steps(env, run_id) if s.step_no == 3]


def _assert_one_ioc(env: Env, side: PositionSide, *, price: str | None = None) -> PlaceOrderRequest:
    closes = _closes(env.fake)
    assert [c.order_type for c in closes] == [OrderType.MARKET] * POLICY.max_attempts + [OrderType.LIMIT]
    ioc = closes[-1]
    order_side, default_price = IOC[side]
    assert (ioc.side, ioc.price) == (order_side, default_price if price is None else D(price))
    assert (ioc.time_in_force, ioc.reduce_only, ioc.qty) == (TimeInForce.IOC, True, D("0.01"))
    return ioc


@BOTH_SIDES
@pytest.mark.parametrize(
    "funding",
    [
        {"fundingRate": "", "nextFundingTime": ""},
        # Так Bybit віддає рядки без funding (строкові ф'ючерси, mainnet і Testnet 2026-12-26).
        {"fundingRate": "", "nextFundingTime": "0", "fundingIntervalHour": ""},
        {"fundingRate": "abc", "nextFundingTime": "-1", "fundingIntervalHour": "x"},
        {"fundingRate": ABSENT, "nextFundingTime": ABSENT, "fundingIntervalHour": ABSENT},
    ],
    ids=["empty", "no-funding-row", "broken", "absent"],
)
async def test_ioc_close_does_not_depend_on_funding(
    engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide, funding: dict[str, object]
) -> None:
    env = await _env(engine, fake_clock)
    await _open_position(env, side)
    async with raw_quotes(fake_clock, env.fake, lambda _: tickers_body(ticker_row(**funding))) as exchange:
        await _run(env, exchange)
    _assert_one_ioc(env, side)
    assert exchange.quotes == ["fetch_close_quote"]


@BOTH_SIDES
@pytest.mark.parametrize(
    "raw",
    ["", "0", "-1", "NaN", "abc", None, ABSENT],
    ids=["empty", "zero", "negative", "nan", "text", "null", "absent"],
)
async def test_ioc_close_needs_only_its_side_of_the_book(
    engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide, raw: object
) -> None:
    env = await _env(engine, fake_clock)
    await _open_position(env, side)
    row = ticker_row(**{OPPOSITE[side]: raw}, lastPrice="", markPrice="", fundingRate="", nextFundingTime="")
    async with raw_quotes(fake_clock, env.fake, lambda _: tickers_body(row)) as exchange:
        await _run(env, exchange)
    _assert_one_ioc(env, side)


@BOTH_SIDES
async def test_ioc_close_ignores_a_crossed_book(engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide) -> None:
    """Перехрещена книга для входу — зіпсована відповідь, а для закриття ціна потрібної сторони однаково придатна."""
    env = await _env(engine, fake_clock)
    await _open_position(env, side)
    crossed = {PositionSide.LONG: "1.00", PositionSide.SHORT: "99999.00"}[side]
    row = ticker_row(**{OPPOSITE[side]: crossed})
    async with raw_quotes(fake_clock, env.fake, lambda _: tickers_body(row)) as exchange:
        await _run(env, exchange)
    _assert_one_ioc(env, side)


@pytest.mark.parametrize(
    ("side", "best", "price"),
    [
        # 59990.03 × 0.99 = 59390.1297: угору було б 59390.2.
        (PositionSide.LONG, "59990.03", "59390.1"),
        # 60010.03 × 1.01 = 60610.1303: вниз було б 60610.1.
        (PositionSide.SHORT, "60010.03", "60610.2"),
    ],
    ids=["LONG-down", "SHORT-up"],
)
async def test_ioc_price_is_rounded_to_the_aggressive_side(
    engine: AsyncEngine, fake_clock: FakeClock, side: PositionSide, best: str, price: str
) -> None:
    """Округлення до `tickSize` не робить IOC менш агресивним за X%: продаж — вниз, купівля — вгору."""
    env = await _env(engine, fake_clock)
    await _open_position(env, side)
    row = ticker_row(**{NEEDED[side]: best})
    async with raw_quotes(fake_clock, env.fake, lambda _: tickers_body(row)) as exchange:
        await _run(env, exchange)
    _assert_one_ioc(env, side, price=price)


def _bad_side(raw: object) -> Callable[[PositionSide], dict[str, object]]:
    return lambda side: tickers_body(ticker_row(**{NEEDED[side]: raw}))


@BOTH_SIDES
@pytest.mark.parametrize(
    "broken",
    [
        _bad_side(""),
        _bad_side("0"),
        _bad_side("NaN"),
        _bad_side("-59990"),
        _bad_side(ABSENT),
        lambda _side: tickers_body(ticker_row(symbol="ETHUSDT")),
        lambda _side: tickers_body(ticker_row(), ticker_row()),
        lambda _side: tickers_body(),
    ],
    ids=["empty", "zero", "nan", "negative", "absent", "other-symbol", "two-rows", "empty-list"],
)
async def test_no_price_means_no_order_and_a_retry(
    engine: AsyncEngine,
    fake_clock: FakeClock,
    side: PositionSide,
    broken: Callable[[PositionSide], dict[str, object]],
) -> None:
    """Немає ціни потрібної сторони — ордера за вигаданою ціною немає; позиція під наглядом, спроби тривають."""
    env = await _env(engine, fake_clock)
    run_id = await _open_position(env, side)
    bodies = [broken(side), broken(side)]
    sent_before: list[int] = []

    def body_of(_symbol: str) -> dict[str, object]:
        sent_before.append(len(_closes(env.fake)))
        return bodies.pop(0) if bodies else tickers_body(ticker_row())

    with capture_logs() as logs:
        async with raw_quotes(fake_clock, env.fake, body_of) as exchange:
            await _run(env, exchange)

    # Обидві невдалі спроби не відправили нічого, третя — рівно один IOC.
    assert sent_before == [POLICY.max_attempts] * 3
    _assert_one_ioc(env, side)
    failed = [d for d in await _close_details(env, run_id) if d["ioc"] and d["error"] is not None]
    assert [(d["error"], d["sent"], d["closes"][0]["error"]) for d in failed] == [
        ("close_failed", 0, "MalformedResponse")
    ] * 2
    # Стан ринку, а не помилка коду: `warning` на спробу (runbook), CRITICAL — лише нагадування за інтервалом.
    levels = Counter(entry["log_level"] for entry in logs if entry["event"] == "emergency_step_failed")
    assert levels == {"warning": 2}


@pytest.mark.parametrize("fault", [Fault.timeout(), Fault.unavailable()], ids=["timeout", "unavailable"])
async def test_quote_failures_are_retried(engine: AsyncEngine, fake_clock: FakeClock, fault: Fault) -> None:
    env = await _env(engine, fake_clock)
    env.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010"))
    await _open_position(env, PositionSide.LONG)
    env.fake.fail_next("fetch_close_quote", fault, times=2)
    await _run(env)
    _assert_one_ioc(env, PositionSide.LONG)
    assert len(env.fake.calls_to("fetch_close_quote")) == 3
    assert env.fake.calls_to("fetch_ticker") == []


async def test_hanging_quote_is_cut_by_the_check_timeout(
    engine: AsyncEngine, fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Біржа не відповідає на котирування: спроба обривається за `CHECK_TIMEOUT_S`, наступна закриває."""
    env = await _env(engine, fake_clock)
    env.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010"))
    run_id = await _open_position(env, PositionSide.LONG)
    real = env.fake.fetch_close_quote
    started = 0

    async def hangs_once(**kwargs: Any) -> Any:
        nonlocal started
        started += 1
        if started == 1:
            await asyncio.Event().wait()
        return await real(**kwargs)

    monkeypatch.setattr(emergency, "CHECK_TIMEOUT_S", 0.5)
    monkeypatch.setattr(env.fake, "fetch_close_quote", hangs_once)
    await _run(env)
    _assert_one_ioc(env, PositionSide.LONG)
    assert started == 2
    attempts = [d for d in await _close_details(env, run_id) if d["ioc"]]
    assert [d["closes"][0].get("error") for d in attempts] == ["TimeoutError", None]
