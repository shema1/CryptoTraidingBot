"""Цикл бота на закритті свічки (T5.2 4/5): сигнал, гілки `EXPIRED_UNEXECUTED`, вхід через gate, відновлення.

Контракт — `docs/architecture/b2-bot.md` §5 (порядок свічки, крок 14, таблиця відновлення), §9 (ідемпотентність),
ТЗ §6.3. Усе справжнє — БД, `RiskGate`, `create_order` / `submit_order`, `FakeExchangeAdapter` (межа адаптера);
підмінені лише межі процесу (lock, потік акаунта, годинник — як у тестах gate), модель (правило й рішення задаються
тестом), дані бота й потік свічок (їх перевіряють `test_bot_data.py` і `test_candle_feed.py`).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Sequence
from decimal import Decimal
from typing import Any

import numpy as np
import pytest
import pytest_asyncio
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

import app.risk.permit as permit_module
from app.core.clock import FakeClock
from app.exchange.bybit import ExchangeMode
from app.exchange.fake import Fault, FaultKind
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Candle, OrderAck, PlaceOrderRequest, PositionSide, Timeframe
from app.ml.artifacts import ArtifactError
from app.ml.features import FEATURE_LOOKBACK_BARS, FeatureBuffer, FeatureRows, feature_schema_hash
from app.ml.trade_sim import SimCandle
from app.trading.bot_data import WindowCheck
from app.trading.bot_loop import BotContext, BotLoop, Verdict, run_bot
from app.trading.candle_feed import CandleSource, ClosedCandle
from app.trading.models import DecisionLog, Order, Position, Signal
from app.trading.submission import SubmissionPolicy
from tests.db.conftest import migrated_db, test_db_lock, test_db_url
from tests.db.factories import order_values, position_values
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.risk.gate_world import COLUMNS, HOST, PRICE, World, build_world, gate_engine, instrument_upsert

__all__ = ["gate_engine", "migrated_db", "test_db_lock", "test_db_url"]

pytestmark = [pytest.mark.integration]

D = Decimal
HOUR = 3_600_000
T = FAKE_NOW_MS  # відкриття свічки входу `t`
POLICY = SubmissionPolicy(checks=3, check_interval_ms=2_500, recv_window_ms=5_000, escalation_ms=60_000)


def _row(decision_ms: int = T, *, columns: Sequence[str] = COLUMNS) -> FeatureRows:
    """Рядок фіч для `T`: схема — та сама, що в моделі світу gate (gate звіряє хеш сигналу з моделлю)."""
    return FeatureRows(
        columns=tuple(columns),
        schema_hash=feature_schema_hash(columns),
        preprocessing_version="test",
        symbol=(SYMBOL,),
        entry_open_time_ms=np.array([decision_ms], dtype=np.int64),
        features_open_time_ms=np.array([decision_ms - HOUR], dtype=np.int64),
        values=np.array([[0.1] * len(columns)], dtype=np.float64),
        valid=np.array([True]),
    )


def _series(decision_ms: int, entry_open: Decimal) -> tuple[SimCandle, ...]:
    """1301 закрита свічка навколо 60 000 з діапазоном 600 (ATR ≈ 600) і копія свічки входу."""
    bars = []
    for index in range(FEATURE_LOOKBACK_BARS + 1):
        open_ms = decision_ms - (FEATURE_LOOKBACK_BARS + 1 - index) * HOUR
        close = PRICE + D(index % 7 - 3)
        bars.append(SimCandle(open_time_ms=open_ms, open=close, high=close + D(300), low=close - D(300), close=close))
    bars.append(SimCandle(open_time_ms=decision_ms, open=entry_open, high=entry_open, low=entry_open, close=entry_open))
    return tuple(bars)


def _candle(decision_ms: int = T) -> ClosedCandle:
    open_ms = decision_ms - HOUR
    candle = Candle(
        symbol=SYMBOL,
        timeframe=Timeframe.H1,
        open_time_ms=open_ms,
        open=PRICE,
        high=PRICE + D(300),
        low=PRICE - D(300),
        close=PRICE,
        volume=D(10),
    )
    return ClosedCandle(candle=candle, source=CandleSource.WS, received_at_ms=decision_ms + 150)


class StubModel:
    """Модель бота: правило й рішення задає тест; рахує виклики."""

    def __init__(self, version: str) -> None:
        self._version = version
        self.side: PositionSide | None = PositionSide.LONG
        self.verdict = Verdict("ENTER", "LONG", D("0.55"), D("0.2"), None)
        self.error: Exception | None = None
        self.decisions = 0
        self.warmups = 0
        self.seen: list[tuple[SimCandle, ...]] = []

    @property
    def version(self) -> str:
        return self._version

    @property
    def sources(self) -> frozenset[str]:
        return frozenset()

    def primary(self, series: Sequence[SimCandle]) -> PositionSide | None:
        self.seen.append(tuple(series))
        return self.side

    def decide(self, row: FeatureRows, side: PositionSide, *, entry: Decimal, atr: Decimal) -> Verdict:
        self.decisions += 1
        if self.error is not None:
            raise self.error
        return self.verdict

    def warm_up(self, row: FeatureRows) -> None:
        self.warmups += 1


class StubData:
    """Дані бота: вікно ціле (або ні), ряд правила — синтетичний."""

    def __init__(self) -> None:
        self.buffer = FeatureBuffer(SYMBOL, enabled_sources=())
        self.whole = True
        self.closed: list[int] = []
        self.closed_calls = 0

    async def on_closed(self, candle: Any) -> WindowCheck:
        self.closed_calls += 1
        decision_ms = int(candle.open_time_ms) + HOUR
        self.closed.append(decision_ms)
        return WindowCheck(decision_ms, (), _row(decision_ms) if self.whole else None)

    def entry_series(self, decision_ms: int, entry_open: Decimal) -> tuple[SimCandle, ...]:
        return _series(decision_ms, entry_open)

    async def aclose(self) -> None:
        self.closed_calls += 0


class StubFeed:
    def __init__(self) -> None:
        self.open: Decimal | None = PRICE
        self.deadlines: list[int] = []
        self.queue: asyncio.Queue[ClosedCandle] = asyncio.Queue()
        self.fail: BaseException | None = None

    async def run(self) -> None:
        if self.fail is not None:
            raise self.fail
        await asyncio.Event().wait()

    async def next_closed(self) -> ClosedCandle:
        return await self.queue.get()

    async def open_price(self, open_time_ms: int, *, deadline_ms: int) -> Decimal | None:
        self.deadlines.append(deadline_ms)
        return self.open


class StubStream:
    """`AccountStream` світу gate (лок входів і підтвердження) плюс тригер звірки."""

    def __init__(self, world: World) -> None:
        self._inner = world.stream
        self.triggers: list[str] = []

    @property
    def entries_confirmed(self) -> bool:
        return self._inner.entries_confirmed

    async def trigger(self, reason: str) -> None:
        self.triggers.append(reason)


async def _sleep(_ms: int) -> None:
    return None


class Harness:
    def __init__(self, world: World, clock: FakeClock) -> None:
        self.world = world
        self.clock = clock
        self.model = StubModel(world.model)
        self.data = StubData()
        self.feed = StubFeed()
        self.stream = StubStream(world)
        self.bot_lock = asyncio.Lock()
        self.calls: list[str] = []
        self.priorities: list[RequestPriority] = []
        real_place = world.fake.place_order
        real_leverage = world.fake.set_leverage

        async def place(request: PlaceOrderRequest, *, priority: RequestPriority) -> OrderAck:
            self.calls.append("place_order")
            self.priorities.append(priority)
            return await real_place(request, priority=priority)

        async def leverage(*, priority: RequestPriority, symbol: str, leverage: Decimal) -> None:
            self.calls.append(f"set_leverage:{leverage}")
            self.priorities.append(priority)
            if self.on_leverage is not None:
                await self.on_leverage()
            await real_leverage(priority=priority, symbol=symbol, leverage=leverage)

        self.on_leverage: Any = None
        world.fake.place_order = place  # type: ignore[method-assign]
        world.fake.set_leverage = leverage  # type: ignore[method-assign]

    def loop(self) -> BotLoop:
        return BotLoop(
            self.world.sessions,
            bot_id=self.world.bot,
            account_id=self.world.account,
            symbol=SYMBOL,
            mode=self.world.mode,
            model=self.model,
            data=self.data,
            feed=self.feed,
            gate=self.world.gate(),
            adapter=self.world.fake,
            stream=self.stream,
            clock=self.world.clock,
            instance_lock=self.world.lock,
            bot_lock=self.bot_lock,
            host_id=HOST,
            policy=POLICY,
            sleeper=_sleep,
        )

    async def signals(self) -> list[Any]:
        async with self.world.sessions() as session:
            return list(
                (
                    await session.execute(
                        select(
                            Signal.id,
                            Signal.status,
                            Signal.decision,
                            Signal.prediction,
                            Signal.primary_signal,
                            Signal.computed_at_ms,
                            Signal.entry_candle_open_time_ms,
                            Signal.features_candle_open_time_ms,
                            Signal.feature_schema_hash,
                        ).where(Signal.bot_id == self.world.bot)
                    )
                ).all()
            )

    async def journal(self) -> list[tuple[str, str, str | None]]:
        async with self.world.sessions() as session:
            rows = (
                await session.execute(
                    select(DecisionLog.stage, DecisionLog.decision, DecisionLog.reason_code)
                    .where(DecisionLog.bot_id == self.world.bot)
                    .order_by(DecisionLog.id)
                )
            ).all()
        return [(row.stage, row.decision, row.reason_code) for row in rows]

    async def entries(self) -> list[Any]:
        async with self.world.sessions() as session:
            return list(
                (
                    await session.execute(
                        select(
                            Order.id, Order.state, Order.order_type, Order.qty, Order.sl_price, Order.signal_id
                        ).where(Order.bot_id == self.world.bot, Order.reduce_only.is_(False))
                    )
                ).all()
            )

    async def set_bot(self, **values: Any) -> None:
        from app.trading.models import Bot

        async with self.world.engine.begin() as conn:
            await conn.execute(update(Bot).where(Bot.id == self.world.bot).values(**values))


@pytest_asyncio.fixture
async def harness(gate_engine: AsyncEngine, fake_clock: FakeClock) -> Harness:
    world = await build_world(gate_engine)
    fake_clock.set_now(T + 300)
    return Harness(world, fake_clock)


# --- щасливий шлях і ідемпотентність ---


@pytest.mark.asyncio
async def test_enter_signal_goes_through_gate_leverage_and_market_entry(harness: Harness) -> None:
    loop = harness.loop()
    assert await loop.on_candle(_candle()) is True
    [signal] = await harness.signals()
    assert signal.status == "EXECUTING"
    assert (signal.decision, signal.prediction, signal.primary_signal) == ("ENTER", "LONG", "LONG")
    assert signal.entry_candle_open_time_ms == T
    assert signal.features_candle_open_time_ms == T - HOUR
    assert signal.computed_at_ms - T == 300  # затримка від відкриття `t` (ТЗ §5.5) зберігається в рядку
    assert signal.feature_schema_hash == feature_schema_hash(COLUMNS)
    [entry] = await harness.entries()
    assert (entry.state, entry.order_type, entry.signal_id) == ("OPEN", "MARKET", signal.id)
    async with harness.world.sessions() as session:
        approved = (
            await session.execute(
                select(DecisionLog.details).where(DecisionLog.stage == "RISK", DecisionLog.signal_id == signal.id)
            )
        ).scalar_one()
    assert entry.qty == D(approved["qty"])
    # Плече допуску — до відправки, усе з пріоритетом RECONCILE (не PROTECTION, рішення 0042).
    assert harness.calls[0].startswith("set_leverage:")
    assert harness.calls[-1] == "place_order"
    assert set(harness.priorities) == {RequestPriority.RECONCILE}
    assert await harness.journal() == [("SIGNAL", "ENTER", None), ("RISK", "APPROVE", None)]
    # open[t] чекаємо не довше `max_signal_age_ms` мінус запас на інференс і gate.
    assert harness.feed.deadlines == [T + 4_000]


@pytest.mark.asyncio
async def test_same_candle_twice_gives_one_signal_and_one_entry(harness: Harness) -> None:
    loop = harness.loop()
    await loop.on_candle(_candle())
    await loop.on_candle(_candle())
    # Новий екземпляр циклу (пам'ять порожня) на тій самій свічці: UNIQUE сигналу, вхідний ордер живий.
    await harness.loop().on_candle(_candle())
    assert len(await harness.signals()) == 1
    assert len(await harness.entries()) == 1
    assert harness.model.decisions == 1  # другий екземпляр бачить рядок сигналу і не рахує вдруге
    assert harness.calls.count("place_order") == 1


@pytest.mark.asyncio
async def test_inference_error_gives_no_signal_and_is_not_retried_on_the_same_candle(harness: Harness) -> None:
    harness.model.error = ValueError("boom")
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
        await loop.on_candle(_candle())
    assert await harness.signals() == []
    assert harness.model.decisions == 1
    assert any(entry["event"] == "bot_inference_failed" for entry in logs)
    # Дані й крок 2 — на кожній свічці, навіть повторній.
    assert harness.data.closed == [T, T]


@pytest.mark.asyncio
async def test_no_candidate_or_no_open_or_broken_window_writes_no_signal(harness: Harness) -> None:
    harness.model.side = None
    await harness.loop().on_candle(_candle())
    harness.model.side = PositionSide.LONG
    harness.feed.open = None
    await harness.loop().on_candle(_candle(T + HOUR))
    harness.feed.open = PRICE
    harness.data.whole = False
    await harness.loop().on_candle(_candle(T + 2 * HOUR))
    assert await harness.signals() == []
    assert harness.model.decisions == 0


@pytest.mark.asyncio
async def test_rule_sees_closed_bars_and_a_copy_of_the_entry_candle(harness: Harness) -> None:
    await harness.loop().on_candle(_candle())
    [series] = harness.model.seen
    assert len(series) == FEATURE_LOOKBACK_BARS + 2
    entry = series[-1]
    assert entry.open_time_ms == T
    assert entry.open == entry.high == entry.low == entry.close == PRICE


# --- гілки без входу ---


@pytest.mark.asyncio
async def test_skip_is_expired_with_the_rule_reason_and_never_reaches_the_gate(harness: Harness) -> None:
    harness.model.verdict = Verdict("SKIP", "NONE", D("0.31"), D("0.02"), "CONFIDENCE_BELOW_MIN")
    await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert (signal.status, signal.decision, signal.prediction) == ("EXPIRED_UNEXECUTED", "SKIP", "NONE")
    assert await harness.journal() == [("SIGNAL", "SKIP", "CONFIDENCE_BELOW_MIN")]
    assert harness.calls == []


@pytest.mark.asyncio
async def test_open_position_logs_the_signal_and_does_nothing(harness: Harness) -> None:
    async with harness.world.engine.begin() as conn:
        await conn.execute(insert(Position).values(position_values(harness.world.bot, harness.world.account)))
    await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    assert await harness.journal() == [("SIGNAL", "ENTER", None), ("SIGNAL", "EXPIRED_UNEXECUTED", "POSITION_OPEN")]
    assert harness.calls == []


@pytest.mark.asyncio
async def test_live_entry_order_of_the_bot_counts_as_open_position(harness: Harness) -> None:
    previous = await harness.world.signal(entry_ms=T - HOUR, status="EXECUTING")
    async with harness.world.engine.begin() as conn:
        await conn.execute(
            insert(Order).values(
                order_values(
                    harness.world.account, harness.world.mode, harness.world.bot, signal_id=previous, state="OPEN"
                )
            )
        )
    await harness.loop().on_candle(_candle())
    statuses = {row.entry_candle_open_time_ms: row.status for row in await harness.signals()}
    assert statuses == {T - HOUR: "EXECUTING", T: "EXPIRED_UNEXECUTED"}
    assert ("SIGNAL", "EXPIRED_UNEXECUTED", "POSITION_OPEN") in await harness.journal()
    assert harness.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["paused", "clock", "instrument", "stale"])
async def test_refusals_before_the_gate_expire_the_signal(harness: Harness, case: str) -> None:
    expected = {
        "paused": "BOT_NOT_RUNNING",
        "clock": "CLOCK_BLOCKED",
        "instrument": "INSTRUMENT_BLOCKED",
        "stale": "SIGNAL_STALE",
    }[case]
    if case == "paused":
        await harness.set_bot(status="PAUSED", pause_reasons=["MANUAL"])
    elif case == "clock":
        harness.world.clock.allowed = False
    elif case == "instrument":
        async with harness.world.engine.begin() as conn:
            await conn.execute(instrument_upsert(harness.world.mode, status="Closed", updated_at_ms=FAKE_NOW_MS))
    else:
        harness.clock.set_now(T + 5_001)
    await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    assert await harness.journal() == [("SIGNAL", "ENTER", None), ("SIGNAL", "EXPIRED_UNEXECUTED", expected)]
    assert harness.calls == []


@pytest.mark.asyncio
async def test_gate_rejection_expires_the_signal_with_the_gate_journal_only(harness: Harness) -> None:
    harness.world.stream.confirmed = False
    await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    assert await harness.journal() == [("SIGNAL", "ENTER", None), ("RISK", "REJECT", "RISK_RECONCILE_PENDING")]
    assert harness.calls == []


@pytest.mark.asyncio
async def test_leverage_failure_sends_nothing_and_releases_the_entry_lock(harness: Harness) -> None:
    harness.world.fake.fail_next("set_leverage", Fault(FaultKind.UNAVAILABLE))
    gate_lock = harness.world.stream.entry_lock
    await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    assert (await harness.journal())[-1] == ("ORDER", "EXPIRED_UNEXECUTED", "LEVERAGE_FAILED")
    assert await harness.entries() == []
    assert "place_order" not in harness.calls
    assert not gate_lock.locked()


@pytest.mark.asyncio
async def test_hanging_leverage_is_bounded_by_the_rest_of_the_permit(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Пауза 429 не тримає лок бота й лок входів довше за залишок допуску (b2 §5 крок 14).
    monkeypatch.setattr(permit_module, "RISK_PERMIT_TTL_MS", 50)

    async def hang() -> None:
        await asyncio.Event().wait()

    harness.on_leverage = hang
    await asyncio.wait_for(harness.loop().on_candle(_candle()), timeout=5)
    assert (await harness.journal())[-1] == ("ORDER", "EXPIRED_UNEXECUTED", "LEVERAGE_FAILED")
    assert await harness.entries() == []
    assert not harness.world.stream.entry_lock.locked()


@pytest.mark.asyncio
async def test_entries_blocked_after_the_gate_decision_stop_the_write_ahead(harness: Harness) -> None:
    async def block() -> None:
        harness.world.stream.confirmed = False  # розрив WS / смерть задачі після рішення gate

    harness.on_leverage = block
    await harness.loop().on_candle(_candle())
    assert (await harness.journal())[-1] == ("ORDER", "EXPIRED_UNEXECUTED", "ENTRIES_NOT_CONFIRMED")
    assert await harness.entries() == []


@pytest.mark.asyncio
async def test_bot_paused_after_the_gate_decision_is_caught_by_check_entry_allowed(harness: Harness) -> None:
    async def pause() -> None:
        await harness.set_bot(status="PAUSED", pause_reasons=["MANUAL"])

    harness.on_leverage = pause
    await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    assert (await harness.journal())[-1] == ("ORDER", "EXPIRED_UNEXECUTED", "ENTRY_BLOCKED")
    assert await harness.entries() == []


@pytest.mark.asyncio
async def test_lost_process_lock_is_not_a_signal_refusal(harness: Harness) -> None:
    harness.world.lock.held = False
    with pytest.raises(RuntimeError, match="lock lost"):
        await harness.loop().on_candle(_candle())
    assert await harness.entries() == []
    assert harness.calls == []


# --- закриття сигналів і відновлення (ТЗ §6.3; b2 §5 «Відновлення») ---


async def _entry_order(harness: Harness, signal_id: uuid.UUID, **values: Any) -> uuid.UUID:
    async with harness.world.engine.begin() as conn:
        order_id: uuid.UUID = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account, harness.world.mode, harness.world.bot, signal_id=signal_id, **values
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
    return order_id


async def _status(harness: Harness, signal_id: uuid.UUID) -> str:
    async with harness.world.sessions() as session:
        status: str = (await session.execute(select(Signal.status).where(Signal.id == signal_id))).scalar_one()
    return status


@pytest.mark.asyncio
async def test_recovery_follows_the_order_and_never_makes_a_second_entry(harness: Harness) -> None:
    hours = [T - 4 * HOUR, T - 3 * HOUR, T - 2 * HOUR, T - HOUR]
    live, filled, rejected, canceled = [
        await harness.world.signal(entry_ms=ms, computed_at_ms=ms + 200, status="EXECUTING") for ms in hours
    ]
    await _entry_order(harness, live, state="OPEN")
    await _entry_order(harness, filled, state="FILLED", filled_qty=D("0.010"))
    rejected_order = await _entry_order(harness, rejected, state="REJECTED")
    await _entry_order(harness, canceled, state="CANCELED")
    await harness.loop().recover()
    assert await _status(harness, live) == "EXECUTING"
    assert await _status(harness, filled) == "DONE"
    assert await _status(harness, rejected) == "EXPIRED_UNEXECUTED"
    assert await _status(harness, canceled) == "EXPIRED_UNEXECUTED"
    journal = await harness.journal()
    assert ("ORDER", "EXPIRED_UNEXECUTED", "ENTRY_ORDER_REJECTED") in journal
    assert ("ORDER", "EXPIRED_UNEXECUTED", "ENTRY_ORDER_CANCELED") in journal
    async with harness.world.sessions() as session:
        linked = await session.scalar(
            select(DecisionLog.order_id).where(DecisionLog.reason_code == "ENTRY_ORDER_REJECTED")
        )
    assert linked == rejected_order
    assert harness.calls == []
    assert len(await harness.entries()) == 4


@pytest.mark.asyncio
async def test_recovery_of_a_fresh_signal_without_order_enters_once_through_the_gate(harness: Harness) -> None:
    signal = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200)
    loop = harness.loop()
    await loop.recover()
    assert await _status(harness, signal) == "EXECUTING"
    [entry] = await harness.entries()
    assert entry.signal_id == signal
    # Та сама свічка, що прийшла після відновлення, не дає ні другого сигналу, ні другого входу.
    await loop.on_candle(_candle())
    await loop.recover()
    assert len(await harness.signals()) == 1
    assert len(await harness.entries()) == 1
    assert harness.model.decisions == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["stale", "gate", "paused"])
async def test_recovery_without_order_expires_when_stale_or_refused(harness: Harness, case: str) -> None:
    if case == "stale":
        signal = await harness.world.signal(entry_ms=T - HOUR, computed_at_ms=T - HOUR + 200)
    else:
        signal = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200)
    if case == "gate":
        harness.world.stream.confirmed = False
    if case == "paused":
        await harness.set_bot(status="PAUSED", pause_reasons=["MANUAL"])
    await harness.loop().recover()
    assert await _status(harness, signal) == "EXPIRED_UNEXECUTED"
    assert await harness.entries() == []
    reason = {"stale": "SIGNAL_STALE", "gate": "RISK_RECONCILE_PENDING", "paused": "BOT_NOT_RUNNING"}[case]
    assert (await harness.journal())[-1][2] == reason


@pytest.mark.asyncio
async def test_terminal_entry_is_closed_on_the_next_candle_before_a_new_signal(harness: Harness) -> None:
    loop = harness.loop()
    await loop.on_candle(_candle())
    [first] = await harness.signals()
    async with harness.world.engine.begin() as conn:
        await conn.execute(update(Order).where(Order.signal_id == first.id).values(state="CANCELED"))
    harness.clock.set_now(T + HOUR + 300)
    harness.model.verdict = Verdict("SKIP", "NONE", D("0.3"), D("0.01"), "EDGE_BELOW_MIN")
    await loop.on_candle(_candle(T + HOUR))
    assert await _status(harness, first.id) == "EXPIRED_UNEXECUTED"
    statuses = sorted((row.entry_candle_open_time_ms, row.status) for row in await harness.signals())
    assert statuses == [(T, "EXPIRED_UNEXECUTED"), (T + HOUR, "EXPIRED_UNEXECUTED")]


# --- задача ---


@pytest.mark.asyncio
async def test_stopped_bot_ends_the_loop_without_touching_data(harness: Harness) -> None:
    await harness.set_bot(status="STOPPED")
    assert await harness.loop().on_candle(_candle()) is False
    assert harness.data.closed == []


@pytest.mark.asyncio
async def test_run_warms_up_then_processes_candles_until_stopped(harness: Harness) -> None:
    loop = harness.loop()
    harness.model.side = None
    await harness.feed.queue.put(_candle())
    task = asyncio.ensure_future(loop.run())
    for _ in range(200):
        if harness.data.closed:
            break
        await asyncio.sleep(0.01)
    assert harness.model.warmups == 1
    assert harness.data.closed == [T]
    await harness.set_bot(status="STOPPED")
    await harness.feed.queue.put(_candle(T + HOUR))
    await asyncio.wait_for(task, timeout=5)
    assert task.exception() is None


@pytest.mark.asyncio
async def test_run_dies_with_the_candle_feed(harness: Harness) -> None:
    harness.feed.fail = RuntimeError("feed config")
    with pytest.raises(RuntimeError, match="feed config"):
        await asyncio.wait_for(harness.loop().run(), timeout=5)


@pytest.mark.asyncio
async def test_signals_of_another_bot_are_not_touched(harness: Harness) -> None:
    other = await harness.world.add_bot("ETH/USDT:USDT")
    foreign = await harness.world.signal(bot=other, entry_ms=T - HOUR, computed_at_ms=T - HOUR + 200)
    await harness.loop().on_candle(_candle())
    async with harness.world.sessions() as session:
        total = await session.scalar(select(func.count()).select_from(Signal).where(Signal.bot_id == other))
    assert total == 1
    assert await _status(harness, foreign) == "NEW"  # stale, але не цього бота: його закриє свій цикл чи звірка
    assert len(await harness.signals()) == 1


def _context(harness: Harness, **overrides: Any) -> BotContext:
    values: dict[str, Any] = {
        "sessions": harness.world.sessions,
        "bot_id": harness.world.bot,
        "account_id": harness.world.account,
        "mode": ExchangeMode.DEMO,
        "adapter": harness.world.fake,
        "gate": harness.world.gate(),
        "stream": harness.stream,
        "market": harness.world.fake,
        "clock": harness.world.clock,
        "instance_lock": harness.world.lock,
        "bot_lock": harness.bot_lock,
        "host_id": HOST,
        "policy": POLICY,
        "sleeper": _sleep,
    }
    values.update(overrides)
    return BotContext(**values)


@pytest.mark.asyncio
async def test_run_bot_refuses_a_bot_of_another_account_or_mode(harness: Harness) -> None:
    with pytest.raises(ValueError, match="режиму"):
        await run_bot(_context(harness, mode=ExchangeMode.TESTNET))
    with pytest.raises(ValueError, match="акаунта"):
        await run_bot(_context(harness, account_id=uuid.uuid4()))
    with pytest.raises(LookupError):
        await run_bot(_context(harness, bot_id=uuid.uuid4()))


@pytest.mark.asyncio
async def test_run_bot_without_model_files_dies_before_any_data(harness: Harness) -> None:
    # Модель світу gate зареєстрована без каталогу артефакту: `load_registered_model` — `ArtifactError`.
    with pytest.raises(ArtifactError):
        await run_bot(_context(harness))
    assert harness.world.fake.calls_to("fetch_candles") == []
    assert await harness.signals() == []
