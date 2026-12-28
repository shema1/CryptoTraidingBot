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
from app.core.clock import CLOCK_DRIFT_LIMIT_MS, FakeClock
from app.exchange.bybit import ExchangeMode
from app.exchange.fake import Fault, FaultKind
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    Candle,
    ExecType,
    Fill,
    OrderAck,
    OrderType,
    PlaceOrderRequest,
    PositionSide,
    Side,
    StopOrderType,
    Timeframe,
)
from app.ml.artifacts import ArtifactError
from app.ml.backtest import BacktestReason
from app.ml.features import FEATURE_LOOKBACK_BARS, FeatureBuffer, FeatureRows, feature_schema_hash
from app.ml.trade_sim import SimCandle, atr_before_entry
from app.protection.positions import apply_fill
from app.reconcile.orders import apply_exchange_order
from app.trading.bot_data import WindowCheck
from app.trading.bot_loop import BotContext, BotLoop, Verdict, run_bot
from app.trading.candle_feed import CandleSource, ClosedCandle
from app.trading.entry_timeout import EntryTimeouts
from app.trading.fills import backfill_fills, ingest_fill
from app.trading.model_swap import ModelSwap
from app.trading.models import Bot, DecisionLog, Order, OrderEvent, Position, Signal
from app.trading.models import Fill as Fill_
from app.trading.slippage import SLIPPAGE_SERIES, slippage_atr
from app.trading.submission import SubmissionPolicy
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.db.factories import fill_values, order_values, position_values, signal_values
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.funding_interval import funding_interval
from tests.risk.gate_world import COLUMNS, HOST, PRICE, World, build_world, gate_engine, instrument_upsert
from tests.rules_rejected import rejected_exit, restored_rules

__all__ = ["gate_engine", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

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
        self.horizon = 24
        self.source_set: frozenset[str] = frozenset()
        self.warm_error: Exception | None = None
        self.mechanical = False
        self.warm_rows: list[FeatureRows] = []

    @property
    def version(self) -> str:
        return self._version

    @property
    def sources(self) -> frozenset[str]:
        return self.source_set

    @property
    def horizon_bars(self) -> int:
        return self.horizon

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
        self.warm_rows.append(row)
        if self.warm_error is not None:
            raise self.warm_error


class StubData:
    """Дані бота: вікно ціле (або ні), ряд правила — синтетичний."""

    def __init__(self, sources: frozenset[str] = frozenset()) -> None:
        self.buffer = FeatureBuffer(SYMBOL, enabled_sources=())
        self.sources = sources
        self.whole = True
        self.closed: list[int] = []
        self.closed_calls = 0
        self.checks: list[int] = []
        self.opens: dict[int, Decimal] = {}
        self.open_error: Exception | None = None
        self.aclosed = 0

    async def on_closed(self, candle: Any) -> WindowCheck:
        self.closed_calls += 1
        decision_ms = int(candle.open_time_ms) + HOUR
        self.closed.append(decision_ms)
        return WindowCheck(decision_ms, (), _row(decision_ms) if self.whole else None)

    async def check(self, decision_ms: int) -> WindowCheck:
        self.checks.append(decision_ms)
        return WindowCheck(decision_ms, (), _row(decision_ms) if self.whole else None)

    def entry_series(self, decision_ms: int, entry_open: Decimal) -> tuple[SimCandle, ...]:
        return _series(decision_ms, entry_open)

    def candle_open(self, open_time_ms: int) -> Decimal | None:
        if self.open_error is not None:
            raise self.open_error
        return self.opens.get(open_time_ms)

    async def aclose(self) -> None:
        self.aclosed += 1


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


async def _sleep_forever(_ms: int) -> None:
    """Сон таймера `entry_timeout_s` у тестах циклу: один прохід на старті, далі проходи — явним `check()`."""
    await asyncio.Event().wait()


class StubTimeStop:
    """Виконавець time-stop акаунта (`TimeStopWaker`): пробудження і чи тримав цикл лок бота в момент виклику; межа
    свічки (`exchange_ms`) і скільки разів до цього моменту спрацював крок даних `on_closed` (T5.12)."""

    def __init__(self, bot_lock: asyncio.Lock, data: StubData) -> None:
        self.bot_lock = bot_lock
        self.data = data
        self.wakes: list[tuple[str, bool]] = []
        self.boundaries: list[tuple[int | None, int]] = []

    def wake(self, reason: str, *, exchange_ms: int | None = None) -> None:
        self.wakes.append((reason, self.bot_lock.locked()))
        self.boundaries.append((exchange_ms, self.data.closed_calls))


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

        real_cancel = world.fake.cancel_order

        async def cancel(
            *,
            priority: RequestPriority,
            symbol: str,
            client_order_id: str | None = None,
            exchange_order_id: str | None = None,
        ) -> None:
            self.calls.append("cancel_order")
            self.priorities.append(priority)
            await real_cancel(
                priority=priority, symbol=symbol, client_order_id=client_order_id, exchange_order_id=exchange_order_id
            )

        self.on_leverage: Any = None
        self.timer_sleep: Any = _sleep_forever
        world.fake.place_order = place  # type: ignore[method-assign]
        world.fake.set_leverage = leverage  # type: ignore[method-assign]
        world.fake.cancel_order = cancel  # type: ignore[method-assign]
        self.timeouts = self.entry_timeouts()
        self.time_stop = StubTimeStop(self.bot_lock, self.data)
        # `MODEL_SWAP`: моделі за версією (файли — межа процесу) і буфери, які будує процедура для нових джерел.
        self.models: dict[str, StubModel] = {world.model: self.model}
        self.load_error: Exception | None = None
        self.build_error: Exception | None = None
        self.built: list[StubData] = []

    async def load_model(self, model_version: str) -> StubModel:
        if self.load_error is not None:
            raise self.load_error
        return self.models.setdefault(model_version, StubModel(model_version))

    async def build_data(self, sources: frozenset[str]) -> StubData:
        if self.build_error is not None:
            raise self.build_error
        data = StubData(sources)
        self.built.append(data)
        return data

    def model_swap(self) -> ModelSwap[Any, Any]:
        return ModelSwap(
            self.world.sessions,
            self.world.fake,
            bot_id=self.world.bot,
            account_id=self.world.account,
            symbol=SYMBOL,
            mode=self.world.mode,
            load_model=self.load_model,
            build_data=self.build_data,
            reconcile=self.stream.trigger,
        )

    def entry_timeouts(self) -> EntryTimeouts:
        return EntryTimeouts(
            self.world.sessions,
            self.world.fake,
            bot_id=self.world.bot,
            account_id=self.world.account,
            timeout_s=30,
            reconcile=self.stream.trigger,
            sleeper=lambda ms: self.timer_sleep(ms),
            jitter=lambda ms: ms,  # без jitter: межі повтору в тестах точні
        )

    def loop(self, **overrides: Any) -> BotLoop:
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
            entry_timeouts=self.timeouts,
            time_stop=self.time_stop,
            model_swap=self.model_swap(),
            **overrides,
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
@pytest.mark.parametrize("status", ["RUNNING", "PAUSED", "RECONCILING", "ERROR"])
async def test_every_candle_wakes_the_time_stop_executor_whatever_the_status(harness: Harness, status: str) -> None:
    """b2 §5 крок 2: time-stop не пропускається ніколи — ні без кандидата входу, ні в `PAUSED` / `ERROR`. Цикл лише
    будить виконавця акаунта (синхронно, без мережі під локом бота, b2 §11); відправку веде виконавець."""
    await harness.set_bot(status=status, pause_reasons=["MANUAL"] if status == "PAUSED" else [])
    await harness.loop().on_candle(_candle())
    assert harness.time_stop.wakes == [("candle", True)]


@pytest.mark.asyncio
async def test_candle_wakes_the_time_stop_executor_with_its_boundary_before_the_data_step(harness: Harness) -> None:
    """T5.12 (рев'ю T5.3): межа свічки (`T` — кінець закритої свічки за часом біржі) іде у `wake`, і пробудження — до
    `on_closed`: докачування даних (REST) не затримує закриття, а локальний годинник, що ще до межі (дрейф < 1 с),
    не відкладає його до тіку виконавця."""
    await harness.loop().on_candle(_candle())
    assert harness.time_stop.boundaries == [(T, 0)]
    assert harness.data.closed_calls == 1


@pytest.mark.asyncio
async def test_stopped_bot_does_not_wake_the_time_stop_executor(harness: Harness) -> None:
    await harness.set_bot(status="STOPPED")
    assert await harness.loop().on_candle(_candle()) is False
    assert harness.time_stop.wakes == []


async def _entry_numbers(harness: Harness) -> list[tuple[str, int | None, Decimal | None, Decimal | None]]:
    async with harness.world.sessions() as session:
        rows = (
            await session.execute(
                select(Signal.decision, Signal.max_hold_bars, Signal.reference_price, Signal.entry_atr).where(
                    Signal.bot_id == harness.world.bot
                )
            )
        ).all()
    return [(row.decision, row.max_hold_bars, row.reference_price, row.entry_atr) for row in rows]


# --- time-stop: числа входу на сигналі (T5.3 1/3, b2 §6) ---


@pytest.mark.asyncio
async def test_enter_signal_records_max_hold_bars_open_and_atr(harness: Harness) -> None:
    """`max_hold_bars` = `horizon_bars` моделі (бот не скоротив), `open[t]` і ATR(t-1) — ті, що пішли в gate."""
    await harness.loop().on_candle(_candle())
    atr = atr_before_entry(_series(T, PRICE), FEATURE_LOOKBACK_BARS + 1)
    assert await _entry_numbers(harness) == [("ENTER", 24, PRICE, atr)]
    [entry] = await harness.entries()
    assert entry.state == "OPEN"


@pytest.mark.asyncio
@pytest.mark.parametrize(("configured", "expected"), [(6, 6), (24, 24), (100, 24)], ids=["shorter", "equal", "longer"])
async def test_bot_may_only_shorten_the_hold(harness: Harness, configured: int, expected: int) -> None:
    await harness.set_bot(config={"max_hold_bars": configured})
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    [(decision, bars, _, _)] = await _entry_numbers(harness)
    assert (decision, bars) == ("ENTER", expected)
    clamped = [log for log in logs if log["event"] == "bot_max_hold_bars_clamped"]
    assert len(clamped) == (1 if configured > expected else 0)
    assert len(await harness.entries()) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", ["6", 0, True, 2.5], ids=repr)
async def test_broken_max_hold_bars_setting_refuses_the_entry(harness: Harness, configured: object) -> None:
    """Невідомо, скільки тримати позицію, — входу немає (fail-closed): сигнал `EXPIRED_UNEXECUTED`, без gate."""
    await harness.set_bot(config={"max_hold_bars": configured})
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    assert await harness.journal() == [
        ("SIGNAL", "ENTER", None),
        ("SIGNAL", "EXPIRED_UNEXECUTED", "MAX_HOLD_BARS_INVALID"),
    ]
    assert await harness.entries() == []
    assert "place_order" not in harness.calls
    assert [log["log_level"] for log in logs if log["event"] == "bot_max_hold_bars_invalid"] == ["error"]


@pytest.mark.asyncio
async def test_skip_signal_keeps_open_and_atr_without_hold(harness: Harness) -> None:
    harness.model.verdict = Verdict("SKIP", "NONE", D("0.31"), D("-0.1"), "CONFIDENCE_BELOW_MIN")
    await harness.loop().on_candle(_candle())
    atr = atr_before_entry(_series(T, PRICE), FEATURE_LOOKBACK_BARS + 1)
    assert await _entry_numbers(harness) == [("SKIP", None, PRICE, atr)]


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
async def test_rules_the_exchange_rejected_expire_the_signal_without_an_order(harness: Harness) -> None:
    """T3.14: доки правила не перечитано після відмови біржі, сигнал згасає без входу, а бот не на паузі."""
    world = harness.world
    async with restored_rules(world.engine, world.mode):
        await rejected_exit(world.sessions, world.fake, account=world.account, bot=world.bot, mode=world.mode)
        harness.calls.clear()
        await harness.loop().on_candle(_candle())
        [signal] = await harness.signals()
        assert signal.status == "EXPIRED_UNEXECUTED"
        assert await harness.journal() == [
            ("SIGNAL", "ENTER", None),
            ("SIGNAL", "EXPIRED_UNEXECUTED", "INSTRUMENT_BLOCKED"),
        ]
        assert harness.calls == []
        assert await harness.entries() == []
    async with world.sessions() as session:
        details = await session.scalar(
            select(DecisionLog.details).where(
                DecisionLog.bot_id == world.bot, DecisionLog.reason_code == "INSTRUMENT_BLOCKED"
            )
        )
        status = await session.scalar(select(Bot.status).where(Bot.id == world.bot))
    assert details is not None
    assert details["block"] == "INSTRUMENT_RULES_REJECTED"
    assert status == "RUNNING"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
@pytest.mark.parametrize(
    ("cached", "quoted", "stage", "reason", "source", "actual"),
    [
        (240, 240, "SIGNAL", "INSTRUMENT_BLOCKED", "cache", 240),
        (None, 480, "SIGNAL", "INSTRUMENT_BLOCKED", "cache", None),
        (480, 60, "RISK", "RISK_INSTRUMENT", "ticker", 60),
        (480, None, "RISK", "RISK_INSTRUMENT", "ticker", None),
    ],
    ids=["cache-240", "cache-null", "ticker-60", "ticker-broken"],
)
async def test_unsupported_funding_interval_expires_the_signal_without_an_order(
    gate_engine: AsyncEngine,
    fake_clock: FakeClock,
    mode: str,
    cached: int | None,
    quoted: int | None,
    stage: str,
    reason: str,
    source: str,
    actual: int | None,
) -> None:
    """T2.31: кеш відсікає вхід до gate, свіже котирування — у gate. Однаково в усіх режимах, бот не на паузі."""
    world = await build_world(gate_engine, mode=mode, model_status="APPROVED" if mode == "live" else "CANDIDATE")
    fake_clock.set_now(T + 300)
    harness = Harness(world, fake_clock)
    async with funding_interval(gate_engine, world.fake, cached=cached, quoted=quoted, mode=mode):
        await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    journal = await harness.journal()
    assert reason in {code for logged, _decision, code in journal if logged == stage}
    assert harness.calls == []  # ні `set_leverage`, ні `place_order`
    assert await harness.entries() == []
    async with world.sessions() as session:
        stmt = select(DecisionLog.details).where(
            DecisionLog.bot_id == world.bot, DecisionLog.stage == stage, DecisionLog.reason_code == reason
        )
        [details] = (await session.scalars(stmt)).all()
        status = await session.scalar(select(Bot.status).where(Bot.id == world.bot))
    assert details is not None
    assert (details["block"], details["source"], details["funding_interval_min"]) == (
        "INSTRUMENT_FUNDING_INTERVAL",
        source,
        actual,
    )
    assert status == "RUNNING"


async def _closed_trade(harness: Harness, *, r: str, corridor: Any, closed_at_ms: int = T - 5 * HOUR) -> uuid.UUID:
    """Закрита угода бота з результатом `r` R (бюджет стопа 100 × 0.010 = 1 USDT) і коридор моделі `corridor`."""
    from app.ml.models import ModelArtifact

    world = harness.world
    previous = await world.signal(entry_ms=T - 10 * HOUR, status="DONE")
    async with world.engine.begin() as conn:
        await conn.execute(
            update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(live_corridor=corridor)
        )
        order = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        world.account,
                        world.mode,
                        world.bot,
                        signal_id=previous,
                        state="FILLED",
                        filled_qty=D("0.010"),
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
        await conn.execute(
            insert(DecisionLog).values(
                bot_id=world.bot,
                signal_id=previous,
                order_id=order,
                stage="RISK",
                decision="APPROVE",
                details={"loss_per_unit": "100"},
                ts_ms=T - 10 * HOUR,
            )
        )
        position: uuid.UUID = (
            await conn.execute(
                insert(Position)
                .values(
                    position_values(
                        world.bot,
                        world.account,
                        mode=world.mode,
                        status="CLOSED",
                        qty=D(0),
                        signal_id=previous,
                        model_version=world.model,
                        realized_pnl=D(r),
                        opened_at_ms=T - 10 * HOUR,
                        closed_at_ms=closed_at_ms,
                    )
                )
                .returning(Position.id)
            )
        ).scalar_one()
        # Виконаний вхід прив'язаний до своєї позиції — інакше гейт бачить fill без позиції (`RISK_UNPROTECTED`).
        await conn.execute(update(Order).where(Order.id == order).values(position_id=position))
    return position


@pytest.mark.asyncio
async def test_trade_below_the_corridor_pauses_the_bot_before_the_next_entry(harness: Harness) -> None:
    from app.trading.models import Bot

    # ТЗ §5.7: оцінка закритої угоди — на свічці до кандидата, тож вхід цієї свічки вже бачить паузу.
    await _closed_trade(harness, r="-1", corridor={"n_trades": [1], "p5_cum_r": ["-0.5"], "max_loss_streak": 5})
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    async with harness.world.sessions() as session:
        row = (await session.execute(select(Bot.status, Bot.pause_reasons).where(Bot.id == harness.world.bot))).one()
    assert (row.status, list(row.pause_reasons)) == ("PAUSED", ["MODEL_UNDERPERFORMS"])
    assert ("SIGNAL", "EXPIRED_UNEXECUTED", "BOT_NOT_RUNNING") in await harness.journal()
    assert harness.calls == []
    assert [entry["log_level"] for entry in logs if entry["event"] == "model_underperforms"] == ["critical"]


@pytest.mark.asyncio
async def test_trade_inside_the_corridor_is_evaluated_and_the_entry_goes_through(harness: Harness) -> None:
    from app.trading.models import Bot, BotTradeResultRow

    # Позитивний шлях: угода в межах коридору оцінюється на тій самій свічці, і вхід не блокується.
    position = await _closed_trade(
        harness, r="-0.2", corridor={"n_trades": [1], "p5_cum_r": ["-0.5"], "max_loss_streak": 5}
    )
    await harness.loop().on_candle(_candle())
    async with harness.world.sessions() as session:
        result = (
            await session.execute(
                select(BotTradeResultRow.outcome, BotTradeResultRow.r_multiple, BotTradeResultRow.paused).where(
                    BotTradeResultRow.position_id == position
                )
            )
        ).one()
        status = await session.scalar(select(Bot.status).where(Bot.id == harness.world.bot))
    assert (result.outcome, result.r_multiple, result.paused) == ("MEASURED", D("-0.2"), False)
    assert status == "RUNNING"
    assert harness.calls.count("place_order") == 1
    signals = {row.entry_candle_open_time_ms: row.status for row in await harness.signals()}
    assert signals[T] == "EXECUTING"
    assert not [row for row in await harness.journal() if row[2] == "CORRIDOR_PENDING"]


@pytest.mark.asyncio
async def test_recovery_evaluates_closed_trades_before_settling_signals(harness: Harness) -> None:
    from app.trading.models import Bot

    # Після рестарту оцінка йде до відновлення сигналів (рев'ю T5.8): свіжий сигнал без ордера не входить, якщо
    # угода, закрита до рестарту, вже порушила коридор.
    await _closed_trade(harness, r="-1", corridor={"n_trades": [1], "p5_cum_r": ["-0.5"], "max_loss_streak": 5})
    signal = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200)
    await harness.loop().recover()
    async with harness.world.sessions() as session:
        row = (await session.execute(select(Bot.status, Bot.pause_reasons).where(Bot.id == harness.world.bot))).one()
    assert (row.status, list(row.pause_reasons)) == ("PAUSED", ["MODEL_UNDERPERFORMS"])
    assert await _status(harness, signal) == "EXPIRED_UNEXECUTED"
    assert "place_order" not in harness.calls


@pytest.mark.asyncio
async def test_closed_trade_the_corridor_cannot_evaluate_blocks_entries(harness: Harness) -> None:
    # Fail-closed (рішення 0049): збій оцінки не пропускає правило зупинки — вхід `CORRIDOR_PENDING`.
    await _closed_trade(harness, r="-1", corridor={"broken": True})
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    signals = {row.entry_candle_open_time_ms: row.status for row in await harness.signals()}
    assert signals[T] == "EXPIRED_UNEXECUTED"
    assert ("SIGNAL", "EXPIRED_UNEXECUTED", "CORRIDOR_PENDING") in await harness.journal()
    assert harness.calls == []
    # Стійкий збій не мовчить: бот у `RUNNING` не торгує, тож людина має знати (рев'ю T5.8).
    assert [entry["log_level"] for entry in logs if entry["event"] == "corridor_evaluation_failed"] == ["critical"]


# --- свічка, на `open` якої бот ще тримав позицію (T5.20, рішення 0056) ---

# Код відмови — той самий, що в бектесті.
_POSITION_OPEN_JOURNAL = [
    ("SIGNAL", "ENTER", None),
    ("SIGNAL", "EXPIRED_UNEXECUTED", BacktestReason.POSITION_OPEN.value),
]
_WIDE_CORRIDOR = {"n_trades": [1], "p5_cum_r": ["-0.5"], "max_loss_streak": 5}


async def _held_position(harness: Harness, *, closed_at_ms: int | None, status: str = "CLOSED") -> uuid.UUID:
    """Позиція бота без сигналу (коридор її не оцінює), закрита з прибутком — cooldown гейту входу не заважає; без
    `closed_at_ms` — `OPEN`."""
    closed = {} if closed_at_ms is None else {"status": status, "closed_at_ms": closed_at_ms, "realized_pnl": D("5")}
    async with harness.world.engine.begin() as conn:
        position_id: uuid.UUID = (
            await conn.execute(
                insert(Position)
                .values(
                    position_values(
                        harness.world.bot,
                        harness.world.account,
                        mode=harness.world.mode,
                        opened_at_ms=T - 10 * HOUR,
                        **closed,
                    )
                )
                .returning(Position.id)
            )
        ).scalar_one()
    return position_id


async def _exit_order(
    harness: Harness, position_id: uuid.UUID, *, exit_reason: str, filled: str, state: str = "FILLED"
) -> uuid.UUID:
    """Вихід бота з позиції 0.010, виконаний на `filled`."""
    async with harness.world.engine.begin() as conn:
        order_id: uuid.UUID = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        harness.world.bot,
                        origin="BOT",
                        side="SELL",
                        reduce_only=True,
                        position_id=position_id,
                        exit_reason=exit_reason,
                        state=state,
                        filled_qty=D(filled),
                        exchange_order_id=f"ex-exit-{uuid.uuid4().hex}",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
    return order_id


async def _refusal_details(harness: Harness) -> dict[str, Any]:
    """`details` єдиної відмови `POSITION_OPEN` у журналі."""
    async with harness.world.sessions() as session:
        details: dict[str, Any] = (
            await session.execute(
                select(DecisionLog.details).where(
                    DecisionLog.bot_id == harness.world.bot, DecisionLog.reason_code == "POSITION_OPEN"
                )
            )
        ).scalar_one()
    return details


async def _signal_statuses(harness: Harness) -> dict[int, str]:
    return {row.entry_candle_open_time_ms: row.status for row in await harness.signals()}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["CLOSED", "CLOSED_EXTERNALLY"])
@pytest.mark.parametrize("offset", [0, 1, 200], ids=["at_open", "after_1ms", "after_200ms"])
async def test_position_closed_on_the_entry_candle_refuses_the_entry(
    harness: Harness, offset: int, status: str
) -> None:
    """На `open[t]` бот ще тримав позицію: бектест на `t` не входить ніколи — live теж, хоч закриття вже в БД."""
    position = await _held_position(harness, closed_at_ms=T + offset, status=status)
    await harness.loop().on_candle(_candle())
    assert await _signal_statuses(harness) == {T: "EXPIRED_UNEXECUTED"}
    assert await harness.journal() == _POSITION_OPEN_JOURNAL
    assert await _refusal_details(harness) == {"position_id": str(position), "closed_at_ms": T + offset}
    assert harness.calls == []
    # Відмова — лише про вхід: виконавця time-stop розбуджено раніше, до кроку даних.
    assert harness.time_stop.boundaries == [(T, 0)]


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_reason", [None, "MANUAL_CLOSE"], ids=["exchange_stop", "manual"])
@pytest.mark.parametrize("offset", [1, 500], ids=["1ms", "500ms"])
async def test_position_closed_inside_the_previous_candle_does_not_refuse_the_entry(
    harness: Harness, offset: int, exit_reason: str | None
) -> None:
    """Вихід усередині `t-1`, що не time-stop, входу на `t` не забороняє — як у бектесті."""
    position = await _held_position(harness, closed_at_ms=T - offset)
    if exit_reason is not None:
        await _exit_order(harness, position, exit_reason=exit_reason, filled="0.010")
    await harness.loop().on_candle(_candle())
    assert await _signal_statuses(harness) == {T: "EXECUTING"}
    assert harness.calls.count("place_order") == 1


@pytest.mark.asyncio
async def test_refusal_lasts_one_candle(harness: Harness) -> None:
    await _held_position(harness, closed_at_ms=T - HOUR + 200)
    loop = harness.loop()
    harness.clock.set_now(T - HOUR + 300)
    await loop.on_candle(_candle(T - HOUR))
    assert harness.calls == []
    harness.clock.set_now(T + 300)
    await loop.on_candle(_candle())
    assert await _signal_statuses(harness) == {T - HOUR: "EXPIRED_UNEXECUTED", T: "EXECUTING"}
    assert harness.calls.count("place_order") == 1


@pytest.mark.asyncio
async def test_late_candle_with_a_close_after_its_open_is_position_open_not_stale(harness: Harness) -> None:
    # Порядок відмов — як у бектесті: `POSITION_OPEN` раніше за вік сигналу.
    await _held_position(harness, closed_at_ms=T - HOUR + 30_000)
    loop = harness.loop()
    harness.clock.set_now(T - HOUR + 60_000)
    await loop.on_candle(_candle(T - HOUR))
    assert await harness.journal() == _POSITION_OPEN_JOURNAL
    harness.clock.set_now(T + 300)
    await loop.on_candle(_candle())
    assert (await _signal_statuses(harness))[T] == "EXECUTING"


@pytest.mark.asyncio
async def test_position_closed_during_the_data_step_refuses_the_entry(harness: Harness) -> None:
    """Гонка: на початку свічки позиція `OPEN`, а закриття записано, поки цикл докачує дані."""
    position = await _held_position(harness, closed_at_ms=None)
    on_closed = harness.data.on_closed

    async def closing(candle: Any) -> WindowCheck:
        async with harness.world.engine.begin() as conn:
            await conn.execute(
                update(Position)
                .where(Position.id == position)
                .values(status="CLOSED", closed_at_ms=T + 50, realized_pnl=D("5"))
            )
        return await on_closed(candle)

    harness.data.on_closed = closing  # type: ignore[method-assign]
    await harness.loop().on_candle(_candle())
    assert await harness.journal() == _POSITION_OPEN_JOURNAL
    assert (await _refusal_details(harness))["closed_at_ms"] == T + 50
    assert harness.calls == []


@pytest.mark.asyncio
async def test_trade_closed_and_evaluated_before_the_refusal_check_is_still_position_open(harness: Harness) -> None:
    """Сама діра T5.20: угоду закрито на `t` і вже оцінено коридором, тож `CORRIDOR_PENDING` її не ловить."""
    from app.trading.models import BotTradeResultRow

    position = await _closed_trade(harness, r="0.5", corridor=_WIDE_CORRIDOR, closed_at_ms=T + 200)
    await harness.loop().on_candle(_candle())
    async with harness.world.sessions() as session:
        evaluated = await session.scalar(
            select(func.count()).select_from(BotTradeResultRow).where(BotTradeResultRow.position_id == position)
        )
    assert evaluated == 1
    assert (await _signal_statuses(harness))[T] == "EXPIRED_UNEXECUTED"
    assert await _refusal_details(harness) == {"position_id": str(position), "closed_at_ms": T + 200}
    assert harness.calls == []


@pytest.mark.asyncio
async def test_trade_closed_after_the_corridor_step_is_position_open_not_corridor_pending(harness: Harness) -> None:
    async def closing(open_time_ms: int, *, deadline_ms: int) -> Decimal | None:
        await _closed_trade(harness, r="0.5", corridor=_WIDE_CORRIDOR, closed_at_ms=T + 200)
        return PRICE

    harness.feed.open_price = closing  # type: ignore[method-assign]
    await harness.loop().on_candle(_candle())
    reasons = [row[2] for row in await harness.journal()]
    assert "POSITION_OPEN" in reasons
    assert "CORRIDOR_PENDING" not in reasons
    assert harness.calls == []


@pytest.mark.asyncio
async def test_refusal_names_the_latest_of_several_closed_positions(harness: Harness) -> None:
    await _held_position(harness, closed_at_ms=T - 2 * HOUR)
    latest = await _held_position(harness, closed_at_ms=T + 200)
    await _held_position(harness, closed_at_ms=T + 100)
    await harness.loop().on_candle(_candle())
    assert await _refusal_details(harness) == {"position_id": str(latest), "closed_at_ms": T + 200}


@pytest.mark.asyncio
async def test_refusal_names_the_open_position_before_a_recently_closed_one(harness: Harness) -> None:
    await _held_position(harness, closed_at_ms=T + 200)
    opened = await _held_position(harness, closed_at_ms=None)
    await harness.loop().on_candle(_candle())
    assert await _refusal_details(harness) == {"position_id": str(opened)}


@pytest.mark.asyncio
async def test_recently_closed_position_of_another_bot_does_not_refuse_the_entry(harness: Harness) -> None:
    other = await harness.world.add_bot("ETH/USDT:USDT")
    async with harness.world.engine.begin() as conn:
        await conn.execute(
            insert(Position).values(
                position_values(
                    other,
                    harness.world.account,
                    mode=harness.world.mode,
                    symbol="ETH/USDT:USDT",
                    status="CLOSED",
                    closed_at_ms=T + 200,
                    realized_pnl=D("5"),
                )
            )
        )
    await harness.loop().on_candle(_candle())
    assert await _signal_statuses(harness) == {T: "EXECUTING"}


@pytest.mark.asyncio
async def test_skip_with_a_recently_closed_position_keeps_its_own_reason(harness: Harness) -> None:
    await _held_position(harness, closed_at_ms=T + 200)
    harness.model.verdict = Verdict("SKIP", "NONE", D("0.3"), D("0.01"), "EDGE_BELOW_MIN")
    await harness.loop().on_candle(_candle())
    assert await harness.journal() == [("SIGNAL", "SKIP", "EDGE_BELOW_MIN")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("offset", "refused"),
    [(1, True), (CLOCK_DRIFT_LIMIT_MS, True), (CLOCK_DRIFT_LIMIT_MS + 1, False)],
    ids=["1ms", "at_limit", "beyond_limit"],
)
async def test_time_stop_filled_just_before_the_open_refuses_within_the_clock_drift(
    harness: Harness, offset: int, refused: bool
) -> None:
    """Локальний годинник попереду біржі: time-stop свічки `t` виконався за мить до `T`; у бектесті — на `t`."""
    position = await _held_position(harness, closed_at_ms=T - offset)
    await _exit_order(harness, position, exit_reason="TIME_STOP", filled="0.010")
    await harness.loop().on_candle(_candle())
    assert await _signal_statuses(harness) == {T: "EXPIRED_UNEXECUTED" if refused else "EXECUTING"}
    if refused:
        assert await _refusal_details(harness) == {"position_id": str(position), "closed_at_ms": T - offset}
        assert harness.calls == []


@pytest.mark.asyncio
async def test_time_stop_order_without_fills_is_not_a_time_stop_exit(harness: Harness) -> None:
    # Time-stop відхилено, а позицію закрив біржовий SL усередині `t-1`: вхід на `t` дозволений.
    position = await _held_position(harness, closed_at_ms=T - 500)
    await _exit_order(harness, position, exit_reason="TIME_STOP", filled="0", state="REJECTED")
    await harness.loop().on_candle(_candle())
    assert await _signal_statuses(harness) == {T: "EXECUTING"}


@pytest.mark.asyncio
async def test_time_stop_of_an_older_position_does_not_count_for_the_last_one(harness: Harness) -> None:
    # Виконаний time-stop — старої позиції; останню закрив біржовий SL усередині `t-1`: вхід на `t` дозволений.
    older = await _held_position(harness, closed_at_ms=T - 5 * HOUR)
    await _exit_order(harness, older, exit_reason="TIME_STOP", filled="0.010")
    await _held_position(harness, closed_at_ms=T - 500)
    await harness.loop().on_candle(_candle())
    assert await _signal_statuses(harness) == {T: "EXECUTING"}
    assert harness.calls.count("place_order") == 1


@pytest.mark.asyncio
async def test_time_stop_finished_by_a_retry_order_refuses_the_entry(harness: Harness) -> None:
    position = await _held_position(harness, closed_at_ms=T - 300)
    await _exit_order(harness, position, exit_reason="TIME_STOP", filled="0", state="REJECTED")
    await _exit_order(harness, position, exit_reason="TIME_STOP", filled="0.010")
    await harness.loop().on_candle(_candle())
    assert await harness.journal() == _POSITION_OPEN_JOURNAL
    assert harness.calls == []


async def _position_from_fills(harness: Harness) -> uuid.UUID:
    """`OPEN`-позиція 0.010, створена справжнім `apply_fill` з fill входу."""
    signal = await harness.world.signal(entry_ms=T - 10 * HOUR, status="DONE")
    entry = await _entry_order(harness, signal, state="FILLED", filled_qty=D("0.010"))
    async with harness.world.engine.begin() as conn:
        values = fill_values(entry, harness.world.account, harness.world.mode, f"e-in-{uuid.uuid4().hex}")
        values.update(price=PRICE, ts_ms=T - 10 * HOUR + 500)
        await conn.execute(insert(Fill_).values(values))
    async with harness.world.sessions() as session, session.begin():
        change = await apply_fill(session, account_id=harness.world.account, order_id=entry)
    assert change is not None
    assert change.status == "OPEN"
    return change.position_id


async def _stop_loss_fill(harness: Harness, exchange_order_id: str, *, qty: str, ts_ms: int) -> str:
    """Fill біржового SL справжнім шляхом (`ingest_fill` → `apply_fill`). Повертає статус позиції."""
    fill = Fill(
        exec_id=f"e-sl-{uuid.uuid4().hex}",
        symbol=SYMBOL,
        exchange_order_id=exchange_order_id,
        client_order_id=None,
        side=Side.SELL,
        price=PRICE,
        qty=D(qty),
        fee=D("0.1"),
        fee_currency="USDT",
        is_maker=False,
        exec_type=ExecType.TRADE,
        ts_ms=ts_ms,
        stop_order_type=StopOrderType.STOP_LOSS,
    )
    result = await ingest_fill(harness.world.sessions, account_id=harness.world.account, fill=fill, source="WS")
    assert result.order_id is not None
    async with harness.world.sessions() as session, session.begin():
        change = await apply_fill(session, account_id=harness.world.account, order_id=result.order_id)
    assert change is not None
    return change.status


@pytest.mark.asyncio
async def test_exit_filled_on_both_sides_of_the_open_refuses_the_entry(harness: Harness) -> None:
    """Частина виходу до `T`, решта після: час закриття — останній fill, на `open[t]` позиція ще була."""
    position = await _position_from_fills(harness)
    order = f"ex-{uuid.uuid4().hex}"
    assert await _stop_loss_fill(harness, order, qty="0.004", ts_ms=T - 200) == "OPEN"
    assert await _stop_loss_fill(harness, order, qty="0.006", ts_ms=T + 200) == "CLOSED"
    await harness.loop().on_candle(_candle())
    assert await _refusal_details(harness) == {"position_id": str(position), "closed_at_ms": T + 200}
    assert harness.calls == []


@pytest.mark.asyncio
async def test_partial_time_stop_finished_by_the_stop_loss_refuses_the_entry(harness: Harness) -> None:
    """Time-stop виконався частково, решту о `T − 500` закрив SL: досить будь-якого fill time-stop-ордера."""
    position = await _position_from_fills(harness)
    exit_order = await _exit_order(harness, position, exit_reason="TIME_STOP", filled="0.004", state="CANCELED")
    async with harness.world.engine.begin() as conn:
        values = fill_values(exit_order, harness.world.account, harness.world.mode, f"e-ts-{uuid.uuid4().hex}")
        values.update(side="SELL", qty=D("0.004"), price=PRICE, ts_ms=T - 700)
        await conn.execute(insert(Fill_).values(values))
    assert await _stop_loss_fill(harness, f"ex-{uuid.uuid4().hex}", qty="0.006", ts_ms=T - 500) == "CLOSED"
    await harness.loop().on_candle(_candle())
    assert await _refusal_details(harness) == {"position_id": str(position), "closed_at_ms": T - 500}
    assert harness.calls == []


def _future_closes(logs: Sequence[Any]) -> list[Any]:
    return [entry for entry in logs if entry["event"] == "bot_position_closed_in_future"]


@pytest.mark.asyncio
async def test_close_time_in_the_future_refuses_with_a_warning_until_it_passes(harness: Harness) -> None:
    """Зовнішнє закриття записано за годинником, що стрибнув уперед: входів немає, доки `T` не мине цей час."""
    now = T - HOUR + 300
    closed_at = now + 30 * 60_000
    position = await _held_position(harness, closed_at_ms=closed_at, status="CLOSED_EXTERNALLY")
    loop = harness.loop()
    harness.clock.set_now(now)
    with capture_logs() as logs:
        await loop.on_candle(_candle(T - HOUR))
    [warning] = _future_closes(logs)
    assert warning["log_level"] == "warning"
    assert (warning["position_id"], warning["closed_at_ms"], warning["now_ms"]) == (str(position), closed_at, now)
    assert harness.calls == []
    harness.clock.set_now(T + 300)
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    assert _future_closes(logs) == []
    assert await _signal_statuses(harness) == {T - HOUR: "EXPIRED_UNEXECUTED", T: "EXECUTING"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ahead", "warnings"), [(CLOCK_DRIFT_LIMIT_MS, 0), (CLOCK_DRIFT_LIMIT_MS + 1, 1)], ids=["at_limit", "beyond_limit"]
)
async def test_close_time_within_the_clock_drift_gives_no_warning(harness: Harness, ahead: int, warnings: int) -> None:
    await _held_position(harness, closed_at_ms=T + 300 + ahead)
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    assert len(_future_closes(logs)) == warnings
    assert await harness.journal() == _POSITION_OPEN_JOURNAL


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["recover", "same_candle"])
async def test_resumed_signal_is_refused_after_a_close_on_its_candle(harness: Harness, path: str) -> None:
    """Свіжий `NEW` без ордера (рестарт або повтор свічки після збою) проходить ту саму перевірку."""
    signal = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200)
    position = await _held_position(harness, closed_at_ms=T + 100)
    loop = harness.loop()
    if path == "recover":
        await loop.recover()
    else:
        await loop.on_candle(_candle())
    assert await _status(harness, signal) == "EXPIRED_UNEXECUTED"
    assert await harness.journal() == [("SIGNAL", "EXPIRED_UNEXECUTED", "POSITION_OPEN")]
    assert await _refusal_details(harness) == {"position_id": str(position), "closed_at_ms": T + 100}
    # Та сама свічка ще раз — і в цьому циклі, і в новому — другого сигналу не дає.
    await loop.on_candle(_candle())
    await harness.loop().on_candle(_candle())
    assert len(await harness.signals()) == 1
    assert harness.model.decisions == 0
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


async def _entry_order(harness: Harness, signal_id: uuid.UUID | None, **values: Any) -> uuid.UUID:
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
@pytest.mark.parametrize(
    ("cached", "quoted", "reason"),
    [(240, 240, "INSTRUMENT_BLOCKED"), (None, 480, "INSTRUMENT_BLOCKED"), (480, 60, "RISK_INSTRUMENT")],
    ids=["cache-240", "cache-null", "ticker-60"],
)
async def test_recovery_of_a_fresh_signal_does_not_enter_with_an_unsupported_funding_interval(
    harness: Harness, cached: int | None, quoted: int, reason: str
) -> None:
    """T2.31: падіння між сигналом і ордером не обходить блок — після рестарту свіжий сигнал згасає без входу."""
    signal = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200)
    async with funding_interval(harness.world.engine, harness.world.fake, cached=cached, quoted=quoted):
        await harness.loop().recover()
    assert await _status(harness, signal) == "EXPIRED_UNEXECUTED"
    assert (await harness.journal())[-1][2] == reason
    assert harness.calls == []
    assert await harness.entries() == []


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
        "entry_timeout_s": 30,
        "time_stop": harness.time_stop,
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


@pytest.mark.asyncio
async def test_progress_is_reported_after_recovery_and_after_each_candle(harness: Harness) -> None:
    # Dead-man's switch (T5.7): поступ — відновлення й кожна оброблена свічка, а не саме існування задачі.
    marks: asyncio.Queue[None] = asyncio.Queue()
    loop = harness.loop(on_progress=lambda: marks.put_nowait(None))
    candles: asyncio.Queue[Any] = asyncio.Queue()
    loop._feed = _QueueFeed(candles)
    task = asyncio.create_task(loop.run())
    try:
        await asyncio.wait_for(marks.get(), 10)  # відновлення
        assert marks.empty()
        candles.put_nowait(_candle())
        await asyncio.wait_for(marks.get(), 10)  # свічка
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


class _QueueFeed:
    def __init__(self, candles: asyncio.Queue[Any]) -> None:
        self._candles = candles

    async def run(self) -> None:
        await asyncio.Event().wait()

    async def next_closed(self) -> Any:
        return await self._candles.get()

    async def open_price(self, open_time_ms: int, *, deadline_ms: int) -> None:
        return None


# --- тайм-аут входу `entry_timeout_s` (T5.2 5/5; b2 §6; рішення 0027) ---


async def _order(harness: Harness, order_id: uuid.UUID) -> Any:
    async with harness.world.sessions() as session:
        return (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()


async def _events(harness: Harness, order_id: uuid.UUID) -> list[tuple[str | None, str, str, str | None]]:
    async with harness.world.sessions() as session:
        rows = (
            await session.execute(
                select(OrderEvent.from_state, OrderEvent.to_state, OrderEvent.source, OrderEvent.reason)
                .where(OrderEvent.order_id == order_id)
                .order_by(OrderEvent.id)
            )
        ).all()
    return [(row.from_state, row.to_state, row.source, row.reason) for row in rows]


async def _resting_entry(harness: Harness, signal_id: uuid.UUID) -> uuid.UUID:
    """Вхід, що стоїть на біржі (LIMIT нижче ринку: MARKET фейк виконує одразу) і записаний у БД як `OPEN`."""
    price = PRICE - D("1000")
    order_id = await _entry_order(harness, signal_id, state="OPEN", order_type="LIMIT", price=price)
    order = await _order(harness, order_id)
    await harness.world.fake.place_order(
        PlaceOrderRequest(
            symbol=SYMBOL,
            client_order_id=order.client_order_id,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            qty=order.qty,
            reduce_only=False,
            price=price,
        ),
        priority=RequestPriority.RECONCILE,
    )
    harness.calls.clear()
    harness.priorities.clear()
    return order_id


async def _exchange_fact(harness: Harness, order_id: uuid.UUID) -> Any:
    order = await _order(harness, order_id)
    fact = await harness.world.fake.fetch_order_by_client_id(
        priority=RequestPriority.RECONCILE, symbol=SYMBOL, client_order_id=order.client_order_id
    )
    assert fact is not None
    return fact


@pytest.mark.asyncio
async def test_entry_rest_is_canceled_after_the_timeout_from_open_through_pending_cancel(harness: Harness) -> None:
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    order_id = await _resting_entry(harness, signal_id)
    harness.clock.advance(10_000)
    async with harness.world.engine.begin() as conn:  # біржа підтвердила ордер через 10 с після створення
        await conn.execute(
            insert(OrderEvent).values(order_id=order_id, from_state="SUBMITTING", to_state="OPEN", source="REST")
        )
    harness.clock.advance(29_999)
    await harness.timeouts.check()
    assert harness.calls == []  # відлік — від `OPEN`, не від створення
    harness.clock.advance(1)
    await harness.timeouts.check()
    assert harness.calls == ["cancel_order"]
    assert harness.priorities == [RequestPriority.RECONCILE]  # не PROTECTION
    # Не локальний `EXPIRED`: write-ahead `PENDING_CANCEL`, ордер лишається активним до факту біржі.
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"
    assert (await _events(harness, order_id))[-1] == ("OPEN", "PENDING_CANCEL", "LOCAL", "ENTRY_TIMEOUT")
    assert harness.stream.triggers == []  # біржа прийняла скасування: звірка не потрібна
    fact = await _exchange_fact(harness, order_id)
    assert fact.status.value == "CANCELED"
    # Підтвердження — факт біржі (WS); сигнал закриває цикл на наступній свічці.
    async with harness.world.sessions() as session, session.begin():
        await apply_exchange_order(session, account_id=harness.world.account, order=fact, source="WS", reason="ws")
    assert (await _order(harness, order_id)).state == "CANCELED"
    harness.model.side = None
    await harness.loop().on_candle(_candle(T + HOUR))
    assert await _status(harness, signal_id) == "EXPIRED_UNEXECUTED"
    assert ("ORDER", "EXPIRED_UNEXECUTED", "ENTRY_ORDER_CANCELED") in await harness.journal()


@pytest.mark.asyncio
async def test_entry_filled_on_the_exchange_but_not_yet_in_db_reconciles_only_if_the_resend_sees_it_again(
    harness: Harness,
) -> None:
    # MARKET фейк виконує одразу, а fills ще не дійшли: у БД вхід `OPEN`, на біржі — `FILLED`.
    await harness.loop().on_candle(_candle())
    [entry] = await harness.entries()
    assert entry.state == "OPEN"
    harness.clock.advance(30_000)
    await harness.timeouts.check()
    assert (await _order(harness, entry.id)).state == "PENDING_CANCEL"  # `→ FILLED` — легальний перехід далі
    assert harness.stream.triggers == []  # fills, найпевніше, уже в дорозі по WS
    harness.clock.advance(5_000)
    await harness.timeouts.check()
    assert harness.stream.triggers == ["entry_timeout_cancel_not_active"]  # не дійшли — звірка добере fills


@pytest.mark.asyncio
async def test_unconfirmed_pending_cancel_is_resent_with_backoff_and_uncertainty_triggers_reconcile(
    harness: Harness,
) -> None:
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    # Ордер без події `OPEN` (біржа його не знає): відлік від `created_at_ms`.
    order_id = await _entry_order(harness, signal_id, state="OPEN")
    harness.clock.advance(30_000)
    await harness.timeouts.check()
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"
    # Біржа: «немає серед активних», факту немає — невизначеність, тригер звірки.
    assert harness.stream.triggers == ["entry_timeout_cancel_not_active"]
    assert harness.calls == ["cancel_order"]
    await harness.timeouts.check()
    harness.clock.advance(4_999)
    await harness.timeouts.check()
    assert harness.calls == ["cancel_order"]  # повтор не раніше 5 с
    harness.clock.advance(1)
    await harness.timeouts.check()
    assert harness.calls == ["cancel_order"] * 2
    harness.clock.advance(5_000)
    await harness.timeouts.check()
    assert harness.calls == ["cancel_order"] * 2  # пауза подвоїлась: 10 с
    harness.clock.advance(5_000)
    await harness.timeouts.check()
    assert harness.calls == ["cancel_order"] * 3
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"


@pytest.mark.asyncio
async def test_resend_that_applies_the_canceled_fact_does_not_trigger_reconcile(harness: Harness) -> None:
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    order_id = await _resting_entry(harness, signal_id)
    harness.clock.advance(30_000)
    await harness.timeouts.check()
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"  # WS-підтвердження загубилось
    harness.clock.advance(5_000)
    await harness.timeouts.check()
    assert harness.calls == ["cancel_order"] * 2
    # Повтор: «немає серед активних» з фактом `CANCELED` — застосовано чисто, звірка акаунта не потрібна.
    assert (await _order(harness, order_id)).state == "CANCELED"
    assert harness.stream.triggers == []
    harness.clock.advance(60_000)
    await harness.timeouts.check()
    assert harness.calls == ["cancel_order"] * 2  # термінальний ордер таймер більше не чіпає


@pytest.mark.asyncio
async def test_unconfirmed_cancel_escalates_once_per_order_and_keeps_retrying(harness: Harness) -> None:
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    await _entry_order(harness, signal_id, state="OPEN")  # біржа його не знає: підтвердження не буде
    harness.clock.advance(30_000)
    with capture_logs() as logs:
        for step in (0, 5_000, 10_000, 20_000, 40_000, 60_000, 60_000):
            harness.clock.advance(step)
            await harness.timeouts.check()
    assert harness.calls == ["cancel_order"] * 7
    escalated = [entry for entry in logs if entry["event"] == "entry_timeout_cancel_escalated"]
    assert [(entry["attempts"], entry["log_level"]) for entry in escalated] == [(5, "critical")]


@pytest.mark.asyncio
async def test_failed_cancel_keeps_pending_cancel_and_triggers_reconcile(harness: Harness) -> None:
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    order_id = await _resting_entry(harness, signal_id)
    harness.world.fake.fail_next("cancel_order", Fault(FaultKind.UNAVAILABLE))
    harness.clock.advance(30_000)
    await harness.timeouts.check()
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"
    assert harness.stream.triggers == ["entry_timeout_cancel_failed"]
    assert (await _exchange_fact(harness, order_id)).status.value == "NEW"
    # Новий процес (пам'яті повторів немає): `PENDING_CANCEL` після `FAILED` скасовується одразу на старті.
    await harness.entry_timeouts().check()
    assert (await _exchange_fact(harness, order_id)).status.value == "CANCELED"


@pytest.mark.asyncio
async def test_timer_touches_only_old_live_entries_of_its_own_bot(harness: Harness) -> None:
    other = await harness.world.add_bot("ETH/USDT:USDT")
    own = await harness.world.signal(entry_ms=T - HOUR, computed_at_ms=T - HOUR + 200, status="EXECUTING")
    foreign = await harness.world.signal(bot=other, entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    await _entry_order(harness, own, state="FILLED", filled_qty=D("0.010"))
    exit_order = await _entry_order(harness, None, state="OPEN", reduce_only=True, origin="BOT")
    async with harness.world.engine.begin() as conn:
        foreign_order: uuid.UUID = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        other,
                        signal_id=foreign,
                        state="OPEN",
                        symbol="ETH/USDT:USDT",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
    harness.clock.advance(60_000)
    young_signal = await harness.world.signal(entry_ms=T + HOUR, computed_at_ms=T + HOUR + 200, status="EXECUTING")
    young = await _entry_order(harness, young_signal, state="PARTIALLY_FILLED", filled_qty=D("0.005"))
    await harness.timeouts.check()
    assert harness.calls == []
    assert (await _order(harness, exit_order)).state == "OPEN"  # вихід — не вхід: таймер його не чіпає
    assert (await _order(harness, foreign_order)).state == "OPEN"
    harness.clock.advance(30_000)
    await harness.timeouts.check()
    # Залишок частково виконаного входу скасовується; виконаний шматок лишається позицією (ТЗ §9.3).
    assert (await _order(harness, young)).state == "PENDING_CANCEL"
    assert (await _order(harness, exit_order)).state == "OPEN"


@pytest.mark.asyncio
async def test_timer_works_without_the_bot_lock_and_in_any_bot_status(harness: Harness) -> None:
    await harness.loop().on_candle(_candle())
    [entry] = await harness.entries()
    await harness.set_bot(status="RECONCILING")
    harness.clock.advance(30_000)
    async with harness.bot_lock:  # лок бота тримає, напр., `submit_order` до `unknown_escalation_s`
        await asyncio.wait_for(harness.timeouts.check(), timeout=5)
    assert (await _order(harness, entry.id)).state == "PENDING_CANCEL"


@pytest.mark.asyncio
async def test_run_cancels_an_old_entry_before_recovery_and_dies_with_the_timer(harness: Harness) -> None:
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    order_id = await _entry_order(harness, signal_id, state="OPEN")
    harness.clock.advance(30_000)
    started = asyncio.Event()

    async def failing_sleep(_ms: int) -> None:
        started.set()
        raise RuntimeError("timer broke")

    harness.timer_sleep = failing_sleep
    with pytest.raises(RuntimeError, match="timer broke"):
        await asyncio.wait_for(harness.loop().run(), timeout=5)
    assert started.is_set()
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"


@pytest.mark.asyncio
async def test_run_bot_cancels_an_old_entry_on_start_before_the_model_and_data(harness: Harness) -> None:
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="EXECUTING")
    order_id = await _entry_order(harness, signal_id, state="OPEN")
    harness.clock.advance(31_000)
    # Модель без файлів: задача бота вмирає (`ERROR`), але вік ордера вже перевірено на старті.
    with pytest.raises(ArtifactError):
        await run_bot(_context(harness))
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"
    assert harness.world.fake.calls_to("fetch_candles") == []


def test_entry_timeout_bounds_are_enforced(harness: Harness) -> None:
    for bad in (4, 61, 30.0):
        with pytest.raises(ValueError, match="entry_timeout_s"):
            EntryTimeouts(
                harness.world.sessions,
                harness.world.fake,
                bot_id=harness.world.bot,
                account_id=harness.world.account,
                timeout_s=bad,  # type: ignore[arg-type]
                reconcile=harness.stream.trigger,
                sleeper=_sleep,
            )


# --- slippage (T5.3 3/3, b2 §6 «Slippage») ---


async def _slippage_rows(harness: Harness) -> list[Any]:
    async with harness.world.sessions() as session:
        return list(
            (
                await session.execute(
                    select(
                        DecisionLog.order_id,
                        DecisionLog.signal_id,
                        DecisionLog.stage,
                        DecisionLog.decision,
                        DecisionLog.reason_code,
                        DecisionLog.slippage_atr,
                        DecisionLog.details,
                    )
                    .where(DecisionLog.bot_id == harness.world.bot, DecisionLog.slippage_atr.is_not(None))
                    .order_by(DecisionLog.id)
                )
            ).all()
        )


async def _next_candle(harness: Harness, decision_ms: int, *, loop: BotLoop | None = None) -> None:
    """Свічка без кандидата входу: лише крок slippage (і решта кроків циклу)."""
    harness.model.side = None
    harness.clock.set_now(decision_ms + 300)
    assert await (loop or harness.loop()).on_candle(_candle(decision_ms)) is True


async def _filled_entry(harness: Harness, side: PositionSide, fill_price: Decimal) -> Any:
    """Вхід через цикл на `T` (gate, плече, market), fill біржі за `fill_price` записаний справжнім `backfill_fills`."""
    harness.model.side = side
    harness.model.verdict = Verdict("ENTER", side.value, D("0.55"), D("0.2"), None)
    harness.world.fake.set_price(SYMBOL, last=fill_price)
    assert await harness.loop().on_candle(_candle()) is True
    await backfill_fills(harness.world.sessions, harness.world.fake, account_id=harness.world.account, start_ms=0)
    async with harness.world.sessions() as session:
        return (
            await session.execute(
                select(
                    Order.id,
                    Order.state,
                    Order.side,
                    Order.sl_price,
                    Order.tp_price,
                    Order.signal_id,
                    Signal.reference_price,
                    Signal.entry_atr,
                )
                .join(Signal, Signal.id == Order.signal_id)
                .where(Order.bot_id == harness.world.bot, Order.reduce_only.is_(False))
            )
        ).one()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("side", "fill_price", "order_side"),
    [(PositionSide.LONG, D("60030"), "BUY"), (PositionSide.SHORT, D("59970"), "SELL")],
    ids=["long", "short"],
)
async def test_long_and_short_entry_through_the_loop_record_one_entry_slippage_row(
    harness: Harness, side: PositionSide, fill_price: Decimal, order_side: str
) -> None:
    """ТЗ §6.6 і §5.5: market-вхід LONG і SHORT, SL/TP — з допуску по різні боки від ціни; фактичний slippage входу
    від `open[t]` у частках ATR(t-1), «+» — проти угоди; на наступній свічці — один рядок на ордер."""
    entry = await _filled_entry(harness, side, fill_price)
    assert (entry.state, entry.side) == ("FILLED", order_side)
    assert entry.reference_price == PRICE
    if side is PositionSide.LONG:
        assert entry.sl_price < PRICE < entry.tp_price
    else:
        assert entry.tp_price < PRICE < entry.sl_price
    assert await _slippage_rows(harness) == []  # запис — на наступній свічці, після fills

    await _next_candle(harness, T + HOUR)
    [row] = await _slippage_rows(harness)
    expected = slippage_atr(side=order_side, reference=PRICE, average=fill_price, atr=entry.entry_atr)
    assert expected > 0  # 30 від open[t] проти угоди в обох напрямках
    assert (row.order_id, row.signal_id, row.stage, row.decision, row.reason_code, row.slippage_atr) == (
        entry.id,
        entry.signal_id,
        "RESULT",
        "SLIPPAGE",
        "ENTRY",
        expected,
    )
    assert row.details["kind"] == "ENTRY"
    assert D(row.details["reference_price"]) == PRICE
    assert D(row.details["average_price"]) == fill_price
    assert D(row.details["atr"]) == entry.entry_atr
    # Модель витрат артефакту, нога входу: 0,05 ATR за замовчуванням.
    assert D(row.details["expected_slippage_atr"]) == D("0.05")
    assert row.details["model_version"] == harness.world.model
    # Затримка виконання від відкриття свічки входу (рев'ю T5.3): пізній вхід видно в рядку.
    assert row.details["reference_ms"] == T
    assert row.details["delay_ms"] == row.details["first_fill_ms"] - T >= 0


@pytest.mark.asyncio
async def test_repeated_candle_and_a_new_loop_do_not_duplicate_the_slippage_row(harness: Harness) -> None:
    """Інваріант 11: повтор свічки (той самий цикл, новий екземпляр після рестарту) не дублює рядок slippage —
    частковий UNIQUE `decision_log(order_id) WHERE slippage_atr IS NOT NULL`, `ON CONFLICT DO NOTHING`."""
    await _filled_entry(harness, PositionSide.LONG, D("60030"))
    loop = harness.loop()
    await _next_candle(harness, T + HOUR, loop=loop)
    await _next_candle(harness, T + HOUR, loop=loop)
    await _next_candle(harness, T + HOUR)
    await _next_candle(harness, T + 2 * HOUR)
    assert len(await _slippage_rows(harness)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("side", "bid", "ask"),
    [(PositionSide.LONG, D("60100"), D("60110")), (PositionSide.SHORT, D("59890"), D("59900"))],
    ids=["long-ask", "short-bid"],
)
async def test_quote_beyond_max_slippage_sends_no_order(
    harness: Harness, side: PositionSide, bid: Decimal, ask: Decimal
) -> None:
    """ТЗ §6.6: котирування далі за `max_slippage_bps` (15) від `open[t]` — вхід скасовано: ні плеча, ні ордера.
    LONG дивиться на ask, SHORT — на bid (обидва ≈ 18 bps проти open[t] = 60 000)."""
    harness.model.side = side
    harness.model.verdict = Verdict("ENTER", side.value, D("0.55"), D("0.2"), None)
    harness.world.fake.set_quote(SYMBOL, bid=bid, ask=ask)
    await harness.loop().on_candle(_candle())
    [signal] = await harness.signals()
    assert signal.status == "EXPIRED_UNEXECUTED"
    assert await harness.journal() == [("SIGNAL", "ENTER", None), ("RISK", "REJECT", "RISK_MAX_SLIPPAGE")]
    assert await harness.entries() == []
    assert harness.calls == []


@pytest.mark.asyncio
async def test_quote_exactly_at_max_slippage_is_still_entered(harness: Harness) -> None:
    """Межа включна: рівно 15 bps (ask 60 090 проти open[t] = 60 000) — вхід є."""
    harness.world.fake.set_quote(SYMBOL, bid=D("60080"), ask=D("60090"))
    await harness.loop().on_candle(_candle())
    [entry] = await harness.entries()
    assert entry.order_type == "MARKET"
    assert harness.calls[-1] == "place_order"


async def _bot_position(harness: Harness, *, side: str = "LONG", status: str = "OPEN") -> tuple[uuid.UUID, uuid.UUID]:
    """Сигнал входу (24 бари тому) і позиція бота з SL 59 400 / TP 61 200 (LONG) і ATR 600."""
    entry_ms = T - 24 * HOUR
    sl, tp = (D("59400"), D("61200")) if side == "LONG" else (D("60600"), D("58800"))
    async with harness.world.engine.begin() as conn:
        signal_id: uuid.UUID = (
            await conn.execute(
                insert(Signal)
                .values(
                    signal_values(
                        harness.world.bot,
                        harness.world.model,
                        entry_ms,
                        status="DONE",
                        max_hold_bars=24,
                        reference_price=PRICE,
                        entry_atr=D("600"),
                    )
                )
                .returning(Signal.id)
            )
        ).scalar_one()
        closed = {} if status == "OPEN" else {"closed_at_ms": T - HOUR}
        position_id: uuid.UUID = (
            await conn.execute(
                insert(Position)
                .values(
                    position_values(
                        harness.world.bot,
                        harness.world.account,
                        mode=harness.world.mode,
                        side=side,
                        status=status,
                        signal_id=signal_id,
                        sl_price=sl,
                        tp_price=tp,
                        entry_atr=D("600"),
                        max_hold_bars=24,
                        opened_at_ms=entry_ms + 500,
                        **closed,
                    )
                )
                .returning(Position.id)
            )
        ).scalar_one()
    return signal_id, position_id


async def _close_position(harness: Harness, position_id: uuid.UUID) -> None:
    async with harness.world.engine.begin() as conn:
        await conn.execute(
            update(Position).where(Position.id == position_id).values(status="CLOSED", closed_at_ms=T - HOUR)
        )


async def _exchange_close(
    harness: Harness, *, price: Decimal, stop: StopOrderType | None, exec_type: ExecType = ExecType.TRADE
) -> uuid.UUID:
    """Fill ордера, створеного біржею (без `clientOrderId`), справжнім `ingest_fill`: імпорт `EXCHANGE`."""
    fill = Fill(
        exec_id=f"e-{uuid.uuid4().hex}",
        symbol=SYMBOL,
        exchange_order_id=f"ex-{uuid.uuid4().hex}",
        client_order_id=None,
        side=Side.SELL,
        price=price,
        qty=D("0.010"),
        fee=D("0.33"),
        fee_currency="USDT",
        is_maker=False,
        exec_type=exec_type,
        ts_ms=T - HOUR,
        stop_order_type=stop,
    )
    result = await ingest_fill(harness.world.sessions, account_id=harness.world.account, fill=fill, source="WS")
    assert result.order_id is not None
    return result.order_id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stop", "price", "kind"),
    [
        (StopOrderType.STOP_LOSS, D("59370"), "STOP_LOSS"),  # SL 59 400, продали на 30 дешевше
        (StopOrderType.TAKE_PROFIT, D("61170"), "TAKE_PROFIT"),  # TP 61 200, продали на 30 дешевше
    ],
    ids=["sl", "tp"],
)
async def test_exchange_stop_and_take_profit_are_measured_from_their_levels_after_the_position_closes(
    harness: Harness, stop: StopOrderType, price: Decimal, kind: str
) -> None:
    """SL — від `sl_price`, TP — від `tp_price` позиції (рішення власника 2026-12-02). Рядок — лише коли позиція вже
    закрита: доки вона `OPEN`, fills виходу ще можуть доходити, а рядок пишеться один раз."""
    signal_id, position_id = await _bot_position(harness)
    order_id = await _exchange_close(harness, price=price, stop=stop)
    await _next_candle(harness, T + HOUR)
    assert await _slippage_rows(harness) == []
    await _close_position(harness, position_id)
    await _next_candle(harness, T + 2 * HOUR)
    [row] = await _slippage_rows(harness)
    assert (row.order_id, row.signal_id, row.reason_code, row.slippage_atr) == (order_id, signal_id, kind, D("0.05"))
    expected = {"STOP_LOSS": D("0.1"), "TAKE_PROFIT": D("0.05")}[kind]  # SL — 2× вхід (ТЗ §5.2.2)
    assert D(row.details["expected_slippage_atr"]) == expected


@pytest.mark.asyncio
async def test_time_stop_exit_is_measured_from_the_open_of_the_time_stop_candle(harness: Harness) -> None:
    """Time-stop — від `open` свічки, на якій настав time-stop: відкриття свічки входу + `max_hold_bars` барів (та
    сама межа, що `scan_time_stops`); ціна — з буфера бота (на Testnet свічки в БД не пишуться)."""
    signal_id, position_id = await _bot_position(harness, side="SHORT", status="CLOSED")
    harness.data.opens[T] = D("60030")  # T − 24 год + 24 бари
    async with harness.world.engine.begin() as conn:
        order_id: uuid.UUID = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        harness.world.bot,
                        origin="BOT",
                        side="BUY",
                        reduce_only=True,
                        position_id=position_id,
                        exit_reason="TIME_STOP",
                        state="FILLED",
                        filled_qty=D("0.010"),
                        exchange_order_id=f"ex-ts-{uuid.uuid4().hex}",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
        for exec_id, price in ((f"e-ts-1-{uuid.uuid4().hex}", D("60050")), (f"e-ts-2-{uuid.uuid4().hex}", D("60070"))):
            values = fill_values(order_id, harness.world.account, harness.world.mode, exec_id)
            values.update(side="BUY", price=price, qty=D("0.005"))
            await conn.execute(insert(Fill_).values(values))
    await _next_candle(harness, T + HOUR)
    [row] = await _slippage_rows(harness)
    # Середня з fills 60 060, купили (закриття SHORT) на 30 дорожче за open межі — проти угоди.
    assert (row.order_id, row.signal_id, row.reason_code, row.slippage_atr) == (
        order_id,
        signal_id,
        "TIME_STOP",
        D("0.05"),
    )
    assert D(row.details["reference_price"]) == D("60030")
    assert D(row.details["average_price"]) == D("60060")
    assert row.details["reference_ms"] == T  # відкриття свічки межі


@pytest.mark.asyncio
async def test_time_stop_without_the_open_of_its_candle_writes_nothing_yet(harness: Harness) -> None:
    _signal_id, position_id = await _bot_position(harness, status="CLOSED")
    async with harness.world.engine.begin() as conn:
        order_id: uuid.UUID = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        harness.world.bot,
                        origin="BOT",
                        side="SELL",
                        reduce_only=True,
                        position_id=position_id,
                        exit_reason="TIME_STOP",
                        state="FILLED",
                        filled_qty=D("0.010"),
                        exchange_order_id=f"ex-ts-{uuid.uuid4().hex}",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
        values = fill_values(order_id, harness.world.account, harness.world.mode, f"e-ts-{uuid.uuid4().hex}")
        values.update(side="SELL", qty=D("0.010"))
        await conn.execute(insert(Fill_).values(values))
    await _next_candle(harness, T + HOUR)
    assert await _slippage_rows(harness) == []
    harness.data.opens[T] = PRICE  # буфер дійшов до свічки межі
    await _next_candle(harness, T + 2 * HOUR)
    assert [row.reason_code for row in await _slippage_rows(harness)] == ["TIME_STOP"]


@pytest.mark.asyncio
async def test_exits_without_a_model_reference_get_no_row(harness: Harness) -> None:
    """Рішення власника 2026-12-02: виходи PPM / Emergency Stop (`BOT`, `reduce_only`, без ознаки time-stop), ручні
    закриття без `orderLinkId` (біржа, без типу умовного ордера), ліквідація — без рядка; як і вхід без `open[t]`."""
    _signal_id, position_id = await _bot_position(harness, status="OPEN")
    await _exchange_close(harness, price=D("59900"), stop=None)  # ручне закриття з UI біржі
    await _exchange_close(harness, price=D("59000"), stop=None, exec_type=ExecType.BUST_TRADE)
    async with harness.world.engine.begin() as conn:
        protection = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        harness.world.bot,
                        origin="BOT",
                        side="SELL",
                        reduce_only=True,
                        position_id=position_id,
                        state="FILLED",
                        filled_qty=D("0.010"),
                        exchange_order_id=f"ex-ppm-{uuid.uuid4().hex}",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
        values = fill_values(protection, harness.world.account, harness.world.mode, f"e-ppm-{uuid.uuid4().hex}")
        values.update(side="SELL", qty=D("0.010"))
        await conn.execute(insert(Fill_).values(values))
        old_signal = (
            await conn.execute(
                insert(Signal)
                .values(signal_values(harness.world.bot, harness.world.model, T - 2 * HOUR, status="DONE"))
                .returning(Signal.id)
            )
        ).scalar_one()
        old_entry = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        harness.world.bot,
                        signal_id=old_signal,
                        state="FILLED",
                        filled_qty=D("0.010"),
                        exchange_order_id=f"ex-old-{uuid.uuid4().hex}",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
        values = fill_values(old_entry, harness.world.account, harness.world.mode, f"e-old-{uuid.uuid4().hex}")
        values.update(qty=D("0.010"))
        await conn.execute(insert(Fill_).values(values))
    await _close_position(harness, position_id)
    await _next_candle(harness, T + HOUR)
    assert await _slippage_rows(harness) == []


@pytest.mark.asyncio
async def test_systematic_excess_over_the_cost_model_warns_once_per_series(harness: Harness) -> None:
    """ТЗ §5.2.2, §5.5: середнє останніх 20 рядків одного типу понад модель витрат — warning раз на серію."""
    async with harness.world.engine.begin() as conn:
        for _ in range(SLIPPAGE_SERIES - 1):
            await conn.execute(
                insert(DecisionLog).values(
                    bot_id=harness.world.bot,
                    stage="RESULT",
                    decision="SLIPPAGE",
                    reason_code="ENTRY",
                    slippage_atr=D("0.5"),
                    details={"kind": "ENTRY", "expected_slippage_atr": "0.05"},
                    ts_ms=T - HOUR,
                )
            )
    await _filled_entry(harness, PositionSide.LONG, D("60030"))
    loop = harness.loop()
    with capture_logs() as logs:
        await _next_candle(harness, T + HOUR, loop=loop)
        await _next_candle(harness, T + 2 * HOUR, loop=loop)
    warnings = [log for log in logs if log["event"] == "slippage_exceeds_cost_model"]
    assert len(warnings) == 1
    assert (warnings[0]["log_level"], warnings[0]["kind"], warnings[0]["rows"]) == ("warning", "ENTRY", 20)
    assert D(warnings[0]["mean_slippage_atr"]) > D(warnings[0]["mean_expected_atr"]) == D("0.05")


@pytest.mark.asyncio
async def test_slippage_failure_is_logged_and_the_loop_goes_on(harness: Harness) -> None:
    """Журнал slippage не зупиняє бота (це не захист і не рішення про вхід): збій — error, свічка оброблена."""
    _signal_id, position_id = await _bot_position(harness, status="CLOSED")
    async with harness.world.engine.begin() as conn:
        order_id = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        harness.world.bot,
                        origin="BOT",
                        side="SELL",
                        reduce_only=True,
                        position_id=position_id,
                        exit_reason="TIME_STOP",
                        state="FILLED",
                        filled_qty=D("0.010"),
                        exchange_order_id=f"ex-ts-{uuid.uuid4().hex}",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
        values = fill_values(order_id, harness.world.account, harness.world.mode, f"e-ts-{uuid.uuid4().hex}")
        values.update(side="SELL", qty=D("0.010"))
        await conn.execute(insert(Fill_).values(values))
    harness.data.open_error = RuntimeError("буфер зламався")
    harness.model.side = PositionSide.LONG
    harness.clock.set_now(T + HOUR + 300)
    with capture_logs() as logs:
        assert await harness.loop().on_candle(_candle(T + HOUR)) is True
    assert [log["log_level"] for log in logs if log["event"] == "bot_slippage_failed"] == ["error"]
    # Свічка оброблена: сигнал `T + 1 год` є (поруч із сигналом позиції).
    assert T + HOUR in [signal.entry_candle_open_time_ms for signal in await harness.signals()]
    assert await _slippage_rows(harness) == []


@pytest.mark.asyncio
async def test_one_broken_slippage_row_does_not_block_the_others(harness: Harness) -> None:
    """Рев'ю T5.3: рядок одного ордера, який не порахувати (ATR, з яким частка не вміщається в точність `Decimal`),
    — error `slippage_row_failed` у savepoint; рядки інших ордерів пишуться на тій самій свічці."""
    _signal_id, position_id = await _bot_position(harness, status="CLOSED")
    harness.data.opens[T] = D("60030")
    async with harness.world.engine.begin() as conn:
        broken_signal = (
            await conn.execute(
                insert(Signal)
                .values(
                    signal_values(
                        harness.world.bot,
                        harness.world.model,
                        T - 2 * HOUR,
                        status="DONE",
                        reference_price=PRICE,
                        entry_atr=D("1E-20"),
                    )
                )
                .returning(Signal.id)
            )
        ).scalar_one()
        for values in (
            order_values(
                harness.world.account,
                harness.world.mode,
                harness.world.bot,
                signal_id=broken_signal,
                state="FILLED",
                filled_qty=D("0.010"),
                exchange_order_id=f"ex-broken-{uuid.uuid4().hex}",
            ),
            order_values(
                harness.world.account,
                harness.world.mode,
                harness.world.bot,
                origin="BOT",
                side="SELL",
                reduce_only=True,
                position_id=position_id,
                exit_reason="TIME_STOP",
                state="FILLED",
                filled_qty=D("0.010"),
                exchange_order_id=f"ex-ts-{uuid.uuid4().hex}",
            ),
        ):
            order_id = (await conn.execute(insert(Order).values(values).returning(Order.id))).scalar_one()
            fill = fill_values(order_id, harness.world.account, harness.world.mode, f"e-{uuid.uuid4().hex}")
            fill.update(side=values["side"], qty=D("0.010"))
            await conn.execute(insert(Fill_).values(fill))
    with capture_logs() as logs:
        await _next_candle(harness, T + HOUR)
    assert [log["log_level"] for log in logs if log["event"] == "slippage_row_failed"] == ["error"]
    assert [row.reason_code for row in await _slippage_rows(harness)] == ["TIME_STOP"]


@pytest.mark.asyncio
async def test_time_stop_slippage_of_an_unsupported_bot_timeframe_fails_only_its_row(harness: Harness) -> None:
    """T5.12 (рев'ю T5.3): `Timeframe(bot.timeframe)` поза `try` валив увесь крок slippage (`bot_slippage_failed`).
    Тепер — error `slippage_row_failed` лише рядка time-stop-виходу; рядок входу на тій самій свічці пишеться."""
    from app.trading.models import Bot

    _signal_id, position_id = await _bot_position(harness, status="CLOSED")
    async with harness.world.engine.begin() as conn:
        entry_signal = (
            await conn.execute(
                insert(Signal)
                .values(
                    signal_values(
                        harness.world.bot,
                        harness.world.model,
                        T - 2 * HOUR,
                        status="DONE",
                        reference_price=PRICE,
                        entry_atr=D("100"),
                    )
                )
                .returning(Signal.id)
            )
        ).scalar_one()
        for values in (
            order_values(
                harness.world.account,
                harness.world.mode,
                harness.world.bot,
                signal_id=entry_signal,
                state="FILLED",
                filled_qty=D("0.010"),
                exchange_order_id=f"ex-entry-{uuid.uuid4().hex}",
            ),
            order_values(
                harness.world.account,
                harness.world.mode,
                harness.world.bot,
                origin="BOT",
                side="SELL",
                reduce_only=True,
                position_id=position_id,
                exit_reason="TIME_STOP",
                state="FILLED",
                filled_qty=D("0.010"),
                exchange_order_id=f"ex-ts-{uuid.uuid4().hex}",
            ),
        ):
            order_id = (await conn.execute(insert(Order).values(values).returning(Order.id))).scalar_one()
            fill = fill_values(order_id, harness.world.account, harness.world.mode, f"e-{uuid.uuid4().hex}")
            fill.update(side=values["side"], qty=D("0.010"))
            await conn.execute(insert(Fill_).values(fill))
        await conn.execute(update(Bot).where(Bot.id == harness.world.bot).values(timeframe="2w"))
    with capture_logs() as logs:
        await _next_candle(harness, T + HOUR)
    assert [log["log_level"] for log in logs if log["event"] == "slippage_row_failed"] == ["error"]
    assert not [log for log in logs if log["event"] == "bot_slippage_failed"]
    assert [row.reason_code for row in await _slippage_rows(harness)] == ["ENTRY"]
