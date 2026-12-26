"""`RiskGate` на тестовій БД і `FakeExchangeAdapter` (ТЗ §8.1, §8.4; Б1 §5; T4.1).

Кожна перевірка 0–6: межа / вище / нижче, LONG і SHORT, код причини в `risk_events` і `decision_log`. Плюс тести з
рев'ю T4.0 і T2.11, лок входів акаунта, одноразовий допуск, ізоляція акаунтів.
"""

from __future__ import annotations

import asyncio
import uuid
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import delete, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.api.models import AUDIT_ACTION_RISK_LOOSEN
from app.core.clock import FakeClock
from app.data.models import DataGap
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import PositionProtection, PositionSide, RiskLimitTier
from app.ml.backtest import EntrySignal, run_backtest
from app.ml.features import FEATURE_LOOKBACK_BARS, feature_columns
from app.ml.models import ModelArtifact
from app.ml.trade_sim import SimCandle, TargetParams
from app.risk import gate as gate_module
from app.risk.config import RiskConfigLooseningUnconfirmed
from app.risk.costs import CostModel, FundingEvent
from app.risk.entry_gaps import GapWindow, blocking_entry_gap
from app.risk.gate import EntryRejection, RiskGate
from app.risk.models import EmergencyRun, RiskEvent, SystemState
from app.risk.permit import RISK_PERMIT_TTL_MS, EntryPermit, PermitError
from app.risk.reasons import RiskReason
from app.risk.sizing import assess_entry
from app.trading.models import Bot, DecisionLog, Fill, Signal
from app.trading.models import Position as PositionRow
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url
from tests.db.dbutil import owner_begin
from tests.db.factories import add_risk_config_row, fill_values, make_audit, make_order, position_values
from tests.exchange.factories import FAKE_NOW_MS, INSTRUMENT, OTHER_SYMBOL, SYMBOL
from tests.risk.gate_world import (
    ATR,
    COLUMNS,
    HOUR,
    PRICE,
    World,
    build_world,
    gate_engine,
    instrument_upsert,
    invalidate_model_trial,
    model_metadata,
    risk_limits,
)

__all__ = ["gate_engine", "migrated_db", "owner_db", "test_db_lock", "test_db_url"]

D = Decimal
MIN = 60_000


class PermitView:
    """Поля допуску (сам допуск після виходу з блоку відкликано)."""

    def __init__(self, permit: EntryPermit) -> None:
        self.side = permit.side
        self.qty = permit.qty
        self.entry_price = permit.entry_price
        assert permit.stop_price is not None, "допуск входу бота — завжди зі стопом"
        self.stop_price: Decimal = permit.stop_price
        self.take_profit_price = permit.take_profit_price
        self.leverage = permit.leverage
        self.risk_config_version = permit.risk_config_version


async def admit(
    world: World, signal_id: uuid.UUID, *, gate: RiskGate | None = None, **request: Any
) -> PermitView | EntryRejection:
    async with (gate or world.gate()).admit(world.request(signal_id, **request)) as outcome:
        if isinstance(outcome, EntryPermit):
            return PermitView(outcome)
        return outcome


async def rejected(world: World, signal_id: uuid.UUID, **request: Any) -> RiskReason:
    outcome = await admit(world, signal_id, **request)
    assert isinstance(outcome, EntryRejection), "вхід мав бути відхилений"
    return outcome.reason


async def admitted(world: World, signal_id: uuid.UUID, **request: Any) -> PermitView:
    outcome = await admit(world, signal_id, **request)
    assert isinstance(outcome, PermitView), outcome
    return outcome


async def journal(world: World) -> tuple[list[tuple[str, uuid.UUID | None]], list[tuple[str, str | None]]]:
    async with world.sessions() as session:
        events = (
            await session.execute(
                select(RiskEvent.reason_code, RiskEvent.signal_id)
                .where(RiskEvent.account_id == world.account)
                .order_by(RiskEvent.id)
            )
        ).all()
        decisions = (
            await session.execute(
                select(DecisionLog.decision, DecisionLog.reason_code)
                .where(DecisionLog.bot_id == world.bot)
                .order_by(DecisionLog.id)
            )
        ).all()
    return [(row[0], row[1]) for row in events], [(row[0], row[1]) for row in decisions]


async def assert_logged(world: World, reason: RiskReason, *, with_signal: bool = True) -> None:
    events, decisions = await journal(world)
    assert events, "відмова не записана в risk_events"
    assert events[-1][0] == str(reason)
    assert (events[-1][1] is not None) == with_signal
    assert decisions[-1] == ("REJECT", str(reason))


@pytest_asyncio.fixture
async def world(gate_engine: AsyncEngine) -> World:
    return await build_world(gate_engine)


# ---------------------------------------------------------------- щасливий шлях


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["LONG", "SHORT"])
async def test_entry_is_priced_from_the_quote_with_model_target(world: World, side: str) -> None:
    world.fake.set_quote(SYMBOL, bid=D("59990"), ask=D("60010"))
    signal = await world.signal(primary_signal=side, prediction=side)
    permit = await admitted(world, signal)
    assert permit.side is PositionSide(side)
    if side == "LONG":
        assert (permit.entry_price, permit.stop_price, permit.take_profit_price) == (
            D("60010.0"),
            D("59410.0"),
            D("61210.0"),
        )
    else:
        assert (permit.entry_price, permit.stop_price, permit.take_profit_price) == (
            D("59990.0"),
            D("60590.0"),
            D("58790.0"),
        )
    # Бюджет 0,5% від 10 000 = 50 USDT: за сирою відстанню до стопу — не більше.
    assert D(0) < permit.qty * abs(permit.entry_price - permit.stop_price) <= D("50")
    assert permit.risk_config_version == 1
    assert await journal(world) == ([], [])


@pytest.mark.asyncio
async def test_size_is_the_same_assess_entry_as_in_backtest(world: World) -> None:
    signal = await world.signal()
    permit = await admitted(world, signal)
    expected = assess_entry(
        side=PositionSide.LONG,
        entry_price=PRICE,
        stop_price=PRICE - ATR,
        take_profit_price=PRICE + 2 * ATR,
        atr=ATR,
        wallet_balance=D("10000"),
        total_equity=D("10000"),
        peak_equity=D("10000"),
        day_start_equity=D("10000"),
        current_notional=D(0),
        bot_open_positions=0,
        open_positions=0,
        trades_today=0,
        consecutive_losses=0,
        bars_since_last_loss=0,
        instrument=INSTRUMENT,
        limits=risk_limits(),
        costs=CostModel(),
        maintenance_margin_rate=D("0.005"),
    )
    assert expected.size is not None
    assert (permit.qty, permit.leverage) == (expected.size.qty, expected.size.leverage)


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["LONG", "SHORT"])
async def test_size_matches_a_real_backtest_run_on_the_same_inputs(world: World, side: str) -> None:
    """Parity ТЗ §8.3 / §18.1 (T4.2): справжній прогін `run_backtest` і `RiskGate` на тих самих ціні, ATR, капіталі,
    інструменті, лімітах, витратах і MMR дають однакову кількість (не лише спільний виклик `assess_entry`)."""
    half = ATR / 2
    candles = [
        SimCandle(open_time_ms=index * HOUR, open=PRICE, high=PRICE + half, low=PRICE - half, close=PRICE)
        for index in range(FEATURE_LOOKBACK_BARS + 40)
    ]
    report = run_backtest(
        candles,
        [EntrySignal(entry_index=FEATURE_LOOKBACK_BARS, side=PositionSide(side))],
        symbol=SYMBOL,
        instrument=INSTRUMENT,
        limits=risk_limits(),
        initial_equity=D("10000"),
        maintenance_margin_rate=D("0.005"),
        seed=1,
        costs=CostModel(),
        params=TargetParams(tp_atr_mult=D(2), sl_atr_mult=D(1), horizon_bars=24),
        # Нульовий funding кожні 8 год: розмір від нього не залежить, а бектест вимагає історію ставки.
        funding=[FundingEvent(time_ms=hour * HOUR, rate=D(0), mark_price=PRICE) for hour in range(0, len(candles), 8)],
    )
    assert len(report.trades) == 1
    world.fake.set_quote(SYMBOL, bid=PRICE, ask=PRICE)
    permit = await admitted(world, await world.signal(primary_signal=side, prediction=side))
    assert permit.entry_price == PRICE
    assert permit.qty == report.trades[0].qty


@pytest.mark.asyncio
async def test_exchange_reads_use_reconcile_priority_and_account_clock_scope(world: World) -> None:
    signal = await world.signal()
    await admitted(world, signal)
    for method in ("fetch_balance", "fetch_positions", "fetch_ticker", "fetch_risk_limit_tier1"):
        calls = world.fake.calls_to(method)  # type: ignore[arg-type]
        assert calls, method
        assert {call.priority for call in calls} == {RequestPriority.RECONCILE}
    assert world.clock.scopes[-1] == str(world.account)


# ---------------------------------------------------------------- 0, 1


@pytest.mark.asyncio
async def test_0_lost_process_lock_blocks_before_any_exchange_call(world: World) -> None:
    world.lock.held = False
    signal = await world.signal()
    assert await rejected(world, signal) is RiskReason.RISK_LOCK
    assert world.fake.calls_to("fetch_balance") == []
    await assert_logged(world, RiskReason.RISK_LOCK, with_signal=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["PAUSED", "RECONCILING", "STARTING", "ERROR", "EMERGENCY_STOP"])
async def test_1_bot_must_be_running(world: World, status: str) -> None:
    signal = await world.signal()
    async with world.engine.begin() as conn:
        values: dict[str, Any] = {"status": status}
        if status == "PAUSED":
            values["pause_reasons"] = ["COOLDOWN"]
        await conn.execute(update(Bot).where(Bot.id == world.bot).values(**values))
    assert await rejected(world, signal) is RiskReason.RISK_BOT_NOT_RUNNING
    await assert_logged(world, RiskReason.RISK_BOT_NOT_RUNNING, with_signal=False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("risk_status", "reason"),
    [("HALTED", RiskReason.RISK_HALTED), ("RESTRICTED", RiskReason.RISK_RESTRICTED)],
)
async def test_1_risk_status_must_be_normal(world: World, risk_status: str, reason: RiskReason) -> None:
    if risk_status == "HALTED":
        await world.halt()
    else:
        await world.set_state(risk_status=risk_status)
    signal = await world.signal()
    assert await rejected(world, signal) is reason
    # Gate статусів не змінює: бот лишається RUNNING (паузи ставить монітор лімітів, T4.2).
    async with world.sessions() as session:
        assert await session.scalar(select(Bot.status).where(Bot.id == world.bot)) == "RUNNING"


@pytest.mark.asyncio
async def test_1_active_emergency_stop_blocks(world: World) -> None:
    async with world.engine.begin() as conn:
        run = (
            await conn.execute(
                insert(EmergencyRun).values(account_id=world.account, trigger="UI").returning(EmergencyRun.id)
            )
        ).scalar_one()
    await world.set_state(emergency_run_id=run)
    signal = await world.signal()
    assert await rejected(world, signal) is RiskReason.RISK_EMERGENCY_STOP


@pytest.mark.asyncio
async def test_1_missing_system_state_blocks(world: World) -> None:
    # Рядок створює тригер, видалення забороняє інший (міграція 0010); перевірка gate — запобіжник на випадок ручного
    # втручання в БД. Тригери тут вимикає лише ця транзакція тесту (власник тестової БД).
    async with owner_begin(world.engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = replica"))
        await conn.execute(delete(SystemState).where(SystemState.account_id == world.account))
    signal = await world.signal()
    assert await rejected(world, signal) is RiskReason.RISK_CONFIG


@pytest.mark.asyncio
@pytest.mark.parametrize("host_id", [None, "bb"])
async def test_1_host_must_be_the_allowed_one(world: World, host_id: str | None) -> None:
    signal = await world.signal()
    outcome = await admit(world, signal, gate=world.gate(host_id=host_id))
    assert isinstance(outcome, EntryRejection)
    assert outcome.reason is RiskReason.RISK_HOST_MISMATCH


@pytest.mark.asyncio
async def test_1_restart_with_running_bot_and_fresh_reconcile_waits_for_this_process(world: World) -> None:
    # Рев'ю T4.0: `RUNNING` у БД і свіжий `last_reconcile_at_ms` попереднього процесу — замало.
    world.stream.confirmed = False
    signal = await world.signal()
    assert await rejected(world, signal) is RiskReason.RISK_RECONCILE_PENDING
    assert world.fake.calls_to("fetch_balance") == []
    world.stream.confirmed = True
    await admitted(world, signal)


@pytest.mark.asyncio
async def test_1_bot_of_another_account_is_refused(world: World, gate_engine: AsyncEngine) -> None:
    other = await build_world(gate_engine)
    signal = await other.signal()
    assert await rejected(world, signal, bot=other.bot) is RiskReason.RISK_SIGNAL_INVALID


def test_gate_refuses_a_stream_of_another_account(world: World) -> None:
    with pytest.raises(ValueError, match="іншого акаунта"):
        world.gate(account_id=uuid.uuid4())


# ---------------------------------------------------------------- 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("open_offset_ms", "computed_offset_ms", "reason"),
    [
        (-5_000, 0, None),
        (-5_001, 0, RiskReason.RISK_SIGNAL_STALE),
        (-5_001, -1, RiskReason.RISK_SIGNAL_STALE),
        (-HOUR, 0, RiskReason.RISK_SIGNAL_STALE),
        (0, 1_000, None),
        (0, 1_001, RiskReason.RISK_SIGNAL_INVALID),
    ],
    ids=[
        "delay-at-limit",
        "delay-over",
        "decision-late-from-open",
        "old-candle-computed-now",
        "future-within-tolerance",
        "future-beyond",
    ],
)
async def test_2_signal_age_counts_from_the_entry_candle_open(
    world: World, open_offset_ms: int, computed_offset_ms: int, reason: RiskReason | None
) -> None:
    """ТЗ §5.5: затримка `computed_at − open` свічки входу (та сама `entry_is_stale`, що в бектесті), і на момент
    рішення від відкриття свічки — не більше `max_signal_age_ms` (рев'ю T4.1). Зсуви — від «зараз»."""
    signal = await world.signal(entry_ms=FAKE_NOW_MS + open_offset_ms, computed_at_ms=FAKE_NOW_MS + computed_offset_ms)
    outcome = await admit(world, signal)
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
async def test_2_signal_age_is_measured_after_the_exchange_reads(world: World, fake_clock: FakeClock) -> None:
    """Повільна мережа (повтори, черга лімітера) не дає допуску на сигналі, що постарів за час читання біржі."""
    real = world.fake.fetch_risk_limit_tier1

    async def slow(*, priority: RequestPriority, symbol: str) -> RiskLimitTier:
        fake_clock.advance(5_001)
        return await real(priority=priority, symbol=symbol)

    world.fake.fetch_risk_limit_tier1 = slow  # type: ignore[method-assign]
    assert await rejected(world, await world.signal()) is RiskReason.RISK_SIGNAL_STALE


@pytest.mark.asyncio
async def test_exchange_reads_are_bounded_by_the_signal_life(world: World) -> None:
    hang = asyncio.Event()

    async def stuck(*, priority: RequestPriority, symbol: str) -> RiskLimitTier:
        await hang.wait()
        raise AssertionError("не мало дочекатися")

    world.fake.fetch_risk_limit_tier1 = stuck  # type: ignore[method-assign]
    outcome = await admit(world, await world.signal(), gate=world.gate(max_signal_age_ms=20))
    assert isinstance(outcome, EntryRejection)
    assert outcome.reason is RiskReason.RISK_ERROR
    assert outcome.details["error_type"] == "TimeoutError"


def test_signal_age_cannot_be_loosened(world: World) -> None:
    with pytest.raises(ValueError, match="max_signal_age_ms"):
        world.gate(max_signal_age_ms=5_001)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"decision": "SKIP"},
        {"prediction": "SHORT"},
        {"prediction": "NONE"},
        {"feature_schema_hash": "sha256:other"},
        {"status": "DONE"},
        {"status": "EXPIRED_UNEXECUTED"},
    ],
    ids=["skip", "prediction-differs", "prediction-none", "schema-differs", "done", "expired"],
)
async def test_2_signal_must_be_an_open_consistent_enter(world: World, overrides: dict[str, Any]) -> None:
    signal = await world.signal(**overrides)
    assert await rejected(world, signal) is RiskReason.RISK_SIGNAL_INVALID
    await assert_logged(world, RiskReason.RISK_SIGNAL_INVALID)


@pytest.mark.asyncio
async def test_2_executing_signal_is_still_enterable(world: World) -> None:
    signal = await world.signal(status="EXECUTING")
    await admitted(world, signal)


@pytest.mark.asyncio
async def test_2_unknown_signal_is_logged_without_signal_id(world: World) -> None:
    assert await rejected(world, uuid.uuid4()) is RiskReason.RISK_SIGNAL_INVALID
    await assert_logged(world, RiskReason.RISK_SIGNAL_INVALID, with_signal=False)


@pytest.mark.asyncio
async def test_2_model_retired_after_bot_start_blocks(world: World) -> None:
    # Рев'ю T2.11: статус перечитується з БД свіжою сесією, а не береться з `LoadedModel.db_status`.
    signal = await world.signal()
    await admitted(world, signal)
    async with world.engine.begin() as conn:
        await conn.execute(
            update(ModelArtifact)
            .where(ModelArtifact.model_version == world.model)
            .values(status="RETIRED", metadata_json=model_metadata(status="RETIRED"))
        )
    assert await rejected(world, signal) is RiskReason.RISK_MODEL_STATUS


@pytest.mark.parametrize("market", [{"trade_symbol": OTHER_SYMBOL}, {"timeframe": "4h"}], ids=["symbol", "timeframe"])
@pytest.mark.asyncio
async def test_2_model_of_another_market_blocks(world: World, market: dict[str, str]) -> None:
    """Останній рубіж після відмов старту, pending і `MODEL_SWAP` (T5.19): не прибирається."""
    signal = await world.signal()
    async with world.engine.begin() as conn:
        await conn.execute(update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(**market))
    assert await rejected(world, signal) is RiskReason.RISK_SIGNAL_INVALID
    async with world.sessions() as session:
        details = await session.scalar(select(RiskEvent.details).where(RiskEvent.signal_id == signal))
    assert details is not None
    assert details["problem"] == "model_market_differs"


@pytest.mark.asyncio
async def test_2_live_trades_only_an_approved_model(gate_engine: AsyncEngine) -> None:
    candidate = await build_world(gate_engine, mode="live")
    assert await rejected(candidate, await candidate.signal()) is RiskReason.RISK_MODEL_STATUS
    approved = await build_world(gate_engine, mode="live", model_status="APPROVED")
    await admitted(approved, await approved.signal())


async def _model_refusal(world: World, signal: uuid.UUID) -> dict[str, Any]:
    assert await rejected(world, signal) is RiskReason.RISK_MODEL_STATUS
    async with world.sessions() as session:
        details = await session.scalar(select(RiskEvent.details).where(RiskEvent.signal_id == signal))
    assert details is not None
    return dict(details)


@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
@pytest.mark.asyncio
async def test_2_trial_invalidated_after_bot_start_blocks(gate_engine: AsyncEngine, mode: str) -> None:
    """T2.32, рішення 0077: позначку, поставлену вже після допуску, gate читає з БД на кожному вході."""
    world = await build_world(gate_engine, mode=mode, model_status="APPROVED")
    signal = await world.signal()
    await admitted(world, signal)
    trial_id = await invalidate_model_trial(gate_engine, world.model)
    details = await _model_refusal(world, signal)
    assert details["problem"] == "trial_invalidated"
    assert str(trial_id) in details["error"]


@pytest.mark.asyncio
async def test_2_invalidated_trial_of_another_model_does_not_block(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, model_status="APPROVED")
    other = await build_world(gate_engine, model_status="APPROVED")
    await invalidate_model_trial(gate_engine, other.model)
    await admitted(world, await world.signal())


@pytest.mark.asyncio
async def test_2_live_needs_the_admission_of_the_model(gate_engine: AsyncEngine) -> None:
    """Рішення 0077: `APPROVED` без зв'язку з допуском Live не відкриває; Demo — як і раніше."""
    live = await build_world(gate_engine, mode="live", model_status="APPROVED", linked=False)
    assert "problem" not in await _model_refusal(live, await live.signal())
    demo = await build_world(gate_engine, model_status="APPROVED", linked=False)
    await admitted(demo, await demo.signal())


@pytest.mark.asyncio
@pytest.mark.parametrize("library", ["lightgbm", "scikit-learn"])
async def test_2_library_version_mismatch_blocks(world: World, library: str) -> None:
    # Рев'ю T4.0: відмова при розбіжності версії бібліотеки.
    metadata = model_metadata()
    metadata["reproducibility"]["library_versions"][library] = "0.0.0"
    async with world.engine.begin() as conn:
        await conn.execute(
            update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(metadata_json=metadata)
        )
    assert await rejected(world, await world.signal()) is RiskReason.RISK_MODEL_STATUS


@pytest.mark.asyncio
async def test_2_preprocessing_version_mismatch_blocks(world: World) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(
            update(ModelArtifact)
            .where(ModelArtifact.model_version == world.model)
            .values(metadata_json=model_metadata(preprocessing_version="0.9.0"))
        )
    assert await rejected(world, await world.signal()) is RiskReason.RISK_MODEL_STATUS


@pytest.mark.asyncio
async def test_2_signal_of_another_model_blocks(world: World, gate_engine: AsyncEngine) -> None:
    other = await build_world(gate_engine)
    signal = await world.signal()
    async with world.engine.begin() as conn:
        await conn.execute(update(Signal).where(Signal.id == signal).values(model_version=other.model))
    assert await rejected(world, signal) is RiskReason.RISK_SIGNAL_INVALID


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("from_h", "to_h", "resolved", "blocks"),
    [
        (-10, -9, False, True),
        (-1, 0, False, True),
        (0, 1, False, False),
        (-1301, -1300, False, False),
        (-1300, -1299, False, True),
        (-10, -9, True, False),
    ],
    ids=["inside", "last-hour", "after-entry", "before-window", "window-start", "resolved"],
)
async def test_2_open_data_gap_in_the_feature_window_blocks(
    world: World, from_h: int, to_h: int, resolved: bool, blocks: bool
) -> None:
    signal = await world.signal()
    async with world.engine.begin() as conn:
        gap = (
            await conn.execute(
                insert(DataGap)
                .values(
                    source="open_interest",
                    exchange="bybit",
                    symbol=SYMBOL,
                    timeframe="1h",
                    from_ms=FAKE_NOW_MS + from_h * HOUR,
                    to_ms=FAKE_NOW_MS + to_h * HOUR,
                    detected_at_ms=FAKE_NOW_MS - 2 * 86_400_000,
                    resolved_at_ms=FAKE_NOW_MS if resolved else None,
                )
                .returning(DataGap.id)
            )
        ).scalar_one()
    try:
        outcome = await admit(world, signal)
        if blocks:
            assert isinstance(outcome, EntryRejection)
            assert outcome.reason is RiskReason.RISK_DATA_GAP
        else:
            assert isinstance(outcome, PermitView)
    finally:
        async with owner_begin(world.engine) as conn:
            await conn.execute(delete(DataGap).where(DataGap.id == gap))


# Прогалини лише джерел фіч моделі (T4.9, рішення 0061): свічки — завжди і на повному вікні; дериватив моделі — лише
# у вікні його фічі (`derivative_window`, до `T − 1h`); невідомий набір джерел (`COLUMNS` світу) — усе (fail-closed).
_PRICE_ONLY: tuple[str, ...] = ()
_LIQ: tuple[str, ...] = ("liquidations",)
_ALL = ("funding", "open_interest", "premium_index", "long_short", "liquidations")
_UNKNOWN = None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sources", "gap_source", "from_h", "to_h", "blocks"),
    [
        (_PRICE_ONLY, "order_flow", -10, -9, False),
        (_PRICE_ONLY, "liquidations", -10, -9, False),
        (_PRICE_ONLY, "mark_candles", -10, -9, False),
        (_PRICE_ONLY, "index_candles", -10, -9, False),
        (_PRICE_ONLY, "open_interest", -2, -1, False),
        (_PRICE_ONLY, "candles", -10, -9, True),
        (_PRICE_ONLY, "candles", -1300, -1299, True),
        (_PRICE_ONLY, "candles", -1301, -1300, False),
        (_LIQ, "liquidations", -2, -1, True),
        (_LIQ, "liquidations", -25, -24, True),
        (_LIQ, "liquidations", -26, -25, False),
        (_LIQ, "liquidations", -1, 0, False),
        (_LIQ, "liquidations", -30, -29, False),
        (_LIQ, "open_interest", -2, -1, False),
        (_LIQ, "order_flow", -2, -1, False),
        (_LIQ, "candles", -1000, -999, True),
        (_ALL, "open_interest", -26, -25, True),
        (_ALL, "open_interest", -27, -26, False),
        (_ALL, "premium_index", -2, -1, True),
        (_ALL, "premium_index", -3, -2, False),
        (_ALL, "long_short", -2, -1, True),
        (_ALL, "order_flow", -2, -1, False),
        (_UNKNOWN, "order_flow", -10, -9, True),
        (_UNKNOWN, "mark_candles", -1000, -999, True),
        (_UNKNOWN, "liquidations", -1300, -1299, True),
        (_LIQ, "liquidations", -100, 5, True),
    ],
    ids=[
        "price-order_flow",
        "price-liquidations",
        "price-mark",
        "price-index",
        "price-open_interest",
        "price-candles",
        "price-candles-window-start",
        "price-candles-before-window",
        "liq-last-read-hour",
        "liq-first-read-hour",
        "liq-before-feature-window",
        "liq-hour-closing-at-entry",
        "liq-30h-ago",
        "liq-open_interest",
        "liq-order_flow",
        "liq-candles",
        "all-oi-first-read-hour",
        "all-oi-before-window",
        "all-premium-last-hour",
        "all-premium-older",
        "all-long_short",
        "all-order_flow",
        "unknown-order_flow",
        "unknown-mark",
        "unknown-liquidations-window-start",
        "liq-long-gap-covers-feature-window",
    ],
)
async def test_2_only_gaps_of_model_feature_sources_block(
    gate_engine: AsyncEngine,
    sources: tuple[str, ...] | None,
    gap_source: str,
    from_h: int,
    to_h: int,
    blocks: bool,
) -> None:
    columns = COLUMNS if sources is None else list(feature_columns(sources))
    world = await build_world(gate_engine, columns=columns)
    signal = await world.signal()
    async with world.engine.begin() as conn:
        gap = (
            await conn.execute(
                insert(DataGap)
                .values(
                    source=gap_source,
                    exchange="bybit",
                    symbol=SYMBOL,
                    timeframe="1h",
                    from_ms=FAKE_NOW_MS + from_h * HOUR,
                    to_ms=FAKE_NOW_MS + to_h * HOUR,
                    detected_at_ms=FAKE_NOW_MS - 2 * 86_400_000,
                )
                .returning(DataGap.id)
            )
        ).scalar_one()
    try:
        outcome = await admit(world, signal)
        if blocks:
            assert isinstance(outcome, EntryRejection)
            assert outcome.reason is RiskReason.RISK_DATA_GAP
            assert outcome.details == {"data_gap_id": gap, "source": gap_source}
            await assert_logged(world, RiskReason.RISK_DATA_GAP)
        else:
            assert isinstance(outcome, PermitView), outcome
    finally:
        async with owner_begin(world.engine) as conn:
            await conn.execute(delete(DataGap).where(DataGap.id == gap))


async def _open_gap(
    world: World, source: str, from_h: int, to_h: int, *, symbol: str = SYMBOL, resolved: bool = False
) -> int:
    async with world.engine.begin() as conn:
        gap: int = (
            await conn.execute(
                insert(DataGap)
                .values(
                    source=source,
                    exchange="bybit",
                    symbol=symbol,
                    timeframe="1h",
                    from_ms=FAKE_NOW_MS + from_h * HOUR,
                    to_ms=FAKE_NOW_MS + to_h * HOUR,
                    detected_at_ms=FAKE_NOW_MS - 2 * 86_400_000,
                    resolved_at_ms=FAKE_NOW_MS if resolved else None,
                )
                .returning(DataGap.id)
            )
        ).scalar_one()
    return gap


async def _drop_gaps(world: World, *ids: int) -> None:
    async with owner_begin(world.engine) as conn:
        await conn.execute(delete(DataGap).where(DataGap.id.in_(ids)))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("gap_source", "blocks"),
    [("candles", True), ("liquidations", False), ("open_interest", False), ("order_flow", False)],
    ids=["candles", "liquidations", "open_interest", "order_flow"],
)
async def test_2_rule_only_is_blocked_only_by_candles(gate_engine: AsyncEngine, gap_source: str, blocks: bool) -> None:
    world = await build_world(gate_engine, label_type="rule_only")
    signal = await world.signal()
    gap = await _open_gap(world, gap_source, -2, -1)
    try:
        outcome = await admit(world, signal)
        if blocks:
            assert isinstance(outcome, EntryRejection)
            assert outcome.reason is RiskReason.RISK_DATA_GAP
        else:
            assert isinstance(outcome, PermitView), outcome
    finally:
        await _drop_gaps(world, gap)


@pytest.mark.asyncio
async def test_2_resolved_gap_of_a_model_source_does_not_block(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, columns=list(feature_columns(_LIQ)))
    signal = await world.signal()
    gap = await _open_gap(world, "liquidations", -2, -1, resolved=True)
    try:
        assert isinstance(await admit(world, signal), PermitView)
    finally:
        await _drop_gaps(world, gap)


@pytest.mark.asyncio
async def test_2_unaligned_entry_of_a_derivative_model_is_a_risk_error(gate_engine: AsyncEngine) -> None:
    # Вікно дериватива від невирівняного `T` не визначене: відмова, а не пропуск перевірки (fail-closed).
    world = await build_world(gate_engine, columns=list(feature_columns(_LIQ)))
    outcome = await admit(world, await world.signal(entry_ms=FAKE_NOW_MS - 1_000))
    assert isinstance(outcome, EntryRejection)
    assert outcome.reason is RiskReason.RISK_ERROR
    assert outcome.details == {"error_type": "ValueError"}


@pytest.mark.asyncio
async def test_blocking_entry_gap_returns_the_oldest_overlapping_open_gap_of_the_symbol(world: World) -> None:
    other_symbol = await _open_gap(world, "candles", -10, -9, symbol=OTHER_SYMBOL)
    first = await _open_gap(world, "liquidations", -5, -4)
    second = await _open_gap(world, "candles", -3, -2)
    candles = GapWindow("candles", FAKE_NOW_MS - 20 * HOUR, FAKE_NOW_MS)
    liquidations = GapWindow("liquidations", FAKE_NOW_MS - 6 * HOUR, FAKE_NOW_MS)
    try:
        async with world.sessions() as session:
            found = await blocking_entry_gap(session, exchange="bybit", symbol=SYMBOL, windows=(candles, liquidations))
            assert found == (first, "liquidations")
            assert await blocking_entry_gap(session, exchange="bybit", symbol=SYMBOL, windows=(candles,)) == (
                second,
                "candles",
            )
            # Ряд прогалини має збігатися з рядом вікна; інший символ — не наш.
            order_flow = GapWindow("order_flow", FAKE_NOW_MS - 20 * HOUR, FAKE_NOW_MS)
            assert await blocking_entry_gap(session, exchange="bybit", symbol=SYMBOL, windows=(order_flow,)) is None
            assert (
                await blocking_entry_gap(session, exchange="bybit", symbol=OTHER_SYMBOL, windows=(liquidations,))
                is None
            )
            with pytest.raises(ValueError, match="вікно свічок"):
                await blocking_entry_gap(session, exchange="bybit", symbol=SYMBOL, windows=())
    finally:
        await _drop_gaps(world, other_symbol, first, second)


# ---------------------------------------------------------------- 2а


@pytest.mark.asyncio
async def test_2a_clock_blocks(world: World) -> None:
    world.clock.allowed = False
    assert await rejected(world, await world.signal()) is RiskReason.RISK_CLOCK


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "age_ms"),
    [("PreLaunch", 0), ("Trading", 86_400_000), ("Trading", -1)],
    ids=["not-trading", "stale", "from-future"],
)
async def test_2a_instrument_rules_block(world: World, status: str, age_ms: int) -> None:
    async with world.engine.begin() as conn:
        await conn.execute(instrument_upsert(world.mode, status=status, updated_at_ms=FAKE_NOW_MS - age_ms))
    try:
        assert await rejected(world, await world.signal()) is RiskReason.RISK_INSTRUMENT
    finally:
        async with world.engine.begin() as conn:
            await conn.execute(instrument_upsert(world.mode, status="Trading", updated_at_ms=FAKE_NOW_MS))


# ---------------------------------------------------------------- 3


@pytest.mark.asyncio
async def test_3_unprotected_position_of_any_bot_of_the_account_blocks(world: World) -> None:
    other = await world.add_bot(OTHER_SYMBOL)
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(PositionRow).values(
                position_values(
                    other,
                    world.account,
                    symbol=OTHER_SYMBOL,
                    protection_status="ENTRY_FILLED_UNPROTECTED",
                    unprotected_since_ms=FAKE_NOW_MS,
                )
            )
        )
    assert await rejected(world, await world.signal()) is RiskReason.RISK_UNPROTECTED


@pytest.mark.asyncio
async def test_3_degraded_protection_blocks(world: World) -> None:
    world.protection.degraded_accounts.add(world.account)
    assert await rejected(world, await world.signal()) is RiskReason.RISK_UNPROTECTED


@pytest.mark.asyncio
async def test_3_filled_entry_of_another_bot_without_position_blocks(world: World) -> None:
    # Рев'ю T4.0: вхід іншого бота виконано, PPM ще не створив рядок `positions` — і позиція незахищена, і рахується.
    other = await world.add_bot(OTHER_SYMBOL)
    old = await world.signal(bot=other, entry_ms=FAKE_NOW_MS - 5 * HOUR)
    async with world.engine.begin() as conn:
        await make_order(
            conn,
            world.account,
            world.mode,
            other,
            signal_id=old,
            symbol=OTHER_SYMBOL,
            state="FILLED",
            filled_qty=D("0.010"),
        )
    await world.limits(risk_limits(max_open_positions=1))
    assert await rejected(world, await world.signal()) is RiskReason.RISK_UNPROTECTED


@pytest.mark.asyncio
async def test_3_closed_position_does_not_block_a_new_entry(world: World) -> None:
    # Рев'ю T4.0: повторний вхід після закритої позиції п. 3 не блокує.
    old = await world.signal(entry_ms=FAKE_NOW_MS - 6 * HOUR)
    async with world.engine.begin() as conn:
        position = (
            await conn.execute(
                insert(PositionRow)
                .values(
                    position_values(
                        world.bot,
                        world.account,
                        status="CLOSED",
                        realized_pnl=D("12"),
                        opened_at_ms=FAKE_NOW_MS - 6 * HOUR,
                        closed_at_ms=FAKE_NOW_MS - 3 * HOUR,
                    )
                )
                .returning(PositionRow.id)
            )
        ).scalar_one()
        await make_order(
            conn,
            world.account,
            world.mode,
            world.bot,
            signal_id=old,
            state="FILLED",
            filled_qty=D("0.010"),
            position_id=position,
        )
    await admitted(world, await world.signal())


# ---------------------------------------------------------------- 4: конфіг і капітал


@pytest.mark.asyncio
async def test_4_missing_risk_config_blocks(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, config=False)
    assert await rejected(world, await world.signal()) is RiskReason.RISK_CONFIG


@pytest.mark.asyncio
async def test_4_unreadable_risk_config_blocks_until_a_confirmed_save(world: World) -> None:
    async with world.engine.begin() as conn:
        assert await add_risk_config_row(conn, world.account, {"bogus": "1"}) == 2
    signal = await world.signal()
    assert await rejected(world, signal) is RiskReason.RISK_CONFIG
    with pytest.raises(RiskConfigLooseningUnconfirmed):
        await world.limits(risk_limits())
    assert await rejected(world, signal) is RiskReason.RISK_CONFIG
    async with world.engine.begin() as conn:
        audit = await make_audit(conn, AUDIT_ACTION_RISK_LOOSEN, account_id=world.account)
    await world.limits(risk_limits(risk_per_trade_pct=D("0.0025")), audit=audit)
    permit = await admitted(world, signal)
    assert permit.risk_config_version == 3
    assert permit.qty * abs(permit.entry_price - permit.stop_price) <= D("25")


@pytest.mark.asyncio
async def test_4_latest_risk_config_version_is_used(world: World) -> None:
    await world.limits(risk_limits(risk_per_trade_pct=D("0.0025")))
    permit = await admitted(world, await world.signal())
    assert permit.risk_config_version == 2
    assert permit.qty * abs(permit.entry_price - permit.stop_price) <= D("25")


@pytest.mark.asyncio
async def test_4_missing_snapshot_blocks(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, snapshot=False)
    assert await rejected(world, await world.signal()) is RiskReason.RISK_EQUITY_STALE


@pytest.mark.asyncio
async def test_4_snapshot_of_the_previous_utc_day_blocks(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, snapshot=False)
    await world.snapshot(ts=FAKE_NOW_MS - 1)
    assert await rejected(world, await world.signal()) is RiskReason.RISK_EQUITY_STALE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("wallet", "peak", "reason"),
    [
        ("9000", "10000", RiskReason.RISK_MAX_DRAWDOWN),
        ("9000", "9999", None),
    ],
    ids=["drawdown-at-limit", "drawdown-below"],
)
async def test_4_drawdown_from_live_equity(
    gate_engine: AsyncEngine, wallet: str, peak: str, reason: RiskReason | None
) -> None:
    world = await build_world(gate_engine, wallet=wallet, snapshot=False)
    await world.snapshot(peak_equity=D(peak), day_start_equity=D(wallet), equity=D(wallet), wallet_balance=D(wallet))
    outcome = await admit(world, await world.signal())
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("day_start", "reason"),
    [("10000", RiskReason.RISK_DAILY_LOSS), ("9999", None)],
    ids=["daily-at-limit", "daily-below"],
)
async def test_4_daily_loss_from_live_equity(
    gate_engine: AsyncEngine, day_start: str, reason: RiskReason | None
) -> None:
    world = await build_world(gate_engine, wallet="9800", snapshot=False)
    await world.snapshot(peak_equity=D("10000"), day_start_equity=D(day_start), equity=D("9800"))
    outcome = await admit(world, await world.signal())
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
async def test_4_min_equity(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, wallet="99", snapshot=False)
    await world.snapshot(peak_equity=D("99"), day_start_equity=D("99"), equity=D("99"), wallet_balance=D("99"))
    assert await rejected(world, await world.signal()) is RiskReason.RISK_MIN_EQUITY


# ---------------------------------------------------------------- 4: позиції й експозиція


@pytest.mark.asyncio
async def test_4_manual_position_on_the_bot_symbol_counts_as_the_bot_position(world: World) -> None:
    world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.010"))
    await world.snapshot_after_wallet_move()  # ручна угода змінила гаманець (комісія)
    signal = await world.signal()
    # Без SL на біржі — незахищена позиція на символі бота (п. 3); із SL — зайнятий символ бота (п. 4).
    assert await rejected(world, signal) is RiskReason.RISK_UNPROTECTED
    await world.fake.set_position_protection(
        PositionProtection(symbol=SYMBOL, position_side=PositionSide.LONG, stop_loss=D("50000"))
    )
    assert await rejected(world, signal) is RiskReason.RISK_MAX_POSITIONS


@pytest.mark.asyncio
@pytest.mark.parametrize(("max_open", "reason"), [(1, RiskReason.RISK_MAX_POSITIONS), (2, None)])
async def test_4_exchange_position_on_another_symbol_counts(
    world: World, max_open: int, reason: RiskReason | None
) -> None:
    world.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.SHORT, qty=D("0.10"))
    await world.snapshot_after_wallet_move()  # ручна угода змінила гаманець (комісія)
    await world.limits(risk_limits(max_open_positions=max_open))
    outcome = await admit(world, await world.signal())
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
async def test_4_in_flight_entry_of_another_bot_counts_toward_max_positions(world: World) -> None:
    other = await world.add_bot(OTHER_SYMBOL)
    pending = await world.signal(bot=other)
    async with world.engine.begin() as conn:
        await make_order(conn, world.account, world.mode, other, signal_id=pending, symbol=OTHER_SYMBOL, state="OPEN")
    await world.limits(risk_limits(max_open_positions=1))
    assert await rejected(world, await world.signal()) is RiskReason.RISK_MAX_POSITIONS


@pytest.mark.asyncio
async def test_4_exposure_counts_other_positions_by_mark(world: World) -> None:
    # ETH 2 × 3 000 = 6 000 номіналу; стеля 0,6 × 10 000 = 6 000 — місця немає.
    world.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.LONG, qty=D("2"))
    await world.snapshot_after_wallet_move()  # ручна угода змінила гаманець (комісія)
    await world.limits(risk_limits(max_total_exposure_pct=D("0.6")))
    assert await rejected(world, await world.signal()) is RiskReason.RISK_EXPOSURE


@pytest.mark.asyncio
async def test_4_notional_is_capped_by_the_first_risk_limit_tier(world: World) -> None:
    world.fake.set_risk_limit(
        RiskLimitTier(
            symbol=SYMBOL,
            risk_limit_value=D("1000"),
            maintenance_margin_rate=D("0.005"),
            mm_deduction=D(0),
            max_leverage=D("100"),
        )
    )
    permit = await admitted(world, await world.signal())
    assert permit.qty * permit.entry_price <= D("1000")


@pytest.mark.asyncio
async def test_4_trades_today_count_entry_fills_since_utc_midnight(world: World, fake_clock: FakeClock) -> None:
    fake_clock.advance(2 * HOUR)
    now = FAKE_NOW_MS + 2 * HOUR
    await world.set_state(last_reconcile_at_ms=now)
    await world.snapshot(ts=now)
    old = await world.signal(entry_ms=now - HOUR)
    async with world.engine.begin() as conn:
        position = (
            await conn.execute(
                insert(PositionRow)
                .values(
                    position_values(
                        world.bot,
                        world.account,
                        status="CLOSED",
                        realized_pnl=D("5"),
                        opened_at_ms=now - HOUR,
                        closed_at_ms=now - 30 * MIN,
                    )
                )
                .returning(PositionRow.id)
            )
        ).scalar_one()
        order = await make_order(
            conn,
            world.account,
            world.mode,
            world.bot,
            signal_id=old,
            state="FILLED",
            filled_qty=D("0.010"),
            position_id=position,
        )
        fill = fill_values(order, world.account, world.mode, f"e-{uuid.uuid4().hex}")
        fill["ts_ms"] = now - HOUR
        await conn.execute(insert(Fill).values(fill))
    # Стеля лише знижується (підняти — послаблення з підтвердженням): спершу 2 — вхід є, потім 1 — немає.
    await world.limits(risk_limits(max_trades_per_day=2))
    await admitted(world, await world.signal(entry_ms=now))
    await world.limits(risk_limits(max_trades_per_day=1))
    assert await rejected(world, await world.signal(entry_ms=now + 1)) is RiskReason.RISK_MAX_TRADES_PER_DAY


@pytest.mark.asyncio
@pytest.mark.parametrize(("closed_hours_ago", "reason"), [(3, RiskReason.RISK_COOLDOWN), (8, None)])
async def test_4_cooldown_after_a_loss_streak_counts_bars_like_the_backtest(
    world: World, fake_clock: FakeClock, closed_hours_ago: int, reason: RiskReason | None
) -> None:
    fake_clock.advance(12 * HOUR)
    now = FAKE_NOW_MS + 12 * HOUR
    await world.set_state(last_reconcile_at_ms=now)
    await world.snapshot(ts=now)
    async with world.engine.begin() as conn:
        for index, hours in enumerate((11, closed_hours_ago)):
            await conn.execute(
                insert(PositionRow).values(
                    position_values(
                        world.bot,
                        world.account,
                        status="CLOSED",
                        realized_pnl=D("-10"),
                        opened_at_ms=now - (hours + 1) * HOUR - index,
                        closed_at_ms=now - hours * HOUR + 5 * MIN,
                    )
                )
            )
    await world.limits(risk_limits(max_consecutive_losses=2, cooldown_bars=8))
    outcome = await admit(world, await world.signal(entry_ms=now))
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
async def test_4_closed_externally_counts_as_a_loss_in_the_streak(world: World, fake_clock: FakeClock) -> None:
    """Рішення власника 2026-11-25 (T4.5): `CLOSED_EXTERNALLY` — завжди збиток, як у моніторі лімітів."""
    fake_clock.advance(12 * HOUR)
    now = FAKE_NOW_MS + 12 * HOUR
    await world.set_state(last_reconcile_at_ms=now)
    await world.snapshot(ts=now)
    async with world.engine.begin() as conn:
        for index, (status, pnl) in enumerate((("CLOSED", "-10"), ("CLOSED_EXTERNALLY", "0.42"))):
            await conn.execute(
                insert(PositionRow).values(
                    position_values(
                        world.bot,
                        world.account,
                        status=status,
                        close_reason="EXTERNAL" if status == "CLOSED_EXTERNALLY" else None,
                        realized_pnl=D(pnl),
                        opened_at_ms=now - (4 - index) * HOUR - index,
                        closed_at_ms=now - (3 - index) * HOUR,
                    )
                )
            )
    await world.limits(risk_limits(max_consecutive_losses=2, cooldown_bars=8))
    outcome = await admit(world, await world.signal(entry_ms=now))
    assert isinstance(outcome, EntryRejection)
    assert outcome.reason is RiskReason.RISK_COOLDOWN


@pytest.mark.asyncio
@pytest.mark.parametrize(("side", "reason"), [("LONG", RiskReason.RISK_FUNDING), ("SHORT", None)])
async def test_4_funding_against_the_entry_blocks_only_when_enabled(
    world: World, side: str, reason: RiskReason | None
) -> None:
    world.fake.set_quote(SYMBOL, bid=PRICE, ask=PRICE, funding_rate=D("0.002"))
    signal = await world.signal(primary_signal=side, prediction=side)
    await admitted(world, signal)  # перевірка вимкнена за замовчуванням
    await world.limits(risk_limits(max_funding_rate_abs=D("0.001")))
    outcome = await admit(world, signal)
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
async def test_4_rule_only_in_live_takes_the_minimum_lot(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, mode="live", model_status="APPROVED", label_type="rule_only")
    permit = await admitted(world, await world.signal())
    assert permit.qty == INSTRUMENT.min_qty


@pytest.mark.asyncio
async def test_4_rule_only_outside_live_is_sized_normally(gate_engine: AsyncEngine) -> None:
    world = await build_world(gate_engine, label_type="rule_only")
    permit = await admitted(world, await world.signal())
    assert permit.qty > INSTRUMENT.min_qty


# ---------------------------------------------------------------- 4а


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("side", "quote", "reason"),
    [
        ("LONG", "60090", None),
        ("LONG", "60091", RiskReason.RISK_MAX_SLIPPAGE),
        ("SHORT", "59910", None),
        ("SHORT", "59909", RiskReason.RISK_MAX_SLIPPAGE),
    ],
    ids=["long-at-limit", "long-over", "short-at-limit", "short-over"],
)
async def test_4a_quote_slippage_against_the_signal_price(
    world: World, side: str, quote: str, reason: RiskReason | None
) -> None:
    world.fake.set_quote(SYMBOL, bid=D(quote), ask=D(quote))
    signal = await world.signal(primary_signal=side, prediction=side)
    outcome = await admit(world, signal)
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


# ---------------------------------------------------------------- 5, 6


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["SUBMITTING", "SUBMISSION_UNKNOWN"])
async def test_5_unresolved_order_of_the_account_blocks(world: World, state: str) -> None:
    other = await world.add_bot(OTHER_SYMBOL)
    pending = await world.signal(bot=other)
    async with world.engine.begin() as conn:
        await make_order(conn, world.account, world.mode, other, signal_id=pending, symbol=OTHER_SYMBOL, state=state)
    assert await rejected(world, await world.signal()) is RiskReason.RISK_UNRESOLVED_ORDER


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("age_ms", "reason"),
    [(60_000, None), (60_001, RiskReason.RISK_RECONCILE_STALE)],
    ids=["at-limit", "over"],
)
async def test_6_reconcile_age(world: World, fake_clock: FakeClock, age_ms: int, reason: RiskReason | None) -> None:
    fake_clock.advance(HOUR)
    now = FAKE_NOW_MS + HOUR
    await world.snapshot(ts=now)
    await world.set_state(last_reconcile_at_ms=now - age_ms)
    outcome = await admit(world, await world.signal(entry_ms=now))
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
async def test_6_never_reconciled_blocks(world: World) -> None:
    await world.set_state(last_reconcile_at_ms=None)
    assert await rejected(world, await world.signal()) is RiskReason.RISK_RECONCILE_STALE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("age_ms", "reason"),
    [(180_000, None), (180_001, RiskReason.RISK_EQUITY_STALE)],
    ids=["at-limit", "over"],
)
async def test_6_equity_snapshot_age(
    world: World, fake_clock: FakeClock, age_ms: int, reason: RiskReason | None
) -> None:
    fake_clock.advance(HOUR)
    now = FAKE_NOW_MS + HOUR
    await world.snapshot(ts=now - age_ms)
    await world.set_state(last_reconcile_at_ms=now)
    outcome = await admit(world, await world.signal(entry_ms=now))
    if reason is None:
        assert isinstance(outcome, PermitView)
    else:
        assert isinstance(outcome, EntryRejection)
        assert outcome.reason is reason


@pytest.mark.asyncio
@pytest.mark.parametrize("amount", ["1000", "-1000", "0.01"], ids=["deposit", "withdrawal", "funding-sized"])
async def test_6_wallet_moved_since_the_snapshot_blocks_until_the_next_snapshot(world: World, amount: str) -> None:
    """Рев'ю T4.1, передача в T4.2: депозит між знімками маскує денний збиток — живий equity вже з депозитом, а
    початок дня ще зі знімка (збиток 300 + депозит 1000 → «прибуток»). Будь-який рух гаманця біржі після знімка
    (депозит, виведення, funding, реалізований PnL) — вхід лише після наступного узгодженого знімка, де монітор
    застосував потік до якорів (`RISK_EQUITY_STALE`). Знімок після fill і `BalanceUpdate` запитується одразу."""
    world.fake.transfer(D(amount))
    rejection = await admit(world, await world.signal())
    assert isinstance(rejection, EntryRejection)
    assert rejection.reason is RiskReason.RISK_EQUITY_STALE
    await assert_logged(world, RiskReason.RISK_EQUITY_STALE)


# ---------------------------------------------------------------- збої


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["fetch_balance", "fetch_positions", "fetch_ticker", "fetch_risk_limit_tier1"])
async def test_exchange_failure_is_a_rejection_not_an_entry(world: World, method: str) -> None:
    world.fake.fail_next(method, Fault.timeout())  # type: ignore[arg-type]
    assert await rejected(world, await world.signal()) is RiskReason.RISK_ERROR
    await assert_logged(world, RiskReason.RISK_ERROR, with_signal=False)


@pytest.mark.asyncio
async def test_rejection_stands_when_the_journal_cannot_be_written(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.clock.allowed = False
    real_insert = insert

    def failing_insert(table: Any) -> Any:
        if table is RiskEvent:
            raise RuntimeError("db down")
        return real_insert(table)

    monkeypatch.setattr(gate_module, "insert", failing_insert)
    with capture_logs() as logs:
        assert await rejected(world, await world.signal()) is RiskReason.RISK_CLOCK
    assert any(entry["event"] == "risk_gate_rejection_not_recorded" for entry in logs)
    assert await journal(world) == ([], [])


# ---------------------------------------------------------------- лок входів акаунта і допуск


@pytest.mark.asyncio
async def test_second_bot_waits_for_the_account_entry_lock_and_sees_the_first_entry(world: World) -> None:
    other = await world.add_bot(OTHER_SYMBOL)
    await world.limits(risk_limits(max_open_positions=1))
    gate = world.gate()
    first_signal = await world.signal()
    second_signal = await world.signal(bot=other)
    async with gate.admit(world.request(first_signal)) as first:
        assert isinstance(first, EntryPermit)
        second = asyncio.create_task(_outcome(gate, world.request(second_signal, bot=other)))
        for _ in range(20):
            await asyncio.sleep(0)
        assert not second.done(), "другий вхід акаунта мав чекати на лок"
        # Перший вхід записав намір (як create_order у T5.2) до виходу з блоку.
        async with world.engine.begin() as conn:
            await make_order(conn, world.account, world.mode, world.bot, signal_id=first_signal, state="CREATED")
    outcome = await second
    assert isinstance(outcome, EntryRejection)
    assert outcome.reason is RiskReason.RISK_MAX_POSITIONS


async def _outcome(gate: RiskGate, request: Any) -> EntryPermit | EntryRejection:
    async with gate.admit(request) as outcome:
        return outcome


@pytest.mark.asyncio
async def test_consume_releases_the_lock_before_the_block_ends(world: World) -> None:
    other = await world.add_bot(OTHER_SYMBOL)
    gate = world.gate()
    first_signal = await world.signal()
    second_signal = await world.signal(bot=other)
    async with gate.admit(world.request(first_signal)) as first:
        assert isinstance(first, EntryPermit)
        first.bind(uuid.uuid4())
        first.consume()
        eth = world.request(second_signal, bot=other, atr=D("30"), reference_price=D("3000"))
        second = await asyncio.wait_for(_outcome(gate, eth), 5)
        assert isinstance(second, EntryPermit)


@pytest.mark.asyncio
async def test_permit_is_revoked_when_the_block_ends(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        permit.require_usable()
    with pytest.raises(PermitError, match="використано"):
        permit.require_usable()


@pytest.mark.asyncio
async def test_permit_expires_by_the_monotonic_clock(world: World, fake_clock: FakeClock) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        fake_clock.jump_wall(-3_600_000)
        permit.require_usable()
        fake_clock.advance(RISK_PERMIT_TTL_MS)
        with pytest.raises(PermitError, match="прострочено"):
            permit.require_usable()


@pytest.mark.asyncio
async def test_permit_binds_one_order_only(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        order = uuid.uuid4()
        permit.bind(order)
        permit.check_order(order)
        with pytest.raises(PermitError, match="іншого ордера"):
            permit.bind(uuid.uuid4())
        with pytest.raises(PermitError, match="не цього ордера"):
            permit.check_order(uuid.uuid4())


@pytest.mark.asyncio
async def test_two_gate_instances_of_one_account_share_the_entry_lock(world: World) -> None:
    """Рев'ю T4.1: лок входів — у супервізорі акаунта, тож gate на кожного бота однаково серіалізує входи."""
    other = await world.add_bot(OTHER_SYMBOL)
    await world.limits(risk_limits(max_open_positions=1))
    first_signal = await world.signal()
    second_signal = await world.signal(bot=other)
    async with world.gate().admit(world.request(first_signal)) as first:
        assert isinstance(first, EntryPermit)
        eth = world.request(second_signal, bot=other, atr=D("30"), reference_price=D("3000"))
        second = asyncio.create_task(_outcome(world.gate(), eth))
        for _ in range(20):
            await asyncio.sleep(0)
        assert not second.done(), "другий екземпляр gate того самого акаунта мав чекати на лок"
        async with world.engine.begin() as conn:
            await make_order(conn, world.account, world.mode, world.bot, signal_id=first_signal, state="CREATED")
    outcome = await second
    assert isinstance(outcome, EntryRejection)
    assert outcome.reason is RiskReason.RISK_MAX_POSITIONS


@pytest.mark.asyncio
async def test_3_exchange_position_without_sl_on_a_bot_symbol_blocks(world: World) -> None:
    other = await world.add_bot(OTHER_SYMBOL)
    assert other is not None
    world.fake.open_external_position(symbol=OTHER_SYMBOL, side=PositionSide.LONG, qty=D("0.10"))
    assert await rejected(world, await world.signal()) is RiskReason.RISK_UNPROTECTED


@pytest.mark.asyncio
async def test_3_imported_exchange_order_does_not_block_entries_forever(world: World) -> None:
    """Ручна угода без `orderLinkId` (ордер `EXCHANGE`) `position_id` не отримає: це не «незахищений вхід бота»."""
    async with world.engine.begin() as conn:
        await make_order(
            conn,
            world.account,
            world.mode,
            None,
            origin="EXCHANGE",
            client_order_id=None,
            exchange_order_id=f"ex-{uuid.uuid4().hex}",
            symbol=OTHER_SYMBOL,
            state="FILLED",
            filled_qty=D("0.010"),
        )
    await admitted(world, await world.signal())


@pytest.mark.asyncio
async def test_permit_fields_are_read_only(world: World) -> None:
    async with world.gate().admit(world.request(await world.signal())) as permit:
        assert isinstance(permit, EntryPermit)
        with pytest.raises(AttributeError, match="не змінюється"):
            permit.qty = D("100")  # type: ignore[misc]


# ---------------------------------------------------------------- ізоляція акаунтів


@pytest.mark.asyncio
async def test_halted_demo_account_does_not_affect_live(gate_engine: AsyncEngine) -> None:
    demo = await build_world(gate_engine)
    live = await build_world(gate_engine, mode="live", model_status="APPROVED")
    await demo.halt()
    assert await rejected(demo, await demo.signal()) is RiskReason.RISK_HALTED
    await admitted(live, await live.signal())
    await live.halt()
    await demo.release_halt()
    assert await rejected(live, await live.signal(entry_ms=FAKE_NOW_MS + 1)) is RiskReason.RISK_HALTED
    await admitted(demo, await demo.signal(entry_ms=FAKE_NOW_MS + 1))
