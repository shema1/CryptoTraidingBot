"""Перемикання моделі `MODEL_SWAP` у циклі бота (T5.4 2/3; ТЗ §5.4.1, `docs/architecture/b2-bot.md` §7).

Справжні — БД (гард `ctb_bot_model_guard`, OCC статусу й моделі), `RiskGate`, `cancel_recorded_order`,
`FakeExchangeAdapter` (межа адаптера: REST-перевірка кроку 3, скасування входу). Підмінені — як у
`test_bot_loop.py`: модель (файли — межа процесу; статус моделі процедура однаково читає з БД), дані бота й потік
свічок.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.core.clock import FakeClock, now_ms
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import PositionSide, Side, StopOrderType
from app.ml.artifacts import ArtifactError, InferenceBlocked
from app.ml.models import DriftCheck, ModelArtifact
from app.reconcile.orders import apply_exchange_order
from app.trading import bot_control
from app.trading.bot_loop import BotLoop
from app.trading.bot_status import write_model_swap
from app.trading.model_swap import MODEL_SWAP_STUCK_DEFERRALS, ModelSwap, ModelSwapInconsistent, SwapOutcome
from app.trading.models import Bot, Order, Position, Signal
from app.trading.models import Fill as Fill_
from tests.db.factories import fill_values, order_values, position_values, signal_values
from tests.exchange.factories import OTHER_SYMBOL, SYMBOL
from tests.risk.gate_world import PRICE, build_world, insert_model, invalidate_model_trial
from tests.trading.test_bot_control_db import _model_stub
from tests.trading.test_bot_loop import (
    HOUR,
    Harness,
    StubModel,
    T,
    Verdict,
    _bot_position,
    _candle,
    _close_position,
    _entry_order,
    _exchange_close,
    _exchange_fact,
    _order,
    _resting_entry,
    _slippage_rows,
    gate_engine,
    harness,
    migrated_db,
    test_db_lock,
    test_db_url,
)

__all__ = ["gate_engine", "harness", "migrated_db", "test_db_lock", "test_db_url"]

pytestmark = [pytest.mark.integration]

D = Decimal


async def _new_model(harness: Harness, *, status: str = "CANDIDATE") -> str:
    async with harness.world.engine.begin() as conn:
        return await insert_model(conn, status=status)


async def _pending(harness: Harness, *, status: str = "CANDIDATE") -> str:
    model = await _new_model(harness, status=status)
    await harness.set_bot(pending_model_version=model)
    return model


async def _bot(harness: Harness) -> Any:
    async with harness.world.sessions() as session:
        return (
            await session.execute(
                select(
                    Bot.status,
                    Bot.pause_reasons,
                    Bot.model_version,
                    Bot.pending_model_version,
                    Bot.previous_model_version,
                ).where(Bot.id == harness.world.bot)
            )
        ).one()


async def _signal_models(harness: Harness) -> list[tuple[int, str, str]]:
    async with harness.world.sessions() as session:
        rows = (
            await session.execute(
                select(Signal.entry_candle_open_time_ms, Signal.model_version, Signal.status)
                .where(Signal.bot_id == harness.world.bot)
                .order_by(Signal.entry_candle_open_time_ms)
            )
        ).all()
    return [(row.entry_candle_open_time_ms, row.model_version, row.status) for row in rows]


def _events(logs: Sequence[Mapping[str, Any]], event: str) -> list[Mapping[str, Any]]:
    return [entry for entry in logs if entry["event"] == event]


async def _candle_at(harness: Harness, loop: BotLoop, decision_ms: int) -> None:
    harness.clock.set_now(decision_ms + 300)
    await loop.on_candle(_candle(decision_ms))


# --- щасливий шлях ---


@pytest.mark.asyncio
async def test_swap_on_a_flat_bot_switches_the_model_and_trades_it_on_the_same_candle(harness: Harness) -> None:
    old = harness.world.model
    new = await _pending(harness)
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons) == ("RUNNING", [])
    assert (bot.model_version, bot.pending_model_version, bot.previous_model_version) == (new, None, old)
    assert loop.model_version == new
    # Пауза `MODEL_SWAP` стояла на час процедури і знята; сигнал цієї свічки — уже нової моделі, вхід пройшов gate.
    added = _events(logs, "bot_pause_reason_added")
    removed = _events(logs, "bot_pause_reason_removed")
    assert [(e["reason"], e["status_after"]) for e in added] == [("MODEL_SWAP", "PAUSED")]
    assert [(e["reason"], e["status_after"]) for e in removed] == [("MODEL_SWAP", "RUNNING")]
    assert await _signal_models(harness) == [(T, new, "EXECUTING")]
    [entry] = await harness.entries()
    assert entry.order_type == "MARKET"
    # Крок 3: REST біржі з пріоритетом звірки, не захисту.
    swap_calls = [
        (call.method, call.args.get("symbol", call.args.get("symbols")), call.priority)
        for call in harness.world.fake.calls
        if call.method in ("fetch_open_orders", "fetch_positions")
    ]
    assert swap_calls[:2] == [
        ("fetch_open_orders", SYMBOL, RequestPriority.RECONCILE),
        ("fetch_positions", [SYMBOL], RequestPriority.RECONCILE),
    ]
    # Модель і буфер не змінились за джерелами: старий буфер лишається, нового не будували.
    assert harness.built == []
    assert harness.data.aclosed == 0
    assert harness.models[new].warm_rows  # прогрів нової моделі на рядку буфера до запису


@pytest.mark.asyncio
async def test_without_pending_nothing_is_touched(harness: Harness) -> None:
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    assert not _events(logs, "bot_pause_reason_added")
    bot = await _bot(harness)
    assert (bot.status, bot.model_version, bot.previous_model_version) == ("RUNNING", harness.world.model, None)
    assert not _events(logs, "model_swap_deferred")
    assert not harness.world.fake.calls_to("fetch_open_orders")


@pytest.mark.asyncio
async def test_other_pause_reasons_keep_the_bot_paused_after_the_swap(harness: Harness) -> None:
    new = await _pending(harness)
    await harness.set_bot(status="PAUSED", pause_reasons=["MANUAL"])
    loop = harness.loop()
    await loop.on_candle(_candle())
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons, bot.model_version) == ("PAUSED", ["MANUAL"], new)
    assert loop.model_version == new
    # `PAUSED` — нового входу немає, сигнал нової моделі відхилено до gate.
    assert await _signal_models(harness) == [(T, new, "EXPIRED_UNEXECUTED")]


@pytest.mark.asyncio
async def test_new_sources_build_a_new_buffer_and_check_its_window(harness: Harness) -> None:
    new = await _pending(harness)
    harness.models[new] = StubModel(new)
    harness.models[new].source_set = frozenset({"open_interest"})
    loop = harness.loop()
    old_data = harness.data
    await loop.on_candle(_candle())
    [built] = harness.built
    assert built.sources == frozenset({"open_interest"})
    # Прогрів — на рядку нового буфера; вікно свічки перевірено на новому буфері, старий закрито.
    assert harness.models[new].warm_rows
    assert built.checks == [T]
    assert old_data.aclosed == 1
    assert loop.model_version == new
    assert (await _bot(harness)).model_version == new


# --- відкласти: позиція, ордери, статус ---


@pytest.mark.asyncio
async def test_open_position_defers_the_swap_without_pausing(harness: Harness) -> None:
    old = harness.world.model
    new = await _pending(harness)
    await _bot_position(harness)
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons, bot.model_version, bot.pending_model_version) == ("RUNNING", [], old, new)
    assert loop.model_version == old
    assert not _events(logs, "bot_pause_reason_added")
    [deferred] = _events(logs, "model_swap_deferred")
    assert (deferred["stage"], deferred["reason"]) == ("precondition", "position_open")
    assert not harness.world.fake.calls_to("fetch_open_orders")  # без мережі, поки БД бачить позицію


@pytest.mark.asyncio
async def test_rollback_under_an_open_position_does_not_change_the_model(harness: Harness) -> None:
    """Відкат — одна дія людини (pending ← попередня), але модель під позицією не підміняється."""
    old = harness.world.model
    new = await _pending(harness)
    loop = harness.loop()
    await loop.on_candle(_candle())
    assert (await _bot(harness)).model_version == new

    async def loader(_session: Any, _version: str) -> object:
        return _model_stub()  # файлів моделі в тестовій БД немає (межа — файли артефакту)

    change = await bot_control.rollback_model(harness.world.sessions, harness.world.bot, model_loader=loader)
    assert change.model_version == old
    await _bot_position(harness)
    await _candle_at(harness, loop, T + HOUR)
    bot = await _bot(harness)
    assert (bot.model_version, bot.pending_model_version, bot.previous_model_version) == (new, old, old)
    assert loop.model_version == new


@pytest.mark.parametrize(
    ("state", "reduce_only", "filled", "reason"),
    [
        ("SUBMISSION_UNKNOWN", False, None, "entry_in_flight"),
        ("SUBMITTING", False, None, "entry_in_flight"),
        ("PARTIALLY_FILLED", False, D("0.005"), "entry_in_flight"),
        ("OPEN", True, None, "exit_in_flight"),
    ],
    ids=["unknown", "submitting", "partial", "exit"],
)
@pytest.mark.asyncio
async def test_orders_that_cannot_be_canceled_defer_the_swap(
    harness: Harness, state: str, reduce_only: bool, filled: Decimal | None, reason: str
) -> None:
    new = await _pending(harness)
    values: dict[str, Any] = {"state": state, "reduce_only": reduce_only}
    if filled is not None:
        values["filled_qty"] = filled
    await _entry_order(harness, None, **values)
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    [deferred] = _events(logs, "model_swap_deferred")
    assert deferred["reason"] == reason
    bot = await _bot(harness)
    assert (bot.model_version, bot.pending_model_version, bot.pause_reasons) == (harness.world.model, new, [])
    assert "cancel_order" not in harness.calls


@pytest.mark.parametrize("status", ["RECONCILING", "STARTING", "ERROR", "EMERGENCY_STOP"])
@pytest.mark.asyncio
async def test_only_running_or_paused_bot_swaps(harness: Harness, status: str) -> None:
    new = await _pending(harness)
    await harness.set_bot(status=status)
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    [deferred] = _events(logs, "model_swap_deferred")
    assert deferred["reason"] == "bot_status"
    bot = await _bot(harness)
    assert (bot.status, bot.model_version, bot.pending_model_version) == (status, harness.world.model, new)


@pytest.mark.asyncio
async def test_order_on_the_exchange_defers_and_lifts_the_pause_and_old_model_trades(harness: Harness) -> None:
    """Крок 3: REST бачить відкритий ордер на символі — перемикання відкладено, `MODEL_SWAP` знято, свічка йде старою
    моделлю (b2 §7 крок 5, рішення власника 2026-11-27 п. 5)."""
    old = harness.world.model
    new = await _pending(harness)
    harness.world.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.010"), price=PRICE - D("5000"))
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [deferred] = _events(logs, "model_swap_deferred")
    assert (deferred["stage"], deferred["reason"]) == ("exchange_check", "exchange_orders_open")
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons, bot.model_version, bot.pending_model_version) == ("RUNNING", [], old, new)
    assert loop.model_version == old
    assert await _signal_models(harness) == [(T, old, "EXECUTING")]


@pytest.mark.asyncio
async def test_position_on_the_exchange_defers_the_swap(harness: Harness) -> None:
    new = await _pending(harness)
    harness.world.fake.open_external_position(symbol=SYMBOL, side=PositionSide.LONG, qty=D("0.010"))
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    [deferred] = _events(logs, "model_swap_deferred")
    assert deferred["reason"] == "exchange_position_open"
    bot = await _bot(harness)
    assert (bot.pause_reasons, bot.model_version, bot.pending_model_version) == ([], harness.world.model, new)


@pytest.mark.asyncio
async def test_live_entry_is_canceled_and_the_swap_waits_for_the_exchange_to_confirm(harness: Harness) -> None:
    """Крок 2 скасовує живий вхід (`PENDING_CANCEL`, пріоритет звірки); поки біржа не підтвердила `CANCELED`, крок 3
    бачить нетермінальний ордер у БД — перемикання на наступній межі, стара модель торгує далі."""
    new = await _pending(harness)
    signal_id = await harness.world.signal(entry_ms=T - HOUR, computed_at_ms=T - HOUR + 200, status="EXECUTING")
    order_id = await _resting_entry(harness, signal_id)
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    assert (await _order(harness, order_id)).state == "PENDING_CANCEL"
    assert harness.calls[0] == "cancel_order"
    assert harness.priorities[0] is RequestPriority.RECONCILE
    [deferred] = _events(logs, "model_swap_deferred")
    assert (deferred["stage"], deferred["reason"]) == ("exchange_check", "db_entry_in_flight")
    bot = await _bot(harness)
    assert (bot.pause_reasons, bot.model_version, bot.pending_model_version) == ([], harness.world.model, new)
    assert loop.model_version == harness.world.model
    # Факт біржі `CANCELED` (WS / звірка) — наступна межа перемикає.
    fact = await _exchange_fact(harness, order_id)
    async with harness.world.sessions() as session, session.begin():
        await apply_exchange_order(
            session, account_id=harness.world.account, order=fact, source="WS", reason="ws_order_update"
        )
    assert (await _order(harness, order_id)).state == "CANCELED"
    await _candle_at(harness, loop, T + HOUR)
    assert loop.model_version == new
    assert (await _bot(harness)).model_version == new


@pytest.mark.asyncio
async def test_signal_of_the_old_model_is_refused_by_the_gate_after_the_swap(harness: Harness) -> None:
    """Свіжий сигнал старої моделі без ордера (падіння між сигналом і ордером), а модель тим часом перемкнулась:
    відновлення веде його в gate, і gate відмовляє (`model_differs`) — входу немає."""
    new = await _pending(harness)
    signal_id = await harness.world.signal(entry_ms=T, computed_at_ms=T + 200, status="NEW")
    loop = harness.loop()
    await loop.on_candle(_candle())
    assert (await _bot(harness)).model_version == new
    async with harness.world.sessions() as session:
        status = await session.scalar(select(Signal.status).where(Signal.id == signal_id))
    assert status == "EXPIRED_UNEXECUTED"
    assert await harness.entries() == []
    assert ("RISK", "REJECT", "RISK_SIGNAL_INVALID") in await harness.journal()


# --- несумісне: pending очищається ---


@pytest.mark.parametrize(
    "case",
    ["schema", "artifact", "status"],
)
@pytest.mark.asyncio
async def test_incompatible_model_is_rejected_and_old_model_keeps_trading(harness: Harness, case: str) -> None:
    old = harness.world.model
    new = await _pending(harness, status="TRAINED" if case == "status" else "CANDIDATE")
    harness.models[new] = StubModel(new)
    if case == "schema":
        harness.models[new].warm_error = InferenceBlocked("feature_schema_hash не збігається з поточними фічами")
    elif case == "artifact":
        harness.load_error = ArtifactError("хеш файлу моделі не збігається з БД")
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [rejected] = _events(logs, "model_swap_rejected")
    assert rejected["log_level"] == "critical"
    assert rejected["pending_cleared"] is True
    assert (
        rejected["reason"]
        == {
            "schema": "model_incompatible",
            "artifact": "model_not_loadable",
            "status": "model_not_tradable",
        }[case]
    )
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons) == ("RUNNING", [])
    assert (bot.model_version, bot.pending_model_version, bot.previous_model_version) == (old, None, None)
    assert loop.model_version == old
    assert await _signal_models(harness) == [(T, old, "EXECUTING")]


@pytest.mark.asyncio
async def test_rejected_new_buffer_is_closed_and_old_buffer_stays(harness: Harness) -> None:
    new = await _pending(harness)
    harness.models[new] = StubModel(new)
    harness.models[new].source_set = frozenset({"open_interest"})
    harness.models[new].warm_error = InferenceBlocked("feature_schema_hash не збігається з поточними фічами")
    loop = harness.loop()
    old_data = harness.data
    await loop.on_candle(_candle())
    [built] = harness.built
    assert built.aclosed == 1
    assert old_data.aclosed == 0
    assert old_data.checks == []
    assert (await _bot(harness)).pending_model_version is None


@pytest.mark.asyncio
async def test_model_retired_between_check_and_write_is_rejected(harness: Harness) -> None:
    new = await _pending(harness)

    async def retire_while_loading(version: str) -> StubModel:
        async with harness.world.engine.begin() as conn:
            await conn.execute(
                update(ModelArtifact).where(ModelArtifact.model_version == version).values(status="RETIRED")
            )
        return StubModel(version)

    harness.load_model = retire_while_loading  # type: ignore[method-assign,assignment]
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [rejected] = _events(logs, "model_swap_rejected")
    assert rejected["reason"] == "model_not_tradable"
    bot = await _bot(harness)
    assert (bot.model_version, bot.pending_model_version) == (harness.world.model, None)
    assert loop.model_version == harness.world.model
    assert new != harness.world.model


@pytest.mark.parametrize("while_loading", [False, True], ids=["before", "between-check-and-write"])
@pytest.mark.asyncio
async def test_a_model_of_an_invalidated_trial_is_rejected(harness: Harness, while_loading: bool) -> None:
    """T2.32, рішення 0077: pending призначили до позначки — на межі свічки модель уже не приймається."""
    old = harness.world.model
    new = await _pending(harness, status="APPROVED")

    async def marked_while_loading(version: str) -> StubModel:
        await invalidate_model_trial(harness.world.engine, version)
        return StubModel(version)

    if while_loading:
        harness.load_model = marked_while_loading  # type: ignore[method-assign,assignment]
    else:
        await invalidate_model_trial(harness.world.engine, new)
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [rejected] = _events(logs, "model_swap_rejected")
    assert (rejected["log_level"], rejected["reason"]) == ("critical", "trial_invalidated")
    bot = await _bot(harness)
    assert (bot.status, bot.model_version, bot.pending_model_version) == ("RUNNING", old, None)
    assert loop.model_version == old


@pytest.mark.asyncio
async def test_a_bot_leaves_the_model_of_an_invalidated_trial_by_a_swap(
    gate_engine: AsyncEngine, fake_clock: FakeClock
) -> None:
    """Поточна модель недійсна: входів немає, а перемикання на придатну модель працює як завжди."""
    world = await build_world(gate_engine, model_status="APPROVED")
    fake_clock.set_now(T + 300)
    harness = Harness(world, fake_clock)
    await invalidate_model_trial(gate_engine, world.model)
    loop = harness.loop()
    await loop.on_candle(_candle())
    assert await _signal_models(harness) == [(T, world.model, "EXPIRED_UNEXECUTED")]
    assert await harness.entries() == []
    assert ("RISK", "REJECT", "RISK_MODEL_STATUS") in await harness.journal()
    new = await _pending(harness)
    await _candle_at(harness, loop, T + HOUR)
    assert loop.model_version == new
    assert (await _bot(harness)).model_version == new


async def _drift_pause(harness: Harness, model_version: str) -> None:
    """Рядок щоденної перевірки drift, що поставив модель на паузу (серія триває, рішення 0049 п. 12)."""
    async with harness.world.engine.begin() as conn:
        await conn.execute(
            insert(DriftCheck).values(
                model_version=model_version,
                day_ms=20_000 * 86_400_000,
                outcome="MEASURED",
                max_psi=D("0.4"),
                breach=True,
                breach_streak=3,
                paused=True,
                details={"pause_cause": "BREACH_STREAK"},
                checked_at_ms=now_ms(),
            )
        )


@pytest.mark.parametrize("when", ["before_the_swap", "after_the_checks"])
@pytest.mark.asyncio
async def test_model_paused_by_drift_is_rejected_and_old_model_keeps_trading(harness: Harness, when: str) -> None:
    """Рев'ю T6.2: модель на паузі drift не стає моделлю бота і через `MODEL_SWAP`. Пауза, закомічена після перевірки
    `_prepare` (тут — поки вантажиться модель), видна запису кроку 4: він бере лок drift моделі першим."""
    old = harness.world.model
    new = await _pending(harness)
    if when == "before_the_swap":
        await _drift_pause(harness, new)
        harness.models[new] = StubModel(new)
    else:

        async def pause_while_loading(version: str) -> StubModel:
            await _drift_pause(harness, version)
            return StubModel(version)

        harness.load_model = pause_while_loading  # type: ignore[method-assign,assignment]
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [rejected] = _events(logs, "model_swap_rejected")
    assert rejected["reason"] == "model_drift_paused"
    assert rejected["pending_cleared"] is True
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons) == ("RUNNING", [])
    assert (bot.model_version, bot.pending_model_version, bot.previous_model_version) == (old, None, None)
    assert loop.model_version == old
    assert await _signal_models(harness) == [(T, old, "EXECUTING")]


@pytest.mark.asyncio
async def test_pending_replaced_by_a_human_during_the_swap_is_neither_switched_nor_cleared(harness: Harness) -> None:
    """Людина замінила pending, поки йшла процедура: запис (OCC) не проходить — `bot_changed`, і новий pending не
    чіпається, навіть якщо стару ціль треба було б відхилити."""
    first = await _pending(harness)
    second = await _new_model(harness)

    async def replace_while_loading(version: str) -> StubModel:
        await harness.set_bot(pending_model_version=second)
        return StubModel(version)

    harness.load_model = replace_while_loading  # type: ignore[method-assign,assignment]
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [deferred] = _events(logs, "model_swap_deferred")
    assert (deferred["stage"], deferred["reason"]) == ("write", "bot_changed")
    bot = await _bot(harness)
    assert (bot.status, bot.model_version, bot.pending_model_version) == ("RUNNING", harness.world.model, second)
    assert loop.model_version == harness.world.model
    assert first != second


# --- тимчасові збої: pending лишається ---


@pytest.mark.asyncio
async def test_transient_failure_keeps_pending_and_is_critical_once_per_series(harness: Harness) -> None:
    old = harness.world.model
    new = await _pending(harness)
    harness.load_error = OSError("диск недоступний")
    # Без входів: живий вхід першої свічки інакше відклав би перемикання на другій (передумова), а не збій.
    harness.model.verdict = Verdict("SKIP", "NONE", D("0.3"), D("0"), "CONFIDENCE_BELOW_MIN")
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
        await _candle_at(harness, loop, T + HOUR)
    [critical] = _events(logs, "model_swap_failed")
    assert (critical["log_level"], critical["stage"], critical["error_type"]) == ("critical", "prepare", "OSError")
    [again] = _events(logs, "model_swap_failed_again")
    assert again["log_level"] == "warning"
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons, bot.model_version, bot.pending_model_version) == ("RUNNING", [], old, new)
    assert loop.model_version == old
    # Обидві свічки торгують старою моделлю (пауза знімається після кожної невдалої процедури).
    assert [(row[1], row[2]) for row in await _signal_models(harness)] == [(old, "EXPIRED_UNEXECUTED")] * 2
    # Збій минув — перемикання на наступній межі.
    harness.load_error = None
    await _candle_at(harness, loop, T + 2 * HOUR)
    assert loop.model_version == new


@pytest.mark.asyncio
async def test_exchange_failure_in_step_three_is_transient(harness: Harness) -> None:
    new = await _pending(harness)
    harness.world.fake.fail_next("fetch_open_orders", Fault.unavailable())
    with capture_logs() as logs:
        await harness.loop().on_candle(_candle())
    [critical] = _events(logs, "model_swap_failed")
    assert critical["stage"] == "exchange_check"
    bot = await _bot(harness)
    assert (bot.pause_reasons, bot.model_version, bot.pending_model_version) == ([], harness.world.model, new)


@pytest.mark.asyncio
async def test_buffer_that_does_not_build_keeps_the_old_model_and_buffer(harness: Harness) -> None:
    new = await _pending(harness)
    harness.models[new] = StubModel(new)
    harness.models[new].source_set = frozenset({"open_interest"})
    harness.build_error = ConnectionError("REST недоступний")
    loop = harness.loop()
    old_data = harness.data
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [critical] = _events(logs, "model_swap_failed")
    assert critical["stage"] == "prepare"
    assert loop.model_version == harness.world.model
    assert old_data.aclosed == 0
    assert (await _bot(harness)).pending_model_version == new


# --- перервана процедура і узгодженість ---


@pytest.mark.parametrize(
    ("reasons", "after"),
    [(["MODEL_SWAP"], ("RUNNING", [])), (["MODEL_SWAP", "MANUAL"], ("PAUSED", ["MANUAL"]))],
    ids=["only-swap", "with-manual"],
)
@pytest.mark.asyncio
async def test_restart_in_the_middle_of_the_swap_lifts_the_stale_pause_on_task_start(
    harness: Harness, reasons: list[str], after: tuple[str, list[str]]
) -> None:
    """Процес упав після кроку 1: рядок бота `PAUSED` з `MODEL_SWAP`, модель стара, pending на місці. Старт задачі
    бота знімає застарілу причину, модель — та, що в БД."""
    new = await _pending(harness)
    await harness.set_bot(status="PAUSED", pause_reasons=reasons)
    with capture_logs() as logs:
        await harness.loop().recover()
    assert _events(logs, "model_swap_stale_reason_removed")
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons) == after
    assert (bot.model_version, bot.pending_model_version) == (harness.world.model, new)


@pytest.mark.asyncio
async def test_stale_swap_reason_is_lifted_on_a_candle_even_when_the_bot_cannot_swap(harness: Harness) -> None:
    await harness.set_bot(status="RECONCILING", pause_reasons=["MODEL_SWAP"])
    await harness.loop().on_candle(_candle())
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons) == ("RECONCILING", [])


@pytest.mark.asyncio
async def test_loop_model_other_than_the_bot_row_kills_the_task(harness: Harness) -> None:
    harness.model = StubModel(await _new_model(harness))
    with pytest.raises(ModelSwapInconsistent):
        await harness.loop().on_candle(_candle())
    assert await harness.entries() == []


@pytest.mark.asyncio
async def test_swap_result_is_reported_by_the_procedure(harness: Harness) -> None:
    """`ModelSwap.run` напряму: `NONE` без pending, `DONE` з моделлю і без нового буфера за тих самих джерел."""
    swap = harness.model_swap()
    none = await swap.run(current=harness.model, data=harness.data, decision_ms=T)
    assert none.outcome is SwapOutcome.NONE
    new = await _pending(harness)
    done = await swap.run(current=harness.model, data=harness.data, decision_ms=T)
    assert (done.outcome, done.target, done.data) == (SwapOutcome.DONE, new, None)
    assert done.model is harness.models[new]
    # Процедура сама не торгує: ордерів бота немає.
    assert await harness.entries() == []


@pytest.mark.parametrize(
    ("values", "written"),
    [
        ({"status": "PAUSED", "pause_reasons": ["MODEL_SWAP"]}, True),
        ({"status": "RECONCILING", "pause_reasons": ["MODEL_SWAP"]}, True),
        ({"status": "PAUSED", "pause_reasons": ["MANUAL"]}, False),
        ({"status": "RUNNING", "pause_reasons": []}, False),
        ({"status": "ERROR", "pause_reasons": ["MODEL_SWAP"]}, False),
        ({"status": "EMERGENCY_STOP", "pause_reasons": ["MODEL_SWAP"]}, False),
    ],
    ids=["paused-swap", "reconciling-swap", "no-swap-reason", "running", "error", "emergency"],
)
@pytest.mark.asyncio
async def test_swap_write_needs_the_swap_pause_and_an_active_bot(
    harness: Harness, values: dict[str, Any], written: bool
) -> None:
    """Запис кроку 4 (`bot_status.write_model_swap`, OCC): лише з паузою `MODEL_SWAP` і не з `ERROR` /
    `EMERGENCY_STOP`; модель і pending мають бути тими, що перевірила процедура."""
    old = harness.world.model
    new = await _pending(harness)
    await harness.set_bot(**values)
    async with harness.world.sessions() as session, session.begin():
        assert await write_model_swap(session, harness.world.bot, from_model=new, to_model=old) is None
        other = await write_model_swap(session, harness.world.bot, from_model=old, to_model=old + "-x")
        assert other is None
        version = await write_model_swap(session, harness.world.bot, from_model=old, to_model=new)
    assert (version is not None) is written
    bot = await _bot(harness)
    expected = (new, None, old) if written else (old, new, None)
    assert (bot.model_version, bot.pending_model_version, bot.previous_model_version) == expected


# --- slippage після перемикання (T5.4 3/3, «Передано» з рев'ю T5.3) ---


async def _set_costs(harness: Harness, model_version: str, **costs: str) -> None:
    """Модель витрат моделі в рядку БД (`metadata_json.cost_model` — те саме джерело, що бере gate для розміру)."""
    async with harness.world.engine.begin() as conn:
        metadata = (
            await conn.execute(select(ModelArtifact.metadata_json).where(ModelArtifact.model_version == model_version))
        ).scalar_one()
        metadata = {**metadata, "cost_model": {**metadata["cost_model"], **costs}}
        await conn.execute(
            update(ModelArtifact).where(ModelArtifact.model_version == model_version).values(metadata_json=metadata)
        )


async def _filled_entry_of(
    harness: Harness, model_version: str, *, entry_ms: int, price: Decimal, closed_position: bool = False
) -> uuid.UUID:
    """Виконаний вхід бота за сигналом моделі `model_version` (опорна `open[t]` = `PRICE`, ATR 600). З
    `closed_position` — вхід прив'язаний до вже закритої позиції цього сигналу (інакше позиції ще немає)."""
    async with harness.world.engine.begin() as conn:
        signal_id = (
            await conn.execute(
                insert(Signal)
                .values(
                    signal_values(
                        harness.world.bot,
                        model_version,
                        entry_ms,
                        status="DONE",
                        reference_price=PRICE,
                        entry_atr=D("600"),
                    )
                )
                .returning(Signal.id)
            )
        ).scalar_one()
        position_id = None
        if closed_position:
            position_id = (
                await conn.execute(
                    insert(Position)
                    .values(
                        position_values(
                            harness.world.bot,
                            harness.world.account,
                            mode=harness.world.mode,
                            status="CLOSED",
                            signal_id=signal_id,
                            entry_atr=D("600"),
                            opened_at_ms=entry_ms + 500,
                            closed_at_ms=entry_ms + HOUR,
                        )
                    )
                    .returning(Position.id)
                )
            ).scalar_one()
        order_id: uuid.UUID = (
            await conn.execute(
                insert(Order)
                .values(
                    order_values(
                        harness.world.account,
                        harness.world.mode,
                        harness.world.bot,
                        signal_id=signal_id,
                        position_id=position_id,
                        state="FILLED",
                        filled_qty=D("0.010"),
                        exchange_order_id=f"ex-entry-{uuid.uuid4().hex}",
                    )
                )
                .returning(Order.id)
            )
        ).scalar_one()
        fill = fill_values(order_id, harness.world.account, harness.world.mode, f"e-{uuid.uuid4().hex}")
        fill.update(side="BUY", qty=D("0.010"), price=price)
        await conn.execute(insert(Fill_).values(fill))
    return order_id


@pytest.mark.asyncio
async def test_slippage_after_a_swap_uses_the_cost_model_of_the_order_model(harness: Harness) -> None:
    """Рев'ю T5.3 → T5.4: очікуваний slippage рядка — з `cost_model` моделі, що відкрила угоду (`model_version`
    сигналу входу / сигналу позиції), а не моделі циклу. Перемикання і рядки — на одній свічці: SL позиції старої
    моделі закрився перед межею, а вхід нової моделі вже виконаний."""
    old = harness.world.model
    _signal_id, position_id = await _bot_position(harness)
    sl_order = await _exchange_close(harness, price=D("59370"), stop=StopOrderType.STOP_LOSS)
    await _close_position(harness, position_id)
    new = await _pending(harness)
    await _set_costs(harness, new, slippage_entry_atr="0.3")  # SL нової — 2× вхід = 0.6
    harness.models[new] = StubModel(new)
    harness.models[new].side = None  # без входу на межі: лише перемикання і журнал
    new_entry = await _filled_entry_of(harness, new, entry_ms=T - 2 * HOUR, price=D("60030"), closed_position=True)
    harness.model.side = None
    loop = harness.loop()
    await _candle_at(harness, loop, T)
    assert loop.model_version == new
    rows = {row.order_id: row for row in await _slippage_rows(harness)}
    assert set(rows) == {sl_order, new_entry}
    # SL угоди старої моделі: 2 × 0.05 її моделі витрат, не 0.6 нової моделі циклу.
    assert (rows[sl_order].reason_code, rows[sl_order].slippage_atr) == ("STOP_LOSS", D("0.05"))
    assert D(rows[sl_order].details["expected_slippage_atr"]) == D("0.1")
    assert rows[sl_order].details["model_version"] == old
    # Вхід нової моделі — її модель витрат.
    assert (rows[new_entry].reason_code, rows[new_entry].slippage_atr) == ("ENTRY", D("0.05"))
    assert D(rows[new_entry].details["expected_slippage_atr"]) == D("0.3")
    assert rows[new_entry].details["model_version"] == new


@pytest.mark.asyncio
async def test_slippage_of_an_old_model_order_without_a_swap_uses_its_own_cost_model(harness: Harness) -> None:
    """Те саме без перемикання в цьому циклі (рестарт після нього): модель циклу інша, ніж модель ордера, — рядок
    бере модель витрат ордера; модель, що не читається, — error `slippage_row_failed` лише для свого рядка."""
    old = harness.world.model
    new = await _new_model(harness)
    await _set_costs(harness, new, slippage_entry_atr="0.3")
    broken = await _new_model(harness)
    await _set_costs(harness, broken, slippage_entry_atr="-1")  # `CostModel` відмовляє: ставка < 0
    old_entry = await _filled_entry_of(harness, old, entry_ms=T - 3 * HOUR, price=D("60030"))
    new_entry = await _filled_entry_of(harness, new, entry_ms=T - 2 * HOUR, price=D("60060"))
    await _filled_entry_of(harness, broken, entry_ms=T - HOUR, price=D("60030"))
    harness.model.side = None
    with capture_logs() as logs:
        await _candle_at(harness, harness.loop(), T)
    rows = {row.order_id: row for row in await _slippage_rows(harness)}
    assert set(rows) == {old_entry, new_entry}
    assert (D(rows[old_entry].details["expected_slippage_atr"]), rows[old_entry].details["model_version"]) == (
        D("0.05"),
        old,
    )
    assert (rows[new_entry].slippage_atr, D(rows[new_entry].details["expected_slippage_atr"])) == (D("0.1"), D("0.3"))
    assert rows[new_entry].details["model_version"] == new
    assert [entry["log_level"] for entry in _events(logs, "slippage_row_failed")] == ["error"]


# --- рев'ю T5.4 (3/3) ---


class _Sessions:
    """Фабрика сесій із збоями на межі БД: `broken` — нова сесія не відкривається; `fail_update_bots` — `UPDATE bots`
    запису моделі кроку 4 падає (з'єднання обірвалось у тілі транзакції) і ламає фабрику; `commit` — явний
    `commit()` кроку 4: `"after"` — коміт пройшов, але відповідь загубилась; `"before"` — коміт не дійшов до сервера."""

    def __init__(self, harness: Harness) -> None:
        self._inner = harness.world.sessions
        self.broken = False
        self.fail_update_bots = False
        self.commit: str | None = None

    def __call__(self) -> Any:
        if self.broken:
            raise ConnectionError("БД недоступна")
        session = self._inner()
        outer = self

        if self.fail_update_bots:
            execute = session.execute

            async def failing_execute(statement: Any, *args: Any, **kwargs: Any) -> Any:
                sql = str(statement).lstrip()
                if sql.startswith("UPDATE bots") and "previous_model_version" in sql:
                    outer.broken = True
                    raise ConnectionError("з'єднання обірвалось")
                return await execute(statement, *args, **kwargs)

            session.execute = failing_execute  # type: ignore[method-assign]
        if self.commit is not None:
            commit = session.commit
            mode = self.commit

            async def failing_commit() -> None:
                if mode == "after":
                    await commit()
                raise ConnectionError("відповідь на COMMIT загубилась")

            session.commit = failing_commit  # type: ignore[method-assign]
        return session


def _swap_with(harness: Harness, sessions: _Sessions) -> ModelSwap[Any, Any]:
    return ModelSwap(
        sessions,  # type: ignore[arg-type]
        harness.world.fake,
        bot_id=harness.world.bot,
        account_id=harness.world.account,
        symbol=SYMBOL,
        mode=harness.world.mode,
        load_model=harness.load_model,
        build_data=harness.build_data,
        reconcile=harness.stream.trigger,
    )


@pytest.mark.asyncio
async def test_entry_filled_without_a_position_yet_defers_the_swap(harness: Harness) -> None:
    """Рев'ю T5.4 п. 4: вхід уже `FILLED` (термінальний), а позицію PPM ще не створив (`position_id IS NULL`), біржа ж
    віддає позицію із запізненням — перемикання відкладається, а не проходить під позицією (ТЗ §5.4.1)."""
    await _filled_entry_of(harness, harness.world.model, entry_ms=T - HOUR, price=D("60030"))
    new = await _pending(harness)
    with capture_logs() as logs:
        result = await harness.model_swap().run(current=harness.model, data=harness.data, decision_ms=T)
    assert (result.outcome, result.reason) == (SwapOutcome.DEFERRED, "entry_without_position")
    assert [e["stage"] for e in _events(logs, "model_swap_deferred")] == ["precondition"]
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons, bot.model_version, bot.pending_model_version) == (
        "RUNNING",
        [],
        harness.world.model,
        new,
    )


@pytest.mark.asyncio
async def test_db_failure_before_the_pause_is_a_temporary_failure(harness: Harness) -> None:
    """Рев'ю T5.4 п. 6: збій БД у знятті застарілої причини чи в передумові — `FAILED` (CRITICAL раз на серію), а не
    смерть задачі бота: паузи ще немає, стара модель лишається, наступна межа повторить."""
    sessions = _Sessions(harness)
    swap = _swap_with(harness, sessions)
    new = await _pending(harness)
    sessions.broken = True
    with capture_logs() as logs:
        first = await swap.run(current=harness.model, data=harness.data, decision_ms=T)
        second = await swap.run(current=harness.model, data=harness.data, decision_ms=T + HOUR)
    assert (first.outcome, second.outcome) == (SwapOutcome.FAILED, SwapOutcome.FAILED)
    assert [e["stage"] for e in _events(logs, "model_swap_failed")] == ["precondition"]
    assert [e["stage"] for e in _events(logs, "model_swap_failed_again")] == ["precondition"]
    sessions.broken = False
    done = await swap.run(current=harness.model, data=harness.data, decision_ms=T + 2 * HOUR)
    assert (done.outcome, done.target) == (SwapOutcome.DONE, new)


@pytest.mark.asyncio
async def test_lost_reply_to_a_committed_step_4_is_a_done_swap(harness: Harness) -> None:
    """Рев'ю T5.4 п. 3: коміт кроку 4 пройшов, відповідь загубилась — статус транзакції (`pg_xact_status`) каже
    `committed`, результат `DONE`, у пам'яті нова модель (як у БД)."""
    sessions = _Sessions(harness)
    sessions.commit = "after"
    old = harness.world.model
    new = await _pending(harness)
    with capture_logs() as logs:
        result = await _swap_with(harness, sessions).run(current=harness.model, data=harness.data, decision_ms=T)
    assert (result.outcome, result.target) == (SwapOutcome.DONE, new)
    assert result.model is harness.models[new]
    assert _events(logs, "model_swap_commit_uncertain_but_written")
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons) == ("RUNNING", [])
    assert (bot.model_version, bot.pending_model_version, bot.previous_model_version) == (new, None, old)


@pytest.mark.asyncio
async def test_commit_of_step_4_that_never_reached_the_server_is_a_temporary_failure(harness: Harness) -> None:
    """Рев'ю T5.4 п. 3: коміт кроку 4 не дійшов (транзакція відкочена) — `aborted`, `FAILED`, pending лишається, стара
    модель чинна; наступна межа перемикає."""
    sessions = _Sessions(harness)
    sessions.commit = "before"
    new = await _pending(harness)
    swap = _swap_with(harness, sessions)
    with capture_logs() as logs:
        result = await swap.run(current=harness.model, data=harness.data, decision_ms=T)
    assert result.outcome is SwapOutcome.FAILED
    assert [e["stage"] for e in _events(logs, "model_swap_failed")] == ["write"]
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons, bot.model_version, bot.pending_model_version) == (
        "RUNNING",
        [],
        harness.world.model,
        new,
    )
    sessions.commit = None
    done = await swap.run(current=harness.model, data=harness.data, decision_ms=T + HOUR)
    assert (done.outcome, done.target) == (SwapOutcome.DONE, new)


@pytest.mark.asyncio
async def test_failure_inside_step_4_before_commit_is_not_an_unknown_model(harness: Harness) -> None:
    """Рев'ю T5.4 п. 3(b): збій у тілі транзакції кроку 4 (до `COMMIT`) — запису точно немає: `FAILED`, навіть якщо
    БД потім не відповідає зовсім (раніше перечитування падало і бот ставав `ERROR`)."""
    sessions = _Sessions(harness)
    sessions.fail_update_bots = True
    new = await _pending(harness)
    with capture_logs() as logs:
        result = await _swap_with(harness, sessions).run(current=harness.model, data=harness.data, decision_ms=T)
    assert result.outcome is SwapOutcome.FAILED
    assert [e["stage"] for e in _events(logs, "model_swap_failed")] == ["write"]
    assert not _events(logs, "model_swap_commit_unknown")
    sessions.broken = False
    sessions.fail_update_bots = False
    bot = await _bot(harness)
    assert (bot.model_version, bot.pending_model_version) == (harness.world.model, new)
    # Крок 5 не записався (БД лежала) — застарілу причину знімає наступний прохід.
    assert bot.pause_reasons == ["MODEL_SWAP"]
    done = await harness.model_swap().run(current=harness.model, data=harness.data, decision_ms=T + HOUR)
    assert done.outcome is SwapOutcome.DONE


@pytest.mark.asyncio
async def test_swap_stuck_on_the_exchange_alerts_once_per_series(harness: Harness) -> None:
    """Рев'ю T5.4 п. 7: ручний чи чужий ордер на символі відкладає перемикання на кожній межі. Після
    `MODEL_SWAP_STUCK_DEFERRALS` поспіль — CRITICAL `model_swap_stuck` один раз на серію (людина інакше думала б, що
    модель уже перемкнулась); новий pending починає серію заново."""
    harness.world.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.010"), price=PRICE - D("5000"))
    await _pending(harness)
    swap = harness.model_swap()
    with capture_logs() as logs:
        for bar in range(MODEL_SWAP_STUCK_DEFERRALS + 2):
            result = await swap.run(current=harness.model, data=harness.data, decision_ms=T + bar * HOUR)
            assert result.outcome is SwapOutcome.DEFERRED
    stuck = _events(logs, "model_swap_stuck")
    assert len(stuck) == 1
    assert (stuck[0]["log_level"], stuck[0]["deferrals"], stuck[0]["reason"]) == (
        "critical",
        MODEL_SWAP_STUCK_DEFERRALS,
        "exchange_orders_open",
    )
    other = await _pending(harness)
    with capture_logs() as logs:
        for bar in range(MODEL_SWAP_STUCK_DEFERRALS):
            await swap.run(current=harness.model, data=harness.data, decision_ms=T + (30 + bar) * HOUR)
    assert [e["pending_model_version"] for e in _events(logs, "model_swap_stuck")] == [other]


@pytest.mark.asyncio
async def test_deferral_in_the_precondition_breaks_the_stuck_series(harness: Harness) -> None:
    """Рев'ю T5.4 (safety-check): серія «застрягло» — лише відкладання після паузи поспіль. Відкладання в передумові
    (позиція бота) серію обриває: 10 + 14 відкладань на біржі з позицією між ними — не 24 поспіль, CRITICAL немає."""
    harness.world.fake.place_external_order(symbol=SYMBOL, side=Side.BUY, qty=D("0.010"), price=PRICE - D("5000"))
    await _pending(harness)
    swap = harness.model_swap()
    with capture_logs() as logs:
        for bar in range(10):
            await swap.run(current=harness.model, data=harness.data, decision_ms=T + bar * HOUR)
        _signal_id, position_id = await _bot_position(harness)
        deferred = await swap.run(current=harness.model, data=harness.data, decision_ms=T + 10 * HOUR)
        assert (deferred.outcome, deferred.reason) == (SwapOutcome.DEFERRED, "position_open")
        await _close_position(harness, position_id)
        for bar in range(MODEL_SWAP_STUCK_DEFERRALS - 10):
            await swap.run(current=harness.model, data=harness.data, decision_ms=T + (11 + bar) * HOUR)
    assert _events(logs, "model_swap_stuck") == []


# --- модель іншого ринку (T5.19) ---


FOREIGN_MARKETS = [
    pytest.param({"symbol": OTHER_SYMBOL}, "symbol", id="symbol"),
    pytest.param({"timeframe": "4h"}, "timeframe", id="timeframe"),
]


async def _foreign_pending(harness: Harness, market: Mapping[str, Any], *, status: str = "CANDIDATE") -> str:
    """Pending чужого ринку: `set_pending_model` його вже не приймає, але він міг лишитися з часів до T5.19."""
    async with harness.world.engine.begin() as conn:
        model = await insert_model(conn, status=status, **market)
    await harness.set_bot(pending_model_version=model)
    return model


@pytest.mark.parametrize("status", ["CANDIDATE", "MECHANICAL"])
@pytest.mark.parametrize(("market", "field"), FOREIGN_MARKETS)
@pytest.mark.asyncio
async def test_model_of_another_market_is_rejected_and_old_model_keeps_trading(
    harness: Harness, market: dict[str, str], field: str, status: str
) -> None:
    old = harness.world.model
    new = await _foreign_pending(harness, market, status=status)
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [rejected] = _events(logs, "model_swap_rejected")
    assert (rejected["log_level"], rejected["reason"], rejected["field"], rejected["pending_cleared"]) == (
        "critical",
        "model_market_differs",
        field,
        True,
    )
    bot = await _bot(harness)
    assert (bot.status, bot.pause_reasons) == ("RUNNING", [])
    assert (bot.model_version, bot.pending_model_version, bot.previous_model_version) == (old, None, None)
    assert loop.model_version == old
    assert await _signal_models(harness) == [(T, old, "EXECUTING")]
    assert new not in harness.models  # файли моделі не читались
    assert harness.built == []


@pytest.mark.parametrize(
    ("market", "field"), [({"trade_symbol": OTHER_SYMBOL}, "symbol"), ({"timeframe": "4h"}, "timeframe")]
)
@pytest.mark.asyncio
async def test_model_market_is_checked_again_in_the_write(harness: Harness, market: dict[str, str], field: str) -> None:
    old = harness.world.model
    await _pending(harness)

    async def move_while_loading(version: str) -> StubModel:
        async with harness.world.engine.begin() as conn:
            await conn.execute(update(ModelArtifact).where(ModelArtifact.model_version == version).values(**market))
        return StubModel(version)

    harness.load_model = move_while_loading  # type: ignore[method-assign,assignment]
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [rejected] = _events(logs, "model_swap_rejected")
    assert (rejected["reason"], rejected["field"]) == ("model_market_differs", field)
    bot = await _bot(harness)
    assert (bot.status, bot.model_version, bot.pending_model_version) == ("RUNNING", old, None)
    assert loop.model_version == old


@pytest.mark.asyncio
async def test_foreign_pending_under_an_open_position_leaves_the_position_and_its_exits_alone(
    harness: Harness,
) -> None:
    """З відкритою позицією до перевірки моделі не доходить: без паузи, без мережі, виконавець time-stop
    пробуджується. Позицію закрито — наступна межа відхиляє pending."""
    old = harness.world.model
    new = await _foreign_pending(harness, {"symbol": OTHER_SYMBOL})
    _signal_id, position_id = await _bot_position(harness)
    loop = harness.loop()
    with capture_logs() as logs:
        await loop.on_candle(_candle())
    [deferred] = _events(logs, "model_swap_deferred")
    assert (deferred["stage"], deferred["reason"]) == ("precondition", "position_open")
    assert not _events(logs, "model_swap_rejected")
    assert not _events(logs, "bot_pause_reason_added")
    assert harness.time_stop.wakes == [("candle", True)]
    assert not harness.world.fake.calls_to("fetch_open_orders")
    assert harness.calls == []  # ні входу, ні скасування, ні зміни захисту
    async with harness.world.sessions() as session:
        position = await session.get(Position, position_id)
    assert position is not None
    assert (position.status, position.sl_price, position.tp_price) == ("OPEN", D("59400"), D("61200"))
    bot = await _bot(harness)
    assert (bot.status, bot.model_version, bot.pending_model_version) == ("RUNNING", old, new)

    await _close_position(harness, position_id)
    with capture_logs() as logs:
        await _candle_at(harness, loop, T + HOUR)
    [rejected] = _events(logs, "model_swap_rejected")
    assert rejected["reason"] == "model_market_differs"
    bot = await _bot(harness)
    # Позицію закрито без fills, тож коридор ставить свою паузу (`MODEL_UNDERPERFORMS`); `MODEL_SWAP` знято.
    assert "MODEL_SWAP" not in bot.pause_reasons
    assert (bot.model_version, bot.pending_model_version) == (old, None)
    assert loop.model_version == old
