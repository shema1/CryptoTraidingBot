"""Оцінка закритих угод бота за коридором (ТЗ §5.7, T5.8 1/3, рішення 0049) на справжній тестовій БД.

Угода — позиція бота з сигналом: R = `realized_pnl` / (`loss_per_unit` з рядка `RISK`/`APPROVE` × `filled_qty`
вхідного ордера). Серія — на `(bot_id, model_version)` сигналу. Порушення в Demo/Live — `MODEL_UNDERPERFORMS`
однією транзакцією з рядком оцінки; Testnet — лише warning. Одна оцінка на позицію тримає БД (`bot_trade_results`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import delete, insert, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.ml.models import ModelArtifact
from app.trading.corridor import (
    MODEL_UNDERPERFORMS,
    NO_CORRIDOR,
    BotTradeResult,
    evaluate_closed_trades,
    has_unevaluated_trades,
)
from app.trading.models import Bot, BotTradeResultRow, DecisionLog, Position
from tests.db.factories import (
    HOUR_MS,
    SYMBOL,
    T0,
    make_account,
    make_bot,
    make_mechanical_model,
    make_model,
    make_order,
    make_signal,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
NOW = T0 + 1_000 * HOUR_MS
LOSS_PER_UNIT = D("100")
QTY = D("0.1")  # бюджет стопа угоди — 10 USDT = 1 R
CORRIDOR = {"n_trades": [1, 2, 3, 4], "p5_cum_r": ["-1.5", "-2.5", "-3", "-3.5"], "max_loss_streak": 2}


@dataclass
class World:
    conn: AsyncConnection
    sessions: async_sessionmaker[AsyncSession]
    account: uuid.UUID
    bot: uuid.UUID
    model: str
    mode: str
    trades: int = 0


async def _world(conn: AsyncConnection, mode: str = "demo", corridor: Any = CORRIDOR) -> World:
    account = await make_account(conn, mode)
    model = await make_model(conn, status="CANDIDATE", live_corridor=corridor)
    bot = await make_bot(conn, account, mode, model_version=model)
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    return World(conn, sessions, account, bot, model, mode)


async def _trade(
    world: World,
    r: str | None,
    *,
    status: str = "CLOSED",
    model: str | None = None,
    loss_per_unit: Decimal | None = LOSS_PER_UNIT,
    filled_qty: Decimal = QTY,
) -> uuid.UUID:
    """Закрита угода бота з результатом `r` R (`None` — без PnL). Вхід за порядком виклику."""
    world.trades += 1
    entry_ms = T0 + world.trades * 10 * HOUR_MS
    version = model or world.model
    signal = await make_signal(world.conn, world.bot, version, entry_ms)
    order = await make_order(
        world.conn,
        world.account,
        world.mode,
        world.bot,
        signal_id=signal,
        state="FILLED",
        qty=QTY,
        filled_qty=filled_qty,
    )
    details: dict[str, Any] = {"qty": str(QTY), "risk_usd": "10"}
    if loss_per_unit is not None:
        details["loss_per_unit"] = str(loss_per_unit)
    await world.conn.execute(
        insert(DecisionLog).values(
            bot_id=world.bot,
            signal_id=signal,
            order_id=order,
            stage="RISK",
            decision="APPROVE",
            details=details,
            ts_ms=entry_ms,
        )
    )
    pnl = None if r is None else D(r) * LOSS_PER_UNIT * QTY
    position: uuid.UUID = (
        await world.conn.execute(
            insert(Position)
            .values(
                bot_id=world.bot,
                account_id=world.account,
                mode=world.mode,
                symbol=SYMBOL,
                side="LONG",
                status=status,
                qty=D(0) if status != "OPEN" else QTY,
                protection_status="PROTECTED",
                signal_id=signal,
                model_version=version,
                realized_pnl=pnl,
                opened_at_ms=entry_ms,
                closed_at_ms=None if status == "OPEN" else entry_ms + 3 * HOUR_MS,
            )
            .returning(Position.id)
        )
    ).scalar_one()
    return position


async def _evaluate(world: World) -> list[BotTradeResult]:
    return await evaluate_closed_trades(
        world.sessions,
        bot_id=world.bot,
        account_id=world.account,
        symbol=SYMBOL,
        mode=world.mode,
        now_ms_value=NOW,
    )


async def _bot(world: World) -> tuple[str, list[str]]:
    row = (await world.conn.execute(select(Bot.status, Bot.pause_reasons).where(Bot.id == world.bot))).one()
    return row.status, list(row.pause_reasons)


async def _rows(world: World) -> list[Any]:
    return list(
        (
            await world.conn.execute(
                select(BotTradeResultRow).where(BotTradeResultRow.bot_id == world.bot).order_by(BotTradeResultRow.id)
            )
        ).scalars()
    )


# --- серія нижче коридору ---


async def test_series_below_the_corridor_pauses_a_demo_bot_with_model_underperforms(conn: AsyncConnection) -> None:
    world = await _world(conn)
    await _trade(world, "-1")
    await _trade(world, "0.4")
    first = await _evaluate(world)
    assert [(item.n_trades, item.cum_r, item.breach) for item in first] == [(1, D("-1"), False), (2, D("-0.6"), False)]
    assert await _bot(world) == ("RUNNING", [])

    await _trade(world, "-2.5")  # −3.1 < −3 на третій угоді
    with capture_logs() as logs:
        third = await _evaluate(world)
    assert [(item.n_trades, item.cum_r, item.threshold_cum_r, item.below_corridor, item.paused) for item in third] == [
        (3, D("-3.1"), D("-3"), True, True)
    ]
    assert await _bot(world) == ("PAUSED", [MODEL_UNDERPERFORMS])
    critical = [entry for entry in logs if entry["event"] == "model_underperforms"]
    assert len(critical) == 1
    assert critical[0]["log_level"] == "critical"
    assert critical[0]["bot_id"] == str(world.bot)
    assert critical[0]["model_version"] == world.model
    assert critical[0]["cum_r"] == "-3.1"
    assert critical[0]["p5_cum_r"] == "-3"


async def test_loss_streak_above_one_and_a_half_times_the_backtest_pauses(conn: AsyncConnection) -> None:
    wide = {"n_trades": list(range(1, 11)), "p5_cum_r": ["-100"] * 10, "max_loss_streak": 2}
    world = await _world(conn, corridor=wide)
    for _ in range(3):
        await _trade(world, "-0.1")
    await _evaluate(world)
    assert await _bot(world) == ("RUNNING", [])  # 3 = 1.5 × 2 — ще не більше
    await _trade(world, "-0.1")
    results = await _evaluate(world)
    assert [(item.loss_streak, item.streak_exceeded, item.below_corridor) for item in results] == [(4, True, False)]
    assert await _bot(world) == ("PAUSED", [MODEL_UNDERPERFORMS])


async def test_closed_externally_counts_as_a_loss_in_the_streak(conn: AsyncConnection) -> None:
    wide = {"n_trades": [1, 2, 3], "p5_cum_r": ["-100"] * 3, "max_loss_streak": 1}
    world = await _world(conn, corridor=wide)
    await _trade(world, "-0.1")
    await _trade(world, "0.01", status="CLOSED_EXTERNALLY")  # додатний funding, fill виходу загубився (0040)
    results = await _evaluate(world)
    assert [item.loss_streak for item in results] == [1, 2]
    # У сумарний R — щонайменше повний збиток стопа (рішення 0049 п. 2); R з PnL лишається в `details`.
    assert [item.cum_r for item in results] == [D("-0.1"), D("-1.1")]
    stored = (
        await conn.execute(
            select(BotTradeResultRow.r_multiple, BotTradeResultRow.details)
            .where(BotTradeResultRow.bot_id == world.bot)
            .order_by(BotTradeResultRow.id)
        )
    ).all()
    assert [row.r_multiple for row in stored] == [D("-0.1"), D("-1")]
    assert D(stored[1].details["r_from_pnl"]) == D("0.01")
    assert await _bot(world) == ("PAUSED", [MODEL_UNDERPERFORMS])


async def test_live_bot_is_paused_too(conn: AsyncConnection) -> None:
    world = await _world(conn, "live")
    await _trade(world, "-2")
    (result,) = await _evaluate(world)
    assert result.paused is True
    assert await _bot(world) == ("PAUSED", [MODEL_UNDERPERFORMS])


async def test_testnet_only_logs_the_breach(conn: AsyncConnection) -> None:
    world = await _world(conn, "testnet")
    await _trade(world, "-2")
    with capture_logs() as logs:
        (result,) = await _evaluate(world)
    assert (result.breach, result.paused) == (True, False)
    assert await _bot(world) == ("RUNNING", [])
    events = [(entry["event"], entry["log_level"]) for entry in logs if "corridor" in entry["event"]]
    assert ("live_corridor_breach_testnet", "warning") in events
    assert not [entry for entry in logs if entry["event"] == "model_underperforms"]


async def test_reason_is_added_to_a_bot_already_paused_for_another_reason(conn: AsyncConnection) -> None:
    world = await _world(conn)
    await conn.execute(update(Bot).where(Bot.id == world.bot).values(status="PAUSED", pause_reasons=["COOLDOWN"]))
    await _trade(world, "-2")
    await _evaluate(world)
    assert await _bot(world) == ("PAUSED", ["COOLDOWN", MODEL_UNDERPERFORMS])


# --- серія на модель, порядок, кінець коридору ---


async def test_series_is_per_model_of_the_entry_signal(conn: AsyncConnection) -> None:
    world = await _world(conn)
    other = await make_model(conn, status="CANDIDATE", live_corridor=CORRIDOR)
    await _trade(world, "-1")
    await _trade(world, "-1", model=other)
    await _trade(world, "0.5")
    results = await _evaluate(world)
    assert [(item.model_version, item.n_trades, item.cum_r) for item in results] == [
        (world.model, 1, D("-1")),
        (other, 1, D("-1")),
        (world.model, 2, D("-0.5")),
    ]


async def test_after_the_corridor_ends_the_last_threshold_applies_with_one_warning(conn: AsyncConnection) -> None:
    world = await _world(conn)
    for _ in range(4):
        await _trade(world, "0.5")
    await _evaluate(world)
    await _trade(world, "0.1")
    await _trade(world, "0.1")
    with capture_logs() as logs:
        results = await _evaluate(world)
    assert [(item.n_trades, item.threshold_cum_r) for item in results] == [(5, D("-3.5")), (6, D("-3.5"))]
    assert [entry["event"] for entry in logs].count("live_corridor_exhausted") == 1


# --- ідемпотентність і fail-closed ---


async def test_repeated_evaluation_writes_nothing_twice(conn: AsyncConnection) -> None:
    world = await _world(conn)
    await _trade(world, "-1")
    assert len(await _evaluate(world)) == 1
    assert await _evaluate(world) == []
    assert len(await _rows(world)) == 1


async def test_open_positions_and_manual_test_positions_are_not_trades_of_the_corridor(
    conn: AsyncConnection,
) -> None:
    world = await _world(conn)
    await _trade(world, None, status="OPEN")
    await conn.execute(
        insert(Position).values(
            bot_id=world.bot,
            account_id=world.account,
            mode=world.mode,
            symbol="ETH/USDT:USDT",
            side="LONG",
            status="CLOSED",
            qty=D(0),
            protection_status="PROTECTED",
            realized_pnl=D("-50"),
            opened_at_ms=T0,
            closed_at_ms=T0 + HOUR_MS,
        )
    )
    assert await _evaluate(world) == []
    async with world.sessions() as session:
        assert await has_unevaluated_trades(session, world.bot) is False


async def test_unevaluated_closed_trade_is_pending_until_evaluated(conn: AsyncConnection) -> None:
    world = await _world(conn)
    await _trade(world, "0.3")
    async with world.sessions() as session:
        assert await has_unevaluated_trades(session, world.bot) is True
    await _evaluate(world)
    async with world.sessions() as session:
        assert await has_unevaluated_trades(session, world.bot) is False


@pytest.mark.parametrize(
    "broken",
    [{"loss_per_unit": None}, {"filled_qty": D(0)}, {"r": None}],
    ids=["no-loss-per-unit", "nothing-filled", "no-pnl"],
)
async def test_unmeasurable_trade_pauses_without_changing_the_series(
    conn: AsyncConnection, broken: dict[str, Any]
) -> None:
    world = await _world(conn)
    await _trade(world, "-1")
    r = broken.pop("r", "0.5")
    await _trade(world, r, **broken)
    await _trade(world, "-0.2")
    with capture_logs() as logs:
        results = await _evaluate(world)
    assert [(item.outcome, item.n_trades, item.cum_r) for item in results] == [
        ("MEASURED", 1, D("-1")),
        ("UNMEASURABLE", None, None),
        ("MEASURED", 2, D("-1.2")),
    ]
    assert await _bot(world) == ("PAUSED", [MODEL_UNDERPERFORMS])
    assert [entry["log_level"] for entry in logs if entry["event"] == "corridor_trade_unmeasurable"] == ["critical"]


async def test_failed_pause_leaves_no_result_and_the_trade_pending(owner_conn: AsyncConnection) -> None:
    conn = owner_conn  # тригер-збій у транзакції тесту створює лише власник
    # Рядок оцінки й причина паузи — одна транзакція (рішення 0049 п. 6): збій паузи не лишає «оціненої» угоди без
    # паузи, вхід далі заблоковано `CORRIDOR_PENDING`. Збій — справжній, з БД (тригер у транзакції тесту).
    world = await _world(conn)
    await conn.execute(
        text(
            "CREATE FUNCTION pg_temp.ctb_test_fail_bots_update() RETURNS trigger LANGUAGE plpgsql AS"
            " $$ BEGIN RAISE EXCEPTION 'bots update failed (test)'; END $$"
        )
    )
    await conn.execute(
        text(
            "CREATE TRIGGER ctb_test_fail_bots_update BEFORE UPDATE ON bots"
            " FOR EACH ROW EXECUTE FUNCTION pg_temp.ctb_test_fail_bots_update()"
        )
    )
    await _trade(world, "-4")  # нижче коридору: оцінка вимагає паузи
    with pytest.raises(DBAPIError, match="bots update failed"):
        await _evaluate(world)
    assert await _rows(world) == []
    async with world.sessions() as session:
        assert await has_unevaluated_trades(session, world.bot) is True
    assert await _bot(world) == ("RUNNING", [])


async def test_broken_corridor_leaves_the_trade_pending(conn: AsyncConnection) -> None:
    # CHECK тримає лише наявність коридору; зламаний вміст — fail-closed: оцінки немає, вхід заблоковано.
    world = await _world(conn)
    await conn.execute(
        update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(live_corridor={"bad": 1})
    )
    await _trade(world, "-1")
    with pytest.raises(ValueError, match="live_corridor"):
        await _evaluate(world)
    async with world.sessions() as session:
        assert await has_unevaluated_trades(session, world.bot) is True
    assert await _rows(world) == []


async def test_database_keeps_one_result_per_position_and_per_series_step(owner_conn: AsyncConnection) -> None:
    conn = owner_conn  # перевіряється сам тригер append-only: у `ctb_app` прав на зміну немає взагалі
    world = await _world(conn)
    evaluated = await _trade(world, "-1")
    await _evaluate(world)
    pending = await _trade(world, "-1")
    values = {
        "bot_id": world.bot,
        "account_id": world.account,
        "mode": world.mode,
        "model_version": world.model,
        "outcome": "MEASURED",
        "r_multiple": D("-1"),
        "n_trades": 1,
        "cum_r": D("-1"),
        "loss_streak": 1,
        "threshold_cum_r": D("-1.5"),
        "max_loss_streak": 2,
        "below_corridor": False,
        "streak_exceeded": False,
        "paused": False,
        "evaluated_at_ms": NOW,
    }
    # Друга оцінка тієї самої позиції.
    async with conn.begin_nested() as nested:
        with pytest.raises(IntegrityError, match="pk_bot_trade_results"):
            await conn.execute(insert(BotTradeResultRow).values(position_id=evaluated, **values))
        await nested.rollback()
    # Інша позиція на тому самому кроці серії (`n_trades` = 1) — оцінка паралельного екземпляра циклу.
    async with conn.begin_nested() as nested:
        with pytest.raises(IntegrityError, match="uq_bot_trade_results_series_step"):
            await conn.execute(insert(BotTradeResultRow).values(position_id=pending, **values))
        await nested.rollback()
    # Журнал оцінок — append-only.
    async with conn.begin_nested() as nested:
        with pytest.raises(DBAPIError, match="append-only"):
            await conn.execute(
                update(BotTradeResultRow).where(BotTradeResultRow.position_id == evaluated).values(paused=True)
            )
        await nested.rollback()
    async with conn.begin_nested() as nested:
        with pytest.raises(DBAPIError, match="append-only"):
            await conn.execute(delete(BotTradeResultRow).where(BotTradeResultRow.position_id == evaluated))
        await nested.rollback()


# --- механічний артефакт: коридору немає (T5.18, рішення 0065) ---


async def _mechanical_world(conn: AsyncConnection, mode: str) -> World:
    account = await make_account(conn, mode)
    model = await make_mechanical_model(conn)
    bot = await make_bot(conn, account, mode, model_version=model)
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    return World(conn, sessions, account, bot, model, mode)


@pytest.mark.parametrize("mode", ["demo", "testnet"])
async def test_mechanical_trades_are_recorded_without_threshold_or_pause(conn: AsyncConnection, mode: str) -> None:
    world = await _mechanical_world(conn, mode)
    for _ in range(12):  # довга серія збитків: для моделі з коридором це пауза
        await _trade(world, "-1")
    results = await _evaluate(world)
    assert {(item.outcome, item.threshold_cum_r, item.max_loss_streak, item.breach) for item in results} == {
        (NO_CORRIDOR, None, None, False)
    }
    assert [(item.n_trades, item.cum_r, item.loss_streak) for item in results][-1] == (12, D("-12"), 12)
    # Серія триває між викликами, як у моделі з коридором.
    await _trade(world, "0.5")
    (last,) = await _evaluate(world)
    assert (last.n_trades, last.cum_r, last.loss_streak) == (13, D("-11.5"), 0)
    assert len(await _rows(world)) == 13
    assert await _bot(world) == ("RUNNING", [])
    async with world.sessions() as session:
        assert await has_unevaluated_trades(session, world.bot) is False


async def test_unmeasurable_mechanical_trade_still_pauses_a_demo_bot(conn: AsyncConnection) -> None:
    world = await _mechanical_world(conn, "demo")
    await _trade(world, "-1")
    await _trade(world, None)
    results = await _evaluate(world)
    assert [(item.outcome, item.paused) for item in results] == [(NO_CORRIDOR, False), ("UNMEASURABLE", True)]
    assert await _bot(world) == ("PAUSED", [MODEL_UNDERPERFORMS])


async def test_trade_closed_after_the_mechanical_model_retired_is_evaluated(conn: AsyncConnection) -> None:
    world = await _mechanical_world(conn, "demo")
    await _trade(world, "-1")
    await conn.execute(update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(status="RETIRED"))
    (result,) = await _evaluate(world)
    assert result.outcome == NO_CORRIDOR


async def test_model_without_mark_and_corridor_still_blocks_entries(conn: AsyncConnection) -> None:
    world = await _world(conn)
    plain = await make_model(conn, label_type="rule_only", artifact_path=None)
    await _trade(world, "-1", model=plain)
    with pytest.raises(ValueError, match="live_corridor"):
        await _evaluate(world)
    async with world.sessions() as session:
        assert await has_unevaluated_trades(session, world.bot) is True


async def test_live_has_no_exception_for_a_mechanical_model(conn: AsyncConnection) -> None:
    # БД не дає Live-боту такої моделі; якби вона там опинилась, угода лишається неоціненою, входів немає.
    world = await _mechanical_world(conn, "demo")
    await _trade(world, "-1")
    world.mode = "live"
    with pytest.raises(ValueError, match="live_corridor"):
        await _evaluate(world)
    assert await _rows(world) == []


async def test_database_keeps_threshold_rules_of_both_outcomes(conn: AsyncConnection) -> None:
    world = await _mechanical_world(conn, "demo")
    position = await _trade(world, "-1")
    base: dict[str, Any] = {
        "position_id": position,
        "bot_id": world.bot,
        "account_id": world.account,
        "mode": world.mode,
        "model_version": world.model,
        "r_multiple": D("-1"),
        "n_trades": 1,
        "cum_r": D("-1"),
        "loss_streak": 1,
        "below_corridor": False,
        "streak_exceeded": False,
        "paused": False,
        "evaluated_at_ms": NOW,
    }
    for values, constraint in (
        ({"outcome": "NO_CORRIDOR", "threshold_cum_r": D("-1")}, "no_corridor_has_no_threshold|measured_has_series"),
        ({"outcome": "NO_CORRIDOR", "max_loss_streak": 2}, "no_corridor_has_no_threshold"),
        ({"outcome": "NO_CORRIDOR", "paused": True}, "bot_trade_results"),
        ({"outcome": "NO_CORRIDOR", "r_multiple": None}, "no_corridor_has_no_threshold"),
        # Live без коридору не буває: помилка коду не запише угоду Live повз поріг.
        ({"outcome": "NO_CORRIDOR", "mode": "live"}, "no_corridor_has_no_threshold"),
        # Виміряна угода без порогу серії — як і раніше, помилка.
        ({"outcome": "MEASURED", "threshold_cum_r": D("-1.5")}, "measured_has_max_loss_streak"),
    ):
        async with conn.begin_nested() as nested:
            with pytest.raises(IntegrityError, match=constraint):
                await conn.execute(insert(BotTradeResultRow).values({**base, **values}))
            await nested.rollback()
