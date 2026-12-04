"""Чисті функції коридору результатів (ТЗ §5.7, T5.8 1/3, рішення 0049).

R угоди в live — той самий знаменник, що в бектесті (`loss_per_unit × qty`); серія збитків — та сама функція, що в
лімітах (`next_consecutive_losses`), `CLOSED_EXTERNALLY` — збиток (0040). Поріг — 5-й перцентиль сумарного R для N
угод, після кінця коридору — останній; серія — строго більше 1.5× максимуму бектесту. Запис у БД, пауза й повтор —
`tests/trading/test_corridor_db.py`.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from app.ml.backtest import EntrySignal
from app.trading.corridor import (
    CORRIDOR_STOP_MODES,
    Corridor,
    SeriesState,
    check_corridor,
    counted_r,
    next_series,
    parse_corridor,
    trade_r,
)

D = Decimal


def _corridor(p5: list[str], streak: int = 3) -> Corridor:
    return parse_corridor({"n_trades": list(range(1, len(p5) + 1)), "p5_cum_r": p5, "max_loss_streak": streak})


def _series(*rs: str, externally: tuple[int, ...] = ()) -> SeriesState:
    state = SeriesState()
    for index, r in enumerate(rs):
        state = next_series(state, D(r), closed_externally=index in externally)
    return state


# --- коридор з метаданих ---


def test_corridor_is_read_from_the_metadata_payload() -> None:
    corridor = parse_corridor({"n_trades": [1, 2, 3], "p5_cum_r": ["-1", "-1.5", "-2.25"], "max_loss_streak": 4})
    assert corridor == Corridor(p5_cum_r=(D("-1"), D("-1.5"), D("-2.25")), max_loss_streak=4)


@pytest.mark.parametrize(
    "payload",
    [
        None,
        {},
        {"n_trades": [], "p5_cum_r": [], "max_loss_streak": 1},
        {"n_trades": [1, 2], "p5_cum_r": ["-1"], "max_loss_streak": 1},
        {"n_trades": [1, 3], "p5_cum_r": ["-1", "-2"], "max_loss_streak": 1},
        {"n_trades": [1], "p5_cum_r": [-1.0], "max_loss_streak": 1},
        {"n_trades": [1], "p5_cum_r": ["NaN"], "max_loss_streak": 1},
        {"n_trades": [1], "p5_cum_r": ["x"], "max_loss_streak": 1},
        {"n_trades": [1], "p5_cum_r": ["-1"], "max_loss_streak": -1},
        {"n_trades": [1], "p5_cum_r": ["-1"], "max_loss_streak": True},
        {"n_trades": [1], "p5_cum_r": ["-1"]},
    ],
    ids=[
        "none",
        "empty",
        "no-trades",
        "length",
        "gap",
        "float",
        "nan",
        "text",
        "streak-negative",
        "streak-bool",
        "streak-missing",
    ],
)
def test_malformed_corridor_is_refused(payload: Any) -> None:
    with pytest.raises(ValueError, match="live_corridor"):
        parse_corridor(payload)


# --- R угоди ---


def test_trade_r_uses_the_backtest_denominator() -> None:
    # Бюджет стопа 100 USDT на одиницю × 0.1 = 10 USDT; збиток 12 — це −1.2 R (геп/slippage за стоп).
    assert trade_r(net_pnl=D("-12"), loss_per_unit=D("100"), entry_qty=D("0.1")) == D("-1.2")
    assert trade_r(net_pnl=D("25"), loss_per_unit=D("100"), entry_qty=D("0.1")) == D("2.5")


@pytest.mark.parametrize(
    "bad",
    [
        {"loss_per_unit": D("0")},
        {"loss_per_unit": D("-1")},
        {"entry_qty": D("0")},
        {"net_pnl": D("NaN")},
        {"net_pnl": 1.5},
        {"entry_qty": 1},
    ],
    ids=["loss-zero", "loss-negative", "qty-zero", "nan", "float", "int"],
)
def test_trade_r_refuses_invalid_numbers(bad: dict[str, object]) -> None:
    values: dict[str, object] = {"net_pnl": D("-1"), "loss_per_unit": D("100"), "entry_qty": D("0.1")}
    values.update(bad)
    with pytest.raises(ValueError, match=r"net_pnl|loss_per_unit|entry_qty"):
        trade_r(**values)  # type: ignore[arg-type]


# --- серія ---


def test_series_accumulates_r_and_counts_losses_like_the_limits() -> None:
    state = _series("-1", "-1", "0", "-0.5")
    # Нуль не збиток і не перемога: серію не скидає (`next_consecutive_losses`).
    assert state == SeriesState(n_trades=4, cum_r=D("-2.5"), loss_streak=3)
    assert _series("-1", "-1", "0.2").loss_streak == 0


def test_closed_externally_is_a_loss_whatever_the_pnl() -> None:
    # Рішення 0040: додатний funding не скидає серію після закриття, fill якого загубився. У сумарний R — щонайменше
    # повний збиток стопа (рішення 0049 п. 2): PnL без fill виходу — лише комісії й funding.
    state = _series("-1", "0.05", externally=(1,))
    assert state.loss_streak == 2
    assert state.cum_r == D("-2")
    # Збиток, більший за стоп (геп), лишається як є.
    assert _series("-1.4", externally=(0,)).cum_r == D("-1.4")
    assert counted_r(D("0.05"), closed_externally=True) == D("-1")
    assert counted_r(D("0.05"), closed_externally=False) == D("0.05")


def test_live_r_matches_the_backtest_r_of_the_same_trade() -> None:
    # Паритет бектест ↔ live (`.claude/rules/testing.md`): та сама угода — той самий R.
    from tests.ml.test_backtest import _LONG, _bar, _flat, _run

    series = _flat(2604)
    series[1300] = _bar(1300, "100", "105", "99.5", "104")  # ціль
    series[2601] = _bar(2601, "100", "100.5", "97", "97.5")  # стоп
    report = _run(series, (EntrySignal(entry_index=1300, side=_LONG), EntrySignal(entry_index=2601, side=_LONG)))
    assert len(report.trades) == 2
    for trade in report.trades:
        live = trade_r(net_pnl=trade.net_usd, loss_per_unit=trade.loss_per_unit, entry_qty=trade.qty)
        assert live == trade.r_multiple


def test_series_refuses_a_non_decimal_r() -> None:
    with pytest.raises(ValueError, match="r_multiple"):
        next_series(SeriesState(), -1.0, closed_externally=False)  # type: ignore[arg-type]


# --- перевірка коридору ---


def test_sum_strictly_below_the_corridor_breaches() -> None:
    corridor = _corridor(["-1", "-1.5", "-2"])
    below = check_corridor(corridor, _series("-1", "-1.1"))
    assert below.below_corridor is True
    assert below.threshold_cum_r == D("-1.5")
    assert below.breach is True
    on_the_line = check_corridor(corridor, _series("-1", "-0.5"))
    assert on_the_line.below_corridor is False
    assert on_the_line.breach is False


@pytest.mark.parametrize(
    ("max_streak", "losses", "exceeded"),
    [
        (2, 3, False),  # 3 = 1.5 × 2 — не більше
        (2, 4, True),
        (3, 4, False),  # 4 < 4.5
        (3, 5, True),
        (0, 1, True),  # у бектесті збитків поспіль не було: будь-яка серія більша
    ],
)
def test_loss_streak_must_exceed_one_and_a_half_times_the_backtest(
    max_streak: int, losses: int, exceeded: bool
) -> None:
    # Коридор широкий (−100 R): спрацьовує лише серія.
    corridor = _corridor(["-100"] * 10, streak=max_streak)
    verdict = check_corridor(corridor, _series(*(["-0.01"] * losses)))
    assert verdict.below_corridor is False
    assert verdict.streak_exceeded is exceeded
    assert verdict.breach is exceeded


def test_after_the_corridor_ends_the_last_threshold_applies_and_warns_once() -> None:
    corridor = _corridor(["-1", "-2"], streak=10)
    inside = check_corridor(corridor, _series("0.5", "0.5"))
    assert (inside.exhausted, inside.first_beyond) == (False, False)
    first = check_corridor(corridor, _series("0.5", "0.5", "-3.1"))
    assert first.threshold_cum_r == D("-2")
    assert (first.exhausted, first.first_beyond, first.below_corridor) == (True, True, True)
    later = check_corridor(corridor, _series("0.5", "0.5", "0.1", "0.1"))
    assert (later.exhausted, later.first_beyond, later.breach) == (True, False, False)


def test_empty_series_has_nothing_to_check() -> None:
    with pytest.raises(ValueError, match="n_trades"):
        check_corridor(_corridor(["-1"]), SeriesState())


def test_corridor_stops_only_demo_and_live() -> None:
    # ТЗ §5.7: ціни Testnet нереалістичні — там коридор лише пишеться в лог.
    assert frozenset({"demo", "live"}) == CORRIDOR_STOP_MODES
