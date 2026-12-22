"""Таблиця потужності G1 (рішення 0066): частка TP під заданий Sharpe, поведінка на краях, збіг із README."""

from __future__ import annotations

import math
from pathlib import Path

import pytest

from app.ml import gate_power
from app.ml.gate_power import JOURNAL_TRIALS, LOSS_R, REPEATS, WIN_R, pass_share, table_row, win_probability

_README = Path(gate_power.__file__).with_name("README.md")


@pytest.mark.parametrize(("sharpe", "trades"), [(0.0, 80), (1.5, 40), (3.0, 80), (4.0, 320)])
def test_win_probability_gives_the_requested_sharpe(sharpe: float, trades: int) -> None:
    share = win_probability(sharpe, trades)
    win, loss = float(WIN_R), float(LOSS_R)
    mean = share * win + (1 - share) * loss
    deviation = (win - loss) * math.sqrt(share * (1 - share))
    assert mean / deviation * math.sqrt(trades) == pytest.approx(sharpe, abs=1e-9)


def test_no_edge_almost_never_passes_and_a_large_one_almost_always() -> None:
    assert pass_share(0.0, 80, 2, repeats=300) == 0
    assert pass_share(4.0, 80, 3, repeats=100) > 0.95


def test_more_trials_never_make_it_easier() -> None:
    shares = [pass_share(2.5, 80, 2, n_trials=n_trials, repeats=300) for n_trials in (1, 38, 400)]
    assert shares[0] > shares[1] > shares[2]


@pytest.mark.parametrize(("sharpe", "years"), [(2.0, 2), (3.0, 3)])
def test_readme_table_is_what_the_module_prints(sharpe: float, years: int) -> None:
    assert table_row(sharpe, years, n_trials=JOURNAL_TRIALS, repeats=REPEATS) in _README.read_text(encoding="utf-8")


def test_bad_arguments_are_refused() -> None:
    with pytest.raises(ValueError, match="Sharpe"):
        win_probability(-1.0, 80)
    with pytest.raises(ValueError, match="≥ 1"):
        pass_share(1.0, 80, 0)
