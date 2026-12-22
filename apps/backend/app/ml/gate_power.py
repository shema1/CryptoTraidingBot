"""Яку перевагу Gate G1 здатен побачити: частка проходжень DSR за справжнього Sharpe і частоти угод (рішення 0066).

`uv run python -m app.ml.gate_power` — без БД, ринкових даних і журналу: угоди синтетичні, рахує той самий
`deflated_sharpe`, що й G1. Таблиця — у README модуля. Це інструмент планування («чи варто запускати прогін»),
а не оцінка спроби: G1 цих чисел не читає.
"""

from __future__ import annotations

import argparse
import math
import sys
from collections.abc import Sequence
from decimal import Decimal

import numpy as np

from app.ml.statistics import DSR_MIN, deflated_sharpe

# Результат угоди в R за бар'єрів ТЗ §5А.5 (TP 2 ATR, SL 1 ATR) після витрат.
WIN_R: Decimal = Decimal("1.9")
LOSS_R: Decimal = Decimal("-1.08")
JOURNAL_TRIALS: int = 38
REPEATS: int = 1000
SEED: int = 295
SHARPES: tuple[float, ...] = (0.0, 1.5, 2.0, 2.5, 3.0, 4.0)
TRADES_PER_YEAR: tuple[int, ...] = (40, 80, 160, 320)
YEARS: tuple[int, ...] = (2, 3)
_YEAR_DAYS = 365


def win_probability(annual_sharpe: float, trades_per_year: int) -> float:
    """Частка TP, за якої Sharpe на угоду дорівнює `annual_sharpe / √(угод на рік)`."""
    if trades_per_year < 1 or not math.isfinite(annual_sharpe) or annual_sharpe < 0:
        raise ValueError("Sharpe має бути ≥ 0, угод на рік — ≥ 1")
    per_trade = annual_sharpe / math.sqrt(trades_per_year)
    # (p − p0) / √(p(1−p)) = s, де p0 — частка TP з нульовим очікуванням.
    zero = float(-LOSS_R / (WIN_R - LOSS_R))
    square = per_trade * per_trade
    linear = 2 * zero + square
    return (linear + math.sqrt(linear * linear - 4 * (1 + square) * zero * zero)) / (2 * (1 + square))


def pass_share(
    annual_sharpe: float,
    trades_per_year: int,
    years: int,
    *,
    n_trials: int = JOURNAL_TRIALS,
    repeats: int = REPEATS,
    seed: int = SEED,
) -> float:
    """Частка повторів, у яких DSR ≥ `DSR_MIN`.

    Розкид Sharpe журналу — на нижній межі `1/(T−1)` (решта спроб без рядів), тобто найнижча планка за такого N:
    більший розкид спроб і решта умов G1 шанс лише зменшують. Угоди — у випадкові доби, незалежні.
    """
    if years < 1 or n_trials < 1 or repeats < 1:
        raise ValueError("роки, спроби й повтори — ціле ≥ 1")
    days = years * _YEAR_DAYS
    n_trades = years * trades_per_year
    probability = win_probability(annual_sharpe, trades_per_year)
    # Seed клітинки не залежить від того, які ще клітинки рахуються.
    rng = np.random.default_rng([seed, round(annual_sharpe * 100), trades_per_year, years, n_trials])
    others: list[tuple[Decimal, ...]] = [()] * (n_trials - 1)
    counts = [n_trades, *([0] * (n_trials - 1))]
    passed = 0
    for _ in range(repeats):
        entry_days = rng.integers(0, days, size=n_trades)
        won = rng.random(n_trades) < probability
        wins = np.bincount(entry_days[won], minlength=days)
        losses = np.bincount(entry_days[~won], minlength=days)
        daily = tuple(
            int(win) * WIN_R + int(loss) * LOSS_R for win, loss in zip(wins.tolist(), losses.tolist(), strict=True)
        )
        dsr = deflated_sharpe(
            daily, trial_returns=[daily, *others], n_trials=n_trials, trade_counts=counts, candidate_index=0
        ).dsr
        passed += dsr is not None and dsr >= DSR_MIN
    return passed / repeats


def table_row(annual_sharpe: float, years: int, *, n_trials: int, repeats: int) -> str:
    """Рядок таблиці README: Sharpe, роки, частки для кожної частоти угод."""
    cells = (
        f"{pass_share(annual_sharpe, trades, years, n_trials=n_trials, repeats=repeats):.0%}"
        for trades in TRADES_PER_YEAR
    )
    return f"| {annual_sharpe:.1f} | {years} | " + " | ".join(cells) + " |"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Частка проходжень DSR ≥ 0.95 за справжнього Sharpe (синтетика).")
    parser.add_argument("--trials", type=int, default=JOURNAL_TRIALS, help="N — спроб у журналі")
    parser.add_argument("--repeats", type=int, default=REPEATS, help="повторів на клітинку")
    args = parser.parse_args(argv)
    head = " | ".join(f"{trades} угод/рік" for trades in TRADES_PER_YEAR)
    sys.stdout.write(f"| Річний Sharpe | Років OOS | {head} |\n")
    sys.stdout.write("| ---: | ---: |" + " ---: |" * len(TRADES_PER_YEAR) + "\n")
    for years in YEARS:
        for sharpe in SHARPES:
            sys.stdout.write(table_row(sharpe, years, n_trials=args.trials, repeats=args.repeats) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
