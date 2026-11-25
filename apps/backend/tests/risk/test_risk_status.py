"""Статус Risk Engine акаунта і серія збитків — чисті функції, спільні для бектесту й монітора (ТЗ §8.5, T4.2).

ТЗ §8.5: «Статуси Risk Engine (окремо для кожного акаунта): `NORMAL`, `RESTRICTED` (спрацював денний ліміт збитків:
боти акаунта `PAUSED` з `DAILY_LOSS`, о 00:00 UTC — автоматично `NORMAL`) і `HALTED` (просадка) … вихід лише вручну».
"""

from __future__ import annotations

import inspect
from decimal import Context, Decimal, localcontext

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.risk import limits as limits_module
from app.risk.limits import (
    AccountRiskStatus,
    LossStreak,
    check_cooldown,
    check_daily_loss,
    check_drawdown,
    loss_streak,
    next_risk_status,
    risk_status_at_new_day,
)
from tests.risk.conftest import limits

_D = Decimal
NORMAL = AccountRiskStatus.NORMAL
RESTRICTED = AccountRiskStatus.RESTRICTED
HALTED = AccountRiskStatus.HALTED
HOUR = 3_600_000


def _status(current: AccountRiskStatus, equity: str, *, peak: str = "1000", day: str = "1000") -> AccountRiskStatus:
    return next_risk_status(
        current=current, equity=_D(equity), peak_equity=_D(peak), day_start_equity=_D(day), limits=limits()
    )


# --- next_risk_status: межі (дефолти ТЗ §8.2: день 2%, просадка 10%) ---


def test_values_are_the_db_statuses() -> None:
    from app.risk.models import RISK_STATUSES

    assert tuple(status.value for status in AccountRiskStatus) == RISK_STATUSES


@pytest.mark.parametrize(
    ("equity", "expected"),
    [("980.01", NORMAL), ("980", RESTRICTED), ("979.99", RESTRICTED)],
    ids=["above", "at", "below"],
)
def test_daily_loss_boundary(equity: str, expected: AccountRiskStatus) -> None:
    # Пік вищий за день, щоб просадка не втручалась: 980 від 1000 — 2%, від піку 1050 — 6,7%.
    assert _status(NORMAL, equity, peak="1050") is expected


@pytest.mark.parametrize(
    ("equity", "expected"),
    [("900.01", RESTRICTED), ("900", HALTED), ("899.99", HALTED)],
    ids=["above", "at", "below"],
)
def test_drawdown_boundary(equity: str, expected: AccountRiskStatus) -> None:
    # Початок дня 1000: 900.01 — уже денний збиток (≥ 2%) → RESTRICTED; рівно 10% просадки і нижче → HALTED.
    assert _status(NORMAL, equity) is expected


def test_drawdown_without_daily_loss_is_halted() -> None:
    # Просадка від старого піку, а за день — прибуток: усе одно HALTED.
    assert _status(NORMAL, "890", peak="1000", day="880") is HALTED


def test_drawdown_wins_over_daily_loss() -> None:
    assert _status(NORMAL, "800") is HALTED
    assert _status(RESTRICTED, "800") is HALTED


def test_equity_above_peak_is_a_new_top_not_a_drawdown() -> None:
    assert _status(NORMAL, "1200", peak="1000", day="1000") is NORMAL


def test_halted_is_sticky_within_and_across_days() -> None:
    assert _status(HALTED, "2000", peak="1000", day="1000") is HALTED
    assert risk_status_at_new_day(HALTED) is HALTED


def test_restricted_holds_until_midnight_even_if_equity_recovers() -> None:
    assert _status(RESTRICTED, "1100") is RESTRICTED


def test_restricted_becomes_normal_at_new_day() -> None:
    assert risk_status_at_new_day(RESTRICTED) is NORMAL
    assert risk_status_at_new_day(NORMAL) is NORMAL


def test_new_day_then_still_breached_is_restricted_again() -> None:
    # Нова доба, але знімок уже нижче нового початку дня на 2%: знову RESTRICTED.
    assert _status(risk_status_at_new_day(RESTRICTED), "980", peak="1050") is RESTRICTED


def test_status_comes_from_the_same_checks_as_entry() -> None:
    # Немає власної арифметики: статус визначають check_drawdown / check_daily_loss (ТЗ §8.3, parity з бектестом).
    source = inspect.getsource(limits_module.next_risk_status)
    assert "check_drawdown(" in source
    assert "check_daily_loss(" in source


@pytest.mark.parametrize(
    "bad",
    [
        {"current": "NORMAL"},
        {"equity": 1000.0},
        {"equity": _D(-1)},
        {"peak_equity": _D(0)},
        {"day_start_equity": _D(0)},
    ],
    ids=["status-str", "float", "negative", "peak-zero", "day-zero"],
)
def test_corrupt_input_is_value_error(bad: dict[str, object]) -> None:
    kwargs: dict[str, object] = {
        "current": NORMAL,
        "equity": _D(1000),
        "peak_equity": _D(1000),
        "day_start_equity": _D(1000),
        "limits": limits(),
        **bad,
    }
    with pytest.raises(ValueError, match="має бути"):
        next_risk_status(**kwargs)  # type: ignore[arg-type]


def test_new_day_rejects_unknown_status() -> None:
    with pytest.raises(ValueError, match="має бути"):
        risk_status_at_new_day("RESTRICTED")  # type: ignore[arg-type]


def test_hostile_decimal_context_does_not_change_the_status() -> None:
    with localcontext(Context(prec=3)):
        assert _status(NORMAL, "900.01") is RESTRICTED
        assert _status(NORMAL, "980.01", peak="1050") is NORMAL


@settings(max_examples=300, deadline=None)
@given(
    equity=st.decimals(min_value=0, max_value=10_000, places=2),
    peak=st.decimals(min_value=_D("0.01"), max_value=10_000, places=2),
    day=st.decimals(min_value=_D("0.01"), max_value=10_000, places=2),
    current=st.sampled_from(list(AccountRiskStatus)),
)
def test_status_matches_the_entry_checks(
    equity: Decimal, peak: Decimal, day: Decimal, current: AccountRiskStatus
) -> None:
    cfg = limits()
    status = next_risk_status(current=current, equity=equity, peak_equity=peak, day_start_equity=day, limits=cfg)
    drawdown = not check_drawdown(equity=equity, peak_equity=peak, limit_pct=cfg.max_drawdown_pct).ok
    daily = not check_daily_loss(equity=equity, day_start_equity=day, limit_pct=cfg.daily_loss_limit_pct).ok
    if current is HALTED or drawdown:
        assert status is HALTED
    elif current is RESTRICTED or daily:
        assert status is RESTRICTED
    else:
        assert status is NORMAL
    # Статус ніколи не слабшає в межах доби.
    order = {NORMAL: 0, RESTRICTED: 1, HALTED: 2}
    assert order[status] >= order[current]


# --- loss_streak: серія збитків і бари від бару останнього збитку (як у RiskGate і бектесті) ---


def _streak(
    rows: list[tuple[str, int]], at: int, bar_ms: int = HOUR, external: frozenset[int] = frozenset()
) -> LossStreak:
    """`external` — індекси рядків, закритих як `CLOSED_EXTERNALLY`."""
    return loss_streak(
        [(_D(pnl), closed, index in external) for index, (pnl, closed) in enumerate(rows)],
        bar_ms=bar_ms,
        at_bar_open_ms=at,
    )


def test_no_closed_positions_is_no_streak() -> None:
    assert _streak([], 10 * HOUR) == LossStreak(consecutive_losses=0, bars_since_last_loss=0)


def test_streak_counts_losses_and_resets_on_profit_zero_is_neutral() -> None:
    rows = [("-1", HOUR), ("5", 2 * HOUR), ("-1", 3 * HOUR), ("0", 4 * HOUR), ("-2", 5 * HOUR)]
    result = _streak(rows, 9 * HOUR)
    assert result.consecutive_losses == 2
    # Останній збиток закрито на барі 5h: від нього до бару 9h — 4 бари.
    assert result.bars_since_last_loss == 4


def test_bars_count_from_the_bar_of_the_loss_close_not_the_millisecond() -> None:
    # Збиток закрито посеред бару 5h: бар збитку — 5h, на барі 6h минув 1 бар (як у бектесті: exit_index).
    assert _streak([("-1", 5 * HOUR + 1_234)], 6 * HOUR).bars_since_last_loss == 1
    assert _streak([("-1", 5 * HOUR + 1_234)], 5 * HOUR).bars_since_last_loss == 0


def test_bars_before_the_loss_bar_are_zero_fail_closed() -> None:
    assert _streak([("-1", 5 * HOUR)], 3 * HOUR).bars_since_last_loss == 0


def test_streak_with_cooldown_boundary() -> None:
    cfg = limits()  # 4 збитки, 8 барів
    rows = [("-1", h * HOUR) for h in range(1, 5)]
    for bars, blocked in ((7, True), (8, False)):
        result = _streak(rows, (4 + bars) * HOUR)
        decision = check_cooldown(
            consecutive_losses=result.consecutive_losses,
            bars_since_last_loss=result.bars_since_last_loss,
            max_consecutive_losses=cfg.max_consecutive_losses,
            cooldown_bars=cfg.cooldown_bars,
        )
        assert decision.ok is not blocked


@pytest.mark.parametrize(
    "pnl",
    ["5", "0", "-1"],
    ids=["profit", "zero", "loss"],
)
def test_closed_externally_is_always_a_loss(pnl: str) -> None:
    """Рішення власника 2026-11-25 (T4.5): `CLOSED_EXTERNALLY` — збиток за будь-якого PnL (PnL лише з наявних fills:
    додатний funding без fill виходу не скидає серію)."""
    rows = [("-1", HOUR), (pnl, 3 * HOUR + 1_000)]
    result = _streak(rows, 5 * HOUR, external=frozenset({1}))
    assert result == LossStreak(consecutive_losses=2, bars_since_last_loss=2)


def test_profit_after_closed_externally_still_resets_the_streak() -> None:
    rows = [("-1", HOUR), ("3", 2 * HOUR), ("2", 3 * HOUR)]
    assert _streak(rows, 4 * HOUR, external=frozenset({1})).consecutive_losses == 0


@pytest.mark.parametrize(
    ("rows", "bar_ms", "at"),
    [
        ([(1.0, HOUR, False)], HOUR, HOUR),
        ([(_D(-1), -1, False)], HOUR, HOUR),
        ([(_D(-1), True, False)], HOUR, HOUR),
        ([(_D(-1), HOUR, 1)], HOUR, HOUR),
        ([(_D(-1), 2 * HOUR, False), (_D(-1), HOUR, False)], HOUR, 3 * HOUR),
        ([], 0, HOUR),
        ([], HOUR, -1),
    ],
    ids=["float-pnl", "negative-time", "bool-time", "int-external", "unordered", "bar-zero", "at-negative"],
)
def test_loss_streak_rejects_corrupt_rows(rows: list[tuple[object, object]], bar_ms: int, at: int) -> None:
    with pytest.raises(ValueError, match="має бути"):
        loss_streak(rows, bar_ms=bar_ms, at_bar_open_ms=at)  # type: ignore[arg-type]


def test_only_the_limit_monitor_writes_the_account_risk_status() -> None:
    """Б1 §4: власник `system_state.risk_status` — монітор лімітів (`app/risk/monitor.py`, T4.2); gate лише читає.

    Шукає всі записи в таблицю `system_state`: ORM/Core (`update(SystemState)`, `insert(SystemState)`) і сирий SQL
    (`UPDATE system_state`, `INSERT INTO system_state`). Пишуть монітор і крок 1 Emergency Stop
    (`protection/emergency.py`, T4.3: лише `emergency_run_id`, `risk_status` не змінює —
    `tests/protection/test_emergency_db.py`) і звірка акаунта — спільний крок 9 стартової й періодичної
    (`reconcile/common.py`, T4.4/T4.5: лише `last_reconcile_at_ms` —
    `test_successful_reconcile_confirms_and_resumes_the_bots` у `tests/reconcile/test_startup.py`). Новий писач
    додається сюди окремим рядком і доводить тестом, що він не змінює `risk_status`.
    """
    import re
    from pathlib import Path

    pattern = re.compile(
        r"(?:update|insert)\(\s*SystemState\b|\bUPDATE\s+system_state\b|\bINSERT\s+INTO\s+system_state\b",
        re.IGNORECASE,
    )
    root = Path(limits_module.__file__).resolve().parents[1]
    writers = sorted(
        str(path.relative_to(root)) for path in root.rglob("*.py") if pattern.search(path.read_text(encoding="utf-8"))
    )
    assert writers == ["protection/emergency.py", "reconcile/common.py", "risk/monitor.py"]
    # Звірка пише лише `last_reconcile_at_ms` (T4.4/T4.5): кожен її `update(SystemState)` — з одним полем.
    reconcile = (root / "reconcile" / "common.py").read_text(encoding="utf-8")
    updates = re.findall(r"update\(SystemState\)[\s\S]*?\.values\(([\s\S]*?)\)\s*\.returning", reconcile)
    assert updates
    assert [re.findall(r"(\w+)\s*=(?!=)", values) for values in updates] == [["last_reconcile_at_ms"]] * len(updates)
    for sample in (
        "update(SystemState).values(risk_status='NORMAL')",
        "pg_insert(SystemState).values(account_id=a)",
        "UPDATE system_state SET risk_status = 'X'",
        "INSERT INTO system_state (account_id) VALUES (1)",
    ):
        assert pattern.search(sample), sample
    assert not pattern.search("select(SystemState.risk_status)")
    # Запис через атрибут ORM (`state.risk_status = …` і flush). Бектест тримає власний статус рахунку в пам'яті
    # (`self.risk_status`, не рядок БД) — єдиний дозволений збіг.
    attribute = re.compile(r"\.risk_status\s*=(?!=)")
    assigners = sorted(
        str(path.relative_to(root)) for path in root.rglob("*.py") if attribute.search(path.read_text(encoding="utf-8"))
    )
    assert assigners == ["ml/backtest.py"]
    assert attribute.search("state.risk_status = 'NORMAL'")
