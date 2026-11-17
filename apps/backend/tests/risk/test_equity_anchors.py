"""Якорі знімка капіталу `next_anchors` (ТЗ §15; T3.4): пік, початок дня, депозити й виведення, нова доба UTC.

ТЗ §15: «Поповнення та виведення з `ledger` коригують `peak_equity` і `day_start_equity`, інакше внесок хибно
зменшить просадку, а виведення хибно її збільшить».
"""

from __future__ import annotations

from decimal import Context, Decimal, localcontext

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.risk.equity import DAY_MS, PreviousSnapshot, next_anchors, utc_day_start_ms
from app.risk.limits import check_daily_loss, check_drawdown
from app.risk.reasons import RiskReason

D = Decimal
DAY0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z
NOON = DAY0 + DAY_MS // 2


def prev(equity: str, peak: str, day: str, ts: int = NOON) -> PreviousSnapshot:
    return PreviousSnapshot(ts_ms=ts, equity=D(equity), peak_equity=D(peak), day_start_equity=D(day))


def drawdown(peak: Decimal, equity: Decimal) -> Decimal:
    # Якорі мають до 50 значущих цифр (округлення вгору в `adjust_equity_anchors`): рахуємо точніше за них.
    with localcontext(Context(prec=80)):
        return (peak - equity) / peak


def test_first_snapshot_anchors_at_its_equity() -> None:
    anchors = next_anchors(previous=None, equity=D("1000"), ts_ms=NOON, cashflows=[])
    assert (anchors.peak_equity, anchors.day_start_equity, anchors.equity) == (D(1000), D(1000), D(1000))


def test_trading_moves_only_the_peak() -> None:
    up = next_anchors(previous=prev("1000", "1000", "1000"), equity=D("1100"), ts_ms=NOON + 60_000, cashflows=[])
    assert (up.peak_equity, up.day_start_equity) == (D(1100), D(1000))
    down = next_anchors(previous=prev("1100", "1100", "1000"), equity=D("990"), ts_ms=NOON + 60_000, cashflows=[])
    assert (down.peak_equity, down.day_start_equity) == (D(1100), D(1000))


def test_deposit_does_not_reduce_the_drawdown() -> None:
    """Готово, коли (T3.4): депозит не зменшує просадку хибно. Капітал 900 при піку 1000 (просадка 10%), депозит
    +100 → equity 1000. Без корекції просадка стала б 0; з корекцією — ті самі 10% і той самий денний результат."""
    before = prev("900", "1000", "950")
    anchors = next_anchors(previous=before, equity=D("1000"), ts_ms=NOON + 60_000, cashflows=[D("100")])
    assert drawdown(anchors.peak_equity, anchors.equity) >= drawdown(before.peak_equity, before.equity)
    assert drawdown(anchors.peak_equity, anchors.equity) - D("0.1") < D("1e-20")
    with localcontext(Context(prec=80)):
        daily_before = (before.equity - before.day_start_equity) / before.day_start_equity
        daily_after = (anchors.equity - anchors.day_start_equity) / anchors.day_start_equity
    assert daily_after <= daily_before
    assert daily_before - daily_after < D("1e-20")
    # Ліміт просадки 10% лишається спрацьованим, а не «вилікуваним» внеском.
    decision = check_drawdown(equity=anchors.equity, peak_equity=anchors.peak_equity, limit_pct=D("0.10"))
    assert (decision.ok, decision.reason) == (False, RiskReason.RISK_MAX_DRAWDOWN)


def test_withdrawal_does_not_increase_the_drawdown() -> None:
    """Виведення 500 з 1000 при піку 1000: без корекції просадка 50% (HALTED), з корекцією — 0, денний ліміт мовчить."""
    anchors = next_anchors(
        previous=prev("1000", "1000", "1000"), equity=D("500"), ts_ms=NOON + 60_000, cashflows=[D("-500")]
    )
    assert (anchors.peak_equity, anchors.day_start_equity) == (D(500), D(500))
    assert check_drawdown(equity=anchors.equity, peak_equity=anchors.peak_equity, limit_pct=D("0.10")).ok
    assert check_daily_loss(equity=anchors.equity, day_start_equity=anchors.day_start_equity, limit_pct=D("0.02")).ok


def test_profit_and_deposit_in_one_interval() -> None:
    """Пік 1000, equity 1000 → прибуток +100 і депозит +100 → equity 1200. «PnL до потоку»: пік 1100 × 1200/1100 =
    1200; «потік до PnL»: 1000 × 1100/1000 = 1100, далі нова вершина 1200. Обидва — пік 1200, просадка 0."""
    anchors = next_anchors(
        previous=prev("1000", "1000", "1000"), equity=D("1200"), ts_ms=NOON + 60_000, cashflows=[D("100")]
    )
    assert anchors.peak_equity == D(1200)


def test_several_flows_apply_as_one_net_flow() -> None:
    """Виведення, потім депозит більший за капітал між ними: послідовне застосування дало б від'ємний проміжний
    капітал, чистий потік — ні."""
    anchors = next_anchors(
        previous=prev("100", "120", "110"), equity=D("130"), ts_ms=NOON + 60_000, cashflows=[D("-90"), D("120")]
    )
    ratio = D(130) / D(100)
    assert anchors.peak_equity - D(120) * ratio < D("1e-20")
    assert anchors.peak_equity >= D(120) * ratio


def test_deposit_into_an_empty_account_resets_the_anchors() -> None:
    anchors = next_anchors(previous=prev("0", "0", "0"), equity=D("500"), ts_ms=NOON + 60_000, cashflows=[D("500")])
    assert (anchors.peak_equity, anchors.day_start_equity) == (D(500), D(500))


def test_zero_day_start_takes_the_current_equity() -> None:
    """Початок дня 0 (рахунок був порожній) — денний збиток ділив би на нуль; після поповнення база — equity."""
    anchors = next_anchors(previous=prev("10", "10", "0"), equity=D("12"), ts_ms=NOON + 60_000, cashflows=[])
    assert anchors.day_start_equity == D(12)


def test_withdrawal_then_loss_is_not_understated() -> None:
    """Рев'ю T3.4: 1000 → виведення 500 → збиток 50 → 450. «PnL до потоку» дав би просадку 5% (пік 1000 × 450/950),
    справжня — 10%. Береться гірший з двох порядків: пік 500, просадка 10%."""
    anchors = next_anchors(
        previous=prev("1000", "1000", "1000"), equity=D("450"), ts_ms=NOON + 60_000, cashflows=[D("-500")]
    )
    assert (anchors.peak_equity, anchors.day_start_equity) == (D(500), D(500))
    assert drawdown(anchors.peak_equity, anchors.equity) == D("0.1")


def test_deposit_then_loss_counts_the_loss() -> None:
    """Депозит 500 при капіталі 100, далі збиток 500 → 100: «PnL до потоку» неможливий (капітал до потоку −400),
    «потік до PnL» — пік 600, просадка 83%: збиток не ховається за внеском."""
    anchors = next_anchors(previous=prev("100", "100", "100"), equity=D("100"), ts_ms=NOON + 1, cashflows=[D("500")])
    assert (anchors.peak_equity, anchors.day_start_equity) == (D(600), D(600))


# ================================================================ нова доба UTC


def test_new_day_starts_at_the_higher_of_the_last_and_first_equity() -> None:
    """Капітал на 00:00 між останнім знімком доби і першим знімком нової невідомий: береться вищий (рев'ю T3.4).
    Збиток за час простою рахується денним — fail-closed для входів."""
    anchors = next_anchors(
        previous=prev("1000", "1100", "1050", ts=DAY0 + 3 * 3_600_000),
        equity=D("990"),
        ts_ms=DAY0 + DAY_MS + 60_000,
        cashflows=[],
    )
    assert (anchors.day_start_equity, anchors.peak_equity) == (D(1000), D(1100))
    rose = next_anchors(
        previous=prev("1000", "1100", "1050", ts=DAY0 + 3 * 3_600_000),
        equity=D("1020"),
        ts_ms=DAY0 + 3 * DAY_MS,
        cashflows=[],
    )
    assert rose.day_start_equity == D(1020)


def test_snapshot_just_before_midnight_keeps_the_higher_day_start() -> None:
    """23:59:30 — 1000, 00:00:30 — 980: на 00:00 капітал невідомий, вищий початок дня не занижує денний збиток."""
    anchors = next_anchors(
        previous=prev("1000", "1000", "1000", ts=DAY0 + DAY_MS - 30_000),
        equity=D("980"),
        ts_ms=DAY0 + DAY_MS + 30_000,
        cashflows=[],
    )
    assert anchors.day_start_equity == D(1000)
    rose = next_anchors(
        previous=prev("1000", "1000", "1000", ts=DAY0 + DAY_MS - 30_000),
        equity=D("1010"),
        ts_ms=DAY0 + DAY_MS + 30_000,
        cashflows=[],
    )
    assert rose.day_start_equity == D(1010)


def test_flow_across_midnight_shifts_the_previous_equity() -> None:
    """Депозит +500 між 23:59:30 і 00:00:30: попередній капітал зсувається на потік (1000 + 500), а не порівнюється
    з поточним «як є» (інакше депозит виглядав би приростом дня)."""
    anchors = next_anchors(
        previous=prev("1000", "1000", "1000", ts=DAY0 + DAY_MS - 30_000),
        equity=D("1490"),
        ts_ms=DAY0 + DAY_MS + 30_000,
        cashflows=[D("500")],
    )
    assert anchors.day_start_equity == D(1500)


# ================================================================ зіпсований вхід


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"equity": D("-1")}, "equity"),
        ({"equity": 100.0}, "equity"),
        ({"ts_ms": NOON}, "пізнішим"),
        ({"ts_ms": NOON - 1}, "пізнішим"),
        ({"cashflows": [D("NaN")]}, "cashflow"),
        ({"ts_ms": -1}, "ts_ms"),
    ],
)
def test_corrupt_input_is_refused(kwargs: dict[str, object], match: str) -> None:
    base: dict[str, object] = {"previous": prev("1000", "1000", "1000"), "equity": D(1000), "ts_ms": NOON + 1}
    base["cashflows"] = []
    base.update(kwargs)
    with pytest.raises(ValueError, match=match):
        next_anchors(**base)  # type: ignore[arg-type]


def test_utc_day_start() -> None:
    assert utc_day_start_ms(DAY0) == DAY0
    assert utc_day_start_ms(DAY0 + DAY_MS - 1) == DAY0
    assert utc_day_start_ms(DAY0 + DAY_MS) == DAY0 + DAY_MS


_money = st.integers(min_value=1, max_value=10_000_000).map(lambda n: D(n) / 100)


@settings(max_examples=300, deadline=None)
@given(_money, _money, _money, _money)
def test_external_flow_never_lowers_the_drawdown(
    equity: Decimal, extra_peak: Decimal, gap: Decimal, flow: Decimal
) -> None:
    """Hypothesis: потік (депозит будь-якого розміру або виведення до всього капіталу) не робить просадку меншою, ніж
    до нього, і не робить денний збиток меншим — ліміти не «лікуються» грошима (ТЗ §15)."""
    peak = equity + extra_peak
    day = equity + gap
    before = prev(str(equity), str(peak), str(day))
    for cashflow in (flow, -min(flow, equity - D("0.01")) if equity > D("0.01") else D(0)):
        if cashflow == 0:
            continue
        after_equity = equity + cashflow
        anchors = next_anchors(previous=before, equity=after_equity, ts_ms=NOON + 1, cashflows=[cashflow])
        assert drawdown(anchors.peak_equity, after_equity) >= drawdown(peak, equity) - D("1e-24")
        loss_before = (day - equity) / day
        loss_after = (anchors.day_start_equity - after_equity) / anchors.day_start_equity
        assert loss_after >= loss_before - D("1e-24")
