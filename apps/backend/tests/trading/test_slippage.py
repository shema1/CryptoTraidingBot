"""Чисті функції slippage (T5.3 3/3, ТЗ §5.5, §5.2.2; b2 §6 «Slippage»).

Знак: «+» — проти угоди (купили дорожче / продали дешевше за опорну ціну), одиниця — ATR(t-1) входу. Очікуване
моделлю — та сама `CostModel` артефакту, нога як у симуляторі (`trade_sim`): вхід і time-stop — `ENTRY`, SL — `STOP`,
TP — `TARGET`. Запис у БД і повтор свічки — `tests/trading/test_bot_loop.py` (розділ «slippage»).
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from app.risk.costs import CostModel
from app.trading.slippage import (
    SLIPPAGE_SERIES,
    SlippageKind,
    SlippageWatch,
    exceeds_cost_model,
    expected_slippage_atr,
    slippage_atr,
)

D = Decimal
ATR = D("600")


@pytest.mark.parametrize(
    ("side", "average", "expected"),
    [
        ("BUY", D("60030"), D("0.05")),  # купили дорожче — проти угоди
        ("BUY", D("59970"), D("-0.05")),  # купили дешевше — на користь
        ("SELL", D("59970"), D("0.05")),  # продали дешевше — проти угоди
        ("SELL", D("60030"), D("-0.05")),
        ("BUY", D("60000"), D("0")),
    ],
    ids=["buy-worse", "buy-better", "sell-worse", "sell-better", "zero"],
)
def test_sign_is_against_the_trade_for_both_sides(side: str, average: Decimal, expected: Decimal) -> None:
    assert slippage_atr(side=side, reference=D("60000"), average=average, atr=ATR) == expected


def test_slippage_is_rounded_to_a_fixed_quantum() -> None:
    value = slippage_atr(side="BUY", reference=D("60000"), average=D("60001"), atr=D("3"))
    assert value == D("0.3333333333")


@pytest.mark.parametrize(
    "bad",
    [
        {"side": "LONG"},
        {"reference": D("0")},
        {"average": D("-1")},
        {"atr": D("0")},
        {"atr": 600},
        {"reference": D("NaN")},
    ],
    ids=["side", "reference-zero", "average-negative", "atr-zero", "atr-int", "nan"],
)
def test_invalid_inputs_are_refused(bad: dict[str, object]) -> None:
    values: dict[str, object] = {"side": "BUY", "reference": D("60000"), "average": D("60010"), "atr": ATR}
    values.update(bad)
    with pytest.raises(ValueError, match=r"side|reference|average|atr"):
        slippage_atr(**values)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        # 3 bps від 60 000 = 18 = 0,03 ATR; плюс частка ATR ноги.
        (SlippageKind.ENTRY, D("0.08")),
        (SlippageKind.TIME_STOP, D("0.08")),  # time-stop — market, нога входу (як `trade_sim`)
        (SlippageKind.STOP_LOSS, D("0.16")),  # SL за замовчуванням удвічі більший за вхід (ТЗ §5.2.2)
        (SlippageKind.TAKE_PROFIT, D("0.07")),
    ],
    ids=lambda value: str(value),
)
def test_expected_slippage_uses_the_leg_of_the_simulator(kind: SlippageKind, expected: Decimal) -> None:
    costs = CostModel(slippage_entry_bps=D("3"), slippage_entry_atr=D("0.05"), slippage_tp_atr=D("0.07"))
    assert expected_slippage_atr(costs, kind=kind, reference=D("60000"), atr=ATR) == expected


def _rows(actual: str, expected: str, count: int = SLIPPAGE_SERIES) -> list[tuple[Decimal, Decimal]]:
    return [(D(actual), D(expected))] * count


def test_series_shorter_than_the_window_gives_no_verdict() -> None:
    assert SLIPPAGE_SERIES == 20
    assert exceeds_cost_model(_rows("1", "0.05", SLIPPAGE_SERIES - 1)) is None


def test_mean_above_the_model_exceeds_and_equal_does_not() -> None:
    assert exceeds_cost_model(_rows("0.06", "0.05")) is True
    assert exceeds_cost_model(_rows("0.05", "0.05")) is False
    # Середнє, а не кожен рядок: один великий слип серед малих не перевищує.
    mixed = [(D("0.5"), D("0.05"))] + [(D("0.02"), D("0.05"))] * (SLIPPAGE_SERIES - 1)
    assert exceeds_cost_model(mixed) is False


def test_watch_warns_once_per_series_and_again_after_recovery() -> None:
    watch = SlippageWatch()
    assert watch.update(SlippageKind.ENTRY, _rows("0.06", "0.05")) is True
    assert watch.update(SlippageKind.ENTRY, _rows("0.07", "0.05")) is False  # та сама серія — без повтору
    assert watch.update(SlippageKind.STOP_LOSS, _rows("0.2", "0.1")) is True  # інший тип — своя серія
    assert watch.update(SlippageKind.ENTRY, _rows("0.04", "0.05")) is False  # повернулось у норму
    assert watch.update(SlippageKind.ENTRY, _rows("0.06", "0.05")) is True  # нова серія
    assert watch.update(SlippageKind.TAKE_PROFIT, _rows("1", "0.05", 3)) is False  # серії ще немає
