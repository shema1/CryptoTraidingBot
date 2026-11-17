"""PnL лише з fills (ТЗ §7.2, §15; T3.4): ручний розрахунок, розворот, комісії, funding, інваріант грошового потоку."""

from __future__ import annotations

from decimal import Decimal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.trading.pnl import FillLeg, FillsPnl, fills_pnl

D = Decimal


def leg(exec_id: str, side: str, qty: str, price: str, fee: str = "0", ts: int = 0) -> FillLeg:
    return FillLeg(exec_id=exec_id, side=side, price=D(price), qty=D(qty), fee=D(fee), fee_currency="USDT", ts_ms=ts)


def test_round_trip_matches_the_hand_calculation() -> None:
    """Ручний розрахунок (ціни підібрано, щоб середня була точною):

    BUY 0.010 @ 60000, BUY 0.030 @ 62000 → лонг 0.040, середня (600 + 1860) / 0.04 = 61500;
    SELL 0.020 @ 63000 → реалізовано (63000 − 61500) × 0.020 = +30, лонг 0.020 @ 61500;
    SELL 0.030 @ 60000 → закрито 0.020: (60000 − 61500) × 0.020 = −30; розворот у шорт 0.010 @ 60000;
    BUY 0.010 @ 59000 → (60000 − 59000) × 0.010 = +10, позиції немає.
    Реалізовано 30 − 30 + 10 = 10; комісії 0.33 + 1.023 + 0.693 + 0.99 − 0.05 (rebate) = 2.986;
    funding −1.5 → чистий PnL 10 − 1.5 − 2.986 = 5.514.
    """
    result = fills_pnl(
        [
            leg("e1", "BUY", "0.010", "60000", "0.33", ts=1),
            leg("e2", "BUY", "0.030", "62000", "1.023", ts=2),
            leg("e3", "SELL", "0.020", "63000", "0.693", ts=3),
            leg("e4", "SELL", "0.030", "60000", "0.99", ts=4),
            leg("e5", "BUY", "0.010", "59000", "-0.05", ts=5),
        ]
    )
    assert result == FillsPnl(
        side=None, qty=D(0), avg_entry_price=None, realized_pnl=D("10"), fees=D("2.986"), closed_qty=D("0.050")
    )
    assert result.net_pnl(D("-1.5")) == D("5.514")


def test_open_position_after_partial_close_and_flip() -> None:
    open_long = fills_pnl([leg("a", "BUY", "0.010", "60000"), leg("b", "BUY", "0.030", "62000")])
    assert (open_long.side, open_long.qty, open_long.avg_entry_price) == ("LONG", D("0.040"), D("61500"))
    flipped = fills_pnl([leg("a", "BUY", "0.010", "60000", ts=1), leg("b", "SELL", "0.025", "61000", ts=2)])
    assert (flipped.side, flipped.qty, flipped.avg_entry_price) == ("SHORT", D("0.015"), D("61000"))
    assert (flipped.realized_pnl, flipped.closed_qty) == (D("10.000"), D("0.010"))


def test_short_profit_sign() -> None:
    result = fills_pnl([leg("a", "SELL", "0.1", "60000", ts=1), leg("b", "BUY", "0.1", "59000", ts=2)])
    assert result.realized_pnl == D("100.0")


def test_order_is_execution_order_not_input_order() -> None:
    """WS і REST віддають fills у будь-якому порядку: рахунок — за `(ts_ms, exec_id)`."""
    legs = [leg("b", "SELL", "0.1", "61000", ts=2), leg("a", "BUY", "0.1", "60000", ts=1)]
    assert fills_pnl(legs).realized_pnl == D("100.0")


def test_empty_is_flat() -> None:
    assert fills_pnl([]) == FillsPnl(
        side=None, qty=D(0), avg_entry_price=None, realized_pnl=D(0), fees=D(0), closed_qty=D(0)
    )


@pytest.mark.parametrize(
    ("bad", "match"),
    [
        (leg("x", "LONG", "1", "1"), "BUY/SELL"),
        (leg("x", "BUY", "0", "1"), "qty"),
        (leg("x", "BUY", "1", "-1"), "price"),
        (FillLeg(exec_id="x", side="BUY", price=D(1), qty=D(1), fee=D("NaN"), fee_currency="USDT", ts_ms=0), "fee"),
        (FillLeg(exec_id="x", side="BUY", price=D(1), qty=D(1), fee=D(0), fee_currency="BTC", ts_ms=0), "USDT"),
        (FillLeg(exec_id="x", side="BUY", price=1.0, qty=D(1), fee=D(0), fee_currency="USDT", ts_ms=0), "price"),  # type: ignore[arg-type]
    ],
)
def test_invalid_legs_are_refused(bad: FillLeg, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        fills_pnl([bad])


def test_duplicate_exec_id_is_refused() -> None:
    """Дубль має відсіятись у БД (`exec_id UNIQUE`); двічі пораховане виконання подвоїло б PnL."""
    with pytest.raises(ValueError, match="дубль"):
        fills_pnl([leg("a", "BUY", "1", "1"), leg("a", "BUY", "1", "1")])


def test_net_pnl_rejects_float_funding() -> None:
    with pytest.raises(ValueError, match="funding"):
        fills_pnl([]).net_pnl(0.5)  # type: ignore[arg-type]


_qty = st.integers(min_value=1, max_value=5_000).map(lambda n: D(n) / 1000)
_price = st.integers(min_value=10_000, max_value=90_000).map(D)
_leg = st.tuples(st.sampled_from(["BUY", "SELL"]), _qty, _price)


@settings(max_examples=300, deadline=None)
@given(st.lists(_leg, min_size=1, max_size=25), _price)
def test_realized_plus_unrealized_equals_cash_flow(raw: list[tuple[str, Decimal, Decimal]], mark: Decimal) -> None:
    """Інваріант неттінгу: реалізований + нереалізований PnL (за ціною `mark`) = грошовий потік угод + вартість
    залишку. Тобто жоден fill не «губиться» і не рахується двічі, хай як часто позиція доливається й розвертається."""
    legs = [leg(f"e{i:03d}", side, str(qty), str(price), ts=i) for i, (side, qty, price) in enumerate(raw)]
    result = fills_pnl(legs)
    signed = sum((x.qty if x.side == "BUY" else -x.qty for x in legs), D(0))
    cash = sum((x.price * x.qty if x.side == "SELL" else -x.price * x.qty for x in legs), D(0))
    assert result.qty == abs(signed)
    unrealized = D(0) if result.avg_entry_price is None else (mark - result.avg_entry_price) * signed
    assert abs(result.realized_pnl + unrealized - (cash + signed * mark)) < D("1e-15")
    assert result.closed_qty <= sum((x.qty for x in legs), D(0))


def test_only_the_fills_module_writes_fills() -> None:
    """Дедуплікацію й кеш обходить лише запис у `fills` поза `app/trading/fills.py` — його немає."""
    import re
    from pathlib import Path

    app = Path(__file__).resolve().parents[2] / "app"
    writes = re.compile(r"insert\(Fill\)|update\(Fill\)|delete\(Fill\)")
    offenders = [
        str(path.relative_to(app))
        for path in app.rglob("*.py")
        if path.relative_to(app).as_posix() not in ("trading/fills.py", "trading/models.py")
        and writes.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []
    assert writes.search((app / "trading" / "fills.py").read_text(encoding="utf-8")) is not None
