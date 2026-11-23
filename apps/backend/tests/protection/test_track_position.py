"""Межі позиції й PnL з fills (`track_position`, ТЗ §9.3, §15; T4.3) — чиста функція, без БД."""

from __future__ import annotations

from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from app.protection.positions import track_position
from app.trading.pnl import FillLeg

D = Decimal


def leg(side: str, qty: str, price: str = "100", *, ts: int, fee: str = "0.1", exec_id: str | None = None) -> FillLeg:
    return FillLeg(
        exec_id=exec_id or f"e{ts:06d}",
        side=side,
        price=D(price),
        qty=D(qty),
        fee=D(fee),
        fee_currency="USDT",
        ts_ms=ts,
    )


def test_open_long_with_partial_fills_averages_entry() -> None:
    track = track_position("LONG", [leg("BUY", "1", "100", ts=1), leg("BUY", "3", "200", ts=2)])
    assert track.qty == D(4)
    assert track.entry_price == D(175)
    assert track.closed_at_ms is None
    assert not track.closed
    assert track.fees == D("0.2")
    assert track.legs_used == 2


def test_long_closed_by_exits_equal_to_entries() -> None:
    track = track_position(
        "LONG",
        [leg("BUY", "2", "100", ts=1), leg("SELL", "1", "110", ts=2), leg("SELL", "1", "90", ts=3)],
    )
    assert track.closed
    assert track.closed_at_ms == 3
    assert track.qty == D(0)
    assert track.opened_qty == D(2)
    assert track.realized_pnl == D(0)  # +10 і −10
    assert track.fees == D("0.3")
    assert not track.flipped
    assert track.closing_exec_id == "e000003"


def test_short_closed_realizes_pnl_in_short_direction() -> None:
    track = track_position("SHORT", [leg("SELL", "1", "100", ts=1), leg("BUY", "1", "80", ts=2)])
    assert track.closed
    assert track.realized_pnl == D(20)
    assert track.entry_price is None


def test_fills_after_close_belong_to_the_next_position() -> None:
    legs = [leg("BUY", "1", "100", ts=1), leg("SELL", "1", "105", ts=2), leg("BUY", "5", "999", ts=3)]
    track = track_position("LONG", legs)
    assert track.closed_at_ms == 2
    assert track.legs_used == 2
    assert track.realized_pnl == D(5)
    assert track.fees == D("0.2")


def test_fill_through_zero_is_reported_as_flip() -> None:
    track = track_position("LONG", [leg("BUY", "1", "100", ts=1), leg("SELL", "3", "110", ts=2)])
    assert track.closed
    assert track.flipped
    assert track.realized_pnl == D(10)  # лише закрита частина
    assert track.opened_qty == D(1)


def test_order_of_input_does_not_matter() -> None:
    legs = [leg("SELL", "1", "110", ts=2), leg("BUY", "1", "100", ts=1)]
    assert track_position("LONG", legs) == track_position("LONG", list(reversed(legs)))


@pytest.mark.parametrize(
    ("side", "legs"),
    [
        ("LONG", [leg("SELL", "1", ts=1)]),
        ("SHORT", [leg("BUY", "1", ts=1)]),
        ("LONG", []),
        ("FLAT", [leg("BUY", "1", ts=1)]),
    ],
    ids=["long-opened-by-sell", "short-opened-by-buy", "no-fills", "bad-side"],
)
def test_foreign_or_empty_fills_are_rejected(side: str, legs: list[FillLeg]) -> None:
    with pytest.raises(ValueError, match=r"позиц|fill"):
        track_position(side, legs)


def test_non_usdt_fee_is_rejected() -> None:
    bad = FillLeg(exec_id="x", side="BUY", price=D(1), qty=D(1), fee=D(0), fee_currency="BTC", ts_ms=1)
    with pytest.raises(ValueError, match="USDT"):
        track_position("LONG", [bad])


@given(
    entries=st.lists(st.integers(min_value=1, max_value=50), min_size=1, max_size=6),
    exit_split=st.integers(min_value=1, max_value=4),
    side=st.sampled_from(["LONG", "SHORT"]),
)
def test_position_closes_exactly_when_exits_sum_to_entries(entries: list[int], exit_split: int, side: str) -> None:
    """Властивість: позиція закрита тоді й лише тоді, коли сума виходів = сумі входів; до того `qty` = різниця."""
    opening, closing = ("BUY", "SELL") if side == "LONG" else ("SELL", "BUY")
    total = sum(entries)
    legs = [leg(opening, str(qty), ts=i) for i, qty in enumerate(entries)]
    parts = [total // exit_split] * (exit_split - 1)
    parts.append(total - sum(parts))
    parts = [p for p in parts if p > 0]
    ts = len(legs)
    for index, part in enumerate(parts):
        before = track_position(side, legs)
        assert not before.closed
        assert before.qty == D(total - sum(parts[:index]))
        legs.append(leg(closing, str(part), ts=ts + index))
    final = track_position(side, legs)
    assert final.closed
    assert not final.flipped
    assert final.opened_qty == D(total)
    assert final.realized_pnl == D(0)  # одна ціна — нуль


def test_only_protection_writes_positions() -> None:
    """Б1 §6.2: писачі `positions` — лише PPM (`app/protection/`) і звірка (`app/reconcile/`, T4.4/T4.5)."""
    import re
    from pathlib import Path

    app = Path(__file__).resolve().parents[2] / "app"
    writes = re.compile(
        r"(?:insert|update|delete)\(\s*Position\b|\b(?:UPDATE|INSERT\s+INTO|DELETE\s+FROM)\s+positions\b"
    )
    offenders = sorted(
        str(path.relative_to(app))
        for path in app.rglob("*.py")
        if path.relative_to(app).parts[0] not in ("protection", "reconcile")
        and writes.search(path.read_text(encoding="utf-8"))
    )
    assert offenders == []
    assert writes.search("update(Position).values(qty=1)")
    assert writes.search("UPDATE positions SET qty = 1")
    assert not writes.search("select(Position.id)")
