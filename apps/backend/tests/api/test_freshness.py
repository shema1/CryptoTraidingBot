"""Затримка свічок (`app/api/freshness.py`, T6.7): формула без БД."""

from __future__ import annotations

import pytest

from app.api.freshness import candle_delay_ms

HOUR = 3_600_000


def test_a_candle_that_just_closed_has_no_delay() -> None:
    # now is 1 ms into the bar that opened at 10h, so the last closed bar opened at 9h.
    assert candle_delay_ms(now_ms=10 * HOUR + 1, timeframe_ms=HOUR, last_open_ms=9 * HOUR) == 0


def test_exact_boundary_expects_the_bar_that_just_closed() -> None:
    assert candle_delay_ms(now_ms=10 * HOUR, timeframe_ms=HOUR, last_open_ms=9 * HOUR) == 0


def test_missing_bars_are_the_gap_in_milliseconds() -> None:
    assert candle_delay_ms(now_ms=10 * HOUR + 1, timeframe_ms=HOUR, last_open_ms=7 * HOUR) == 2 * HOUR


def test_a_newer_candle_than_expected_is_negative() -> None:
    assert candle_delay_ms(now_ms=10 * HOUR + 1, timeframe_ms=HOUR, last_open_ms=10 * HOUR) == -HOUR


def test_no_candle_is_unknown() -> None:
    assert candle_delay_ms(now_ms=10 * HOUR, timeframe_ms=HOUR, last_open_ms=None) is None


def test_rejects_a_bad_clock() -> None:
    with pytest.raises(ValueError, match="now_ms"):
        candle_delay_ms(now_ms=-1, timeframe_ms=HOUR, last_open_ms=0)
    with pytest.raises(ValueError, match="timeframe_ms"):
        candle_delay_ms(now_ms=0, timeframe_ms=0, last_open_ms=0)
