"""Чисті правила кешу: торгованість, блок входу, початок скану, коди відхилення (T1.7)."""

from __future__ import annotations

import pytest

from app.exchange import fake
from app.exchange.instruments import (
    INSTRUMENT_MAX_AGE_MS,
    INSTRUMENT_REFRESH_REJECTION_CODES,
    InstrumentEntryBlock,
    candle_scan_start_ms,
    entry_block,
    is_instrument_refresh_rejection,
    is_tradable,
)
from app.exchange.types import SUPPORTED_FUNDING_INTERVAL_MIN, is_supported_funding_interval
from app.ml import backtest, derivative_rules, features

HOUR = 3_600_000
START = 1_577_836_800_000  # 2020-01-01T00:00:00Z, кратно 1h


@pytest.mark.parametrize(
    ("status", "tradable"),
    [
        ("Trading", True),
        ("PreLaunch", False),
        ("PendingOpen", False),
        ("Closed", False),
        ("Absent", False),
        ("", False),
    ],
)
def test_only_trading_status_is_tradable(status: str, tradable: bool) -> None:
    assert is_tradable(status) is tradable


def _block(
    status: str | None, updated_at_ms: int | None, now: int, *, interval: int | None = 480
) -> InstrumentEntryBlock | None:
    return entry_block(status=status, updated_at_ms=updated_at_ms, funding_interval_min=interval, now_ms_value=now)


def test_entry_block_fails_closed() -> None:
    now = 10_000
    assert _block(None, None, now) is InstrumentEntryBlock.MISSING
    assert _block("PreLaunch", now, now) is InstrumentEntryBlock.NOT_TRADABLE
    assert _block("Trading", now, now) is None
    assert _block("Trading", now - INSTRUMENT_MAX_AGE_MS, now) is InstrumentEntryBlock.STALE
    assert _block("Trading", now - INSTRUMENT_MAX_AGE_MS + 1, now) is None
    # Годинник відкотився: мітка з майбутнього нічого не підтверджує.
    assert _block("Trading", now + 1, now) is InstrumentEntryBlock.STALE
    # Неторгованість важливіша за вік: причина паузи, а не «застаріло».
    assert _block("Closed", 0, now) is InstrumentEntryBlock.NOT_TRADABLE


@pytest.mark.parametrize("interval", [None, 60, 120, 240, 479, 481, 960, 1440])
def test_only_an_eight_hour_funding_interval_lets_an_entry_through(interval: int | None) -> None:
    """T2.31: модель витрат рахує виплату кожні 8 год, тож інший або невідомий інтервал — не вхід."""
    now = 10 * INSTRUMENT_MAX_AGE_MS
    assert str(InstrumentEntryBlock.FUNDING_INTERVAL) == "INSTRUMENT_FUNDING_INTERVAL"
    assert _block("Trading", now, now, interval=interval) is InstrumentEntryBlock.FUNDING_INTERVAL
    # Пріоритет кодів: немає рядка → не торгується → застаріло → інтервал.
    assert _block(None, None, now, interval=interval) is InstrumentEntryBlock.MISSING
    assert _block("Closed", now, now, interval=interval) is InstrumentEntryBlock.NOT_TRADABLE
    assert _block("Closed", 0, now, interval=interval) is InstrumentEntryBlock.NOT_TRADABLE
    assert _block("Trading", 0, now, interval=interval) is InstrumentEntryBlock.STALE


def test_entry_block_has_no_default_for_the_funding_interval() -> None:
    """Викликач, який не передав інтервал, — помилка, а не мовчазний дозвіл."""
    with pytest.raises(TypeError, match="funding_interval_min"):
        entry_block(status="Trading", updated_at_ms=1, now_ms_value=1)  # type: ignore[call-arg]


@pytest.mark.parametrize(
    ("value", "supported"), [(480, True), (None, False), (240, False), (0, False), (True, False), (480.0, False)]
)
def test_supported_interval_is_exactly_480_minutes(value: object, supported: bool) -> None:
    assert SUPPORTED_FUNDING_INTERVAL_MIN == 480
    assert is_supported_funding_interval(value) is supported


def test_every_eight_hour_funding_constant_equals_the_supported_interval() -> None:
    """Одна стала інтервалу: сітка бектесту, правил із деривативів і свіжість funding у фічах — ті самі 480 хв."""
    used = (
        backtest._FUNDING_INTERVAL_MS,
        derivative_rules.FUNDING_GRID_MS,
        features.FUNDING_MAX_STALE_MS,
        fake._FUNDING_INTERVAL_MS,
    )
    assert set(used) == {SUPPORTED_FUNDING_INTERVAL_MIN * 60_000}


def test_candle_scan_starts_at_the_first_bar_on_or_after_listing() -> None:
    assert candle_scan_start_ms(START, START - HOUR, step_ms=HOUR) == START
    assert candle_scan_start_ms(START, START, step_ms=HOUR) == START
    later = START + 10 * HOUR
    assert candle_scan_start_ms(START, later, step_ms=HOUR) == later
    assert candle_scan_start_ms(START, later + 1, step_ms=HOUR) == later + HOUR
    assert candle_scan_start_ms(START, later + HOUR - 1, step_ms=HOUR) == later + HOUR


def test_filter_rejection_codes_are_an_allowlist() -> None:
    assert is_instrument_refresh_rejection("110003") is True
    assert is_instrument_refresh_rejection("110094") is True
    assert is_instrument_refresh_rejection("30228") is True
    assert is_instrument_refresh_rejection("10001") is False
    assert "10001" not in INSTRUMENT_REFRESH_REJECTION_CODES
    with pytest.raises(TypeError):
        is_instrument_refresh_rejection(110003)  # type: ignore[arg-type]
