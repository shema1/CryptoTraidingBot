"""Які прогалини блокують вхід бота (T4.9, ТЗ §4.2, §8.4 п. 2; рішення 0061).

Свічки — завжди, на повному вікні фіч. Дериватив — лише якщо модель його читає, і лише у вікні його фічі
(`derivative_window`). Невідомий набір джерел моделі — усі джерела на повному вікні (fail-closed).
"""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.data.models import GAP_SOURCES
from app.ml.features import (
    DERIVATIVE_SOURCES,
    FEATURE_LOOKBACK_MS,
    HOUR_MS,
    SOURCE_FUNDING,
    SOURCE_LIQUIDATIONS,
    derivative_window,
    feature_columns,
)
from app.risk.entry_gaps import GapWindow, entry_gap_windows

T = 490_896 * HOUR_MS
FULL = (T - FEATURE_LOOKBACK_MS, T)
# Ряди `data_gaps`, яких фічі моделі не читають ніколи: потік ордерів (рішення 0060), mark- та index-свічки.
NEVER_FEATURE_SOURCES = ("order_flow", "mark_candles", "index_candles")


def meta(*sources: str, label_type: str = "meta") -> dict[str, Any]:
    return {"label_type": label_type, "recipe": {"feature_columns": list(feature_columns(sources))}}


def test_price_only_model_is_blocked_only_by_candles() -> None:
    assert entry_gap_windows(meta(), T) == (GapWindow("candles", *FULL),)


def test_funding_has_no_gap_rows_so_only_candles() -> None:
    # Дірки funding міряє цикл бота з самих подій (`data_gaps` funding не має).
    assert entry_gap_windows(meta(SOURCE_FUNDING), T) == (GapWindow("candles", *FULL),)


def test_liquidations_model_checks_liquidations_only_in_its_feature_window() -> None:
    windows = entry_gap_windows(meta(SOURCE_LIQUIDATIONS), T)
    start, end = derivative_window(SOURCE_LIQUIDATIONS, T)
    assert windows == (GapWindow("candles", *FULL), GapWindow("liquidations", start, end))
    # Вікно ліквідацій — 24 години до `T − 1h`, а не 54 доби.
    assert (start, end) == (T - 25 * HOUR_MS, T - HOUR_MS)


def test_every_derivative_of_the_model_gets_its_own_window() -> None:
    windows = entry_gap_windows(meta(*DERIVATIVE_SOURCES), T)
    assert windows[0] == GapWindow("candles", *FULL)
    by_source = {window.source: (window.start_ms, window.end_ms) for window in windows[1:]}
    assert set(by_source) == {"open_interest", "premium_index", "long_short", "liquidations"}
    for source, window in by_source.items():
        assert window == derivative_window(source, T)


def test_rule_only_reads_no_derivatives() -> None:
    assert entry_gap_windows({"label_type": "rule_only"}, T) == (GapWindow("candles", *FULL),)


@pytest.mark.parametrize(
    "metadata",
    [
        {"label_type": "meta"},
        {"label_type": "meta", "recipe": None},
        {"label_type": "meta", "recipe": {"feature_columns": "log_ret_1"}},
        {"label_type": "meta", "recipe": {"feature_columns": ["ret_1", "ret_4"]}},
        {"label_type": "meta", "recipe": {"feature_columns": [*feature_columns(()), "order_flow_imbalance"]}},
        {"label_type": "meta", "recipe": {"feature_columns": [1, 2]}},
    ],
    ids=["no-recipe", "recipe-none", "columns-not-list", "unknown-columns", "foreign-column", "not-strings"],
)
def test_unknown_model_sources_fail_closed_to_every_source_on_the_full_window(metadata: dict[str, Any]) -> None:
    windows = entry_gap_windows(metadata, T)
    assert windows == tuple(GapWindow(source, *FULL) for source in GAP_SOURCES)
    assert {window.source for window in windows} >= set(NEVER_FEATURE_SOURCES)


@pytest.mark.parametrize("entry", [-HOUR_MS, 0, FEATURE_LOOKBACK_MS - 1], ids=str)
def test_whole_feature_window_must_start_after_the_epoch(entry: int) -> None:
    with pytest.raises(ValueError, match="entry_open_time_ms"):
        entry_gap_windows(meta(), entry)


def test_unaligned_entry_keeps_the_candle_window_as_before() -> None:
    entry = T + 1
    assert entry_gap_windows(meta(), entry) == (GapWindow("candles", entry - FEATURE_LOOKBACK_MS, entry),)
    assert entry_gap_windows({"label_type": "meta"}, entry)[0] == GapWindow(
        "candles", entry - FEATURE_LOOKBACK_MS, entry
    )


def test_unaligned_entry_of_a_derivative_model_is_an_error_not_a_pass() -> None:
    # Вікно дериватива від невирівняного `T` не визначене: gate тоді відмовляє `RISK_ERROR` (fail-closed).
    with pytest.raises(ValueError, match="entry_open_time_ms"):
        entry_gap_windows(meta(SOURCE_LIQUIDATIONS), T + 1)


def test_entry_time_must_be_int() -> None:
    with pytest.raises(ValueError, match="entry_open_time_ms"):
        entry_gap_windows(meta(), True)  # bool — не час


@settings(max_examples=200, deadline=None)
@given(
    sources=st.sets(st.sampled_from(DERIVATIVE_SOURCES)),
    hour=st.integers(min_value=FEATURE_LOOKBACK_MS // HOUR_MS, max_value=10_000_000),
)
def test_candles_always_block_and_research_only_series_never_do(sources: set[str], hour: int) -> None:
    entry = hour * HOUR_MS
    windows = entry_gap_windows(meta(*sources), entry)
    assert windows[0] == GapWindow("candles", entry - FEATURE_LOOKBACK_MS, entry)
    names = [window.source for window in windows]
    assert len(names) == len(set(names))
    assert set(names) <= {"candles", *sources}
    assert not set(names) & set(NEVER_FEATURE_SOURCES)
    for window in windows:
        assert entry - FEATURE_LOOKBACK_MS <= window.start_ms < window.end_ms <= entry
