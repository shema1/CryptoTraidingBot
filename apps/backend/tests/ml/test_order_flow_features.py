"""Фічі потоку ордерів (T2.27, рішення 0060 розділ 3): агрегат → фіча, look-ahead, прогалини, parity, відмови."""

from __future__ import annotations

import math
from dataclasses import replace
from decimal import Decimal

import numpy as np
import pytest
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncConnection, async_sessionmaker

from app.core.config import H1_MS
from app.data.gaps import GapRange
from app.data.models import GAP_SOURCES, Candle, DataGap, OrderFlowHourly
from app.ml import features
from app.ml.features import (
    DERIVATIVE_LAG_MS,
    DERIVATIVE_SOURCES,
    FEATURE_GAP_SOURCES,
    FEATURE_LOOKBACK_BARS,
    ORDER_FLOW_BARS,
    ORDER_FLOW_COLUMNS,
    ORDER_FLOW_REPLACED_COUNT,
    PREPROCESSING_VERSION,
    PRICE_COLUMNS,
    SOURCE_FUNDING,
    SOURCE_LIQUIDATIONS,
    SOURCE_OPEN_INTEREST,
    SOURCE_ORDER_FLOW,
    CandleBar,
    FeatureBuffer,
    FeatureRows,
    OrderFlowBar,
    OrderFlowColumnsNotChosen,
    OrderFlowGapsStale,
    ResearchOnlyFeatures,
    SymbolData,
    TimedValue,
    compute_features,
    derivative_window,
    feature_columns,
    feature_schema_hash,
    load_order_flow,
    require_tradable_columns,
    research_only_columns,
    select_replaced_price_columns,
    sources_covering,
    sources_from_columns,
)

HOUR = H1_MS
SYMBOL = "BTC/USDT:USDT"
OTHER = "ETH/USDT:USDT"
_WITH_OF = frozenset({*DERIVATIVE_SOURCES, SOURCE_ORDER_FLOW})
# Ряди синтетичного символу: funding, OI і потік ордерів (premium і long/short немає — їх фічі вимкнені).
_PRESENT = frozenset({SOURCE_FUNDING, SOURCE_OPEN_INTEREST, SOURCE_ORDER_FLOW})

# Набір колонок без потоку ордерів до T2.27. Стадії без `order_flow` мусять бачити рівно його.
_COLUMNS_BEFORE_T2_27 = (
    "log_ret_1",
    "log_ret_6",
    "log_ret_24",
    "atr_pct",
    "ret_std_24",
    "hl_range",
    "rsi_14",
    "dist_ema_20",
    "dist_ema_50",
    "ema20_slope",
    "vol_ratio_24",
    "body_ratio",
    "upper_wick_ratio",
    "lower_wick_ratio",
    "ema_spread_atr",
    "ret_4h",
    "ret_1d",
    "atr_pct_4h",
    "atr_pct_1d",
    "dist_ema50_1d",
    "slope_1d",
    "funding_rate",
    "oi_chg_24",
    "premium_close",
    "ls_buy_ratio",
    "liq_ratio",
    "hour_sin",
    "hour_cos",
    "dow_sin",
    "dow_cos",
)


# Тестова пара, навмисно не та, що в рішенні 0060 (справжню звіряє `test_order_flow_columns.py`).
_TEST_REPLACED = ("ret_std_24", "upper_wick_ratio")


@pytest.fixture(autouse=True)
def _replaced_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(features, "ORDER_FLOW_REPLACED_PRICE_COLUMNS", _TEST_REPLACED)


def _candles(n: int, *, seed: int = 1) -> tuple[CandleBar, ...]:
    rng = np.random.default_rng(seed)
    price = 100.0
    bars: list[CandleBar] = []
    for index in range(n):
        open_ = price
        close = float(price * math.exp(float(rng.normal(0.0, 0.01))))
        high = max(open_, close) * (1.0 + float(rng.uniform(0.0, 0.004)))
        low = min(open_, close) * (1.0 - float(rng.uniform(0.0, 0.004)))
        bars.append(CandleBar(index * HOUR, open_, high, low, close, float(rng.uniform(1.0, 40.0))))
        price = close
    return tuple(bars)


def _flow_bar(ts_ms: int, index: int) -> OrderFlowBar:
    return OrderFlowBar(
        ts_ms=ts_ms,
        n_trades=10 + index % 7,
        buy_notional=1_000.0 + (index % 11) * 50.0,
        sell_notional=900.0 + (index % 5) * 80.0,
    )


def _symbol(n: int, *, seed: int = 1) -> SymbolData:
    candles = _candles(n, seed=seed)
    return SymbolData(
        candles=candles,
        funding=tuple(TimedValue(bar.open_time_ms, 0.0001) for i, bar in enumerate(candles) if i % 8 == 0),
        open_interest=tuple(TimedValue(bar.open_time_ms, 1_000.0 + i) for i, bar in enumerate(candles)),
        order_flow=tuple(_flow_bar(bar.open_time_ms, i) for i, bar in enumerate(candles)),
    )


def _rows(data: SymbolData, sources: frozenset[str] | None = _PRESENT) -> FeatureRows:
    return compute_features({SYMBOL: data}, enabled_sources=sources)


def _with_flow(data: SymbolData, ts_ms: int, bar: OrderFlowBar | None) -> SymbolData:
    kept = [item for item in data.order_flow if item.ts_ms != ts_ms]
    if bar is not None:
        kept.append(bar)
    return replace(data, order_flow=tuple(sorted(kept, key=lambda item: item.ts_ms)))


# --- склад колонок ---


def test_columns_without_order_flow_are_unchanged() -> None:
    assert feature_columns(DERIVATIVE_SOURCES) == _COLUMNS_BEFORE_T2_27
    assert PREPROCESSING_VERSION == "2.0.0"
    # Ряд потоку ордерів у даних без явного вмикання колонок не змінює: джерело лише дослідницьке.
    rows = _rows(_symbol(FEATURE_LOOKBACK_BARS + 2), sources=None)
    assert rows.columns == _COLUMNS_BEFORE_T2_27


@pytest.mark.parametrize(
    "chosen",
    [(), ("ret_std_24",), ("ret_std_24", "ret_std_24"), ("ret_std_24", "funding_rate"), ("a", "b", "c")],
    ids=["empty", "one", "repeated", "not_price", "three"],
)
def test_order_flow_is_refused_until_the_two_columns_are_chosen(
    monkeypatch: pytest.MonkeyPatch, chosen: tuple[str, ...]
) -> None:
    monkeypatch.setattr(features, "ORDER_FLOW_REPLACED_PRICE_COLUMNS", chosen)
    with pytest.raises(OrderFlowColumnsNotChosen):
        feature_columns(_WITH_OF)
    with pytest.raises(OrderFlowColumnsNotChosen):
        _rows(_symbol(FEATURE_LOOKBACK_BARS + 2))
    # Без потоку ордерів нічого не змінюється.
    assert feature_columns(DERIVATIVE_SOURCES) == _COLUMNS_BEFORE_T2_27


def test_the_choice_changes_the_schema_hash_only_with_order_flow(monkeypatch: pytest.MonkeyPatch) -> None:
    # Чинні моделі без потоку ордерів вибору не помічають: інший хеш заблокував би їхній інференс (`assert_runtime`).
    plain = (feature_columns(()), feature_columns(DERIVATIVE_SOURCES))
    columns = feature_columns(_WITH_OF)
    chosen = [feature_schema_hash(item) for item in (*plain, columns)]
    monkeypatch.setattr(features, "ORDER_FLOW_REPLACED_PRICE_COLUMNS", ())
    empty = [feature_schema_hash(item) for item in (*plain, columns)]
    assert chosen[:2] == empty[:2]
    assert chosen[2] != empty[2]


def test_schema_hash_without_order_flow_is_pinned() -> None:
    """Еталон хешу двох наборів без потоку ордерів: випадкова зміна опису схеми блокує інференс чинних моделей.

    Еталон міняють лише свідомо: коли змінюються формули, вікна чи склад колонок, разом із `PREPROCESSING_VERSION`
    (моделі тоді перенавчаються). Впав сам собою — виправляти треба `feature_schema_hash`, а не це число.
    """
    assert PREPROCESSING_VERSION == "2.0.0"
    assert (
        feature_schema_hash(feature_columns(()))
        == "sha256:67728d84963b76a0afdfceb655195495f4b3cce2051802c7f9b48bb6df68280a"
    )
    assert (
        feature_schema_hash(feature_columns(DERIVATIVE_SOURCES))
        == "sha256:9fb4e07e556e7088c0792604c061caaacad40190daf98f19f7d576ff9c28dea1"
    )


def test_order_flow_takes_the_place_of_liq_ratio_and_two_price_columns() -> None:
    assert ORDER_FLOW_REPLACED_COUNT == 2
    replaced = features.ORDER_FLOW_REPLACED_PRICE_COLUMNS
    assert replaced == _TEST_REPLACED
    columns = feature_columns(_WITH_OF)
    assert len(columns) == 30
    assert columns[-len(ORDER_FLOW_COLUMNS) - 4 : -4] == ORDER_FLOW_COLUMNS
    assert "liq_ratio" not in columns
    assert not set(replaced) & set(columns)
    kept = [name for name in _COLUMNS_BEFORE_T2_27 if name not in {"liq_ratio", *replaced}]
    assert [name for name in columns if name not in ORDER_FLOW_COLUMNS] == kept
    # Ліквідації з потоком ордерів не вмикаються навіть явно: повернення `liq_ratio` — окремим рішенням.
    assert feature_columns(_WITH_OF - {SOURCE_LIQUIDATIONS}) == columns
    assert feature_schema_hash(columns) != feature_schema_hash(feature_columns(DERIVATIVE_SOURCES))
    # Колонки потоку ордерів не відтворює жоден live-буфер: `sources_from_columns` (live, drift) їх відхиляє.
    with pytest.raises(ResearchOnlyFeatures):
        sources_from_columns(columns)


def test_order_flow_gaps_stay_out_of_the_live_gap_sources() -> None:
    # Live (`risk/entry_gaps.py`, `trading/bot_data.py`) читає `FEATURE_GAP_SOURCES`: прогалина потоку ордерів не
    # має блокувати входи моделі, яка цих фіч не має.
    assert SOURCE_ORDER_FLOW in GAP_SOURCES
    assert SOURCE_ORDER_FLOW not in FEATURE_GAP_SOURCES


def test_order_flow_window_is_the_last_24_hours_closed_by_t_minus_lag() -> None:
    entry = 2_000 * HOUR
    assert DERIVATIVE_LAG_MS == HOUR
    assert ORDER_FLOW_BARS == 24
    assert derivative_window(SOURCE_ORDER_FLOW, entry) == (entry - HOUR - 24 * HOUR, entry - HOUR)


# --- агрегат → фіча ---


def test_features_follow_the_formulas_of_decision_0060() -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS + 3, seed=3)
    rows = _rows(data)
    index = FEATURE_LOOKBACK_BARS + 1
    assert bool(rows.valid[index])
    entry = int(rows.entry_open_time_ms[index])
    by_ts = {bar.ts_ms: bar for bar in data.order_flow}
    last = by_ts[entry - 2 * HOUR]
    day = [by_ts[stamp] for stamp in range(entry - 2 * HOUR - 23 * HOUR, entry - HOUR, HOUR)]
    assert len(day) == 24
    buy = sum(bar.buy_notional for bar in day)
    sell = sum(bar.sell_notional for bar in day)
    trades = sum(bar.n_trades for bar in day)
    expected_1 = (last.buy_notional - last.sell_notional) / (last.buy_notional + last.sell_notional)
    expected_24 = (buy - sell) / (buy + sell)
    expected_size = ((last.buy_notional + last.sell_notional) / last.n_trades) / ((buy + sell) / trades)
    assert rows.column("taker_imb_1")[index] == pytest.approx(expected_1, abs=1e-12)
    assert rows.column("taker_imb_24")[index] == pytest.approx(expected_24, abs=1e-12)
    assert rows.column("trade_size_ratio_24")[index] == pytest.approx(expected_size, abs=1e-12)


def test_one_sided_hour_gives_the_bounds_of_the_imbalance() -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS + 3, seed=4)
    index = FEATURE_LOOKBACK_BARS + 1
    entry = int(data.candles[index].open_time_ms) + HOUR
    only_buy = _with_flow(data, entry - 2 * HOUR, OrderFlowBar(entry - 2 * HOUR, 3, 500.0, 0.0))
    only_sell = _with_flow(data, entry - 2 * HOUR, OrderFlowBar(entry - 2 * HOUR, 3, 0.0, 500.0))
    assert _rows(only_buy).column("taker_imb_1")[index] == 1.0
    assert _rows(only_sell).column("taker_imb_1")[index] == -1.0


@pytest.mark.parametrize("hours_back", [2, 10, 25], ids=["last_hour", "inside_day", "first_of_day"])
def test_hour_without_trades_has_no_imbalance_only_when_it_is_the_last_hour(hours_back: int) -> None:
    # Година без угод — рядок з нулями (дані, не прогалина). Знаменник 0 → NaN → рядок не рахується.
    data = _symbol(FEATURE_LOOKBACK_BARS + 3, seed=5)
    index = FEATURE_LOOKBACK_BARS + 1
    entry = int(data.candles[index].open_time_ms) + HOUR
    stamp = entry - hours_back * HOUR
    quiet = _rows(_with_flow(data, stamp, OrderFlowBar(stamp, 0, 0.0, 0.0)))
    if hours_back == 2:
        assert not bool(quiet.valid[index])
        assert np.isnan(quiet.values[index]).all()
    else:
        assert bool(quiet.valid[index])


def test_day_without_trades_drops_the_row() -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS + 3, seed=6)
    index = FEATURE_LOOKBACK_BARS + 1
    entry = int(data.candles[index].open_time_ms) + HOUR
    for stamp in range(entry - 25 * HOUR, entry - HOUR, HOUR):
        data = _with_flow(data, stamp, OrderFlowBar(stamp, 0, 0.0, 0.0))
    assert not bool(_rows(data).valid[index])


# --- look-ahead ---


def test_lookahead_order_flow_ignores_the_hour_closing_at_decision_and_after() -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS + 6, seed=7)
    index = FEATURE_LOOKBACK_BARS + 1
    entry = int(data.candles[index].open_time_ms) + HOUR
    base = _rows(data)
    assert bool(base.valid[index])
    for stamp in (entry - HOUR, entry, entry + HOUR, entry + 3 * HOUR):
        mutated = _with_flow(data, stamp, OrderFlowBar(stamp, 99_999, 9.0e9, 1.0))
        assert np.array_equal(base.values[index], _rows(mutated).values[index]), stamp
    # Остання година, яку рішення вже бачить (закрилась у `T − 1h`), фічу змінює.
    known = entry - 2 * HOUR
    changed = _rows(_with_flow(data, known, OrderFlowBar(known, 1, 9.0e9, 1.0)))
    for name in ORDER_FLOW_COLUMNS:
        assert changed.column(name)[index] != base.column(name)[index], name
    # Година за межею 24-годинного вікна — ні.
    old = entry - 26 * HOUR
    assert np.array_equal(
        base.values[index], _rows(_with_flow(data, old, OrderFlowBar(old, 1, 9.0e9, 1.0))).values[index]
    )


# --- прогалини ---


@pytest.mark.parametrize(
    ("hours_back", "blocked"),
    [(1, False), (2, True), (25, True), (26, False)],
    ids=["closing_at_t", "last_read", "first_read", "before_window"],
)
def test_missing_order_flow_hour_blocks_only_the_rows_that_read_it(hours_back: int, blocked: bool) -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS + 3, seed=8)
    index = FEATURE_LOOKBACK_BARS + 1
    entry = int(data.candles[index].open_time_ms) + HOUR
    stamp = entry - hours_back * HOUR
    missing = _rows(_with_flow(data, stamp, None))
    explicit = _rows(replace(data, gaps={SOURCE_ORDER_FLOW: (GapRange(stamp, stamp + HOUR),)}))
    for rows in (missing, explicit):
        assert bool(rows.valid[index]) is not blocked
    # Без увімкненого джерела прогалина потоку ордерів рядок не відкидає.
    assert bool(_rows(_with_flow(data, stamp, None), sources=_PRESENT - {SOURCE_ORDER_FLOW}).valid[index])


def test_coverage_enables_order_flow_only_where_the_series_covers_train() -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS + 30, seed=9)
    start, end = 0, (FEATURE_LOOKBACK_BARS + 30) * HOUR
    assert SOURCE_ORDER_FLOW in sources_covering({SYMBOL: data}, start_ms=start, end_ms=end)
    rows = compute_features({SYMBOL: data}, coverage_start_ms=start, coverage_end_ms=end)
    assert set(ORDER_FLOW_COLUMNS) <= set(rows.columns)
    # Інший символ без ряду потоку ордерів вимикає джерело для всіх.
    other = replace(_symbol(FEATURE_LOOKBACK_BARS + 30, seed=10), order_flow=())
    both = {SYMBOL: data, OTHER: other}
    assert SOURCE_ORDER_FLOW not in sources_covering(both, start_ms=start, end_ms=end)
    covered = sources_covering(both, start_ms=start, end_ms=end)
    plain = compute_features(both, coverage_start_ms=start, coverage_end_ms=end).columns
    assert plain == feature_columns(covered)
    assert set(PRICE_COLUMNS) <= set(plain)
    assert not set(ORDER_FLOW_COLUMNS) & set(plain)
    # Прогалина в train теж вимикає.
    holed = _with_flow(data, 40 * HOUR, None)
    assert SOURCE_ORDER_FLOW not in sources_covering({SYMBOL: holed}, start_ms=start, end_ms=end)


@pytest.mark.parametrize(
    "bar",
    [
        OrderFlowBar(HOUR + 1, 1, 1.0, 1.0),
        OrderFlowBar(HOUR, -1, 1.0, 1.0),
        OrderFlowBar(HOUR, 1, -1.0, 1.0),
        OrderFlowBar(HOUR, 0, 5.0, 0.0),
        OrderFlowBar(HOUR, 1, math.inf, 1.0),
    ],
    ids=["unaligned", "negative_trades", "negative_notional", "notional_without_trades", "infinite"],
)
def test_invalid_order_flow_hour_is_rejected(bar: OrderFlowBar) -> None:
    data = replace(_symbol(FEATURE_LOOKBACK_BARS, seed=11), order_flow=(bar,))
    with pytest.raises(ValueError, match="order_flow"):
        _rows(data)


def test_duplicate_order_flow_hour_is_rejected() -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS, seed=12)
    with pytest.raises(ValueError, match="order_flow"):
        _rows(replace(data, order_flow=(*data.order_flow, data.order_flow[0])))


# --- parity буфера й офлайну ---


def test_parity_rolling_buffer_matches_offline_with_order_flow() -> None:
    # Як у live: година потоку ордерів спершу приходить неповною (колектор ще пише), остаточна — після рішення.
    data = _symbol(FEATURE_LOOKBACK_BARS + 40, seed=13)
    lost = (FEATURE_LOOKBACK_BARS + 5) * HOUR
    data = _with_flow(data, lost, None)
    explicit = (FEATURE_LOOKBACK_BARS + 20) * HOUR
    data = replace(data, gaps={SOURCE_ORDER_FLOW: (GapRange(explicit, explicit + HOUR),)})
    offline = _rows(data)
    finals = {bar.ts_ms: bar for bar in data.order_flow}
    funding = {point.ts_ms: point for point in data.funding}
    oi = {point.ts_ms: point for point in data.open_interest}

    buffer = FeatureBuffer(SYMBOL, enabled_sources=_PRESENT)
    buffer.set_gaps(SOURCE_ORDER_FLOW, data.gaps[SOURCE_ORDER_FLOW])
    seen_valid = seen_invalid = False
    for index, candle in enumerate(data.candles):
        opened = candle.open_time_ms
        if opened in finals:
            buffer.upsert_order_flow(OrderFlowBar(opened, 1, 7.0e9, 1.0))
        buffer.upsert_candle(candle)
        if opened in funding:
            buffer.upsert_funding(funding[opened])
        if index >= FEATURE_LOOKBACK_BARS - 1:
            live = buffer.latest()
            assert int(live.entry_open_time_ms[0]) == int(offline.entry_open_time_ms[index])
            assert bool(live.valid[0]) is bool(offline.valid[index]), index
            np.testing.assert_allclose(live.values[0], offline.values[index], atol=1e-9, rtol=0.0, equal_nan=True)
            seen_valid = seen_valid or bool(live.valid[0])
            seen_invalid = seen_invalid or not bool(live.valid[0])
        if opened in finals:
            buffer.upsert_order_flow(finals[opened])
        if opened in oi:
            buffer.upsert_open_interest(oi[opened])
    assert seen_valid
    assert seen_invalid


def test_buffer_trims_order_flow_older_than_the_window() -> None:
    data = _symbol(FEATURE_LOOKBACK_BARS + 10, seed=14)
    buffer = FeatureBuffer(SYMBOL, enabled_sources=_PRESENT)
    for bar in data.order_flow:
        buffer.upsert_order_flow(bar)
    for candle in data.candles:
        buffer.upsert_candle(candle)
    snapshot = buffer.snapshot()
    assert len(snapshot.order_flow) == FEATURE_LOOKBACK_BARS
    assert snapshot.order_flow[0].ts_ms == snapshot.candles[0].open_time_ms


# --- лише дослідження: допуск, артефакт, live ---


def test_research_only_columns_are_refused_for_trading() -> None:
    columns = feature_columns(_WITH_OF)
    assert research_only_columns(columns) == ORDER_FLOW_COLUMNS
    assert research_only_columns(feature_columns(DERIVATIVE_SOURCES)) == ()
    with pytest.raises(ResearchOnlyFeatures, match="0060"):
        require_tradable_columns(columns)
    require_tradable_columns(feature_columns(DERIVATIVE_SOURCES))
    assert issubclass(ResearchOnlyFeatures, ValueError)


# --- вибір двох колонок за кореляцією (рішення власника 2026-12-22) ---


def _choice_rows(values: np.ndarray, *, valid: np.ndarray | None = None) -> FeatureRows:
    columns = feature_columns(DERIVATIVE_SOURCES)
    count = values.shape[0]
    full = np.zeros((count, len(columns)), dtype=np.float64)
    for position, name in enumerate(PRICE_COLUMNS):
        full[:, columns.index(name)] = values[:, position]
    return FeatureRows(
        columns=columns,
        schema_hash=feature_schema_hash(columns),
        preprocessing_version=PREPROCESSING_VERSION,
        symbol=(SYMBOL,) * count,
        entry_open_time_ms=np.arange(count, dtype=np.int64) * HOUR,
        features_open_time_ms=np.arange(count, dtype=np.int64) * HOUR,
        values=full,
        valid=np.ones(count, dtype=np.bool_) if valid is None else valid,
    )


def test_selection_drops_the_more_redundant_column_of_the_most_correlated_pair() -> None:
    rng = np.random.default_rng(15)
    count = 4_000
    base = rng.normal(size=(count, len(PRICE_COLUMNS)))
    a, b, c = PRICE_COLUMNS.index("atr_pct"), PRICE_COLUMNS.index("ret_std_24"), PRICE_COLUMNS.index("hl_range")
    d, e = PRICE_COLUMNS.index("dist_ema_20"), PRICE_COLUMNS.index("ema_spread_atr")
    # x, y незалежні: atr_pct = x + 0.3·y, ret_std_24 = x, hl_range = y. Найсильніша пара — atr_pct ~ ret_std_24
    # (≈ 0.96); atr_pct ще й корелює з hl_range (≈ 0.29), а ret_std_24 — ні, тож іде atr_pct. Після нього найсильніша
    # пара — dist_ema_20 ~ ema_spread_atr (≈ 0.89).
    x, y = rng.normal(size=count), rng.normal(size=count)
    base[:, a] = x + 0.3 * y
    base[:, b] = x
    base[:, c] = y
    base[:, e] = base[:, d] + 0.5 * rng.normal(size=count)
    choice = select_replaced_price_columns(_choice_rows(base))
    assert choice.dropped[0] == "atr_pct"
    assert choice.dropped[1] in {"dist_ema_20", "ema_spread_atr"}
    assert choice.n_rows == count
    assert choice.pairs[0][:2] == ("atr_pct", "ret_std_24")
    assert choice.pairs[1][:2] == ("dist_ema_20", "ema_spread_atr")
    assert abs(choice.pairs[0][2]) > abs(choice.pairs[1][2]) > 0.85


def test_selection_reads_only_valid_rows_and_no_labels() -> None:
    rng = np.random.default_rng(16)
    count = 3_000
    base = rng.normal(size=(count, len(PRICE_COLUMNS)))
    a, b = PRICE_COLUMNS.index("log_ret_1"), PRICE_COLUMNS.index("body_ratio")
    base[:, b] = base[:, a] + 0.1 * rng.normal(size=count)
    valid = np.ones(count, dtype=np.bool_)
    # Невалідні рядки зі «шумом» не впливають на вибір.
    valid[:500] = False
    base[:500, :] = rng.normal(size=(500, len(PRICE_COLUMNS))) * 1e6
    choice = select_replaced_price_columns(_choice_rows(base, valid=valid))
    assert set(choice.pairs[0][:2]) == {"log_ret_1", "body_ratio"}
    assert choice.n_rows == count - 500
    # Детермінованість: той самий вхід — той самий вибір.
    assert select_replaced_price_columns(_choice_rows(base, valid=valid)) == choice


def test_selection_refuses_too_few_rows() -> None:
    with pytest.raises(ValueError, match="рядків"):
        select_replaced_price_columns(_choice_rows(np.ones((1, len(PRICE_COLUMNS)))))


# --- завантаження з БД ---


def _flow_row(open_time_ms: int, *, n_trades: int = 4, rpi: int = 0, symbol: str = SYMBOL) -> dict[str, object]:
    notional = Decimal("125.5") if n_trades else Decimal(0)
    return {
        "exchange": "bybit",
        "symbol": symbol,
        "open_time_ms": open_time_ms,
        "n_trades": n_trades,
        "rpi_n_trades": rpi,
        "buy_qty": Decimal("1.5") if n_trades else Decimal(0),
        "sell_qty": Decimal("0.5") if n_trades else Decimal(0),
        "buy_notional": notional,
        "sell_notional": notional / 2,
        "max_trade_notional": notional / 4,
        "source": "archive",
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_load_order_flow_reads_the_window_without_rpi_hours(conn: AsyncConnection) -> None:
    start = 1_000 * HOUR
    end = start + 6 * HOUR
    await conn.execute(
        insert(OrderFlowHourly),
        [
            _flow_row(start - HOUR),
            _flow_row(start),
            _flow_row(start + HOUR, n_trades=0),
            _flow_row(start + 2 * HOUR, rpi=1),
            _flow_row(start + 3 * HOUR, symbol=OTHER),
            _flow_row(end),
        ],
    )
    detected = 2_000 * HOUR
    await conn.execute(
        insert(DataGap),
        [
            {
                "source": "order_flow",
                "exchange": "bybit",
                "symbol": SYMBOL,
                "timeframe": "1h",
                "from_ms": start + 3 * HOUR,
                "to_ms": start + 4 * HOUR,
                "detected_at_ms": detected,
                "resolved_at_ms": None,
            },
            {
                "source": "order_flow",
                "exchange": "bybit",
                "symbol": SYMBOL,
                "timeframe": "1h",
                "from_ms": start + 4 * HOUR,
                "to_ms": start + 5 * HOUR,
                "detected_at_ms": detected,
                "resolved_at_ms": detected + 1,
            },
        ],
    )
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    async with sessions() as session, session.begin():
        bars, gaps = await load_order_flow(session, exchange="bybit", symbol=SYMBOL, start_ms=start, end_ms=end)
    # Поза вікном, чужий символ і година з RPI не читаються; година без угод — дані з нулями.
    assert bars == (
        OrderFlowBar(start, 4, 125.5, 62.75),
        OrderFlowBar(start + HOUR, 0, 0.0, 0.0),
    )
    assert gaps == (GapRange(start + 3 * HOUR, start + 4 * HOUR),)


def _candle_row(
    open_time_ms: int, volume: str, *, symbol: str = SYMBOL, timeframe: str = "1h", exchange: str = "bybit"
) -> dict[str, object]:
    price = Decimal(100)
    return {
        "exchange": exchange,
        "symbol": symbol,
        "timeframe": timeframe,
        "open_time_ms": open_time_ms,
        "open": price,
        "high": price,
        "low": price,
        "close": price,
        "volume": Decimal(volume),
    }


def _gap_row(from_ms: int, to_ms: int, *, source: str = "order_flow", resolved: bool = False) -> dict[str, object]:
    return {
        "source": source,
        "exchange": "bybit",
        "symbol": SYMBOL,
        "timeframe": "1h",
        "from_ms": from_ms,
        "to_ms": to_ms,
        "detected_at_ms": 1,
        "resolved_at_ms": 2 if resolved else None,
    }


_MISMATCH = 1_002 * HOUR


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("volume", "gaps", "refused"),
    [
        ("2", [], False),
        ("2.00000001", [], True),
        ("1.99999999", [], True),
        ("0", [], True),
        ("2.5", [_gap_row(_MISMATCH, _MISMATCH + HOUR)], False),
        ("2.5", [_gap_row(_MISMATCH - 5 * HOUR, _MISMATCH + 5 * HOUR)], False),
        ("2.5", [_gap_row(_MISMATCH, _MISMATCH + HOUR, resolved=True)], True),
        ("2.5", [_gap_row(_MISMATCH - HOUR, _MISMATCH), _gap_row(_MISMATCH + HOUR, _MISMATCH + 2 * HOUR)], True),
        ("2.5", [_gap_row(_MISMATCH, _MISMATCH + HOUR, source="candles")], True),
    ],
    ids=[
        "equal",
        "more-in-candle",
        "less-in-candle",
        "empty-candle",
        "open-gap",
        "inside-wide-gap",
        "resolved-gap",
        "only-neighbours",
        "other-source",
    ],
)
async def test_load_order_flow_refuses_a_mismatch_the_gaps_do_not_know(
    conn: AsyncConnection, volume: str, gaps: list[dict[str, object]], refused: bool
) -> None:
    """Година, де сума архіву ≠ `volume` свічки, без відкритої прогалини — не справна година, а стара звірка (T2.28)."""
    start, end = 1_000 * HOUR, 1_006 * HOUR
    hours = range(start, end, HOUR)
    await conn.execute(insert(OrderFlowHourly), [_flow_row(hour) for hour in hours])
    await conn.execute(insert(Candle), [_candle_row(hour, volume if hour == _MISMATCH else "2") for hour in hours])
    if gaps:
        await conn.execute(insert(DataGap), gaps)
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    async with sessions() as session, session.begin():
        if refused:
            with pytest.raises(OrderFlowGapsStale, match=str(_MISMATCH)) as stale:
                await load_order_flow(session, exchange="bybit", symbol=SYMBOL, start_ms=start, end_ms=end)
            assert SYMBOL in str(stale.value)
            return
        bars, _found = await load_order_flow(session, exchange="bybit", symbol=SYMBOL, start_ms=start, end_ms=end)
    assert [bar.ts_ms for bar in bars] == list(hours)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_load_order_flow_compares_only_its_own_hourly_candle_inside_the_window(conn: AsyncConnection) -> None:
    """Поза вікном, інший символ чи ТФ і година без свічки — не розбіжність (без свічки рядка фіч і так немає)."""
    start, end = 1_000 * HOUR, 1_004 * HOUR
    await conn.execute(insert(OrderFlowHourly), [_flow_row(hour) for hour in range(start - HOUR, end + HOUR, HOUR)])
    await conn.execute(
        insert(Candle),
        [
            _candle_row(start - HOUR, "9"),
            _candle_row(start, "2"),
            _candle_row(start, "9", timeframe="4h"),
            _candle_row(start, "9", symbol=OTHER),
            # Години start + 1h … start + 3h свічки не мають.
            _candle_row(end, "9"),
        ],
    )
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    async with sessions() as session, session.begin():
        bars, gaps = await load_order_flow(session, exchange="bybit", symbol=SYMBOL, start_ms=start, end_ms=end)
    assert [bar.ts_ms for bar in bars] == list(range(start, end, HOUR))
    assert gaps == ()
