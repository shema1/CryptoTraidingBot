"""Первинні правила з даних деривативів `funding_extreme` і `oi_flush` (рішення 0057, T2.24).

Обидва правила читають лише відоме на закриття `t-1`: funding — подія строго до `T`, OI — година, що закрилась до
`T − DERIVATIVE_LAG_MS`, ціна — закриті свічки до `T`. Перцентилі — з хвостового вікна символу, прогалина → без
сигналу. Параметри зафіксовано до прогону (план T2.24, затверджено власником 2026-12-09).
"""

from __future__ import annotations

import math
from decimal import Decimal

import pytest

from app.data.gaps import GapRange
from app.exchange.types import PositionSide
from app.ml.artifacts import ArtifactError, strategy_from_metadata
from app.ml.derivative_rules import (
    FUNDING_GRID_MS,
    FUNDING_HIGH_PCT,
    FUNDING_LOW_PCT,
    MIN_COVERAGE_PCT,
    MOVE_HIGH_PCT,
    OI_LOW_PCT,
    RULE_WINDOW_MS,
    DerivativeSeries,
    nearest_rank,
)
from app.ml.features import HOUR_MS, SOURCE_OPEN_INTEREST, CandleBar, SymbolData, TimedValue
from app.ml.strategy import (
    ALWAYS_FLAT,
    BREAKOUT,
    DERIVATIVE_CANDIDATES,
    DERIVATIVE_RUN_SPECS,
    EMA_CROSS,
    FUNDING_EXTREME,
    OI_FLUSH,
    PRIMARY_CANDIDATES,
    StrategySpec,
    SymbolHistory,
    primary_candidates,
    primary_side,
    primary_signals,
)
from app.ml.trade_sim import SimCandle
from app.ml.validation import H4_MS
from tests.risk.conftest import instrument

BTC = "BTC/USDT:USDT"
ETH = "ETH/USDT:USDT"
H4 = H4_MS
DAY = 24 * HOUR_MS
_LONG = PositionSide.LONG
_SHORT = PositionSide.SHORT


def _candle(open_time_ms: int, close: float) -> SimCandle:
    price = Decimal(str(round(close, 6)))
    return SimCandle(
        open_time_ms=open_time_ms,
        open=price,
        high=price + 1,
        low=price - 1,
        close=price,
    )


def _series(
    *,
    funding: dict[int, float] | None = None,
    open_interest: dict[int, float] | None = None,
    oi_gaps: tuple[GapRange, ...] = (),
    symbol: str = BTC,
) -> DerivativeSeries:
    rates = dict(sorted((funding or {}).items()))
    return DerivativeSeries(
        symbol=symbol,
        funding_times=tuple(rates),
        funding_rates=tuple(rates.values()),
        open_interest=dict(open_interest or {}),
        oi_gaps=oi_gaps,
    )


# ---------------------------------------------------------------- funding_extreme

# Виплата, від якої рахується сигнал: 290-а на сітці 8 год. Вікно [f − 90 діб, f) — рівно 270 виплат (k = 20…289).
_F_INDEX = 290
_F_TIME = _F_INDEX * FUNDING_GRID_MS
_F_ENTRY = _F_TIME + H4  # перша 4h-свічка строго після виплати


def _funding_rates(*, last: float, count: int = 300) -> dict[int, float]:
    """Помірні ставки навколо 0,01% з детермінованим шумом; виплата `_F_INDEX` — `last`."""
    rates = {k * FUNDING_GRID_MS: 0.0001 + 0.00004 * math.sin(k * 1.7) for k in range(count)}
    rates[_F_TIME] = last
    return rates


def _flat_candles(count: int = 600, *, step: int = H4) -> list[SimCandle]:
    return [_candle(index * step, 100.0) for index in range(count)]


def _funding_side(rates: dict[int, float], *, entry_ms: int = _F_ENTRY) -> PositionSide | None:
    candles = _flat_candles()
    return primary_side(FUNDING_EXTREME, candles, entry_ms // H4, bar_ms=H4, derivatives=_series(funding=rates))


def test_funding_extreme_shorts_a_positive_extreme_on_the_first_bar_after_the_payout() -> None:
    assert _funding_side(_funding_rates(last=0.003)) == _SHORT


def test_funding_extreme_longs_a_negative_extreme() -> None:
    assert _funding_side(_funding_rates(last=-0.003)) == _LONG


def test_funding_extreme_gives_one_candidate_per_payout() -> None:
    # Наступна 4h-свічка бачить ту саму виплату, але вже не першою.
    assert _funding_side(_funding_rates(last=0.003), entry_ms=_F_ENTRY + H4) is None


def test_funding_extreme_on_1h_bars_takes_the_first_hour_after_the_payout() -> None:
    candles = _flat_candles(2400, step=HOUR_MS)
    series = _series(funding=_funding_rates(last=0.003))
    entry = (_F_TIME + HOUR_MS) // HOUR_MS
    assert primary_side(FUNDING_EXTREME, candles, entry, bar_ms=HOUR_MS, derivatives=series) == _SHORT
    assert primary_side(FUNDING_EXTREME, candles, entry + 1, bar_ms=HOUR_MS, derivatives=series) is None


def test_funding_extreme_ignores_a_usual_rate() -> None:
    assert _funding_side(_funding_rates(last=0.0001)) is None


def test_funding_extreme_needs_the_sign_as_well_as_the_tail() -> None:
    # Усі ставки від'ємні: найбільша — у верхньому хвості, але не додатна; найменша — у нижньому, але й так LONG.
    rates = {k * FUNDING_GRID_MS: -0.0005 - 0.0001 * math.sin(k * 1.7) for k in range(300)}
    rates[_F_TIME] = -0.00001
    assert _funding_side(rates) is None


def _pinned_rates(*, last: float) -> dict[int, float]:
    """Спокійний funding Bybit: майже кожна виплата рівно 0,01%, зрідка трохи нижче; виплата `_F_INDEX` — `last`."""
    rates = {k * FUNDING_GRID_MS: (0.00008 if k % 30 == 0 else 0.0001) for k in range(300)}
    rates[_F_TIME] = last
    return rates


def test_funding_extreme_tail_is_strict_so_the_pinned_base_rate_is_not_extreme() -> None:
    # p95 вікна дорівнює базовій ставці: рівна їй виплата — звичайна, не крайність (рішення 0057, 2026-12-09).
    assert _funding_side(_pinned_rates(last=0.0001)) is None
    assert _funding_side(_pinned_rates(last=0.00011)) == _SHORT
    negative = {k * FUNDING_GRID_MS: (-0.00003 if k % 30 == 0 else -0.0001) for k in range(300)}
    negative[_F_TIME] = -0.0001
    assert _funding_side(negative) is None
    negative[_F_TIME] = -0.00011
    assert _funding_side(negative) == _LONG


def test_funding_extreme_does_not_see_a_payout_stamped_at_the_decision() -> None:
    # Виплата рівно о `T` у live ще може не бути в БД: правило бачить попередню.
    rates = _funding_rates(last=0.0001)
    rates[_F_ENTRY] = 0.01  # поза сіткою 8 год, але й не у вікні: вона в майбутньому для рішення `T`
    assert _funding_side(rates) is None


def test_funding_extreme_does_not_read_the_future() -> None:
    base = _funding_rates(last=0.003)
    future = dict(base)
    for stamp in list(future):
        if stamp >= _F_ENTRY:
            future[stamp] = -0.01
    future[_F_ENTRY] = -0.01
    candles = _flat_candles()
    changed = [*candles[: _F_ENTRY // H4], *(_candle(bar.open_time_ms, 50.0) for bar in candles[_F_ENTRY // H4 :])]
    index = _F_ENTRY // H4
    expected = primary_side(FUNDING_EXTREME, candles, index, bar_ms=H4, derivatives=_series(funding=base))
    seen = primary_side(FUNDING_EXTREME, changed, index, bar_ms=H4, derivatives=_series(funding=future))
    assert expected == seen == _SHORT


def test_funding_extreme_needs_ninety_percent_of_the_payouts() -> None:
    needed = math.ceil(MIN_COVERAGE_PCT * (RULE_WINDOW_MS // FUNDING_GRID_MS) / 100)
    assert needed == 243
    window = [k * FUNDING_GRID_MS for k in range(_F_INDEX - 270, _F_INDEX)]
    enough = _funding_rates(last=0.003)
    for stamp in window[: 270 - needed]:
        del enough[stamp]
    assert _funding_side(enough) == _SHORT
    short = dict(enough)
    del short[window[-1]]
    assert _funding_side(short) is None


def test_funding_extreme_refuses_a_payout_off_the_8h_grid() -> None:
    # Інший інтервал funding (наприклад 4 год) — виплата між вузлами сітки 8 год у вікні: сигналу немає.
    rates = _funding_rates(last=0.003)
    rates[(_F_INDEX - 10) * FUNDING_GRID_MS + 4 * HOUR_MS] = 0.0001
    assert _funding_side(rates) is None
    shifted = _funding_rates(last=0.0001)
    del shifted[_F_TIME]
    shifted[_F_TIME - 4 * HOUR_MS] = 0.003
    candles = _flat_candles()
    entry = _F_TIME // H4  # перша 4h-свічка після виплати о `_F_TIME − 4h`
    assert primary_side(FUNDING_EXTREME, candles, entry, bar_ms=H4, derivatives=_series(funding=shifted)) is None


def test_funding_extreme_without_history_gives_no_signal() -> None:
    assert _funding_side({_F_TIME: 0.01}) is None
    assert _funding_side({}) is None


# ---------------------------------------------------------------- oi_flush

_DAYS = 100
_ENTRY_OI = (_DAYS - 2) * DAY  # 4h-свічка входу; історії перед нею ~98 діб


# Спокійний ринок — одна хвиля з періодом 5 діб. Фази ціни й OI зсунуті на чверть періоду: r24 ∝ cos θ, а
# o24 ∝ −sin θ (θ = w·(X − 12h) + ψ). Тоді найнижчі 10% o24 (sin θ ≈ 1) припадають на |r24| ≈ 0, і в спокої умова
# `oi_flush` не виконується ніде: кандидат — лише там, де тест сам робить обвал. ψ ставить θ(T) = π/4: на рішенні
# `T` спокійні r24 і o24 — посередині своїх розподілів.
_WAVE = 2 * math.pi / (120 * HOUR_MS)
_PRICE_PHASE = -3 * math.pi / 4
_OI_PHASE = _WAVE * 2 * HOUR_MS + _PRICE_PHASE + math.pi / 2


def _calm_price(close_ms: int) -> float:
    return 100.0 * math.exp(0.02 * math.sin(_WAVE * close_ms + _PRICE_PHASE))


def _calm_oi(stamp: int) -> float:
    return 1_000_000.0 * math.exp(0.03 * math.sin(_WAVE * stamp + _OI_PHASE))


def _oi_market(
    *,
    crash_bars: int = 1,
    oi_crash_from_ms: int | None = None,
    price_factor: float = 0.8,
    oi_factor: float = 0.7,
) -> tuple[list[SimCandle], dict[int, float]]:
    """4h-свічки й годинний OI: спокій, а перед входом — різке падіння ціни й OI.

    `crash_bars` — скільки закритих 4h-свічок перед входом уже впали (ціна × `price_factor`). OI від
    `oi_crash_from_ms` (за замовчуванням — година `T − 3h`) — × `oi_factor`.
    """
    entry = _ENTRY_OI // H4
    candles: list[SimCandle] = []
    for index in range(_DAYS * 6):
        price = _calm_price((index + 1) * H4)
        if entry - crash_bars <= index < entry:
            price *= price_factor
        candles.append(_candle(index * H4, price))
    start = _ENTRY_OI - 3 * HOUR_MS if oi_crash_from_ms is None else oi_crash_from_ms
    oi: dict[int, float] = {}
    for hour in range(_DAYS * 24):
        stamp = hour * HOUR_MS
        value = _calm_oi(stamp)
        if start <= stamp < _ENTRY_OI:
            value *= oi_factor
        oi[stamp] = value
    return candles, oi


def _oi_side(
    candles: list[SimCandle],
    oi: dict[int, float],
    *,
    entry_ms: int = _ENTRY_OI,
    gaps: tuple[GapRange, ...] = (),
) -> PositionSide | None:
    return primary_side(
        OI_FLUSH, candles, entry_ms // H4, bar_ms=H4, derivatives=_series(open_interest=oi, oi_gaps=gaps)
    )


def test_oi_flush_longs_after_a_price_drop_with_open_interest_flushed() -> None:
    candles, oi = _oi_market()
    assert _oi_side(candles, oi) == _LONG


def test_oi_flush_shorts_after_a_price_rise_with_open_interest_flushed() -> None:
    candles, oi = _oi_market(price_factor=1.25)
    assert _oi_side(candles, oi) == _SHORT


def test_oi_flush_needs_open_interest_to_drop() -> None:
    candles, oi = _oi_market(oi_factor=1.0)
    assert _oi_side(candles, oi) is None


def test_oi_flush_needs_a_strong_move() -> None:
    candles, oi = _oi_market(price_factor=1.0)
    assert _oi_side(candles, oi) is None


def test_oi_flush_reads_open_interest_up_to_two_hours_before_the_decision() -> None:
    # Остання година OI, яку бачить рішення `T`, — `T − 2h` (закрилась у `T − 1h`, `DERIVATIVE_LAG_MS`).
    candles, oi = _oi_market(oi_crash_from_ms=_ENTRY_OI - HOUR_MS)
    assert _oi_side(candles, oi) is None
    candles, oi = _oi_market(oi_crash_from_ms=_ENTRY_OI - 2 * HOUR_MS)
    assert _oi_side(candles, oi) == _LONG


def test_oi_flush_does_not_read_the_future() -> None:
    candles, oi = _oi_market()
    entry = _ENTRY_OI // H4
    expected = _oi_side(candles, oi)
    future_oi = {stamp: (1.0 if stamp >= _ENTRY_OI - HOUR_MS else value) for stamp, value in oi.items()}
    future_candles = [*candles[:entry], *(_candle(bar.open_time_ms, 1000.0) for bar in candles[entry:])]
    assert _oi_side(future_candles, future_oi) == expected == _LONG
    assert _oi_side(candles[: entry + 1], oi) == _LONG


def test_oi_flush_gives_one_candidate_per_day() -> None:
    # Умова виконувалась і на попередній свічці рішення — у межах 24 год другого кандидата немає.
    candles, oi = _oi_market(crash_bars=2, oi_crash_from_ms=_ENTRY_OI - 7 * HOUR_MS)
    assert _oi_side(candles, oi, entry_ms=_ENTRY_OI - H4) == _LONG
    assert _oi_side(candles, oi) is None


def test_oi_flush_without_an_evaluable_day_before_gives_no_signal() -> None:
    # Свічки `T − 8h` немає: умову на `T − 4h` оцінити не можна (r24 читає її close) — fail-closed.
    candles, oi = _oi_market()
    entry = _ENTRY_OI // H4
    holed = [bar for index, bar in enumerate(candles) if index != entry - 2]
    assert primary_side(OI_FLUSH, holed, entry - 1, bar_ms=H4, derivatives=_series(open_interest=oi)) is None


def test_oi_flush_skips_a_gap_in_the_open_interest_it_reads() -> None:
    candles, oi = _oi_market()
    inside = (GapRange(_ENTRY_OI - 10 * HOUR_MS, _ENTRY_OI - 9 * HOUR_MS),)
    assert _oi_side(candles, oi, gaps=inside) is None
    missing = dict(oi)
    del missing[_ENTRY_OI - 12 * HOUR_MS]
    assert _oi_side(candles, missing) is None
    # Дірка поза годинами, які читає рішення (і поза 10% вибірки перцентилів), сигналу не заважає.
    outside = (GapRange(_ENTRY_OI - 40 * DAY, _ENTRY_OI - 40 * DAY + HOUR_MS),)
    assert _oi_side(candles, oi, gaps=outside) == _LONG


def _young_side(days: int) -> PositionSide | None:
    candles, oi = _oi_market()
    cut = _ENTRY_OI - days * DAY
    young_candles = [bar for bar in candles if bar.open_time_ms >= cut]
    young_oi = {stamp: value for stamp, value in oi.items() if stamp >= cut}
    entry = next(index for index, bar in enumerate(young_candles) if bar.open_time_ms == _ENTRY_OI)
    return primary_side(OI_FLUSH, young_candles, entry, bar_ms=H4, derivatives=_series(open_interest=young_oi))


def test_oi_flush_needs_ninety_percent_of_ninety_days_of_history() -> None:
    # 540 вибірок за 90 діб, потрібно 486. Вибірка `X` читає свічку `X − 28h` і OI з `X − 26h`:
    # з 83 діб історії валідних (1992 − 28) / 4 = 491, з 80 діб — 473.
    assert _young_side(83) == _LONG
    assert _young_side(80) is None


def test_oi_flush_tolerates_up_to_ten_percent_of_missing_samples() -> None:
    candles, oi = _oi_market()
    # 540 вибірок за 90 діб; дірка OI на 5 діб псує ~5,5% із них — сигнал лишається.
    holed = {stamp: value for stamp, value in oi.items() if not (_ENTRY_OI - 60 * DAY <= stamp < _ENTRY_OI - 55 * DAY)}
    assert _oi_side(candles, holed) == _LONG
    # Дірка на 15 діб — понад 10%: сигналу немає.
    holed = {stamp: value for stamp, value in oi.items() if not (_ENTRY_OI - 60 * DAY <= stamp < _ENTRY_OI - 45 * DAY)}
    assert _oi_side(candles, holed) is None


# ---------------------------------------------------------------- каталог, паритет, відмови


def test_nearest_rank_percentile() -> None:
    values = sorted(float(value) for value in range(1, 21))
    assert nearest_rank(values, 5) == 1.0
    assert nearest_rank(values, 10) == 2.0
    assert nearest_rank(values, 90) == 18.0
    assert nearest_rank(values, 95) == 19.0
    assert nearest_rank(values, 100) == 20.0
    with pytest.raises(ValueError, match="порожньої"):
        nearest_rank([], 50)
    with pytest.raises(ValueError, match="від 1 до 100"):
        nearest_rank(values, 0)


def test_rule_parameters_are_fixed_in_the_catalog() -> None:
    assert (FUNDING_HIGH_PCT, FUNDING_LOW_PCT, OI_LOW_PCT, MOVE_HIGH_PCT, MIN_COVERAGE_PCT) == (95, 5, 10, 90, 90)
    assert RULE_WINDOW_MS == 90 * DAY
    assert DERIVATIVE_CANDIDATES == (FUNDING_EXTREME, OI_FLUSH)
    # `oi_flush` у прогін не йде: сигналів на фолд менше за мінімум угод G1 (рішення 0057, 2026-12-09).
    assert DERIVATIVE_RUN_SPECS == (ALWAYS_FLAT, FUNDING_EXTREME)
    assert FUNDING_EXTREME.metadata() == {
        "name": "funding_extreme",
        "params": {
            "window_days": 90,
            "high_pct": 95,
            "low_pct": 5,
            "tail": "strict",
            "min_coverage_pct": 90,
            "funding_grid_hours": 8,
        },
    }
    assert OI_FLUSH.metadata() == {
        "name": "oi_flush",
        "params": {
            "window_days": 90,
            "oi_low_pct": 10,
            "move_high_pct": 90,
            "span_hours": 24,
            "cooldown_hours": 24,
            "min_coverage_pct": 90,
        },
    }
    assert FUNDING_EXTREME.trial_params()["role"] == "candidate"
    with pytest.raises(ValueError, match="деривативів"):
        StrategySpec(name="funding_extreme", lookback=24)
    with pytest.raises(ValueError, match="деривативів"):
        StrategySpec(name="oi_flush", fast=2, slow=3)


def test_derivative_rules_need_derivative_series() -> None:
    candles = _flat_candles()
    for spec in DERIVATIVE_CANDIDATES:
        with pytest.raises(ValueError, match="деривативів"):
            primary_side(spec, candles, 300, bar_ms=H4)
    with pytest.raises(ValueError, match="DerivativeSeries"):
        primary_side(FUNDING_EXTREME, candles, 300, bar_ms=H4, derivatives={"funding": ()})  # type: ignore[arg-type]
    # Наявні правила ряди деривативів не читають: результат той самий.
    series = _series(funding=_funding_rates(last=0.003))
    for spec in PRIMARY_CANDIDATES:
        assert primary_side(spec, candles, 300, bar_ms=H4) == primary_side(
            spec, candles, 300, bar_ms=H4, derivatives=series
        )


def test_primary_signals_and_candidates_match_primary_side_for_derivative_rules() -> None:
    candles, oi = _oi_market(crash_bars=2, oi_crash_from_ms=_ENTRY_OI - 7 * HOUR_MS)
    rates = _funding_rates(last=0.003)
    series = _series(funding=rates, open_interest=oi)
    horizon = 12
    for spec in DERIVATIVE_CANDIDATES:
        expected = [
            (index, side)
            for index in range(1, len(candles) - horizon)
            if (side := primary_side(spec, candles, index, bar_ms=H4, derivatives=series)) is not None
        ]
        assert expected, spec.name
        signals = primary_signals(spec, candles, horizon_bars=horizon, bar_ms=H4, derivatives=series)
        assert [(signal.entry_index, signal.side) for signal in signals] == expected
        found = primary_candidates(spec, candles, symbol=BTC, bar_ms=H4, derivatives=series)
        assert [(item.entry_index, item.side) for item in found][: len(expected)] == expected


def test_derivative_series_from_symbol_data() -> None:
    data = SymbolData(
        candles=(CandleBar(0, 1.0, 1.0, 1.0, 1.0, 1.0),),
        open_interest=(TimedValue(0, 5.0), TimedValue(HOUR_MS, 6.0)),
        funding=(TimedValue(0, 0.0001), TimedValue(FUNDING_GRID_MS, -0.0002)),
        gaps={SOURCE_OPEN_INTEREST: (GapRange(2 * HOUR_MS, 3 * HOUR_MS),)},
    )
    series = DerivativeSeries.from_symbol_data(BTC, data)
    assert series.symbol == BTC
    assert series.funding_times == (0, FUNDING_GRID_MS)
    assert series.funding_rates == (0.0001, -0.0002)
    assert dict(series.open_interest) == {0: 5.0, HOUR_MS: 6.0}
    assert series.oi_gaps == (GapRange(2 * HOUR_MS, 3 * HOUR_MS),)


def test_derivative_series_validates_its_rows() -> None:
    with pytest.raises(ValueError, match="зростати"):
        DerivativeSeries(symbol=BTC, funding_times=(10, 5), funding_rates=(0.1, 0.2), open_interest={}, oi_gaps=())
    with pytest.raises(ValueError, match="довжини"):
        DerivativeSeries(symbol=BTC, funding_times=(5,), funding_rates=(), open_interest={}, oi_gaps=())
    with pytest.raises(ValueError, match="скінченн"):
        DerivativeSeries(symbol=BTC, funding_times=(5,), funding_rates=(math.nan,), open_interest={}, oi_gaps=())
    with pytest.raises(ValueError, match="вирівнян"):
        DerivativeSeries(symbol=BTC, funding_times=(), funding_rates=(), open_interest={1: 5.0}, oi_gaps=())
    with pytest.raises(ValueError, match="скінченн"):
        DerivativeSeries(symbol=BTC, funding_times=(), funding_rates=(), open_interest={0: -1.0}, oi_gaps=())
    with pytest.raises(ValueError, match="symbol"):
        DerivativeSeries(symbol="", funding_times=(), funding_rates=(), open_interest={}, oi_gaps=())


def test_symbol_history_takes_derivatives_of_its_own_symbol() -> None:
    candles = tuple(_flat_candles(10))
    own = SymbolHistory(symbol=BTC, candles=candles, instrument=instrument(), bar_ms=H4, derivatives=_series())
    assert own.derivatives is not None
    with pytest.raises(ValueError, match="іншого символу"):
        SymbolHistory(symbol=BTC, candles=candles, instrument=instrument(), bar_ms=H4, derivatives=_series(symbol=ETH))


def test_live_and_artifacts_refuse_derivative_rules() -> None:
    # Бот бере правило з артефакту через `strategy_from_metadata`: правила деривативів туди не проходять (рішення 0057).
    for spec in DERIVATIVE_CANDIDATES:
        with pytest.raises(ArtifactError):
            strategy_from_metadata(spec.metadata())
        with pytest.raises(ArtifactError):
            strategy_from_metadata({"name": spec.name, "params": {}})
    assert strategy_from_metadata(EMA_CROSS.metadata()) == EMA_CROSS
    assert strategy_from_metadata(BREAKOUT.metadata()) == BREAKOUT


def test_select_primary_never_picks_a_derivative_rule() -> None:
    # Вибір правила деривативів — окремий крок (T2.24, частина 2): `select_primary` бере лише `PRIMARY_CANDIDATES`.
    assert not set(DERIVATIVE_CANDIDATES) & set(PRIMARY_CANDIDATES)
