"""Вибір колонок, що поступаються потоку ордерів (T2.27, `python -m app.ml.order_flow_columns`)."""

from __future__ import annotations

import ast
import datetime as dt
import json
import math
import re
from decimal import Decimal
from pathlib import Path

import numpy as np
import pytest
from pydantic import SecretStr
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncConnection, async_sessionmaker

from app.core.config import DEFAULT_RESEARCH_SYMBOLS, H1_MS, Settings
from app.data.gaps import GapRange
from app.data.models import Candle, DataGap, OrderFlowHourly
from app.ml import order_flow_columns
from app.ml.features import (
    DERIVATIVE_SOURCES,
    EMA_FAST,
    FEATURE_LOOKBACK_BARS,
    FEATURE_LOOKBACK_MS,
    ORDER_FLOW_BARS,
    ORDER_FLOW_REPLACED_PRICE_COLUMNS,
    PRICE_COLUMNS,
    SOURCE_ORDER_FLOW,
    CandleBar,
    OrderFlowGapsStale,
    SymbolData,
    compute_features,
    feature_columns,
)
from app.ml.models import ExperimentTrial
from app.ml.order_flow_columns import (
    DEFAULT_EXPERIMENTS,
    EXIT_NOT_COVERED,
    ChoiceDataError,
    CoverageReport,
    _print_coverage,
    build_coverage,
    choose_from_series,
    common_train_window,
    load_series,
    load_splits,
    render_coverage,
)
from app.ml.research import EXIT_ORDER_FLOW_REFUSED
from app.ml.research_cycle import ORDER_FLOW_CHOICE_SYMBOLS, ORDER_FLOW_CHOICE_WINDOW_MS
from app.ml.validation import (
    H4_MS,
    OrderFlowCoverage,
    OrderFlowFoldRows,
    build_split,
    create_experiment,
    train_coverage_ms,
)
from tests.ml.test_direct_model import _two_folds
from tests.ml.test_meta import BTC

HOUR = H1_MS
DAY = 24 * HOUR
SYMBOL = "BTC/USDT:USDT"
OTHER = "ETH/USDT:USDT"
DECISION = Path(__file__).resolve().parents[4] / "docs" / "decisions" / "0060-order-flow-research.md"


def _split(days: int, trades: int):  # type: ignore[no-untyped-def]
    return build_split(
        data_from_ms=0,
        data_to_ms=days * DAY,
        horizon_bars=24,
        count_trades=lambda start, end: trades * max(1, (end - start) // (30 * DAY)),
    )


def _candles(n: int, *, seed: int) -> tuple[CandleBar, ...]:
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


def test_defaults_are_the_lines_of_decision_0060() -> None:
    assert DEFAULT_EXPERIMENTS == ("exp-0005", "exp-0010")


def test_the_constant_is_the_choice_recorded_in_decision_0060() -> None:
    recorded = re.findall(r"`ORDER_FLOW_REPLACED_PRICE_COLUMNS = (\([^)]*\))`", DECISION.read_text(encoding="utf-8"))
    # Рядок вибору в рішенні один: друга версія без нового рішення — прихований перебір.
    assert len(recorded) == 1
    assert ast.literal_eval(recorded[0]) == ORDER_FLOW_REPLACED_PRICE_COLUMNS
    columns = feature_columns({*DERIVATIVE_SOURCES, SOURCE_ORDER_FLOW})
    assert len(columns) == 30
    assert not set(ORDER_FLOW_REPLACED_PRICE_COLUMNS) & set(columns)
    assert {"dist_ema_20", "ret_std_24"} <= set(columns)


def test_the_recorded_choice_window_and_symbols_match_decision_0060_and_the_split() -> None:
    """Вікно й символи вибору — ті, що дає розбивка варіанта B на запечатаному відрізку, і ті, що записані в рішенні."""

    def ms(*parts: int) -> int:
        return int(dt.datetime(*parts, tzinfo=dt.UTC).timestamp()) * 1000  # type: ignore[arg-type,misc]

    split = build_split(
        data_from_ms=ms(2021, 10, 15),
        data_to_ms=ms(2026, 11, 6, 8),
        horizon_bars=48,
        # На 4h угод мало: кожен тест подовжується до 180 діб, як у звітах обох ліній. Train першого фолду не залежить.
        count_trades=lambda _start, _end: 0,
        bar_ms=H4_MS,
    )
    assert (split.holdout_from_ms, split.holdout_to_ms) == (ms(2025, 11, 1, 16), ms(2026, 11, 6, 8))
    assert len(split.folds) == 6
    assert train_coverage_ms(split, split.folds[0].index) == ORDER_FLOW_CHOICE_WINDOW_MS
    assert (ms(2021, 10, 15), ms(2022, 10, 7)) == ORDER_FLOW_CHOICE_WINDOW_MS
    assert "2021-10-15 00:00 … 2022-10-07 00:00 UTC" in DECISION.read_text(encoding="utf-8")
    assert set(ORDER_FLOW_CHOICE_SYMBOLS) == set(DEFAULT_RESEARCH_SYMBOLS)
    # Перша доба train — у train кожного фолду: прогалина потоку ордерів у ній вимикає джерело всюди (`not_covered`).
    assert {fold.train_start_ms for fold in split.folds} == {ms(2021, 10, 15)}


def test_distance_to_ema_and_ema_slope_are_the_same_feature() -> None:
    """Крок 1 вибору — точна нічия: обидві колонки пропорційні `close - ema_prev`, тож яку прибрано, неважливо."""
    rows = compute_features(
        {SYMBOL: SymbolData(candles=_candles(FEATURE_LOOKBACK_BARS + 50, seed=5))}, enabled_sources=frozenset()
    )
    distance, slope = rows.column("dist_ema_20")[rows.valid], rows.column("ema20_slope")[rows.valid]
    alpha = 2.0 / (EMA_FAST + 1)
    assert distance.size == 51
    np.testing.assert_allclose(slope, distance * alpha / (1.0 - alpha), rtol=0.0, atol=1e-12)


def test_common_window_is_the_intersection_of_first_fold_trains() -> None:
    longer, shorter = _split(900, 40), _split(800, 40)
    window = common_train_window([longer, shorter])
    first = [train_coverage_ms(split, split.folds[0].index) for split in (longer, shorter)]
    assert window == (max(item[0] for item in first), min(item[1] for item in first))
    assert window[0] < window[1]
    with pytest.raises(ChoiceDataError):
        common_train_window([])


def test_choice_reads_only_rows_with_entry_inside_the_window() -> None:
    count = FEATURE_LOOKBACK_BARS + 400
    series = {SYMBOL: SymbolData(candles=_candles(count, seed=1)), OTHER: SymbolData(candles=_candles(count, seed=2))}
    start = (FEATURE_LOOKBACK_BARS + 50) * HOUR
    end = start + 200 * HOUR
    choice = choose_from_series(series, start_ms=start, end_ms=end)
    # Два символи, рядки з входом у [start, end): 200 годин кожен.
    assert choice.n_rows == 400
    assert len(choice.dropped) == 2
    assert set(choice.dropped) <= set(PRICE_COLUMNS)
    # Свічки після вікна вибору не змінюють (тест і hold-out не читаються).
    cut = {
        key: SymbolData(candles=tuple(b for b in data.candles if b.open_time_ms < end)) for key, data in series.items()
    }
    assert choose_from_series(cut, start_ms=start, end_ms=end) == choice


@pytest.mark.integration
@pytest.mark.asyncio
async def test_missing_experiment_is_refused(conn: AsyncConnection) -> None:
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    async with sessions() as session:
        with pytest.raises(ChoiceDataError, match="exp-9999"):
            await load_splits(session, ["exp-9999"])


def _candle_row(open_time_ms: int, symbol: str = SYMBOL) -> dict[str, object]:
    return {
        "exchange": "bybit",
        "symbol": symbol,
        "timeframe": "1h",
        "open_time_ms": open_time_ms,
        "open": Decimal("100"),
        "high": Decimal("101"),
        "low": Decimal("99"),
        "close": Decimal("100.5"),
        "volume": Decimal("3"),
        "turnover": Decimal("300"),
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_load_series_reads_candles_only_up_to_the_window_end(conn: AsyncConnection) -> None:
    start = FEATURE_LOOKBACK_MS + 10 * HOUR
    end = start + 5 * HOUR
    stamps = [start - FEATURE_LOOKBACK_MS - HOUR, start - FEATURE_LOOKBACK_MS, start, end - HOUR, end, end + HOUR]
    await conn.execute(insert(Candle), [_candle_row(stamp) for stamp in stamps])
    await conn.execute(
        insert(DataGap),
        [
            {
                "source": "candles",
                "exchange": "bybit",
                "symbol": SYMBOL,
                "timeframe": "1h",
                "from_ms": start + HOUR,
                "to_ms": start + 2 * HOUR,
                "detected_at_ms": 1,
                "resolved_at_ms": None,
            }
        ],
    )
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    async with sessions() as session:
        series = await load_series(session, [SYMBOL], start_ms=start, end_ms=end)
        with pytest.raises(ChoiceDataError, match=OTHER):
            await load_series(session, [OTHER], start_ms=start, end_ms=end)
    data = series[SYMBOL]
    assert [bar.open_time_ms for bar in data.candles] == [start - FEATURE_LOOKBACK_MS, start, end - HOUR]
    assert data.gaps == {"candles": (GapRange(start + HOUR, start + 2 * HOUR),)}


# ---------------------------------------------------------------- `--coverage` (T2.28, рішення 0060 розділ 4)


def _flow_row(open_time_ms: int) -> dict[str, object]:
    return {
        "exchange": "bybit",
        "symbol": BTC,
        "open_time_ms": open_time_ms,
        "n_trades": 5,
        "rpi_n_trades": 0,
        # Разом — `volume` свічки `_candle_row`: інакше кожна година була б розбіжною без прогалини.
        "buy_qty": Decimal(2),
        "sell_qty": Decimal(1),
        "buy_notional": Decimal(100),
        "sell_notional": Decimal(90),
        "max_trade_notional": Decimal(50),
        "source": "archive",
    }


def _flow_gap(from_ms: int, to_ms: int) -> dict[str, object]:
    return {
        "source": SOURCE_ORDER_FLOW,
        "exchange": "bybit",
        "symbol": BTC,
        "timeframe": "1h",
        "from_ms": from_ms,
        "to_ms": to_ms,
        "detected_at_ms": 1,
        "resolved_at_ms": None,
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_coverage_reads_the_split_of_the_journal_and_names_the_refusal(conn: AsyncConnection) -> None:
    """Команда каже те саме, що вирішить стадія: втрати за символом і фолдом, межі, відмова — і нічого не пише."""
    _books, split = _two_folds()
    stamps = range(0, split.data_to_ms, HOUR)
    await conn.execute(insert(Candle), [_candle_row(stamp) for stamp in stamps])
    await conn.execute(insert(OrderFlowHourly), [_flow_row(stamp) for stamp in stamps])
    start, _end = train_coverage_ms(split, split.folds[0].index)
    hour = start + (FEATURE_LOOKBACK_BARS + 100) * HOUR
    # Прогалина hold-out у підрахунок не входить: рядів після `holdout_from_ms` команда не читає.
    await conn.execute(
        insert(DataGap), [_flow_gap(hour, hour + HOUR), _flow_gap(split.holdout_from_ms, split.holdout_to_ms)]
    )
    sessions = async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")
    async with sessions() as session, session.begin():
        experiment = await create_experiment(
            session,
            split=split,
            research_line=BTC,
            symbols=(BTC,),
            label_type="meta",
            primary_strategy={"name": "test"},
            params={"stage": "test"},
            seed=1,
        )
    async with sessions() as session:
        (report,) = await build_coverage(session, [experiment])
        trials = select(func.count()).select_from(ExperimentTrial)
        assert (await session.execute(trials)).scalar_one() == 0
    assert (report.experiment, report.refusal) == (experiment, None)
    assert [(row.fold_index, row.train_dropped) for row in report.coverage.rows] == [
        (fold.index, ORDER_FLOW_BARS) for fold in split.folds
    ]
    assert report.coverage.gap_hours == {BTC: 0}
    assert f"## Розбивка `{experiment}` — у межах" in render_coverage([report])

    # Потік завантажено раніше за свічки: прогалина на весь ряд — відмова, а втрати все одно видно.
    await conn.execute(insert(DataGap), [_flow_gap(0, hour), _flow_gap(hour + HOUR, split.holdout_from_ms)])
    async with sessions() as session:
        (refused,) = await build_coverage(session, [experiment])
    assert refused.refusal is not None
    assert "25%" in refused.refusal
    assert all(row.train_dropped == row.train_rows > 0 for row in refused.coverage.rows)
    assert "**стадія відмовить:**" in render_coverage([refused])


def test_refused_coverage_exits_18(capsys: pytest.CaptureFixture[str]) -> None:
    rows = (OrderFlowFoldRows(BTC, 0, train_rows=100, train_dropped=26, oos_rows=10, oos_dropped=1),)
    coverage = OrderFlowCoverage(rows=rows, gap_hours={BTC: 3}, row_mask_sha256={BTC: "0" * 64})
    passed = CoverageReport(experiment="exp-0005", coverage=coverage, refusal=None)
    refused = CoverageReport(experiment="exp-0010", coverage=coverage, refusal="понад межу")
    assert _print_coverage([passed], as_json=False) == 0
    assert f"| {BTC} | 0 | 100 | 26 (26.0%) | 10 | 1 (10.0%) |" in capsys.readouterr().out
    assert _print_coverage([passed, refused], as_json=True) == EXIT_NOT_COVERED == EXIT_ORDER_FLOW_REFUSED == 18
    # Після JSON — рядок лога: без `configure_logging` structlog пише в stdout.
    printed, _end = json.JSONDecoder().raw_decode(capsys.readouterr().out)
    assert [item["refusal"] for item in printed] == [None, "понад межу"]
    assert printed[1]["rows"][0]["train_dropped"] == 26


@pytest.mark.asyncio
async def test_stale_gaps_refuse_the_coverage_command(monkeypatch: pytest.MonkeyPatch) -> None:
    """Стадія з такою БД відмовить, тож і `--coverage` каже те саме кодом 18, а не «у межах»."""

    async def _stale(*_args: object, **_kwargs: object) -> None:
        raise OrderFlowGapsStale("розбіжна година без прогалини")

    monkeypatch.setattr(order_flow_columns, "build_coverage", _stale)
    # До БД не доходить: з'єднання відкрив би лише запит.
    settings = Settings(_env_file=None, postgres_app_password=SecretStr("test"))  # type: ignore[call-arg]
    code = await order_flow_columns.run(settings, experiment_ids=("exp-0005",), as_json=False, coverage=True)
    assert code == EXIT_NOT_COVERED
