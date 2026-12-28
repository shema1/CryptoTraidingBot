"""Відбиток спроби (рішення 0074): лише дані до hold-out, кожен запис спроби, без впливу на бейзлайни."""

from __future__ import annotations

import ast
import json
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncConnection

import app
from app.data.gaps import CANDLE_SOURCE, GapRange
from app.ml.artifacts import GitState
from app.ml.derivative_rules import DerivativeSeries
from app.ml.features import (
    CandleBar,
    LiquidationBar,
    LongShortPoint,
    OrderFlowBar,
    SymbolData,
    TimedValue,
)
from app.ml.fingerprint import (
    CAUSE_DATA,
    CAUSE_ENVIRONMENT,
    CAUSE_UNKNOWN,
    inputs_before,
    likely_causes,
    same_recorded_series,
    trial_fingerprint,
)
from app.ml.models import Experiment, ExperimentTrial
from app.ml.research_cycle import ITERATION_TWO, run_iteration_two
from app.ml.strategy import SymbolHistory, is_reference_baseline
from app.ml.trade_sim import SimCandle
from app.ml.validation import FINGERPRINT_KEY, ResearchSplit
from app.risk.costs import FundingEvent
from tests.ml.test_derivatives_research import _derivative_books, _research
from tests.ml.test_direct_model import _iteration_one, _options
from tests.ml.test_direct_model import _three_folds as _direct_folds
from tests.ml.test_gate_g1 import BTC, HOUR, _split
from tests.ml.test_research_cycle import _cycle, _sessions, _two_fold_setup
from tests.risk.conftest import instrument

_SPLIT = _split()
_CUT = _SPLIT.holdout_from_ms


def _inputs(*, last: int, price: str = "100", late: str = "100") -> tuple[tuple[SymbolHistory, ...], dict[str, Any]]:
    """Ряди кожного виду за дві години до межі й далі до `last`; `price` — до hold-out, `late` — у ньому."""
    first = _CUT - 2 * HOUR
    hours = range(first, last, HOUR)

    def value(ms: int) -> Decimal:
        return Decimal(price if ms < _CUT else late)

    bars = tuple(
        SimCandle(open_time_ms=ms, open=value(ms), high=value(ms), low=value(ms), close=value(ms)) for ms in hours
    )
    points = tuple(TimedValue(ms, float(value(ms))) for ms in hours)
    data = SymbolData(
        candles=tuple(CandleBar(ms, *([float(value(ms))] * 5)) for ms in hours),
        open_interest=points,
        premium=points,
        long_short=tuple(LongShortPoint(ms, float(value(ms)), 0.5) for ms in hours),
        liquidations=tuple(LiquidationBar(ms, float(value(ms)), 0.0) for ms in hours),
        funding=points,
        order_flow=tuple(_flow(ms, float(value(ms))) for ms in hours),
        gaps={CANDLE_SOURCE: (GapRange(first - HOUR, last),)},
    )
    history = SymbolHistory(
        symbol=BTC,
        candles=bars,
        instrument=instrument(symbol=BTC),
        mark_candles=bars,
        funding=tuple(FundingEvent(time_ms=ms, rate=value(ms), mark_price=value(ms)) for ms in hours),
        derivatives=DerivativeSeries(
            symbol=BTC,
            funding_times=tuple(hours),
            funding_rates=tuple(float(value(ms)) for ms in hours),
            open_interest={ms: float(value(ms)) for ms in hours},
            oi_gaps=(GapRange(first - HOUR, last),),
        ),
    )
    return (history,), {BTC: data}


def _flow(ms: int, value: float) -> OrderFlowBar:
    return OrderFlowBar(ts_ms=ms, n_trades=int(value), buy_notional=value, sell_notional=value)


def _hash(**kwargs: Any) -> str:
    histories, features = _inputs(**kwargs)
    return str(trial_fingerprint(histories, features, split=_SPLIT)["data_hash"])


def test_nothing_from_the_holdout_enters_the_fingerprint() -> None:
    """Ряди обрізані, закінчуються пізніше чи мають інші ціни в hold-out — відбиток той самий."""
    base = _hash(last=_CUT)
    assert _hash(last=_CUT + 5 * HOUR) == base
    assert _hash(last=_CUT + 5 * HOUR, late="555") == base
    assert _hash(last=_CUT, price="101") != base


def test_inputs_before_cuts_every_series_and_shortens_the_gap_at_the_boundary() -> None:
    histories, features = _inputs(last=_CUT + 5 * HOUR, late="555")
    (book,), cut = inputs_before(histories, features, _CUT)
    assert cut is not None
    expected, expected_features = _inputs(last=_CUT)
    assert book.model_copy(update={"derivatives": None}) == expected[0].model_copy(update={"derivatives": None})
    assert cut == expected_features
    assert cut[BTC].gaps[CANDLE_SOURCE] == (GapRange(_CUT - 3 * HOUR, _CUT),)
    assert book.derivatives is not None
    assert max(book.derivatives.funding_times) == max(book.derivatives.open_interest) == _CUT - HOUR
    assert book.derivatives.oi_gaps == (GapRange(_CUT - 3 * HOUR, _CUT),)
    # Прогалина, що починається в hold-out, зникає зовсім.
    later = {BTC: replace(features[BTC], gaps={CANDLE_SOURCE: (GapRange(_CUT, _CUT + HOUR),)})}
    assert inputs_before(histories, later, _CUT)[1][BTC].gaps[CANDLE_SOURCE] == ()  # type: ignore[index]


def test_same_recorded_series_sees_any_series_but_not_the_instrument_rules() -> None:
    """Етап 2 потоку ордерів звіряє ряди з етапом 1 (T2.28): прогалина чи число будь-якого джерела — інші дані."""
    books, features = _inputs(last=_CUT + HOUR)
    stored = json.loads(json.dumps(trial_fingerprint(books, features, split=_SPLIT)))
    metrics = {FINGERPRINT_KEY: stored}

    def same(histories: Any = books, series: Any = features, record: Any = metrics) -> bool:
        return same_recorded_series(record, histories, series, split=_SPLIT)

    assert same()
    symbol, data = next(iter(features.items()))
    late, _ = _inputs(last=_CUT + HOUR, late="250")
    assert same(histories=late)
    # Правила інструмента біржа змінює без зміни рядів: лінію етапу 1 це не зупиняє.
    rules = tuple(
        book.model_copy(update={"instrument": book.instrument.model_copy(update={"max_leverage": Decimal(7)})})
        for book in books
    )
    assert trial_fingerprint(rules, features, split=_SPLIT)["data_hash"] != stored["data_hash"]
    assert same(histories=rules)

    gap = GapRange(_CUT - 2 * HOUR, _CUT - HOUR)
    assert not same(series={**features, symbol: replace(data, gaps={**data.gaps, "open_interest": (gap,)})})
    assert not same(series={**features, symbol: replace(data, order_flow=(_flow(_CUT - HOUR, 77.0),))})
    assert not same(histories=_inputs(last=_CUT + HOUR, price="101")[0])
    # Немає відбитка чи він неповний — не «ті самі дані».
    broken: list[dict[str, Any]] = [
        {},
        {FINGERPRINT_KEY: None},
        {FINGERPRINT_KEY: {"data_hash": stored["data_hash"]}},
        {FINGERPRINT_KEY: {**stored, "instruments": {}}},
        {FINGERPRINT_KEY: {**stored, "instruments": {name: {"x": 1} for name in stored["instruments"]}}},
    ]
    for record in broken:
        assert not same(record=record)


def test_likely_causes_name_data_environment_or_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    histories, features = _inputs(last=_CUT)
    monkeypatch.setattr("app.ml.fingerprint.read_git_state", lambda _root: GitState(commit="abc", dirty=False))
    now = trial_fingerprint(histories, features, split=_SPLIT)
    assert set(now) == {"data_hash", "instruments", "git_commit", "git_dirty", "library_versions", "platform"}
    assert (now["git_commit"], now["git_dirty"]) == ("abc", False)
    assert now["instruments"][BTC]["tick_size"] == format(instrument(symbol=BTC).tick_size, "f")

    def causes(**changes: Any) -> tuple[str, ...]:
        return likely_causes({FINGERPRINT_KEY: {**now, **changes}}, now)

    assert causes() == (CAUSE_UNKNOWN,)
    assert causes(data_hash="sha256:other") == (CAUSE_DATA,)
    assert causes(instruments={}) == (CAUSE_DATA,)
    assert causes(git_commit="def") == causes(git_dirty=True) == causes(platform="other") == (CAUSE_ENVIRONMENT,)
    assert causes(library_versions={}, data_hash="x") == (CAUSE_DATA, CAUSE_ENVIRONMENT)
    # Стара спроба або неповний запис.
    assert likely_causes({}, now) == likely_causes({FINGERPRINT_KEY: {"data_hash": "x"}}, now) == (CAUSE_UNKNOWN,)


def test_every_writer_of_trials_passes_the_fingerprint() -> None:
    """Новий запис спроби без відбитка лишив би перерахунку лише «невідомо», і ніхто б цього не помітив."""
    writers = {"record_trial", "record_strategy_comparison", "_write_trial"}
    calls: list[tuple[str, bool]] = []
    for path in sorted(Path(app.__file__).parent.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in writers:
                calls.append((f"{path.name}:{node.lineno}", any(item.arg == "fingerprint" for item in node.keywords)))
    assert len(calls) >= 14
    assert [place for place, passed in calls if not passed] == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recorded_trials_carry_the_fingerprint_and_baselines_stay_baselines(conn: AsyncConnection) -> None:
    sessions = _sessions(conn)
    books, split = _two_fold_setup()
    await _cycle(sessions, books, split)
    rows = await _expect(sessions, {"meta": (books, split)})
    assert any(is_reference_baseline(trial.params) for trial in rows)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_direct_trial_carries_the_fingerprint(conn: AsyncConnection) -> None:
    sessions = _sessions(conn)
    books, split = _direct_folds()
    await run_iteration_two(sessions, books, after=_iteration_one(ITERATION_TWO), **_options(split))
    await _expect(sessions, {"direct": (books, split)})


@pytest.mark.integration
@pytest.mark.asyncio
async def test_derivatives_trials_carry_the_fingerprint(conn: AsyncConnection) -> None:
    sessions = _sessions(conn)
    books, split = _derivative_books()
    await _research(sessions, books, split)
    await _expect(sessions, {"meta": (books, split), "rule_only": (books, split)})


async def _expect(
    sessions: Any, inputs: dict[str, tuple[tuple[SymbolHistory, ...], ResearchSplit]]
) -> list[ExperimentTrial]:
    async with sessions() as session:
        rows = (
            await session.execute(
                select(ExperimentTrial, Experiment.label_type).join(
                    Experiment, Experiment.id == ExperimentTrial.experiment_id
                )
            )
        ).all()
    hashes = {
        label: trial_fingerprint(books, None, split=split)["data_hash"] for label, (books, split) in inputs.items()
    }
    assert {label for _trial, label in rows} == set(inputs)
    for trial, label in rows:
        assert trial.metrics[FINGERPRINT_KEY]["data_hash"] == hashes[label], (trial.id, label)
        assert "fingerprint" not in trial.params
    return [trial for trial, _label in rows]
