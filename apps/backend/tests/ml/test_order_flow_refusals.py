"""Потік ордерів — лише дослідження (рішення 0060 розділ 5, T2.27): допуск, артефакт, live і hold-out відмовляють."""

from __future__ import annotations

import copy
from typing import Any

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncConnection

from app.ml import features
from app.ml.artifacts import ArtifactError, GitState, InferenceBlocked, assert_runtime, build_metadata
from app.ml.decision import DecisionRule
from app.ml.direct_model import fit_frozen_direct
from app.ml.features import (
    DERIVATIVE_SOURCES,
    ORDER_FLOW_COLUMNS,
    SOURCE_ORDER_FLOW,
    CandleBar,
    OrderFlowBar,
    ResearchOnlyFeatures,
    SymbolData,
    feature_columns,
    feature_schema_hash,
    sources_from_columns,
)
from app.ml.meta_model import _feature_series, fit_frozen_meta, lgbm_journal_params
from app.ml.models import HoldoutOpening
from app.ml.statistics import HOLDOUT_BLOCK_DERIVATIVES, HOLDOUT_BLOCK_ORDER_FLOW, holdout_blockers
from app.ml.strategy import BREAKOUT, EMA_CROSS, SymbolHistory
from app.ml.trade_sim import TargetParams
from app.ml.validation import ORDER_FLOW_STAGES, create_experiment
from app.risk.costs import CostModel
from app.trading.bot_data import model_data_sources
from tests.ml.holdout_proofs import open_holdout_after_gate
from tests.ml.test_artifacts import _metadata, learning_books, zero_costs
from tests.ml.test_direct_model import _three_folds
from tests.ml.test_research_cycle import _sessions, _two_fold_setup

BTC = "BTC/USDT:USDT"
SEED = 7
_WITH_OF = frozenset({*DERIVATIVE_SOURCES, SOURCE_ORDER_FLOW})


@pytest.fixture(autouse=True)
def _replaced_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    # Тестова пара, навмисно не та, що в рішенні 0060 (справжню звіряє `test_order_flow_columns.py`).
    monkeypatch.setattr(features, "ORDER_FLOW_REPLACED_PRICE_COLUMNS", ("ret_std_24", "upper_wick_ratio"))


def _flow_data(books: tuple[SymbolHistory, ...]) -> dict[str, SymbolData]:
    """Ряди фіч з потоком ордерів на кожну годину історії: покриття train вмикає джерело."""
    data: dict[str, SymbolData] = {}
    for history in books:
        candles = tuple(
            CandleBar(bar.open_time_ms, float(bar.open), float(bar.high), float(bar.low), float(bar.close), 1.0)
            for bar in history.candles
        )
        flow = tuple(OrderFlowBar(bar.open_time_ms, 5, 100.0, 90.0) for bar in history.candles)
        data[history.symbol] = SymbolData(candles=candles, order_flow=flow)
    return data


def test_feature_series_keeps_order_flow_before_the_cut() -> None:
    books, split = learning_books()
    series = _feature_series(books, _flow_data(books), split.holdout_from_ms)
    kept = series[BTC].order_flow
    assert kept
    assert all(bar.ts_ms < split.holdout_from_ms for bar in kept)
    assert len(kept) == len(series[BTC].candles)


def test_frozen_meta_refuses_order_flow_features() -> None:
    books, split = learning_books()
    with pytest.raises(ResearchOnlyFeatures, match="0060"):
        fit_frozen_meta(
            books,
            spec=BREAKOUT,
            split=split,
            trading_symbol=BTC,
            seed=SEED,
            costs=zero_costs(),
            params=TargetParams(horizon_bars=4),
            feature_data=_flow_data(books),
        )


def test_frozen_direct_refuses_order_flow_features() -> None:
    books, split = _three_folds()
    with pytest.raises(ResearchOnlyFeatures, match="0060"):
        fit_frozen_direct(
            books,
            split=split,
            trading_symbol=BTC,
            seed=SEED,
            costs=zero_costs(),
            params=TargetParams(horizon_bars=4),
            feature_data=_flow_data(books),
        )


def _with_columns(meta: dict[str, Any], columns: tuple[str, ...]) -> dict[str, Any]:
    changed = copy.deepcopy(meta)
    changed["recipe"]["feature_columns"] = list(columns)
    changed["feature_schema_hash"] = feature_schema_hash(columns)
    return changed


def test_artifact_and_inference_refuse_order_flow_columns() -> None:
    meta = _metadata()
    columns = feature_columns(_WITH_OF)
    assert set(ORDER_FLOW_COLUMNS) <= set(columns)
    with pytest.raises(ArtifactError, match="0060"):
        build_metadata(**{**_metadata_kwargs(), "feature_columns": columns})
    with pytest.raises(InferenceBlocked, match="0060"):
        assert_runtime(_with_columns(meta, columns), columns)


@pytest.mark.parametrize("broken", [["log_ret_1"], {"log_ret_1": 1}, None, 7], ids=["list", "object", "null", "int"])
def test_corrupted_columns_of_the_artifact_block_inference(broken: object) -> None:
    """Зіпсована назва колонки в метаданих — `InferenceBlocked`, а не інший виняток, якого live не чекає."""
    meta = copy.deepcopy(_metadata())
    columns = tuple(meta["recipe"]["feature_columns"])
    versions = meta["reproducibility"]["library_versions"]
    assert_runtime(meta, columns, versions=versions)
    meta["recipe"]["feature_columns"] = [broken, *columns[1:]]
    with pytest.raises(InferenceBlocked, match="feature_schema_hash"):
        assert_runtime(meta, columns, versions=versions)


def test_live_and_drift_refuse_order_flow_columns() -> None:
    columns = feature_columns(_WITH_OF)
    # `sources_from_columns` читають лише live (`bot_data`) і drift: обидва ловлять `ValueError` як «не торгує» /
    # «не вимірюється».
    with pytest.raises(ResearchOnlyFeatures, match="0060"):
        sources_from_columns(columns)
    with pytest.raises(ValueError, match="0060"):
        model_data_sources(_with_columns(_metadata(), columns))
    # Без потоку ордерів — як було.
    plain = feature_columns(DERIVATIVE_SOURCES)
    assert sources_from_columns(plain) == frozenset(DERIVATIVE_SOURCES)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_holdout_never_opens_for_order_flow_experiments(conn: AsyncConnection) -> None:
    """Навіть на 1h (де 4h-відмова не діє) hold-out експериментом потоку ордерів не відкривається (рішення 0060)."""
    _books, split = _two_fold_setup()
    sessions = _sessions(conn)
    async with sessions() as session:
        for stage in sorted(ORDER_FLOW_STAGES):
            experiment_id = await create_experiment(
                session,
                split=split,
                research_line=BTC,
                symbols=(BTC,),
                label_type="direct" if stage.endswith("direct") else "meta",
                primary_strategy={} if stage.endswith("direct") else BREAKOUT.metadata(),
                params={"stage": stage},
                seed=SEED,
            )
            with pytest.raises(ValueError, match="0060"):
                await open_holdout_after_gate(session, experiment_id=experiment_id, trial_id=1, model_version="m")
            # Зведення ML Studio називає ту саму причину окремим кодом, а не лише 4h чи деривативи.
            blockers = await holdout_blockers(session, experiment_id)
            assert HOLDOUT_BLOCK_ORDER_FLOW in blockers
            assert HOLDOUT_BLOCK_DERIVATIVES not in blockers
        assert (await session.execute(select(func.count()).select_from(HoldoutOpening))).scalar_one() == 0


def _metadata_kwargs() -> dict[str, Any]:
    """Аргументи `build_metadata` з `_metadata()` тестів артефакту (колонки підміняє тест)."""
    return {
        "model_version": "lgbm-meta-2026-12-22-001",
        "label_type": "meta",
        "spec": EMA_CROSS,
        "trade_symbol": BTC,
        "train_symbols": (BTC,),
        "feature_columns": feature_columns(()),
        "target": TargetParams(horizon_bars=24),
        "costs": CostModel(),
        "rule": DecisionRule(),
        "experiment_id": "exp-0001",
        "seed": 1,
        "data_hash": "sha256:" + "ab" * 32,
        "git": GitState(commit="abc123", dirty=False),
        "library_versions": {
            "python": "3.11.0",
            "lightgbm": "4.6.0",
            "numpy": "2.0.0",
            "pandas": "2.2.0",
            "scikit-learn": "1.5.0",
        },
        "train_range_ms": (0, 1_000),
        "recipe_lgbm": lgbm_journal_params(),
        "coverage_ms": (0, 800),
        "train_rows": 10,
        "include_holdout": False,
        "calibrator_method": "isotonic",
    }
