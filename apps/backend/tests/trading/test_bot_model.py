"""Модель бота в пам'яті (T5.2 4/5): live-інференс — ті самі `infer_entry` / `accept_primary`, що в дослідженні.

b2 §5 кроки 7–8 і «Прогрів». Без БД: модель — справжній каталог артефакту в `tmp_path` (як у `tests/ml`).
"""

from __future__ import annotations

import dataclasses
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from app.exchange.types import PositionSide
from app.ml.artifacts import (
    ArtifactError,
    InferenceBlocked,
    LoadedModel,
    ModelNotTradable,
    current_library_versions,
    infer_entry,
    load_model,
    write_artifact,
)
from app.ml.decision import DecisionRule
from app.ml.features import FeatureRows, feature_schema_hash
from app.ml.strategy import EMA_CROSS, primary_side
from app.ml.trade_sim import SimCandle, TargetParams
from app.risk.costs import CostModel
from app.trading.bot_loop import LoadedBotModel, Verdict
from tests.ml.test_artifacts import _metadata, _written_meta, registered

HOUR = 3_600_000


def _row(columns: tuple[str, ...], *, valid: bool = True) -> FeatureRows:
    return FeatureRows(
        columns=columns,
        schema_hash=feature_schema_hash(columns),
        preprocessing_version="test",
        symbol=("BTC/USDT:USDT",),
        entry_open_time_ms=np.array([10 * HOUR], dtype=np.int64),
        features_open_time_ms=np.array([9 * HOUR], dtype=np.int64),
        values=np.array([[0.1] * len(columns)], dtype=np.float64),
        valid=np.array([valid]),
    )


def _rule_only(tmp_path: Path, status: str = "CANDIDATE") -> LoadedModel:
    meta = _metadata(label_type="rule_only", version="rule-only-2026-11-03-001")
    meta["reproducibility"]["library_versions"] = current_library_versions()
    directory = write_artifact(tmp_path / meta["model_version"], meta, booster=None, calibrator=None)
    loaded: LoadedModel = registered(load_model(directory), status)
    return loaded


def _series(count: int = 60) -> list[SimCandle]:
    bars = []
    for index in range(count):
        price = Decimal(100 + index % 5)
        bars.append(SimCandle(open_time_ms=index * HOUR, open=price, high=price + 1, low=price - 1, close=price))
    return bars


def test_rule_only_accepts_the_rule_side_without_probability(tmp_path: Path) -> None:
    model = LoadedBotModel(_rule_only(tmp_path), mode="demo")
    assert model.version == "rule-only-2026-11-03-001"
    assert model.sources == frozenset()
    verdict = model.decide(_row(("x",)), PositionSide.SHORT, entry=Decimal("100"), atr=Decimal("2"))
    assert verdict == Verdict("ENTER", "SHORT", None, None, None)
    model.warm_up(_row(("x",)))
    # Статус, що не торгує в режимі, — виняток (цикл ловить його як збій інференсу, входу немає).
    live = LoadedBotModel(_rule_only(tmp_path / "live"), mode="live")
    with pytest.raises(ModelNotTradable):
        live.decide(_row(("x",)), PositionSide.LONG, entry=Decimal("100"), atr=Decimal("2"))


def test_meta_decision_is_infer_entry_with_the_artifact_costs_and_target(tmp_path: Path) -> None:
    loaded = registered(_written_meta(tmp_path), "CANDIDATE")
    columns = tuple(loaded.metadata["recipe"]["feature_columns"])
    model = LoadedBotModel(loaded, mode="demo")
    row = _row(columns)
    verdict = model.decide(row, PositionSide.LONG, entry=Decimal("100"), atr=Decimal("2"))
    expected = infer_entry(
        loaded,
        [0.1] * len(columns),
        mode="demo",
        columns=columns,
        side=PositionSide.LONG,
        entry=Decimal("100"),
        atr=Decimal("2"),
        costs=CostModel(),
        params=TargetParams(horizon_bars=24),
    )
    assert verdict.decision == expected.decision
    assert verdict.probability == expected.probability
    assert verdict.expected_edge_atr == expected.expected_edge_atr
    assert verdict.reason == expected.reason
    assert verdict.prediction == ("LONG" if expected.decision == "ENTER" else "NONE")
    assert DecisionRule().metadata() == loaded.metadata["decision_rule"]
    # Горизонт time-stop — з `target_params` артефакту (ТЗ §6.6, T5.3).
    assert model.horizon_bars == int(loaded.metadata["target_params"]["horizon_bars"]) == 24


def test_rule_is_the_artifact_primary_strategy(tmp_path: Path) -> None:
    model = LoadedBotModel(registered(_written_meta(tmp_path), "CANDIDATE"), mode="demo")
    series = _series()
    assert model.primary(series) == primary_side(EMA_CROSS, series, len(series) - 1)


def test_warm_up_blocks_a_schema_that_the_code_no_longer_computes(tmp_path: Path) -> None:
    loaded = registered(_written_meta(tmp_path), "CANDIDATE")
    columns = tuple(loaded.metadata["recipe"]["feature_columns"])
    model = LoadedBotModel(loaded, mode="demo")
    model.warm_up(_row(columns))
    model.warm_up(_row(columns, valid=False))  # рядка немає (DATA_GAP) — лише перевірка середовища
    with pytest.raises(InferenceBlocked):
        model.warm_up(_row((*columns, "extra")))
    # Прогрів перевіряє й статус: модель, що не торгує в режимі, не стартує.
    with pytest.raises(ModelNotTradable):
        LoadedBotModel(registered(_written_meta(tmp_path / "t"), "TRAINED"), mode="demo").warm_up(_row(columns))


@pytest.mark.parametrize("change", ["direct", "no_version", "no_primary"])
def test_models_that_cannot_trade_live_are_refused(tmp_path: Path, change: str) -> None:
    loaded = registered(_written_meta(tmp_path), "CANDIDATE")
    metadata: dict[str, Any] = dict(loaded.metadata)
    if change == "direct":
        metadata["label_type"] = "direct"
    elif change == "no_version":
        metadata.pop("model_version")
    else:
        metadata.pop("primary_strategy")
    with pytest.raises(ArtifactError):
        LoadedBotModel(dataclasses.replace(loaded, metadata=metadata), mode="demo")
