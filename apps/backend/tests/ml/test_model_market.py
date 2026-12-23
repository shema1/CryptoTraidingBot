"""Правило «модель торгує лише свій символ і таймфрейм» (T5.19): одне порівняння для старту, pending, відкату,
`MODEL_SWAP`, `RiskGate` і створення бота."""

from __future__ import annotations

from typing import Any

import pytest

from app.ml.artifacts import model_market_mismatch
from app.ml.models import MECHANICAL_KEY, MODEL_MECHANICAL, ModelArtifact
from tests.db.factories import SYMBOL, model_values
from tests.exchange.factories import OTHER_SYMBOL

ORDINARY: dict[str, Any] = {"status": "CANDIDATE"}
MECHANICAL: dict[str, Any] = {
    "status": MODEL_MECHANICAL,
    "label_type": "rule_only",
    "metadata_json": {MECHANICAL_KEY: True},
}


@pytest.mark.parametrize("kind", [ORDINARY, MECHANICAL], ids=["ordinary", "mechanical"])
@pytest.mark.parametrize(
    ("symbol", "timeframe", "expected"),
    [
        (SYMBOL, "1h", None),
        (OTHER_SYMBOL, "1h", "symbol"),
        (SYMBOL, "4h", "timeframe"),
        (OTHER_SYMBOL, "4h", "symbol"),
    ],
    ids=["same", "symbol", "timeframe", "both"],
)
def test_model_trades_only_its_own_market(
    kind: dict[str, Any], symbol: str, timeframe: str, expected: str | None
) -> None:
    model = ModelArtifact(**model_values("m-1", trade_symbol=symbol, timeframe=timeframe, **kind))
    assert model_market_mismatch(model, symbol=SYMBOL, timeframe="1h") == expected
