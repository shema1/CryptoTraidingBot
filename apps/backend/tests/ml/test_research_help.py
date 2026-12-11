"""Довідка ML Studio знає кожен код дослідження, який віддає бекенд (T6.13, ТЗ §16А.4).

Вердикти, етапи, причини й ключі чисел визначає `app/ml/research_summary.py` разом із кодами G1 (`statistics.py`)
і допуску (`artifacts.py`). UI показує текст причини з `apps/web/src/help/help.uk.json` за кодом; новий код без
тексту став би на екрані голим ідентифікатором. Тест падає, щойно код з'являється без запису довідки.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import ModuleType
from typing import Any

from app.ml import artifacts, statistics
from app.ml import research_summary as rs
from tests.ml.test_research_summary import _preview

HELP_FILE = Path(__file__).resolve().parents[3] / "web" / "src" / "help" / "help.uk.json"


def _help() -> dict[str, Any]:
    data = json.loads(HELP_FILE.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _constants(module: ModuleType, prefix: str, *, value_prefix: str = "") -> set[str]:
    return {
        value
        for name, value in vars(module).items()
        if name.startswith(prefix) and isinstance(value, str) and value.startswith(value_prefix)
    }


def _reason_codes() -> set[str]:
    return (
        _constants(rs, "REASON_")
        | _constants(statistics, "G1_")
        | _constants(statistics, "HOLDOUT_BLOCK_")
        | _constants(artifacts, "REASON_", value_prefix="HOLDOUT_")
    )


def _metric_keys() -> set[str]:
    gate = rs._gate_metrics(_preview(1), set(), label_type="meta")
    admission = rs._admission_metrics({})
    return {item.key for item in (*gate, *admission)}


def _missing(ids: set[str]) -> list[str]:
    entries = _help()
    return sorted(item for item in ids if item not in entries)


def test_every_reason_code_has_a_help_text() -> None:
    codes = _reason_codes()
    # Межа набору: усі групи справді зібрані (інакше тест мовчки перевіряв би порожнечу).
    assert {
        "G1_DSR",
        "HOLDOUT_BLOCK_TIMEFRAME",
        "HOLDOUT_NET_PF",
        "NO_TRIALS",
        "HOLDOUT_REOPENED_AFTER_FAILURE",
    } <= codes
    assert _missing({f"status.research.reason.{code}" for code in codes}) == []


def test_every_verdict_stage_status_and_selection_has_a_help_text() -> None:
    ids = {f"status.research.verdict.{code}" for code in rs.VERDICTS}
    ids |= {f"status.research.stage.{code}" for code in (*rs.MODEL_STAGES, rs.STAGE_CATALOG)}
    ids |= {f"status.research.stage_status.{code}" for code in rs.STAGE_STATUSES}
    ids |= {f"status.research.selection.{code}" for code in _constants(rs, "SELECTION_")}
    assert len(ids) == len(rs.VERDICTS) + len(rs.MODEL_STAGES) + 1 + len(rs.STAGE_STATUSES) + 4
    assert _missing(ids) == []


def test_every_metric_key_has_a_help_text() -> None:
    keys = _metric_keys()
    assert {"dsr", "pbo", "stress", "holdout_net_pf", "pf_lower_bound"} <= keys
    assert _missing({f"metric.research.{key}" for key in keys}) == []


def test_research_help_entries_are_short_tooltips() -> None:
    for key, entry in _help().items():
        if not key.startswith("status.research."):
            continue
        assert entry["level"] == "tooltip", key
        assert entry["short"].strip(), key
