"""Довідка UI пояснює кожен код «Потребує уваги»: що сталося, чому, що зробити (T6.17, b3-ui.md Е6).

Набори — константи бекенду, а не копія: новий статус, причина паузи, подія каталогу сповіщень чи результат перевірки
ключа без пояснення валить цей тест, а не дає власнику голий код.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pytest

from app.api.attention_catalog import (
    FAIL_REASONS,
    SOURCES,
    SPECS,
    UNKNOWN_HELP_ID,
    SourceId,
)
from app.data.models import GAP_SOURCES
from app.data.time_sync import ClockBlockReason
from app.exchange.accounts import TradingBlock
from app.exchange.instruments import InstrumentEntryBlock
from app.exchange.key_check import KeyCheckResult
from app.notify.catalog import RULES
from app.risk.models import RISK_STATUSES
from app.trading.liveness import LIVENESS_CODES
from app.trading.models import BOT_STATUSES, PAUSE_REASONS, PROTECTION_STATUSES

HELP_FILE = Path(__file__).resolve().parents[3] / "web" / "src" / "help" / "help.uk.json"
HELP: dict[str, dict[str, Any]] = json.loads(HELP_FILE.read_text(encoding="utf-8"))


def _missing(help_id: str, *fields: str) -> list[str]:
    entry = HELP.get(help_id, {})
    return [f"{help_id}.{name}" for name in fields if not entry.get(name)]


def test_every_code_says_what_happened_why_and_what_to_do() -> None:
    ids = {spec.help_id for spec in SPECS.values()} | {UNKNOWN_HELP_ID}
    assert len(ids) > 100
    assert sorted(m for help_id in ids for m in _missing(help_id, "label", "short", "action")) == []


def test_every_source_and_failure_reason_has_a_name() -> None:
    ids = {f"status.attention.source.{source}" for source in SOURCES}
    ids |= {f"status.attention.reason.{reason}" for reason in FAIL_REASONS}
    assert (len(SOURCES), len(FAIL_REASONS)) == (14, 7)
    assert sorted(m for help_id in ids for m in _missing(help_id, "label", "short")) == []


@pytest.mark.parametrize(
    ("source", "codes"),
    [
        ("positions", set(PROTECTION_STATUSES) - {"PROTECTED"}),
        ("orders", {"SUBMITTING", "SUBMISSION_UNKNOWN"}),
        ("risk", set(RISK_STATUSES) - {"NORMAL"}),
        # `RUNNING`, `PAUSED` і `STOPPED` самі пунктом не стають: про паузу кажуть її причини.
        ("bots", (set(BOT_STATUSES) - {"RUNNING", "PAUSED", "STOPPED"}) | set(PAUSE_REASONS)),
        ("entry_blocks", {str(block) for block in InstrumentEntryBlock}),
        ("entry_gaps", set(GAP_SOURCES)),
        ("keys", {str(b) for b in TradingBlock} | {str(r) for r in KeyCheckResult if r is not KeyCheckResult.OK}),
        ("liveness", set(LIVENESS_CODES)),
        ("clock", {str(reason) for reason in ClockBlockReason}),
        ("alerts", set(RULES)),
    ],
    ids=lambda value: value if isinstance(value, str) else None,
)
def test_catalogue_covers_the_whole_set_of_codes(source: SourceId, codes: Iterable[str]) -> None:
    codes = set(codes)
    assert codes
    assert sorted(code for code in codes if (source, code) not in SPECS) == []


def test_texts_use_no_raw_codes_instead_of_words() -> None:
    """Назва пункту — слова, а не код: інакше людина бачить на «Огляді» `RISK_DATA_GAP`."""
    labels = {spec.help_id: HELP[spec.help_id]["label"] for spec in SPECS.values()}
    assert {help_id: label for help_id, label in labels.items() if "_" in label} == {}
