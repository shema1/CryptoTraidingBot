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
from app.jobs.models import PROCESS_ROLES
from app.notify.catalog import RULES
from app.risk.models import RISK_STATUSES
from app.trading.liveness import LIVENESS_CODES
from app.trading.models import BOT_STATUSES, PAUSE_REASONS, PROTECTION_STATUSES
from app.trading.runtime import _PROCESS_LOOPS, _SUPERVISED_TASKS

START_COMMAND = "cd apps/backend && uv run python -m app)"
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


@pytest.mark.parametrize(
    ("word", "kind"), [("Зняти", "release_pause"), ("Звірити", "reconcile"), ("Підтвердити", "ack_alert")]
)
def test_a_button_named_in_the_advice_exists_for_the_code(word: str, kind: str) -> None:
    """Порада «натисніть «Зняти»» біля пункту без такої кнопки — глухий кут (рев'ю GEN-253, Б1)."""
    named = {key for key, spec in SPECS.items() if f"«{word}»" in HELP[spec.help_id]["action"]}
    assert word == "Підтвердити" or named  # перевірка не порожня
    assert {key for key in named if kind not in {action.kind for action in SPECS[key].actions}} == set()


def test_screen_named_in_the_advice_of_a_risk_status_is_its_button() -> None:
    """`HALTED` знімають на «Ризики», а не на «Emergency Stop»."""
    assert [action.screen for action in SPECS[("risk", "HALTED")].actions] == ["risk"]
    assert "«Ризики»" in HELP["status.risk.HALTED"]["action"]


def test_restart_advice_names_the_process_and_its_command() -> None:
    """«Бот» — лише рядок екрана «Боти»; перезапускають торговий процес, і порада каже чим."""
    texts = {f"{help_id}.{name}": str(entry.get(name, "")) for help_id, entry in HELP.items() for name in entry}
    # Кнопка «Запустити» бота на екрані «Боти» — інша річ.
    assert [key for key, value in texts.items() if "ерезапустіть бота" in value] == []
    advice = {spec.help_id: HELP[spec.help_id]["action"] for spec in SPECS.values()}
    restart = {help_id: value for help_id, value in advice.items() if "ерезапустіть торговий процес" in value}
    assert len(restart) > 25
    assert [help_id for help_id, value in restart.items() if START_COMMAND not in value] == []


def test_every_part_of_the_process_has_a_name() -> None:
    """Пункт «частина торгового процесу не працює» і пункти процесів показують слова, а не `guard_clock`."""
    tasks = {*_SUPERVISED_TASKS, *_PROCESS_LOOPS, "emergency", "protection"}
    ids = {f"status.task.{task}" for task in tasks} | {f"status.process.role.{role}" for role in PROCESS_ROLES}
    assert sorted(m for help_id in ids for m in _missing(help_id, "label")) == []


def test_texts_use_no_raw_codes_instead_of_words() -> None:
    """Назва пункту — слова, а не код: інакше людина бачить на «Огляді» `RISK_DATA_GAP`."""
    labels = {spec.help_id: HELP[spec.help_id]["label"] for spec in SPECS.values()}
    assert {help_id: label for help_id, label in labels.items() if "_" in label} == {}
