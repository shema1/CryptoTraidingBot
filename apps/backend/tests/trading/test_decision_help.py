"""Довідка UI знає кожен код журналу рішень і тригер Emergency Stop (T6.16, ТЗ §16А.4).

«Журнал рішень» і «Emergency Stop» показують слово замість коду: `label` із `apps/web/src/help/help.uk.json`. Код без
запису став би на екрані голим ідентифікатором. Набори беруться з констант бекенду; причини, які цикл бота і стартова
звірка пишуть рядковими літералами, читаються з їхніх файлів. Тест падає, щойно код з'являється без запису довідки.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from app.ml import decision
from app.risk.models import EMERGENCY_TRIGGERS
from app.risk.reasons import RiskReason
from app.trading import corridor, slippage, submission
from app.trading.models import DECISION_STAGES, ORDER_TERMINAL_STATES

BACKEND = Path(__file__).resolve().parents[2]
HELP_FILE = BACKEND.parent / "web" / "src" / "help" / "help.uk.json"

# `reason="X"`, `reason_code="X"`, `return "X", …` і `return None, ("X", …)`.
_LITERAL = re.compile(r'(?:reason=|reason_code=|return |return None, \()"([A-Z][A-Z0-9_]+)"')
_LITERAL_SOURCES = ("app/trading/bot_loop.py", "app/reconcile/startup.py")

_DECISIONS = {
    decision.ENTER,
    decision.SKIP,
    slippage.SLIPPAGE_DECISION,
    "APPROVE",
    "REJECT",
    "EXPIRED_UNEXECUTED",
    "DONE",
}


def _literal_reasons() -> set[str]:
    return {code for name in _LITERAL_SOURCES for code in _LITERAL.findall((BACKEND / name).read_text("utf-8"))}


def _reason_codes() -> set[str]:
    codes = {str(reason) for reason in RiskReason}
    codes |= {value for name, value in vars(decision).items() if name.startswith("REASON_") and isinstance(value, str)}
    codes |= {corridor.CORRIDOR_PENDING, corridor.MODEL_UNDERPERFORMS}
    codes |= {submission.NOT_SENT_CODE, submission.NOT_FOUND_CODE, submission.EXCHANGE_REJECTED_CODE}
    codes |= {str(kind) for kind in slippage.SlippageKind}
    codes |= {f"{prefix}_ORDER_{state}" for prefix in ("ENTRY", "STARTUP") for state in ORDER_TERMINAL_STATES}
    return codes | _literal_reasons()


def _without_label(ids: set[str]) -> list[str]:
    entries: dict[str, Any] = json.loads(HELP_FILE.read_text(encoding="utf-8"))
    return sorted(item for item in ids if not entries.get(item, {}).get("label"))


def test_every_decision_reason_has_a_word_and_a_help_text() -> None:
    codes = _reason_codes()
    # Межа набору: літерали справді прочитані (інакше тест мовчки перевіряв би лише enum).
    assert {"POSITION_OPEN", "MAX_HOLD_BARS_INVALID", "LEVERAGE_FAILED", "STARTUP_SIGNAL_STALE"} <= codes
    assert _without_label({f"status.decision.reason.{code}" for code in codes}) == []


def test_every_decision_stage_value_and_stop_trigger_has_a_word() -> None:
    ids = {f"status.decision.stage.{code}" for code in DECISION_STAGES}
    ids |= {f"status.decision.value.{code}" for code in _DECISIONS}
    ids |= {f"status.emergency.trigger.{code}" for code in EMERGENCY_TRIGGERS}
    assert _without_label(ids) == []
