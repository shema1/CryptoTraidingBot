"""Інваріант 5 статично (ТЗ §8.1; Б1 §5; T4.1): допуск на вхід видає лише `RiskGate`, обхідних прапорців немає."""

from __future__ import annotations

import ast
import re
import uuid
from decimal import Decimal
from pathlib import Path

import pytest

from app.exchange.types import PositionSide
from app.risk.permit import EntryPermit, PermitError

APP = Path(__file__).resolve().parents[2] / "app"


def _calls(name: str) -> dict[str, int]:
    found: dict[str, int] = {}
    for path in sorted(APP.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                func = node.func
                called = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else ""
                if called == name:
                    key = str(path.relative_to(APP))
                    found[key] = found.get(key, 0) + 1
    return found


def test_only_the_gate_issues_entry_permits() -> None:
    assert _calls("issue_entry_permit") == {"risk/gate.py": 1}
    assert set(_calls("EntryPermit")) <= {"risk/permit.py"}


def test_permit_cannot_be_constructed_without_the_issuer() -> None:
    with pytest.raises(PermitError, match="лише RiskGate"):
        EntryPermit(
            object(),
            account_id=uuid.uuid4(),
            bot_id=uuid.uuid4(),
            signal_id=uuid.uuid4(),
            symbol="BTC/USDT:USDT",
            side=PositionSide.LONG,
            qty=Decimal("0.01"),
            entry_price=Decimal("60000"),
            stop_price=Decimal("59400"),
            take_profit_price=None,
            leverage=Decimal(3),
            liq_price=Decimal("40000"),
            risk_usd=Decimal("50"),
            loss_per_unit=Decimal("650"),
            risk_config_version=1,
            decided_at_ms=0,
            release=lambda: None,
        )


@pytest.mark.parametrize("word", ["bypass", "skip_risk", "skip_gate", "force_entry", "no_risk"])
def test_no_bypass_switches_in_the_entry_path(word: str) -> None:
    # Межа слова: `no_risk` ловить прапорець `no_risk=`, але не код причини `no_risk_permit` (рев'ю T4.1).
    pattern = re.compile(rf"\b{word}\b")
    for folder in ("risk", "trading", "reconcile"):
        for path in sorted((APP / folder).rglob("*.py")):
            assert pattern.search(path.read_text(encoding="utf-8").lower()) is None, f"{path}: {word}"


def test_only_submission_calls_place_order() -> None:
    """Відправка ордера — лише `submit_order` (після write-ahead з допуском), не будь-який модуль з адаптером."""
    assert _calls("place_order") == {"trading/submission.py": 2}


def test_only_begin_submission_moves_an_order_to_submitting() -> None:
    """Перехід `→ SUBMITTING` (write-ahead) — лише в `begin_submission`, де вхід перевіряє допуск RiskGate."""
    found: list[tuple[str, str]] = []
    for path in sorted(APP.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for function in ast.walk(tree):
            if not isinstance(function, ast.AsyncFunctionDef | ast.FunctionDef):
                continue
            for node in ast.walk(function):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Name)
                    and node.func.id == "transition_order"
                    and len(node.args) >= 3
                    and isinstance(node.args[2], ast.Constant)
                    and node.args[2].value == "SUBMITTING"
                ):
                    found.append((str(path.relative_to(APP)), function.name))
    assert found == [("trading/order_state.py", "begin_submission")]
