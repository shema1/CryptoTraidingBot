"""Інваріант 5 статично (ТЗ §8.1; Б1 §5; T4.1): допуск на вхід видає лише `RiskGate`, обхідних прапорців немає."""

from __future__ import annotations

import ast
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
            risk_config_version=1,
            decided_at_ms=0,
            release=lambda: None,
        )


@pytest.mark.parametrize("word", ["bypass", "skip_risk", "skip_gate", "force_entry", "no_risk"])
def test_no_bypass_switches_in_the_entry_path(word: str) -> None:
    for folder in ("risk", "trading", "reconcile"):
        for path in sorted((APP / folder).rglob("*.py")):
            assert word not in path.read_text(encoding="utf-8").lower(), f"{path}: {word}"
