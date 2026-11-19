"""Мережеві тести (`testnet`, `demo`) запускаються лише на явний запит (T3.7, `tests/conftest.py`).

Баг: `-m "not slow"` у командному рядку замінював `-m "not testnet and not demo"` з `addopts`, і швидкий набір
ходив у Bybit (на Testnet відкривав позиції, на Demo падав). Перевірка — збором тестів у підпроцесі.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

_BACKEND = Path(__file__).resolve().parents[1]
_NETWORK_MODULES = ("tests/exchange/test_bybit_demo_contract.py", "tests/exchange/test_bybit_testnet_contract.py")


def _collected(markexpr: str | None) -> int:
    args = [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", *_NETWORK_MODULES]
    if markexpr is not None:
        args += ["-m", markexpr]
    result = subprocess.run(args, cwd=_BACKEND, capture_output=True, text=True, check=False, timeout=120)  # noqa: S603
    lines = [line for line in result.stdout.splitlines() if "::" in line]
    return len(lines)


@pytest.mark.parametrize("markexpr", [None, "not slow", "unit or not unit", "not chaos"])
def test_network_tests_are_not_collected_without_explicit_marker(markexpr: str | None) -> None:
    assert _collected(markexpr) == 0


@pytest.mark.parametrize(("markexpr", "expected_min"), [("demo", 18), ("testnet", 18), ("testnet or demo", 36)])
def test_network_tests_are_collected_when_requested(markexpr: str, expected_min: int) -> None:
    assert _collected(markexpr) >= expected_min


def test_requesting_one_network_marker_does_not_pull_the_other() -> None:
    assert _collected("demo and testnet") == 0
