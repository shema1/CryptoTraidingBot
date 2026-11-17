"""Числа рішення 0028 у документах відповідають константам коду (T3.3; documentation.md, правило 4)."""

from __future__ import annotations

from pathlib import Path

from app.trading.order_state import ENTRY_LOCK_TIMEOUT_MS
from app.trading.submission import (
    CHECK_TIMEOUT_MIN_S,
    CHECK_TIMEOUT_S,
    ENTRY_SEND_TIMEOUT_MS,
    FINAL_CHECK_MARGIN_MS,
    MAX_EXIT_RETRIES,
)


def test_documented_numbers_match_the_code() -> None:
    """Числа з коду, скопійовані в ТЗ, README модуля і рішення 0028 (documentation.md, правило 4), — звіряються тут."""
    root = Path(__file__).resolve().parents[4]
    tz = (root / "AppInfo.md").read_text(encoding="utf-8")
    readme = (root / "apps/backend/app/trading/README.md").read_text(encoding="utf-8")
    decision = (root / "docs/decisions/0028-submission-unknown-resolution.md").read_text(encoding="utf-8")
    entry_s, lock_s = ENTRY_SEND_TIMEOUT_MS // 1_000, ENTRY_LOCK_TIMEOUT_MS // 1_000
    assert f"заблоковано довше {lock_s} с, вхід застарів — {entry_s} с від створення" in tz
    assert f"не дійшов до біржі за {entry_s} с від створення ордера" in tz
    assert f"+ {FINAL_CHECK_MARGIN_MS // 1_000} с запасу" in tz
    assert f"не більше {MAX_EXIT_RETRIES} повторів поспіль" in tz
    assert f"ENTRY_SEND_TIMEOUT_MS` ({entry_s} с)" in readme
    assert f"очікування ≤ {lock_s} с у savepoint" in readme
    assert f"`CHECK_TIMEOUT_S` {CHECK_TIMEOUT_S:g} с" in readme
    assert f"`MAX_EXIT_RETRIES` {MAX_EXIT_RETRIES}" in readme
    assert f"`ENTRY_SEND_TIMEOUT_MS` = {entry_s} с" in decision
    assert f"`ENTRY_LOCK_TIMEOUT_MS` = {lock_s} с" in decision
    assert f"`CHECK_TIMEOUT_S` = {CHECK_TIMEOUT_S:g} с" in decision
    assert f"`CHECK_TIMEOUT_MIN_S` = {CHECK_TIMEOUT_MIN_S:g} с" in decision
    assert f"`MAX_EXIT_RETRIES` = {MAX_EXIT_RETRIES}" in decision
