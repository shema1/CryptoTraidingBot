"""Документи про перевірку ключів збігаються з кодом (T3.6, правило «одне джерело для чисел»)."""

from __future__ import annotations

import json

import pytest

import app.keys as keys_cli
from app.core.config import REPO_ROOT
from app.exchange.accounts import UNVERIFIABLE_CONFIRM_ACTION, TradingBlock
from app.exchange.key_check import EXPIRY_WARNING_DAYS, TRADE_PERMISSIONS, KeyCheckResult
from app.exchange.models import KEY_CHECK_RESULTS

DOCS = {
    "tz": REPO_ROOT / "AppInfo.md",
    "decision": REPO_ROOT / "docs/decisions/0032-key-permission-check.md",
    "exchange": REPO_ROOT / "apps/backend/app/exchange/README.md",
    "api": REPO_ROOT / "apps/backend/app/api/README.md",
    "backend": REPO_ROOT / "apps/backend/README.md",
    "runbook": REPO_ROOT / "docs/runbooks/getting-started.md",
}


def _text(name: str) -> str:
    return DOCS[name].read_text(encoding="utf-8")


def test_db_check_and_enum_are_the_same_set() -> None:
    assert set(KEY_CHECK_RESULTS) == {result.value for result in KeyCheckResult}


@pytest.mark.parametrize("doc", ["tz", "decision", "exchange", "api"])
def test_every_result_is_documented(doc: str) -> None:
    text = _text(doc)
    missing = [result.value for result in KeyCheckResult if f"`{result.value}`" not in text]
    assert missing == []


def test_every_result_has_a_ui_hint() -> None:
    """Довідка UI пояснює кожен результат (`keys.result.<РЕЗУЛЬТАТ>`) і не має зайвих."""
    entries = json.loads((REPO_ROOT / "apps/web/src/help/help.uk.json").read_text(encoding="utf-8"))
    prefix = "keys.result."
    hints = {key.removeprefix(prefix) for key in entries if key.startswith(prefix)}
    assert hints == {result.value for result in KeyCheckResult}


def test_trade_permissions_are_documented() -> None:
    """Кожен обов'язковий торговий дозвіл названо в ТЗ, рішенні й runbook (T3.12)."""
    for doc in ("tz", "decision", "exchange", "runbook"):
        text = _text(doc)
        missing = [f"{category}: {item}" for category, item in TRADE_PERMISSIONS if f"{category}: {item}" not in text]
        assert missing == [], doc


def test_every_trading_block_is_documented_for_the_api() -> None:
    text = _text("api")
    assert [
        block.value
        for block in TradingBlock
        if f"`{block.value}`" not in text and block is not TradingBlock.ACCOUNT_NOT_FOUND
    ] == []


def test_cli_numbers_match_docs() -> None:
    backend = _text("backend")
    assert f"текст {keys_cli.REASON_MIN_LEN}–{keys_cli.REASON_MAX_LEN} символів" in backend
    assert f"до {keys_cli.CONFIRM_TIMEOUT_S:.0f} с" in backend
    codes = (
        keys_cli.EXIT_OK,
        keys_cli.EXIT_CONFIG_INVALID,
        keys_cli.EXIT_REFUSED,
        keys_cli.EXIT_NOT_CONFIRMED,
        keys_cli.EXIT_NO_TTY,
    )
    assert codes == (0, 15, 20, 21, 22)
    for code in codes[1:]:
        assert f"{code} —" in backend
    assert f"мовчання {keys_cli.CONFIRM_TIMEOUT_S:.0f} с" in _text("runbook")
    assert f"`{UNVERIFIABLE_CONFIRM_ACTION}`" in _text("exchange")
    assert f"`{UNVERIFIABLE_CONFIRM_ACTION}`" in _text(
        "decision"
    ) or f"action = {UNVERIFIABLE_CONFIRM_ACTION}" in _text("decision")


def test_expiry_warning_days_match_exchange_readme() -> None:
    assert f"`EXPIRY_WARNING_DAYS` = {EXPIRY_WARNING_DAYS} днів" in _text("exchange")


def test_api_timeout_and_note_length_match_docs() -> None:
    from app.api.system import KEYS_DB_TIMEOUT_MS
    from app.exchange.key_check import NOTE_MAX_LEN

    assert f"`KEYS_DB_TIMEOUT_MS` = {KEYS_DB_TIMEOUT_MS} мс" in _text("api")
    assert f"`KEYS_DB_TIMEOUT_MS` = {KEYS_DB_TIMEOUT_MS} мс" in _text("decision")
    assert f"`NOTE_MAX_LEN` = {NOTE_MAX_LEN} символи" in _text("exchange")
    assert f"обрізана до {NOTE_MAX_LEN} символів" in _text("decision")
