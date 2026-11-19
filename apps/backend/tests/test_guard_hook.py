"""Запобіжник агентів (`.claude/hooks/guard.py`): підтвердження ключа біржі агентам заборонене (рішення 0032, T3.6)."""

from __future__ import annotations

import importlib.util
from types import ModuleType

import pytest

from app.core.config import REPO_ROOT


def _guard() -> ModuleType:
    spec = importlib.util.spec_from_file_location("ctb_guard", REPO_ROOT / ".claude/hooks/guard.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "command",
    [
        "uv run python -m app.keys confirm --account a --reason перевірено-вручну",
        "script -q /dev/null uv run python -m app.keys confirm --account a --reason x",
        "python -m 'app.keys' confirm",
        'python -m"app.keys" confirm',
        "python -c 'from app.keys import main; main()'",
        "python -c \"import runpy; runpy.run_module('app.keys', run_name='__main__')\"",
        "cd apps/backend && python app/keys.py confirm",
        "expect -c 'spawn uv run python -m app.keys confirm'",
    ],
    ids=["plain", "script-pty", "quoted", "no-space", "import", "runpy", "path", "expect"],
)
def test_agents_cannot_run_the_key_confirmation(command: str) -> None:
    decision, reason = _guard().check_shell(command)
    assert decision == "deny"
    assert "0032" in reason


@pytest.mark.parametrize(
    "command",
    [
        "uv run python -m app",
        "uv run pytest -q tests/exchange/test_keys_cli.py",
        "uv run python -m app.jobs.enqueue market-data",
        "git add apps/backend/app",
    ],
    ids=["backend", "tests", "enqueue", "git-add-dir"],
)
def test_other_commands_are_not_blocked_by_the_key_rule(command: str) -> None:
    assert _guard().check_shell(command)[0] == "allow"


def test_only_the_cli_writes_the_confirmation_action() -> None:
    # `actor = cli` — мітка, а не автентифікація: запис дії підтвердження має бути лише в CLI (рев'ю T3.6, раунд 2).
    app_dir = REPO_ROOT / "apps/backend/app"
    writers = sorted(
        str(path.relative_to(app_dir))
        for path in app_dir.rglob("*.py")
        if "action=UNVERIFIABLE_CONFIRM_ACTION" in path.read_text(encoding="utf-8")
    )
    assert writers == ["keys.py"]
    mentions = sorted(
        str(path.relative_to(app_dir))
        for path in app_dir.rglob("*.py")
        if "UNVERIFIABLE_CONFIRM_ACTION" in path.read_text(encoding="utf-8")
    )
    assert mentions == ["exchange/accounts.py", "keys.py"]
