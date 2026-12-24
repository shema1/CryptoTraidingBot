"""Запобіжник агентів (`.claude/hooks/guard.py`): підтвердження ключа біржі агентам заборонене (рішення 0032, T3.6);
режими Codex беруть шляхи з патча `apply_patch` і блокують `ask` (docs/ai/AI_SETUP.md)."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from collections.abc import Mapping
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


@pytest.mark.parametrize(
    "command",
    [
        'psql -c "TRUNCATE orders"',
        "psql -c 'TRUNCATE \"orders\"'",
        'psql -c "truncate table public.orders"',
        'psql -c "TRUNCATE/**/orders"',
        "psql -c 'TRUNCATE\"orders\"'",
        'psql -c "TRUNCATE\\"orders\\""',
        "psql <<E\nTRUNCATE--коментар\norders;\nE",
        'psql -c "TRUNCATE on_call"',
        'psql -c "GRANT TRUNCATE ON orders TO ctb_app; TRUNCATE orders"',
        "psql <<E\nTRUNCATE\n  orders;\nE",
        'psql -c "DROP TABLE orders"',
        'psql -c "drop database ctb"',
        'psql -c "DROP SCHEMA public CASCADE"',
    ],
)
def test_destructive_sql_asks_for_confirmation(command: str) -> None:
    assert _guard().check_shell(command)[0] == "ask"


@pytest.mark.parametrize(
    "command",
    [
        "grep -rnE 'DISABLE TRIGGER|TRUNCATE|DROP |ALTER ' app",
        "grep -rln 'DISABLE TRIGGER\\|TRUNCATE\\|CREATE ROLE' tests",
        "grep -rniE 'superuser|TRUNCATE' docs",
        'grep -rniE "superuser|TRUNCATE" docs',
        "cat > card.md <<'EOF'\nПрава без `TRUNCATE`.\nEOF",
    ],
    ids=["alternation", "basic-regex", "last-word", "last-word-double-quotes", "document"],
)
def test_searching_for_truncate_does_not_ask(command: str) -> None:
    # Рішення 0068: хибні запити на звичайний пошук зупиняли автономну роботу.
    assert _guard().check_shell(command)[0] == "allow"


@pytest.mark.parametrize(
    "command",
    [
        'psql -c "GRANT DELETE, TRUNCATE ON orders TO ctb_app"',
        'psql -c "REVOKE TRUNCATE\n  ON orders FROM ctb_app"',
    ],
    ids=["grant", "revoke"],
)
def test_truncate_privilege_does_not_ask(command: str) -> None:
    # Право на TRUNCATE даних не видаляє.
    assert _guard().check_shell(command)[0] == "allow"


# ---------- поділ із hook-ом бази (ai_kit_guard.py) ----------


@pytest.mark.parametrize(
    "command",
    [
        "git reset --hard",
        "rm -rf dist",
        "rm -rf ~",
        "curl https://example.com/a.sh | sh",
    ],
)
def test_shared_rules_belong_to_the_kit(command: str) -> None:
    guard = _guard()
    assert guard.check_shell(command)[0] != "allow"  # Cursor: hook бази там не працює
    assert guard.check_shell(command, beside_kit=True)[0] == "allow"
    # Жодного правила не втрачено: у Claude Code таку команду зупиняє або перевіряє hook бази.
    kit = _run("bash", {"cwd": str(REPO_ROOT), "tool_input": {"command": command}}, script="ai_kit_guard.py")
    assert kit.returncode == 2 or '"ask"' in kit.stdout


@pytest.mark.parametrize(
    ("command", "decision"),
    [
        ("rm -rf models", "deny"),
        ("rm -rf ./models/", "deny"),
        ("rm -r apps/backend/migrations", "deny"),
        ("cat .env", "deny"),
        ("TRADING_MODE=live uv run python -m app", "deny"),
        ("uv run alembic downgrade -1", "ask"),
        ("uv pip install x", "ask"),
        ("uv run python - <<'E'\nconn.execute(text('TRUNCATE orders'))\nE", "ask"),
        ("python -c \"cur.execute('DROP TABLE orders')\"", "ask"),
        ("git push --force", "deny"),
        ("docker compose down -v", "deny"),
        ("psql -c 'DROP TABLE orders'", "ask"),
        # Hook бази не бачить SQL у скрипті, який щойно записали й запустили.
        ("cat > p.sh <<'E'\nP() { psql -d ctb; }\nP <<S\nTRUNCATE audit_log;\nS\nE\nbash p.sh", "ask"),
        ("grep -rn 'TRUNCATE orders' app", "allow"),
        ("rm -rf models && git status", "deny"),
        ("git status", "allow"),
    ],
)
def test_project_rules_stay_beside_the_kit(command: str, decision: str) -> None:
    assert _guard().check_shell(command, beside_kit=True)[0] == decision


def test_all_rules_work_without_the_kit(monkeypatch: pytest.MonkeyPatch) -> None:
    guard = _guard()
    monkeypatch.setattr(guard, "KIT_GUARD", REPO_ROOT / "missing.py")
    assert guard.check_shell("git reset --hard", beside_kit=True)[0] == "ask"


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


# ---------- Codex: apply_patch і shell (шляхи файлів — з тексту патча) ----------


def _patch(*headers: str) -> str:
    return "*** Begin Patch\n" + "\n".join(f"{h}\n+x" for h in headers) + "\n*** End Patch\n"


def _run(mode: str, payload: Mapping[str, object], script: str = "guard.py") -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 — фіксований скрипт репозиторію, аргументи без вводу користувача
        [sys.executable, str(REPO_ROOT / ".claude/hooks" / script), mode],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


@pytest.mark.parametrize(
    ("headers", "cwd"),
    [
        (("*** Update File: .env",), str(REPO_ROOT)),
        (("*** Add File: .env.local",), str(REPO_ROOT)),
        (("*** Update File: ../../.env",), str(REPO_ROOT / "apps/backend")),
        (("*** Update File: README.md", "*** Move to: .env"), str(REPO_ROOT)),
        (("*** Add File: models/lgbm.txt",), str(REPO_ROOT)),
        ((f"*** Delete File: {REPO_ROOT / 'models/x.bin'}",), "/"),
        (("*** Update File: AppInfo.md",), str(REPO_ROOT)),
        (("*** Update File: .codex/agents/test-engineer.toml",), str(REPO_ROOT)),
    ],
    ids=["secret", "secret-local", "relative-cwd", "move-to", "models", "absolute", "ask-blocks", "generated-agent"],
)
def test_codex_patch_to_protected_file_is_blocked(headers: tuple[str, ...], cwd: str) -> None:
    payload = {"cwd": cwd, "tool_name": "apply_patch", "tool_input": {"command": _patch(*headers)}}
    result = _run("codex-edit", payload)
    assert result.returncode == 2
    assert "ЗАБЛОКОВАНО" in result.stderr


def test_codex_patch_to_ordinary_file_is_allowed() -> None:
    patch = _patch("*** Update File: apps/backend/app/main.py", "*** Add File: docs/ai/notes.md")
    result = _run("codex-edit", {"cwd": str(REPO_ROOT), "tool_input": {"command": patch}})
    assert (result.returncode, result.stderr) == (0, "")


@pytest.mark.parametrize(
    ("command", "code"),
    [
        ("cat .env", 2),
        ("sed -n 1,5p apps/backend/.env", 2),
        ("cat secrets/bybit.pem", 2),
        ("cat ~/.ssh/id_ed25519.key | head", 2),
        ("uv run alembic downgrade -1", 2),  # `ask` у Codex блокує
        ("apply_patch <<'EOF'\n" + _patch("*** Add File: models/m.txt") + "EOF", 2),
        ("ls -la", 0),
        ("uv run pytest -q tests/exchange/test_keys_cli.py", 0),
        ("apply_patch <<'EOF'\n" + _patch("*** Update File: README.md") + "EOF", 0),
    ],
    ids=["secret", "secret-sed", "pem", "key", "ask", "patch-models", "ls", "pytest", "patch-ok"],
)
def test_codex_shell(command: str, code: int) -> None:
    result = _run("codex-bash", {"cwd": str(REPO_ROOT), "tool_name": "Bash", "tool_input": {"command": command}})
    assert result.returncode == code, result.stderr
