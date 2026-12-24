#!/usr/bin/env python3
"""Запобіжники для AI-агентів (Claude Code, Codex і Cursor).

Використання (stdin — JSON від інструмента):
  guard.py bash          Claude Code PreToolUse, matcher Bash
  guard.py edit          Claude Code PreToolUse, matcher Edit|Write|MultiEdit|NotebookEdit
  guard.py read          Claude Code PreToolUse, matcher Read
  guard.py codex-bash    Codex PreToolUse, matcher ^Bash$ (команда може містити й apply_patch)
  guard.py codex-edit    Codex PreToolUse, matcher ^apply_patch$ (шляхи беруться з тексту патча)
  guard.py cursor-shell  Cursor beforeShellExecution
  guard.py cursor-read   Cursor beforeReadFile

Claude Code: deny -> exit 2 + повідомлення в stderr; ask -> JSON permissionDecision=ask.
Codex: deny -> exit 2 + stderr. `ask` Codex не підтримує, тому таке рішення теж блокує (fail-closed):
  цю дію виконує людина сама. Окремого інструмента читання в Codex немає — файли читаються через
  shell, тому секрети там захищають правила SHELL_RULES.
Cursor: JSON {"permission": "allow" | "deny" | "ask", ...} у stdout.
Без зовнішніх залежностей; лише стандартна бібліотека.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(os.environ.get("CLAUDE_PROJECT_DIR") or os.environ.get("CURSOR_PROJECT_DIR") or Path(__file__).resolve().parents[2])

# ---------- правила для shell-команд ----------
DESTRUCTIVE_SQL = r"\b(?:DROP\s+(?:TABLE|DATABASE|SCHEMA)|TRUNCATE(?=\s|/\*|--|\\?\"\w)(?!\s+ON\b))"
# (regex, рішення, пояснення)
SHELL_RULES: list[tuple[str, str, str]] = [
    (r"(?:^|[\s/'\"=:<>])\.env(?!\.example\b)(?:\.[\w-]+)?\b", "deny",
     "Доступ до .env заборонено: там секрети. Використовуйте .env.example або попросіть користувача."),
    (r"(?:^|[\s/'\"=:<>])[\w.-]+\.(?:pem|key|p12|pfx)(?=$|[\s'\";|&)<>])", "deny",
     "Доступ до файлів ключів (*.pem, *.key, *.p12, *.pfx) заборонено."),
    (r"--force-takeover", "deny",
     "--force-takeover виконується лише людиною вручну після перевірки, що старий процес не працює (ТЗ §6.4)."),
    (r"\bapp[./]keys\b", "deny",
     "Підтвердження ключа біржі (python -m app.keys) виконує лише людина з терміналу після перевірки в кабінеті "
     "Bybit, що в ключа немає права виводу (ТЗ §14, рішення 0032). Агенту — ніколи, зокрема через pty/script/expect."),
    (r"\b(?:TRADING_MODE|BOT_MODE|MODE)=['\"]?live\b|\bBYBIT_TESTNET=['\"]?(?:false|0)\b|--mode[= ]live\b", "deny",
     "Запуск у режимі LIVE агентом заборонений. Live запускає лише людина через UI з підтвердженням."),
    (r"\bBYBIT_LIVE_API_(?:KEY|SECRET)\b", "deny",
     "Використання live-ключів агентом заборонене. Для перевірок — BYBIT_TESTNET_* або BYBIT_DEMO_*."),
    (r"docker\s+(?:compose\s+down\b.*\s-v\b|compose\s+down\b.*--volumes|volume\s+(?:rm|prune))|docker-compose\s+down\b.*\s-v\b", "deny",
     "Видалення Docker volume знищить дані БД (свічки, ордери, журнал)."),
    (r"git\s+push\b.*(?:--force\b|\s-f\b|--force-with-lease\b)", "deny",
     "Force-push заборонений."),
    (r"\brm\s+-[a-zA-Z]*r[a-zA-Z]*\s+(?:\./)?(?:models|apps/backend/migrations)(?:\s|/?$)", "deny",
     "Рекурсивне видалення models/ або migrations/ заборонене."),
    (r"\b(?:psql\b|execute\w*\()[\s\S]*" + DESTRUCTIVE_SQL, "ask",
     "Руйнівна SQL-команда. Підтвердіть, що це локальна dev/test БД."),
    (r"alembic\s+downgrade\b", "ask",
     "alembic downgrade змінює схему БД. Підтвердіть, що це dev/test БД."),
    (r"\b(?:pip|uv\s+pip)\s+install\b(?!.*-r\b)", "ask",
     "Встановлення пакета поза lock-файлом. Краще `uv add <pkg>` з поясненням, навіщо залежність."),
]

# Те саме перевіряє hook бази ai_kit_guard.py, і точніше: він розбирає команду, а не шукає слово. У Claude Code і Codex
# він працює поруч, тож ці правила лишаються для Cursor, якого база не підтримує, і на випадок, коли файлу бази немає.
KIT_GUARD = Path(__file__).resolve().with_name("ai_kit_guard.py")
SHARED_RULES: list[tuple[str, str, str]] = [
    (r"\brm\s+-[a-zA-Z]*r[a-zA-Z]*f?\s+(?:/|~|\$HOME|\.|\*)(?:\s|/?$)", "deny",
     "Рекурсивне видалення кореня чи домашньої теки заборонене."),
    (DESTRUCTIVE_SQL, "ask",
     "Руйнівна SQL-команда. Підтвердіть, що це локальна dev/test БД."),
    (r"git\s+(?:reset\s+--hard|clean\s+-[a-zA-Z]*f|checkout\s+--\s|restore\s+\.)", "ask",
     "Команда безповоротно відкидає локальні зміни."),
    (r"\brm\s+-[a-zA-Z]*r", "ask", "Рекурсивне видалення файлів."),
    (r"(?:curl|wget)\b[^|]*\|\s*(?:sudo\s+)?(?:ba|z)?sh\b", "ask", "Виконання скрипта з інтернету."),
]

# Заголовки файлів у патчі Codex `apply_patch` (формат V4A): Add/Update/Delete File і Move to.
PATCH_FILE_RE = re.compile(r"^\*\*\* (?:(?:Add|Update|Delete) File|Move to): (.+?)\s*$", re.MULTILINE)
SEVERITY = {"allow": 0, "ask": 1, "deny": 2}

SECRET_FILE_RE = re.compile(r"(?:^|/)\.env(?:\.(?!example$)[\w-]+)?$|\.(?:pem|key|p12|pfx)$|(?:^|/)secrets?/")


def rel(path: str) -> str:
    try:
        return str(Path(path).resolve().relative_to(ROOT.resolve()))
    except Exception:
        return path


def check_shell(cmd: str, *, beside_kit: bool = False) -> tuple[str, str]:
    """beside_kit: команду перевіряє ще й hook бази, тому спільних правил не повторюємо."""
    rules = SHELL_RULES if beside_kit and KIT_GUARD.is_file() else SHELL_RULES + SHARED_RULES
    return strictest([(decision, reason) for pattern, decision, reason in rules if re.search(pattern, cmd, flags=re.IGNORECASE)])


def is_git_tracked(path: Path) -> bool:
    try:
        r = subprocess.run(["git", "ls-files", "--error-unmatch", str(path)], cwd=ROOT,
                           check=False, capture_output=True, timeout=5)
        return r.returncode == 0
    except Exception:
        return False


def check_edit(file_path: str) -> tuple[str, str]:
    p = rel(file_path)
    if SECRET_FILE_RE.search(p):
        return "deny", f"Редагування файлу з секретами ({p}) заборонене."
    if p.startswith("models/") and not p.endswith((".gitkeep", "README.md")):
        return "deny", "Артефакти моделей у models/ генеруються лише пайплайном навчання і не редагуються вручну (ТЗ §5.4)."
    if p.startswith(".cursor/rules/"):
        return "deny", "Файли .cursor/rules/*.mdc генеруються. Редагуйте .claude/rules/*.md і запустіть python3 scripts/sync_ai_rules.py."
    if p.startswith(".codex/agents/"):
        return "deny", "Файли .codex/agents/*.toml генеруються. Редагуйте .claude/agents/*.md і запустіть python3 scripts/sync_ai_rules.py."
    if re.match(r"apps/backend/migrations/versions/.+\.py$", p):
        full = ROOT / p
        if full.exists() and is_git_tracked(full):
            return "deny", ("Ця міграція вже закомічена (вважається застосованою). Не редагуйте її — "
                            "створіть нову: uv run alembic revision -m '...'.")
    if p == "AppInfo.md":
        return "ask", "Зміна ТЗ (AppInfo.md). Підтвердіть, що це узгоджено."
    return "allow", ""


def check_read(file_path: str) -> tuple[str, str]:
    p = rel(file_path)
    if SECRET_FILE_RE.search(p):
        return "deny", f"Читання файлу з секретами ({p}) заборонене. Використовуйте .env.example."
    return "allow", ""


def patch_paths(patch: str, cwd: str) -> list[str]:
    """Шляхи файлів, які змінює патч `apply_patch`; відносні — від робочої теки агента."""
    paths = []
    for match in PATCH_FILE_RE.finditer(patch):
        path = Path(match.group(1))
        if not path.is_absolute() and cwd:
            path = Path(cwd) / path
        paths.append(str(path))
    return paths


def strictest(results: list[tuple[str, str]]) -> tuple[str, str]:
    worst = ("allow", "")
    for result in results:
        if SEVERITY[result[0]] > SEVERITY[worst[0]]:
            worst = result
    return worst


def codex_shell(cmd: str, cwd: str) -> tuple[str, str]:
    results = [check_shell(cmd, beside_kit=True)]
    if "*** Begin Patch" in cmd:
        results += [check_edit(p) for p in patch_paths(cmd, cwd)]
    return strictest(results)


def codex_edit(tool_input: dict[str, object], cwd: str) -> tuple[str, str]:
    paths = patch_paths(str(tool_input.get("command", "")), cwd)
    if tool_input.get("file_path"):
        paths.append(str(tool_input["file_path"]))
    return strictest([check_edit(p) for p in paths])


def codex_respond(decision: str, reason: str) -> int:
    if decision == "allow":
        return 0
    if decision == "ask":
        reason = (f"{reason} Codex не дає hook-у запитати підтвердження, тому дію заблоковано: "
                  "попросіть користувача виконати її самостійно.")
    print(f"ЗАБЛОКОВАНО запобіжником проєкту: {reason}", file=sys.stderr)
    return 2


def claude_respond(decision: str, reason: str) -> int:
    if decision == "deny":
        print(f"ЗАБЛОКОВАНО запобіжником проєкту: {reason}", file=sys.stderr)
        return 2
    if decision == "ask":
        print(json.dumps({"hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "ask",
            "permissionDecisionReason": reason,
        }}, ensure_ascii=False))
    return 0


def cursor_respond(decision: str, reason: str) -> int:
    out: dict[str, str] = {"permission": decision}
    if reason:
        out["userMessage"] = reason
        out["agentMessage"] = f"Заблоковано/потребує підтвердження запобіжником проєкту: {reason}"
    print(json.dumps(out, ensure_ascii=False))
    return 0


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        data = json.load(sys.stdin)
    except Exception:
        data = {}
    tool_input = data.get("tool_input") or {}

    if mode == "bash":
        return claude_respond(*check_shell(str(tool_input.get("command", "")), beside_kit=True))
    if mode == "edit":
        path = tool_input.get("file_path") or tool_input.get("notebook_path") or ""
        return claude_respond(*check_edit(str(path)))
    if mode == "read":
        return claude_respond(*check_read(str(tool_input.get("file_path", ""))))
    if mode == "codex-bash":
        cmd = tool_input.get("command", "")
        if isinstance(cmd, list):
            cmd = " ".join(str(part) for part in cmd)
        return codex_respond(*codex_shell(str(cmd), str(data.get("cwd") or "")))
    if mode == "codex-edit":
        return codex_respond(*codex_edit(tool_input, str(data.get("cwd") or "")))
    if mode == "cursor-shell":
        return cursor_respond(*check_shell(str(data.get("command", ""))))
    if mode == "cursor-read":
        return cursor_respond(*check_read(str(data.get("file_path", ""))))
    print(f"guard.py: невідомий режим {mode!r}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
