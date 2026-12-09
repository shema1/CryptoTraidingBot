#!/usr/bin/env python3
"""Після редагування файлу агентом:
- *.py  -> ruff format + ruff check (проблеми повертаються агенту, щоб він їх виправив);
- .claude/rules/, .claude/agents/, .claude/skills/ -> перегенерувати копії для Cursor і Codex
  (scripts/sync_ai_rules.py).

Claude Code PostToolUse: exit 2 + stderr — показати проблеми агенту.
Codex PostToolUse (matcher ^apply_patch$): аргумент `codex`, шляхи — з тексту патча; exit 2 + stderr.
Cursor afterFileEdit: викликається з аргументом `cursor`, завжди exit 0.
Якщо ruff/uv ще не встановлені (етап 0) — тихо пропускає.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(os.environ.get("CLAUDE_PROJECT_DIR") or os.environ.get("CURSOR_PROJECT_DIR") or Path(__file__).resolve().parents[2])


def ruff_cmd(path: Path) -> list[str] | None:
    backend = ROOT / "apps" / "backend"
    if shutil.which("uv") and (backend / "pyproject.toml").exists() and backend in path.parents:
        return ["uv", "run", "--directory", str(backend), "ruff"]
    if shutil.which("ruff"):
        return ["ruff"]
    return None


def edited_paths(data: dict, codex: bool) -> list[Path]:
    tool_input = data.get("tool_input") or {}
    raw = [tool_input.get("file_path") or data.get("file_path") or ""]
    if codex:
        from guard import patch_paths  # той самий розбір патча, що й у запобіжнику

        raw += patch_paths(str(tool_input.get("command", "")), str(data.get("cwd") or ""))
    return [Path(p).resolve() for p in raw if p]


def lint(path: Path) -> str:
    if path.suffix != ".py" or not path.exists():
        return ""
    ruff = ruff_cmd(path)
    if not ruff:
        return ""
    subprocess.run([*ruff, "format", str(path)], check=False, capture_output=True, timeout=60)
    r = subprocess.run([*ruff, "check", "--output-format", "concise", str(path)],
                       check=False, capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        return f"ruff знайшов проблеми у {path.name}:\n{r.stdout.strip()}"
    return ""


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        data = json.load(sys.stdin)
    except Exception:
        return 0
    paths = edited_paths(data, codex=mode == "codex")
    problems = "\n".join(p for p in (lint(path) for path in paths) if p)

    try:
        sources = [(ROOT / ".claude" / d).resolve() for d in ("rules", "agents", "skills")]
        if any(src in path.parents for path in paths for src in sources):
            subprocess.run([sys.executable, str(ROOT / "scripts" / "sync_ai_rules.py")],
                           check=False, capture_output=True, timeout=60)
    except Exception:
        pass

    if problems and mode != "cursor":
        print(problems, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
