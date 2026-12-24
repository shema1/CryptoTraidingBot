#!/usr/bin/env python3
"""Нагадування ai-kit за файлом. Файл бази: змінюйте його в ai-kit, а не в проєкті.

Використання:
  claude | codex   PostToolUse, stdin — JSON від інструмента
  check            перевірити нагадування проєкту; друкує JSON зі списком проблем (для ai_kit.py audit)

Нагадування — в ai-kit.json у корені:
  "reminders": [{"paths": ["migrations/**"], "contains": "DROP", "text": "Застосованих міграцій не змінюй."}]
paths — шаблони шляхів від кореня (*, **, ?, {a,b}); contains — необов'язковий regex за новим текстом.

Для Codex сюди ж потрапляють .claude/rules/*.md з полем paths: Claude Code підвантажує їх сам, а Codex — ні.
Те саме нагадування повторюється не частіше ніж раз на 30 хвилин для кожного агента. Роботи hook не блокує.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(os.environ.get("CLAUDE_PROJECT_DIR") or Path(__file__).resolve().parents[2])
REPEAT = 30 * 60
PATCH_FILE_RE = re.compile(r"^\*\*\* (?:(?:Add|Update) File|Move to): (.+?)\s*$", re.MULTILINE)


def glob_regex(pattern: str) -> re.Pattern:
    out, i, depth = "", 0, 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out, i = out + "(?:.*/)?", i + 3
            continue
        if pattern.startswith("**", i):
            out, i = out + ".*", i + 2
            continue
        char = pattern[i]
        if char == "{":
            depth += 1
        elif char == "}" and depth:
            depth -= 1
            out, i = out + ")", i + 1
            continue
        out += {"*": "[^/]*", "?": "[^/]", "{": "(?:"}.get(char, "|" if char == "," and depth else re.escape(char))
        i += 1
    return re.compile(out)


def load_reminders() -> list[dict]:
    try:
        items = json.loads((ROOT / "ai-kit.json").read_text(encoding="utf-8-sig")).get("reminders", [])
    except FileNotFoundError:
        return []
    for item in items:
        paths = item["paths"]
        item["paths"] = [paths] if isinstance(paths, str) else paths
        item["regex"] = [glob_regex(p) for p in item["paths"]]
        re.compile(item.get("contains", ""))
        item["text"] = str(item["text"])
    return items


def rule_files() -> list[dict]:
    """.claude/rules/*.md з полем paths на початку файлу."""
    found = []
    for path in sorted((ROOT / ".claude/rules").rglob("*.md")):
        head = re.match(r"\ufeff?---\s*\n(.*?)\n---\s*(?:\n|$)", path.read_text(encoding="utf-8", errors="replace"), re.DOTALL)
        block = re.search(r"^paths:[ \t]*(.*(?:\n[ \t]*-[ \t].*)*)", head[1], re.MULTILINE) if head else None
        if not block:
            continue
        inline, *listed = block[1].split("\n")
        # Кома всередині {a,b} шаблонів не розділяє.
        raw = [line.strip()[1:] for line in listed] or re.split(r",(?![^{]*\})", inline.strip().strip("[]"))
        globs = [g for g in (item.strip().strip("'\"") for item in raw) if g]
        name = path.relative_to(ROOT).as_posix()
        found.append({"paths": globs, "regex": [glob_regex(g) for g in globs],
                      "text": f"для цього файлу діють правила `{name}`. Прочитай їх, якщо ще не читав у цій сесії."})
    return found


def rel(path: str, cwd: str) -> str:
    try:
        return (Path(cwd or ROOT) / path).resolve().relative_to(ROOT.resolve()).as_posix()
    except (ValueError, OSError):
        return ""


def changes(mode: str, tool: dict, cwd: str) -> list[tuple[str, str]]:
    """Змінені файли та їхній новий текст."""
    if mode == "codex":
        command = tool.get("command") or tool.get("input") or ""
        patch = command if isinstance(command, str) else "\n".join(map(str, command))
        marks = list(PATCH_FILE_RE.finditer(patch))
        ends = [m.start() for m in marks[1:]] + [len(patch)]
        return [(rel(m[1], cwd), "\n".join(line[1:] for line in patch[m.end():end].splitlines() if line.startswith("+")))
                for m, end in zip(marks, ends)]
    edits = [e for e in tool.get("edits") or [] if isinstance(e, dict)]
    parts = [tool.get("content"), tool.get("new_string"), tool.get("new_source"), *(e.get("new_string") for e in edits)]
    path = tool.get("file_path") or tool.get("notebook_path") or ""
    return [(rel(path, cwd), "\n".join(p for p in parts if isinstance(p, str)))] if path else []


def fresh(texts: list[str], data: dict) -> list[str]:
    """Прибирає те, що цей агент уже бачив нещодавно. Стан — у теці .git, у коміти не потрапляє."""
    try:
        found = subprocess.run(["git", "rev-parse", "--git-common-dir"], cwd=ROOT, capture_output=True, encoding="utf-8",
                               errors="replace", timeout=5, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return texts
    if found.returncode:
        return texts
    path, now = ROOT / found.stdout.strip() / "ai-kit-reminders.json", time.time()
    try:
        seen = {k: at for k, at in json.loads(path.read_text(encoding="utf-8")).items() if now - at < REPEAT}
    except (OSError, ValueError, AttributeError, TypeError):
        seen = {}
    who = f"{data.get('session_id')}/{data.get('agent_id')}"
    keys = {text: hashlib.sha256(f"{who}/{text}".encode()).hexdigest()[:16] for text in texts}
    new = [text for text in texts if keys[text] not in seen]
    if new:
        try:
            temporary = path.with_name(f"{path.name}.{os.getpid()}")
            temporary.write_text(json.dumps({**seen, **{keys[t]: now for t in new}}), encoding="utf-8")
            os.replace(temporary, path)
        except OSError:
            pass
    return new


def check() -> int:
    problems = []
    try:
        items = load_reminders()
    except Exception as error:
        print(json.dumps([f"ai-kit.json, поле reminders: {type(error).__name__}: {error}"], ensure_ascii=False))
        return 0
    listed = subprocess.run(["git", "-c", "core.quotepath=false", "ls-files", "--cached", "--others", "--exclude-standard"], cwd=ROOT,
                            capture_output=True, encoding="utf-8", errors="replace", stdin=subprocess.DEVNULL)
    files = listed.stdout.splitlines()
    for item in items + rule_files():
        for pattern, regex in zip(item["paths"], item["regex"]):
            if files and not any(regex.fullmatch(name) for name in files):
                problems.append(f"шаблону {pattern} не відповідає жоден файл ({item['text'][:60]}…)")
    print(json.dumps(problems, ensure_ascii=False))
    return 0


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else "claude"
    if mode == "check":
        return check()
    try:
        data = json.load(sys.stdin)
        changed = [c for c in changes(mode, data.get("tool_input") or {}, str(data.get("cwd") or "")) if c[0]]
    except (ValueError, AttributeError):
        return 0
    if not changed:
        return 0
    broken, items = "", []
    try:
        items = load_reminders()
    except Exception as error:
        broken = f"Нагадування з ai-kit.json не працюють: {type(error).__name__}: {error}"
    if mode == "codex":
        items += rule_files()
    texts = [f"{path}: {item['text']}" if len(changed) > 1 else item["text"] for item in items for path, text in changed
             if any(r.fullmatch(path) for r in item["regex"]) and re.search(item.get("contains", ""), text)]
    new = fresh(list(dict.fromkeys(texts)) + ([broken] if broken else []), data)
    out = {}
    if broken in new and broken:
        out["systemMessage"] = broken
        new.remove(broken)
    if new:
        out["hookSpecificOutput"] = {"hookEventName": "PostToolUse", "additionalContext":
                                     "Нагадування проєкту для щойно зміненого файлу:\n" + "\n".join(f"- {t}" for t in new)}
    if out:
        print(json.dumps(out, ensure_ascii=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
