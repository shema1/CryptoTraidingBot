#!/usr/bin/env python3
"""Затримка для нових пакетів, PreToolUse. Файл бази: змінюйте його в ai-kit, а не в проєкті.

Команда, що додає чи оновлює пакети, проходить лише тоді, коли npm, uv або pip налаштовано не брати щойно
випущені версії. Встановлення за наявним lock-файлом (npm ci, npm install, uv sync) не чіпаємо.
Аргумент: claude (уміє питати підтвердження) або codex (не вміє, тому запитання теж блокує).

Не перевіряє pnpm, yarn, bun, npx, uvx і пакети з git чи за посиланням.
"""
from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

DAYS = 7
NPM_MIN = (11, 10)  # перша версія npm з min-release-age; старіша мовчки пропустить цей рядок
NPM_ADD = {"install", "i", "in", "ins", "inst", "insta", "instal", "isnt", "isnta", "isntal", "isntall", "add"}
NPM_UPDATE = {"update", "up", "upgrade", "udpate"}
VALUE_FLAGS = {"--prefix", "-C", "-w", "--workspace", "--registry", "--tag", "--omit", "--include", "--loglevel", "--cache",
               "--directory", "--project", "--package", "--group", "--extra", "--optional", "--index", "--index-url", "-i",
               "--extra-index-url", "--default-index", "--python", "-p", "-r", "--requirement", "--requirements", "-c", "--constraint",
               "--constraints", "-e", "--editable", "-t", "--target", "--bounds", "--branch", "--rev", "--marker", "-m",
               "--min-release-age", "--before", "--exclude-newer", "--exclude-newer-package", "--uploaded-prior-to"}
Verdict = tuple[str, str]
OK: Verdict = ("allow", "")


def run(command: list[str], cwd: Path) -> str:
    program = shutil.which(command[0])
    if not program:
        return ""
    try:
        done = subprocess.run([program, *command[1:]], cwd=cwd, capture_output=True, encoding="utf-8", errors="replace",
                              timeout=8, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return ""
    return done.stdout.strip() if done.returncode == 0 else ""


def split(command: str) -> list[list[str]]:
    parts = []
    for text in re.split(r"&&|\|\||[;|&\n()]", command.replace("\\\n", " ")):
        try:
            words = shlex.split(text)
        except ValueError:
            words = text.split()
        if words:
            parts.append(words)
    return parts


def parse(words: list[str]) -> tuple[list[str], dict[str, str]]:
    """Звичайні слова окремо, прапорці зі значеннями окремо."""
    plain, flags, i = [], {}, 0
    while i < len(words):
        word = words[i]
        if word.startswith("-") and len(word) > 1:
            name, sep, value = word.partition("=")
            if not sep and name in VALUE_FLAGS and i + 1 < len(words):
                i += 1
                value = words[i]
            flags[name] = value
        else:
            plain.append(word)
        i += 1
    return plain, flags


def is_package(word: str) -> bool:
    return not re.match(r"[./~]|[A-Za-z]:[\\/]|file:|\$", word)


def npm(plain: list[str], flags: dict[str, str], folder: Path, env: dict[str, str]) -> Verdict:
    action = plain[0] if plain else ""
    if not (action in NPM_UPDATE or action in NPM_ADD and any(map(is_package, plain[1:]))):
        return OK
    age = flags.get("--min-release-age", env.get("npm_config_min_release_age"))
    if age is not None and not positive(age):
        return "ask", "Команда вимикає затримку для нових версій пакетів npm."
    if "--before" in flags:
        return OK
    version = tuple(int(n) for n in re.findall(r"\d+", run(["npm", "--version"], folder))[:2])
    if version and version < NPM_MIN:
        return "deny", (f"npm {'.'.join(map(str, version))} не вміє відкладати нові версії. Потрібен npm "
                        f"{'.'.join(map(str, NPM_MIN))} або новіший: попросіть власника оновити.")
    if positive(age or run(["npm", "config", "get", "min-release-age"], folder)):
        return OK
    return "deny", (f"npm може взяти щойно випущений пакет. Додайте в .npmrc проєкту рядок min-release-age={DAYS} "
                    "і повторіть команду.")


def positive(value: str) -> bool:
    return bool(re.fullmatch(r"\d+(?:\.\d+)?", value.strip())) and float(value) > 0


def uv(plain: list[str], flags: dict[str, str], folder: Path, env: dict[str, str]) -> Verdict:
    packages = plain[2:] if plain[:2] == ["pip", "install"] else plain[1:] if plain[:1] == ["add"] else []
    upgrade = plain[:1] in (["lock"], ["sync"]) and flags.keys() & {"-U", "--upgrade", "-P", "--upgrade-package"}
    if not (any(map(is_package, packages)) or upgrade):
        return OK
    if "--exclude-newer-package" in flags:
        return "ask", "Команда робить виняток із затримки для нових версій пакета."
    if flags.get("--exclude-newer") or env.get("UV_EXCLUDE_NEWER") or uv_configured(folder):
        return OK
    return "deny", (f"uv може взяти щойно випущений пакет. Додайте в pyproject.toml, розділ [tool.uv], рядок "
                    f"exclude-newer = \"{DAYS} days\" і повторіть команду.")


def uv_configured(folder: Path) -> bool:
    for place in (folder, *folder.parents):
        for name, section in (("uv.toml", ""), ("pyproject.toml", "tool.uv")):
            try:
                text = (place / name).read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            current = ""
            for line in text.splitlines():
                if header := re.match(r"\s*\[+\s*([^\]]+?)\s*\]+\s*(?:#.*)?$", line):
                    current = header[1]
                elif current == section and re.match(r"\s*exclude-newer\s*=\s*[\"']\S", line):
                    return True
        if (place / ".git").exists():
            break
    return False


def pip(plain: list[str], flags: dict[str, str], env: dict[str, str]) -> Verdict:
    if plain[:1] != ["install"] or not any(map(is_package, plain[1:])):
        return OK
    if flags.get("--uploaded-prior-to") or env.get("PIP_UPLOADED_PRIOR_TO"):
        return OK
    return "deny", f"pip може взяти щойно випущений пакет. Додайте --uploaded-prior-to=P{DAYS}D і повторіть команду."


def check(command: str, cwd: Path) -> Verdict:
    folder, env, worst = cwd, dict(os.environ), OK
    for words in split(command):
        local = dict(env)
        while words and (words[0] in ("sudo", "command", "env", "exec", "time", "export") or re.match(r"\w+=", words[0])):
            name, sep, value = words[0].partition("=")
            if sep:
                local[name] = value
            words = words[1:]
        if not words:
            env = local  # «export X=…» діє й на наступні команди
            continue
        if words[0] == "cd" and len(words) > 1:
            folder = folder / Path(words[1]).expanduser()
            continue
        if words[:2] == ["uv", "run"]:
            words = [w for w in words[2:] if not w.startswith("-")] if "pip" in words else words
        if re.fullmatch(r"python[\d.]*", Path(words[0]).name) and words[1:3] == ["-m", "pip"]:
            words = words[2:]
        tool, (plain, flags) = Path(words[0]).name, parse(words[1:])
        where = folder / next((flags[f] for f in ("--prefix", "-C", "--directory", "--project") if flags.get(f)), "")
        where = where if where.is_dir() else folder if folder.is_dir() else cwd
        found = (npm(plain, flags, where, local) if tool == "npm" else uv(plain, flags, where, local) if tool == "uv"
                 else pip(plain, flags, local) if re.fullmatch(r"pip[\d.]*", tool) else OK)
        if found[0] == "deny" or worst[0] == "allow":
            worst = found
        if worst[0] == "deny":
            break
    return worst


def main() -> int:
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace")
    try:
        data = json.load(sys.stdin)
        command = data["tool_input"]["command"]
    except (ValueError, KeyError, TypeError):
        return 0
    command = " ".join(map(str, command)) if isinstance(command, list) else str(command)
    if not re.search(r"\b(?:npm|uv|pip[\d.]*)\s", command):
        return 0
    decision, reason = check(command, Path(str(data.get("cwd") or os.getcwd())))
    if decision == "allow":
        return 0
    if decision == "ask" and sys.argv[1:] == ["claude"]:
        print(json.dumps({"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "ask",
                                                 "permissionDecisionReason": reason}}, ensure_ascii=False))
        return 0
    if decision == "ask":
        reason += " Потрібна згода власника: попросіть його виконати команду самостійно."
    print(f"ЗАБЛОКОВАНО ai-kit: {reason}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
