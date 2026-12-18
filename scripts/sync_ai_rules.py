#!/usr/bin/env python3
"""Генерує налаштування Cursor і Codex з єдиного джерела в .claude/.

- .claude/rules/*.md   → .cursor/rules/*.mdc   (правила Cursor);
- .claude/agents/*.md  → .codex/agents/*.toml  (субагенти Codex);
- .claude/skills/<n>/  → .agents/skills/<n>    (симлінк: Codex читає скіли з .agents/skills/).

Джерело істини — .claude/. Згенеровані файли не редагуються вручну.
Запуск:  python3 scripts/sync_ai_rules.py          # згенерувати
         python3 scripts/sync_ai_rules.py --check  # перевірити, що все актуальне (для pre-commit/CI)
"""
from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path

import yaml  # PyYAML

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / ".claude" / "rules"
DST = ROOT / ".cursor" / "rules"
AGENTS_SRC = ROOT / ".claude" / "agents"
AGENTS_DST = ROOT / ".codex" / "agents"
SKILLS_SRC = ROOT / ".claude" / "skills"
SKILLS_DST = ROOT / ".agents" / "skills"
HEADER = "<!-- ЗГЕНЕРОВАНО scripts/sync_ai_rules.py з .claude/rules/{name}. Не редагувати вручну. -->\n\n"
TOML_HEADER = "# ЗГЕНЕРОВАНО scripts/sync_ai_rules.py з .claude/agents/{name}. Не редагувати вручну.\n"
# Рівні зусиль Claude Code → model_reasoning_effort Codex (у Codex немає `max`).
EFFORT = {"low": "low", "medium": "medium", "high": "high", "xhigh": "xhigh", "max": "xhigh"}

ALWAYS_ON = """---
description: Базові інструкції проєкту (завжди активні)
alwaysApply: true
---
<!-- ЗГЕНЕРОВАНО scripts/sync_ai_rules.py. Не редагувати вручну. -->

# Проєкт: Crypto Trading Bot (реальні гроші)

- Головні інструкції та інваріанти: @AGENTS.md. Повне ТЗ: @AppInfo.md. План і статуси задач — у Linear (проєкт TradingBot, рішення 0063); індекс карток: @docs/ai/TASKS.md.
- Перед початком роботи знайди свою задачу (issue Linear або картку docs/ai/tasks/<ID>.md через docs/ai/TASKS.md) і перевір рекомендовану модель. Якщо поточна модель слабша за рекомендовану для R3/R2 задачі — попередь користувача.
- Для задач R3 (торгове ядро, ризик, захист, звірка, Emergency Stop): спочатку план (Plan mode), потім тести, потім код; після — рев'ю skill `safety-check`.
- Ніколи не читай і не змінюй .env, не редагуй застосовані міграції та артефакти в models/.
- На mainnet — лише read-only запити до публічних ринкових даних без ключів. Ордери, приватні ендпоінти й live-ключі — ніколи.
"""


def split_frontmatter(text: str) -> tuple[dict, str]:
    if not text.startswith("---"):
        return {}, text
    _, fm, body = text.split("---", 2)
    return (yaml.safe_load(fm) or {}), body.lstrip("\n")


def render(src: Path) -> str:
    meta, body = split_frontmatter(src.read_text(encoding="utf-8"))
    paths = meta.get("paths") or []
    lines = ["---", f"description: {meta.get('description', src.stem)}"]
    if paths:
        lines.append(f"globs: {','.join(paths)}")
        lines.append("alwaysApply: false")
    else:
        lines.append("alwaysApply: true")
    lines.append("---")
    return "\n".join(lines) + "\n" + HEADER.format(name=src.name) + body


def toml_multiline(text: str) -> str:
    """Багаторядковий базовий рядок TOML; лапки й зворотні скісні екрануються, тож вміст довільний."""
    return '"""\n' + text.replace("\\", "\\\\").replace('"', '\\"') + '"""'


def render_codex_agent(src: Path) -> str:
    meta, body = split_frontmatter(src.read_text(encoding="utf-8"))
    lines = [
        TOML_HEADER.format(name=src.name).rstrip("\n"),
        f"name = {json.dumps(meta.get('name', src.stem), ensure_ascii=False)}",
        f"description = {json.dumps(meta.get('description', ''), ensure_ascii=False)}",
    ]
    effort = EFFORT.get(str(meta.get("effort", "")))
    if effort:
        lines.append(f'model_reasoning_effort = "{effort}"')
    lines.append(f"developer_instructions = {toml_multiline(body)}")
    return "\n".join(lines) + "\n"


def build() -> dict[Path, str]:
    out = {DST / "00-project.mdc": ALWAYS_ON}
    for src in sorted(SRC.glob("*.md")):
        out[DST / f"{src.stem}.mdc"] = render(src)
    for src in sorted(AGENTS_SRC.glob("*.md")):
        out[AGENTS_DST / f"{src.stem}.toml"] = render_codex_agent(src)
    return out


def skill_links() -> dict[Path, str]:
    """Симлінк у .agents/skills/ → відносна ціль у .claude/skills/ (працює в будь-якій копії репозиторію)."""
    return {
        SKILLS_DST / d.name: os.path.relpath(d, SKILLS_DST)
        for d in sorted(SKILLS_SRC.iterdir())
        if (d / "SKILL.md").is_file()
    }


def generated_dirs() -> list[tuple[Path, str]]:
    return [(DST, "*.mdc"), (AGENTS_DST, "*.toml")]


def check(files: dict[Path, str], links: dict[Path, str]) -> int:
    stale = [p for p, c in files.items() if not p.exists() or p.read_text(encoding="utf-8") != c]
    extra = [p for d, pattern in generated_dirs() for p in d.glob(pattern) if p not in files]
    bad_links = [p for p, target in links.items() if not p.is_symlink() or os.readlink(p) != target]
    extra_links = [p for p in SKILLS_DST.glob("*") if p not in links] if SKILLS_DST.exists() else []
    for p in stale + extra + bad_links + extra_links:
        print(f"неактуально: {p.relative_to(ROOT)}")
    if stale or extra or bad_links or extra_links:
        print("Запустіть: python3 scripts/sync_ai_rules.py")
        return 1
    return 0


def write(files: dict[Path, str], links: dict[Path, str]) -> None:
    for directory, pattern in generated_dirs():
        directory.mkdir(parents=True, exist_ok=True)
        for p in directory.glob(pattern):
            if p not in files:
                p.unlink()
    for p, c in files.items():
        if not p.exists() or p.read_text(encoding="utf-8") != c:
            p.write_text(c, encoding="utf-8")
            print(f"записано {p.relative_to(ROOT)}")

    SKILLS_DST.mkdir(parents=True, exist_ok=True)
    for p in SKILLS_DST.iterdir():
        if p not in links or not p.is_symlink() or os.readlink(p) != links[p]:
            # .agents/skills/ — згенерована тека: застарілий запис (файл, тека-копія чи симлінк) замінюється.
            if p.is_symlink() or p.is_file():
                p.unlink()
            else:
                shutil.rmtree(p)
    for p, target in links.items():
        if not p.is_symlink():
            p.symlink_to(target, target_is_directory=True)
            print(f"симлінк {p.relative_to(ROOT)} → {target}")


def main() -> int:
    files, links = build(), skill_links()
    if "--check" in sys.argv:
        return check(files, links)
    write(files, links)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
