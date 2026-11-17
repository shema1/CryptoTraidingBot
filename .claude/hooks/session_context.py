#!/usr/bin/env python3
"""SessionStart-hook Claude Code (matcher `startup|clear|compact`): короткий стан роботи на початку контексту.

Після `/clear`, нової сесії або автоматичного стиснення контексту агент одразу бачить задачі в роботі,
незакомічені зміни й останні коміти. Без цього він витрачає кілька викликів, щоб відновити, де зупинився.
Вивід SessionStart-hook додається в контекст агента; обсяг — до ~40 рядків.
Секретів не виводить: лише заголовки задач з TASKS.md і вивід git (імена файлів, повідомлення комітів).
Будь-яка помилка — тихо пропускається (hook не повинен заважати старту сесії).
"""
from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

ROOT = Path(os.environ.get("CLAUDE_PROJECT_DIR") or Path(__file__).resolve().parents[2])
TASK_HEAD_RE = re.compile(r"^#### (T\S+) · (.*?)\s*`\[([~!])\]`\s*$")


def git(*args: str) -> list[str]:
    try:
        r = subprocess.run(["git", *args], cwd=ROOT, check=False, capture_output=True, text=True, timeout=5)
    except Exception:  # noqa: BLE001 — без git просто нічого не показуємо
        return []
    return r.stdout.splitlines() if r.returncode == 0 else []


def active_tasks() -> list[str]:
    try:
        lines = (ROOT / "docs" / "ai" / "TASKS.md").read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    out = []
    for n, line in enumerate(lines, 1):
        m = TASK_HEAD_RE.match(line)
        if m:
            out.append(f"  [{m.group(3)}] {m.group(1)} · {m.group(2)} (TASKS.md:{n})")
    return out


def main() -> int:
    parts = ["Стан проєкту (hook session_context.py):"]
    tasks = active_tasks()
    parts.append("Задачі в роботі / заблоковані:" if tasks else "Задач у роботі `[~]` немає.")
    parts.extend(tasks)
    status = git("status", "--short")
    if status:
        parts.append(f"Незакомічені зміни ({len(status)}):")
        parts.extend(f"  {s}" for s in status[:15])
        if len(status) > 15:
            parts.append(f"  … і ще {len(status) - 15}")
    branch = git("branch", "--show-current")
    log = git("log", "--oneline", "-5")
    if log:
        parts.append(f"Останні коміти ({branch[0] if branch else '?'}):")
        parts.extend(f"  {c[:140]}" for c in log)
    parts.append("Опис задачі — її блок у docs/ai/TASKS.md (читати точково); закриті — docs/ai/tasks/T<ID>.md.")
    print("\n".join(parts))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception:  # noqa: BLE001 — hook не блокує старт сесії
        raise SystemExit(0) from None
