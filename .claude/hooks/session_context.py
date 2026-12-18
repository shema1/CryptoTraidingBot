#!/usr/bin/env python3
"""SessionStart-hook Claude Code (matcher `startup|clear|compact`): короткий стан роботи на початку контексту.

Після `/clear`, нової сесії або автоматичного стиснення контексту агент одразу бачить, над якими задачами
йшла робота: картки `docs/ai/tasks/<ID>.md`, змінені в незакомічених змінах і в останніх комітах, з issue
Linear, «Наступним кроком», «Перевірка власником» і позначкою питань; далі — незакомічені зміни й останні
коміти. Статусів задач у репозиторії немає: план, порядок і статуси — у Linear (рішення 0063), тож hook
показує лише те, що видно з git, а не «що в роботі».
Вивід SessionStart-hook додається в контекст агента; обсяг — до ~60 рядків.
Секретів не виводить: лише заголовки й рядки живої частини карток і вивід git (імена файлів, повідомлення
комітів).
Будь-яка помилка — тихо пропускається (hook не повинен заважати старту сесії).
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path
from types import ModuleType

ROOT = Path(os.environ.get("CLAUDE_PROJECT_DIR") or Path(__file__).resolve().parents[2])
CARD_PATH_RE = re.compile(r"(?:^|\s)docs/ai/tasks/([TD][^/\s]+)\.md$")
NEXT_STEP_CHARS = 200
RECENT_COMMITS = 10
MAX_CARDS = 6


def git(*args: str) -> list[str]:
    try:
        r = subprocess.run(["git", *args], cwd=ROOT, check=False, capture_output=True, text=True, timeout=5)
    except Exception:  # noqa: BLE001 — без git просто нічого не показуємо
        return []
    return r.stdout.splitlines() if r.returncode == 0 else []


def shorten(text: str) -> str:
    return text if len(text) <= NEXT_STEP_CHARS else text[: NEXT_STEP_CHARS - 1].rstrip() + "…"


def check_tasks() -> ModuleType:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
    import check_tasks  # формат індексу й картки описано в одному місці

    return check_tasks


def recent_card_ids() -> list[str]:
    """ID карток з незакомічених змін, потім з останніх комітів — без повторів, до `MAX_CARDS`."""
    paths = git("status", "--porcelain", "--", "docs/ai/tasks")
    paths += git("log", f"-{RECENT_COMMITS}", "--name-only", "--format=", "--", "docs/ai/tasks")
    ids: list[str] = []
    for line in paths:
        m = CARD_PATH_RE.search(line.strip())
        if m and m.group(1) not in ids:
            ids.append(m.group(1))
    return ids[:MAX_CARDS]


def linear_by_id() -> dict[str, str]:
    try:
        text = (ROOT / "docs" / "ai" / "TASKS.md").read_text(encoding="utf-8")
        return {tid: row.linear for tid, row in check_tasks().parse_index(text).rows.items()}
    except Exception:  # noqa: BLE001 — без індексу лишаються самі картки
        return {}


def card_block(task_id: str, linear: str) -> list[str]:
    """Рядок картки з issue Linear і позначкою питань, під ним «далі» та «перевірити» (якщо є)."""
    where = f"docs/ai/tasks/{task_id}.md"
    try:
        ct = check_tasks()
        text = (ROOT / where).read_text(encoding="utf-8")
        title = ct.parse_card(text).title
        summary = ct.live_summary(text)
    except Exception:  # noqa: BLE001 — картку видалено чи перейменовано: лише ID
        return [f"  {task_id} ({where})"]
    link = f" · Linear {linear}" if linear and linear != "—" else (" · закрита" if linear == "—" else "")
    mark = " · є питання до власника" if summary.has_questions else ""
    out = [f"  {task_id} · {title}{link} ({where}){mark}"]
    if summary.next_step not in ("", "—", "-"):
        out.append(f"      далі: {shorten(summary.next_step)}")
    if summary.owner_check:
        out.append(f"      перевірити: {shorten(summary.owner_check)}")
    return out


def recent_cards() -> list[str]:
    linear = linear_by_id()
    out: list[str] = []
    for task_id in recent_card_ids():
        out.extend(card_block(task_id, linear.get(task_id, "")))
    return out


def main() -> int:
    parts = ["Стан проєкту (hook session_context.py):"]
    cards = recent_cards()
    if cards:
        parts.append("Картки, змінені останніми (незакомічене й останні коміти):")
        parts.extend(cards)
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
    parts.append(
        "План, порядок і статуси задач — у Linear (проєкт TradingBot, епіки GEN; рішення 0063), наступну задачу "
        "бере /next-task. Опис і стан — картка docs/ai/tasks/<ID>.md: читати лише до «## Журнал» "
        "(sed '/^## Журнал/q' <картка>)."
    )
    print("\n".join(parts))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception:  # noqa: BLE001 — hook не блокує старт сесії
        raise SystemExit(0) from None
