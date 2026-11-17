#!/usr/bin/env python3
"""Виносить примітки виконаних задач з `docs/ai/TASKS.md` у `docs/ai/tasks/T<ID>.md` (задача T0.10).

Навіщо: `TASKS.md` читається на початку кожної задачі (`/next-task`), а примітки закритих задач
(рев'ю, виправлення, передані вимоги) займали понад 80 % файлу й витрачали контекст агента.

Що робить для кожної задачі зі статусом `[x]`:
- у `TASKS.md` лишаються заголовок і пункт «Ризик» (модель, ТЗ);
- решта пунктів («Зробити», «Готово, коли», «Передано з попередніх задач», примітки, рев'ю, виправлення,
  перевірки, документація) переноситься **дослівно** в `docs/ai/tasks/T<ID>.md`
  (дописується в кінець, якщо файл уже є);
- на місці першого перенесеного пункту з'являється рядок-посилання `- **Примітки й рев'ю:** ...`.

Задачі `[ ]`, `[~]`, `[!]` не змінюються. Повторний запуск ідемпотентний.
Перед записом скрипт перевіряє, що жоден рядок не втрачено й не продубльовано; інакше нічого не пише.

Використання:
  python3 scripts/split_task_notes.py           # перенести
  python3 scripts/split_task_notes.py --check   # лише перевірити (exit 1, якщо є що переносити або файл завеликий)
"""
from __future__ import annotations

import re
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TASKS = ROOT / "docs" / "ai" / "TASKS.md"
NOTES_DIR = ROOT / "docs" / "ai" / "tasks"

TASK_HEAD_RE = re.compile(r"^#### (T\d+\.\d+[^\s]*) · (.*?)\s*`\[(.)\]`\s*$")
SECTION_RE = re.compile(r"^#{2,4} ")
BULLET_RE = re.compile(r"^- \*\*([^*]+?)\*\*")
LINK_KEY = "Опис і примітки"
KEEP_KEYS = ("Ризик", LINK_KEY)
MAX_BYTES = 160 * 1024  # див. T0.10: відкриті задачі лишаються повністю; агент читає файл частинами


def link_line(task_id: str) -> str:
    return f"- **{LINK_KEY}:** [`docs/ai/tasks/{task_id}.md`](tasks/{task_id}.md)"


@dataclass
class Task:
    task_id: str
    title: str
    status: str
    head: str
    groups: list[list[str]] = field(default_factory=list)  # пункт = рядок «- **…**» + рядки-продовження
    tail: list[str] = field(default_factory=list)  # порожні рядки в кінці блоку


def key_of(group: list[str]) -> str | None:
    m = BULLET_RE.match(group[0])
    return m.group(1).rstrip(":").strip() if m else None


def keep(group: list[str]) -> bool:
    key = key_of(group)
    return key is None or key.startswith(KEEP_KEYS)


def parse(lines: list[str]) -> list[str | Task]:
    """Розбиває файл на рядки поза задачами (str) і блоки задач (Task)."""
    out: list[str | Task] = []
    cur: Task | None = None
    for line in lines:
        m = TASK_HEAD_RE.match(line)
        if m:
            cur = Task(m.group(1), m.group(2), m.group(3), line)
            out.append(cur)
            continue
        if SECTION_RE.match(line):
            cur = None
        if cur is None:
            out.append(line)
            continue
        if line == "":
            cur.tail.append(line)
            continue
        if cur.tail:  # текст після порожнього рядка всередині блоку — продовження останнього пункту
            if cur.groups:
                cur.groups[-1].extend(cur.tail)
            else:
                cur.groups.append(list(cur.tail))
            cur.tail = []
        if BULLET_RE.match(line) or not cur.groups:
            cur.groups.append([line])
        else:
            cur.groups[-1].append(line)
    return out


def split(text: str) -> tuple[str, dict[str, tuple[str, list[str]]]]:
    lines = text.split("\n")
    new_lines: list[str] = []
    moved: dict[str, tuple[str, list[str]]] = {}
    for item in parse(lines):
        if isinstance(item, str):
            new_lines.append(item)
            continue
        new_lines.append(item.head)
        to_move: list[str] = []
        linked = any(key_of(g) == LINK_KEY for g in item.groups)
        for group in item.groups:
            if item.status != "x" or keep(group):
                new_lines.extend(group)
                continue
            if not linked:
                new_lines.append(link_line(item.task_id))
                linked = True
            to_move.extend(group)
        new_lines.extend(item.tail)
        if to_move:
            moved[item.task_id] = (item.title, to_move)
    new_text = "\n".join(new_lines)
    verify_lossless(lines, new_lines, moved)
    return new_text, moved


def verify_lossless(old: list[str], new: list[str], moved: dict[str, tuple[str, list[str]]]) -> None:
    links = {link_line(t) for t in moved}
    added = Counter(line for line in new if line in links) - Counter(line for line in old if line in links)
    rebuilt = Counter(new) - added
    for _, chunk in moved.values():
        rebuilt.update(chunk)
    if rebuilt != Counter(old):
        diff = (Counter(old) - rebuilt) + (rebuilt - Counter(old))
        sample = "\n".join(list(diff)[:5])
        raise SystemExit(f"Перевірку без втрат не пройдено; нічого не записано. Розбіжні рядки:\n{sample}")


def notes_header(task_id: str, title: str) -> str:
    return (
        f"# {task_id} · {title} — примітки виконання\n\n"
        "> Перенесено дослівно з `docs/ai/TASKS.md` скриптом `scripts/split_task_notes.py`. "
        "У `TASKS.md` лишились заголовок, рядок «Ризик» і посилання сюди.\n"
    )


def main() -> int:
    check = "--check" in sys.argv[1:]
    text = TASKS.read_text(encoding="utf-8")
    new_text, moved = split(text)
    size = len(new_text.encode("utf-8"))
    if check:
        problems = []
        if moved:
            problems.append(f"примітки виконаних задач ще в TASKS.md: {', '.join(moved)}")
        if size > MAX_BYTES:
            problems.append(f"TASKS.md {size // 1024} КБ > {MAX_BYTES // 1024} КБ")
        missing = [m for m in re.findall(r"\(tasks/(T[^)]+)\.md\)", text) if not (NOTES_DIR / f"{m}.md").exists()]
        if missing:
            problems.append(f"немає файлів приміток: {', '.join(missing)}")
        if problems:
            hint = "Запустіть python3 scripts/split_task_notes.py"
            print(f"split_task_notes --check: {'; '.join(problems)}. {hint}")
            return 1
        print(f"split_task_notes --check: OK ({size // 1024} КБ)")
        return 0
    if not moved:
        print(f"Нічого переносити. TASKS.md: {size // 1024} КБ")
        return 0
    NOTES_DIR.mkdir(parents=True, exist_ok=True)
    for task_id, (title, chunk) in moved.items():
        path = NOTES_DIR / f"{task_id}.md"
        body = "\n".join(chunk).rstrip("\n") + "\n"
        if path.exists():
            prev = path.read_text(encoding="utf-8").rstrip("\n")
            path.write_text(prev + "\n\n" + body, encoding="utf-8")
        else:
            path.write_text(notes_header(task_id, title) + "\n" + body, encoding="utf-8")
        if not path.read_text(encoding="utf-8").endswith(body):
            raise SystemExit(f"Файл {path} записано некоректно; TASKS.md не змінено")
    TASKS.write_text(new_text, encoding="utf-8")
    before = len(text.encode("utf-8")) // 1024
    print(f"Перенесено примітки {len(moved)} задач у docs/ai/tasks/. TASKS.md: {before} КБ → {size // 1024} КБ")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
