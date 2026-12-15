#!/usr/bin/env python3
"""Перевірка формату плану задач (задачі T0.12, T0.13): `docs/ai/TASKS.md` — індекс, `docs/ai/tasks/<ID>.md` — картки.

Індекс (`TASKS.md`): зведені таблиці (стовпці `ID` і `Статус`, у розділі 2 ще й `Залежить від`) і по
кожній задачі незгорнутого етапу — заголовок `#### <ID> · <Назва> `[s]``, рядок «Ризик» (з полем «ТЗ»)
і рядок «Картка». Етап, у якому всі задачі виконано, згорнуто: заголовків його задач в індексі немає,
а рядок «Ризик» лежить у картці.

Картка (`docs/ai/tasks/<ID>.md`, шаблон `_template.md`): заголовок `# <ID> · <Назва>` без статусу,
жива частина (до рядка `## Журнал`) і журнал. Жива частина містить «Зробити», «Готово, коли»,
«Поточний стан», «Наступний крок» — пунктами `- **Ключ:**` або розділами `## Ключ`
(`## Поточний стан / наступний крок` рахується за обидва). Задача `[?]` (код готовий, чекає перевірки
власника) ще має в живій частині непорожній пункт «Перевірка власником»: що власнику відкрити чи запустити
й що має бути.

Що перевіряється (кожна знахідка — окремий рядок виводу, exit 1):
- кожен ID таблиці має картку, кожна картка — рядок таблиці, кожен заголовок — рядок таблиці;
- статус допустимий і однаковий у таблиці й заголовку; задача без заголовка (згорнута) — `[x]`;
- залежності посилаються на наявні ID (діапазон `T1.1–T1.5` — на обидва кінці; `код T6.12` — залежність від
  закоміченого коду задачі, а не від її `[x]`);
- блок задачі в індексі — лише «Ризик» (з «ТЗ») і «Картка»;
- обов'язкові розділи картки, у `[?]` — ще «Перевірка власником»; жива частина відкритої задачі (`[ ]`, `[~]`,
  `[?]`, `[!]`) — у межах `LIVE_MAX_LINES` / `LIVE_MAX_BYTES`;
- `TASKS.md` — у межах `TASKS_MAX_BYTES`;
- у закритої задачі немає відкритих питань; «Поточний стан» / «Наступний крок» — не заглушка переносу.

Бюджети — сигнал прибрати (перенести знання в постійне місце, стиснути живу частину), а не обрізати.

Використання:
  python3 scripts/check_tasks.py
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TASKS = ROOT / "docs" / "ai" / "TASKS.md"
CARDS_DIR = ROOT / "docs" / "ai" / "tasks"

TASKS_MAX_BYTES = 60 * 1024
LIVE_MAX_LINES = 40
LIVE_MAX_BYTES = 8 * 1024
PLACEHOLDER = "заповнити з журналу (T0.12)"

ID_PATTERN = r"T\d+\.\d+\S*|D\d+"
# `[ ]` не почато · `[~]` в роботі · `[?]` код готовий, чекає перевірки власника · `[x]` готово · `[!]` заблоковано
STATUSES = (" ", "~", "?", "x", "!")
HEAD_RE = re.compile(rf"^#### ({ID_PATTERN}) · (.*?)\s*`\[(.)\]`\s*$")
LOOSE_HEAD_RE = re.compile(r"^#### (\S+) · ")
BOUNDARY_RE = re.compile(r"^(#{1,4} |---\s*$)")
STATUS_CELL_RE = re.compile(r"^`\[(.)\]`$")
BULLET_RE = re.compile(r"^- \*\*([^*]+?)\*\*(.*)$")
CARD_TITLE_RE = re.compile(rf"^# ({ID_PATTERN}) · (.+)$")
RANGE_RE = re.compile(r"^(T\d+)\.(\d+)\s*[–-]\s*(T\d+)\.(\d+)$")
CODE_DEP = "код "  # «код T6.12» — достатньо закоміченого коду задачі, її `[x]` не потрібен
JOURNAL = "## Журнал"
REQUIRED = ("зробити", "готово, коли", "поточний стан", "наступний крок")
OWNER_CHECK = "перевірка власником"
EMPTY_ANSWERS = ("", "—", "-", "немає")


def link_line(task_id: str) -> str:
    return f"- **Картка:** [`docs/ai/tasks/{task_id}.md`](tasks/{task_id}.md)"


@dataclass
class Header:
    task_id: str
    title: str
    status: str
    lineno: int
    block: list[str] = field(default_factory=list)  # непорожні рядки після заголовка


@dataclass
class Row:
    task_id: str
    status: str
    deps: str | None
    lineno: int


@dataclass
class Index:
    headers: dict[str, Header] = field(default_factory=dict)
    rows: dict[str, Row] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


@dataclass
class Card:
    task_id: str | None
    title: str
    living: list[str]
    journal: list[str] | None  # None — немає рядка «## Журнал»


@dataclass
class LiveSummary:
    state: str
    next_step: str
    has_questions: bool
    owner_check: str


def cells(line: str) -> list[str]:
    return [c.strip() for c in line.strip().strip("|").split("|")]


def parse_index(text: str) -> Index:
    idx = Index()
    lines = text.split("\n")
    table: list[str] | None = None
    cur: Header | None = None
    for n, line in enumerate(lines, 1):
        if line.startswith("|"):
            row = cells(line)
            if table is None:
                table = row
                continue
            if all(set(c) <= set("-: ") for c in row):
                continue
            if "ID" in table and "Статус" in table and len(row) == len(table):
                tid = row[table.index("ID")]
                m = STATUS_CELL_RE.match(row[table.index("Статус")])
                status = m.group(1) if m else ""
                if status not in STATUSES:
                    idx.errors.append(f"TASKS.md:{n}: {tid}: невідомий статус «{row[table.index('Статус')]}»")
                if tid in idx.rows:
                    idx.errors.append(f"TASKS.md:{n}: {tid}: повторний рядок таблиці")
                deps = row[table.index("Залежить від")] if "Залежить від" in table else None
                idx.rows[tid] = Row(tid, status, deps, n)
            continue
        table = None
        m = HEAD_RE.match(line)
        if m:
            cur = Header(m.group(1), m.group(2), m.group(3), n)
            if cur.status not in STATUSES:
                idx.errors.append(f"TASKS.md:{n}: {cur.task_id}: невідомий статус `[{cur.status}]`")
            if cur.task_id in idx.headers:
                idx.errors.append(f"TASKS.md:{n}: {cur.task_id}: повторний заголовок")
            idx.headers[cur.task_id] = cur
            continue
        if LOOSE_HEAD_RE.match(line):
            idx.errors.append(f"TASKS.md:{n}: заголовок задачі не за форматом `#### <ID> · <Назва> `[s]``")
            cur = None
            continue
        if BOUNDARY_RE.match(line):
            cur = None
            continue
        if cur is not None and line.strip():
            cur.block.append(line)
    return idx


def parse_card(text: str) -> Card:
    lines = text.split("\n")
    m = CARD_TITLE_RE.match(lines[0]) if lines else None
    task_id, title = (m.group(1), m.group(2).strip()) if m else (None, "")
    body = lines[1:]
    if JOURNAL in body:
        at = body.index(JOURNAL)
        return Card(task_id, title, body[:at], body[at + 1 :])
    return Card(task_id, title, body, None)


def fields(living: list[str]) -> dict[str, str]:
    """Ключ (у нижньому регістрі) → текст: пункти `- **Ключ:** …` верхнього рівня і розділи `## Ключ`."""
    out: dict[str, list[str]] = {}
    cur: list[str] | None = None
    for line in living:
        b = BULLET_RE.match(line)
        if line.startswith("## "):
            keys = [k.strip().lower() for k in line[3:].split(" / ")]
            cur = []
            for k in keys:
                out[k] = cur
        elif b:
            cur = [b.group(2).strip()]
            out[b.group(1).rstrip(":").strip().lower()] = cur
        elif line.startswith(("# ", "> ")):
            cur = None
        elif cur is not None and line.strip():
            cur.append(line.strip())
    return {k: "\n".join(v).strip() for k, v in out.items()}


def live_summary(text: str) -> LiveSummary:
    f = fields(parse_card(text).living)
    questions = f.get("відкриті питання", "")
    return LiveSummary(
        state=f.get("поточний стан", "").split("\n")[0],
        next_step=f.get("наступний крок", "").split("\n")[0],
        has_questions=questions not in EMPTY_ANSWERS,
        owner_check=f.get(OWNER_CHECK, "").split("\n")[0],
    )


def expand_deps(deps: str, known: set[str]) -> list[str]:
    """Повертає невідомі ID у стовпці «Залежить від»."""
    unknown: list[str] = []
    for token in (t.strip().removeprefix(CODE_DEP) for t in deps.split(",")):
        if token in EMPTY_ANSWERS:
            continue
        m = RANGE_RE.match(token)
        if m:
            unknown.extend(e for e in (f"{m.group(1)}.{m.group(2)}", f"{m.group(3)}.{m.group(4)}") if e not in known)
        elif token not in known:
            unknown.append(token)
    return unknown


def check_card(task_id: str, text: str, header: Header | None, status: str) -> list[str]:
    errs: list[str] = []
    where = f"docs/ai/tasks/{task_id}.md"
    card = parse_card(text)
    if card.task_id != task_id:
        errs.append(f"{where}: заголовок картки має бути `# {task_id} · <Назва>`")
    elif header is not None and card.title != header.title:
        errs.append(f"{where}: заголовок картки «{card.title}» ≠ назві в TASKS.md «{header.title}»")
    if card.title.endswith("]`"):
        errs.append(f"{where}: статус у заголовку картки не пишеться — він лише в TASKS.md")
    if card.journal is None:
        errs.append(f"{where}: немає рядка `{JOURNAL}` (жива частина — до нього, журнал — після)")
    f = fields(card.living)
    for key in REQUIRED:
        if key not in f:
            errs.append(f"{where}: у живій частині немає «{key[0].upper() + key[1:]}»")
    if status == "?" and f.get(OWNER_CHECK, "") in EMPTY_ANSWERS:
        errs.append(
            f"{where}: задача `[?]` чекає перевірки власника, а в живій частині немає «Перевірка власником» "
            "(що відкрити чи запустити й що має бути)"
        )
    for key in ("поточний стан", "наступний крок"):
        if PLACEHOLDER in f.get(key, ""):
            errs.append(f"{where}: «{key[0].upper() + key[1:]}» — заглушка переносу; заповніть з журналу")
    if header is None:
        risk = f.get("ризик")
        if risk is None:
            errs.append(f"{where}: етап згорнуто, тож рядок «Ризик» (з «ТЗ») має бути в живій частині картки")
        elif "**ТЗ:**" not in risk:
            errs.append(f"{where}: у рядку «Ризик» немає поля «ТЗ» (або «—»)")
    if status == "x":
        if f.get("відкриті питання", "") not in EMPTY_ANSWERS:
            errs.append(f"{where}: задача закрита, а «Відкриті питання» не порожні — відповідь або нова задача")
    else:
        live = [ln for ln in card.living if ln.strip() and not ln.startswith("> ")]
        size = len("\n".join(live).encode("utf-8"))
        if len(live) > LIVE_MAX_LINES or size > LIVE_MAX_BYTES:
            errs.append(
                f"{where}: жива частина {len(live)} рядків / {size} байт > {LIVE_MAX_LINES} / {LIVE_MAX_BYTES}: "
                "перенесіть історію в журнал, а знання — в рішення, README чи runbook"
            )
    return errs


def check(index_text: str, cards: dict[str, str]) -> list[str]:
    idx = parse_index(index_text)
    errs = list(idx.errors)
    known = set(idx.rows)
    for tid, h in idx.headers.items():
        row = idx.rows.get(tid)
        if row is None:
            errs.append(f"TASKS.md:{h.lineno}: {tid}: заголовок є, а рядка зведеної таблиці немає")
        elif row.status != h.status:
            errs.append(f"TASKS.md:{h.lineno}: {tid}: статус `[{h.status}]` ≠ статусу в таблиці `[{row.status}]`")
        risk = h.block[0] if h.block else ""
        if not risk.startswith("- **Ризик:**"):
            errs.append(f"TASKS.md:{h.lineno}: {tid}: перший рядок блоку — «Ризик»")
        elif "**ТЗ:**" not in risk:
            errs.append(f"TASKS.md:{h.lineno}: {tid}: у рядку «Ризик» немає поля «ТЗ» (або «—»)")
        if link_line(tid) not in h.block:
            errs.append(f"TASKS.md:{h.lineno}: {tid}: немає рядка `{link_line(tid)}`")
        extra = [ln for ln in h.block[1:] if ln != link_line(tid)]
        if extra:
            errs.append(
                f"TASKS.md:{h.lineno}: {tid}: в індексі лише «Ризик» і «Картка»; решту перенесіть у картку: "
                f"«{extra[0][:60]}…»"
            )
    for tid, row in idx.rows.items():
        if row.deps is not None:
            errs.extend(f"TASKS.md:{row.lineno}: {tid}: невідома залежність {d}" for d in expand_deps(row.deps, known))
        header = idx.headers.get(tid)
        if header is None and row.status != "x":
            errs.append(f"TASKS.md:{row.lineno}: {tid}: задача не `[x]`, а заголовка в розділі задач немає")
        if tid not in cards:
            errs.append(f"TASKS.md:{row.lineno}: {tid}: немає картки docs/ai/tasks/{tid}.md")
            continue
        errs.extend(check_card(tid, cards[tid], header, row.status))
    errs.extend(
        f"docs/ai/tasks/{tid}.md: картки немає в зведеній таблиці TASKS.md" for tid in sorted(set(cards) - known)
    )
    size = len(index_text.encode("utf-8"))
    if size > TASKS_MAX_BYTES:
        errs.append(
            f"TASKS.md: {size // 1024} КБ > {TASKS_MAX_BYTES // 1024} КБ: згорніть виконані етапи "
            "(python3 scripts/migrate_tasks.py) і перенесіть зайве з індексу"
        )
    return errs


def read_cards(cards_dir: Path) -> dict[str, str]:
    return {p.stem: p.read_text(encoding="utf-8") for p in sorted(cards_dir.glob("*.md")) if not p.name.startswith("_")}


def main() -> int:
    errs = check(TASKS.read_text(encoding="utf-8"), read_cards(CARDS_DIR))
    if errs:
        print("\n".join(errs))
        print(f"check_tasks: {len(errs)} проблем. Формат — docs/ai/tasks/_template.md і docs/ai/AI_SETUP.md")
        return 1
    print("check_tasks: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
