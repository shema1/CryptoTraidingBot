#!/usr/bin/env python3
"""Перенос плану задач у формат «індекс + картки» і згортання виконаних етапів (задача T0.12).

Формат описано в `scripts/check_tasks.py` і `docs/ai/tasks/_template.md`. Що робить скрипт:
- розділ 1 `TASKS.md` («Як обирати модель», блоки, наскрізні правила) → `docs/ai/TASK_RULES.md`,
  тіло розділу 5 («Відкриті питання власника») → `docs/ai/OWNER_QUESTIONS.md`; в індексі — посилання;
- у зведених таблицях з'являється стовпець «Статус» (зі заголовка задачі), скорочений ID
  (`T2.11-р`) — повний (`T2.11-розширення`);
- з блоку задачі в індексі лишаються «Ризик» і «Картка», решта пунктів переходить у картку:
  «Зробити», «Готово, коли», «Передано з попередніх задач» та інші пункти постановки (`LIVING_KEYS`) —
  у живу частину, примітки, рев'ю, оновлення — у журнал;
- стара картка (`… — примітки виконання` з шапкою-цитатою) отримує новий заголовок і шапку, її пункти
  розкладаються так само; у живій частині з'являються «Поточний стан» і «Наступний крок»
  (для задач `[~]`, `[!]` — заглушка `check_tasks.PLACEHOLDER`, яку людина заповнює з журналу);
- етап, у якому всі задачі `[x]`, згортається в один рядок; рядок «Ризик» переходить у картку.

Текст переноситься дослівно: перед записом `verify_lossless` звіряє всі непорожні рядки до й після;
змінюватися можуть лише рядки-каркаси (заголовки карток, шапки, посилання, рядки таблиць), і саме ті,
що очікує перенос. Інакше нічого не пишеться. Повторний запуск нічого не змінює, крім нового:
пунктів, дописаних в індекс за старою звичкою, і етапів, які щойно стали повністю виконаними.

Використання:
  python3 scripts/migrate_tasks.py --dry-run             # що зміниться, без запису
  python3 scripts/migrate_tasks.py --dry-run --show T2.26  # показати нову картку (або --show TASKS.md,
                                                         # --show TASK_RULES.md, --show OWNER_QUESTIONS.md)
  python3 scripts/migrate_tasks.py                       # записати
"""

from __future__ import annotations

import argparse
import re
import sys
from collections import Counter
from dataclasses import dataclass, field

import check_tasks as ct

AI_DIR = ct.TASKS.parent
SECTION1_OLD = "## 1. Як обирати модель"
SECTION1_NEW = "## 1. Правила"
RULES_FILE = "TASK_RULES.md"
RULES_POINTER = (
    "Як обирати модель (класи R0–R3), самостійні задачі й блоки, наскрізні правила — "
    f"[`docs/ai/{RULES_FILE}`]({RULES_FILE})."
)
RULES_TITLE = "# Правила задач"
RULES_NOTE = (
    "> Винесено з розділу 1 `docs/ai/TASKS.md` (T0.12). Індекс задач — `docs/ai/TASKS.md`, картки — `docs/ai/tasks/`."
)
RULES_HEADING = "## Як обирати модель"
SECTION5 = "## 5. Відкриті питання власника"
QUESTIONS_FILE = "OWNER_QUESTIONS.md"
QUESTIONS_POINTER = (
    f"Питання без цільової задачі — [`docs/ai/{QUESTIONS_FILE}`]({QUESTIONS_FILE}). "
    "Питання, що стосуються задачі, — у «Відкритих питаннях» її картки."
)
QUESTIONS_TITLE = "# Відкриті питання власника"
QUESTIONS_NOTE = "> Винесено з розділу 5 `docs/ai/TASKS.md` (T0.12)."
CARD_HEAD = (
    "> Картка задачі. Статус — лише в `docs/ai/TASKS.md`. Жива частина (до «## Журнал») кожна сесія "
    "переписує; журнал лише дописується й для продовження роботи не читається."
)
COLLAPSED = (
    "Усі задачі етапу виконано: {ids}. Статус, ризик і модель — у зведеній таблиці, "
    "ТЗ, постановка й журнал — у картках `docs/ai/tasks/<ID>.md`."
)
LIVING_KEYS = (
    "Ризик",
    "Зробити",
    "Готово, коли",
    "Передано з попередніх задач",
    "Обмеження",
    "Проблема",
    "Чому",
    "Тести",
    "Звідки",
    "Відкриті питання",
    "Поточний стан",
    "Наступний крок",
)
LINK_KEYS = ("Опис і примітки", "Картка")
OLD_TITLE_SUFFIX = " — примітки виконання"

# Рядки, які перенос має право прибрати або додати (каркас); решта — лише переноситься.
SCAFFOLD_RE = re.compile(
    r"^(# |> |\||#### |- \*\*(Опис і примітки|Картка|Поточний стан|Наступний крок):\*\*|## Журнал$|"
    r"## 1\. |## Як обирати модель$|Усі задачі етапу виконано: |Як обирати модель \(класи|Питання без цільової)"
)


class MigrationError(Exception):
    pass


@dataclass
class Result:
    index: str
    cards: dict[str, str]
    files: dict[str, str]
    expected_removed: Counter[str] = field(default_factory=Counter)
    expected_added: Counter[str] = field(default_factory=Counter)
    collapsed: list[str] = field(default_factory=list)  # заголовки згорнутих етапів
    moved: dict[str, tuple[int, int]] = field(default_factory=dict)  # ID → (рядків у живу частину, у журнал)


def key_of(group: list[str]) -> str | None:
    m = ct.BULLET_RE.match(group[0])
    return m.group(1).rstrip(":").strip() if m else None


def groups_of(lines: list[str]) -> list[list[str]]:
    """Пункт = рядок `- **…**` верхнього рівня + рядки-продовження (порожні всередині пункту зберігаються)."""
    out: list[list[str]] = []
    tail: list[str] = []
    for line in lines:
        if not line.strip():
            tail.append(line)
            continue
        is_bullet = ct.BULLET_RE.match(line) is not None
        if out and not is_bullet:
            out[-1].extend(tail)
        tail = []
        if is_bullet or not out:
            out.append([line])
        else:
            out[-1].append(line)
    return out


def flat(groups: list[list[str]]) -> list[str]:
    return [line for g in groups for line in g]


def strip_blank_tail(lines: list[str]) -> list[str]:
    out = list(lines)
    while out and not out[-1].strip():
        out.pop()
    return out


def state_lines(task_id: str, status: str) -> list[str]:
    if status == "x":
        state, step = "виконано.", "—"
    elif status == " ":
        state, step = "не розпочато.", f"почати задачу (`/next-task {task_id}`)."
    else:
        state = step = ct.PLACEHOLDER
    return [f"- **Поточний стан:** {state}", f"- **Наступний крок:** {step}"]


@dataclass
class CardParts:
    title_line: str
    prefix: list[str]  # порожні рядки й шапка-цитата після заголовка
    living: list[str]
    journal: list[str]
    new_format: bool


class Migrator:
    def __init__(self, index_text: str, cards: dict[str, str]) -> None:
        self.lines = index_text.split("\n")
        self.cards_in = cards
        self.cards: dict[str, str] = dict(cards)
        self.files: dict[str, str] = {}
        self.removed: Counter[str] = Counter()
        self.added: Counter[str] = Counter()
        self.collapsed: list[str] = []
        self.moved: dict[str, tuple[int, int]] = {}
        self.heads: dict[str, tuple[str, str]] = {}
        for line in self.lines:
            m = ct.HEAD_RE.match(line)
            if m:
                self.heads[m.group(1)] = (m.group(2), m.group(3))

    # --- картки -------------------------------------------------------------------------------------
    def card_parts(self, task_id: str, title: str) -> CardParts:
        text = self.cards_in.get(task_id)
        new_title = f"# {task_id} · {title}"
        if text is None:
            self.added.update([new_title, CARD_HEAD, ct.JOURNAL])
            return CardParts(new_title, ["", CARD_HEAD, ""], [], [], False)
        card = ct.parse_card(text)
        lines = text.split("\n")
        if card.journal is not None:
            i = 0
            living = card.living
            while i < len(living) and (not living[i].strip() or living[i].startswith(">")):
                i += 1
            return CardParts(lines[0], living[:i], strip_blank_tail(living[i:]), strip_blank_tail(card.journal), True)
        # Стара картка: заголовок «… — примітки виконання», шапка-цитата, далі пункти.
        i = 1
        while i < len(lines) and (not lines[i].strip() or lines[i].startswith(">")):
            if lines[i].strip():
                self.removed[lines[i]] += 1
            i += 1
        self.removed[lines[0]] += 1
        self.added.update([new_title, CARD_HEAD, ct.JOURNAL])
        body = groups_of(lines[i:])
        old_living = [g for g in body if key_of(g) in LIVING_KEYS]
        old_journal = [g for g in body if key_of(g) not in LIVING_KEYS]
        return CardParts(new_title, ["", CARD_HEAD, ""], flat(old_living), flat(old_journal), False)

    def move_to_card(
        self, task_id: str, title: str, status: str, groups: list[list[str]], risk: list[str] | None
    ) -> None:
        living_in = [g for g in groups if key_of(g) in LIVING_KEYS]
        journal_in = [g for g in groups if key_of(g) not in LIVING_KEYS]
        parts = self.card_parts(task_id, title)
        if parts.new_format and not groups and risk is None:
            return
        living = (risk or []) + parts.living + flat(living_in)
        journal = flat(journal_in) + parts.journal if not parts.new_format else parts.journal + flat(journal_in)
        present = ct.fields(living)
        if "поточний стан" not in present and "наступний крок" not in present:
            gen = state_lines(task_id, status)
            living += gen
            self.added.update(gen)
        text_lines = [parts.title_line, *parts.prefix, *living, "", ct.JOURNAL, ""]
        if journal:
            text_lines += journal
        self.cards[task_id] = "\n".join(strip_blank_tail(text_lines)) + "\n"
        self.moved[task_id] = (len(flat(living_in)) + len(risk or []), len(flat(journal_in)))

    # --- індекс -------------------------------------------------------------------------------------
    def block_end(self, start: int) -> int:
        j = start
        while j < len(self.lines):
            line = self.lines[j]
            if ct.BOUNDARY_RE.match(line) or ct.LOOSE_HEAD_RE.match(line):
                break
            j += 1
        return j

    def task_block(self, i: int, collapse: bool) -> tuple[list[str], int]:
        """Обробляє задачу з заголовком у рядку i; повертає рядки для індексу й індекс наступного рядка."""
        m = ct.HEAD_RE.match(self.lines[i])
        if m is None:
            raise MigrationError(f"TASKS.md:{i + 1}: очікувався заголовок задачі")
        task_id, title, status = m.group(1), m.group(2), m.group(3)
        end = self.block_end(i + 1)
        groups = groups_of(self.lines[i + 1 : end])
        trailing = [ln for ln in self.lines[i + 1 : end][::-1] if not ln.strip()]
        risk: list[str] | None = None
        rest: list[list[str]] = []
        for g in groups:
            key = key_of(g)
            if key == "Ризик" and risk is None:
                risk = strip_blank_tail(g)
            elif key in LINK_KEYS:
                self.removed.update(ln for ln in g if ln.strip())
            else:
                rest.append(strip_blank_tail(g))
        if risk is None:
            raise MigrationError(f"{task_id}: у блоці задачі немає рядка «Ризик»")
        if collapse:
            self.removed[self.lines[i]] += 1
            self.move_to_card(task_id, title, status, rest, risk)
            return [], end
        self.move_to_card(task_id, title, status, rest, None)
        link = ct.link_line(task_id)
        self.added[link] += 1
        return [self.lines[i], *risk, link, *([""] if trailing else [])], end

    def stage(self, i: int) -> tuple[list[str], int]:
        """Етап `### …` у розділі 3: згортається, якщо всі його задачі `[x]`."""
        j = i + 1
        while j < len(self.lines) and not re.match(r"^(### |## |---\s*$)", self.lines[j]):
            j += 1
        ids = [m.group(1) for ln in self.lines[i + 1 : j] if (m := ct.HEAD_RE.match(ln))]
        collapse = bool(ids) and all(self.heads[t][1] == "x" for t in ids)
        out = [self.lines[i]]
        k = i + 1
        while k < j:
            if ct.HEAD_RE.match(self.lines[k]):
                chunk, k = self.task_block(k, collapse)
                out += chunk
            else:
                out.append(self.lines[k])
                k += 1
        if collapse:
            summary = COLLAPSED.format(ids=", ".join(ids))
            self.added[summary] += 1
            self.collapsed.append(self.lines[i])
            body = [ln for ln in out[1:] if ln.strip()]
            out = [out[0], "", *body, summary, ""]
        return out, j

    def table(self, i: int) -> tuple[list[str], int]:
        j = i
        while j < len(self.lines) and self.lines[j].startswith("|"):
            j += 1
        rows = self.lines[i:j]
        head = ct.cells(rows[0])
        if "ID" not in head or "Статус" in head:
            return rows, j
        at = head.index("Задача") + 1
        out = []
        for n, row in enumerate(rows):
            c = ct.cells(row)
            if len(c) != len(head):
                raise MigrationError(
                    f"TASKS.md:{i + n + 1}: у рядку таблиці {len(c)} комірок, а в заголовку {len(head)}"
                )
            if n == 0:
                c.insert(at, "Статус")
            elif n == 1:
                c.insert(at, "---")
            else:
                tid = self.full_id(c[head.index("ID")])
                if tid not in self.heads:
                    raise MigrationError(f"TASKS.md:{i + n + 1}: {tid}: рядок таблиці без заголовка задачі")
                c[head.index("ID")] = tid
                c.insert(at, f"`[{self.heads[tid][1]}]`")
            new = "| " + " | ".join(c) + " |" if n != 1 else "|" + "|".join(c) + "|"
            self.removed[row] += 1
            self.added[new] += 1
            out.append(new)
        return out, j

    def full_id(self, short: str) -> str:
        """Скорочений ID таблиці (`T2.11-р`) → повний ID заголовка (`T2.11-розширення`), якщо він єдиний."""
        if short in self.heads:
            return short
        found = [t for t in self.heads if t.startswith(short)]
        return found[0] if len(found) == 1 else short

    def section_end(self, i: int) -> int:
        j = i + 1
        while j < len(self.lines) and not self.lines[j].startswith("## "):
            j += 1
        return j

    def section1(self, i: int) -> tuple[list[str], int]:
        end = self.section_end(i)
        body = self.lines[i + 1 : end]
        cut = max((k for k, ln in enumerate(body) if ln.strip() == "---"), default=len(body))
        moved, keep = strip_blank_tail(body[:cut]), body[cut:]
        self.files[RULES_FILE] = "\n".join([RULES_TITLE, "", RULES_NOTE, "", RULES_HEADING, *moved]) + "\n"
        self.removed[self.lines[i]] += 1
        self.added.update([RULES_TITLE, RULES_NOTE, RULES_HEADING, SECTION1_NEW, RULES_POINTER])
        return [SECTION1_NEW, "", RULES_POINTER, "", *keep], end

    def section5(self, i: int) -> tuple[list[str], int]:
        end = self.section_end(i)
        body = self.lines[i + 1 : end]
        if QUESTIONS_POINTER in body:
            return self.lines[i:end], end
        moved = strip_blank_tail(body)
        while moved and not moved[0].strip():
            moved.pop(0)
        self.files[QUESTIONS_FILE] = "\n".join([QUESTIONS_TITLE, "", QUESTIONS_NOTE, "", *moved]) + "\n"
        self.added.update([QUESTIONS_TITLE, QUESTIONS_NOTE, QUESTIONS_POINTER])
        return [self.lines[i], "", QUESTIONS_POINTER, ""], end

    def run(self) -> Result:
        out: list[str] = []
        i = 0
        in_tasks = False
        while i < len(self.lines):
            line = self.lines[i]
            if line.startswith("## "):
                in_tasks = line.startswith("## 3.")
            if line == SECTION1_OLD:
                chunk, i = self.section1(i)
            elif line == SECTION5:
                chunk, i = self.section5(i)
            elif line.startswith("|"):
                chunk, i = self.table(i)
            elif in_tasks and line.startswith("### "):
                chunk, i = self.stage(i)
            elif ct.HEAD_RE.match(line):
                chunk, i = self.task_block(i, collapse=False)
            else:
                chunk, i = [line], i + 1
            out += chunk
        return Result(
            "\n".join(out),
            self.cards,
            self.files,
            self.removed,
            self.added,
            self.collapsed,
            self.moved,
        )


def nonblank(text: str) -> Counter[str]:
    return Counter(ln for ln in text.split("\n") if ln.strip())


def verify_lossless(
    old_index: str,
    old_cards: dict[str, str],
    new_index: str,
    new_cards: dict[str, str],
    files: dict[str, str],
    expected_removed: Counter[str],
    expected_added: Counter[str],
) -> None:
    old = nonblank(old_index)
    for text in old_cards.values():
        old += nonblank(text)
    new = nonblank(new_index)
    for text in [*new_cards.values(), *files.values()]:
        new += nonblank(text)
    exp_removed = expected_removed - expected_added
    exp_added = expected_added - expected_removed
    bad = [ln for ln in (exp_removed + exp_added) if not SCAFFOLD_RE.match(ln)]
    if bad:
        raise MigrationError(f"перенос змінює не каркасний рядок: «{bad[0][:100]}»")
    lost = (old - new) - exp_removed
    extra = (new - old) - exp_added
    missing_removal = exp_removed - (old - new)
    missing_addition = exp_added - (new - old)
    problems = [
        (lost, "втрачено"),
        (extra, "додано або продубльовано"),
        (missing_removal, "мало зникнути, але лишилось"),
        (missing_addition, "мало з'явитися, але немає"),
    ]
    for diff, what in problems:
        if diff:
            sample = "\n".join(f"  «{ln[:100]}»" for ln in list(diff)[:5])
            raise MigrationError(f"перевірку без втрат не пройдено ({what}); нічого не записано:\n{sample}")


def migrate(index_text: str, cards: dict[str, str]) -> Result:
    res = Migrator(index_text, cards).run()
    verify_lossless(index_text, cards, res.index, res.cards, res.files, res.expected_removed, res.expected_added)
    return res


def live_size(text: str) -> tuple[int, int]:
    live = [ln for ln in ct.parse_card(text).living if ln.strip() and not ln.startswith("> ")]
    return len(live), len("\n".join(live).encode("utf-8"))


def report(old_index: str, res: Result) -> str:
    idx = ct.parse_index(res.index)
    out = [
        f"TASKS.md: {len(old_index.encode()) // 1024} КБ → {len(res.index.encode()) // 1024} КБ "
        f"(бюджет {ct.TASKS_MAX_BYTES // 1024} КБ)",
        *(f"Новий файл docs/ai/{name}: {len(text.encode()) // 1024} КБ" for name, text in res.files.items()),
        *(f"Згорнуто: {h}" for h in res.collapsed),
        "",
        "Картки (жива частина рахується без шапки; бюджет — для задач не [x]):",
        f"  {'ID':<20} {'стат':<4} {'→жива':>6} {'→журн':>6} {'жива: рядків':>13} {'байт':>6}",
    ]
    for tid, row in idx.rows.items():
        text = res.cards.get(tid)
        if text is None:
            out.append(f"  {tid:<20} [{row.status}]  картки немає")
            continue
        to_live, to_journal = res.moved.get(tid, (0, 0))
        n, size = live_size(text)
        over = row.status != "x" and (n > ct.LIVE_MAX_LINES or size > ct.LIVE_MAX_BYTES)
        flag = "  ← понад бюджет" if over else ""
        out.append(f"  {tid:<20} [{row.status}] {to_live:>6} {to_journal:>6} {n:>13} {size:>6}{flag}")
    errs = ct.check(res.index, res.cards)
    placeholders = [e for e in errs if "заглушка" in e]
    other = [e for e in errs if "заглушка" not in e]
    out += ["", f"check_tasks після переносу: {len(other)} проблем, {len(placeholders)} заглушок живої частини"]
    out += [f"  {e}" for e in other]
    return "\n".join(out)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="лише показати, що зміниться")
    ap.add_argument("--show", metavar="ID|ФАЙЛ", help="вивести нову картку або файл (нічого не записує)")
    args = ap.parse_args()
    old_index = ct.TASKS.read_text(encoding="utf-8")
    old_cards = ct.read_cards(ct.CARDS_DIR)
    try:
        res = migrate(old_index, old_cards)
    except MigrationError as e:
        print(f"migrate_tasks: {e}")
        return 1
    changed = {t for t, text in res.cards.items() if old_cards.get(t) != text}
    if args.dry_run or args.show:  # --show лише показує, ніколи не пише
        if args.show:
            shown = {"TASKS.md": res.index, **res.files, **res.cards}.get(args.show)
            if shown is None:
                print(f"migrate_tasks: немає «{args.show}»")
                return 1
            print(shown, end="" if shown.endswith("\n") else "\n")
            return 0
        print(report(old_index, res))
        print(f"\nЗміниться карток: {len(changed)}; TASKS.md змінено: {res.index != old_index}. Нічого не записано.")
        return 0
    for name in res.files:
        path = AI_DIR / name
        if path.exists():
            print(f"migrate_tasks: {path} уже існує; нічого не записано")
            return 1
    for tid in sorted(changed):
        (ct.CARDS_DIR / f"{tid}.md").write_text(res.cards[tid], encoding="utf-8")
    for name, text in res.files.items():
        (AI_DIR / name).write_text(text, encoding="utf-8")
    if res.index != old_index:
        ct.TASKS.write_text(res.index, encoding="utf-8")
    print(f"Записано: карток {len(changed)}, нових файлів {len(res.files)}, TASKS.md: {res.index != old_index}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
