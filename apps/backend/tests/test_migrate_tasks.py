"""Перенос плану задач у формат «індекс + картки» (`scripts/migrate_tasks.py`, T0.12).

Скрипт мусить переносити текст дослівно (без втрат і дублів), давати результат, який проходить
`scripts/check_tasks.py` (крім заглушок живої частини задач у роботі), і бути ідемпотентним.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from app.core.config import REPO_ROOT

SCRIPTS = REPO_ROOT / "scripts"

OLD_INDEX = """# План

Статуси: `[ ]` не почато · `[x]` готово.

---

## 1. Як обирати модель

Текст правил.

### Наскрізні правила
1. правило

---

## 2. Зведена таблиця

| № | ID | Задача | Ризик | Модель / effort | Залежить від |
|---|---|---|---|---|---|
| 1 | T0.1 | Готова | R1 | sonnet / high | — |
| 2 | T0.2 | Відкрита | R2 | opus / high | T0.1 |
| 3 | T0.3 | Нова | R1 | sonnet / high | T0.1–T0.2 |
| 4 | T1.1 | Етап готовий | R1 | sonnet / high | T0.1 |
| 5 | T1.2-р | Розширення | R1 | sonnet / high | T1.1 |

---

## 3. Задачі

### Етап 0. Фундамент

#### T0.1 · Готова задача `[x]`
- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** §2
- **Опис і примітки:** [`docs/ai/tasks/T0.1.md`](tasks/T0.1.md)

#### T0.2 · Відкрита задача `[~]`
- **Ризик:** R2 · **Модель:** Opus 5.5 · **ТЗ:** —
- **Зробити:** щось.
- **Готово, коли:** тести.
- **Передано з попередніх задач:**
  - (T0.1) вимога
- **Примітки (2026-12-01, частина 1/2):** зроблено частину.
  - **Рев'ю:** дослівно в [`docs/ai/tasks/T0.2.md`](tasks/T0.2.md).

- **Оновлення (2026-12-02):** ще.

  Абзац оновлення після порожнього рядка.

#### T0.3 · Нова задача `[ ]`
- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** §3
- **Зробити:** нове.
- **Готово, коли:** готово.

### Етап 1. Дані

#### T1.1 · Готова в етапі `[x]`
- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** §4
- **Опис і примітки:** [`docs/ai/tasks/T1.1.md`](tasks/T1.1.md)

#### T1.2-розширення · Розширення `[x]`
- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** §4.1
- **Опис і примітки:** [`docs/ai/tasks/T1.2-розширення.md`](tasks/T1.2-розширення.md)

---

## 4. Відкладені задачі

Не входять у критичний шлях.

| ID | Задача | Ризик | Модель / effort | Умова повернення |
|---|---|---|---|---|
| D1 | GPU | R0 | sonnet / medium | колись |

#### D1 · Перевірка GPU `[ ]`
- **Ризик:** R0 · **Модель:** Sonnet 5.5 · **ТЗ:** §5.6
- **Зробити:** скрипт.
- **Готово, коли:** звіт.

---

## 5. Відкриті питання власника

Питання без цільової задачі.

| Звідки | Питання |
|---|---|
| T0.1 | питання? |
"""

OLD_BLOCKQUOTE = "> Перенесено дослівно з `docs/ai/TASKS.md` скриптом `scripts/split_task_notes.py`."


def old_card(task_id: str, title: str, body: str) -> str:
    return f"# {task_id} · {title} — примітки виконання\n\n{OLD_BLOCKQUOTE}\n\n{body}"


OLD_CARDS = {
    "T0.1": old_card(
        "T0.1",
        "Готова задача",
        "- **Зробити:** каркас.\n- **Готово, коли:** тести.\n- **Примітки (2026-10-28):** зроблено.\n"
        "  Продовження примітки.\n",
    ),
    "T0.2": (
        "# T0.2 · Відкрита задача — примітки виконання\n\n> Задача ще не закрита.\n> Другий рядок.\n\n"
        "Пункти нижче вкладені в «Примітки (2026-12-01)» блоку T0.2.\n\n  - **Рев'ю:** блокерів немає.\n"
    ),
    "T1.1": old_card("T1.1", "Готова в етапі", "- **Зробити:** дані.\n- **Готово, коли:** тести.\n"),
    "T1.2-розширення": old_card(
        "T1.2-розширення", "Розширення", "- **Зробити:** розширити.\n- **Готово, коли:** так.\n- **Рев'ю:** ок.\n"
    ),
}


def load(name: str) -> ModuleType:
    if str(SCRIPTS) not in sys.path:
        sys.path.insert(0, str(SCRIPTS))
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def mod() -> ModuleType:
    return load("migrate_tasks")


@pytest.fixture(scope="module")
def chk() -> ModuleType:
    return load("check_tasks")


@pytest.fixture(scope="module")
def res(mod: ModuleType) -> Any:
    return mod.migrate(OLD_INDEX, dict(OLD_CARDS))


def living(chk: ModuleType, text: str) -> list[str]:
    lines: list[str] = chk.parse_card(text).living
    return lines


def journal(chk: ModuleType, text: str) -> list[str]:
    lines: list[str] | None = chk.parse_card(text).journal
    assert lines is not None
    return lines


def test_result_passes_check_except_placeholders(res: Any, chk: ModuleType) -> None:
    errs = chk.check(res.index, res.cards)
    assert errs
    assert all("T0.2" in e and "заглушка" in e for e in errs), errs


def test_rules_and_questions_moved_to_files(res: Any) -> None:
    index: str = res.index
    files: dict[str, str] = res.files
    assert set(files) == {"TASK_RULES.md", "OWNER_QUESTIONS.md"}
    assert "Текст правил." in files["TASK_RULES.md"]
    assert "### Наскрізні правила\n1. правило" in files["TASK_RULES.md"]
    assert "Текст правил." not in index
    assert "## 1. Правила" in index
    assert "(TASK_RULES.md)" in index
    assert "| T0.1 | питання? |" in files["OWNER_QUESTIONS.md"]
    assert "Питання без цільової задачі." in files["OWNER_QUESTIONS.md"]
    assert "питання?" not in index
    assert "## 5. Відкриті питання власника" in index
    assert "(OWNER_QUESTIONS.md)" in index


def test_table_gets_status_and_full_id(res: Any) -> None:
    index: str = res.index
    assert "| № | ID | Задача | Статус | Ризик | Модель / effort | Залежить від |" in index
    assert "| 2 | T0.2 | Відкрита | `[~]` | R2 | opus / high | T0.1 |" in index
    assert "| 5 | T1.2-розширення | Розширення | `[x]` | R1 | sonnet / high | T1.1 |" in index
    assert "| D1 | GPU | `[ ]` | R0 | sonnet / medium | колись |" in index


def test_open_task_split_into_living_and_journal(res: Any, chk: ModuleType) -> None:
    index: str = res.index
    text: str = res.cards["T0.2"]
    assert text.startswith("# T0.2 · Відкрита задача\n")
    live = living(chk, text)
    assert "- **Зробити:** щось." in live
    assert "  - (T0.1) вимога" in live
    jour = journal(chk, text)
    order = [
        "- **Примітки (2026-12-01, частина 1/2):** зроблено частину.",
        "- **Оновлення (2026-12-02):** ще.",
        "  Абзац оновлення після порожнього рядка.",
        "Пункти нижче вкладені в «Примітки (2026-12-01)» блоку T0.2.",
        "  - **Рев'ю:** блокерів немає.",
    ]
    assert [jour.index(x) for x in order] == sorted(jour.index(x) for x in order)
    assert "> Задача ще не закрита." not in text
    assert "щось" not in index
    assert "- **Ризик:** R2 · **Модель:** Opus 5.5 · **ТЗ:** —" in index


def test_done_stage_collapsed(res: Any, chk: ModuleType) -> None:
    index: str = res.index
    assert "#### T1.1" not in index
    assert "Усі задачі етапу виконано: T1.1, T1.2-розширення." in index
    assert "#### T0.1 · Готова задача `[x]`" in index
    live = [ln for ln in living(chk, res.cards["T1.1"]) if ln.startswith("- ")]
    assert live[0] == "- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** §4"


def test_done_card_converted(res: Any, chk: ModuleType) -> None:
    text: str = res.cards["T0.1"]
    assert text.startswith("# T0.1 · Готова задача\n")
    assert "примітки виконання" not in text
    assert OLD_BLOCKQUOTE not in text
    assert "- **Зробити:** каркас." in living(chk, text)
    assert "  Продовження примітки." in journal(chk, text)
    assert chk.live_summary(text).state == "виконано."


def test_new_cards_for_tasks_without_card(res: Any, chk: ModuleType) -> None:
    cards: dict[str, str] = res.cards
    assert chk.live_summary(cards["T0.3"]).state == "не розпочато."
    assert "- **Зробити:** скрипт." in living(chk, cards["D1"])


def test_idempotent(mod: ModuleType, res: Any) -> None:
    again = mod.migrate(res.index, dict(res.cards))
    assert again.index == res.index
    assert again.cards == res.cards
    assert again.files == {}


def test_rerun_moves_notes_left_in_index(mod: ModuleType, res: Any, chk: ModuleType) -> None:
    link = "- **Картка:** [`docs/ai/tasks/T0.3.md`](tasks/T0.3.md)"
    note = "- **Примітки (2026-12-13):** записали за старою звичкою."
    index = res.index.replace(link, f"{link}\n{note}")
    again = mod.migrate(index, dict(res.cards))
    assert note not in again.index
    assert note in journal(chk, again.cards["T0.3"])


def test_rerun_collapses_newly_done_stage(mod: ModuleType, res: Any, chk: ModuleType) -> None:
    index = res.index.replace("`[~]`", "`[x]`").replace("`[ ]` |", "`[x]` |")
    index = index.replace("#### T0.3 · Нова задача `[ ]`", "#### T0.3 · Нова задача `[x]`")
    again = mod.migrate(index, dict(res.cards))
    assert "Усі задачі етапу виконано: T0.1, T0.2, T0.3." in again.index
    assert "#### T0.2" not in again.index
    live = [ln for ln in living(chk, again.cards["T0.2"]) if ln.startswith("- ")]
    assert live[0] == "- **Ризик:** R2 · **Модель:** Opus 5.5 · **ТЗ:** —"


def test_lossless_rejects_lost_line(mod: ModuleType, res: Any) -> None:
    cards = dict(res.cards)
    cards["T0.2"] = cards["T0.2"].replace("- **Оновлення (2026-12-02):** ще.\n", "")
    with pytest.raises(mod.MigrationError):
        mod.verify_lossless(
            OLD_INDEX,
            OLD_CARDS,
            res.index,
            cards,
            res.files,
            res.expected_removed,
            res.expected_added,
        )


def test_lossless_rejects_duplicate(mod: ModuleType, res: Any) -> None:
    cards = dict(res.cards)
    cards["T0.3"] = cards["T0.3"] + "- **Зробити:** щось.\n"
    with pytest.raises(mod.MigrationError):
        mod.verify_lossless(
            OLD_INDEX,
            OLD_CARDS,
            res.index,
            cards,
            res.files,
            res.expected_removed,
            res.expected_added,
        )


def test_table_row_without_header_is_error(mod: ModuleType) -> None:
    index = OLD_INDEX.replace("| 5 | T1.2-р |", "| 5 | T1.9 |")
    with pytest.raises(mod.MigrationError, match=r"T1\.9"):
        mod.migrate(index, dict(OLD_CARDS))


def test_show_without_dry_run_writes_nothing(mod: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cards = tmp_path / "tasks"
    cards.mkdir()
    index = tmp_path / "TASKS.md"
    index.write_text(OLD_INDEX, encoding="utf-8")
    for task_id, text in OLD_CARDS.items():
        (cards / f"{task_id}.md").write_text(text, encoding="utf-8")
    monkeypatch.setattr(mod.ct, "TASKS", index)
    monkeypatch.setattr(mod.ct, "CARDS_DIR", cards)
    monkeypatch.setattr(mod, "AI_DIR", tmp_path)
    monkeypatch.setattr(sys, "argv", ["migrate_tasks.py", "--show", "T0.2"])
    before = {p: p.read_bytes() for p in tmp_path.rglob("*.md")}

    assert mod.main() == 0

    assert {p: p.read_bytes() for p in tmp_path.rglob("*.md")} == before
