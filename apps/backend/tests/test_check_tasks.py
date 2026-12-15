"""Формат плану задач: `docs/ai/TASKS.md` — індекс, `docs/ai/tasks/T<ID>.md` — картки (T0.12, T0.13).

`scripts/check_tasks.py` перевіряє узгодженість індексу й карток і бюджети розміру. Тести тут — на
синтетичному індексі; останній тест перевіряє план самого репозиторію.
"""

from __future__ import annotations

import importlib.util
import sys
from types import ModuleType

import pytest

from app.core.config import REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "check_tasks.py"

INDEX = """# План

## 2. Зведена таблиця

| № | ID | Задача | Статус | Ризик | Модель / effort | Залежить від |
|---|---|---|---|---|---|---|
| 1 | T0.1 | Готова задача | `[x]` | R1 | sonnet / high | — |
| 2 | T0.2 | Відкрита задача | `[~]` | R2 | opus / high | T0.1, T1.1–T1.2 |
| 3 | T1.1 | Згорнута перша | `[x]` | R1 | sonnet / high | — |
| 4 | T1.2 | Згорнута друга | `[x]` | R1 | sonnet / high | T1.1 |

## 3. Задачі

### Етап 0. Фундамент

#### T0.1 · Готова задача `[x]`
- **Ризик:** R1 · **Модель:** Sonnet 5.5 (`sonnet`, `high`) · **ТЗ:** §2
- **Картка:** [`docs/ai/tasks/T0.1.md`](tasks/T0.1.md)

#### T0.2 · Відкрита задача `[~]`
- **Ризик:** R2 · **Модель:** Opus 5.5 (`opus`, `high`) · **ТЗ:** —
- **Картка:** [`docs/ai/tasks/T0.2.md`](tasks/T0.2.md)

### Етап 1. Дані

Усі задачі етапу виконано: T1.1, T1.2.

## 4. Відкладені задачі

| ID | Задача | Статус | Ризик | Модель / effort | Умова повернення |
|---|---|---|---|---|---|
| D1 | Відкладена | `[ ]` | R0 | sonnet / medium | колись |

#### D1 · Відкладена задача `[ ]`
- **Ризик:** R0 · **Модель:** Sonnet 5.5 (`sonnet`, `medium`) · **ТЗ:** §5.6
- **Картка:** [`docs/ai/tasks/D1.md`](tasks/D1.md)
"""

HEAD = (
    "> Картка задачі. Статус — лише в `docs/ai/TASKS.md`. Жива частина (до «## Журнал») кожна сесія "
    "переписує; журнал лише дописується й для продовження роботи не читається.\n"
)


def card(task_id: str, title: str, living: str, journal: str = "") -> str:
    return f"# {task_id} · {title}\n\n{HEAD}\n{living}\n## Журнал\n\n{journal}"


CARDS = {
    "T0.1": card(
        "T0.1",
        "Готова задача",
        "- **Зробити:** каркас.\n- **Готово, коли:** тести.\n- **Поточний стан:** виконано.\n- **Наступний крок:** —\n",
        "- **Примітки (2026-10-28):** зроблено.\n",
    ),
    "T0.2": card(
        "T0.2",
        "Відкрита задача",
        "- **Зробити:** щось.\n- **Готово, коли:** тести.\n- **Відкриті питання:**\n  - яке?\n"
        "- **Поточний стан:** частина 1/2 закомічена.\n- **Наступний крок:** частина 2/2.\n",
    ),
    "T1.1": card(
        "T1.1",
        "Згорнута перша",
        "- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** §4\n- **Зробити:** дані.\n"
        "- **Готово, коли:** тести.\n- **Поточний стан:** виконано.\n- **Наступний крок:** —\n",
    ),
    "T1.2": card(
        "T1.2",
        "Згорнута друга",
        "- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** —\n## Зробити\n\nще дані.\n\n## Готово, коли\n\n"
        "тести.\n\n## Поточний стан / наступний крок\n\nвиконано.\n",
    ),
    "D1": card(
        "D1",
        "Відкладена задача",
        "- **Зробити:** скрипт.\n- **Готово, коли:** звіт.\n- **Поточний стан:** не розпочато.\n"
        "- **Наступний крок:** почати (`/next-task D1`).\n",
    ),
}


@pytest.fixture(scope="module")
def mod() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_tasks", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["check_tasks"] = module
    spec.loader.exec_module(module)
    return module


def errors(mod: ModuleType, index: str = INDEX, **cards: str | None) -> list[str]:
    merged = {**CARDS, **{k.replace("_", "."): v for k, v in cards.items()}}
    result: list[str] = mod.check(index, {k: v for k, v in merged.items() if v is not None})
    return result


def has(errs: list[str], *parts: str) -> bool:
    return any(all(p in e for p in parts) for e in errs)


def test_valid_sample_passes(mod: ModuleType) -> None:
    assert errors(mod) == []


def test_missing_card(mod: ModuleType) -> None:
    assert has(errors(mod, T0_2=None), "T0.2", "картк")


def test_card_without_index_entry(mod: ModuleType) -> None:
    extra = card("T9.9", "Сирота", "- **Зробити:** x\n- **Готово, коли:** y\n")
    assert has(errors(mod, T9_9=extra), "T9.9")


def test_status_mismatch_between_table_and_header(mod: ModuleType) -> None:
    index = INDEX.replace("| T0.2 | Відкрита задача | `[~]`", "| T0.2 | Відкрита задача | `[x]`")
    assert has(errors(mod, index), "T0.2", "статус")


def test_invalid_status(mod: ModuleType) -> None:
    index = INDEX.replace("| T0.2 | Відкрита задача | `[~]`", "| T0.2 | Відкрита задача | `[*]`")
    assert has(errors(mod, index), "T0.2", "статус")


def test_unparsable_status_cell(mod: ModuleType) -> None:
    index = INDEX.replace("| T0.2 | Відкрита задача | `[~]`", "| T0.2 | Відкрита задача | в роботі")
    assert has(errors(mod, index), "T0.2", "статус")


OWNER_CHECK = "- **Перевірка власником:** перезавантажити й подивитись `status`. Потім `[x]`.\n"


def waiting(index: str = INDEX) -> str:
    """T0.2 у статусі `[?]` — код готовий, чекає перевірки власника (T0.13)."""
    return index.replace("| T0.2 | Відкрита задача | `[~]`", "| T0.2 | Відкрита задача | `[?]`").replace(
        "#### T0.2 · Відкрита задача `[~]`", "#### T0.2 · Відкрита задача `[?]`"
    )


def test_waiting_for_owner_with_check_passes(mod: ModuleType) -> None:
    text = CARDS["T0.2"].replace("- **Поточний стан:**", OWNER_CHECK + "- **Поточний стан:**")
    assert errors(mod, waiting(), T0_2=text) == []


@pytest.mark.parametrize("check", ["", "—"], ids=["missing", "empty"])
def test_waiting_for_owner_needs_owner_check(mod: ModuleType, check: str) -> None:
    text = CARDS["T0.2"]
    if check:
        text = text.replace("- **Поточний стан:**", f"- **Перевірка власником:** {check}\n- **Поточний стан:**")
    assert has(errors(mod, waiting(), T0_2=text), "T0.2", "Перевірка власником")


def test_owner_check_only_in_journal_does_not_count(mod: ModuleType) -> None:
    text = CARDS["T0.2"] + OWNER_CHECK
    assert has(errors(mod, waiting(), T0_2=text), "T0.2", "Перевірка власником")


def test_waiting_for_owner_living_part_is_budgeted(mod: ModuleType) -> None:
    long = "".join(f"  - рядок {n}\n" for n in range(mod.LIVE_MAX_LINES))
    text = CARDS["T0.2"].replace("- **Поточний стан:**", OWNER_CHECK + long + "- **Поточний стан:**")
    assert has(errors(mod, waiting(), T0_2=text), "T0.2", "жива частина")


def test_unknown_dependency(mod: ModuleType) -> None:
    index = INDEX.replace("| T0.1, T1.1–T1.2 |", "| T0.1, T7.7 |")
    assert has(errors(mod, index), "T7.7")


def test_dependency_range_with_unknown_end(mod: ModuleType) -> None:
    index = INDEX.replace("| T0.1, T1.1–T1.2 |", "| T1.1–T1.5 |")
    assert has(errors(mod, index), "T1.5")


def test_code_dependency_on_known_task(mod: ModuleType) -> None:
    """`код T<ID>` — залежність від закоміченого коду задачі, а не від її `[x]` (рішення власника 2026-12-14)."""
    index = INDEX.replace("| T0.1, T1.1–T1.2 |", "| T0.1, код T1.1 |")
    assert errors(mod, index) == []


def test_code_dependency_on_unknown_task(mod: ModuleType) -> None:
    index = INDEX.replace("| T0.1, T1.1–T1.2 |", "| T0.1, код T9.9 |")
    assert has(errors(mod, index), "T0.2", "T9.9")


def test_header_missing_from_table(mod: ModuleType) -> None:
    index = INDEX.replace("| 2 | T0.2 | Відкрита задача | `[~]` | R2 | opus / high | T0.1, T1.1–T1.2 |\n", "")
    assert has(errors(mod, index), "T0.2", "таблиц")


def test_collapsed_task_must_be_done(mod: ModuleType) -> None:
    index = INDEX.replace("| T1.2 | Згорнута друга | `[x]`", "| T1.2 | Згорнута друга | `[ ]`")
    assert has(errors(mod, index), "T1.2")


def test_collapsed_card_needs_risk_line(mod: ModuleType) -> None:
    text = CARDS["T1.1"].replace("- **Ризик:** R1 · **Модель:** Sonnet 5.5 · **ТЗ:** §4\n", "")
    assert has(errors(mod, T1_1=text), "T1.1", "Ризик")


def test_risk_line_needs_tz(mod: ModuleType) -> None:
    index = INDEX.replace(" · **ТЗ:** §2\n", "\n")
    assert has(errors(mod, index), "T0.1", "ТЗ")


def test_index_block_only_risk_and_link(mod: ModuleType) -> None:
    index = INDEX.replace(
        "- **Картка:** [`docs/ai/tasks/T0.2.md`](tasks/T0.2.md)\n",
        "- **Картка:** [`docs/ai/tasks/T0.2.md`](tasks/T0.2.md)\n- **Примітки (2026-12-12):** забули в картку.\n",
    )
    assert has(errors(mod, index), "T0.2", "картк")


def test_index_block_needs_link(mod: ModuleType) -> None:
    index = INDEX.replace("- **Картка:** [`docs/ai/tasks/T0.2.md`](tasks/T0.2.md)\n", "")
    assert has(errors(mod, index), "T0.2", "Картка")


@pytest.mark.parametrize("key", ["Зробити", "Готово, коли", "Поточний стан", "Наступний крок"])
def test_required_sections(mod: ModuleType, key: str) -> None:
    living = "".join(
        f"- **{k}:** x\n" for k in ("Зробити", "Готово, коли", "Поточний стан", "Наступний крок") if k != key
    )
    assert has(errors(mod, T0_2=card("T0.2", "Відкрита задача", living)), "T0.2", key)


def test_required_section_only_in_journal_does_not_count(mod: ModuleType) -> None:
    living = "- **Зробити:** x\n- **Поточний стан:** x\n- **Наступний крок:** x\n"
    text = card("T0.2", "Відкрита задача", living, "- **Готово, коли:** y\n")
    assert has(errors(mod, T0_2=text), "T0.2", "Готово, коли")


def test_card_needs_journal_heading(mod: ModuleType) -> None:
    text = CARDS["T0.2"].replace("## Журнал\n", "")
    assert has(errors(mod, T0_2=text), "T0.2", "Журнал")


def test_card_title_must_match(mod: ModuleType) -> None:
    text = CARDS["T0.2"].replace("# T0.2 · Відкрита задача", "# T0.3 · Відкрита задача")
    assert has(errors(mod, T0_2=text), "T0.2", "заголов")
    text = CARDS["T0.2"].replace("# T0.2 · Відкрита задача", "# T0.2 · Інша назва")
    assert has(errors(mod, T0_2=text), "T0.2", "заголов")


def test_card_title_has_no_status(mod: ModuleType) -> None:
    text = CARDS["T0.2"].replace("# T0.2 · Відкрита задача", "# T0.2 · Відкрита задача `[~]`")
    assert has(errors(mod, T0_2=text), "T0.2")


def test_living_part_budget_lines_for_open_task(mod: ModuleType) -> None:
    filler = "".join(f"  - пункт {i}\n" for i in range(mod.LIVE_MAX_LINES))
    text = CARDS["T0.2"].replace("- **Поточний стан:**", filler + "- **Поточний стан:**")
    assert has(errors(mod, T0_2=text), "T0.2", "жива частина")


def test_living_part_budget_bytes_for_open_task(mod: ModuleType) -> None:
    filler = "  - " + "я" * mod.LIVE_MAX_BYTES + "\n"
    text = CARDS["T0.2"].replace("- **Поточний стан:**", filler + "- **Поточний стан:**")
    assert has(errors(mod, T0_2=text), "T0.2", "жива частина")


def test_journal_not_budgeted(mod: ModuleType) -> None:
    journal = "".join(f"- **Примітки ({i}):** " + "я" * 200 + "\n" for i in range(mod.LIVE_MAX_LINES * 2))
    text = CARDS["T0.2"] + journal
    assert errors(mod, T0_2=text) == []


def test_closed_task_living_part_not_budgeted(mod: ModuleType) -> None:
    filler = "".join(f"  - пункт {i}\n" for i in range(mod.LIVE_MAX_LINES))
    text = CARDS["T0.1"].replace("- **Поточний стан:**", filler + "- **Поточний стан:**")
    assert errors(mod, T0_1=text) == []


def test_tasks_md_budget(mod: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mod, "TASKS_MAX_BYTES", 100)
    assert has(errors(mod), "TASKS.md")


def test_closed_task_with_open_questions(mod: ModuleType) -> None:
    text = CARDS["T0.1"].replace("- **Наступний крок:** —\n", "- **Наступний крок:** —\n- **Відкриті питання:** чи?\n")
    assert has(errors(mod, T0_1=text), "T0.1", "Відкриті питання")


@pytest.mark.parametrize("answer", ["—", "немає"])
def test_closed_task_with_empty_open_questions(mod: ModuleType, answer: str) -> None:
    text = CARDS["T0.1"].replace(
        "- **Наступний крок:** —\n", f"- **Наступний крок:** —\n- **Відкриті питання:** {answer}\n"
    )
    assert errors(mod, T0_1=text) == []


def test_placeholder_state_rejected(mod: ModuleType) -> None:
    text = CARDS["T0.2"].replace("частина 1/2 закомічена.", mod.PLACEHOLDER)
    assert has(errors(mod, T0_2=text), "T0.2", "Поточний стан")


def test_live_summary(mod: ModuleType) -> None:
    summary = mod.live_summary(CARDS["T0.2"])
    assert summary.next_step == "частина 2/2."
    assert summary.has_questions
    assert not mod.live_summary(CARDS["T0.1"]).has_questions
    assert summary.owner_check == ""


def test_live_summary_owner_check(mod: ModuleType) -> None:
    text = CARDS["T0.2"].replace("- **Поточний стан:**", OWNER_CHECK + "- **Поточний стан:**")
    assert mod.live_summary(text).owner_check == "перезавантажити й подивитись `status`. Потім `[x]`."


def test_repository_plan_passes(mod: ModuleType) -> None:
    index = mod.TASKS.read_text(encoding="utf-8")
    assert mod.check(index, mod.read_cards(mod.CARDS_DIR)) == []
