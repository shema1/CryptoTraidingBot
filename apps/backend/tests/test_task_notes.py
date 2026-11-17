"""Перенесення приміток закритих задач з `docs/ai/TASKS.md` у `docs/ai/tasks/` (T0.10).

Скрипт `scripts/split_task_notes.py` мусить переносити текст дослівно, без втрат і дублів, і бути
ідемпотентним; у репозиторії не лишається неперенесених приміток закритих задач.
"""

from __future__ import annotations

import importlib.util
import sys
from types import ModuleType

import pytest

from app.core.config import REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "split_task_notes.py"

SAMPLE = """# План

## 3. Задачі

### Етап 0. Фундамент

#### T0.1 · Готова задача `[x]`
- **Ризик:** R1 · **Модель:** Sonnet 5.5
- **Зробити:** каркас.
- **Готово, коли:** тести проходять.
- **Передано з попередніх задач:**
  - (T0.0) вимога
- **Примітки (2026-10-28):** зроблено.
  Продовження примітки.

- **Рев'ю (2026-10-29):** блокерів немає.

#### T0.2 · Відкрита задача `[ ]`
- **Ризик:** R2
- **Зробити:** щось.
- **Примітки (2026-10-30):** попередження для виконавця.

#### T0.3 · В роботі `[~]`
- **Ризик:** R3
- **Примітки (2026-11-01, частина 1/2):** зроблено частину.

## 5. Відкриті питання власника
- питання
"""


@pytest.fixture(scope="module")
def mod() -> ModuleType:
    spec = importlib.util.spec_from_file_location("split_task_notes", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["split_task_notes"] = module
    spec.loader.exec_module(module)
    return module


def test_closed_task_moved_verbatim(mod: ModuleType) -> None:
    new_text, moved = mod.split(SAMPLE)
    assert list(moved) == ["T0.1"]
    _, chunk = moved["T0.1"]
    original = SAMPLE.split("\n")
    start = original.index("- **Зробити:** каркас.")
    end = original.index("- **Рев'ю (2026-10-29):** блокерів немає.")
    assert chunk == original[start : end + 1]
    assert "- **Ризик:** R1 · **Модель:** Sonnet 5.5" in new_text
    assert mod.link_line("T0.1") in new_text
    assert "каркас" not in new_text


def test_open_and_in_progress_tasks_untouched(mod: ModuleType) -> None:
    new_text, _ = mod.split(SAMPLE)
    for line in (
        "- **Примітки (2026-10-30):** попередження для виконавця.",
        "- **Примітки (2026-11-01, частина 1/2):** зроблено частину.",
        "## 5. Відкриті питання власника",
        "- питання",
    ):
        assert line in new_text


def test_idempotent(mod: ModuleType) -> None:
    once, _ = mod.split(SAMPLE)
    twice, moved_again = mod.split(once)
    assert twice == once
    assert moved_again == {}


def test_lossless_check_rejects_lost_line(mod: ModuleType) -> None:
    old = SAMPLE.split("\n")
    new_text, moved = mod.split(SAMPLE)
    title, chunk = moved["T0.1"]
    with pytest.raises(SystemExit):
        mod.verify_lossless(old, new_text.split("\n"), {"T0.1": (title, chunk[:-1])})


def test_repo_tasks_md_has_no_unmoved_notes(mod: ModuleType) -> None:
    text = mod.TASKS.read_text(encoding="utf-8")
    _, moved = mod.split(text)
    assert moved == {}, f"запустіть python3 scripts/split_task_notes.py: {sorted(moved)}"
    assert len(text.encode("utf-8")) <= mod.MAX_BYTES


def test_repo_note_links_resolve(mod: ModuleType) -> None:
    text = mod.TASKS.read_text(encoding="utf-8")
    for item in mod.parse(text.split("\n")):
        if isinstance(item, str) or item.status != "x":
            continue
        assert mod.link_line(item.task_id) in text, f"{item.task_id}: немає посилання на примітки"
        assert (mod.NOTES_DIR / f"{item.task_id}.md").is_file(), f"немає docs/ai/tasks/{item.task_id}.md"
