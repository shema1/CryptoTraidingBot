"""Hook `SessionStart` показує задачі в роботі з наступним кроком і позначкою питань (T0.12)
і окремо чергу перевірок власника `[?]` (T0.13)."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

from app.core.config import REPO_ROOT

INDEX = """# План
#### T1.1 · Перша `[~]`
#### T1.2 · Друга `[!]`
#### T1.3 · Третя `[ ]`
#### T1.4 · Четверта `[?]`
#### T1.5 · П'ята `[?]`
"""


def load() -> ModuleType:
    path = REPO_ROOT / ".claude" / "hooks" / "session_context.py"
    spec = importlib.util.spec_from_file_location("session_context", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def card(task_id: str, next_step: str, questions: str) -> str:
    return (
        f"# {task_id} · Назва\n\n- **Відкриті питання:** {questions}\n"
        f"- **Поточний стан:** є\n- **Наступний крок:** {next_step}\n\n## Журнал\n\n- **Наступний крок:** старе\n"
    )


@pytest.fixture
def hook(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    cards = tmp_path / "docs" / "ai" / "tasks"
    cards.mkdir(parents=True)
    (tmp_path / "docs" / "ai" / "TASKS.md").write_text(INDEX, encoding="utf-8")
    (cards / "T1.1.md").write_text(card("T1.1", "написати тест " + "х" * 500, "чий диск?"), encoding="utf-8")
    check = "- **Перевірка власником:** перезавантажити Mac і " + "ш" * 500
    owner = card("T1.4", "перевірка власником → `[x]`", "—").replace(
        "- **Поточний стан:**", f"{check}\n- **Поточний стан:**"
    )
    (cards / "T1.4.md").write_text(owner, encoding="utf-8")
    module = load()
    monkeypatch.setattr(module, "ROOT", tmp_path)
    return module


def test_active_task_shows_next_step_and_question_mark(hook: ModuleType) -> None:
    out = hook.active_tasks()
    assert out[0] == "  [~] T1.1 · Перша (docs/ai/tasks/T1.1.md) · є питання до власника"
    assert out[1].startswith("      далі: написати тест х")
    assert out[1].endswith("…")
    assert len(out[1]) <= 220


def test_missing_card_keeps_task_line(hook: ModuleType) -> None:
    out = hook.active_tasks()
    assert out[2] == "  [!] T1.2 · Друга (docs/ai/tasks/T1.2.md)"
    assert len(out) == 3


def test_owner_queue_shows_what_to_check(hook: ModuleType) -> None:
    out = hook.owner_queue()
    assert out[0] == "  [?] T1.4 · Четверта (docs/ai/tasks/T1.4.md)"
    assert out[1].startswith("      перевірити: перезавантажити Mac і ш")
    assert out[1].endswith("…")
    assert len(out[1]) <= 220
    assert out[2] == "  [?] T1.5 · П'ята (docs/ai/tasks/T1.5.md)"
    assert len(out) == 3


def test_main_prints_owner_queue_separately(hook: ModuleType, capsys: pytest.CaptureFixture[str]) -> None:
    assert hook.main() == 0
    text = capsys.readouterr().out
    active, owner = text.split("Чекають перевірки власника `[?]`:")
    assert "T1.1" in active
    assert "T1.4" not in active
    assert "T1.4" in owner
