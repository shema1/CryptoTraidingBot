"""Hook `SessionStart` показує картки, змінені останніми, з issue Linear, наступним кроком, перевіркою власника
й позначкою питань (T0.12, T0.13). Статусів у репозиторії немає — план і статуси в Linear (рішення 0063)."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

from app.core.config import REPO_ROOT

INDEX = """# План

| № | ID | Задача | Linear | Ризик | Модель / effort | Залежить від |
|---|---|---|---|---|---|---|
| 1 | T1.1 | Перша | GEN-11 | R1 | sonnet / high | — |
| 2 | T1.4 | Четверта | GEN-14, GEN-15 | R1 | sonnet / high | — |
| 3 | T1.5 | П'ята | — | R1 | sonnet / high | — |
"""


def load() -> ModuleType:
    path = REPO_ROOT / ".claude" / "hooks" / "session_context.py"
    spec = importlib.util.spec_from_file_location("session_context", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def card(task_id: str, title: str, next_step: str, questions: str) -> str:
    return (
        f"# {task_id} · {title}\n\n- **Відкриті питання:** {questions}\n"
        f"- **Поточний стан:** є\n- **Наступний крок:** {next_step}\n\n## Журнал\n\n- **Наступний крок:** старе\n"
    )


GIT = {
    "status --porcelain": [" M docs/ai/tasks/T1.1.md", "?? docs/ai/tasks/T1.9.md"],
    "log -10": ["docs/ai/tasks/T1.4.md", "", "docs/ai/tasks/T1.1.md", "docs/ai/tasks/_template.md"],
    "log --oneline": ["abc1234 T1.1 частина 1/2"],
    "status --short": [" M docs/ai/tasks/T1.1.md"],
    "branch --show-current": ["v1"],
}


@pytest.fixture
def hook(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    cards = tmp_path / "docs" / "ai" / "tasks"
    cards.mkdir(parents=True)
    (tmp_path / "docs" / "ai" / "TASKS.md").write_text(INDEX, encoding="utf-8")
    (cards / "T1.1.md").write_text(card("T1.1", "Перша", "написати тест " + "х" * 500, "чий диск?"), encoding="utf-8")
    check = "- **Перевірка власником:** перезавантажити Mac і " + "ш" * 500
    owner = card("T1.4", "Четверта", "чекає власника", "—").replace(
        "- **Поточний стан:**", f"{check}\n- **Поточний стан:**"
    )
    (cards / "T1.4.md").write_text(owner, encoding="utf-8")
    module = load()
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(module, "git", lambda *args: GIT.get(" ".join(args[:2]), []))
    return module


def test_recent_cards_uncommitted_first_without_duplicates(hook: ModuleType) -> None:
    assert hook.recent_card_ids() == ["T1.1", "T1.9", "T1.4"]


def test_card_shows_linear_next_step_and_question_mark(hook: ModuleType) -> None:
    out = hook.recent_cards()
    assert out[0] == "  T1.1 · Перша · Linear GEN-11 (docs/ai/tasks/T1.1.md) · є питання до власника"
    assert out[1].startswith("      далі: написати тест х")
    assert out[1].endswith("…")
    assert len(out[1]) <= 220


def test_missing_card_keeps_id_line(hook: ModuleType) -> None:
    out = hook.recent_cards()
    assert out[2] == "  T1.9 (docs/ai/tasks/T1.9.md)"


def test_owner_check_shown(hook: ModuleType) -> None:
    out = hook.recent_cards()
    at = out.index("  T1.4 · Четверта · Linear GEN-14, GEN-15 (docs/ai/tasks/T1.4.md)")
    assert out[at + 1] == "      далі: чекає власника"
    assert out[at + 2].startswith("      перевірити: перезавантажити Mac і ш")
    assert len(out[at + 2]) <= 220
    assert len(out) == at + 3


def test_limit_of_cards(hook: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    many = [f"docs/ai/tasks/T9.{n}.md" for n in range(20)]
    monkeypatch.setattr(hook, "git", lambda *args: many if args[0] == "log" else [])
    assert len(hook.recent_card_ids()) == hook.MAX_CARDS


def test_main_points_to_linear(hook: ModuleType, capsys: pytest.CaptureFixture[str]) -> None:
    assert hook.main() == 0
    text = capsys.readouterr().out
    assert "T1.1 · Перша · Linear GEN-11" in text
    assert "у Linear" in text
    assert "abc1234" in text
