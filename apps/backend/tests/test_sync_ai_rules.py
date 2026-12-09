"""Генерація налаштувань Codex і Cursor з .claude/ (scripts/sync_ai_rules.py, docs/ai/AI_SETUP.md)."""

from __future__ import annotations

import importlib.util
import os
import tomllib
from types import ModuleType

from app.core.config import REPO_ROOT


def _sync() -> ModuleType:
    spec = importlib.util.spec_from_file_location("ctb_sync_ai_rules", REPO_ROOT / "scripts/sync_ai_rules.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_codex_agents_carry_the_claude_prompt_verbatim() -> None:
    sync = _sync()
    sources = sorted((REPO_ROOT / ".claude/agents").glob("*.md"))
    assert sources
    for src in sources:
        meta, body = sync.split_frontmatter(src.read_text(encoding="utf-8"))
        parsed = tomllib.loads(sync.render_codex_agent(src))
        assert parsed["name"] == meta["name"]
        assert parsed["description"] == meta["description"]
        assert parsed["developer_instructions"] == body
        assert parsed["model_reasoning_effort"] == sync.EFFORT[meta["effort"]]


def test_toml_string_survives_quotes_and_backslashes() -> None:
    text = 'лапки " і """ та \\d+ і \\n буквально\n'
    parsed = tomllib.loads("x = " + _sync().toml_multiline(text))
    assert parsed["x"] == text


def test_generated_files_and_skill_links_are_up_to_date() -> None:
    sync = _sync()
    assert sync.check(sync.build(), sync.skill_links()) == 0
    for link, target in sync.skill_links().items():
        assert os.path.islink(link)
        assert (link.parent / target).resolve() == (REPO_ROOT / ".claude/skills" / link.name).resolve()
