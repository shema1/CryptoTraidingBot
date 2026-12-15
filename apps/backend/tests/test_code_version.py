"""Версія коду процесу (T6.18 2/3): git-коміт і ознака змін; без git — «невідомо»."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from app.core.code_version import UNKNOWN_VERSION, detect_code_version, read_code_version

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git не встановлено (T6.18: версія невідома)")


def _git(root: Path, *args: str) -> str:
    return subprocess.run(  # noqa: S603 — фіксована команда git тесту
        ["git", "-C", str(root), *args],  # noqa: S607 — git з PATH
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    (root / "backend").mkdir(parents=True)
    _git(root, "init", "-q")
    _git(root, "config", "user.email", "test@example.invalid")
    _git(root, "config", "user.name", "test")
    (root / "backend" / "a.py").write_text("x = 1\n")
    (root / "other.txt").write_text("1\n")
    _git(root, "add", ".")
    _git(root, "commit", "-q", "-m", "init")
    return root


def test_clean_checkout_reports_the_commit(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    version = read_code_version(root / "backend")
    assert version.commit == _git(root, "rev-parse", "HEAD")
    assert version.dirty is False
    assert version.known


def test_changes_inside_the_backend_make_it_dirty(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    (root / "backend" / "a.py").write_text("x = 2\n")
    assert read_code_version(root / "backend").dirty is True


def test_new_untracked_file_inside_the_backend_makes_it_dirty(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    (root / "backend" / "new.py").write_text("y = 1\n")
    assert read_code_version(root / "backend").dirty is True


def test_changes_outside_the_backend_do_not_count(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    (root / "other.txt").write_text("2\n")
    assert read_code_version(root / "backend").dirty is False


def test_not_a_repository_is_unknown(tmp_path: Path) -> None:
    plain = tmp_path / "plain"
    plain.mkdir()
    version = read_code_version(plain)
    assert version == UNKNOWN_VERSION
    assert not version.known


def test_repository_without_commits_is_unknown(tmp_path: Path) -> None:
    root = tmp_path / "empty"
    root.mkdir()
    _git(root, "init", "-q")
    assert read_code_version(root) == UNKNOWN_VERSION


@pytest.mark.asyncio
async def test_detect_runs_off_the_event_loop(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    assert (await detect_code_version(root / "backend")).commit == _git(root, "rev-parse", "HEAD")
