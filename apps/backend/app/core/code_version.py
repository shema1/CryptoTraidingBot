"""Версія коду процесу: git-коміт і ознака незакомічених змін (T6.18, b3-ui.md Е2, рішення власника 2026-12-15).

Процес визначає її один раз на старті: це версія коду, який він завантажив. Зміни після старту на запущений процес
не впливають, тому повторно не перевіряються. `dirty` — є незакомічені або нові (не в `.gitignore`) файли в теці
бекенду (`apps/backend`): саме цей код виконують процеси. git недоступний, тека не в репозиторії, таймаут — обидва
поля `None` («невідомо»), процес працює далі: версія лише показується людині й нічого не дозволяє.
"""

from __future__ import annotations

import asyncio
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from app.core.logging import get_logger

__all__ = [
    "BACKEND_ROOT",
    "GIT_TIMEOUT_S",
    "UNKNOWN_VERSION",
    "CodeVersion",
    "detect_code_version",
    "read_code_version",
]

_log = get_logger(__name__)

# Тека `apps/backend`: `app/core/code_version.py` → три рівні вгору.
BACKEND_ROOT: Final = Path(__file__).resolve().parents[2]
GIT_TIMEOUT_S: Final = 5.0
_COMMIT_RE: Final = re.compile(r"[0-9a-f]{40,64}")


@dataclass(frozen=True, slots=True)
class CodeVersion:
    """`commit` — повний хеш HEAD; `dirty` — є зміни поза комітом. Обидва `None` — версія невідома."""

    commit: str | None
    dirty: bool | None

    @property
    def known(self) -> bool:
        return self.commit is not None and self.dirty is not None


UNKNOWN_VERSION: Final = CodeVersion(commit=None, dirty=None)


def _git(root: Path, *args: str) -> str:
    completed = subprocess.run(  # noqa: S603 — фіксована команда git без введення користувача
        ["git", "-C", str(root), *args],  # noqa: S607 — git з PATH, як у людини в терміналі
        capture_output=True,
        text=True,
        timeout=GIT_TIMEOUT_S,
        check=True,
        # Без optional locks `git status` не пише `.git/index` і не заважає людині в терміналі.
        env={**os.environ, "GIT_OPTIONAL_LOCKS": "0", "LC_ALL": "C"},
    )
    return completed.stdout


def read_code_version(root: Path = BACKEND_ROOT) -> CodeVersion:
    """Коміт HEAD і ознака змін у `root`. Будь-який збій git — `CodeVersion(None, None)` і warning у лог."""
    try:
        commit = _git(root, "rev-parse", "HEAD").strip()
        if _COMMIT_RE.fullmatch(commit) is None:
            _log.warning("code_version_unknown", reason="bad_commit")
            return UNKNOWN_VERSION
        status = _git(root, "status", "--porcelain", "--", ".")
    except (OSError, subprocess.SubprocessError) as exc:
        _log.warning("code_version_unknown", reason=type(exc).__name__)
        return UNKNOWN_VERSION
    return CodeVersion(commit=commit, dirty=bool(status.strip()))


async def detect_code_version(root: Path = BACKEND_ROOT) -> CodeVersion:
    """`read_code_version` у потоці: процес git не блокує цикл подій."""
    return await asyncio.to_thread(read_code_version, root)
