"""T5.10: `launch_agents.sh` чекає вивантаження агента після `bootout`, перш ніж робити `bootstrap`.

Підроблений `launchctl` у PATH відтворює дефект 2026-12-08: `bootout` повертається одразу, а завдання лишається в
launchd ще кілька опитувань `print`; `bootstrap` у цей час падає з кодом 5. Тест працює і на Linux (без launchd).
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from app.core.config import REPO_ROOT

pytestmark = pytest.mark.skipif(shutil.which("sh") is None, reason="потрібна POSIX-оболонка")

FAKE_LAUNCHCTL = """#!/bin/sh
# Стан у $FAKE_DIR: loaded (файл є — завдання завантажене), pending (скільки ще print його бачать після bootout).
echo "$1" >> "$FAKE_DIR/calls"
case "$1" in
    bootout)
        if [ -f "$FAKE_DIR/loaded" ]; then echo "${FAKE_PRINTS_AFTER_BOOTOUT:-0}" > "$FAKE_DIR/pending"; fi
        exit 0 ;;
    print)
        [ -f "$FAKE_DIR/loaded" ] || exit 113
        if [ -f "$FAKE_DIR/pending" ]; then
            n="$(cat "$FAKE_DIR/pending")"
            if [ "$n" -le 0 ]; then rm -f "$FAKE_DIR/loaded" "$FAKE_DIR/pending"; exit 113; fi
            echo $((n - 1)) > "$FAKE_DIR/pending"
        fi
        exit 0 ;;
    bootstrap)
        if [ -f "$FAKE_DIR/loaded" ]; then echo "Bootstrap failed: 5: Input/output error" >&2; exit 5; fi
        touch "$FAKE_DIR/loaded"; exit 0 ;;
esac
exit 0
"""


@pytest.fixture
def sandbox(tmp_path: Path) -> dict[str, Path]:
    repo = tmp_path / "repo"
    (repo / "scripts" / "macos").mkdir(parents=True)
    (repo / "infra").mkdir()
    shutil.copy(REPO_ROOT / "scripts" / "macos" / "launch_agents.sh", repo / "scripts" / "macos")
    shutil.copytree(REPO_ROOT / "infra" / "macos", repo / "infra" / "macos")
    python = repo / "apps" / "backend" / ".venv" / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/bin/sh\n")
    python.chmod(0o755)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in (("launchctl", FAKE_LAUNCHCTL), ("plutil", "#!/bin/sh\nexit 0\n")):
        (bin_dir / name).write_text(body)
        (bin_dir / name).chmod(0o755)
    fake = tmp_path / "fake"
    fake.mkdir()
    (tmp_path / "home").mkdir()
    return {"repo": repo, "bin": bin_dir, "fake": fake, "home": tmp_path / "home"}


def _run(
    sb: dict[str, Path], *args: str, prints_after: int = 0, wait_s: str = "40"
) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "PATH": f"{sb['bin']}:{os.environ['PATH']}",
        "HOME": str(sb["home"]),
        "FAKE_DIR": str(sb["fake"]),
        "FAKE_PRINTS_AFTER_BOOTOUT": str(prints_after),
        "CTB_BOOTOUT_SLEEP": "0.01",
        "CTB_BOOTOUT_WAIT_S": wait_s,
    }
    return subprocess.run(  # noqa: S603 — фіксований скрипт у тимчасовому репозиторії
        ["/bin/sh", str(sb["repo"] / "scripts" / "macos" / "launch_agents.sh"), *args],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _calls(sb: dict[str, Path]) -> list[str]:
    path = sb["fake"] / "calls"
    return path.read_text().split() if path.exists() else []


def test_bootstrap_waits_until_launchd_forgets_the_agent(sandbox: dict[str, Path]) -> None:
    (sandbox["fake"] / "loaded").touch()  # оновлення вже запущеного агента
    result = _run(sandbox, "install-backend", prints_after=3)
    assert result.returncode == 0, result.stderr
    calls = _calls(sandbox)
    assert calls.index("bootout") < calls.index("bootstrap")
    # між bootout і bootstrap — опитування print, поки воно не перестало бачити завдання
    between = calls[calls.index("bootout") + 1 : calls.index("bootstrap")]
    assert between.count("print") >= 4
    assert set(between) == {"print"}
    assert (sandbox["fake"] / "loaded").exists()  # агент знову завантажений


def test_fresh_install_does_not_wait(sandbox: dict[str, Path]) -> None:
    result = _run(sandbox, "install-backend")
    assert result.returncode == 0, result.stderr
    assert _calls(sandbox) == ["bootout", "print", "bootstrap"]


def test_stuck_agent_is_an_explicit_error_not_a_blind_bootstrap(sandbox: dict[str, Path]) -> None:
    (sandbox["fake"] / "loaded").touch()
    result = _run(sandbox, "install-backend", prints_after=10_000, wait_s="1")
    assert result.returncode == 1
    assert "не вивантажив" in result.stderr
    assert "bootstrap" not in _calls(sandbox)


def test_every_install_and_uninstall_path_waits(sandbox: dict[str, Path]) -> None:
    text = (REPO_ROOT / "scripts" / "macos" / "launch_agents.sh").read_text(encoding="utf-8")
    # жодного «голого» bootout поза допоміжною функцією
    code = [line for line in text.splitlines() if not line.lstrip().startswith("#")]
    assert sum("launchctl bootout" in line for line in code) == 1
    assert text.count("bootout_and_wait") >= 5  # визначення + install, install-backup, uninstall, uninstall-backup


def test_install_backup_waits_for_each_agent(sandbox: dict[str, Path]) -> None:
    (sandbox["fake"] / "loaded").touch()
    result = _run(sandbox, "install-backup", prints_after=2)
    assert result.returncode == 0, result.stderr
    calls = _calls(sandbox)
    assert calls.index("bootout") < calls.index("bootstrap")
