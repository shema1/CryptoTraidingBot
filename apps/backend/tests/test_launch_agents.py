"""launchd-агенти колектора, воркера (T1.12) і торгового процесу (T5.10), ТЗ §12.1.1: перевірка згенерованих plist."""

from __future__ import annotations

import plistlib
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from app.core.config import REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "macos" / "launch_agents.sh"
TEMPLATE = REPO_ROOT / "infra" / "macos" / "launch-agent.plist.template"
SERVICES = {"collector": "app.data.collector", "worker": "app.jobs.worker", "backend": "app"}

pytestmark = pytest.mark.skipif(
    sys.platform != "darwin" or shutil.which("sh") is None, reason="T1.12: launchd-агенти — лише macOS"
)


def _render(name: str) -> dict[str, Any]:
    result = subprocess.run(  # noqa: S603 — фіксований скрипт репозиторію, аргументи без вводу користувача
        ["/bin/sh", str(SCRIPT), "render", name],
        check=True,
        capture_output=True,
    )
    loaded = plistlib.loads(result.stdout)
    assert isinstance(loaded, dict)
    return loaded


@pytest.mark.parametrize(("name", "module"), sorted(SERVICES.items()))
def test_agent_runs_the_module_under_a_sleep_assertion(name: str, module: str) -> None:
    plist = _render(name)
    assert plist["Label"] == f"com.cryptotradingbot.{name}"
    shell, flag, command = plist["ProgramArguments"]
    assert (shell, flag) == ("/bin/sh", "-c")
    # caffeinate стежить за PID оболонки, а exec віддає цей PID Python: SIGTERM launchctl отримує сам процес.
    assert command.startswith("/usr/bin/caffeinate -i -s -w $$ & exec ")
    assert command.endswith(f" -m {module}")
    assert str(REPO_ROOT / "apps" / "backend" / ".venv" / "bin" / "python") in command
    assert plist["WorkingDirectory"] == str(REPO_ROOT / "apps" / "backend")


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_agent_restarts_only_after_a_failure(name: str) -> None:
    plist = _render(name)
    assert plist["RunAtLoad"] is True
    # Код 0 — штатна зупинка (SIGTERM); ненульовий (втрата lock, БД недоступна) — перезапуск (T0.6).
    assert plist["KeepAlive"] == {"SuccessfulExit": False}
    assert plist["ThrottleInterval"] >= 10


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_agent_logs_through_rotating_files_not_launchd_stderr(name: str) -> None:
    plist = _render(name)
    assert plist["EnvironmentVariables"]["LOG_CONSOLE"] == "false"
    assert plist["StandardErrorPath"] == str(REPO_ROOT / "logs" / "launchd" / f"{name}.launchd.log")


def test_template_never_takes_over_a_lock() -> None:
    """Перехоплення lock — лише вручну з TTY (T0.6): у службі прапорця немає."""
    assert "takeover" not in TEMPLATE.read_text(encoding="utf-8").lower()
    assert "takeover" not in SCRIPT.read_text(encoding="utf-8").lower()


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_agent_gets_time_to_stop_cleanly(name: str) -> None:
    """launchd чекає ExitTimeOut між SIGTERM і SIGKILL: більше за бюджет зупинки процесу (5 с, T0.6)."""
    assert _render(name)["ExitTimeOut"] >= 20


def test_trading_process_has_its_own_install_command() -> None:
    """Торговий процес торгує ключами: автозапуск вмикається окремою командою, а не разом з колектором (T5.10)."""
    text = SCRIPT.read_text(encoding="utf-8")
    assert 'SERVICES="collector:app.data.collector worker:app.jobs.worker"' in text
    assert 'BACKEND_SERVICES="backend:app"' in text
    assert "install-backend)" in text
    assert "uninstall-backend)" in text


def test_unknown_service_is_refused() -> None:
    with pytest.raises(subprocess.CalledProcessError) as exc:
        _render("trader")
    assert exc.value.returncode == 2


def test_script_and_template_exist() -> None:
    assert Path(SCRIPT).is_file()
    assert Path(TEMPLATE).is_file()


# ---------------------------------------------------------------------------------------------------- копії БД (T5.9)

BACKUP_TEMPLATE = REPO_ROOT / "infra" / "macos" / "backup-agent.plist.template"
BACKUPS = {
    "backup-dump": ("dump", {"Hour": 4, "Minute": 20}),
    "backup-verify": ("verify", {"Day": 1, "Hour": 5, "Minute": 20}),
}


@pytest.mark.parametrize("name", sorted(BACKUPS))
def test_backup_agent_runs_on_schedule_not_in_a_loop(name: str) -> None:
    command, calendar = BACKUPS[name]
    plist = _render(name)
    assert plist["Label"] == f"com.cryptotradingbot.{name}"
    assert plist["StartCalendarInterval"] == calendar
    # Збій не перезапускається в циклі: наступна спроба — за розкладом, про збій повідомляє сама команда.
    assert "KeepAlive" not in plist
    assert plist["RunAtLoad"] is False
    shell, flag, line = plist["ProgramArguments"]
    assert (shell, flag) == ("/bin/sh", "-c")
    assert line.startswith("/usr/bin/caffeinate -i -s -w $$ & exec ")
    assert line.endswith(f" -m app.jobs.backup {command}")
    assert plist["WorkingDirectory"] == str(REPO_ROOT / "apps" / "backend")


@pytest.mark.parametrize("name", sorted(BACKUPS))
def test_backup_agent_finds_docker(name: str) -> None:
    plist = _render(name)
    path = plist["EnvironmentVariables"]["PATH"].split(":")
    # Docker Desktop (/usr/local/bin), Homebrew і OrbStack: `docker compose exec` запускає pg_dump у контейнері.
    assert {"/usr/local/bin", "/opt/homebrew/bin", str(Path.home() / ".orbstack" / "bin")} <= set(path)
    assert plist["EnvironmentVariables"]["LOG_CONSOLE"] == "false"
    assert plist["StandardErrorPath"] == str(REPO_ROOT / "logs" / "launchd" / f"{name}.launchd.log")


def test_backup_template_exists() -> None:
    assert BACKUP_TEMPLATE.is_file()


# ------------------------------------------------------------------- що може зупинити збір ліквідацій (T1.10, T1.12)


def _status(tmp_path: Path, *, power: str, docker_settings: str | None) -> str:
    """`status` з підмінними `launchctl` (агентів немає) і `pmset`, а також налаштуваннями Docker Desktop."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "launchctl").write_text("#!/bin/sh\nexit 1\n")
    (bin_dir / "pmset").write_text(
        f"#!/bin/sh\necho \"Now drawing from '{power}'\"\necho ' -InternalBattery-0 (id=1)\t80%; discharging'\n"
    )
    for tool in bin_dir.iterdir():
        tool.chmod(0o755)
    settings = tmp_path / "settings-store.json"
    if docker_settings is not None:
        settings.write_text(docker_settings)
    result = subprocess.run(  # noqa: S603 — фіксований скрипт репозиторію, аргументи без вводу користувача
        ["/bin/sh", str(SCRIPT), "status"],
        check=True,
        capture_output=True,
        text=True,
        env={
            "PATH": f"{bin_dir}:/usr/bin:/bin",
            "HOME": str(tmp_path),
            "CTB_DOCKER_SETTINGS": str(settings),
        },
    )
    return result.stdout


def test_status_warns_about_battery_and_docker_without_autostart(tmp_path: Path) -> None:
    # 2026-11/12: Mac засинав (батарея, кришка, «Сон»), а після перезавантаження БД не піднімалась без ручного старту
    # Docker Desktop — години ліквідацій за цей час втрачено назавжди.
    out = _status(tmp_path, power="Battery Power", docker_settings='{"AutoStart": false, "other": 1}')
    assert "com.cryptotradingbot.collector: не встановлено" in out
    assert "УВАГА: живлення — Battery Power" in out
    assert "УВАГА: Docker Desktop не стартує при вході" in out


def test_status_is_quiet_on_ac_power_with_docker_autostart(tmp_path: Path) -> None:
    out = _status(tmp_path, power="AC Power", docker_settings='{"AutoStart": true}')
    assert "живлення: мережа" in out
    assert "УВАГА" not in out


def test_status_without_docker_settings_does_not_guess(tmp_path: Path) -> None:
    out = _status(tmp_path, power="AC Power", docker_settings=None)
    assert "Docker Desktop" not in out
