"""systemd-юніти для WSL2 (T5.10, ТЗ §12, §12.1): перевірка згенерованих файлів без systemd.

Рендер — лише `sed` у `scripts/wsl/systemd_units.sh`, тож тести йдуть на будь-якій ОС з `/bin/sh`. Встановлення
(`systemctl --user`) і поведінку після перезавантаження Windows перевіряє власник (docs/runbooks/autostart.md).
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from app.core.config import REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "wsl" / "systemd_units.sh"
TEMPLATES = REPO_ROOT / "infra" / "linux" / "systemd"
PS_SCRIPT = REPO_ROOT / "scripts" / "windows" / "register-wsl-autostart.ps1"
BACKEND = REPO_ROOT / "apps" / "backend"
PYTHON = BACKEND / ".venv" / "bin" / "python"
LOGS = REPO_ROOT / "logs" / "systemd"

SERVICES = {"collector": "app.data.collector", "worker": "app.jobs.worker", "backend": "app"}
BACKUPS = {"backup-dump": ("dump", "*-*-* 04:20:00"), "backup-verify": ("verify", "*-*-01 05:20:00")}

pytestmark = pytest.mark.skipif(shutil.which("sh") is None, reason="рендер юнітів — POSIX sh")

Unit = dict[str, dict[str, list[str]]]


def _render(name: str) -> str:
    result = subprocess.run(  # noqa: S603 — фіксований скрипт репозиторію, аргументи без вводу користувача
        ["/bin/sh", str(SCRIPT), "render", name],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout


def _parse(text: str) -> Unit:
    """Розбір юніта: секція → ключ → усі значення (systemd дозволяє повтор ключа)."""
    unit: Unit = {}
    section: dict[str, list[str]] | None = None
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";")):
            continue
        if line.startswith("[") and line.endswith("]"):
            section = unit.setdefault(line[1:-1], {})
            continue
        assert section is not None, f"ключ поза секцією: {line}"
        key, sep, value = line.partition("=")
        assert sep, f"рядок без '=': {line}"
        section.setdefault(key, []).append(value)
    return unit


def _one(unit: Unit, section: str, key: str) -> str:
    values = unit[section][key]
    assert len(values) == 1, f"{section}.{key}: {values}"
    return values[0]


@pytest.mark.parametrize(("name", "module"), sorted(SERVICES.items()))
def test_service_runs_the_module_from_the_backend_venv(name: str, module: str) -> None:
    unit = _parse(_render(f"{name}.service"))
    assert _one(unit, "Service", "ExecStart") == f'"{PYTHON}" -m {module}'
    assert _one(unit, "Service", "WorkingDirectory") == str(BACKEND)
    assert "LOG_CONSOLE=false" in unit["Service"]["Environment"]
    assert _one(unit, "Install", "WantedBy") == "default.target"


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_service_restarts_only_after_a_failure_and_never_gives_up(name: str) -> None:
    unit = _parse(_render(f"{name}.service"))
    # Код 0 — штатна зупинка (SIGTERM); ненульовий (втрата lock, БД недоступна, конфіг) — перезапуск (T0.6).
    assert _one(unit, "Service", "Restart") == "on-failure"
    assert int(_one(unit, "Service", "RestartSec")) >= 10
    # Без цього systemd після 5 невдач за 10 с назавжди лишає службу в failed (напр. БД піднімається довше).
    assert _one(unit, "Unit", "StartLimitIntervalSec") == "0"


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_service_gets_time_to_stop_cleanly(name: str) -> None:
    unit = _parse(_render(f"{name}.service"))
    assert _one(unit, "Service", "KillSignal") == "SIGTERM"
    # Лише головний процес: дочірні він зупиняє сам; SIGKILL — після TimeoutStopSec (> бюджету зупинки 5 с, T0.6).
    assert _one(unit, "Service", "KillMode") == "mixed"
    assert int(_one(unit, "Service", "TimeoutStopSec")) >= 20


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_service_logs_to_files_not_journal_console(name: str) -> None:
    unit = _parse(_render(f"{name}.service"))
    target = f"append:{LOGS / f'{name}.systemd.log'}"
    assert _one(unit, "Service", "StandardOutput") == target
    assert _one(unit, "Service", "StandardError") == target


@pytest.mark.parametrize(("name", "spec"), sorted(BACKUPS.items()))
def test_backup_runs_once_on_schedule_not_in_a_loop(name: str, spec: tuple[str, str]) -> None:
    command, calendar = spec
    service = _parse(_render(f"{name}.service"))
    assert _one(service, "Service", "Type") == "oneshot"
    assert _one(service, "Service", "ExecStart") == f'"{PYTHON}" -m app.jobs.backup {command}'
    # Збій не перезапускається в циклі: наступна спроба — за розкладом, про збій повідомляє сама команда (T5.9).
    assert "Restart" not in service["Service"]
    assert "Install" not in service
    # `docker compose exec` запускає pg_dump у контейнері: docker має бути в PATH.
    path_env = [v for v in service["Service"]["Environment"] if v.startswith("PATH=")]
    assert len(path_env) == 1
    assert "/usr/bin" in path_env[0].removeprefix("PATH=").split(":")

    timer = _parse(_render(f"{name}.timer"))
    assert _one(timer, "Timer", "OnCalendar") == calendar
    # Пропущений через сон чи вимкнений ПК запуск — одразу після старту (передано з T5.9).
    assert _one(timer, "Timer", "Persistent") == "true"
    assert _one(timer, "Timer", "Unit") == f"{name}.service"
    assert _one(timer, "Install", "WantedBy") == "timers.target"


def test_templates_and_scripts_never_take_over_a_lock() -> None:
    """Перехоплення lock — лише вручну з TTY (T0.6): у службах прапорця немає."""
    for path in [SCRIPT, PS_SCRIPT, *TEMPLATES.iterdir()]:
        assert "takeover" not in path.read_text(encoding="utf-8").lower(), path


def test_units_carry_no_secrets_or_env_file() -> None:
    """`.env` читає сам `Settings` з робочої теки; секрети не потрапляють у файли юнітів (інваріант 12)."""
    for path in TEMPLATES.iterdir():
        text = path.read_text(encoding="utf-8")
        assert "EnvironmentFile" not in text, path
        for marker in ("API_TOKEN", "BYBIT_", "TELEGRAM_", "HEARTBEAT_URL", "POSTGRES_PASSWORD"):
            assert marker not in text, (path, marker)


def test_trading_process_has_its_own_install_command() -> None:
    """Торговий процес торгує ключами: автозапуск вмикається окремою командою (T5.10, як на macOS)."""
    text = SCRIPT.read_text(encoding="utf-8")
    assert 'SERVICES="collector:app.data.collector worker:app.jobs.worker"' in text
    assert 'BACKEND_SERVICES="backend:app"' in text
    assert "install-backend)" in text
    assert "uninstall-backend)" in text


def test_unknown_unit_is_refused() -> None:
    with pytest.raises(subprocess.CalledProcessError) as exc:
        _render("trader.service")
    assert exc.value.returncode == 2


def test_windows_task_keeps_wsl_running_without_a_time_limit() -> None:
    """WSL зупиняє дистрибутив, коли немає процесу wsl.exe (systemd-служби його не тримають): задача тримає його."""
    text = PS_SCRIPT.read_text(encoding="utf-8")
    assert "sleep infinity" in text
    assert "-ExecutionTimeLimit ([TimeSpan]::Zero)" in text
    assert "-RestartCount" in text


def test_files_exist() -> None:
    assert Path(SCRIPT).is_file()
    assert Path(PS_SCRIPT).is_file()
    assert {p.name for p in TEMPLATES.iterdir()} == {
        "service.template",
        "backup.service.template",
        "backup.timer.template",
    }
