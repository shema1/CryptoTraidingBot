"""Статична перевірка docker-compose.yml (T0.2, ТЗ §12.2, AGENTS.md інваріант 13).

Живу перевірку (healthy, порт, read-only роль) виконує `scripts/check_db.sh`.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.core.config import REPO_ROOT

COMPOSE = REPO_ROOT / "docker-compose.yml"
TEST_COMPOSE = REPO_ROOT / "docker-compose.test.yml"
INIT_DIR = REPO_ROOT / "infra" / "db" / "init"


@pytest.fixture(scope="module")
def service() -> dict[str, Any]:
    data = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))
    assert set(data["services"]) == {"timescaledb"}, "у compose лише TimescaleDB (ТЗ §2)"
    service: dict[str, Any] = data["services"]["timescaledb"]
    return service


def test_ports_published_on_loopback_only(service: dict[str, Any]) -> None:
    ports = service["ports"]
    assert ports, "порт БД має бути опублікований для локального бекенду"
    assert all(str(p).startswith("127.0.0.1:") for p in ports), f"порт не на 127.0.0.1: {ports}"


def test_restart_policy(service: dict[str, Any]) -> None:
    assert service["restart"] == "unless-stopped"


def test_healthcheck_uses_pg_isready(service: dict[str, Any]) -> None:
    assert "pg_isready" in " ".join(service["healthcheck"]["test"])


def test_data_lives_in_named_volume(service: dict[str, Any]) -> None:
    data = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))
    mounts = [v for v in service["volumes"] if "/var/lib/postgresql/data" in v]
    assert len(mounts) == 1
    volume_name = mounts[0].split(":")[0]
    assert volume_name in data["volumes"], "дані БД мають лежати в іменованому volume, а не в bind mount"


def test_image_tag_is_pinned(service: dict[str, Any]) -> None:
    tag = service["image"].split(":", 1)[1]
    assert not tag.startswith("latest"), "версію образу потрібно закріпити"


def test_passwords_are_required_not_defaulted(service: dict[str, Any]) -> None:
    env = service["environment"]
    for name in ("POSTGRES_PASSWORD", "POSTGRES_READONLY_PASSWORD"):
        assert f"${{{name}:?" in env[name], f"{name} має бути обов'язковим (без default)"


def test_app_password_may_be_missing_until_the_transition(service: dict[str, Any]) -> None:
    """`:?` зупинив би compose, а з ним і наявну БД, доки пароль не додано; без нього не стартує лише застосунок."""
    env = service["environment"]
    assert env["POSTGRES_APP_PASSWORD"] == "${POSTGRES_APP_PASSWORD:-}"  # noqa: S105 — посилання на змінну, не пароль


def test_compose_variables_are_documented_in_env_example() -> None:
    """Усі POSTGRES_* змінні compose є в `Settings` (а отже, і в .env.example — це перевіряє test_env_example)."""
    from app.core.config import Settings

    text = COMPOSE.read_text(encoding="utf-8")
    fields = {name.upper() for name in Settings.model_fields}
    for var in (
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_READONLY_PASSWORD",
        "POSTGRES_APP_PASSWORD",
    ):
        assert var in text
        assert var in fields


def test_init_script_defines_readonly_role_and_test_db() -> None:
    script = (INIT_DIR / "01-roles-and-test-db.sh").read_text(encoding="utf-8")
    assert "ctb_readonly" in script
    assert "default_transaction_read_only" in script
    assert "_test" in script


def test_app_role_script_keeps_the_password_out_of_sight() -> None:
    """Пароль читає сам psql: ні аргументу команди (видно в `ps`), ні запису в журналі сервера."""
    path = INIT_DIR / "02-app-role.sh"
    script = path.read_text(encoding="utf-8")
    assert path.stat().st_mode & 0o111
    assert "\\getenv app_password POSTGRES_APP_PASSWORD" in script
    assert "-v app_password" not in script
    assert "$POSTGRES_APP_PASSWORD" not in script
    for setting in ("log_statement = 'none'", "log_min_error_statement = 'panic'", "log_min_duration_statement = -1"):
        assert script.index(setting) < script.index("ALTER ROLE ctb_app")
    for attribute in ("NOSUPERUSER", "NOCREATEDB", "NOCREATEROLE", "NOREPLICATION", "NOBYPASSRLS"):
        assert f" {attribute}" in script


@pytest.mark.parametrize(
    ("psql", "code"),
    [("exit 0", 0), ("echo '*'", 1), ("exit 2", 2)],
    ids=["volume-init", "running-server", "psql-cannot-connect"],
)
def test_app_role_script_without_a_password(tmp_path: Path, psql: str, code: int) -> None:
    """Порожній пароль прощається лише під час ініціалізації volume; недоступна БД — не ініціалізація."""
    stub = tmp_path / "psql"
    stub.write_text(f"#!/bin/sh\n{psql}\n", encoding="utf-8")
    stub.chmod(0o755)
    result = subprocess.run(  # noqa: S603 — власний скрипт репозиторію з підставним psql
        ["/bin/sh", str(INIT_DIR / "02-app-role.sh")],
        env={"PATH": f"{tmp_path}:/usr/bin:/bin", "POSTGRES_USER": "ctb", "POSTGRES_DB": "ctb"},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == code
    assert "POSTGRES_APP_PASSWORD не задано" in result.stderr


# ---------------------------------------------------------------- одноразова БД для тестів (docker-compose.test.yml)


@pytest.fixture(scope="module")
def test_db_compose() -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load(TEST_COMPOSE.read_text(encoding="utf-8"))
    return data


def test_test_db_is_separate_from_main_db(test_db_compose: dict[str, Any], service: dict[str, Any]) -> None:
    """Інший проєкт, порт і volume: тестовий прогін не може зачепити робочу БД."""
    main = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))
    test_service = test_db_compose["services"]["timescaledb"]
    assert test_db_compose["name"] == "ctb-test"
    assert test_service["ports"] == ["127.0.0.1:5433:5432"]
    assert "127.0.0.1:5433:5432" not in service["ports"]
    assert set(test_db_compose["volumes"]).isdisjoint(main["volumes"])


def test_test_db_uses_the_same_image(test_db_compose: dict[str, Any], service: dict[str, Any]) -> None:
    assert test_db_compose["services"]["timescaledb"]["image"] == service["image"]


def test_test_db_config_does_not_depend_on_checkout(test_db_compose: dict[str, Any]) -> None:
    """Змінні чи bind mount змінили б конфігурацію контейнера між worktree, а змінні ще й могли б внести секрет."""
    assert "${" not in TEST_COMPOSE.read_text(encoding="utf-8")
    sources = [v.split(":")[0] for v in test_db_compose["services"]["timescaledb"]["volumes"]]
    assert set(sources) == set(test_db_compose["volumes"])
