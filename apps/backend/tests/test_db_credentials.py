"""Роль застосунку в кожній точці входу (T0.14): без пароля — код 15, з хибним — код 11 і назва помилки в лозі.

Воркер і колектор ще й перевіряють права ролі до роботи (торговий процес — `tests/test_main.py`).

Запасного варіанта «від власника БД» немає ніде: пароль власника в налаштуваннях є, а процес однаково відмовляє.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Awaitable, Callable
from types import ModuleType
from typing import Any

import pytest
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from app.core.config import APP_DB_ROLE, DEFAULT_TRADING_SYMBOL, Settings
from app.core.db_role import DbRoleCheckUnavailable, DbRoleUnsafe
from app.data import collector
from app.jobs import enqueue, worker
from app.ml import mechanical, order_flow_columns, recheck, research, slippage_calibration
from tests.db.conftest import migrated_db, owner_db, test_db_lock, test_db_url

__all__ = ["migrated_db", "owner_db", "test_db_lock", "test_db_url"]

EXIT_DB_UNAVAILABLE = 11
EXIT_CONFIG_INVALID = 15


def _research_args() -> argparse.Namespace:
    return argparse.Namespace(trading_symbol=None, variant=research.LINE_VARIANTS[DEFAULT_TRADING_SYMBOL][0])


ENTRY_POINTS: dict[str, Callable[[Settings], Awaitable[int]]] = {
    "worker": worker.serve,
    "collector": collector.serve,
    "enqueue-market-data": enqueue.run,
    "enqueue-order-flow": lambda settings: enqueue.run(
        settings,
        enqueue._parse_args([enqueue.COMMAND_ORDER_FLOW, "--from", "2025-12-09", "--to", "2025-12-10"]),
    ),
    "order-flow-columns": lambda settings: order_flow_columns.run(settings, experiment_ids=("exp",), as_json=False),
    "mechanical": lambda settings: mechanical.run(
        settings, strategy=next(iter(mechanical._SPECS)), symbol=settings.trading_symbol
    ),
    "slippage-calibration": lambda settings: slippage_calibration.run(settings, model_versions=[], as_json=False),
    "research": lambda settings: research.run(settings, _research_args()),
    "recheck": lambda settings: recheck.run(settings, 1),
}


def _settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {"postgres_password": "owner-password-is-set", "lock_wait_s": 0, **overrides}
    return Settings(_env_file=None, **values)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ENTRY_POINTS)
async def test_without_the_app_password_the_exit_code_is_15(name: str) -> None:
    with capture_logs() as logs:
        code = await ENTRY_POINTS[name](_settings(postgres_app_password=None))
    assert code == EXIT_CONFIG_INVALID
    assert [entry.get("reason") for entry in logs if entry["log_level"] == "error"] == ["POSTGRES_APP_PASSWORD"]


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("name", ENTRY_POINTS)
async def test_a_wrong_app_password_is_named_in_the_log(name: str, migrated_db: URL) -> None:
    wrong = uuid.uuid4().hex
    settings = _settings(
        postgres_app_password=wrong,
        postgres_host=migrated_db.host,
        postgres_port=migrated_db.port,
        postgres_db=migrated_db.database,
    )
    with capture_logs() as logs:
        code = await ENTRY_POINTS[name](settings)
    assert code == EXIT_DB_UNAVAILABLE
    assert "InvalidPasswordError" in repr(logs)
    assert wrong not in repr(logs)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "code"),
    [
        (DbRoleUnsafe([("excess_delete", "audit_log")]), EXIT_CONFIG_INVALID),
        (DbRoleCheckUnavailable("TimeoutError"), EXIT_DB_UNAVAILABLE),
    ],
    ids=["unsafe-role", "check-failed"],
)
@pytest.mark.parametrize(
    ("module", "first_steps"),
    [
        (worker, ("_record_start", "run_worker")),
        (collector, ("record_process_start", "collect_with_clock")),
    ],
    ids=["worker", "collector"],
)
async def test_the_role_check_stops_the_process_before_any_work(
    monkeypatch: pytest.MonkeyPatch,
    migrated_db: URL,
    module: ModuleType,
    first_steps: tuple[str, str],
    error: Exception,
    code: int,
) -> None:
    """Справжній lock у БД; перевірка — між ним і роботою. Без її виклику процес дійшов би до `no_work`."""
    checked: list[str | None] = []
    worked: list[str] = []

    async def failing(engine: AsyncEngine) -> None:
        checked.append(engine.url.username)
        raise error

    def no_work(step: str) -> Callable[..., Awaitable[None]]:
        async def call(*_args: object, **_kwargs: object) -> None:
            worked.append(step)

        return call

    monkeypatch.setattr(module, "ensure_app_role", failing)
    for step in first_steps:
        monkeypatch.setattr(module, step, no_work(step))
    assert migrated_db.password is not None
    settings = _settings(
        postgres_app_password=str(migrated_db.password),
        postgres_host=migrated_db.host,
        postgres_port=migrated_db.port,
        postgres_db=migrated_db.database,
    )
    assert await module.serve(settings) == code
    assert (checked, worked) == ([APP_DB_ROLE], [])
