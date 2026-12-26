"""План оновлення віддаленого комп'ютера (`scripts/remote/update_plan.py`): класифікація змін і розбір стану."""

from __future__ import annotations

import importlib.util
import sys
from types import ModuleType

import pytest

from app.core.config import REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "remote" / "update_plan.py"


@pytest.fixture(scope="module")
def plan() -> ModuleType:
    spec = importlib.util.spec_from_file_location("update_plan", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["update_plan"] = module
    spec.loader.exec_module(module)
    return module


def test_no_changes_is_none(plan: ModuleType) -> None:
    verdict = plan.classify([], new_migrations=[], long_run_active=True)
    assert verdict.level == "none"


def test_web_docs_tests_only_is_safe_even_during_run(plan: ModuleType) -> None:
    changed = [
        "apps/web/src/App.tsx",
        "docs/runbooks/getting-started.md",
        "apps/backend/tests/test_x.py",
        "scripts/x.py",
    ]
    assert plan.classify(changed, new_migrations=[], long_run_active=True).level == "safe"


def test_non_semantic_backend_code_needs_restart_not_block(plan: ModuleType) -> None:
    changed = ["apps/backend/app/api/system.py"]
    verdict = plan.classify(changed, new_migrations=[], long_run_active=True)
    assert verdict.level == "restart"


def test_semantic_change_without_run_is_restart(plan: ModuleType) -> None:
    changed = ["apps/backend/app/risk/engine.py"]
    verdict = plan.classify(changed, new_migrations=[], long_run_active=False)
    assert verdict.level == "restart"
    assert any("логіку" in reason for reason in verdict.reasons)


def test_semantic_change_during_run_is_blocked(plan: ModuleType) -> None:
    changed = ["apps/backend/app/ml/features.py", "apps/backend/app/api/x.py"]
    verdict = plan.classify(changed, new_migrations=[], long_run_active=True)
    assert verdict.level == "blocked"


def test_migration_without_run_is_window(plan: ModuleType) -> None:
    changed = ["apps/backend/migrations/versions/0025_x.py", "apps/backend/app/api/x.py"]
    verdict = plan.classify(changed, new_migrations=["0025_x"], long_run_active=False)
    assert verdict.level == "window"


def test_migration_during_run_is_blocked(plan: ModuleType) -> None:
    changed = ["apps/backend/migrations/versions/0025_x.py"]
    verdict = plan.classify(changed, new_migrations=["0025_x"], long_run_active=True)
    assert verdict.level == "blocked"


def test_app_role_migration_points_to_manual_steps(plan: ModuleType) -> None:
    changed = ["apps/backend/migrations/versions/0023_app_role.py"]
    verdict = plan.classify(changed, new_migrations=["0023_app_role"], long_run_active=False)
    assert verdict.level == "window"
    assert any("8.1" in reason for reason in verdict.reasons)


def test_new_migration_names_only_from_added_py_files(plan: ModuleType) -> None:
    added = [
        "apps/backend/migrations/versions/0024_instrument_funding_interval.py",
        "apps/backend/migrations/versions/__pycache__/x.pyc",
        "apps/backend/app/jobs/preflight.py",
    ]
    assert plan.new_migration_names(added) == ["0024_instrument_funding_interval"]


def test_parse_remote_reads_revision_processes_bots_jobs(plan: ModuleType) -> None:
    sql_output = "\n".join(
        [
            "rev|0021",
            "proc|collector|ef58a3187d7bce32b964641c0a5a8726e476d24b|f",
            "proc|worker|ef58a3187d7bce32b964641c0a5a8726e476d24b|-",
            "bots|RUNNING|2",
            "jobs|QUEUED|1",
        ]
    )
    state = plan.parse_remote("ef58a31", sql_output)
    assert state.revision == "0021"
    assert state.processes["worker"].startswith("ef58a31")
    assert state.bots == {"RUNNING": 2}
    assert state.active_run is True


def test_parse_remote_without_bots_or_jobs_is_not_active(plan: ModuleType) -> None:
    state = plan.parse_remote("abc", "rev|0021\nproc|collector|abc|f\n")
    assert state.active_run is False
    assert state.bots == {}


def test_markdown_in_logic_dirs_is_not_semantic(plan: ModuleType) -> None:
    assert plan.is_semantic("apps/backend/app/data/README.md") is False
    verdict = plan.classify(["apps/backend/app/data/README.md"], new_migrations=[], long_run_active=True)
    assert verdict.level == "safe"
