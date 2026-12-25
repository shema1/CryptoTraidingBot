"""Вік останньої копії в торговому процесі (T5.21): позначка успіху, причини, частота сповіщень."""

from __future__ import annotations

import asyncio
import json
import stat
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from app.core.config import Settings
from app.jobs import backup_watch
from app.jobs.backup_watch import CHECK_INTERVAL_MS, REPEAT_MS, STALE_AFTER_MS, BackupWatch

NOW = 1_796_358_000_000
HOUR_MS = 3_600_000


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "log_dir": tmp_path / "logs",
        # Теки свідомо немає: торговий процес не торкається диска копій (від'єднаний диск міг би підвісити виклик).
        "backup_dir": tmp_path / "unplugged-disk",
        "postgres_db": "ctb",
        "heartbeat_url": None,
        "bybit_live_api_key": None,
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def _reason(settings: Settings) -> str | None:
    finding = backup_watch.check(settings)
    return None if finding is None else finding.reason


# ---------------------------------------------------------------------------------------------------- позначка


@pytest.mark.parametrize(
    ("age_ms", "reason"),
    [
        (0, None),
        (STALE_AFTER_MS, None),
        (STALE_AFTER_MS + 1, "stale"),
        (-HOUR_MS, None),
        (-HOUR_MS - 1, "future"),
    ],
    ids=["now", "26h", "over-26h", "clock-1h-back", "future"],
)
def test_age_limits(tmp_path: Path, fake_clock: Any, age_ms: int, reason: str | None) -> None:
    fake_clock.set_now(NOW)
    settings = _settings(tmp_path)
    backup_watch.write_mark(settings, NOW - age_ms)
    assert _reason(settings) == reason


def test_mark_is_private_and_per_database(tmp_path: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    settings = _settings(tmp_path)
    backup_watch.write_mark(settings, NOW)
    path = backup_watch.mark_path(settings)
    assert path.parent == tmp_path / "logs" / "backup"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert _reason(_settings(tmp_path, postgres_db="other")) == "never"


def test_no_mark_means_never(tmp_path: Path) -> None:
    assert _reason(_settings(tmp_path)) == "never"


def test_mark_of_another_backup_dir_does_not_count(tmp_path: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    backup_watch.write_mark(_settings(tmp_path), NOW)
    moved = _settings(tmp_path, backup_dir=tmp_path / "new-disk")
    finding = backup_watch.check(moved)
    assert finding is not None
    assert (finding.reason, finding.detail) == ("never", "backup_dir_changed")


@pytest.mark.parametrize(
    "change",
    [
        {"created_ms": "1"},
        {"created_ms": True},
        {"created_ms": None},
        {"created_ms": -1},
        {"created_ms": 10**400},
        {"format": 2},
        {"database": "other"},
    ],
    ids=["text", "bool", "null", "negative", "huge", "format", "database"],
)
def test_damaged_mark_counts_as_never(tmp_path: Path, fake_clock: Any, change: dict[str, object]) -> None:
    fake_clock.set_now(NOW)
    settings = _settings(tmp_path)
    backup_watch.write_mark(settings, NOW)
    path = backup_watch.mark_path(settings)
    path.write_text(json.dumps({**json.loads(path.read_text(encoding="utf-8")), **change}), encoding="utf-8")
    finding = backup_watch.check(settings)
    assert finding is not None
    assert (finding.reason, finding.detail) == ("never", "mark_unreadable")


@pytest.mark.parametrize("content", [b"{", b"[]", b"\xff\xfe"], ids=["broken", "list", "not-utf8"])
def test_garbage_mark_counts_as_never(tmp_path: Path, content: bytes) -> None:
    settings = _settings(tmp_path)
    path = backup_watch.mark_path(settings)
    path.parent.mkdir(parents=True)
    path.write_bytes(content)
    assert _reason(settings) == "never"


# ---------------------------------------------------------------------------------------------------- де працює


def test_development_machine_without_backup_dir_is_not_watched(tmp_path: Path) -> None:
    assert backup_watch.enabled(_settings(tmp_path, backup_dir=None)) is False


@pytest.mark.parametrize(
    "overrides",
    [
        {"heartbeat_url": SecretStr("https://hc-ping.com/00000000-0000-0000-0000-000000000000")},
        {"bybit_live_api_key": SecretStr("unit-test-only")},
    ],
    ids=["release-host", "live-key"],
)
def test_release_or_live_machine_without_backup_dir_is_reported(tmp_path: Path, overrides: dict[str, Any]) -> None:
    settings = _settings(tmp_path, backup_dir=None, **overrides)
    assert backup_watch.enabled(settings) is True
    assert _reason(settings) == "not_configured"


def test_machine_with_backup_dir_is_watched(tmp_path: Path) -> None:
    assert backup_watch.enabled(_settings(tmp_path)) is True


# ---------------------------------------------------------------------------------------------------- цикл


def _alerts(logs: list[Any]) -> list[tuple[str, str]]:
    return [(entry["log_level"], entry["reason"]) for entry in logs if entry["event"] == "backup_stale"]


@pytest.mark.asyncio
async def test_first_check_waits_and_repeats_are_rare(tmp_path: Path, fake_clock: Any) -> None:
    """Після ввімкнення ПК пропущена копія саме виконується: перша перевірка — через 15 хв, далі раз на 6 год."""
    slept: list[int] = []
    checks = REPEAT_MS // CHECK_INTERVAL_MS + 1

    async def sleep(ms: int) -> None:
        if len(slept) == checks:
            raise asyncio.CancelledError
        slept.append(ms)
        fake_clock.advance(ms)

    with capture_logs() as logs, pytest.raises(asyncio.CancelledError):
        await BackupWatch(_settings(tmp_path), sleep=sleep).run()
    assert set(slept) == {CHECK_INTERVAL_MS}
    assert _alerts(logs) == [("warning", "never"), ("warning", "never")]


@pytest.mark.asyncio
async def test_changed_reason_is_reported_at_once_and_recovery_is_logged(tmp_path: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    settings = _settings(tmp_path)
    watch = BackupWatch(settings)
    with capture_logs() as logs:
        await watch.step()
        backup_watch.write_mark(settings, NOW - 30 * HOUR_MS)
        await watch.step()
        await watch.step()
        backup_watch.write_mark(settings, NOW)
        await watch.step()
        await watch.step()
    assert _alerts(logs) == [("warning", "never"), ("warning", "stale")]
    assert [entry["event"] for entry in logs].count("backup_fresh") == 1
    stale = next(entry for entry in logs if entry.get("reason") == "stale")
    assert (stale["newest_created_ms"], stale["age_h"]) == (NOW - 30 * HOUR_MS, 30.0)


@pytest.mark.asyncio
async def test_unusable_time_in_the_mark_does_not_end_the_watch(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    backup_watch.write_mark(settings, 10**400)
    with capture_logs() as logs:
        await BackupWatch(settings).step()
    (entry,) = logs
    assert (entry["event"], entry["reason"], entry["detail"]) == ("backup_stale", "never", "mark_unreadable")


@pytest.mark.asyncio
async def test_failed_report_does_not_end_the_watch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Помилка не лише читання, а й складання самого запису не завершує задачі."""
    monkeypatch.setattr(backup_watch, "check", lambda _: backup_watch.Finding("stale", created_ms=10**400))
    with capture_logs() as logs:
        await BackupWatch(_settings(tmp_path)).step()
    assert [(entry["event"], entry["log_level"]) for entry in logs] == [("backup_check_failed", "error")]


@pytest.mark.asyncio
async def test_failed_check_does_not_end_the_watch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    watch = BackupWatch(_settings(tmp_path))

    def broken(_: Settings) -> None:
        raise RuntimeError("bug")

    with monkeypatch.context() as patch, capture_logs() as logs:
        patch.setattr(backup_watch, "check", broken)
        await watch.step()
    assert [(entry["event"], entry["log_level"]) for entry in logs] == [("backup_check_failed", "error")]
    with capture_logs() as logs:
        await watch.step()
    assert _alerts(logs) == [("warning", "never")]
