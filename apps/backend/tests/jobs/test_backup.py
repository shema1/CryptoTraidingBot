"""Резервні копії (T5.9, ТЗ §12.2): ротація, маніфест, тека копій, dump і verify без БД (фейкові знімок і утиліти).

Справжній `pg_dump` → `pg_restore` у контейнері — `tests/jobs/test_backup_db.py`.
"""

from __future__ import annotations

import contextlib
import json
import stat
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.core.config import Settings
from app.core.telegram import TelegramUnavailable
from app.jobs import backup
from app.jobs.backup import (
    EXIT_BACKUP_DIR,
    EXIT_CONFIG_INVALID,
    EXIT_DUMP_FAILED,
    EXIT_NO_BACKUP,
    EXIT_OK,
    EXIT_STALE,
    EXIT_VERIFY_FAILED,
    KEEP_DAILY,
    KEEP_WEEKLY,
    BackupError,
    Manifest,
    SnapshotInfo,
)

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
# 2026-12-04T04:20:00Z — четвер.
NOW = 1_796_358_000_000
DB = "ctb"
COUNTS = {"public.candles": 1000, "public.orders": 12, "public.alembic_version": 1}


def _settings(root: Path | None, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "backup_dir": root,
        "backup_allow_same_disk": True,
        "postgres_password": "x",
        "postgres_db": DB,
        "telegram_bot_token": None,
        "telegram_chat_id": None,
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def _day(ms: int) -> tuple[int, int, int]:
    moment = datetime.fromtimestamp(ms / 1000, tz=UTC)
    return (moment.year, moment.month, moment.day)


def _week(ms: int) -> tuple[int, int]:
    iso = datetime.fromtimestamp(ms / 1000, tz=UTC).isocalendar()
    return (iso.year, iso.week)


# ---------------------------------------------------------------------------------------------------- ротація


def test_daily_runs_keep_seven_days_and_four_weeks() -> None:
    created = [NOW - i * DAY_MS for i in range(60)]
    kept = backup.select_kept(created)
    assert max(created) in kept
    # 7 останніх днів поспіль, плюс найновіша копія кожного з 4 тижнів, які ще не покриті цими днями.
    assert {NOW - i * DAY_MS for i in range(7)} <= kept
    weeks = {_week(ms) for ms in kept}
    assert len(weeks) == KEEP_WEEKLY
    assert len(kept) <= KEEP_DAILY + KEEP_WEEKLY
    assert min(kept) >= NOW - 4 * 7 * DAY_MS


def test_several_runs_a_day_keep_the_newest_of_the_day() -> None:
    created = [NOW, NOW - HOUR_MS, NOW - 2 * HOUR_MS]
    assert backup.select_kept(created) == {NOW}


def test_gap_in_days_does_not_shrink_the_seven() -> None:
    # Mac був вимкнений тиждень: лишаються 7 останніх **наявних** днів, а не календарні 7 днів від сьогодні.
    created = [NOW - i * DAY_MS for i in range(3)] + [NOW - i * DAY_MS for i in range(10, 20)]
    kept = backup.select_kept(created)
    days = sorted({_day(ms) for ms in created}, reverse=True)[:KEEP_DAILY]
    assert {_day(ms) for ms in kept} >= set(days)


@settings(max_examples=200, deadline=None)
@given(st.lists(st.integers(min_value=NOW - 90 * DAY_MS, max_value=NOW), min_size=1, max_size=80))
def test_rotation_properties(created: list[int]) -> None:
    kept = backup.select_kept(created)
    assert max(created) in kept
    assert kept <= set(created)
    assert len(kept) <= KEEP_DAILY + KEEP_WEEKLY
    newest_by_day: dict[tuple[int, int, int], int] = {}
    newest_by_week: dict[tuple[int, int], int] = {}
    for ms in created:
        newest_by_day[_day(ms)] = max(ms, newest_by_day.get(_day(ms), ms))
        newest_by_week[_week(ms)] = max(ms, newest_by_week.get(_week(ms), ms))
    top_days = sorted(newest_by_day, reverse=True)[:KEEP_DAILY]
    top_weeks = sorted(newest_by_week, reverse=True)[:KEEP_WEEKLY]
    assert {newest_by_day[day] for day in top_days} <= kept
    assert {newest_by_week[week] for week in top_weeks} <= kept
    # Нічого зайвого: кожна лишена копія — найновіша свого дня з 7 чи тижня з 4.
    for ms in kept:
        assert (_day(ms) in top_days and newest_by_day[_day(ms)] == ms) or (
            _week(ms) in top_weeks and newest_by_week[_week(ms)] == ms
        )


# ---------------------------------------------------------------------------------------------------- маніфест


def _manifest(created_ms: int = NOW, **overrides: Any) -> Manifest:
    stem = backup.backup_stem(DB, created_ms)
    values: dict[str, Any] = {
        "database": DB,
        "created_ms": created_ms,
        "dump_file": f"{stem}.dump",
        "size_bytes": 4,
        "sha256": "0" * 64,
        "pg_version": "16.4",
        "timescaledb_version": "2.17.2",
        "alembic_revision": "0017",
        "row_counts": dict(COUNTS),
    }
    values.update(overrides)
    return Manifest(**values)


def test_manifest_round_trip() -> None:
    manifest = _manifest()
    assert Manifest.from_json(manifest.to_json()) == manifest


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("format", 2),
        ("created_ms", -1),
        ("created_ms", True),
        ("size_bytes", "4"),
        ("sha256", "abc"),
        ("dump_file", "../escape.dump"),
        ("row_counts", {"public.candles": -1}),
        ("row_counts", {"public.candles": True}),
        ("alembic_revision", 17),
        ("database", ""),
    ],
    ids=lambda value: str(value),
)
def test_manifest_rejects_bad_fields(field: str, value: object) -> None:
    payload = json.loads(_manifest().to_json())
    payload[field] = value
    with pytest.raises(ValueError):  # noqa: PT011 — кожне поле дає своє повідомлення; важливо лише, що відмова
        Manifest.from_json(json.dumps(payload))


# ---------------------------------------------------------------------------------------------------- тека копій


def test_backup_dir_must_be_set() -> None:
    with pytest.raises(BackupError) as excinfo:
        backup.check_backup_dir(None, DB, allow_same_disk=True)
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("backup_dir_not_set", EXIT_CONFIG_INVALID)


def test_missing_dir_is_not_created(tmp_path: Path) -> None:
    # Незмонтований зовнішній диск: тека не створюється на внутрішньому диску замість нього.
    missing = tmp_path / "Volumes" / "Backup"
    with pytest.raises(BackupError) as excinfo:
        backup.check_backup_dir(missing, DB, allow_same_disk=True, reference_paths=())
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("backup_dir_missing", EXIT_BACKUP_DIR)
    assert not missing.exists()


def test_dir_inside_repo_is_refused(tmp_path: Path) -> None:
    inside = tmp_path / "repo" / "backups"
    inside.mkdir(parents=True)
    with pytest.raises(BackupError) as excinfo:
        backup.check_backup_dir(inside, DB, allow_same_disk=True, reference_paths=(), repo_root=tmp_path / "repo")
    assert excinfo.value.reason == "backup_dir_inside_repo"


def test_same_disk_is_refused_without_the_flag(tmp_path: Path) -> None:
    root = tmp_path / "bk"
    root.mkdir()
    with pytest.raises(BackupError) as excinfo:
        backup.check_backup_dir(
            root, DB, allow_same_disk=False, reference_paths=(tmp_path,), repo_root=tmp_path / "repo"
        )
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("backup_dir_same_disk", EXIT_BACKUP_DIR)
    assert not (root / DB).exists()


def test_same_disk_with_the_flag_is_marked(tmp_path: Path) -> None:
    root = tmp_path / "bk"
    root.mkdir()
    checked = backup.check_backup_dir(
        root, DB, allow_same_disk=True, reference_paths=(tmp_path,), repo_root=tmp_path / "repo"
    )
    assert checked.same_disk is True
    assert checked.path == root.resolve() / DB
    assert stat.S_IMODE(checked.path.stat().st_mode) == 0o700


def test_other_device_is_not_same_disk(tmp_path: Path) -> None:
    root = tmp_path / "bk"
    root.mkdir()
    checked = backup.check_backup_dir(
        root, DB, allow_same_disk=False, reference_paths=(tmp_path / "absent",), repo_root=tmp_path / "repo"
    )
    assert checked.same_disk is False


@pytest.mark.parametrize("name", ['ctb"; DROP', "ctb-1", "", "x" * 41], ids=["quote", "dash", "empty", "long"])
def test_unsafe_database_names_are_refused(name: str) -> None:
    with pytest.raises(BackupError) as excinfo:
        backup.validate_db_name(name)
    assert excinfo.value.reason == "database_name_unsupported"


def test_restore_check_never_targets_live_or_test_db() -> None:
    assert backup.restore_check_name("ctb") == "ctb_restore_check"
    with pytest.raises(BackupError):
        backup.restore_check_name("ctb_test")


def test_settings_backup_dir_must_be_absolute() -> None:
    with pytest.raises(ValueError, match="BACKUP_DIR"):
        Settings(_env_file=None, backup_dir=Path("relative/dir"))
    assert Settings(_env_file=None).backup_dir is None
    assert Settings(_env_file=None).backup_allow_same_disk is False


# ------------------------------------------------------------------------------------------ список і ротація файлів


def _put(directory: Path, created_ms: int, content: bytes = b"PGDM", **overrides: Any) -> Manifest:
    manifest = _manifest(created_ms, size_bytes=len(content), **overrides)
    (directory / manifest.dump_file).write_bytes(content)
    (directory / f"{backup.backup_stem(DB, created_ms)}.json").write_text(manifest.to_json(), encoding="utf-8")
    return manifest


def test_list_skips_incomplete_backups(tmp_path: Path) -> None:
    good = _put(tmp_path, NOW - DAY_MS)
    newest = _put(tmp_path, NOW)
    broken = _put(tmp_path, NOW - 2 * DAY_MS)
    (tmp_path / broken.dump_file).write_bytes(b"P")  # розмір не збігається
    missing = _put(tmp_path, NOW - 3 * DAY_MS)
    (tmp_path / missing.dump_file).unlink()
    (tmp_path / f"{backup.backup_stem(DB, NOW - 4 * DAY_MS)}.json").write_text("{", encoding="utf-8")
    (tmp_path / f"{backup.backup_stem('other', NOW)}.json").write_text(_manifest().to_json(), encoding="utf-8")
    entries = backup.list_backups(tmp_path, DB)
    assert [entry.manifest for entry in entries] == [newest, good]


def test_rotate_removes_both_files_of_old_backups(tmp_path: Path) -> None:
    for i in range(40):
        _put(tmp_path, NOW - i * DAY_MS)
    unknown = tmp_path / "notes.txt"
    unknown.write_text("моє", encoding="utf-8")
    removed = backup.rotate(tmp_path, DB)
    entries = backup.list_backups(tmp_path, DB)
    assert {entry.created_ms for entry in entries} == backup.select_kept([NOW - i * DAY_MS for i in range(40)])
    assert len(removed) == 40 - len(entries)
    dumps = {path.name for path in tmp_path.glob("*.dump")}
    manifests = {path.name for path in tmp_path.glob("*.json")}
    assert len(dumps) == len(manifests) == len(entries)
    assert unknown.exists()


# ---------------------------------------------------------------------------------------------------- dump


class FakeTools:
    def __init__(self, payload: bytes = b"PGDMP-fake", error: BackupError | None = None) -> None:
        self.payload = payload
        self.error = error
        self.dumps: list[str] = []
        self.restores: list[str] = []

    async def dump(self, *, database: str, user: str, snapshot_id: str, out: IO[bytes]) -> None:
        self.dumps.append(snapshot_id)
        out.write(self.payload[: len(self.payload) // 2])
        if self.error is not None:
            raise self.error
        out.write(self.payload[len(self.payload) // 2 :])

    async def restore(self, *, database: str, user: str, source: Path) -> None:
        self.restores.append(database)


def _snapshot(counts: Mapping[str, int] = COUNTS, size: int = 10_000) -> backup.OpenSnapshot:
    @contextlib.asynccontextmanager
    async def open_snapshot(_: Settings) -> AsyncIterator[SnapshotInfo]:
        yield SnapshotInfo(
            snapshot_id="00000003-0000001B-1",
            pg_version="16.4",
            timescaledb_version="2.17.2",
            alembic_revision="0017",
            row_counts=dict(counts),
            database_size_bytes=size,
        )

    return open_snapshot


def _plenty(_: Path) -> int:
    return 100 * 1024**3


@pytest.fixture
def root(tmp_path: Path) -> Path:
    path = tmp_path / "backups"
    path.mkdir()
    return path


@pytest.fixture
def same_disk_root(root: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """`root` на «системному диску»: за замовчуванням `check_backup_dir` порівнює теку з репозиторієм і `$HOME`.

    Це один диск з `tmp_path` лише тоді, коли `/tmp` не окрема ФС: на Ubuntu 26.04 `/tmp` — `tmpfs`. Тому опорні
    шляхи за замовчуванням підмінено на сам `tmp_path`, а `run_dump`/`run` і далі викликають справжню перевірку.
    """
    defaults = backup.check_backup_dir.__kwdefaults__
    assert defaults is not None
    assert "reference_paths" in defaults
    monkeypatch.setitem(defaults, "reference_paths", (root.parent,))
    return root


@pytest.mark.asyncio
async def test_dump_writes_dump_and_manifest(root: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    tools = FakeTools()
    result = await backup.run_dump(_settings(root), tools, snapshot=_snapshot(), disk_free=_plenty)
    directory = result.entry.dump_path.parent
    assert directory.name == DB
    assert tools.dumps == ["00000003-0000001B-1"]
    assert result.entry.dump_path.read_bytes() == b"PGDMP-fake"
    assert result.entry.manifest.sha256 == backup.sha256_file(result.entry.dump_path)
    assert result.entry.manifest.row_counts == COUNTS
    assert result.entry.manifest.created_ms == NOW
    assert result.entry.dump_path.name == "ctb-20261204T042000Z.dump"
    assert stat.S_IMODE(result.entry.dump_path.stat().st_mode) == 0o600
    assert stat.S_IMODE(result.entry.manifest_path.stat().st_mode) == 0o600
    assert not list(directory.glob("*.partial"))
    assert backup.list_backups(directory, DB) == [result.entry]


@pytest.mark.asyncio
async def test_dump_rotates_only_after_success(root: Path, fake_clock: Any) -> None:
    directory = root / DB
    directory.mkdir()
    for i in range(1, 30):
        _put(directory, NOW - i * DAY_MS)
    fake_clock.set_now(NOW)
    failing = FakeTools(error=BackupError("pg_dump_failed", EXIT_DUMP_FAILED, "код 1"))
    with pytest.raises(BackupError, match="pg_dump_failed"):
        await backup.run_dump(_settings(root), failing, snapshot=_snapshot(), disk_free=_plenty)
    # Невдала копія: недописаний файл прибрано, жодної старої копії не видалено.
    assert len(backup.list_backups(directory, DB)) == 29
    assert not list(directory.glob("*.partial"))
    result = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    kept = backup.list_backups(directory, DB)
    assert kept[0] == result.entry
    assert len(kept) <= KEEP_DAILY + KEEP_WEEKLY
    assert result.removed


@pytest.mark.asyncio
async def test_leftover_partial_is_removed(root: Path, fake_clock: Any) -> None:
    directory = root / DB
    directory.mkdir()
    leftover = directory / "ctb-20261203T042000Z.dump.partial"
    leftover.write_bytes(b"half")
    fake_clock.set_now(NOW)
    await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    assert not leftover.exists()


@pytest.mark.asyncio
async def test_dump_refuses_when_disk_would_fill(root: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    tools = FakeTools()
    with pytest.raises(BackupError) as excinfo:
        await backup.run_dump(
            _settings(root), tools, snapshot=_snapshot(size=2 * 1024**3), disk_free=lambda _: 6 * 1024**3
        )
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("backup_disk_full", EXIT_BACKUP_DIR)
    assert tools.dumps == []
    assert not any((root / DB).iterdir()) or [p.name for p in (root / DB).iterdir()] == [".lock"]


@pytest.mark.asyncio
async def test_empty_dump_is_a_failure(root: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    with pytest.raises(BackupError) as excinfo:
        await backup.run_dump(_settings(root), FakeTools(payload=b""), snapshot=_snapshot(), disk_free=_plenty)
    assert excinfo.value.reason == "pg_dump_failed"
    assert backup.list_backups(root / DB, DB) == []


@pytest.mark.asyncio
async def test_dump_reports_fewer_rows_than_previous(root: Path, fake_clock: Any) -> None:
    directory = root / DB
    directory.mkdir()
    _put(directory, NOW - DAY_MS)
    fake_clock.set_now(NOW)
    fewer = {**COUNTS, "public.candles": 10}
    result = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(fewer), disk_free=_plenty)
    assert result.shrunk == {"public.candles": (1000, 10)}


@pytest.mark.asyncio
async def test_second_run_is_refused_while_first_holds_the_dir(root: Path, fake_clock: Any) -> None:
    directory = root / DB
    directory.mkdir()
    fake_clock.set_now(NOW)
    with backup.backup_lock(directory), pytest.raises(BackupError) as excinfo:
        await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    assert excinfo.value.reason == "backup_in_progress"


@pytest.mark.asyncio
async def test_dump_refuses_same_disk_without_the_flag(same_disk_root: Path) -> None:
    root = same_disk_root
    tools = FakeTools()
    with pytest.raises(BackupError) as excinfo:
        await backup.run_dump(
            _settings(root, backup_allow_same_disk=False), tools, snapshot=_snapshot(), disk_free=_plenty
        )
    assert excinfo.value.reason == "backup_dir_same_disk"
    assert tools.dumps == []


# ---------------------------------------------------------------------------------------------------- verify


@pytest.mark.asyncio
async def test_verify_without_backups(root: Path) -> None:
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(_settings(root), FakeTools())
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("no_backup", EXIT_NO_BACKUP)


@pytest.mark.asyncio
async def test_verify_rejects_corrupted_dump_before_touching_the_db(root: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    tools = FakeTools()
    made = await backup.run_dump(_settings(root), tools, snapshot=_snapshot(), disk_free=_plenty)
    content = bytearray(made.entry.dump_path.read_bytes())
    content[0] ^= 0xFF
    made.entry.dump_path.write_bytes(bytes(content))
    # Порт без БД: до з'єднання справа не доходить, бо sha256 перевіряється першим.
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(_settings(root, postgres_port=1), tools)
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("backup_checksum_mismatch", EXIT_VERIFY_FAILED)
    assert tools.restores == []


@pytest.mark.asyncio
async def test_verify_file_must_be_a_complete_backup(root: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(_settings(root), FakeTools(), file=root / "elsewhere.dump")
    assert excinfo.value.reason == "no_backup"


# ---------------------------------------------------------------------------------------------------- status і CLI


def test_status_is_stale_without_fresh_backup(root: Path, fake_clock: Any) -> None:
    directory = root / DB
    directory.mkdir()
    fake_clock.set_now(NOW)
    assert backup.run_status(_settings(root), disk_free=_plenty).stale is True
    _put(directory, NOW - 25 * HOUR_MS)
    fresh = backup.run_status(_settings(root), disk_free=_plenty)
    assert (fresh.stale, fresh.count, fresh.newest_age_ms) == (False, 1, 25 * HOUR_MS)
    fake_clock.set_now(NOW + 2 * HOUR_MS)
    assert backup.run_status(_settings(root), disk_free=_plenty).stale is True


class FakeAlerts:
    def __init__(self, fail: bool = False) -> None:
        self.sent: list[str] = []
        self.closed = 0
        self.fail = fail

    async def send_message(self, text: str) -> int:
        self.sent.append(text)
        if self.fail:
            raise TelegramUnavailable("ClientConnectorError")
        return 1

    async def aclose(self) -> None:
        self.closed += 1


@pytest.mark.asyncio
async def test_failed_dump_sends_one_alert_with_the_reason(
    root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_clock.set_now(NOW)
    monkeypatch.setattr(backup, "open_snapshot", _snapshot())
    monkeypatch.setattr(backup, "_disk_free", _plenty)
    alerts = FakeAlerts()
    code = await backup.run(
        _settings(root),
        backup.COMMAND_DUMP,
        tools=FakeTools(error=BackupError("pg_dump_failed", EXIT_DUMP_FAILED, "код 1")),
        alerts=lambda _: alerts,
    )
    assert code == EXIT_DUMP_FAILED
    assert len(alerts.sent) == 1
    assert "pg_dump_failed" in alerts.sent[0]
    assert alerts.closed == 1


@pytest.mark.asyncio
async def test_undelivered_alert_keeps_the_exit_code(same_disk_root: Path) -> None:
    root = same_disk_root
    alerts = FakeAlerts(fail=True)
    code = await backup.run(
        _settings(root, backup_allow_same_disk=False), backup.COMMAND_DUMP, tools=FakeTools(), alerts=lambda _: alerts
    )
    assert code == EXIT_BACKUP_DIR
    assert len(alerts.sent) == 1
    assert alerts.closed == 1


@pytest.mark.asyncio
async def test_missing_backup_dir_setting_is_a_config_error(fake_clock: Any) -> None:
    alerts = FakeAlerts()
    code = await backup.run(_settings(None), backup.COMMAND_DUMP, tools=FakeTools(), alerts=lambda _: alerts)
    assert code == EXIT_CONFIG_INVALID
    assert "backup_dir_not_set" in alerts.sent[0]


@pytest.mark.asyncio
async def test_status_never_sends_alerts(root: Path, fake_clock: Any) -> None:
    (root / DB).mkdir()
    fake_clock.set_now(NOW)
    alerts = FakeAlerts()
    code = await backup.run(_settings(root), backup.COMMAND_STATUS, tools=FakeTools(), alerts=lambda _: alerts)
    assert code == EXIT_STALE
    assert alerts.sent == []


@pytest.mark.asyncio
async def test_successful_dump_is_silent(root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_clock.set_now(NOW)
    monkeypatch.setattr(backup, "open_snapshot", _snapshot())
    monkeypatch.setattr(backup, "_disk_free", _plenty)
    alerts = FakeAlerts()
    code = await backup.run(_settings(root), backup.COMMAND_DUMP, tools=FakeTools(), alerts=lambda _: alerts)
    assert code == EXIT_OK
    assert alerts.sent == []


def test_telegram_is_used_only_when_configured() -> None:
    assert backup._telegram(_settings(None)) is None
