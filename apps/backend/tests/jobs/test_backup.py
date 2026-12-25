"""Резервні копії (T5.9, ТЗ §12.2): ротація, маніфест, тека копій, dump і verify без БД (фейкові знімок і утиліти).

Справжній `pg_dump` → `pg_restore` у контейнері — `tests/jobs/test_backup_db.py`.
"""

from __future__ import annotations

import contextlib
import json
import stat
import tarfile
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from structlog.testing import capture_logs

from app.core.config import Settings
from app.core.telegram import TelegramUnavailable
from app.jobs import backup, backup_watch, model_backup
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
    ModelsArchive,
    SnapshotInfo,
)
from app.jobs.model_backup import ModelRow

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
    if root is not None:
        values["log_dir"] = root.parent / "logs"  # `dump` пише сюди позначку успіху
    values.update(overrides)
    return Settings(_env_file=None, **values)


@pytest.fixture(autouse=True)
def models(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Порожня `models/` тесту замість справжньої теки репозиторію."""
    path = tmp_path / "models"
    path.mkdir()
    monkeypatch.setattr(backup, "MODELS_DIR", path)
    return path


@pytest.fixture(autouse=True)
def _now(fake_clock: Any) -> None:
    """Копії тестів датовано від `NOW`; ротація не чіпає копій з майбутнього, тож годинник має йти від нього ж."""
    fake_clock.set_now(NOW)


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
    for manifest in (_manifest(), _manifest(models=_models_archive()), _manifest(models_recorded=False)):
        assert Manifest.from_json(manifest.to_json()) == manifest


def test_old_manifest_differs_from_a_failed_models_copy() -> None:
    payload = json.loads(_manifest().to_json())
    assert payload["models"] is None
    del payload["models"]
    old = Manifest.from_json(json.dumps(payload))
    assert (old.models, old.models_recorded) == (None, False)


@pytest.mark.parametrize(
    "change",
    [
        {"file": "../escape.models.tar.gz"},
        {"file": "ctb-20261203T042000Z.models.tar.gz"},
        {"sha256": "sha256:" + "1" * 64},
        {"size_bytes": True},
        {"model_count": -1},
        {"approved_missing": None},
    ],
    ids=["escape", "other-copy", "prefixed-sha", "bool-size", "negative-count", "no-approved"],
)
def test_manifest_rejects_bad_models_archive(change: dict[str, object]) -> None:
    payload = json.loads(_manifest(models=_models_archive()).to_json())
    payload["models"].update(change)
    with pytest.raises(ValueError):  # noqa: PT011 — важливо лише, що відмова
        Manifest.from_json(json.dumps(payload))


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


def test_docker_data_dir_is_a_reference_disk() -> None:
    """На Ubuntu volume БД може лежати на іншому диску, ніж репозиторій: копії поруч із ним — той самий диск."""
    defaults = backup.check_backup_dir.__kwdefaults__
    assert defaults is not None
    assert Path("/var/lib/docker") in defaults["reference_paths"]


def test_unreadable_reference_is_skipped_with_a_warning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "bk"
    root.mkdir()
    hidden = tmp_path / "docker"
    real = Path.stat

    def fake_stat(self: Path, **kwargs: Any) -> Any:
        if self == hidden:
            raise PermissionError(13, "denied")
        return real(self, **kwargs)

    monkeypatch.setattr(Path, "stat", fake_stat)
    with capture_logs() as logs:
        checked = backup.check_backup_dir(
            root, DB, allow_same_disk=False, reference_paths=(hidden,), repo_root=tmp_path / "repo"
        )
    assert checked.same_disk is False
    assert [entry["event"] for entry in logs] == ["backup_reference_unreadable"]


def test_unreadable_backup_dir_has_its_own_reason(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "bk"

    def denied(self: Path) -> bool:
        raise PermissionError(1, "Operation not permitted")

    monkeypatch.setattr(Path, "is_dir", denied)
    with pytest.raises(BackupError) as excinfo:
        backup.check_backup_dir(root, DB, allow_same_disk=True, repo_root=tmp_path / "repo")
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("backup_dir_unreadable", EXIT_BACKUP_DIR)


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


def _models_archive(created_ms: int = NOW, content: bytes = b"TGZ") -> ModelsArchive:
    return ModelsArchive(f"{backup.backup_stem(DB, created_ms)}.models.tar.gz", len(content), "1" * 64, 1)


def _put(directory: Path, created_ms: int, content: bytes = b"PGDM", *, full: bool = True, **over: Any) -> Manifest:
    """Готова копія; `full` — разом з архівом `models/`."""
    if full:
        over.setdefault("models", _models_archive(created_ms))
        (directory / _models_archive(created_ms).file).write_bytes(b"TGZ")
    manifest = _manifest(created_ms, size_bytes=len(content), **over)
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
    archives = {path.name for path in tmp_path.glob("*.models.tar.gz")}
    assert len(dumps) == len(manifests) == len(archives) == len(entries)
    assert unknown.exists()


def test_copy_without_its_models_archive_is_listed_as_incomplete(tmp_path: Path) -> None:
    """Дамп БД придатний, тож копія не зникає зі списку (і ротація її бачить), але повною вона не є."""
    _put(tmp_path, NOW)
    lost = _put(tmp_path, NOW - DAY_MS)
    resized = _put(tmp_path, NOW - 2 * DAY_MS)
    assert lost.models is not None
    assert resized.models is not None
    (tmp_path / lost.models.file).unlink()
    (tmp_path / resized.models.file).write_bytes(b"T")
    _put(tmp_path, NOW - 3 * DAY_MS, full=False)
    assert [entry.complete for entry in backup.list_backups(tmp_path, DB)] == [True, False, False, False]


def test_incomplete_copies_do_not_push_out_the_complete_ones(tmp_path: Path) -> None:
    """`models/` не копіюється вже місяць: остання повна копія лишається, хоча щодня є новіший дамп."""
    for i in range(1, 30):
        _put(tmp_path, NOW - i * DAY_MS, full=False)
    _put(tmp_path, NOW - 40 * DAY_MS)
    _put(tmp_path, NOW - 2 * DAY_MS - HOUR_MS)  # повна того самого дня, що й новіша неповна
    backup.rotate(tmp_path, DB)
    kept = {entry.created_ms for entry in backup.list_backups(tmp_path, DB) if entry.complete}
    assert kept == {NOW - 40 * DAY_MS, NOW - 2 * DAY_MS - HOUR_MS}


def test_archive_without_an_approved_model_does_not_push_out_the_good_copy(tmp_path: Path) -> None:
    """`dump` з іншого worktree (там немає файлів затвердженої моделі) не стирає справної копії того самого дня."""
    good = NOW - HOUR_MS
    _put(tmp_path, good)
    _put(tmp_path, NOW, models=replace(_models_archive(NOW), approved_missing=1))
    backup.rotate(tmp_path, DB)
    assert {entry.created_ms for entry in backup.list_backups(tmp_path, DB)} == {NOW, good}


def test_first_complete_copy_keeps_the_older_database_dumps(tmp_path: Path) -> None:
    old = [NOW - i * DAY_MS for i in range(1, 30)]
    for ms in old:
        _put(tmp_path, ms, full=False, models_recorded=False)
    _put(tmp_path, NOW)
    backup.rotate(tmp_path, DB)
    assert {entry.created_ms for entry in backup.list_backups(tmp_path, DB)} == backup.select_kept([NOW, *old])


@given(
    created=st.lists(
        st.tuples(st.integers(min_value=0, max_value=80 * 24), st.booleans()), min_size=1, max_size=60, unique=True
    )
)
@settings(max_examples=100, deadline=None)
def test_rotation_with_incomplete_copies_properties(
    tmp_path_factory: pytest.TempPathFactory, created: list[tuple[int, bool]]
) -> None:
    directory = tmp_path_factory.mktemp("rotation")
    copies = {NOW - hours * HOUR_MS: full for hours, full in created}
    for ms, full in copies.items():
        _put(directory, ms, full=full)
    backup.rotate(directory, DB)
    kept = {entry.created_ms: entry.complete for entry in backup.list_backups(directory, DB)}
    assert max(copies) in kept
    complete = [ms for ms, full in copies.items() if full]
    assert backup.select_kept(complete) <= {ms for ms, full in kept.items() if full}
    assert backup.select_kept(list(copies)) <= set(kept)
    assert len(kept) <= 2 * (KEEP_DAILY + KEEP_WEEKLY)


def test_copies_from_the_future_take_no_slots_and_are_not_removed(tmp_path: Path) -> None:
    """Годинник колись забіг уперед: такі копії не витісняють справжніх, але й самі без людини не видаляються."""
    real = [NOW - i * DAY_MS for i in range(40)]
    future = [NOW + i * DAY_MS for i in range(1, 40)]
    for ms in [*real, *future]:
        _put(tmp_path, ms)
    with capture_logs() as logs:
        backup.rotate(tmp_path, DB)
    assert {entry.created_ms for entry in backup.list_backups(tmp_path, DB)} == backup.select_kept(real) | set(future)
    (warning,) = [entry for entry in logs if entry["event"] == "backup_from_future"]
    assert (warning["log_level"], warning["count"]) == ("warning", len(future))


def test_manifest_with_an_absurd_time_does_not_break_rotation(tmp_path: Path) -> None:
    manifest = replace(_manifest(NOW + DAY_MS, size_bytes=4, models=None), created_ms=10**30)
    (tmp_path / manifest.dump_file).write_bytes(b"PGDM")
    (tmp_path / manifest.dump_file).with_suffix(".json").write_text(manifest.to_json(), encoding="utf-8")
    _put(tmp_path, NOW)
    assert backup.rotate(tmp_path, DB) == []


def test_rotation_removes_an_archive_the_manifest_does_not_know(tmp_path: Path) -> None:
    """Живлення зникло між архівом і маніфестом: архів без згадки не лишається назавжди."""
    for i in range(60):
        _put(tmp_path, NOW - i * DAY_MS)
    orphan = _put(tmp_path, NOW - 90 * DAY_MS, full=False)
    archive = tmp_path / _models_archive(NOW - 90 * DAY_MS).file
    archive.write_bytes(b"TGZ")
    backup.rotate(tmp_path, DB)
    assert not (tmp_path / orphan.dump_file).exists()
    assert not archive.exists()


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


def _snapshot(
    counts: Mapping[str, int] = COUNTS, size: int = 10_000, models: tuple[ModelRow, ...] = ()
) -> backup.OpenSnapshot:
    @contextlib.asynccontextmanager
    async def open_snapshot(_: Settings) -> AsyncIterator[SnapshotInfo]:
        yield SnapshotInfo(
            snapshot_id="00000003-0000001B-1",
            pg_version="16.4",
            timescaledb_version="2.17.2",
            alembic_revision="0017",
            row_counts=dict(counts),
            database_size_bytes=size,
            models=models,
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


# ---------------------------------------------------------------------------------------------------- models/


def _put_rule_model(models: Path, version: str = "rule-1", status: str = "APPROVED") -> ModelRow:
    (models / version).mkdir()
    metadata = {"model_version": version, "status": status}
    (models / version / "model_metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    return ModelRow(version, status, "rule_only", None, metadata)


def _mark_reason(root: Path) -> str | None:
    finding = backup_watch.check(_settings(root))
    return None if finding is None else finding.reason


@pytest.mark.asyncio
async def test_dump_puts_models_next_to_the_database(root: Path, models: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    row = _put_rule_model(models)
    result = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(models=(row,)), disk_free=_plenty)
    archive = result.entry.models_path
    assert archive is not None
    assert archive.name == "ctb-20261204T042000Z.models.tar.gz"
    assert stat.S_IMODE(archive.stat().st_mode) == 0o600
    recorded = result.entry.manifest.models
    assert recorded is not None
    assert (recorded.sha256, recorded.model_count) == (backup.sha256_file(archive), 1)
    assert (result.models_error, result.models_incomplete) == (None, {})
    assert backup.list_backups(archive.parent, DB) == [result.entry]
    assert _mark_reason(root) is None


def _fail_archive(error: Exception) -> Callable[..., Any]:
    def write_archive(scan: model_backup.ModelsScan, target: Path) -> model_backup.ArchiveStats:
        target.write_bytes(b"half")
        raise error

    return write_archive


@pytest.mark.parametrize(
    "error",
    [OSError(28, "No space left on device"), PermissionError(13, "denied"), tarfile.TarError("bug")],
    ids=["no-space", "denied", "tar"],
)
@pytest.mark.asyncio
async def test_failed_archive_keeps_the_dump_and_still_rotates(
    root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    directory = root / DB
    directory.mkdir()
    for i in range(1, 60):
        _put(directory, NOW - i * DAY_MS, full=i == 50)
    fake_clock.set_now(NOW)
    monkeypatch.setattr(backup, "open_snapshot", _snapshot({**COUNTS, "public.candles": 10}))
    monkeypatch.setattr(backup, "_disk_free", _plenty)
    monkeypatch.setattr(backup, "write_archive", _fail_archive(error))
    alerts = FakeAlerts()
    code = await backup.run(_settings(root), backup.COMMAND_DUMP, tools=FakeTools(), alerts=lambda _: alerts)
    assert code == EXIT_DUMP_FAILED
    (text,) = alerts.sent
    assert "Дамп БД збережено, models/ — ні: models_copy_failed" in text
    assert "public.candles: 1000 → 10" in text  # попередження про дамп не губиться
    entries = backup.list_backups(directory, DB)
    assert entries[0].created_ms == NOW
    assert (entries[0].manifest.models, entries[0].manifest.models_recorded) == (None, True)
    assert len(entries) <= KEEP_DAILY + KEEP_WEEKLY + 1
    assert [entry.created_ms for entry in entries if entry.complete] == [NOW - 50 * DAY_MS]
    assert not list(directory.glob("*.partial"))
    assert _mark_reason(root) == "never"


@pytest.mark.asyncio
async def test_power_loss_between_dump_and_archive_keeps_the_dump(
    root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_clock.set_now(NOW)
    seen: list[backup.BackupEntry] = []

    class PowerLossError(BaseException):
        pass

    def write_archive(scan: model_backup.ModelsScan, target: Path) -> model_backup.ArchiveStats:
        # Стан диска в мить обриву: дамп уже завершена копія, архіву ще немає.
        seen.extend(backup.list_backups(target.parent, DB))
        raise PowerLossError

    monkeypatch.setattr(backup, "write_archive", write_archive)
    with pytest.raises(PowerLossError):
        await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    (entry,) = seen
    assert entry.dump_path.read_bytes() == b"PGDMP-fake"
    assert (entry.complete, entry.manifest.models) == (False, None)
    assert _mark_reason(root) == "never"


@pytest.mark.asyncio
async def test_models_never_fill_the_disk(root: Path, models: Path, fake_clock: Any) -> None:
    """Місця вистачає на дамп, але не на `models/`: збій лише архіву, межа 5 ГіБ та сама."""
    fake_clock.set_now(NOW)
    _put_rule_model(models)
    free = iter([100 * 1024**3, backup.MIN_FREE_AFTER_BYTES])
    result = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=lambda _: next(free))
    assert result.models_error is not None
    assert (result.models_error.reason, result.models_error.exit_code) == ("models_disk_full", EXIT_DUMP_FAILED)
    assert not list((root / DB).glob("*.models.tar.gz*"))


@pytest.mark.asyncio
async def test_missing_models_dir_fails_only_the_archive(
    root: Path, tmp_path: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_clock.set_now(NOW)
    monkeypatch.setattr(backup, "MODELS_DIR", tmp_path / "no-such-dir")
    result = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    assert result.models_error is not None
    assert result.models_error.reason == "models_dir_missing"
    assert result.entry.dump_path.exists()


@pytest.mark.asyncio
async def test_approved_model_from_another_worktree_is_reported_at_once(
    root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_clock.set_now(NOW)
    rows = (
        ModelRow("elsewhere-1", "APPROVED", "meta", "sha256:x", {}),
        ModelRow("draft-1", "CANDIDATE", "meta", "sha256:x", {}),
    )
    monkeypatch.setattr(backup, "open_snapshot", _snapshot(models=rows))
    monkeypatch.setattr(backup, "_disk_free", _plenty)
    alerts = FakeAlerts()
    code = await backup.run(_settings(root), backup.COMMAND_DUMP, tools=FakeTools(), alerts=lambda _: alerts)
    assert code == EXIT_OK
    (text,) = alerts.sent
    assert "elsewhere-1: metadata_missing" in text
    assert "draft-1" not in text
    # Така копія не повна: торговий процес не вважає її свіжою, а `status` показує нестачу.
    assert _mark_reason(root) == "never"
    with capture_logs() as logs:
        assert await backup.run(_settings(root), backup.COMMAND_STATUS) == backup.EXIT_STALE
    (status,) = [entry for entry in logs if entry["event"] == "backup_status"]
    assert (status["approved_missing"], status["incomplete"], status["newest"]) == (1, 1, None)


@pytest.mark.parametrize("models_fail", [False, True], ids=["models-ok", "models-failed"])
@pytest.mark.asyncio
async def test_failed_rotation_keeps_the_first_reason_and_alerts(
    root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch, models_fail: bool
) -> None:
    """Диск копій зник під час архівації: ротація теж падає, але причина й сповіщення не губляться."""
    monkeypatch.setattr(backup, "open_snapshot", _snapshot())
    monkeypatch.setattr(backup, "_disk_free", _plenty)
    if models_fail:
        monkeypatch.setattr(backup, "write_archive", _fail_archive(OSError(5, "Input/output error")))

    def broken_rotate(*args: object, **kwargs: object) -> list[str]:
        raise FileNotFoundError(2, "gone")

    monkeypatch.setattr(backup, "rotate", broken_rotate)
    alerts = FakeAlerts()
    code = await backup.run(_settings(root), backup.COMMAND_DUMP, tools=FakeTools(), alerts=lambda _: alerts)
    assert code == EXIT_DUMP_FAILED
    (text,) = alerts.sent
    assert "rotation_failed (FileNotFoundError)" in text
    assert ("models_copy_failed" in text) is models_fail
    assert _mark_reason(root) == "never"


@pytest.mark.asyncio
async def test_unremovable_partial_does_not_hide_the_reason(
    root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = Path.unlink

    def gone(self: Path, missing_ok: bool = False) -> None:
        if self.name.endswith(".partial"):
            raise OSError(5, "Input/output error")
        real(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", gone)
    failing = FakeTools(error=BackupError("pg_dump_failed", EXIT_DUMP_FAILED))
    with pytest.raises(BackupError) as excinfo:
        await backup.run_dump(_settings(root), failing, snapshot=_snapshot(), disk_free=_plenty)
    assert excinfo.value.reason == "pg_dump_failed"


@pytest.mark.parametrize(
    ("command", "expected", "alerted"),
    [
        (backup.COMMAND_DUMP, EXIT_DUMP_FAILED, 1),
        (backup.COMMAND_VERIFY, EXIT_VERIFY_FAILED, 1),
        (backup.COMMAND_STATUS, EXIT_BACKUP_DIR, 0),
    ],
    ids=["dump", "verify", "status"],
)
@pytest.mark.asyncio
async def test_io_error_has_a_documented_code(
    root: Path, monkeypatch: pytest.MonkeyPatch, command: str, expected: int, alerted: int
) -> None:
    (root / DB).mkdir()

    def broken(directory: Path, database: str) -> list[backup.BackupEntry]:
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(backup, "list_backups", broken)
    alerts = FakeAlerts()
    code = await backup.run(_settings(root), command, tools=FakeTools(), alerts=lambda _: alerts)
    assert code == expected
    assert len(alerts.sent) == alerted
    assert all("backup_io_failed" in text for text in alerts.sent)


@pytest.mark.asyncio
async def test_new_copy_survives_newer_dated_ones(root: Path, fake_clock: Any) -> None:
    """Годинник перевели назад: сьогоднішні «пізніші» копії не можуть стерти щойно зробленої."""
    directory = root / DB
    directory.mkdir()
    for i in range(40):
        _put(directory, NOW + 30 * 60_000 - i * DAY_MS)  # у межах допуску, тож це не «майбутнє»
        _put(directory, NOW + (i + 1) * DAY_MS)
    result = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    assert result.entry.dump_path.name not in result.removed
    assert result.entry.dump_path.exists()
    assert _mark_reason(root) is None


@pytest.mark.asyncio
async def test_removed_new_copy_leaves_no_mark(root: Path, fake_clock: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    name = f"{backup.backup_stem(DB, NOW)}.dump"
    monkeypatch.setattr(backup, "rotate", lambda *args, **kwargs: [name])
    await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    assert _mark_reason(root) == "never"


@pytest.mark.asyncio
async def test_dump_warns_when_the_bot_reads_models_from_elsewhere(root: Path, models: Path, fake_clock: Any) -> None:
    here = replace(_put_rule_model(models, "here-1"), directory=str(models / "here-1"))
    other = replace(_put_rule_model(models, "other-1"), directory="/another/repo/models/other-1")
    with capture_logs() as logs:
        result = await backup.run_dump(
            _settings(root), FakeTools(), snapshot=_snapshot(models=(here, other)), disk_free=_plenty
        )
    (warning,) = [entry for entry in logs if entry["event"] == "backup_models_elsewhere"]
    assert (warning["log_level"], warning["count"]) == ("warning", 1)
    assert warning["models"] == {"other-1": "/another/repo/models/other-1"}
    assert result.models_incomplete == {}


@pytest.mark.asyncio
async def test_unwritten_mark_does_not_fail_the_copy(root: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    (root.parent / "logs").write_text("не тека", encoding="utf-8")
    with capture_logs() as logs:
        result = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    assert (result.models_error, result.entry.complete) == (None, True)
    assert "backup_mark_write_failed" in [entry["event"] for entry in logs]


@pytest.mark.asyncio
async def test_failed_dump_leaves_the_old_mark(root: Path, fake_clock: Any) -> None:
    fake_clock.set_now(NOW)
    await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    fake_clock.set_now(NOW + 27 * HOUR_MS)
    failing = FakeTools(error=BackupError("pg_dump_failed", EXIT_DUMP_FAILED))
    with pytest.raises(BackupError):
        await backup.run_dump(_settings(root), failing, snapshot=_snapshot(), disk_free=_plenty)
    assert _mark_reason(root) == "stale"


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


@pytest.mark.parametrize(
    ("damage", "reason"),
    [
        (lambda path: path.write_bytes(bytes([path.read_bytes()[0] ^ 0xFF]) + path.read_bytes()[1:]), "checksum"),
        (lambda path: path.unlink(), "missing"),
    ],
    ids=["changed", "removed"],
)
@pytest.mark.asyncio
async def test_verify_rejects_a_damaged_models_archive_before_touching_the_db(
    root: Path, fake_clock: Any, damage: Callable[[Path], object], reason: str
) -> None:
    fake_clock.set_now(NOW)
    made = await backup.run_dump(_settings(root), FakeTools(), snapshot=_snapshot(), disk_free=_plenty)
    assert made.entry.models_path is not None
    damage(made.entry.models_path)
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(_settings(root, postgres_port=1), FakeTools())
    expected = {"checksum": "models_checksum_mismatch", "missing": "models_archive_missing"}[reason]
    assert (excinfo.value.reason, excinfo.value.exit_code) == (expected, EXIT_VERIFY_FAILED)


@pytest.mark.asyncio
async def test_verify_takes_the_newest_copy_that_is_not_from_the_future(root: Path) -> None:
    directory = root / DB
    directory.mkdir()
    _put(directory, NOW + 2 * HOUR_MS)
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(_settings(root, postgres_port=1), FakeTools())
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("no_backup", EXIT_NO_BACKUP)
    real = _put(directory, NOW - DAY_MS)
    future = directory / _manifest(NOW + 2 * HOUR_MS).dump_file
    for file, picked in ((None, real.dump_file), (future, future.name)):  # явний `--file` — вибір людини
        with pytest.raises(BackupError) as excinfo:
            await backup.run_verify(_settings(root, postgres_port=1), FakeTools(), file=file)
        # Вміст тестових дампів не відповідає sha256 маніфесту: з причини видно, яку копію взято.
        assert (excinfo.value.reason, excinfo.value.detail) == ("backup_checksum_mismatch", picked)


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


@pytest.mark.parametrize("over", [{}, {"models_recorded": False}], ids=["models-failed", "before-t5.21"])
def test_status_counts_only_copies_with_models(root: Path, fake_clock: Any, over: dict[str, Any]) -> None:
    directory = root / DB
    directory.mkdir()
    fake_clock.set_now(NOW)
    _put(directory, NOW - HOUR_MS, full=False, **over)
    result = backup.run_status(_settings(root), disk_free=_plenty)
    assert (result.stale, result.count, result.newest_age_ms) == (True, 1, None)
    _put(directory, NOW - 2 * HOUR_MS)
    result = backup.run_status(_settings(root), disk_free=_plenty)
    assert (result.stale, result.newest_age_ms) == (False, 2 * HOUR_MS)


def test_status_is_stale_while_the_newest_copy_lacks_an_approved_model(root: Path) -> None:
    """Навіть коли є свіжа повна копія: остання показує, що наступні вже без моделі."""
    directory = root / DB
    directory.mkdir()
    _put(directory, NOW - 2 * HOUR_MS)
    _put(directory, NOW - HOUR_MS, models=replace(_models_archive(NOW - HOUR_MS), approved_missing=2))
    result = backup.run_status(_settings(root), disk_free=_plenty)
    assert (result.stale, result.approved_missing, result.newest_age_ms) == (True, 2, 2 * HOUR_MS)


def test_status_does_not_trust_a_copy_from_the_future(root: Path, fake_clock: Any) -> None:
    """Раніше від'ємний вік рахувався свіжим, скільки б не минуло без копій."""
    directory = root / DB
    directory.mkdir()
    fake_clock.set_now(NOW)
    _put(directory, NOW + 2 * HOUR_MS)
    assert backup.run_status(_settings(root), disk_free=_plenty).stale is True
    _put(directory, NOW - HOUR_MS)
    result = backup.run_status(_settings(root), disk_free=_plenty)
    assert (result.stale, result.newest_age_ms) == (False, HOUR_MS)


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
