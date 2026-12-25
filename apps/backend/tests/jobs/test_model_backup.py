"""Архів `models/` (T5.21): що в нього потрапляє, як він переживає зміни теки, звірка з рядками БД."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
import sys
import tarfile
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from app.jobs import model_backup
from app.jobs.model_backup import ModelRow, ModelsError
from app.ml.artifacts import repo_models_dir

META = "meta-1"
RULE = "rule-1"


def _sha(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _put_meta(root: Path, version: str = META, status: str = "APPROVED") -> ModelRow:
    """Каталог моделі з файлами і рядок БД, що йому відповідає."""
    directory = root / version
    directory.mkdir(parents=True)
    model, calibrator = b"tree\n" * 50, b'{"method": "platt"}'
    metadata = {
        "model_version": version,
        "status": "TRAINED",
        "decision_rule": {"min_edge_atr": "0.10"},
        "reproducibility": {"model_sha256": _sha(model), "calibrator_sha256": _sha(calibrator)},
    }
    (directory / "model.txt").write_bytes(model)
    (directory / "calibrator.json").write_bytes(calibrator)
    (directory / "model_metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    # Статус у файлі може відставати від БД (`_write_json` після переходу — лише копія): це не розбіжність.
    return ModelRow(version, status, "meta", _sha(model), {**metadata, "status": status})


def _put_rule(root: Path, version: str = RULE, status: str = "MECHANICAL") -> ModelRow:
    directory = root / version
    directory.mkdir(parents=True)
    metadata = {
        "model_version": version,
        "status": status,
        "reproducibility": {"model_sha256": None, "calibrator_sha256": None},
    }
    (directory / "model_metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    return ModelRow(version, status, "rule_only", None, metadata)


def _archive(root: Path, target: Path) -> model_backup.ArchiveStats:
    return model_backup.write_archive(model_backup.scan_models(root), target)


def _names(path: Path) -> list[str]:
    with tarfile.open(path, "r:gz") as tar:
        return tar.getnames()


@pytest.fixture
def models(tmp_path: Path) -> Path:
    path = tmp_path / "models"
    path.mkdir()
    (path / ".gitkeep").touch()
    return path


def test_default_dir_is_where_artifacts_are_written() -> None:
    assert repo_models_dir() == model_backup.MODELS_DIR


def test_backup_process_does_not_load_lightgbm() -> None:
    code = "import sys, app.jobs.backup, app.jobs.backup_watch; sys.exit('lightgbm' in sys.modules)"
    result = subprocess.run([sys.executable, "-c", code], check=False)  # noqa: S603 — фіксований код без вводу
    assert result.returncode == 0


def test_archive_holds_only_model_files(models: Path, tmp_path: Path) -> None:
    row = _put_meta(models)
    # Чуже поруч із моделлю: секрети, тимчасовий файл перезапису метаданих, вкладена тека.
    (models / ".env").write_text("SECRET=1", encoding="utf-8")
    (models / META / ".env").write_text("SECRET=1", encoding="utf-8")
    (models / META / ".model_metadata.json.tmp").write_text("{", encoding="utf-8")
    (models / META / "notes.txt").write_text("x", encoding="utf-8")
    target = tmp_path / "m.tar.gz"
    stats = _archive(models, target)
    assert _names(target) == [f"{META}/model_metadata.json", f"{META}/model.txt", f"{META}/calibrator.json"]
    assert (stats.model_count, stats.vanished) == (1, ())
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    with tarfile.open(target, "r:gz") as tar:
        assert {member.mode for member in tar.getmembers()} == {0o600}
        assert {(member.uname, member.gname) for member in tar.getmembers()} == {("", "")}
    assert model_backup.check_archive(target, [row]) == {}


def test_models_read_from_another_dir_are_listed(models: Path, tmp_path: Path) -> None:
    """Бот читає файли з теки, записаної в рядку БД, а не з `models/` репозиторію."""
    link = tmp_path / "link"
    link.symlink_to(models, target_is_directory=True)
    rows = [
        replace(_put_meta(models, "here"), directory=str(models / "here")),
        replace(_put_meta(models, "linked"), directory=str(link / "linked")),
        replace(_put_meta(models, "other"), directory="/another/repo/models/other"),
        replace(_put_rule(models, "relative"), directory="models/relative"),
        replace(_put_rule(models, "renamed"), directory=str(models / "here")),
        _put_rule(models, "unknown"),
    ]
    assert model_backup.models_elsewhere(models, rows) == {
        "other": "/another/repo/models/other",
        "relative": "models/relative",
        "renamed": str(models / "here"),
        "unknown": None,
    }


def test_empty_models_dir_gives_an_empty_archive(models: Path, tmp_path: Path) -> None:
    target = tmp_path / "m.tar.gz"
    assert _archive(models, target).model_count == 0
    assert _names(target) == []
    assert model_backup.check_archive(target, []) == {}


def test_missing_models_dir_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(ModelsError) as excinfo:
        model_backup.scan_models(tmp_path / "absent")
    assert excinfo.value.reason == "models_dir_missing"


def test_links_inside_are_not_followed_but_the_root_is_resolved(models: Path, tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    _put_meta(outside, "linked-dir")
    secret = tmp_path / "secret"
    secret.write_text("SECRET", encoding="utf-8")
    (models / "linked-dir").symlink_to(outside / "linked-dir")
    _put_rule(models)
    (models / RULE / "model.txt").symlink_to(secret)
    link = tmp_path / "models-link"
    link.symlink_to(models)
    scan = model_backup.scan_models(link)
    assert scan.skipped == ("linked-dir", f"{RULE}/model.txt")
    target = tmp_path / "m.tar.gz"
    model_backup.write_archive(scan, target)
    assert _names(target) == [f"{RULE}/model_metadata.json"]


def test_hard_linked_files_keep_their_content(models: Path, tmp_path: Path) -> None:
    first = _put_meta(models)
    second = _put_meta(models, "meta-2")
    (models / "meta-2" / "model.txt").unlink()
    os.link(models / META / "model.txt", models / "meta-2" / "model.txt")
    target = tmp_path / "m.tar.gz"
    _archive(models, target)
    assert model_backup.check_archive(target, [first, second]) == {}


def test_a_model_removed_during_the_copy_is_skipped(models: Path, tmp_path: Path) -> None:
    """Невдала реєстрація видаляє свій каталог (`create_mechanical_model`): це не збій копії."""
    row = _put_meta(models)
    _put_rule(models)
    scan = model_backup.scan_models(models)
    (models / RULE / "model_metadata.json").unlink()
    (models / RULE).rmdir()
    target = tmp_path / "m.tar.gz"
    stats = model_backup.write_archive(scan, target)
    assert stats.vanished == (f"{RULE}/model_metadata.json",)
    assert stats.model_count == 1
    assert model_backup.check_archive(target, [row]) == {}


def test_metadata_replaced_during_the_copy_is_whole(models: Path, tmp_path: Path) -> None:
    """Зміна статусу замінює файл (`os.replace`) після огляду теки: в архіві — цілий новий файл, а не обрізаний."""
    row = _put_meta(models)
    scan = model_backup.scan_models(models)
    path = models / META / "model_metadata.json"
    fresh = {**row.metadata, "live_corridor": {"note": "x" * 5000}}
    scratch = path.with_name(".model_metadata.json.tmp")
    scratch.write_text(json.dumps(fresh), encoding="utf-8")
    scratch.replace(path)
    target = tmp_path / "m.tar.gz"
    model_backup.write_archive(scan, target)
    with tarfile.open(target, "r:gz") as tar:
        member = tar.extractfile(f"{META}/model_metadata.json")
        assert member is not None
        assert json.loads(member.read()) == fresh
    assert model_backup.check_archive(target, [row]) == {}


def test_unreadable_file_is_an_error(models: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _put_meta(models)

    def denied(*args: Any, **kwargs: Any) -> int:
        raise PermissionError(13, "denied")

    scan = model_backup.scan_models(models)
    monkeypatch.setattr(model_backup, "_open_file", denied)
    with pytest.raises(PermissionError):
        model_backup.write_archive(scan, tmp_path / "m.tar.gz")


# ---------------------------------------------------------------------------------------------------- звірка з БД


@pytest.mark.parametrize(
    ("damage", "problem"),
    [
        (lambda d: (d / "model_metadata.json").unlink(), "metadata_missing"),
        (lambda d: (d / "model_metadata.json").write_text("{", encoding="utf-8"), "metadata_unreadable"),
        (lambda d: (d / "model_metadata.json").write_text("[]", encoding="utf-8"), "metadata_unreadable"),
        (lambda d: (d / "model.txt").unlink(), "model_file_missing"),
        (lambda d: (d / "model.txt").write_bytes(b"other"), "model_file_mismatch"),
        (lambda d: (d / "calibrator.json").unlink(), "calibrator_missing"),
        (lambda d: (d / "calibrator.json").write_bytes(b"{}"), "calibrator_mismatch"),
    ],
    ids=["no-metadata", "broken-json", "not-object", "no-model", "other-model", "no-calibrator", "other-calibrator"],
)
def test_damaged_meta_model_is_reported(models: Path, tmp_path: Path, damage: Any, problem: str) -> None:
    row = _put_meta(models)
    damage(models / META)
    target = tmp_path / "m.tar.gz"
    _archive(models, target)
    assert model_backup.check_archive(target, [row]) == {META: problem}


@pytest.mark.parametrize("status", ["MECHANICAL", "APPROVED"])
def test_rule_only_needs_only_matching_metadata(models: Path, tmp_path: Path, status: str) -> None:
    """У `rule_only` немає ні файлу моделі, ні хешів — і зі статусом `APPROVED` теж."""
    row = _put_rule(models, status=status)
    good = tmp_path / "good.tar.gz"
    _archive(models, good)
    assert model_backup.check_archive(good, [row]) == {}
    path = models / RULE / "model_metadata.json"
    path.write_text(json.dumps({**row.metadata, "decision_rule": {"min_edge_atr": "9"}}), encoding="utf-8")
    changed = tmp_path / "changed.tar.gz"
    _archive(models, changed)
    assert model_backup.check_archive(changed, [row]) == {RULE: "metadata_mismatch"}


def test_rule_only_with_a_model_file_is_reported(models: Path, tmp_path: Path) -> None:
    row = _put_rule(models)
    (models / RULE / "model.txt").write_text("x", encoding="utf-8")
    target = tmp_path / "m.tar.gz"
    _archive(models, target)
    assert model_backup.check_archive(target, [row]) == {RULE: "unexpected_model_file"}


def test_model_from_another_worktree_is_reported(models: Path, tmp_path: Path) -> None:
    row = _put_meta(tmp_path / "other-worktree")
    target = tmp_path / "m.tar.gz"
    _archive(models, target)
    assert model_backup.check_archive(target, [row]) == {META: "metadata_missing"}


@pytest.mark.parametrize("content", [b"not gzip", b""], ids=["garbage", "empty"])
def test_broken_archive_is_an_error(tmp_path: Path, content: bytes) -> None:
    target = tmp_path / "m.tar.gz"
    target.write_bytes(content)
    with pytest.raises(ModelsError) as excinfo:
        model_backup.check_archive(target, [])
    assert excinfo.value.reason == "models_archive_unreadable"


def test_truncated_archive_is_an_error(models: Path, tmp_path: Path) -> None:
    _put_meta(models)
    target = tmp_path / "m.tar.gz"
    _archive(models, target)
    target.write_bytes(target.read_bytes()[:-40])
    with pytest.raises(ModelsError):
        model_backup.check_archive(target, [])
