"""Архів `models/` поруч із дампом БД і його звірка з рядками `models` (ТЗ §12.2, §14, T5.21, рішення 0071).

Без файлів моделі бот зі статусом `APPROVED` не стартує (`load_registered_model`), тож сам дамп БД після аварії не
досить. В архів ідуть лише три файли артефакту (`MODEL_FILES`): усе інше в `models/`, зокрема випадковий `.env`, — ні.
Посилання всередині теки не відкриваються. Модуль не імпортує LightGBM: файл моделі тут лише хешується.

Помилки: `ModelsError` — тека чи архів непридатні; `OSError` і `tarfile.TarError` запису архіву перетворює
`app/jobs/backup.py`.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tarfile
import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Final

import asyncpg

from app.core.config import REPO_ROOT
from app.ml.models import CALIBRATOR_FILE, METADATA_FILE, MODEL_FILE, immutable_metadata

# Те саме, що `app.ml.artifacts.repo_models_dir()` (збіг перевіряє тест); звідти імпорт потягнув би LightGBM.
MODELS_DIR: Final = REPO_ROOT / "models"
MODEL_FILES: Final = (METADATA_FILE, MODEL_FILE, CALIBRATOR_FILE)
STATUS_APPROVED: Final = "APPROVED"


class ModelsError(Exception):
    """Тека `models/` чи її архів непридатні. `reason` іде в лог і Telegram."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


@dataclass(frozen=True, slots=True)
class ModelFile:
    name: str  # `<model_version>/<файл>` — ім'я в архіві
    path: Path
    size: int


@dataclass(frozen=True, slots=True)
class ModelsScan:
    files: tuple[ModelFile, ...]
    skipped: tuple[str, ...]  # посилання й не звичайні файли: в архів не йдуть

    @property
    def total_bytes(self) -> int:
        return sum(item.size for item in self.files)


@dataclass(frozen=True, slots=True)
class ArchiveStats:
    model_count: int
    vanished: tuple[str, ...]  # файли, що зникли між оглядом і читанням (невдала реєстрація прибирає свій каталог)


@dataclass(frozen=True, slots=True)
class ModelRow:
    """Рядок таблиці `models`, з яким звіряється архів. `directory` — записана тека файлів: звідти їх читає бот."""

    version: str
    status: str
    label_type: str
    artifact_sha256: str | None
    metadata: Mapping[str, Any]
    directory: str | None = None


# ---------------------------------------------------------------------------------------------------- запис


def scan_models(root: Path) -> ModelsScan:
    """Файли артефактів у `root`. Саму теку може бути задано посиланням; усередині посилання пропускаються."""
    try:
        resolved = root.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise ModelsError("models_dir_missing", type(exc).__name__) from None
    files: list[ModelFile] = []
    skipped: list[str] = []
    for name in sorted(os.listdir(resolved)):
        if name.startswith("."):
            continue  # `.gitkeep` і подібне
        directory = resolved / name
        mode = _lstat(directory)
        if mode is None:
            continue
        if not stat.S_ISDIR(mode.st_mode):
            skipped.append(name)
            continue
        for file_name in MODEL_FILES:
            info = _lstat(directory / file_name)
            if info is None:
                continue
            label = f"{name}/{file_name}"
            if stat.S_ISREG(info.st_mode):
                files.append(ModelFile(name=label, path=directory / file_name, size=info.st_size))
            else:
                skipped.append(label)
    return ModelsScan(files=tuple(files), skipped=tuple(skipped))


def _lstat(path: Path) -> os.stat_result | None:
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def _open_file(path: Path) -> int:
    return os.open(path, os.O_RDONLY | os.O_NOFOLLOW)


def write_archive(scan: ModelsScan, target: Path) -> ArchiveStats:
    """Новий `tar.gz` (0600) з fsync. Викликач пише в `*.partial` і сам його перейменовує або прибирає."""
    versions: set[str] = set()
    vanished: list[str] = []
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as raw:
        with tarfile.open(fileobj=raw, mode="w:gz") as tar:
            for item in scan.files:
                try:
                    source = os.fdopen(_open_file(item.path), "rb")
                except FileNotFoundError:
                    vanished.append(item.name)
                    continue
                with source:
                    # Розмір — з уже відкритого файла: `model_metadata.json` замінюється атомарно (`os.replace`), і
                    # розмір, узятий за шляхом, міг би належати іншому файлу, ніж той, що читається.
                    status = os.fstat(source.fileno())
                    member = tarfile.TarInfo(item.name)
                    member.size = status.st_size
                    member.mtime = int(status.st_mtime)
                    member.mode = 0o600
                    tar.addfile(member, source)
                versions.add(item.name.partition("/")[0])
        raw.flush()
        os.fsync(raw.fileno())
    return ArchiveStats(model_count=len(versions), vanished=tuple(vanished))


# ---------------------------------------------------------------------------------------------------- звірка з БД


async def fetch_model_rows(conn: asyncpg.Connection) -> tuple[ModelRow, ...]:
    """Рядки `models` цієї БД (знімка чи відновленої копії); у схемі без таблиці — порожньо."""
    if not await conn.fetchval("SELECT to_regclass('public.models') IS NOT NULL"):
        return ()
    rows = await conn.fetch(
        "SELECT model_version, status, label_type, artifact_path, artifact_sha256, metadata_json::text AS metadata"
        " FROM public.models ORDER BY model_version"
    )
    result: list[ModelRow] = []
    for row in rows:
        metadata = _object(row["metadata"]) or {}
        result.append(
            ModelRow(
                version=row["model_version"],
                status=row["status"],
                label_type=row["label_type"],
                artifact_sha256=row["artifact_sha256"],
                metadata=metadata,
                directory=_recorded_dir(row["artifact_path"], metadata),
            )
        )
    return tuple(result)


def _recorded_dir(artifact_path: str | None, metadata: Mapping[str, Any]) -> str | None:
    """Та сама тека, що й `app.ml.artifacts._directory_of`: у `rule_only` файлу моделі немає, є лише `artifact_dir`."""
    if artifact_path is not None:
        return str(Path(artifact_path).parent)
    directory = metadata.get("artifact_dir")
    return directory if isinstance(directory, str) else None


def models_elsewhere(root: Path, rows: Sequence[ModelRow]) -> dict[str, str | None]:
    """Моделі, чиї файли бот читає не з `<root>/<версія>`: `{версія: записана тека}`.

    Архів робиться з `root`, а бот іде за шляхом із рядка БД (інший worktree, комп'ютер чи перенесений репозиторій),
    тож файли з копії треба розпакувати саме туди. Відносний шлях залежить від теки запуску — теж «не звідси»."""
    result: dict[str, str | None] = {}
    for row in rows:
        try:
            same = (
                row.directory is not None
                and Path(row.directory).is_absolute()
                and Path(row.directory).resolve() == (root / row.version).resolve()
            )
        except (OSError, RuntimeError, ValueError):  # петля посилань чи непридатний шлях
            same = False
        if not same:
            result[row.version] = row.directory
    return result


@dataclass(slots=True)
class _Archived:
    metadata: bytes | None = None
    sha256: dict[str, str] = field(default_factory=dict)


def check_archive(path: Path, rows: Sequence[ModelRow]) -> dict[str, str]:
    """Моделі з БД, для яких архів не дає придатних файлів: `{версія: код}`. Порожньо — усі на місці.

    Звіряються незмінні метадані й хеші файлів — ті самі, що їх перевіряє `load_registered_model` на старті бота. Але
    бот читає теку, записану в рядку БД, а не цей архів: чи це та сама `models/`, каже `models_elsewhere`. Чи
    завантажить LightGBM сам файл, тут не перевіряється.
    """
    archived = _read_archive(path)
    problems: dict[str, str] = {}
    for row in rows:
        problem = _problem(archived.get(row.version, _Archived()), row)
        if problem is not None:
            problems[row.version] = problem
    return problems


def _problem(files: _Archived, row: ModelRow) -> str | None:
    if files.metadata is None:
        return "metadata_missing"
    metadata = _object(files.metadata)
    if metadata is None:
        return "metadata_unreadable"
    if immutable_metadata(metadata) != immutable_metadata(row.metadata):
        return "metadata_mismatch"
    if row.label_type == "rule_only":
        # Файлу моделі й хешів немає за задумом (`artifact_path IS NULL`), зі статусом APPROVED теж.
        return "unexpected_model_file" if files.sha256 else None
    if MODEL_FILE not in files.sha256:
        return "model_file_missing"
    if files.sha256[MODEL_FILE] != row.artifact_sha256:
        return "model_file_mismatch"
    if CALIBRATOR_FILE not in files.sha256:
        return "calibrator_missing"
    reproducibility = row.metadata.get("reproducibility")
    recorded = reproducibility.get("calibrator_sha256") if isinstance(reproducibility, Mapping) else None
    return None if files.sha256[CALIBRATOR_FILE] == recorded else "calibrator_mismatch"


def _read_archive(path: Path) -> dict[str, _Archived]:
    archived: dict[str, _Archived] = {}
    try:
        with tarfile.open(path, mode="r:gz") as tar:
            for member in tar:
                version, _, name = member.name.partition("/")
                if not member.isreg() or name not in MODEL_FILES:
                    continue
                source = tar.extractfile(member)
                if source is None:
                    continue
                entry = archived.setdefault(version, _Archived())
                if name == METADATA_FILE:
                    entry.metadata = source.read()
                else:
                    entry.sha256[name] = _sha256(source)
    except (tarfile.TarError, OSError, EOFError, zlib.error) as exc:
        raise ModelsError("models_archive_unreadable", type(exc).__name__) from None
    return archived


def _sha256(source: IO[bytes]) -> str:
    """Хеш у форматі артефактів: з префіксом `sha256:` (у маніфесті копії префікса немає)."""
    digest = hashlib.sha256()
    while chunk := source.read(1024 * 1024):
        digest.update(chunk)
    return "sha256:" + digest.hexdigest()


def _object(text: str | bytes) -> dict[str, Any] | None:
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None
