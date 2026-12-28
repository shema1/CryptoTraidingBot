"""Резервні копії БД і перевірка відновлення (ТЗ §12.2, T5.9).

`python -m app.jobs.backup dump | verify [--file ШЛЯХ] | status`:

- `dump` — `pg_dump -Fc` робочої БД у `<BACKUP_DIR>/<POSTGRES_DB>/`. Поруч із дампом кладеться маніфест (`.json`):
  sha256, розмір, версії PostgreSQL і TimescaleDB, ревізія Alembic і **точна** кількість рядків кожної таблиці. Точна —
  бо рахується в тому самому знімку, з якого пише `pg_dump` (`pg_export_snapshot()` у транзакції REPEATABLE READ і
  `pg_dump --snapshot`). Маніфест є ознакою завершеного дампу; недописаний файл лишається `*.partial` і прибирається
  наступним запуском. Після дампу — архів `models/` (`model_backup.py`, рішення 0071), і маніфест переписується вже з
  ним. Збій архіву (код 21) дампу не чіпає: у маніфесті лишається `models: null`. Далі ротація: 7 щоденних (найновіша
  копія кожного з 7 останніх днів UTC) і 4 тижневі (кожного з 4 останніх тижнів ISO) — окремо серед усіх копій і серед
  повних. Повна — архів `models/` є і в ньому файли кожної моделі `APPROVED`. Щойно зроблена копія лишається завжди;
  копії з часом у майбутньому місць не займають і не видаляються. Після невдалого дампу ротації немає. Останньою
  пишеться позначка успіху для торгового процесу (`backup_watch.py`) — лише після повної копії й вдалої ротації.
- `verify` — sha256 дампу й архіву та версія TimescaleDB, далі відновлення копії (найновішої не з майбутнього або
  `--file`) у тимчасову БД `<POSTGRES_DB>_restore_check` (`timescaledb_pre_restore()` → `pg_restore` →
  `timescaledb_post_restore()`) і звірка кількості рядків кожної таблиці з маніфестом, прав ролі застосунку `ctb_app`
  (рішення 0069) і файлів моделей з відновленими рядками `models` (брак для `APPROVED` — відмова, для
  решти — попередження). Тимчасова БД
  видаляється завжди, також після помилки: відновлена копія з ботами того самого акаунта не має лишатися поруч із
  робочою (advisory lock діє в межах БД, T0.6).
- `status` — скільки копій, вік найновішої повної, обсяг і вільне місце на диску копій.

`pg_dump`/`pg_restore` запускаються в контейнері TimescaleDB (`docker compose exec`), тож їхня версія збігається з
сервером. `BACKUP_DIR` має існувати (незмонтований зовнішній диск не підміняється текою на внутрішньому), бути поза
репозиторієм і на іншому пристрої, ніж репозиторій, домашня тека й `/var/lib/docker` (ТЗ §12.2: «на іншому диску»), —
інакше лише з `BACKUP_ALLOW_SAME_DISK=true` (рішення 0050) і з попередженням у кожному запуску. Перевірка порівнює
`st_dev`: окремий том APFS або розділ на тому самому фізичному диску вона не відрізнить.

Невдалий `dump`/`verify`, зменшення кількості свічок чи ордерів порівняно з попередньою копією, брак файлів моделі
`APPROVED` і вдала місячна перевірка надсилаються в Telegram одним повідомленням (якщо `TELEGRAM_*` задані). Повторів
немає: наступний запуск планувальника — наступна спроба.

Коди виходу: 0 — успіх; 1 — необроблений виняток; 2 — аргументи (argparse); 11 — БД недоступна; 15 — конфіг невалідний
(немає `POSTGRES_PASSWORD` чи `BACKUP_DIR`); 20 — тека копій непридатна (немає, у репозиторії, той самий диск, мало
місця, зайнята іншим запуском); 21 — копія не вдалася (`pg_dump`, Docker, тайм-аут) або дамп є, а `models/` чи
ротація — ні; 22 — перевірка не пройшла; 23 — немає копії для перевірки; 24 — `status`: повної копії не з майбутнього
немає, вона старша за 26 год або в найновішій копії бракує файлів моделі `APPROVED`. Помилка диска посеред команди
(`backup_io_failed`) — код самої команди: 21 `dump`, 22 `verify`, 20 `status`.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
import re
import shutil
import tarfile
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, Final, Protocol

import asyncpg
from pydantic import ValidationError

from app.core.clock import monotonic_ms, now_ms
from app.core.config import APP_DB_ROLE, REPO_ROOT, TEST_DB_SUFFIX, Settings
from app.core.db_role import DATABASE_LEVEL_PROBLEMS, ROLE_PROBLEMS_SQL
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.core.telegram import TelegramClient, TelegramError
from app.jobs.backup_watch import REASON_FUTURE, age_problem, write_mark
from app.jobs.model_backup import (
    MODELS_DIR,
    STATUS_APPROVED,
    ModelRow,
    ModelsError,
    check_archive,
    fetch_model_rows,
    models_elsewhere,
    scan_models,
    write_archive,
)

EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_CONFIG_INVALID: Final = 15
EXIT_BACKUP_DIR: Final = 20
EXIT_DUMP_FAILED: Final = 21
EXIT_VERIFY_FAILED: Final = 22
EXIT_NO_BACKUP: Final = 23
EXIT_STALE: Final = 24

COMMAND_DUMP: Final = "dump"
COMMAND_VERIFY: Final = "verify"
COMMAND_STATUS: Final = "status"

# ТЗ §12.2: 7 щоденних і 4 тижневі копії. Числа з ТЗ, не налаштування.
KEEP_DAILY: Final = 7
KEEP_WEEKLY: Final = 4
# Після копії на диску має лишитися щонайменше стільки: повний диск зупиняє і БД, якщо вона на тому самому диску.
MIN_FREE_AFTER_BYTES: Final = 5 * 1024**3
DUMP_TIMEOUT_S: Final = 3600
RESTORE_TIMEOUT_S: Final = 3600
CONNECT_TIMEOUT_S: Final = 10
# Скільки з'єднання копії і `pg_dump` чекають блокування таблиці (стиснення, міграція), перш ніж копія вважається
# невдалою. Коротко: міграція `candles`, що стала в чергу за блокуванням копії, весь цей час тримає за собою запис
# поточних свічок.
SNAPSHOT_LOCK_TIMEOUT_MS: Final = 30_000
DUMP_LOCK_WAIT_TIMEOUT: Final = "30s"
RESTORE_CHECK_SUFFIX: Final = "_restore_check"
# З цієї ревізії Alembic (номери рівної довжини) дамп містить права ролі застосунку `ctb_app`.
APP_ROLE_REVISION: Final = "0023"
# Ці таблиці не мають зменшуватись між копіями (ТЗ §12.2 звіряє саме їх): зменшення — попередження.
WATCHED_TABLES: Final = ("public.candles", "public.orders")
MANIFEST_FORMAT: Final = 1
# Скільки останніх символів stderr `pg_dump`/`pg_restore` іде в лог і повідомлення.
_STDERR_TAIL: Final = 2000
_COPY_CHUNK: Final = 1024 * 1024
_STATUS_LIST_LIMIT: Final = 20

COMPOSE_FILE: Final = REPO_ROOT / "docker-compose.yml"
COMPOSE_SERVICE: Final = "timescaledb"
# Тут Docker на Linux тримає volume БД. На macOS і з Docker Desktop шляху немає (БД — у віртуальній машині).
DOCKER_DATA_DIR: Final = Path("/var/lib/docker")

# Ідентифікатор БД, який можна без ризику взяти в лапки в SQL і передати аргументом `pg_dump`.
_DB_NAME_RE: Final = re.compile(r"[A-Za-z0-9_]{1,40}")
_STAMP_FORMAT: Final = "%Y%m%dT%H%M%SZ"
_STAMP_RE: Final = r"\d{8}T\d{6}Z"
_SHA256_RE: Final = re.compile(r"[0-9a-f]{64}")
# Формат id з `pg_export_snapshot()`: шістнадцяткові поля через дефіс (напр. `00000003-0000001B-1`).
_SNAPSHOT_ID_RE: Final = re.compile(r"[0-9A-Fa-f]{1,16}(?:-[0-9A-Fa-f]{1,16}){1,3}")
_LOCK_NAME: Final = ".lock"
_PARTIAL_SUFFIX: Final = ".partial"
_MODELS_SUFFIX: Final = ".models.tar.gz"

_LOG = get_logger("app.jobs.backup")


class BackupError(Exception):
    """Збій із кодом причини (`reason`) — він іде в лог, Telegram і визначає код виходу."""

    def __init__(self, reason: str, exit_code: int, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.exit_code = exit_code
        self.detail = detail


# ---------------------------------------------------------------------------------------------------- маніфест


@dataclass(frozen=True, slots=True)
class ModelsArchive:
    """Архів `models/` поруч із дампом: `<та сама назва>.models.tar.gz`."""

    file: str
    size_bytes: int
    sha256: str
    model_count: int
    approved_missing: int = 0  # скільком моделям `APPROVED` зі знімка БД бракує придатних файлів

    @classmethod
    def from_payload(cls, data: object, *, dump_file: str) -> ModelsArchive:
        if not isinstance(data, dict):
            raise ValueError("models: очікується об'єкт або null")
        archive = cls(
            file=_req_str(data, "file"),
            size_bytes=_req_int(data, "size_bytes"),
            sha256=_req_str(data, "sha256"),
            model_count=_req_int(data, "model_count"),
            approved_missing=_req_int(data, "approved_missing"),
        )
        # Ім'я не довільне: ротація видаляє цей файл, а `verify` читає.
        if _SHA256_RE.fullmatch(archive.sha256) is None or archive.file != Path(dump_file).stem + _MODELS_SUFFIX:
            raise ValueError("models: sha256 чи file")
        return archive


@dataclass(frozen=True, slots=True)
class Manifest:
    """Опис завершеної копії. `row_counts` — ключі `схема.таблиця`, значення — точні кількості рядків у знімку.

    `models` — архів `models/`; `None` — архівація не вдалась або ще не закінчилась. `models_recorded=False` — копія,
    зроблена до T5.21: поля в маніфесті немає зовсім. Формат лишився 1: старий код зайве поле ігнорує.
    """

    database: str
    created_ms: int
    dump_file: str
    size_bytes: int
    sha256: str
    pg_version: str
    timescaledb_version: str
    alembic_revision: str | None
    row_counts: Mapping[str, int]
    models: ModelsArchive | None = None
    models_recorded: bool = True

    def to_json(self) -> str:
        payload: dict[str, Any] = {
            "format": MANIFEST_FORMAT,
            "database": self.database,
            "created_ms": self.created_ms,
            "dump_file": self.dump_file,
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
            "pg_version": self.pg_version,
            "timescaledb_version": self.timescaledb_version,
            "alembic_revision": self.alembic_revision,
            "row_counts": dict(sorted(self.row_counts.items())),
        }
        if self.models_recorded:
            payload["models"] = None if self.models is None else asdict(self.models)
        return json.dumps(payload, ensure_ascii=False, indent=2) + "\n"

    @classmethod
    def from_json(cls, text: str) -> Manifest:
        """Суворий розбір: будь-яке поле не того типу — `ValueError` (такий маніфест не вважається копією)."""
        data = json.loads(text)
        if not isinstance(data, dict) or data.get("format") != MANIFEST_FORMAT:
            raise ValueError("невідомий формат маніфесту")
        counts = data.get("row_counts")
        if not isinstance(counts, dict) or not all(
            isinstance(key, str) and type(value) is int and value >= 0 for key, value in counts.items()
        ):
            raise ValueError("row_counts: очікується {таблиця: ціле ≥ 0}")
        revision = data.get("alembic_revision")
        if revision is not None and not isinstance(revision, str):
            raise ValueError("alembic_revision")
        dump_file = _req_str(data, "dump_file")
        models = data.get("models")
        manifest = cls(
            database=_req_str(data, "database"),
            created_ms=_req_int(data, "created_ms"),
            dump_file=dump_file,
            size_bytes=_req_int(data, "size_bytes"),
            sha256=_req_str(data, "sha256"),
            pg_version=_req_str(data, "pg_version"),
            timescaledb_version=_req_str(data, "timescaledb_version"),
            alembic_revision=revision,
            row_counts=dict(counts),
            models=None if models is None else ModelsArchive.from_payload(models, dump_file=dump_file),
            models_recorded="models" in data,
        )
        if _SHA256_RE.fullmatch(manifest.sha256) is None or Path(manifest.dump_file).name != manifest.dump_file:
            raise ValueError("sha256 чи dump_file")
        return manifest


def _req_str(data: Mapping[str, Any], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(key)
    return value


def _req_int(data: Mapping[str, Any], key: str) -> int:
    value = data.get(key)
    if type(value) is not int or value < 0:
        raise ValueError(key)
    return value


@dataclass(frozen=True, slots=True)
class BackupEntry:
    """`models_path` — архів, названий у маніфесті, є і має записаний розмір."""

    manifest: Manifest
    dump_path: Path
    manifest_path: Path
    models_path: Path | None = None

    @property
    def created_ms(self) -> int:
        return self.manifest.created_ms

    @property
    def approved_missing(self) -> int:
        models = self.manifest.models
        return 0 if models is None else models.approved_missing

    @property
    def complete(self) -> bool:
        """Повна копія — єдине визначення для ротації, `status` і позначки успіху: архів `models/` є і в ньому файли
        кожної моделі `APPROVED`. Дамп БД неповної копії все одно придатний."""
        return self.models_path is not None and self.approved_missing == 0


# ---------------------------------------------------------------------------------------------------- ротація


def _utc(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


def select_kept(created: Sequence[int], *, daily: int = KEEP_DAILY, weekly: int = KEEP_WEEKLY) -> set[int]:
    """Які копії (за `created_ms`) лишити: найновішу кожного з `daily` останніх днів UTC і кожного з `weekly`
    останніх тижнів ISO. Найновіша копія завжди серед них. Чиста функція — її перевіряють property-тести."""
    days: dict[tuple[int, int, int], int] = {}
    weeks: dict[tuple[int, int], int] = {}
    for ms in sorted(set(created), reverse=True):
        moment = _utc(ms)
        day = (moment.year, moment.month, moment.day)
        iso = moment.isocalendar()
        week = (iso.year, iso.week)
        if day not in days and len(days) < daily:
            days[day] = ms
        if week not in weeks and len(weeks) < weekly:
            weeks[week] = ms
    return set(days.values()) | set(weeks.values())


# ---------------------------------------------------------------------------------------------------- тека копій


@dataclass(frozen=True, slots=True)
class BackupDir:
    """Перевірена тека копій однієї БД: `<BACKUP_DIR>/<POSTGRES_DB>`."""

    root: Path
    path: Path
    same_disk: bool


def validate_db_name(name: str) -> str:
    if _DB_NAME_RE.fullmatch(name) is None:
        raise BackupError("database_name_unsupported", EXIT_CONFIG_INVALID, "лише [A-Za-z0-9_], до 40 символів")
    return name


def check_backup_dir(
    root: Path | None,
    database: str,
    *,
    allow_same_disk: bool,
    reference_paths: Sequence[Path] = (REPO_ROOT, Path.home(), DOCKER_DATA_DIR),
    repo_root: Path = REPO_ROOT,
    create: bool = True,
) -> BackupDir:
    """Перевіряє `BACKUP_DIR` і створює підтеку БД (0700). Кидає `BackupError` (код 15 чи 20)."""
    if root is None:
        raise BackupError("backup_dir_not_set", EXIT_CONFIG_INVALID, "задайте BACKUP_DIR у .env")
    validate_db_name(database)
    if not root.is_absolute():
        raise BackupError("backup_dir_not_absolute", EXIT_CONFIG_INVALID)
    # Тека має вже існувати: незмонтований диск (/Volumes/…) не можна тихо підмінити текою на внутрішньому диску.
    try:
        if not root.is_dir():
            raise BackupError("backup_dir_missing", EXIT_BACKUP_DIR, str(root))
        resolved = root.resolve()
        device = resolved.stat().st_dev
    except OSError as exc:
        # Напр. служба без права на зовнішній диск: код і Telegram, а не необроблений виняток.
        raise BackupError("backup_dir_unreadable", EXIT_BACKUP_DIR, type(exc).__name__) from None
    repo = repo_root.resolve()
    if resolved == repo or repo in resolved.parents:
        raise BackupError("backup_dir_inside_repo", EXIT_BACKUP_DIR, "дампи не мають потрапити в git")
    same_disk = any(_device(path) == device for path in reference_paths)
    if same_disk and not allow_same_disk:
        raise BackupError(
            "backup_dir_same_disk",
            EXIT_BACKUP_DIR,
            "ТЗ §12.2: копії — на іншому диску, ніж БД; тимчасово — BACKUP_ALLOW_SAME_DISK=true (рішення 0050)",
        )
    path = resolved / database
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
        path.chmod(0o700)
    return BackupDir(root=resolved, path=path, same_disk=same_disk)


def _device(path: Path) -> int | None:
    """Пристрій, на якому лежить `path`. Шляху немає — `None`; недоступний — `None` з попередженням."""
    try:
        return path.stat().st_dev
    except FileNotFoundError:
        return None
    except OSError as exc:
        _LOG.warning("backup_reference_unreadable", path=str(path), error_type=type(exc).__name__)
        return None


@contextlib.contextmanager
def backup_lock(directory: Path) -> Iterator[None]:
    """Один `dump`/`verify` на теку: ротація не має видалити файл, який зараз відновлюється."""
    import fcntl

    handle = os.fdopen(os.open(directory / _LOCK_NAME, os.O_RDWR | os.O_CREAT, 0o600), "r+", encoding="utf-8")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BackupError("backup_in_progress", EXIT_BACKUP_DIR, "тека зайнята іншим запуском") from None
        yield
    finally:
        handle.close()


def backup_stem(database: str, created_ms: int) -> str:
    return f"{database}-{_utc(created_ms).strftime(_STAMP_FORMAT)}"


def _manifest_re(database: str) -> re.Pattern[str]:
    return re.compile(rf"{re.escape(database)}-{_STAMP_RE}\.json")


def list_backups(directory: Path, database: str) -> list[BackupEntry]:
    """Завершені копії БД, найновіша перша. Нерозбірливий маніфест чи дамп іншого розміру — пропуск з попередженням
    (такий файл не видаляється й ротацією: вона чіпає лише те, що розуміє). Неповна копія (`complete=False`) у списку
    лишається: дамп БД у ній придатний."""
    pattern = _manifest_re(database)
    entries: list[BackupEntry] = []
    for manifest_path in sorted(directory.iterdir()):
        if pattern.fullmatch(manifest_path.name) is None:
            continue
        try:
            manifest = Manifest.from_json(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            _LOG.warning("backup_manifest_unreadable", file=manifest_path.name, error_type=type(exc).__name__)
            continue
        dump_path = directory / manifest.dump_file
        if manifest.database != database or manifest_path.stem != Path(manifest.dump_file).stem:
            _LOG.warning("backup_manifest_mismatch", file=manifest_path.name)
            continue
        try:
            size = dump_path.stat().st_size
        except OSError:
            _LOG.warning("backup_dump_missing", file=manifest.dump_file)
            continue
        if size != manifest.size_bytes:
            _LOG.warning("backup_dump_size_mismatch", file=manifest.dump_file, size=size, expected=manifest.size_bytes)
            continue
        entries.append(
            BackupEntry(
                manifest=manifest,
                dump_path=dump_path,
                manifest_path=manifest_path,
                models_path=_models_path(directory, manifest),
            )
        )
    entries.sort(key=lambda entry: entry.created_ms, reverse=True)
    return entries


def _models_path(directory: Path, manifest: Manifest) -> Path | None:
    if manifest.models is None:
        return None
    path = directory / manifest.models.file
    try:
        size = path.stat().st_size
    except OSError:
        _LOG.warning("backup_models_missing", file=path.name)
        return None
    if size != manifest.models.size_bytes:
        _LOG.warning("backup_models_size_mismatch", file=path.name, size=size, expected=manifest.models.size_bytes)
        return None
    return path


def not_from_future(entries: Sequence[BackupEntry], now: int) -> list[BackupEntry]:
    """Копії, часу яких можна вірити. Решту зроблено з годинником, що забіг уперед: справжній їх вік невідомий."""
    return [entry for entry in entries if age_problem(entry.created_ms, now) != REASON_FUTURE]


def rotate(directory: Path, database: str, *, keep_ms: int | None = None) -> list[str]:
    """Видаляє копії поза `select_kept`, порахованим двічі: серед усіх копій і серед повних (`complete`). Лишається
    об'єднання: неповна копія не витісняє повної того самого дня, а перша повна — старіших дампів БД.

    `keep_ms` — щойно зроблена копія: вона лишається завжди, навіть якщо годинник перевели назад і є «пізніші». Копії з
    майбутнього місць не займають і самі не видаляються, лише попередження: що з ними робити, вирішує людина.

    Спершу маніфест (копія перестає вважатися завершеною), потім дамп і архів."""
    listed = list_backups(directory, database)
    entries = not_from_future(listed, now_ms())
    if len(entries) < len(listed):
        future = [entry.dump_path.name for entry in listed if entry not in entries]
        _LOG.warning("backup_from_future", count=len(future), files=future[:_STATUS_LIST_LIMIT])
    kept = select_kept([entry.created_ms for entry in entries]) | select_kept(
        [entry.created_ms for entry in entries if entry.complete]
    )
    removed: list[str] = []
    for entry in entries:
        if entry.created_ms in kept or entry.created_ms == keep_ms:
            continue
        entry.manifest_path.unlink(missing_ok=True)
        entry.dump_path.unlink(missing_ok=True)
        # За назвою, а не за маніфестом: обрив між архівом і маніфестом лишає архів, про який маніфест не знає.
        entry.dump_path.with_suffix(_MODELS_SUFFIX).unlink(missing_ok=True)
        removed.append(entry.dump_path.name)
    return removed


def remove_partials(directory: Path) -> list[str]:
    """Недописані дампи перерваних запусків (`*.partial`). Лише під `backup_lock`."""
    removed: list[str] = []
    for path in directory.glob(f"*{_PARTIAL_SUFFIX}"):
        path.unlink(missing_ok=True)
        removed.append(path.name)
    return removed


def _discard(partial: Path) -> None:
    """Прибирає недописаний файл після збою. Не вдалося (диск зник) — першу причину це не підміняє: файл прибере
    наступний запуск."""
    try:
        partial.unlink(missing_ok=True)
    except OSError as exc:
        _LOG.warning("backup_partial_not_removed", file=partial.name, error_type=type(exc).__name__)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(_COPY_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _fsync_dir(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_private(path: Path, text: str) -> None:
    """Атомарний запис: тимчасовий файл 0600 → fsync → перейменування."""
    tmp = path.with_name(path.name + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    tmp.replace(path)


# ---------------------------------------------------------------------------------------------------- БД


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_table(qualified: str) -> str:
    schema, _, table = qualified.partition(".")
    return f"{quote_ident(schema)}.{quote_ident(table)}"


# Таблиці користувача: без системних схем і внутрішніх схем TimescaleDB (чанки рахуються через саму hypertable).
_TABLES_SQL: Final = r"""
SELECT n.nspname || '.' || c.relname
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
  AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
  AND n.nspname NOT LIKE 'pg\_temp%' AND n.nspname NOT LIKE 'pg\_toast%'
  AND n.nspname NOT LIKE '\_timescaledb%' AND n.nspname NOT LIKE 'timescaledb\_%'
ORDER BY 1
"""


async def connect(settings: Settings, database: str, *, lock_timeout_ms: int = 0) -> asyncpg.Connection:
    """Окреме з'єднання asyncpg. Пароль — з `Settings` і не логується. `lock_timeout_ms` 0 — без обмеження."""
    # Від власника: `pg_dump` має прочитати все, а `verify` — створити БД (`ctb_app` ні того, ні іншого не може).
    try:
        url = settings.owner_database_url()
    except ValueError:
        raise BackupError("postgres_password_missing", EXIT_CONFIG_INVALID) from None
    try:
        return await asyncpg.connect(
            host=url.host,
            port=url.port,
            user=url.username,
            password=url.password,
            database=database,
            timeout=CONNECT_TIMEOUT_S,
            server_settings={"application_name": "ctb-backup", "lock_timeout": str(lock_timeout_ms)},
        )
    except (OSError, asyncpg.PostgresError, TimeoutError) as exc:
        raise BackupError("db_unavailable", EXIT_DB_UNAVAILABLE, type(exc).__name__) from None


async def row_counts(conn: asyncpg.Connection) -> dict[str, int]:
    tables: list[str] = [row[0] for row in await conn.fetch(_TABLES_SQL)]
    counts: dict[str, int] = {}
    for table in tables:
        # Ім'я таблиці — з каталогу самої БД, екрановане `quote_table`; параметром його не передати.
        counts[table] = int(await conn.fetchval(f"SELECT count(*) FROM {quote_table(table)}"))  # noqa: S608
    return counts


@dataclass(frozen=True, slots=True)
class SnapshotInfo:
    """Знімок БД, з якого пише `pg_dump`: id знімка і все, що про нього кладеться в маніфест."""

    snapshot_id: str
    pg_version: str
    timescaledb_version: str
    alembic_revision: str | None
    row_counts: Mapping[str, int]
    database_size_bytes: int
    models: tuple[ModelRow, ...] = ()


OpenSnapshot = Callable[[Settings], contextlib.AbstractAsyncContextManager[SnapshotInfo]]


@contextlib.asynccontextmanager
async def open_snapshot(settings: Settings) -> AsyncIterator[SnapshotInfo]:
    """Експортований знімок, з якого пише `pg_dump`, і все про нього для маніфесту. Вихід без винятку означає, що дамп
    відповідає знімку; інакше — `BackupError`, і маніфесту бути не може (T5.22, рішення 0080).

    TRUNCATE і перезапис таблиці не підкоряються MVCC: старий знімок бачить таку таблицю порожньою. Саме так стиснення
    TimescaleDB очищає чанк, тож копія мовчки губила тиждень свічок. Захист подвійний:

    - Експортер до знімка бере `ROW SHARE` на hypertable зі стисненням (і їхні чанки) і тримає до кінця `pg_dump`.
      Стиснення починає з `EXCLUSIVE` на чанку й чекає; запису (`ROW EXCLUSIVE`), новим чанкам і `ACCESS SHARE` самого
      `pg_dump` ні блокування, ні стиснення в черзі не заважають. Чекає лише запис у той чанк, який стискається.
    - Файли таблиць (`pg_class.relfilenode`), які бачить знімок, і файли після `pg_dump` мають збігатися: інша таблиця,
      перезаписана тим часом (`ALTER COLUMN … TYPE`), дала б 0 рядків і в маніфесті, і в дампі, і `verify` нічого б не
      помітив. Так само видно чанк, створений між блокуванням і знімком: `ROW SHARE` на ньому немає.

    Три з'єднання. Експортер (`pg_export_snapshot()` у REPEATABLE READ READ ONLY) живе весь дамп. Якщо він обірвався,
    блокування зникло, і копія невдала навіть за коду 0 від `pg_dump`. Спостерігач читає каталог поза транзакцією:
    будь-який SELECT в експортері до `LOCK` зафіксував би знімок зарано. Третє рахує рядки й **закривається до старту**
    `pg_dump`: доки воно тримає `ACCESS SHARE`, операція з `ACCESS EXCLUSIVE` (міграція) стає за ним, а `LOCK TABLE`
    самого `pg_dump` — за нею. Цього кола сервер не бачить (перевірено в T5.9: дамп висів до тайм-ауту).
    """
    watcher = await connect(settings, settings.postgres_db, lock_timeout_ms=SNAPSHOT_LOCK_TIMEOUT_MS)
    try:
        exporter = await connect(settings, settings.postgres_db, lock_timeout_ms=SNAPSHOT_LOCK_TIMEOUT_MS)
        try:
            with _snapshot_errors():
                if await watcher.fetchval(_TIMESCALEDB_VERSION_SQL) is None:
                    raise BackupError("timescaledb_missing", EXIT_DUMP_FAILED)
                compressed = [str(row[0]) for row in await watcher.fetch(_COMPRESSED_TABLES_SQL)]
                exported = exporter.transaction(isolation="repeatable_read", readonly=True)
                await exported.start()
                if compressed:
                    # Перша інструкція транзакції: LOCK знімка ще не бере. Імена — з каталогу, екрановані `quote_table`.
                    await exporter.execute(f"LOCK TABLE {', '.join(map(quote_table, compressed))} IN ROW SHARE MODE")
                snapshot_id = str(await exporter.fetchval("SELECT pg_export_snapshot()"))
            if _SNAPSHOT_ID_RE.fullmatch(snapshot_id) is None:
                raise BackupError("snapshot_failed", EXIT_DUMP_FAILED, "невідомий формат id знімка")
            info, files = await _describe_snapshot(settings, snapshot_id)
            yield info
            with _snapshot_errors():
                _check_table_files(files, await _table_files(watcher))
                # Останнім: відповідь у тій самій транзакції доводить, що блокування трималося весь час.
                await exporter.fetchval("SELECT 1")
        finally:
            # Закриття з'єднання завершує й транзакцію: змін у ній немає.
            await exporter.close()
    finally:
        await watcher.close()


@contextlib.contextmanager
def _snapshot_errors() -> Iterator[None]:
    """Напр. `lock_timeout` або обрив з'єднання: ця копія не вдалась, наступна спробує знову."""
    try:
        yield
    except (asyncpg.PostgresError, asyncpg.InterfaceError, asyncpg.InternalClientError) as exc:
        raise BackupError("snapshot_failed", EXIT_DUMP_FAILED, type(exc).__name__) from None


_TIMESCALEDB_VERSION_SQL: Final = "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"

# Hypertable, чиї чанки TimescaleDB стискає (фоновим завданням чи вручну).
_COMPRESSED_TABLES_SQL: Final = """
SELECT hypertable_schema || '.' || hypertable_name
FROM timescaledb_information.hypertables WHERE compression_enabled ORDER BY 1
"""

# Таблиці, рядки яких іде в дамп, разом із чанками. Без таблиць самого розширення (`deptype = 'e'`): їх TimescaleDB
# прибирає власними завданнями, а у звірку рядків вони не входять. Саме `relfilenode` з каталогу: він підкоряється
# знімку транзакції, а `pg_relation_filenode()` завжди показує поточний файл.
_TABLE_FILES_SQL: Final = r"""
SELECT c.oid::bigint, n.nspname || '.' || c.relname, c.relfilenode::bigint
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'm')
  AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
  AND n.nspname NOT LIKE 'pg\_temp%' AND n.nspname NOT LIKE 'pg\_toast%'
  AND NOT EXISTS (
    SELECT 1 FROM pg_depend d
    WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e'
  )
"""


async def _table_files(conn: asyncpg.Connection) -> dict[int, tuple[str, int]]:
    """`{oid: (таблиця, файл)}`. TRUNCATE, `ALTER … TYPE`, VACUUM FULL дають таблиці новий файл; звичайний запис,
    VACUUM і autovacuum — ні."""
    return {row[0]: (row[1], row[2]) for row in await conn.fetch(_TABLE_FILES_SQL)}


def _check_table_files(before: Mapping[int, tuple[str, int]], after: Mapping[int, tuple[str, int]]) -> None:
    """`before` — зі знімка. Таблиці й чанки, яких у ньому немає, — не зміна: у дамп вони не потрапляють."""
    changed = sorted(name for oid, (name, file) in before.items() if oid not in after or after[oid][1] != file)
    if changed:
        raise BackupError(
            "snapshot_changed", EXIT_DUMP_FAILED, f"перезаписано чи видалено: {', '.join(changed)}"[:1000]
        )


async def _describe_snapshot(settings: Settings, snapshot_id: str) -> tuple[SnapshotInfo, dict[int, tuple[str, int]]]:
    """Опис знімка для маніфесту і файли таблиць, які він бачить."""
    conn = await connect(settings, settings.postgres_db, lock_timeout_ms=SNAPSHOT_LOCK_TIMEOUT_MS)
    try:
        with _snapshot_errors():
            transaction = conn.transaction(isolation="repeatable_read", readonly=True)
            await transaction.start()
            # Перша інструкція транзакції; id перевірено регулярним виразом (параметром його не передати).
            await conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
            has_alembic = await conn.fetchval("SELECT to_regclass('public.alembic_version') IS NOT NULL")
            revision = await conn.fetchval("SELECT version_num FROM alembic_version") if has_alembic else None
            info = SnapshotInfo(
                snapshot_id=snapshot_id,
                pg_version=str(await conn.fetchval("SHOW server_version")),
                timescaledb_version=str(await conn.fetchval(_TIMESCALEDB_VERSION_SQL)),
                alembic_revision=None if revision is None else str(revision),
                row_counts=await row_counts(conn),
                database_size_bytes=int(await conn.fetchval("SELECT pg_database_size(current_database())")),
                models=await fetch_model_rows(conn),
            )
            files = await _table_files(conn)
            # Явно, а не закриттям: блокування таблиць мають зникнути до старту `pg_dump`.
            await transaction.rollback()
            return info, files
    finally:
        await conn.close()


# ------------------------------------------------------------------------------------------------ pg_dump / pg_restore


class PgTools(Protocol):
    """Утиліти PostgreSQL тієї самої версії, що й сервер. Прод — у контейнері (`DockerPgTools`)."""

    async def dump(self, *, database: str, user: str, snapshot_id: str, out: IO[bytes]) -> None: ...

    async def restore(self, *, database: str, user: str, source: Path) -> None: ...


class DockerPgTools:
    """`docker compose exec -T timescaledb pg_dump|pg_restore`: дані йдуть через stdout/stdin, без файлів у контейнері.
    Аргументи — списком, без оболонки; локальне з'єднання в контейнері — через сокет, без пароля."""

    def __init__(
        self,
        *,
        compose_file: Path = COMPOSE_FILE,
        service: str = COMPOSE_SERVICE,
        dump_timeout_s: float = DUMP_TIMEOUT_S,
        restore_timeout_s: float = RESTORE_TIMEOUT_S,
    ) -> None:
        self._compose_file = compose_file
        self._service = service
        self._dump_timeout_s = dump_timeout_s
        self._restore_timeout_s = restore_timeout_s

    def _exec(self, *args: str) -> list[str]:
        docker = shutil.which("docker")
        if docker is None:
            raise BackupError("docker_not_found", EXIT_DUMP_FAILED, "docker немає в PATH")
        return [docker, "compose", "-f", str(self._compose_file), "exec", "-T", self._service, *args]

    async def dump(self, *, database: str, user: str, snapshot_id: str, out: IO[bytes]) -> None:
        argv = self._exec(
            "pg_dump",
            "--format=custom",
            "--no-password",
            f"--snapshot={snapshot_id}",
            f"--lock-wait-timeout={DUMP_LOCK_WAIT_TIMEOUT}",
            "-U",
            user,
            "-d",
            database,
        )
        await _run(argv, stdin=None, stdout=out, timeout_s=self._dump_timeout_s, reason="pg_dump_failed")

    async def restore(self, *, database: str, user: str, source: Path) -> None:
        argv = self._exec("pg_restore", "--exit-on-error", "--no-password", "-U", user, "-d", database)
        with source.open("rb") as handle:
            await _run(argv, stdin=handle, stdout=None, timeout_s=self._restore_timeout_s, reason="pg_restore_failed")


async def _run(
    argv: Sequence[str], *, stdin: IO[bytes] | None, stdout: IO[bytes] | None, timeout_s: float, reason: str
) -> None:
    exit_code = EXIT_DUMP_FAILED if reason == "pg_dump_failed" else EXIT_VERIFY_FAILED
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdin=stdin if stdin is not None else asyncio.subprocess.DEVNULL,
        stdout=stdout if stdout is not None else asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(timeout_s):
            _, stderr = await process.communicate()
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
        await process.wait()
        raise BackupError(reason, exit_code, f"тайм-аут {timeout_s:.0f} с") from None
    tail = stderr.decode("utf-8", errors="replace")[-_STDERR_TAIL:].strip()
    if process.returncode != 0:
        raise BackupError(reason, exit_code, f"код {process.returncode}: {tail}")
    if tail:
        # pg_dump TimescaleDB завжди попереджає про циклічні FK каталогу `continuous_agg` — це очікувано.
        _LOG.info("backup_tool_stderr", tool=argv[7] if len(argv) > 7 else argv[0], stderr=tail)


# ---------------------------------------------------------------------------------------------------- dump


@dataclass(frozen=True, slots=True)
class DumpResult:
    """`models_error` — дамп БД збережено, а `models/` — ні. `rotation_error` — старі копії не прибрано (диск зник або
    лише для читання). `models_incomplete` — моделі `APPROVED`, для яких архів не має придатних файлів:
    `{версія: код}`."""

    entry: BackupEntry
    removed: list[str]
    same_disk: bool
    shrunk: dict[str, tuple[int, int]] = field(default_factory=dict)
    models_error: BackupError | None = None
    models_incomplete: dict[str, str] = field(default_factory=dict)
    rotation_error: BackupError | None = None

    @property
    def errors(self) -> list[BackupError]:
        return [error for error in (self.models_error, self.rotation_error) if error is not None]


DiskFree = Callable[[Path], int]


def _disk_free(path: Path) -> int:
    return shutil.disk_usage(path).free


async def run_dump(
    settings: Settings,
    tools: PgTools,
    *,
    snapshot: OpenSnapshot | None = None,
    disk_free: DiskFree | None = None,
) -> DumpResult:
    database = validate_db_name(settings.postgres_db)
    target = check_backup_dir(settings.backup_dir, database, allow_same_disk=settings.backup_allow_same_disk)
    if target.same_disk:
        _LOG.warning("backup_dir_same_disk", backup_dir=str(target.root), decision="0050")
    with backup_lock(target.path):
        stale = remove_partials(target.path)
        if stale:
            _LOG.warning("backup_partials_removed", files=stale)
        created_ms = now_ms()
        previous = not_from_future(list_backups(target.path, database), created_ms)
        stem = backup_stem(database, created_ms)
        dump_path = target.path / f"{stem}.dump"
        partial = target.path / f"{stem}.dump{_PARTIAL_SUFFIX}"
        manifest_path = target.path / f"{stem}.json"
        if dump_path.exists() or manifest_path.exists():
            raise BackupError("backup_name_taken", EXIT_DUMP_FAILED, stem)
        try:
            # Вихід зі знімка теж може відмовити: дамп із кодом 0, але вже не того, що описує маніфест.
            async with (snapshot or open_snapshot)(settings) as info:
                estimate = previous[0].manifest.size_bytes if previous else info.database_size_bytes
                free = (disk_free or _disk_free)(target.path)
                if free - estimate < MIN_FREE_AFTER_BYTES:
                    raise BackupError("backup_disk_full", EXIT_BACKUP_DIR, f"вільно {free} Б, потрібно ще {estimate} Б")
                fd = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as out:
                    await tools.dump(
                        database=database, user=settings.postgres_user, snapshot_id=info.snapshot_id, out=out
                    )
                    out.flush()
                    os.fsync(out.fileno())
        except BaseException:
            _discard(partial)
            raise
        size = partial.stat().st_size
        if size == 0:
            _discard(partial)
            raise BackupError("pg_dump_failed", EXIT_DUMP_FAILED, "порожній дамп")
        manifest = Manifest(
            database=database,
            created_ms=created_ms,
            dump_file=dump_path.name,
            size_bytes=size,
            sha256=sha256_file(partial),
            pg_version=info.pg_version,
            timescaledb_version=info.timescaledb_version,
            alembic_revision=info.alembic_revision,
            row_counts=dict(info.row_counts),
        )
        partial.replace(dump_path)
        # Дамп стає завершеною копією ще до архіву `models/`: вимкнення комп'ютера далі його вже не губить.
        _write_private(manifest_path, manifest.to_json())
        _fsync_dir(target.path)
        entry = BackupEntry(manifest=manifest, dump_path=dump_path, manifest_path=manifest_path)
        shrunk = _shrunk(previous[0].manifest if previous else None, manifest)
        models_error: BackupError | None = None
        incomplete: dict[str, str] = {}
        try:
            entry, incomplete = _add_models(entry, info.models, disk_free=disk_free or _disk_free)
        except BackupError as exc:
            models_error = exc
        # І після збою архіву: інакше щоденні дампи заповнили б диск. Повні копії він не витісняє (`rotate`).
        removed: list[str] = []
        rotation_error: BackupError | None = None
        try:
            removed = rotate(target.path, database, keep_ms=created_ms)
        except OSError as exc:
            rotation_error = BackupError("rotation_failed", EXIT_DUMP_FAILED, type(exc).__name__)
    # Після збою ротації диск міг зникнути разом із новою копією, тож позначки немає й тоді.
    if entry.complete and rotation_error is None and dump_path.name not in removed:
        try:
            write_mark(settings, created_ms)
        except OSError as exc:
            # Копія є; торговий процес лише попередить зайвий раз.
            _LOG.error("backup_mark_write_failed", error_type=type(exc).__name__)
    models = entry.manifest.models
    _LOG.info(
        "backup_created",
        file=dump_path.name,
        size_bytes=size,
        models_file=None if models is None else models.file,
        model_count=None if models is None else models.model_count,
        tables=len(manifest.row_counts),
        candles=manifest.row_counts.get("public.candles"),
        orders=manifest.row_counts.get("public.orders"),
        removed=removed,
    )
    if shrunk:
        _LOG.warning("backup_rows_decreased", tables={k: {"before": a, "now": b} for k, (a, b) in shrunk.items()})
    if incomplete:
        _LOG.warning("backup_models_incomplete", models=incomplete)
    _warn_models_elsewhere(info.models)
    return DumpResult(
        entry=entry,
        removed=removed,
        same_disk=target.same_disk,
        shrunk=shrunk,
        models_error=models_error,
        models_incomplete=incomplete,
        rotation_error=rotation_error,
    )


def _warn_models_elsewhere(rows: Sequence[ModelRow]) -> None:
    """Бот читає файли з теки, записаної в рядку БД, а копія робиться з `MODELS_DIR`: якщо це різні теки, після
    відновлення файли треба розпакувати в записану (`docs/runbooks/backup-restore.md`)."""
    elsewhere = models_elsewhere(MODELS_DIR, rows)
    if elsewhere:
        _LOG.warning(
            "backup_models_elsewhere",
            models_dir=str(MODELS_DIR),
            count=len(elsewhere),
            models=dict(list(elsewhere.items())[:_STATUS_LIST_LIMIT]),
        )


def _add_models(
    entry: BackupEntry, rows: Sequence[ModelRow], *, disk_free: DiskFree
) -> tuple[BackupEntry, dict[str, str]]:
    """Архів `models/` до готового дампу і маніфест уже з ним. Будь-який збій — `BackupError`, дамп лишається.

    Архів робиться після знімка БД, а файли моделі пишуться до її рядка, тож моделі знімка в архів потрапляють. Модель
    `APPROVED` з іншого worktree (своя `models/`, спільна БД) сюди не потрапить — це видно одразу, а не під час
    місячної перевірки.
    """
    archive = entry.dump_path.with_suffix(_MODELS_SUFFIX)
    partial = archive.with_name(archive.name + _PARTIAL_SUFFIX)
    try:
        try:
            scan = scan_models(MODELS_DIR)
            if scan.skipped:
                _LOG.warning("backup_models_skipped", files=scan.skipped[:_STATUS_LIST_LIMIT])
            # Нестиснений розмір — оцінка зверху. Диск БД може бути той самий (рішення 0050), заповнити його не можна.
            free = disk_free(archive.parent)
            if free - scan.total_bytes < MIN_FREE_AFTER_BYTES:
                raise ModelsError("models_disk_full", f"вільно {free} Б, потрібно ще {scan.total_bytes} Б")
            stats = write_archive(scan, partial)
            if stats.vanished:
                _LOG.warning("backup_models_vanished", files=stats.vanished[:_STATUS_LIST_LIMIT])
            incomplete = check_archive(partial, [row for row in rows if row.status == STATUS_APPROVED])
            models = ModelsArchive(
                file=archive.name,
                size_bytes=partial.stat().st_size,
                sha256=sha256_file(partial),
                model_count=stats.model_count,
                approved_missing=len(incomplete),
            )
            partial.replace(archive)
            manifest = replace(entry.manifest, models=models)
            _write_private(entry.manifest_path, manifest.to_json())
            _fsync_dir(archive.parent)
        finally:
            _discard(partial)
    except ModelsError as exc:
        raise BackupError(exc.reason, EXIT_DUMP_FAILED, exc.detail) from None
    except (OSError, tarfile.TarError) as exc:
        raise BackupError("models_copy_failed", EXIT_DUMP_FAILED, type(exc).__name__) from None
    return replace(entry, manifest=manifest, models_path=archive), incomplete


def _shrunk(previous: Manifest | None, current: Manifest) -> dict[str, tuple[int, int]]:
    if previous is None:
        return {}
    result: dict[str, tuple[int, int]] = {}
    for table in WATCHED_TABLES:
        before = previous.row_counts.get(table)
        now = current.row_counts.get(table)
        if before is not None and now is not None and now < before:
            result[table] = (before, now)
    return result


# ---------------------------------------------------------------------------------------------------- verify


@dataclass(frozen=True, slots=True)
class VerifyResult:
    entry: BackupEntry
    restored_counts: Mapping[str, int]
    duration_ms: int
    model_count: int | None = None  # скільки моделей в архіві `models/`; `None` — архіву в копії немає


def restore_check_name(database: str) -> str:
    """Тимчасова БД перевірки. Ніколи не збігається з робочою чи тестовою (`*_test*`)."""
    name = validate_db_name(database) + RESTORE_CHECK_SUFFIX
    if TEST_DB_SUFFIX in database:
        raise BackupError("database_name_unsupported", EXIT_CONFIG_INVALID, "перевірка лише для робочої БД")
    return name


async def run_verify(
    settings: Settings,
    tools: PgTools,
    *,
    file: Path | None = None,
    restore_name: str | None = None,
) -> VerifyResult:
    """`restore_name` — лише для тестів (тимчасова БД з іменем тестового прогону)."""
    database = validate_db_name(settings.postgres_db)
    target = check_backup_dir(
        settings.backup_dir, database, allow_same_disk=settings.backup_allow_same_disk, create=False
    )
    if not target.path.is_dir():
        raise BackupError("no_backup", EXIT_NO_BACKUP, str(target.path))
    scratch = restore_name if restore_name is not None else restore_check_name(database)
    validate_db_name(scratch)
    if scratch == database:
        raise BackupError("restore_target_is_live", EXIT_CONFIG_INVALID)
    with backup_lock(target.path):
        entry = _pick(target.path, database, file)
        actual = await asyncio.to_thread(sha256_file, entry.dump_path)
        if actual != entry.manifest.sha256:
            raise BackupError("backup_checksum_mismatch", EXIT_VERIFY_FAILED, entry.dump_path.name)
        await _check_models_file(entry)
        started = monotonic_ms()
        admin = await connect(settings, "postgres")
        try:
            await _drop(admin, scratch)
            await admin.execute(f"CREATE DATABASE {quote_ident(scratch)}")
            await admin.execute(f"REVOKE CONNECT ON DATABASE {quote_ident(scratch)} FROM PUBLIC")
            try:
                restored, rows = await _restore_into(settings, tools, entry, scratch)
            finally:
                await _drop(admin, scratch)
        finally:
            await admin.close()
        problems = await _model_problems(entry, rows)
    duration_ms = monotonic_ms() - started
    expected = dict(entry.manifest.row_counts)
    if restored != expected:
        diff = {
            table: {"backup": expected.get(table), "restored": restored.get(table)}
            for table in sorted(set(expected) | set(restored))
            if expected.get(table) != restored.get(table)
        }
        raise BackupError("row_count_mismatch", EXIT_VERIFY_FAILED, json.dumps(diff, ensure_ascii=False)[:1000])
    _warn_models_elsewhere(rows)
    _report_model_problems(entry, rows, problems)
    models = entry.manifest.models
    _LOG.info(
        "restore_verified",
        file=entry.dump_path.name,
        model_count=None if models is None else models.model_count,
        tables=len(restored),
        candles=restored.get("public.candles"),
        orders=restored.get("public.orders"),
        duration_ms=duration_ms,
    )
    return VerifyResult(
        entry=entry,
        restored_counts=restored,
        duration_ms=duration_ms,
        model_count=None if models is None else models.model_count,
    )


async def _check_models_file(entry: BackupEntry) -> None:
    """Архів, названий у маніфесті, на місці й не змінився. До відновлення БД: воно довге."""
    recorded = entry.manifest.models
    if recorded is None:
        return
    if entry.models_path is None:
        raise BackupError("models_archive_missing", EXIT_VERIFY_FAILED, recorded.file)
    if await asyncio.to_thread(sha256_file, entry.models_path) != recorded.sha256:
        raise BackupError("models_checksum_mismatch", EXIT_VERIFY_FAILED, recorded.file)


async def _model_problems(entry: BackupEntry, rows: Sequence[ModelRow]) -> dict[str, str]:
    if entry.models_path is None:
        return {row.version: "models_not_copied" for row in rows}
    try:
        return await asyncio.to_thread(check_archive, entry.models_path, rows)
    except ModelsError as exc:
        raise BackupError(exc.reason, EXIT_VERIFY_FAILED, exc.detail) from None


def _report_model_problems(entry: BackupEntry, rows: Sequence[ModelRow], problems: Mapping[str, str]) -> None:
    """Без файлів `APPROVED` копія бота не відновить — відмова. Решта — одне зведене попередження: файли таких моделей
    часто лежать у `models/` іншого worktree. Копія, старша за T5.21, архіву не має за побудовою — теж попередження."""
    if not entry.manifest.models_recorded:
        _LOG.warning("backup_models_not_in_copy", file=entry.dump_path.name, models=len(rows))
        return
    approved = {row.version: problems[row.version] for row in rows if _is_approved_problem(row, problems)}
    if approved:
        raise BackupError("models_incomplete", EXIT_VERIFY_FAILED, json.dumps(approved, ensure_ascii=False)[:1000])
    if problems or entry.models_path is None:
        _LOG.warning(
            "backup_models_incomplete",
            file=entry.dump_path.name,
            archive=entry.models_path is not None,
            count=len(problems),
            models=dict(list(problems.items())[:_STATUS_LIST_LIMIT]),
        )


def _is_approved_problem(row: ModelRow, problems: Mapping[str, str]) -> bool:
    return row.status == STATUS_APPROVED and row.version in problems


def _pick(directory: Path, database: str, file: Path | None) -> BackupEntry:
    """Без `--file` — найновіша копія, час якої не в майбутньому: інакше одна хибно датована копія роками
    перевірялася б замість справжніх."""
    entries = list_backups(directory, database)
    if file is None:
        usable = not_from_future(entries, now_ms())
        if not usable:
            detail = f"{directory}: усі копії ({len(entries)}) датовано майбутнім" if entries else str(directory)
            raise BackupError("no_backup", EXIT_NO_BACKUP, detail)
        return usable[0]
    wanted = file.resolve()
    for entry in entries:
        if entry.dump_path.resolve() == wanted or entry.manifest_path.resolve() == wanted:
            return entry
    raise BackupError("no_backup", EXIT_NO_BACKUP, f"{file} — не завершена копія цієї БД")


async def _drop(admin: asyncpg.Connection, name: str) -> None:
    await admin.execute(f"DROP DATABASE IF EXISTS {quote_ident(name)} WITH (FORCE)")


async def _restore_into(
    settings: Settings, tools: PgTools, entry: BackupEntry, scratch: str
) -> tuple[dict[str, int], tuple[ModelRow, ...]]:
    conn = await connect(settings, scratch)
    try:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
        installed = await conn.fetchval(_TIMESCALEDB_VERSION_SQL)
        if installed != entry.manifest.timescaledb_version:
            raise BackupError(
                "timescaledb_version_mismatch",
                EXIT_VERIFY_FAILED,
                f"копія {entry.manifest.timescaledb_version}, сервер {installed}",
            )
        await conn.execute("SELECT timescaledb_pre_restore()")
    finally:
        await conn.close()
    await tools.restore(database=scratch, user=settings.postgres_user, source=entry.dump_path)
    conn = await connect(settings, scratch)
    try:
        # Саме до `post_restore`, окремою закоміченою інструкцією: він дозволяє фонові воркери, а стиснення, що вже
        # стартувало, `alter_job` не зупиняє. Підрахунок поруч зі стисненням зрідка бачить чанк порожнім (T5.22).
        await conn.execute(
            "SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs WHERE job_id >= 1000"
        )
        await conn.execute("SELECT timescaledb_post_restore()")
        await _check_app_role(conn, entry)
        return await row_counts(conn), await fetch_model_rows(conn)
    finally:
        await conn.close()


async def _check_app_role(conn: asyncpg.Connection, entry: BackupEntry) -> None:
    """Права `ctb_app` відновлюються з дампу: після аварії бот має писати ордери, але не журнали (рішення 0069).

    Копія, старша за міграцію 0023, цих прав ще не містить — їх дасть `alembic upgrade head` після відновлення. Права
    рівня БД (`DATABASE_LEVEL_PROBLEMS`) дамп не містить за задумом: після відновлення їх ставить 02-app-role.sh.
    """
    revision = entry.manifest.alembic_revision
    if revision is None or revision < APP_ROLE_REVISION:
        _LOG.warning("restore_app_role_not_in_backup", file=entry.dump_path.name, alembic_revision=revision)
        return
    rows = await conn.fetch(ROLE_PROBLEMS_SQL, APP_DB_ROLE)
    problems = [f"{row[0]}:{row[1]}" for row in rows if row[0] not in DATABASE_LEVEL_PROBLEMS]
    if problems:
        raise BackupError("app_role_rights_wrong", EXIT_VERIFY_FAILED, ", ".join(problems)[:1000])


# ---------------------------------------------------------------------------------------------------- status


@dataclass(frozen=True, slots=True)
class StatusResult:
    """`newest_age_ms` — вік найновішої **повної** копії (`BackupEntry.complete`), час якої не в майбутньому.
    `approved_missing` — скільком моделям `APPROVED` бракує файлів у найновішій копії взагалі. Більше нуля — теж
    `stale`: `dump` завершується з кодом 0, тож інакше про нестачу до наступної перевірки не сказав би ніхто."""

    count: int
    newest_age_ms: int | None
    total_bytes: int
    free_bytes: int
    stale: bool
    approved_missing: int = 0


def _entry_bytes(entry: BackupEntry) -> int:
    models = entry.manifest.models
    return entry.manifest.size_bytes + (models.size_bytes if models is not None and entry.models_path else 0)


def run_status(settings: Settings, *, disk_free: DiskFree | None = None) -> StatusResult:
    database = validate_db_name(settings.postgres_db)
    target = check_backup_dir(
        settings.backup_dir, database, allow_same_disk=settings.backup_allow_same_disk, create=False
    )
    entries = list_backups(target.path, database) if target.path.is_dir() else []
    now = now_ms()
    dated = not_from_future(entries, now)
    newest = next((entry for entry in dated if entry.complete), None)
    newest_age = None if newest is None else now - newest.created_ms
    approved_missing = dated[0].approved_missing if dated else 0
    result = StatusResult(
        count=len(entries),
        newest_age_ms=newest_age,
        total_bytes=sum(_entry_bytes(entry) for entry in entries),
        free_bytes=(disk_free or _disk_free)(target.root),
        stale=newest is None or approved_missing > 0 or age_problem(newest.created_ms, now) is not None,
        approved_missing=approved_missing,
    )
    log = _LOG.warning if result.stale else _LOG.info
    log(
        "backup_status",
        backup_dir=str(target.path),
        same_disk=target.same_disk,
        count=result.count,
        incomplete=sum(not entry.complete for entry in entries),
        approved_missing=approved_missing,
        from_future=len(entries) - len(dated),
        newest=None if newest is None else newest.dump_path.name,
        newest_age_h=None if newest_age is None else round(newest_age / 3_600_000, 1),
        total_mb=round(result.total_bytes / 1024**2, 1),
        free_gb=round(result.free_bytes / 1024**3, 1),
        files=[entry.dump_path.name for entry in entries[:_STATUS_LIST_LIMIT]],
    )
    return result


# ---------------------------------------------------------------------------------------------------- Telegram


class AlertClient(Protocol):
    async def send_message(self, text: str) -> int: ...

    async def aclose(self) -> None: ...


AlertFactory = Callable[[Settings], AlertClient | None]


def _telegram(settings: Settings) -> AlertClient | None:
    if settings.telegram_bot_token is None or settings.telegram_chat_id is None:
        return None
    return TelegramClient(token=settings.telegram_bot_token, chat_id=settings.telegram_chat_id)


async def send_alert(settings: Settings, text: str, *, factory: AlertFactory = _telegram) -> None:
    """Одне повідомлення без повторів; збій доставки — лише лог (код виходу не змінює)."""
    client = factory(settings)
    if client is None:
        _LOG.info("backup_alert_skipped", reason="telegram_not_configured")
        return
    try:
        await client.send_message(text)
    except TelegramError as exc:
        _LOG.error("backup_alert_not_delivered", error_type=type(exc).__name__)
    finally:
        await client.aclose()


def _failure_text(command: str, error: BackupError) -> str:
    what = "Резервна копія БД не вдалась" if command == COMMAND_DUMP else "Перевірка відновлення БД не пройшла"
    detail = f"\n{error.detail[:500]}" if error.detail else ""
    return f"⚠️ {what}: {error.reason}{detail}\nЛоги: logs/backup/"


def _dump_text(result: DumpResult) -> str | None:
    """Одне повідомлення про все, на що треба глянути після збереженого дампу; `None` — усе гаразд."""
    parts: list[str] = []
    error = result.models_error
    if error is not None:
        detail = f" ({error.detail[:500]})" if error.detail else ""
        parts.append(f"⚠️ Дамп БД збережено, models/ — ні: {error.reason}{detail}\nЛоги: logs/backup/")
    if result.rotation_error is not None:
        error = result.rotation_error
        parts.append(f"⚠️ Старі копії не прибрано: {error.reason} ({error.detail}). Перевірте диск копій")
    if result.shrunk:
        lines = ", ".join(f"{table}: {a} → {b}" for table, (a, b) in result.shrunk.items())
        parts.append(f"⚠️ Резервна копія БД: менше рядків, ніж у попередній ({lines})")
    if result.models_incomplete:
        lines = ", ".join(f"{version}: {code}" for version, code in result.models_incomplete.items())
        parts.append(f"⚠️ У models/ цього комп'ютера бракує файлів моделі APPROVED ({lines[:500]})")
    return "\n".join(parts) or None


# ---------------------------------------------------------------------------------------------------- CLI

_IO_EXIT_CODES: Final = {
    COMMAND_DUMP: EXIT_DUMP_FAILED,
    COMMAND_VERIFY: EXIT_VERIFY_FAILED,
    COMMAND_STATUS: EXIT_BACKUP_DIR,
}


@contextlib.contextmanager
def _io_errors(command: str) -> Iterator[None]:
    """Диск копій може зникнути посеред будь-якого кроку: така помилка теж має код із переліку й сповіщення."""
    try:
        yield
    except OSError as exc:
        raise BackupError("backup_io_failed", _IO_EXIT_CODES[command], type(exc).__name__) from None


async def run(
    settings: Settings,
    command: str,
    *,
    file: Path | None = None,
    tools: PgTools | None = None,
    alerts: AlertFactory = _telegram,
) -> int:
    pg = tools if tools is not None else DockerPgTools()
    try:
        if command == COMMAND_DUMP:
            with _io_errors(command):
                dump = await run_dump(settings, pg)
            for error in dump.errors:
                event = "backup_models_failed" if error is dump.models_error else "backup_rotation_failed"
                _LOG.error(event, reason=error.reason, detail=error.detail[:_STDERR_TAIL])
            text = _dump_text(dump)
            if text is not None:
                await send_alert(settings, text, factory=alerts)
            return dump.errors[0].exit_code if dump.errors else EXIT_OK
        if command == COMMAND_VERIFY:
            with _io_errors(command):
                verified = await run_verify(settings, pg, file=file)
            counts = verified.restored_counts
            count = verified.model_count
            await send_alert(
                settings,
                f"✅ Перевірка відновлення БД пройшла: {verified.entry.dump_path.name}, "
                f"свічок {counts.get('public.candles')}, ордерів {counts.get('public.orders')}, "
                + ("models/ у копії немає" if count is None else f"моделей у models/ {count}"),
                factory=alerts,
            )
            return EXIT_OK
        with _io_errors(command):
            status = run_status(settings)
        return EXIT_STALE if status.stale else EXIT_OK
    except BackupError as exc:
        _LOG.error("backup_failed", command=command, reason=exc.reason, detail=exc.detail[:_STDERR_TAIL])
        if command in (COMMAND_DUMP, COMMAND_VERIFY):
            await send_alert(settings, _failure_text(command, exc), factory=alerts)
        return exc.exit_code


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.jobs.backup`."""
    args = _parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="backup")
    try:
        file = Path(args.file).expanduser() if getattr(args, "file", None) else None
        return asyncio.run(run(settings, args.command, file=file))
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.jobs.backup",
        description="Резервні копії БД (pg_dump) і перевірка відновлення (ТЗ §12.2).",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(COMMAND_DUMP, help="зробити копію і ротацію (7 щоденних + 4 тижневі)")
    verify = commands.add_parser(COMMAND_VERIFY, help="відновити копію в тимчасову БД і звірити кількості рядків")
    verify.add_argument("--file", help="дамп або маніфест; за замовчуванням — найновіша копія")
    commands.add_parser(COMMAND_STATUS, help="кількість і вік копій, місце на диску")
    return parser.parse_args(argv)


if __name__ == "__main__":
    raise SystemExit(main())
