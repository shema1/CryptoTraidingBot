"""Справжні `pg_dump` → `pg_restore` у контейнері TimescaleDB (T5.9, ТЗ §12.2).

Кожен тест створює власну БД-джерело `<тестова БД>_bksrc` (схема — `alembic upgrade head`, рядки комітяться: `pg_dump`
бачить лише закомічене) і прибирає її, а також тимчасову БД перевірки, навіть після падіння.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from decimal import Decimal
from pathlib import Path
from typing import IO, Any

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy import insert, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from structlog.testing import capture_logs

from app.core.config import Settings
from app.data.models import Candle
from app.jobs import backup
from app.jobs.backup import EXIT_DUMP_FAILED, EXIT_VERIFY_FAILED, BackupError, DockerPgTools
from app.ml.models import ModelArtifact
from tests.db.conftest import app_role_url
from tests.db.dbutil import make_engine, run_alembic
from tests.db.factories import T0, make_account, make_audit, make_order, model_values

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR_MS = 3_600_000
CANDLES = 50


async def _admin(url: URL) -> asyncpg.Connection:
    return await asyncpg.connect(
        host=url.host, port=url.port, user=url.username, password=url.password, database="postgres"
    )


async def _drop(url: URL, *names: str) -> None:
    conn = await _admin(url)
    try:
        for name in names:
            await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await conn.close()


async def _exists(url: URL, name: str) -> bool:
    conn = await _admin(url)
    try:
        return bool(await conn.fetchval("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", name))
    finally:
        await conn.close()


async def _insert_candles(url: URL, start: int, count: int) -> None:
    engine = make_engine(url)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                insert(Candle),
                [
                    {
                        "exchange": "bybit",
                        "symbol": "BTC/USDT:USDT",
                        "timeframe": "1h",
                        "open_time_ms": T0 + (start + i) * HOUR_MS,
                        "open": Decimal("100"),
                        "high": Decimal("101"),
                        "low": Decimal("99"),
                        "close": Decimal("100.5"),
                        "volume": Decimal("10"),
                    }
                    for i in range(count)
                ],
            )
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def source(test_db_url: URL) -> AsyncIterator[URL]:
    assert test_db_url.database is not None
    name = f"{test_db_url.database}_bksrc"
    url = test_db_url.set(database=name)
    await _drop(test_db_url, name, f"{name}_rc")
    conn = await _admin(test_db_url)
    try:
        await conn.execute(f'CREATE DATABASE "{name}"')
    finally:
        await conn.close()
    try:
        ext = await asyncpg.connect(
            host=url.host, port=url.port, user=url.username, password=url.password, database=name
        )
        try:
            await ext.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
        finally:
            await ext.close()
        await run_alembic(url, "upgrade", "head")
        await _insert_candles(url, 0, CANDLES)
        engine = make_engine(url)
        try:
            async with engine.begin() as conn2:
                account = await make_account(conn2)
                for exchange_order_id in ("ex-1", "ex-2"):
                    await make_order(
                        conn2, account, "demo", None, origin="ORPHAN", state="OPEN", exchange_order_id=exchange_order_id
                    )
        finally:
            await engine.dispose()
        yield url
    finally:
        await _drop(test_db_url, name, f"{name}_rc")


def _settings(url: URL, root: Path) -> Settings:
    assert url.database is not None
    return Settings(
        backup_dir=root,
        backup_allow_same_disk=True,
        postgres_db=url.database,
        log_dir=root.parent / f"{root.name}-logs",
    )


@pytest.fixture(autouse=True)
def models(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Порожня `models/` тесту замість справжньої теки репозиторію."""
    path = tmp_path_factory.mktemp("models")
    monkeypatch.setattr(backup, "MODELS_DIR", path)
    return path


async def test_dump_then_restore_matches_exactly(source: URL, tmp_path: Path) -> None:
    assert source.database is not None
    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, DockerPgTools())
    counts = made.entry.manifest.row_counts
    assert counts["public.candles"] == CANDLES
    assert counts["public.orders"] == 2
    assert counts["public.alembic_version"] == 1
    assert made.entry.manifest.alembic_revision is not None
    # Чанки hypertable рахуються через саму таблицю, внутрішні схеми TimescaleDB у звірку не йдуть.
    assert not any(table.startswith("_timescaledb") for table in counts)

    scratch = f"{source.database}_rc"
    verified = await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert verified.restored_counts == counts
    assert not await _exists(source, scratch)


async def test_counts_come_from_the_dump_snapshot(source: URL, tmp_path: Path) -> None:
    """Рядки, закомічені після знімка, але до кінця `pg_dump`, не потрапляють ні в дамп, ні в маніфест."""
    real = DockerPgTools()

    class LateWriter:
        async def dump(self, *, database: str, user: str, snapshot_id: str, out: IO[bytes]) -> None:
            # Інший чанк: поки стиснення першого чекає кінця копії, INSERT у нього чекає теж (рішення 0080).
            await _insert_candles(source, NEXT_CHUNK, 7)
            await real.dump(database=database, user=user, snapshot_id=snapshot_id, out=out)

        async def restore(self, *, database: str, user: str, source: Path) -> None:
            await real.restore(database=database, user=user, source=source)

    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, LateWriter())
    assert made.entry.manifest.row_counts["public.candles"] == CANDLES
    assert source.database is not None
    verified = await backup.run_verify(settings, real, restore_name=f"{source.database}_rc")
    assert verified.restored_counts["public.candles"] == CANDLES


async def test_count_mismatch_fails_and_drops_the_scratch_db(source: URL, tmp_path: Path) -> None:
    assert source.database is not None
    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, DockerPgTools())
    payload = json.loads(made.entry.manifest_path.read_text(encoding="utf-8"))
    payload["row_counts"]["public.orders"] = 3
    made.entry.manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    scratch = f"{source.database}_rc"
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("row_count_mismatch", EXIT_VERIFY_FAILED)
    assert "public.orders" in excinfo.value.detail
    assert not await _exists(source, scratch)


async def test_failed_restore_drops_the_scratch_db(source: URL, tmp_path: Path) -> None:
    assert source.database is not None
    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, DockerPgTools())
    # Підмінений дамп з правильним sha256 у маніфесті: pg_restore відмовляє, тимчасова БД однаково зникає.
    made.entry.dump_path.write_bytes(b"not a dump" + uuid.uuid4().bytes)
    payload = json.loads(made.entry.manifest_path.read_text(encoding="utf-8"))
    payload["sha256"] = backup.sha256_file(made.entry.dump_path)
    payload["size_bytes"] = made.entry.dump_path.stat().st_size
    made.entry.manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    scratch = f"{source.database}_rc"
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert excinfo.value.reason == "pg_restore_failed"
    assert not await _exists(source, scratch)


def _before_role_check(monkeypatch: pytest.MonkeyPatch, scratch: URL, action: Callable[[URL], Awaitable[None]]) -> None:
    """Дія в уже відновленій тимчасовій БД, перед справжньою перевіркою прав (сама перевірка не підміняється)."""
    real = backup._check_app_role

    async def wrapped(conn: asyncpg.Connection, entry: backup.BackupEntry) -> None:
        await action(scratch)
        await real(conn, entry)

    monkeypatch.setattr(backup, "_check_app_role", wrapped)


async def test_the_app_role_keeps_its_rights_in_the_restored_copy(
    source: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Після аварії бот має писати ордери й свічки у відновлену БД, але не змінювати журнали (T0.14)."""
    assert source.database is not None
    settings = _settings(source, tmp_path)
    await backup.run_dump(settings, DockerPgTools())
    scratch = f"{source.database}_rc"
    checked: list[str] = []

    async def as_app(url: URL) -> None:
        # Тимчасова БД перевірки закрита для всіх, крім власника. У справжньому відновленні вхід дає 02-app-role.sh.
        admin = await _admin(source)
        try:
            await admin.execute(f'GRANT CONNECT ON DATABASE "{url.database}" TO ctb_app')
        finally:
            await admin.close()
        engine = make_engine(app_role_url(url))
        try:
            async with engine.connect() as conn:
                tx = await conn.begin()
                assert (await conn.execute(text("SELECT current_user"))).scalar_one() == "ctb_app"
                account = await make_account(conn)
                await make_order(conn, account, "demo", None, origin="ORPHAN", state="OPEN", exchange_order_id="ex-9")
                await conn.execute(text("UPDATE candles SET volume = volume + 1"))
                for statement in ("UPDATE audit_log SET reason = 'x'", "ALTER TABLE audit_log DISABLE TRIGGER ALL"):
                    with pytest.raises(DBAPIError, match=r"permission denied|must be owner"):
                        async with conn.begin_nested():
                            await conn.execute(text(statement))
                    checked.append(statement)
                await tx.rollback()  # `verify` далі звіряє кількість рядків
        finally:
            await engine.dispose()

    _before_role_check(monkeypatch, source.set(database=scratch), as_app)
    await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert len(checked) == 2


async def test_verify_fails_when_the_restored_app_role_has_extra_rights(
    source: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert source.database is not None
    settings = _settings(source, tmp_path)
    await backup.run_dump(settings, DockerPgTools())
    scratch = f"{source.database}_rc"

    async def loosen(url: URL) -> None:
        engine = make_engine(url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("GRANT DELETE ON audit_log TO ctb_app"))
        finally:
            await engine.dispose()

    _before_role_check(monkeypatch, source.set(database=scratch), loosen)
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("app_role_rights_wrong", EXIT_VERIFY_FAILED)
    assert "audit_log" in excinfo.value.detail
    assert not await _exists(source, scratch)


async def test_a_copy_older_than_the_role_is_verified_with_a_warning(source: URL, tmp_path: Path) -> None:
    """Копія на 0022 справна: прав ще немає, їх дасть `alembic upgrade head` після відновлення."""
    assert source.database is not None
    await run_alembic(source, "downgrade", "0022")
    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, DockerPgTools())
    assert made.entry.manifest.alembic_revision == "0022"
    with capture_logs() as logs:
        await backup.run_verify(settings, DockerPgTools(), restore_name=f"{source.database}_rc")
    assert [e["alembic_revision"] for e in logs if e["event"] == "restore_app_role_not_in_backup"] == ["0022"]


async def _add_rule_model(
    url: URL, models: Path, *, status: str, files: bool = True, directory: str | None = None
) -> str:
    """`rule_only`: файлів моделі й хешів немає, є лише `model_metadata.json` (так само, як у затвердженої)."""
    engine = make_engine(url)
    try:
        async with engine.begin() as conn:
            overrides: dict[str, Any] = {"label_type": "rule_only", "algorithm": "rule", "artifact_path": None}
            version = f"rule-{uuid.uuid4().hex[:8]}"
            recorded = str(models / version) if directory is None else directory
            overrides["metadata_json"] = {
                "label_type": "rule_only",
                "status": status,
                "seed": 7,
                "artifact_dir": recorded,
            }
            if status == "APPROVED":
                overrides["live_corridor"] = {"r": "1"}
                overrides["confirmed_audit_id"] = await make_audit(conn, "model.approve", target=version)
            await conn.execute(insert(ModelArtifact).values(model_values(version, status=status, **overrides)))
    finally:
        await engine.dispose()
    if files:
        (models / version).mkdir()
        content = json.dumps(overrides["metadata_json"])
        (models / version / "model_metadata.json").write_text(content, encoding="utf-8")
    return version


def _events(logs: list[Any], event: str) -> list[Any]:
    return [entry for entry in logs if entry["event"] == event]


async def test_verify_finds_the_files_of_the_approved_model(source: URL, tmp_path: Path, models: Path) -> None:
    assert source.database is not None
    await _add_rule_model(source, models, status="APPROVED")
    settings = _settings(source, tmp_path)
    with capture_logs() as logs:
        made = await backup.run_dump(settings, DockerPgTools())
        verified = await backup.run_verify(settings, DockerPgTools(), restore_name=f"{source.database}_rc")
    assert (made.models_error, made.models_incomplete) == (None, {})
    assert verified.model_count == 1
    assert not _events(logs, "backup_models_incomplete")
    assert not _events(logs, "backup_models_elsewhere")


async def test_verify_warns_when_the_bot_reads_the_model_from_elsewhere(
    source: URL, tmp_path: Path, models: Path
) -> None:
    """Файли в копії придатні, але бот шукатиме їх у теці, записаній у рядку БД."""
    assert source.database is not None
    version = await _add_rule_model(source, models, status="APPROVED", directory="/another/repo/models/x")
    settings = _settings(source, tmp_path)
    with capture_logs() as logs:
        await backup.run_dump(settings, DockerPgTools())
        await backup.run_verify(settings, DockerPgTools(), restore_name=f"{source.database}_rc")
    warnings = _events(logs, "backup_models_elsewhere")
    assert [entry["models"] for entry in warnings] == [{version: "/another/repo/models/x"}] * 2


async def test_verify_fails_without_the_files_of_the_approved_model(source: URL, tmp_path: Path, models: Path) -> None:
    """Модель зареєстровано з іншого worktree: `dump` попереджає одразу, `verify` такої копії не приймає."""
    assert source.database is not None
    version = await _add_rule_model(source, models, status="APPROVED", files=False)
    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, DockerPgTools())
    assert made.models_incomplete == {version: "metadata_missing"}
    scratch = f"{source.database}_rc"
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("models_incomplete", EXIT_VERIFY_FAILED)
    assert version in excinfo.value.detail
    assert not await _exists(source, scratch)


async def test_verify_rejects_changed_metadata_of_the_approved_model(source: URL, tmp_path: Path, models: Path) -> None:
    assert source.database is not None
    version = await _add_rule_model(source, models, status="APPROVED")
    (models / version / "model_metadata.json").write_text('{"label_type": "rule_only", "seed": 8}', encoding="utf-8")
    settings = _settings(source, tmp_path)
    await backup.run_dump(settings, DockerPgTools())
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(settings, DockerPgTools(), restore_name=f"{source.database}_rc")
    assert "metadata_mismatch" in excinfo.value.detail


async def test_copy_without_models_fails_only_for_an_approved_model(
    source: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_clock: Any
) -> None:
    """`models: null` (архів не вдався): копія без затверджених моделей придатна, із затвердженою — ні."""
    assert source.database is not None
    missing = tmp_path / "no-models"
    monkeypatch.setattr(backup, "MODELS_DIR", missing)
    await _add_rule_model(source, missing, status="TRAINED", files=False)
    settings = _settings(source, tmp_path)
    scratch = f"{source.database}_rc"
    made = await backup.run_dump(settings, DockerPgTools())
    assert made.models_error is not None
    with capture_logs() as logs:
        verified = await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert verified.model_count is None
    (warning,) = _events(logs, "backup_models_incomplete")
    assert (warning["archive"], warning["count"]) == (False, 1)

    await _add_rule_model(source, missing, status="APPROVED", files=False)
    fake_clock.advance(HOUR_MS)
    await backup.run_dump(settings, DockerPgTools())
    with pytest.raises(BackupError) as excinfo:
        await backup.run_verify(settings, DockerPgTools(), restore_name=scratch)
    assert excinfo.value.reason == "models_incomplete"


async def test_copy_made_before_models_were_archived_is_verified_with_a_warning(
    source: URL, tmp_path: Path, models: Path
) -> None:
    assert source.database is not None
    await _add_rule_model(source, models, status="APPROVED")
    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, DockerPgTools())
    payload = json.loads(made.entry.manifest_path.read_text(encoding="utf-8"))
    del payload["models"]
    made.entry.manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    with capture_logs() as logs:
        await backup.run_verify(settings, DockerPgTools(), restore_name=f"{source.database}_rc")
    assert len(_events(logs, "backup_models_not_in_copy")) == 1


async def test_snapshot_reports_versions_and_counts(source: URL, tmp_path: Path) -> None:
    settings = _settings(source, tmp_path)
    async with backup.open_snapshot(settings) as info:
        assert info.snapshot_id
        assert info.timescaledb_version.startswith("2.")
        assert info.pg_version.startswith("16")
        assert info.row_counts["public.candles"] == CANDLES
        assert info.database_size_bytes > 0
        # Поки триває дамп, з'єднання копії тримають лише `ROW SHARE` і лише на `candles` та її чанках (рішення 0080):
        # сильніше блокування чи інша таблиця зупинили б запис бота, а `ACCESS SHARE` від підрахунку пропустив би
        # стиснення до `ACCESS EXCLUSIVE`, за яким `pg_dump` висів би до тайм-ауту.
        conn = await _connect(source)
        try:
            held = await conn.fetch(
                "SELECT l.relation::regclass::text, l.mode FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE a.application_name = 'ctb-backup' AND l.locktype = 'relation' AND a.datname = $1",
                source.database,
            )
            chunks = await conn.fetch("SELECT c::text FROM show_chunks('candles') c")
        finally:
            await conn.close()
        assert len(chunks) == 1
        expected = [("candles", "RowShareLock"), *((row[0], "RowShareLock") for row in chunks)]
        assert sorted((row[0], row[1]) for row in held) == sorted(expected)


# --------------------------------------------------------- стиснення й перезапис таблиць під час копії (T5.22)

# Чанк `candles` — 7 діб; рядки поза першим тижнем лягають в інший чанк, ніж рядки фікстури.
NEXT_CHUNK = 10 * 7 * 24
FIRST_WEEK_END = T0 + 7 * 24 * HOUR_MS


async def _connect(url: URL) -> asyncpg.Connection:
    return await asyncpg.connect(
        host=url.host, port=url.port, user=url.username, password=url.password, database=url.database
    )


async def _compress(url: URL) -> None:
    """Те саме, що робить фонове завдання: стиснути перший чанк `candles`."""
    conn = await _connect(url)
    try:
        await conn.execute(
            "SELECT compress_chunk(c, true) FROM show_chunks('candles', older_than => $1::bigint) c", FIRST_WEEK_END
        )
    finally:
        await conn.close()


async def _plain_chunk_without_jobs(url: URL) -> None:
    """Справжнє фонове завдання могло стиснути чанк раніше за тест: тоді `_compress` нічого не чекала б."""
    conn = await _connect(url)
    try:
        await conn.execute(
            "SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs WHERE job_id >= 1000"
        )
        await conn.execute("SELECT decompress_chunk(c, true) FROM show_chunks('candles') c")
    finally:
        await conn.close()


async def _done_or_blocked(url: URL, task: asyncio.Task[Any], query_part: str) -> bool:
    """Чекає, доки задача закінчиться (`False`) або стане в чергу за блокуванням (`True`)."""
    conn = await _connect(url)
    try:
        async with asyncio.timeout(20):
            while not task.done():
                if await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                    "AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' AND position($1 in query) > 0)",
                    query_part,
                ):
                    return True
                await asyncio.sleep(0.02)
        return False
    finally:
        await conn.close()


class _HookedTools(DockerPgTools):
    """Справжні утиліти; `before`/`after` виконуються між знімком і `pg_dump` та після нього."""

    def __init__(
        self,
        before: Callable[[], Awaitable[None]] | None = None,
        after: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__()
        self._before = before
        self._after = after

    async def dump(self, *, database: str, user: str, snapshot_id: str, out: IO[bytes]) -> None:
        if self._before is not None:
            await self._before()
        await super().dump(database=database, user=user, snapshot_id=snapshot_id, out=out)
        if self._after is not None:
            await self._after()


def _copy_files(source: URL, root: Path) -> list[str]:
    assert source.database is not None
    directory = root / source.database
    return sorted(path.name for path in directory.iterdir() if path.name != ".lock")


async def _restored_candles(settings: Settings, source: URL) -> int:
    verified = await backup.run_verify(settings, DockerPgTools(), restore_name=f"{source.database}_rc")
    return verified.restored_counts["public.candles"]


async def test_compression_during_the_dump_loses_no_rows(source: URL, tmp_path: Path) -> None:
    """Стиснення між знімком і `pg_dump` очищає чанк через TRUNCATE: старий знімок бачив би 0 рядків, а маніфест — 50.

    Поки стиснення чекає кінця копії, свічки поточного й нового чанка пишуться, а читання йде.
    """
    await _plain_chunk_without_jobs(source)
    await _insert_candles(source, NEXT_CHUNK, 1)  # «поточний» чанк
    tasks: list[asyncio.Task[None]] = []
    blocked: list[bool] = []

    async def compress_and_trade() -> None:
        tasks.append(asyncio.create_task(_compress(source)))
        blocked.append(await _done_or_blocked(source, tasks[0], "compress_chunk"))
        async with asyncio.timeout(5):
            await _insert_candles(source, NEXT_CHUNK + 1, 1)
            await _insert_candles(source, 2 * NEXT_CHUNK, 1)  # новий чанк
            conn = await _connect(source)
            try:
                assert await conn.fetchval("SELECT count(*) FROM candles") == CANDLES + 3
            finally:
                await conn.close()

    settings = _settings(source, tmp_path)
    try:
        made = await backup.run_dump(settings, _HookedTools(before=compress_and_trade))
    finally:
        await asyncio.gather(*tasks)
    assert made.entry.manifest.row_counts["public.candles"] == CANDLES + 1
    assert await _restored_candles(settings, source) == CANDLES + 1
    assert blocked == [True]


async def test_compression_already_running_is_waited_for_before_the_snapshot(source: URL, tmp_path: Path) -> None:
    """Знімок експортується лише після кінця стиснення, що вже йшло: інакше він бачив би порожній чанк."""
    await _plain_chunk_without_jobs(source)
    busy = await _connect(source)
    transaction = busy.transaction()
    await transaction.start()
    await busy.execute("SELECT compress_chunk(c) FROM show_chunks('candles') c")
    settings = _settings(source, tmp_path)
    copy = asyncio.create_task(backup.run_dump(settings, DockerPgTools()))
    try:
        assert await _done_or_blocked(source, copy, "candles")
        await transaction.commit()
        made = await copy
    finally:
        copy.cancel()
        await busy.close()
    assert made.entry.manifest.row_counts["public.candles"] == CANDLES
    assert await _restored_candles(settings, source) == CANDLES


async def test_busy_candles_fail_the_dump_instead_of_waiting(
    source: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Міграція тримає `candles`: копія здається за тайм-аутом, бо весь цей час за нею в черзі стояв би запис свічок."""
    assert backup.SNAPSHOT_LOCK_TIMEOUT_MS == 30_000
    assert backup.DUMP_LOCK_WAIT_TIMEOUT == "30s"
    monkeypatch.setattr(backup, "SNAPSHOT_LOCK_TIMEOUT_MS", 200)
    busy = await _connect(source)
    try:
        await busy.execute("BEGIN")
        await busy.execute("LOCK TABLE candles IN ACCESS EXCLUSIVE MODE")
        with pytest.raises(BackupError) as excinfo:
            async with asyncio.timeout(10):
                await backup.run_dump(_settings(source, tmp_path), DockerPgTools())
    finally:
        await busy.close()
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("snapshot_failed", EXIT_DUMP_FAILED)
    assert _copy_files(source, tmp_path) == []


async def _small_table(source: URL) -> asyncpg.Connection:
    conn = await _connect(source)
    await conn.execute("CREATE TABLE small (x integer NOT NULL)")
    await conn.execute("INSERT INTO small SELECT generate_series(1, 3)")
    return conn


async def test_table_rewritten_after_the_snapshot_fails_the_dump(
    source: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`ALTER COLUMN … TYPE` між знімком і підрахунком: 0 рядків і в маніфесті, і в дампі, тож `verify` пройшла б."""
    conn = await _small_table(source)
    real = backup._describe_snapshot

    async def rewritten(settings: Settings, snapshot_id: str) -> Any:
        await conn.execute("ALTER TABLE small ALTER COLUMN x TYPE bigint")
        described = await real(settings, snapshot_id)
        assert described[0].row_counts["public.small"] == 0  # саме той обман, який має зупинити копію
        return described

    monkeypatch.setattr(backup, "_describe_snapshot", rewritten)
    try:
        with pytest.raises(BackupError) as excinfo:
            await backup.run_dump(_settings(source, tmp_path), DockerPgTools())
    finally:
        await conn.close()
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("snapshot_changed", EXIT_DUMP_FAILED)
    assert "public.small" in excinfo.value.detail
    assert _copy_files(source, tmp_path) == []


async def test_table_dropped_after_the_dump_fails_it(source: URL, tmp_path: Path) -> None:
    conn = await _small_table(source)

    async def drop() -> None:
        await conn.execute("DROP TABLE small")

    try:
        with pytest.raises(BackupError) as excinfo:
            await backup.run_dump(_settings(source, tmp_path), _HookedTools(after=drop))
    finally:
        await conn.close()
    assert excinfo.value.reason == "snapshot_changed"
    assert _copy_files(source, tmp_path) == []


async def test_ordinary_writes_and_vacuum_do_not_fail_the_dump(source: URL, tmp_path: Path) -> None:
    """Те, що йде щодня: видалені рядки, VACUUM (його робить і autovacuum), новий чанк, нова таблиця."""
    conn = await _small_table(source)

    async def busy_day() -> None:
        await conn.execute("DELETE FROM small WHERE x = 3")
        await conn.execute("VACUUM (ANALYZE) small")
        await conn.execute("VACUUM (ANALYZE) candles")
        await _insert_candles(source, NEXT_CHUNK, 1)
        await conn.execute("CREATE TABLE later (x integer)")

    settings = _settings(source, tmp_path)
    try:
        made = await backup.run_dump(settings, _HookedTools(before=busy_day))
    finally:
        await conn.close()
    assert made.entry.manifest.row_counts["public.small"] == 3
    assert await _restored_candles(settings, source) == CANDLES


async def test_lost_exporter_fails_the_dump_even_when_pg_dump_succeeded(source: URL, tmp_path: Path) -> None:
    """Разом зі з'єднанням зникає блокування: між знімком і `LOCK TABLE` самого `pg_dump` чанк могло бути стиснено."""

    async def cut() -> None:
        conn = await _connect(source)
        try:
            killed = await conn.fetch(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() "
                "AND application_name = 'ctb-backup' AND state = 'idle in transaction'"
            )
        finally:
            await conn.close()
        assert [row[0] for row in killed] == [True]

    with pytest.raises(BackupError) as excinfo:
        await backup.run_dump(_settings(source, tmp_path), _HookedTools(after=cut))
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("snapshot_failed", EXIT_DUMP_FAILED)
    assert _copy_files(source, tmp_path) == []


async def test_dump_without_the_rows_of_a_chunk_is_rejected(source: URL, tmp_path: Path) -> None:
    """Саме така копія виходила до T5.22: маніфест каже 50, у дампі чанка немає. `verify` має її відхиляти."""
    settings = _settings(source, tmp_path)
    made = await backup.run_dump(settings, DockerPgTools())
    conn = await _connect(source)
    try:
        await conn.execute("SELECT drop_chunks('candles', older_than => $1::bigint)", FIRST_WEEK_END)
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            snapshot_id = str(await conn.fetchval("SELECT pg_export_snapshot()"))
            with made.entry.dump_path.open("wb") as out:
                assert source.database is not None
                await DockerPgTools().dump(
                    database=source.database, user=settings.postgres_user, snapshot_id=snapshot_id, out=out
                )
    finally:
        await conn.close()
    payload = json.loads(made.entry.manifest_path.read_text(encoding="utf-8"))
    payload["sha256"] = backup.sha256_file(made.entry.dump_path)
    payload["size_bytes"] = made.entry.dump_path.stat().st_size
    made.entry.manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(BackupError) as excinfo:
        await _restored_candles(settings, source)
    assert excinfo.value.reason == "row_count_mismatch"
    assert json.loads(excinfo.value.detail) == {"public.candles": {"backup": CANDLES, "restored": 0}}


class _HookedConnection:
    """З'єднання копії, яке перед запитом із `marker` виконує `hook`."""

    def __init__(self, inner: asyncpg.Connection, marker: str, hook: Callable[[], Awaitable[None]]) -> None:
        self._inner = inner
        self._marker = marker
        self._hook = hook

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any) -> str:
        if self._marker in query:
            await self._hook()
        return str(await self._inner.execute(query, *args))

    async def fetchval(self, query: str, *args: Any) -> Any:
        if self._marker in query:
            await self._hook()
        return await self._inner.fetchval(query, *args)


async def test_chunk_born_between_the_lock_and_the_snapshot_is_not_lost(
    source: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Дозавантажений старий тиждень: знімок чанк бачить, а блокування на ньому немає, тож стиснення його очищає."""
    await _plain_chunk_without_jobs(source)
    real = backup.connect

    async def new_chunk() -> None:
        await _insert_candles(source, NEXT_CHUNK, 5)

    async def compress_it() -> None:
        conn = await _connect(source)
        try:
            await conn.execute(
                "SELECT compress_chunk(c) FROM show_chunks('candles', newer_than => $1::bigint) c", FIRST_WEEK_END
            )
        finally:
            await conn.close()

    async def hooked(settings: Settings, database: str, **kwargs: Any) -> Any:
        return _HookedConnection(await real(settings, database, **kwargs), "pg_export_snapshot", new_chunk)

    monkeypatch.setattr(backup, "connect", hooked)
    with pytest.raises(BackupError) as excinfo:
        async with asyncio.timeout(20):
            await backup.run_dump(_settings(source, tmp_path), _HookedTools(before=compress_it))
    assert (excinfo.value.reason, excinfo.value.exit_code) == ("snapshot_changed", EXIT_DUMP_FAILED)
    assert _copy_files(source, tmp_path) == []


async def test_cancelled_dump_leaves_no_files(source: URL, tmp_path: Path) -> None:
    async def cancel() -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await backup.run_dump(_settings(source, tmp_path), _HookedTools(after=cancel))
    assert _copy_files(source, tmp_path) == []


async def test_verify_disables_the_jobs_before_the_workers_may_start(
    source: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`post_restore` дозволяє фонові воркери. Завдання, ввімкнене на цю мить, стискало б чанк під час звірки."""
    settings = _settings(source, tmp_path)
    await backup.run_dump(settings, DockerPgTools())
    real = backup.connect
    seen: list[list[int]] = []

    async def watched(settings: Settings, database: str, **kwargs: Any) -> Any:
        async def look() -> None:
            conn = await _connect(source.set(database=database))
            try:
                rows = await conn.fetch("SELECT id FROM _timescaledb_config.bgw_job WHERE id >= 1000 AND scheduled")
            finally:
                await conn.close()
            seen.append([row[0] for row in rows])

        return _HookedConnection(await real(settings, database, **kwargs), "timescaledb_post_restore", look)

    monkeypatch.setattr(backup, "connect", watched)
    assert await _restored_candles(settings, source) == CANDLES
    assert seen == [[]]
