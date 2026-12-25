"""Справжні `pg_dump` → `pg_restore` у контейнері TimescaleDB (T5.9, ТЗ §12.2).

Кожен тест створює власну БД-джерело `<тестова БД>_bksrc` (схема — `alembic upgrade head`, рядки комітяться: `pg_dump`
бачить лише закомічене) і прибирає її, а також тимчасову БД перевірки, навіть після падіння.
"""

from __future__ import annotations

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
from app.jobs.backup import EXIT_VERIFY_FAILED, BackupError, DockerPgTools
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
            await _insert_candles(source, CANDLES, 7)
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
        # Поки триває дамп, з'єднання копії не тримають блокувань таблиць: інакше стиснення TimescaleDB, що стало в
        # чергу за ними, блокує `LOCK TABLE` самого `pg_dump` (цикл, дамп висить до тайм-ауту).
        conn = await _admin(source)
        try:
            held = await conn.fetchval(
                "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE a.application_name = 'ctb-backup' AND l.locktype = 'relation' AND a.datname = $1",
                source.database,
            )
        finally:
            await conn.close()
        assert held == 0
