"""Справжні `pg_dump` → `pg_restore` у контейнері TimescaleDB (T5.9, ТЗ §12.2).

Кожен тест створює власну БД-джерело `<тестова БД>_bksrc` (схема — `alembic upgrade head`, рядки комітяться: `pg_dump`
бачить лише закомічене) і прибирає її, а також тимчасову БД перевірки, навіть після падіння.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path
from typing import IO

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy import insert
from sqlalchemy.engine import URL

from app.core.config import Settings
from app.data.models import Candle
from app.jobs import backup
from app.jobs.backup import EXIT_VERIFY_FAILED, BackupError, DockerPgTools
from tests.db.dbutil import make_engine, run_alembic
from tests.db.factories import T0, make_account, make_order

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
    return Settings(backup_dir=root, backup_allow_same_disk=True, postgres_db=url.database)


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
