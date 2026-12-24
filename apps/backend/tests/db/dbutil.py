"""Помічники integration-тестів БД (T0.4): engine без пулу, запуск Alembic на з'єднанні."""

from __future__ import annotations

import os
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import pool, text
from sqlalchemy.engine import URL, Connection
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from app.core.config import Settings

BACKEND_DIR = Path(__file__).resolve().parents[2]


def alembic_config(connection: Connection) -> Config:
    cfg = Config(str(BACKEND_DIR / "alembic.ini"))
    cfg.set_main_option("script_location", str(BACKEND_DIR / "migrations"))
    cfg.attributes["connection"] = connection
    return cfg


def make_engine(url: URL) -> AsyncEngine:
    return create_async_engine(url, poolclass=pool.NullPool)


@asynccontextmanager
async def owner_begin(source: AsyncEngine | URL) -> AsyncIterator[AsyncConnection]:
    """Транзакція власника в тій самій тестовій БД: підготовка й прибирання, яких `ctb_app` не може (T0.14).

    `DELETE`, `DISABLE TRIGGER`, `session_replication_role`, DDL. Код застосунку в тестах через неї не запускається.
    """
    database = (source if isinstance(source, URL) else source.url).database
    if database is None or not is_test_database_name(database):
        raise ValueError(f"не тестова БД: {database}")
    engine = make_engine(Settings().owner_database_url(test=True).set(database=database))
    try:
        async with engine.begin() as conn:
            yield conn
    finally:
        await engine.dispose()


async def run_alembic(url: URL, action: str, revision: str) -> None:
    """`command.upgrade/downgrade` на з'єднанні з тестовою БД (в окремій транзакції на ревізію)."""
    engine = make_engine(url)
    try:
        async with engine.connect() as conn:

            def _run(sync_conn: Connection) -> None:
                getattr(command, action)(alembic_config(sync_conn), revision)

            await conn.run_sync(_run)
            await conn.commit()
    finally:
        await engine.dispose()


async def clear_mechanical_rows(url: URL) -> None:
    """Прибрати з тестової БД моделі, ботів і результати їхніх угод перед відкатом міграцій.

    `downgrade()` міграції 0021 відмовляє, поки є механічні рядки (стара схема їх не вмістить), а тести цього чи
    попереднього прогону їх лишають. У тестовій БД це не дані, тож відмову міграції не послаблюємо, а чистимо тут.
    """
    assert url.database is not None
    if not is_test_database_name(url.database):
        raise ValueError(f"не тестова БД: {url.database}")
    engine = make_engine(url)
    try:
        async with engine.begin() as conn:
            if await conn.scalar(text("SELECT to_regclass('public.bot_trade_results')")) is None:
                return
            await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))  # append-only тригери TRUNCATE
            await conn.execute(text("TRUNCATE models, bot_trade_results CASCADE"))
    finally:
        await engine.dispose()


# ---------------------------------------------------------------- БД на воркер pytest-xdist (T0.11)
# Advisory lock-и (журнал, лінія, single-instance) і журнал спроб живуть у межах БД, тому два воркери на одній БД
# блокували б один одного й псували стан. Кожен воркер xdist працює зі своєю БД `<POSTGRES_DB>_test_<воркер>`.
_TEST_DB_RE = re.compile(r"[A-Za-z0-9_]+_test(?:_gw\d+)?")
_WORKER_RE = re.compile(r"gw\d+")

# Бази, створені цим прогоном: їх прибирає `tests/conftest.py::pytest_sessionfinish`.
CREATED_WORKER_DBS: dict[str, URL] = {}


def worker_test_db_name(base: str, worker: str | None) -> str:
    """Назва тестової БД для воркера xdist (`gw0`, `gw1`, …). Без xdist (`None`/`master`) — спільна `<db>_test`."""
    if worker is None or worker == "master":
        return base
    if _WORKER_RE.fullmatch(worker) is None:
        raise ValueError(f"невідомий воркер xdist: {worker!r}")
    return f"{base}_{worker}"


def is_test_database_name(name: str) -> bool:
    """Лише `*_test` або `*_test_gw<N>`: на інших БД integration-тести (downgrade до base) заборонені."""
    return _TEST_DB_RE.fullmatch(name) is not None


def current_worker() -> str | None:
    return os.environ.get("PYTEST_XDIST_WORKER")


async def ensure_test_database(url: URL) -> bool:
    """Створює БД воркера, якщо її немає (як `infra/db/init/01-roles-and-test-db.sh`). `True` — створено зараз."""
    assert url.database is not None
    name = url.database
    if not is_test_database_name(name):
        raise ValueError(f"не тестова БД: {name}")
    admin = make_engine(url.set(database="postgres")).execution_options(isolation_level="AUTOCOMMIT")
    created = False
    try:
        async with admin.connect() as conn:
            exists = (await conn.execute(text("SELECT 1 FROM pg_database WHERE datname = :n"), {"n": name})).first()
            if exists is None:
                # Назва пройшла `is_test_database_name` ([A-Za-z0-9_]), тож лапок достатньо.
                await conn.execute(text(f'CREATE DATABASE "{name}"'))
                await conn.execute(text(f'REVOKE CONNECT ON DATABASE "{name}" FROM PUBLIC'))
                created = True
    finally:
        await admin.dispose()
    engine = make_engine(url)
    try:
        async with engine.connect() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS timescaledb"))
            await conn.commit()
    finally:
        await engine.dispose()
    return created


async def drop_test_database(url: URL) -> None:
    """Видаляє БД воркера (лише `*_test_gw<N>`, спільну `<db>_test` ніколи)."""
    assert url.database is not None
    name = url.database
    if _TEST_DB_RE.fullmatch(name) is None or "_test_gw" not in name:
        raise ValueError(f"видаляти можна лише БД воркера (*_test_gw<N>): {name}")
    admin = make_engine(url.set(database="postgres")).execution_options(isolation_level="AUTOCOMMIT")
    try:
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
    finally:
        await admin.dispose()
