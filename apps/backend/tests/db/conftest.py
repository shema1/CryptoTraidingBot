"""Фікстури integration-тестів схеми (T0.4). Працюють лише з тестовою БД `<POSTGRES_DB>_test`.

Ролі (T0.14, рішення 0069): `migrated_db` і `conn` — роль застосунку `ctb_app`, тобто ті самі права, що в роботі;
`owner_db` і `owner_conn` — власник БД: міграції, підготовка й прибирання рядків, тести самих тригерів. Пароль ролі
тести не ставлять (звичайний `pytest` іде в кластер із `.env`): це робить `infra/db/init/02-app-role.sh`.

Без запущеної БД тести пропускаються з причиною; `CTB_REQUIRE_DB=1` перетворює пропуск на помилку. БД запущена, але
роль `ctb_app` не налаштована — завжди помилка.
Кожен тест працює у власній транзакції, яка відкочується (дані між тестами не протікають).

Тестова БД одна на комп'ютер, а `migrated_db` на старті робить `downgrade base` → `upgrade head`: другий
одночасний прогін pytest зніс би схему першому посеред тестів (T0.8). Тому сесія тримає міжпроцесне
блокування файла `ctb-test-db-<назва БД>.lock` у тимчасовій теці ОС: другий прогін чекає, доки перший завершиться.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import sys
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path
from typing import IO

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncConnection

from app.core.config import TEST_DB_SUFFIX, Settings
from tests.db.dbutil import (
    CREATED_WORKER_DBS,
    clear_mechanical_rows,
    current_worker,
    ensure_test_database,
    is_test_database_name,
    make_engine,
    run_alembic,
    worker_test_db_name,
)


def _require_db() -> bool:
    return os.environ.get("CTB_REQUIRE_DB") == "1"


@pytest.fixture(scope="session")
def test_db_url() -> URL:
    """Тестова БД від імені власника (міграції, створення й прибирання БД)."""
    try:
        url = Settings().owner_database_url(test=True)
    except ValueError as exc:  # немає POSTGRES_PASSWORD
        if _require_db():
            raise
        pytest.skip(f"тестова БД не налаштована: {exc}")
    # Тести роблять downgrade до base — лише на тестовій БД.
    assert url.database is not None
    assert url.database.endswith(TEST_DB_SUFFIX), f"integration-тести лише на *{TEST_DB_SUFFIX}: {url.database}"
    # Під pytest-xdist кожен воркер має власну БД `<db>_test_gw<N>` (T0.11): advisory lock-и й журнал — у межах БД.
    worker_db = worker_test_db_name(url.database, current_worker())
    assert is_test_database_name(worker_db), f"не тестова БД: {worker_db}"
    url = url.set(database=worker_db)

    async def _ping() -> None:
        engine = make_engine(url)
        try:
            async with engine.connect():
                pass
        finally:
            await engine.dispose()

    try:
        if worker_db != Settings().postgres_test_db:
            # БД воркера створюється на льоту; після прогону її прибирає `tests/conftest.py` (навіть якщо вона
            # лишилась від перерваного прогону).
            asyncio.run(ensure_test_database(url))
            CREATED_WORKER_DBS[worker_db] = url
        asyncio.run(_ping())
    except (OSError, ConnectionError) as exc:
        if _require_db():
            raise
        pytest.skip(f"TimescaleDB недоступна ({type(exc).__name__}): docker compose up -d timescaledb")
    return url


def db_lock_path(database: str) -> Path:
    """Файл міжпроцесного блокування тестової БД (один на назву БД)."""
    return Path(tempfile.gettempdir()) / f"ctb-test-db-{database}.lock"


# Блокування тримається до кінця процесу pytest. Фікстури `tests/db/conftest.py` реекспортують `tests/{ml,data,jobs}`,
# і pytest створює окремий екземпляр сесійної фікстури на кожен conftest, а сам модуль буває завантажений двічі
# (як conftest і як `tests.db.conftest`), тож кеш у модулі не спільний. Другий `flock` того самого файла з нового
# дескриптора в тому самому процесі чекав би сам на себе. Тому власник пише в файл свій PID: збіг — блокування вже
# в цього процесу (інший прогін, взявши блокування, перезаписав би PID своїм).
_HELD: dict[str, IO[str]] = {}


def hold_test_db_lock(database: str) -> IO[str] | None:
    """Ексклюзивне блокування тестової БД до кінця процесу. Чекає, поки інший прогін його відпустить.

    Повторний виклик у тому самому процесі не чекає. `None` — блокування вже в цього процесу (з іншої копії модуля)
    або ОС без `fcntl` (нативна Windows; проєкт запускається на macOS і WSL2). Відпускає його ОС, коли процес pytest
    завершується.
    """
    if sys.platform == "win32":
        return None
    held = _HELD.get(database)
    if held is not None:
        return held
    import fcntl

    path = db_lock_path(database)
    me = str(os.getpid())
    if path.exists() and path.read_text(encoding="utf-8").strip() == me:
        return None
    handle = path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.stderr.write(f"\nТестова БД {database} зайнята іншим прогоном pytest — чекаю, поки він завершиться…\n")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
    handle.seek(0)
    handle.truncate()
    handle.write(me)
    handle.flush()
    _HELD[database] = handle
    return handle


@pytest.fixture(scope="session")
def test_db_lock(test_db_url: URL) -> IO[str] | None:
    """Блокування на весь прогін: міграції й тести одного прогону не перетинаються з іншим прогоном."""
    assert test_db_url.database is not None
    return hold_test_db_lock(test_db_url.database)


def app_role_url(owner_url: URL) -> URL:
    """Та сама БД від ролі застосунку `ctb_app` (пароль — `POSTGRES_APP_PASSWORD`)."""
    return Settings().database_url(test=True).set(database=owner_url.database)


@pytest.fixture(scope="session")
def owner_db(test_db_url: URL, test_db_lock: IO[str] | None) -> URL:
    """Тестова БД на `head` від імені власника, починаючи з порожньої схеми. Лише під блокуванням `test_db_lock`."""
    asyncio.run(clear_mechanical_rows(test_db_url))
    asyncio.run(run_alembic(test_db_url, "downgrade", "base"))
    asyncio.run(run_alembic(test_db_url, "upgrade", "head"))
    return test_db_url


@pytest.fixture(scope="session")
def migrated_db(owner_db: URL) -> URL:
    """Тестова БД на `head` від ролі застосунку `ctb_app`: код у тестах має рівно ті права, що в роботі.

    БД є, а роль не налаштована — помилка, а не пропуск: інакше зелений прогін приховав би, що тести БД не бігли.
    """
    try:
        url = app_role_url(owner_db)
    except ValueError as exc:  # немає POSTGRES_APP_PASSWORD
        pytest.fail(f"роль застосунку не налаштована: {exc} (getting-started, розділ 8.1)")

    async def _ping() -> None:
        engine = make_engine(url)
        try:
            async with engine.connect():
                pass
        finally:
            await engine.dispose()

    try:
        asyncio.run(_ping())
    except asyncpg.InvalidPasswordError:
        pytest.fail("БД не приймає пароль ролі ctb_app: виконайте 02-app-role.sh (getting-started, розділ 8.1)")
    return url


@pytest_asyncio.fixture
async def conn(migrated_db: URL) -> AsyncIterator[AsyncConnection]:
    """З'єднання ролі застосунку з відкритою транзакцією; після тесту — rollback."""
    async with rolled_back(migrated_db) as connection:
        yield connection


@pytest_asyncio.fixture
async def owner_conn(owner_db: URL) -> AsyncIterator[AsyncConnection]:
    """Те саме від власника: тести самих тригерів і підготовка, якої роль застосунку не може."""
    async with rolled_back(owner_db) as connection:
        yield connection


@contextlib.asynccontextmanager
async def rolled_back(url: URL) -> AsyncIterator[AsyncConnection]:
    engine = make_engine(url)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                yield connection
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()
