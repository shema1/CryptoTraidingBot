"""БД на воркер pytest-xdist (T0.11): воркери не ділять БД, а отже й advisory lock-и та журнал."""

from __future__ import annotations

import asyncio
import sys

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL

from tests.db.conftest import db_lock_path, hold_test_db_lock
from tests.db.dbutil import (
    current_worker,
    drop_test_database,
    ensure_test_database,
    is_test_database_name,
    make_engine,
    worker_test_db_name,
)


@pytest.mark.parametrize(
    ("worker", "expected"),
    [(None, "ctb_test"), ("master", "ctb_test"), ("gw0", "ctb_test_gw0"), ("gw12", "ctb_test_gw12")],
)
def test_worker_db_name(worker: str | None, expected: str) -> None:
    assert worker_test_db_name("ctb_test", worker) == expected


@pytest.mark.parametrize("worker", ["", "gw", "gwx", "gw1; DROP DATABASE x", "../gw0", "GW0"])
def test_worker_db_name_rejects_unknown_worker(worker: str) -> None:
    with pytest.raises(ValueError, match="воркер"):
        worker_test_db_name("ctb_test", worker)


@pytest.mark.parametrize("name", ["ctb_test", "ctb_test_gw0", "my_db_test_gw31"])
def test_test_database_names_are_accepted(name: str) -> None:
    assert is_test_database_name(name)


@pytest.mark.parametrize(
    "name", ["ctb", "ctb_testing", "ctb_test_x", "ctb_gw0", "ctb_test_gw", "ctb_test_gw0x", "", 'a"_test']
)
def test_other_database_names_are_rejected(name: str) -> None:
    assert not is_test_database_name(name)


def test_the_shared_database_can_never_be_dropped() -> None:
    url = URL.create("postgresql+asyncpg", username="u", host="127.0.0.1", port=1, database="ctb_test")
    with pytest.raises(ValueError, match="воркера"):
        asyncio.run(drop_test_database(url))


def test_a_non_test_database_is_never_created() -> None:
    url = URL.create("postgresql+asyncpg", username="u", host="127.0.0.1", port=1, database="ctb")
    with pytest.raises(ValueError, match="не тестова"):
        asyncio.run(ensure_test_database(url))


@pytest.mark.integration
def test_this_session_uses_the_database_of_its_worker(migrated_db: URL) -> None:
    worker = current_worker()
    assert migrated_db.database is not None
    if worker is None or worker == "master":
        assert migrated_db.database.endswith("_test")
    else:
        assert migrated_db.database.endswith(f"_test_{worker}")


@pytest.mark.integration
@pytest.mark.skipif(sys.platform == "win32", reason="fcntl — лише POSIX (macOS, WSL2)")
def test_two_workers_get_separate_databases_and_do_not_block_each_other(test_db_url: URL) -> None:
    """Два «воркери» (gw98, gw99): різні БД, незалежні файлові блокування, дані одного не видно в іншому."""
    assert test_db_url.database is not None
    base = test_db_url.database.split("_test")[0] + "_test"
    urls = [test_db_url.set(database=worker_test_db_name(base, w)) for w in ("gw98", "gw99")]
    assert urls[0].database != urls[1].database

    async def _scenario() -> None:
        for url in urls:
            await ensure_test_database(url)
        try:
            for url, marker in zip(urls, ("only_in_gw98", "only_in_gw99"), strict=True):
                engine = make_engine(url)
                try:
                    async with engine.connect() as conn:
                        await conn.execute(text(f"CREATE TABLE {marker} (x int)"))
                        await conn.commit()
                finally:
                    await engine.dispose()
            for url, other in zip(urls, ("only_in_gw99", "only_in_gw98"), strict=True):
                engine = make_engine(url)
                try:
                    async with engine.connect() as conn:
                        found = (await conn.execute(text("SELECT to_regclass(:t)"), {"t": other})).scalar_one()
                finally:
                    await engine.dispose()
                assert found is None, f"{other} видно у {url.database}"
        finally:
            for url in urls:
                await drop_test_database(url)

    asyncio.run(_scenario())

    # Блокування на різні БД незалежні: друге береться одразу, без очікування першого.
    handles = []
    try:
        for url in urls:
            assert url.database is not None
            handles.append(hold_test_db_lock(url.database))
        assert db_lock_path(urls[0].database or "") != db_lock_path(urls[1].database or "")
    finally:
        for h in handles:
            if h is not None:
                h.close()
        for url in urls:
            db_lock_path(url.database or "").unlink(missing_ok=True)
