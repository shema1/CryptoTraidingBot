"""Фікстури тестової БД для сповіщень — ті самі, що в `tests/db` (лише `*_test`).

`local_tz` (autouse): часовий пояс процесу — Київ (EET/EEST), щоб локальний час у текстах сповіщень (T5.15) був
однаковим на будь-якому комп'ютері. POSIX-рядок замість назви IANA — не залежить від tzdata ОС.
"""

from __future__ import annotations

import time
from collections.abc import Iterator

import pytest

from tests.db.conftest import conn, migrated_db, owner_conn, owner_db, test_db_lock, test_db_url

__all__ = ["conn", "local_tz", "migrated_db", "owner_conn", "owner_db", "test_db_lock", "test_db_url"]

KYIV_TZ = "EET-2EEST,M3.5.0/3,M10.5.0/4"


@pytest.fixture(autouse=True)
def local_tz(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("TZ", KYIV_TZ)
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()
