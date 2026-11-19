"""Спільні налаштування pytest (маркери — у pyproject.toml, правила — .claude/rules/testing.md)."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Iterator

import pytest

from app.core.clock import FakeClock, use_clock
from tests.db.dbutil import CREATED_WORKER_DBS, drop_test_database

# Маркери, що описують «тип» тесту. Тест без жодного з них вважається unit-тестом.
_CATEGORY_MARKERS = frozenset({"unit", "integration", "testnet", "demo", "chaos"})

# 2026-01-01T00:00:00Z у мс — стартовий час фейкового годинника.
FAKE_NOW_MS = 1_767_225_600_000
FAKE_MONOTONIC_MS = 1_000_000


# Мережеві маркери: такі тести ходять у Bybit і запускаються лише на явний запит (`-m testnet`, `-m demo`).
_NETWORK_MARKERS = frozenset({"testnet", "demo"})


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    # `-m` у командному рядку замінює `-m` з `addopts`, тож `-m "not slow"` без цього фільтра запускав би й мережеві
    # тести (T3.7). Мережевий тест лишається, лише якщо вираз `-m` згадує його маркер.
    markexpr = str(config.getoption("markexpr") or "")
    requested = {name for name in _NETWORK_MARKERS if name in markexpr and f"not {name}" not in markexpr}
    kept: list[pytest.Item] = []
    deselected: list[pytest.Item] = []
    for item in items:
        names = {m.name for m in item.iter_markers()}
        network = names & _NETWORK_MARKERS
        if network and not network <= requested:
            deselected.append(item)
            continue
        if not _CATEGORY_MARKERS.intersection(names):
            item.add_marker(pytest.mark.unit)
        kept.append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = kept


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Прибирає БД воркера xdist, створену цим процесом (T0.11). Спільну `<db>_test` не чіпає."""
    for url in list(CREATED_WORKER_DBS.values()):
        try:
            asyncio.run(drop_test_database(url))
        except Exception as exc:  # noqa: BLE001 — прибирання не має валити прогін; БД перевикористає наступний
            sys.stderr.write(f"\nНе вдалося видалити тестову БД {url.database}: {exc}\n")
        CREATED_WORKER_DBS.pop(url.database or "", None)


@pytest.fixture(autouse=True)
def fake_clock() -> Iterator[FakeClock]:
    """Кожен тест працює з фейковим годинником (правило: час у тестах — лише через підмінний `clock`).

    Тест, якому потрібен реальний час, створює `SystemClock()` явно.
    """
    clock = FakeClock(now_ms=FAKE_NOW_MS, monotonic_ms=FAKE_MONOTONIC_MS)
    with use_clock(clock):
        yield clock
