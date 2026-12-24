"""Коди виходу колектора ліквідацій (T1.10, T1.12): від них залежить, чи launchd підніме процес знову.

Агент запускає колектор з `KeepAlive.SuccessfulExit = false` (рішення 0051): ненульовий код — перезапуск, код 0 —
ні. Тож усе, після чого збір має продовжитись сам (БД ще не піднялась після перезавантаження Mac, Docker Desktop
перезапустився, lock втрачено), мусить виходити ненульовим кодом.
"""

from __future__ import annotations

from typing import Any

import pytest

from app.core.config import Settings
from app.data import collector
from app.exchange.liquidations import LiquidationSocket


class _NoStream:
    """Потік не потрібен: без БД колектор до підписки не доходить."""

    async def connect(self, url: str) -> LiquidationSocket:
        raise AssertionError("без lock колектор не підключається до потоку")

    async def aclose(self) -> None:
        return None


def _settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {"postgres_app_password": "x" * 12, "lock_wait_s": 0}
    values.update(overrides)
    return Settings(_env_file=None, **values)  # type: ignore[call-arg]


def test_failure_exit_codes_are_nonzero_and_match_the_other_processes() -> None:
    assert collector.EXIT_OK == 0
    failures = (
        collector.EXIT_UNCAUGHT,
        collector.EXIT_LOCK_HELD,
        collector.EXIT_DB_UNAVAILABLE,
        collector.EXIT_LOCK_LOST,
        collector.EXIT_STOP_TIMEOUT,
        collector.EXIT_CONFIG_INVALID,
    )
    assert failures == (1, 10, 11, 12, 14, 15)


@pytest.mark.asyncio
async def test_unreachable_db_exits_with_a_restartable_code() -> None:
    # Після перезавантаження Mac агент стартує раніше за Docker Desktop (або той узагалі без автозапуску): колектор
    # має вийти з кодом 11, щоб launchd спробував знову, а не з 0 — тоді збір зупинився б до ручного запуску.
    code = await collector.serve(_settings(postgres_port=1), connector=_NoStream())
    assert code == collector.EXIT_DB_UNAVAILABLE


@pytest.mark.asyncio
async def test_missing_db_password_is_a_config_error() -> None:
    code = await collector.serve(_settings(postgres_app_password=None), connector=_NoStream())
    assert code == collector.EXIT_CONFIG_INVALID
