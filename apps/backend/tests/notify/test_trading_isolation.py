"""Критерій T5.6: збій Telegram не впливає на цикл бота. Справжній `BotLoop` з gate і Fake-біржею, а з торгового
шляху під час входу пишеться CRITICAL, який маршрутизується в центр з несправним Telegram."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from app.core.config import Settings
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.notify import service
from app.notify.center import AlertCenter
from app.notify.router import LogRouter
from tests.notify.test_service import TOKEN, FakeClient
from tests.risk.gate_world import gate_engine
from tests.trading.test_bot_loop import Harness, _candle, harness

__all__ = ["gate_engine", "harness"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.fixture
def router(tmp_path: Path) -> Iterator[LogRouter]:
    value = LogRouter()
    settings = Settings(_env_file=None, log_dir=tmp_path, log_console=False)  # type: ignore[call-arg]
    configure_logging(settings, process="backend", tap=value)
    yield value
    value.detach()
    shutdown_logging()


@pytest.mark.parametrize("mode", ["down", "hang", "broken_center"])
async def test_bot_cycle_enters_while_telegram_is_broken(
    harness: Harness, router: LogRouter, tmp_path: Path, monkeypatch: Any, mode: str
) -> None:
    if mode == "broken_center":

        def boom(*_args: object) -> None:
            raise RuntimeError("center bug")

        monkeypatch.setattr(AlertCenter, "publish", boom)
    client = FakeClient("down" if mode == "broken_center" else mode)
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        log_dir=tmp_path,
        log_console=False,
        host_id="aa",
        telegram_bot_token=SecretStr(TOKEN),
        telegram_chat_id="42",
    )
    notifications = service.Notifications.from_settings(
        settings,
        sessions=harness.world.sessions,
        router=router,
        started_at_ms=0,
        emergency=lambda _account_id: None,
        client=client,
    )
    assert notifications is not None
    notifications.start()

    original = harness.world.fake.place_order

    async def place_order(*args: Any, **kwargs: Any) -> Any:
        get_logger("app.trading").critical("submission_record_failed", order_id="o-1")
        return await original(*args, **kwargs)

    monkeypatch.setattr(harness.world.fake, "place_order", place_order)
    try:
        assert await asyncio.wait_for(harness.loop().on_candle(_candle()), timeout=10) is True
        [entry] = await harness.entries()
        assert entry.state == "OPEN"
        [signal] = await harness.signals()
        assert signal.status == "EXECUTING"
        if mode != "broken_center":
            await asyncio.sleep(0.05)
            assert client.attempts >= 1  # сповіщення справді намагались доставити
    finally:
        await notifications.aclose()
