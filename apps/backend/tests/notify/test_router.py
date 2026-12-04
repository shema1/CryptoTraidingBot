"""Маршрутизація логу в центр сповіщень (`app/notify/router.py` і перехоплення в `app/core/logging.py`, T5.6).

Перехоплення не чекає мережі, не ламає лог і торговий код, бачить лише замасковане і не залежить від `LOG_LEVEL`.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Iterator, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from app.core.config import Settings
from app.core.logging import bind_context, clear_context, configure_logging, get_logger, shutdown_logging
from app.core.telegram import Button
from app.notify.center import AlertCenter, Severity
from app.notify.router import LogRouter

SECRET = "super-secret-value-123"  # noqa: S105 — вигадане значення для тесту маскування
ACCOUNT = "11111111-1111-1111-1111-111111111111"


class Sender:
    def __init__(self) -> None:
        self.sent: list[str] = []

    async def send_message(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> int:
        self.sent.append(text)
        return len(self.sent)


def _configure(tmp_path: Path, router: LogRouter, level: str = "INFO") -> None:
    settings = Settings(_env_file=None, log_dir=tmp_path, log_console=False, log_level=level)  # type: ignore[call-arg, arg-type]
    configure_logging(settings, process="backend", extra_secrets=[SECRET], tap=router)


@pytest.fixture
def router(tmp_path: Path) -> Iterator[LogRouter]:
    value = LogRouter()
    _configure(tmp_path, value)
    yield value
    value.detach()
    clear_context()
    shutdown_logging()


def _center() -> AlertCenter:
    return AlertCenter(Sender(), repeat_s=300, send_interval_ms=0, jitter=lambda: 0.0)


async def _settle() -> None:
    for _ in range(3):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_critical_log_becomes_an_alert_and_resolve_event_clears_it(router: LogRouter) -> None:
    center = _center()
    router.attach(asyncio.get_running_loop(), center)
    log = get_logger("app.trading")
    log.critical("submission_unknown_escalated", order_id="o-1", symbol="BTCUSDT")
    await _settle()
    [alert] = center.active_critical()
    assert "submission_unknown_escalated" in alert.text
    assert "BTCUSDT" in alert.text
    await center.step()
    log.info("submission_unknown_resolved", order_id="o-1")
    await _settle()
    assert center.active_critical() == ()


@pytest.mark.asyncio
async def test_context_and_bound_values_reach_the_alert(router: LogRouter) -> None:
    center = _center()
    router.attach(asyncio.get_running_loop(), center)
    bind_context(bot_id="bot-7")
    get_logger("app.trading").bind(symbol="ETHUSDT").critical("bot_task_died", account_id=ACCOUNT)
    await _settle()
    [alert] = center.active_critical()
    assert "bot_id: bot-7" in alert.text
    assert "symbol: ETHUSDT" in alert.text


@pytest.mark.asyncio
async def test_secrets_never_reach_the_alert(router: LogRouter) -> None:
    center = _center()
    router.attach(asyncio.get_running_loop(), center)
    get_logger().critical(
        "something_broke", error=f"boom {SECRET}", api_key="abcdefghij", token=SecretStr("zzzzzzzzzz")
    )
    await _settle()
    [alert] = center.active_critical()
    assert SECRET not in alert.text
    assert "abcdefghij" not in alert.text
    assert "zzzzzzzzzz" not in alert.text


@pytest.mark.asyncio
@pytest.mark.parametrize("level", ["WARNING", "ERROR"])
async def test_routing_does_not_depend_on_log_level(tmp_path: Path, level: str) -> None:
    router = LogRouter()
    _configure(tmp_path, router, level)
    try:
        sender = Sender()
        center = AlertCenter(sender, repeat_s=300, send_interval_ms=0, jitter=lambda: 0.0)
        router.attach(asyncio.get_running_loop(), center)
        log = get_logger("app.data")
        log.warning("clock_jump_detected", skew_ms=5_000)
        log.critical("submission_unknown_escalated", order_id="o-1")
        log.info("submission_unknown_resolved", order_id="o-1")  # знімає стан, хоч у лог і не пишеться
        await _settle()
        while await center.step() == 0:
            pass
        assert any("clock_jump_detected" in text for text in sender.sent)
        assert center.active_critical() == ()
        written = (tmp_path / "backend" / "app.log").read_text(encoding="utf-8")
        assert "submission_unknown_resolved" not in written  # сам лог фільтр рівня тримає як і раніше
    finally:
        router.detach()
        shutdown_logging()


@pytest.mark.asyncio
async def test_log_from_another_thread_is_delivered_on_the_loop(router: LogRouter) -> None:
    center = _center()
    router.attach(asyncio.get_running_loop(), center)
    thread = threading.Thread(target=lambda: get_logger().critical("bot_task_died", bot_id="b"))
    thread.start()
    thread.join()
    await _settle()
    assert len(center.active_critical()) == 1


@pytest.mark.asyncio
async def test_nothing_is_routed_before_attach_and_after_detach(router: LogRouter) -> None:
    center = _center()
    get_logger().critical("bot_task_died", bot_id="a")
    router.attach(asyncio.get_running_loop(), center)
    router.detach()
    get_logger().critical("bot_task_died", bot_id="b")
    await _settle()
    assert center.active_critical() == ()


def test_closed_loop_does_not_break_logging(router: LogRouter, tmp_path: Path) -> None:
    loop = asyncio.new_event_loop()
    loop.close()
    router.attach(loop, _center())
    get_logger().critical("bot_task_died", bot_id="a")
    assert "bot_task_died" in (tmp_path / "backend" / "app.log").read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_failing_router_does_not_break_logging(router: LogRouter, tmp_path: Path, monkeypatch: Any) -> None:
    router.attach(asyncio.get_running_loop(), _center())

    def boom(*_args: object) -> None:
        raise RuntimeError("router is broken")

    monkeypatch.setattr(router, "emit", boom)
    get_logger().critical("bot_task_died", bot_id="a")  # не кидає
    assert "bot_task_died" in (tmp_path / "backend" / "app.log").read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_failing_center_does_not_break_anything(router: LogRouter, tmp_path: Path) -> None:
    class Broken(AlertCenter):
        def publish(self, alert: Any) -> str | None:
            raise RuntimeError("center is broken")

    router.attach(asyncio.get_running_loop(), Broken(Sender(), repeat_s=300))
    get_logger().critical("bot_task_died", bot_id="a")
    await _settle()
    text = (tmp_path / "backend" / "app.log").read_text(encoding="utf-8")
    assert "telegram_route_failed" in text


@pytest.mark.asyncio
async def test_completion_report_is_delivered_once(router: LogRouter) -> None:
    sender = Sender()
    center = AlertCenter(sender, repeat_s=300, send_interval_ms=0, jitter=lambda: 0.0)
    router.attach(asyncio.get_running_loop(), center)
    report = {"symbols": ["BTCUSDT"], "fills": {"count": 2, "fees": Decimal("0.0100")}, "errors": []}
    get_logger().critical("emergency_stop_completed", account_id=ACCOUNT, run_id="r", closed=1, errors=0, report=report)
    await _settle()
    assert await center.step() is None
    [text] = sender.sent
    assert '"0.0100"' in text
    assert "BTCUSDT" in text
    assert center.active_critical() == ()


@pytest.mark.asyncio
async def test_warning_of_the_catalog_is_a_warning(router: LogRouter) -> None:
    sender = Sender()
    center = AlertCenter(sender, repeat_s=300, send_interval_ms=0, jitter=lambda: 0.0)
    router.attach(asyncio.get_running_loop(), center)
    get_logger().warning("instrument_not_trading", mode="demo", symbol="BTCUSDT", bot_id="a")
    get_logger().warning("instrument_not_trading", mode="demo", symbol="BTCUSDT", bot_id="b")
    await _settle()
    await center.step()
    await center.step()
    assert len(sender.sent) == 1
    assert sender.sent[0].startswith("🟠 " + Severity.WARNING.value)
