"""Підключення сповіщень у торговому процесі (`app/notify/service.py`, T5.6): збій Telegram не заважає ні циклу, ні
зупинці процесу."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from app.core.clock import monotonic_ms
from app.core.config import Settings
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.core.telegram import Button, TelegramUnavailable
from app.notify import service
from app.notify.center import AlertCenter
from app.notify.commands import StopAllResult, TelegramCommands
from app.notify.router import LogRouter

TOKEN = "123456789:AAabcdefghijklmnopqrstuvwxyz012345"  # noqa: S105 — вигаданий токен


class FakeClient:
    """Замість `TelegramClient`: `mode` — `ok`, `down` (виняток) чи `hang` (не відповідає ніколи)."""

    def __init__(self, mode: str = "ok") -> None:
        self.mode = mode
        self.sent: list[str] = []
        self.attempts = 0
        self.closed = False
        self.updates: asyncio.Queue[list[object]] = asyncio.Queue()
        self.buttons: list[Sequence[Sequence[Button]]] = []
        self.polls = 0

    async def send_message(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> int:
        self.attempts += 1
        if self.mode == "down":
            raise TelegramUnavailable("down")
        if self.mode == "hang":
            await asyncio.Event().wait()
        self.sent.append(text)
        self.buttons.append(buttons)
        return len(self.sent)

    async def get_updates(self, *, offset: int | None, timeout_s: int) -> list[object]:
        self.polls += 1
        if self.mode == "down":
            raise TelegramUnavailable("down")
        if self.mode == "hang":
            await asyncio.Event().wait()
        if timeout_s == 0:
            return []  # пропуск накопиченого при старті
        return await self.updates.get()

    async def answer_callback_query(self, callback_query_id: str, text: str) -> None:
        if self.mode != "ok":
            raise TelegramUnavailable(self.mode)

    async def aclose(self) -> None:
        self.closed = True


def _settings(tmp_path: Path, **values: Any) -> Settings:
    return Settings(_env_file=None, log_dir=tmp_path, log_console=False, host_id="aa", **values)  # type: ignore[call-arg]


@pytest.fixture
def router(tmp_path: Path) -> Iterator[LogRouter]:
    value = LogRouter()
    configure_logging(_settings(tmp_path), process="backend", tap=value)
    yield value
    value.detach()
    shutdown_logging()


def _unavailable_db() -> Any:
    raise OSError("у цих тестах БД немає")


# Підклас `async_sessionmaker` тут ні до чого: опитувачу досить, що виклик падає.
_no_sessions: Any = _unavailable_db


def _start(tmp_path: Path, router: LogRouter, client: FakeClient) -> service.Notifications:
    settings = _settings(tmp_path, telegram_bot_token=TOKEN, telegram_chat_id="42")
    value = service.Notifications.from_settings(
        settings,
        sessions=_no_sessions,
        router=router,
        started_at_ms=0,
        emergency=lambda _account_id: None,
        client=client,
    )
    assert value is not None
    value.start()
    return value


def test_without_telegram_settings_nothing_is_connected(tmp_path: Path, router: LogRouter) -> None:
    value = service.Notifications.from_settings(
        _settings(tmp_path),
        sessions=_no_sessions,
        router=router,
        started_at_ms=0,
        emergency=lambda _account_id: None,
    )
    assert value is None
    assert not router.wants("critical", "bot_task_died")


@pytest.mark.asyncio
async def test_logged_critical_is_sent_and_secrets_are_scrubbed(tmp_path: Path, router: LogRouter) -> None:
    client = FakeClient()
    notifications = _start(tmp_path, router, client)
    get_logger().critical("bot_task_died", bot_id="b", error=f"url https://api.telegram.org/bot{TOKEN}/x")
    for _ in range(50):
        if client.sent:
            break
        await asyncio.sleep(0.01)
    await notifications.aclose()
    assert len(client.sent) == 1
    assert TOKEN not in client.sent[0]
    assert client.sent[0].splitlines()[0].startswith("🔴 CRITICAL — 💻 aa")  # HOST_ID у заголовку (T5.15)
    assert client.closed
    assert not router.wants("critical", "bot_task_died")


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["down", "hang"])
async def test_broken_telegram_neither_delays_the_caller_nor_the_stop(
    tmp_path: Path, router: LogRouter, mode: str
) -> None:
    client = FakeClient(mode)
    notifications = _start(tmp_path, router, client)
    loop = asyncio.get_running_loop()
    ticks = 0
    started = loop.time()
    for index in range(50):  # «торговий цикл»: пише CRITICAL і йде далі
        get_logger("app.trading").critical("submission_record_failed", order_id=str(index))
        await asyncio.sleep(0)
        ticks += 1
    assert ticks == 50
    assert loop.time() - started < 2  # із запасом на завантажену машину; Telegram не відповідав би ніколи
    await asyncio.sleep(0.05)
    assert client.attempts >= 1
    stopping = loop.time()
    await notifications.aclose()
    assert loop.time() - stopping < service.STOP_BUDGET_MS / 1000
    assert client.closed


@pytest.mark.asyncio
async def test_stop_flushes_a_critical_logged_just_before_it(tmp_path: Path, router: LogRouter) -> None:
    client = FakeClient()
    notifications = _start(tmp_path, router, client)
    get_logger().critical("trading_runtime_failed", error_type="OSError")
    await notifications.aclose()  # без жодного тіку між логом і зупинкою
    assert any("trading_runtime_failed" in text for text in client.sent)


@pytest.mark.asyncio
async def test_dead_notification_task_is_only_logged(tmp_path: Path, router: LogRouter, monkeypatch: Any) -> None:
    async def die(self: object) -> None:
        raise RuntimeError("bug in notifications")

    monkeypatch.setattr(AlertCenter, "run", die)
    notifications = _start(tmp_path, router, FakeClient())
    await asyncio.sleep(0.05)
    get_logger().critical("bot_task_died", bot_id="b")  # лог і викликач працюють далі
    await notifications.aclose()
    text = (tmp_path / "backend" / "app.log").read_text(encoding="utf-8")
    assert "telegram_task_died" in text


@pytest.mark.asyncio
async def test_hanging_client_close_is_bounded(tmp_path: Path, router: LogRouter) -> None:
    class HangingClose(FakeClient):
        async def aclose(self) -> None:
            await asyncio.Event().wait()

    notifications = _start(tmp_path, router, HangingClose())
    await asyncio.wait_for(notifications.aclose(), timeout=service.CLOSE_TIMEOUT_MS / 1000 + 1)


@pytest.mark.asyncio
async def test_stop_inside_an_already_cancelled_task_stays_bounded(tmp_path: Path, router: LogRouter) -> None:
    """Зупинка за сигналом: `_work` зупиняє сповіщення вже після того, як поглинув скасування."""
    notifications = _start(tmp_path, router, FakeClient("hang"))
    started = asyncio.Event()

    async def work() -> str:
        try:
            started.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            get_logger().critical("instance_lock_lost", reason="test")
            await notifications.aclose()
        return "stopped"

    task = asyncio.create_task(work())
    await started.wait()
    task.cancel()
    assert await asyncio.wait_for(task, timeout=3) == "stopped"


@pytest.mark.asyncio
async def test_stop_does_not_wait_for_a_telegram_that_is_known_to_be_down(
    tmp_path: Path, router: LogRouter, monkeypatch: Any
) -> None:
    monkeypatch.setattr(service, "FLUSH_TIMEOUT_MS", 30_000)  # чекали б — тест вийшов би за межу
    client = FakeClient("down")
    notifications = _start(tmp_path, router, client)
    get_logger().critical("bot_task_died", bot_id="b")
    for _ in range(200):
        if client.attempts:
            break
        await asyncio.sleep(0.01)
    get_logger().critical("trading_runtime_failed", error_type="OSError")
    await asyncio.wait_for(notifications.aclose(), timeout=5)


@pytest.mark.asyncio
async def test_exhausted_deadline_skips_the_wait(tmp_path: Path, router: LogRouter, monkeypatch: Any) -> None:
    monkeypatch.setattr(service, "FLUSH_TIMEOUT_MS", 30_000)
    client = FakeClient("hang")
    notifications = _start(tmp_path, router, client)
    get_logger().critical("bot_task_died", bot_id="b")
    await asyncio.wait_for(notifications.aclose(deadline_mono=monotonic_ms() - 1), timeout=5)
    assert client.closed


async def _until(condition: Any) -> None:
    for _ in range(300):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("умова не настала")


@pytest.mark.asyncio
async def test_ack_button_from_the_chat_stops_repeats(tmp_path: Path, router: LogRouter) -> None:
    client = FakeClient()
    notifications = _start(tmp_path, router, client)
    get_logger().critical("bot_task_died", bot_id="b")
    await _until(lambda: client.sent)
    [[button]] = client.buttons[0]

    client.updates.put_nowait(
        [{"update_id": 1, "callback_query": {"id": "q", "data": button.callback_data, "message": {"chat": {"id": 42}}}}]
    )
    await _until(lambda: all(alert.acknowledged for alert in notifications._center.active_critical()))

    await notifications.aclose()
    assert len(client.sent) == 1


@pytest.mark.asyncio
async def test_stop_waits_for_a_confirmed_stop_all(tmp_path: Path, router: LogRouter, monkeypatch: Any) -> None:
    done: list[bool] = []
    started = asyncio.Event()

    async def slow_stop(*_args: object, **_kwargs: object) -> StopAllResult:
        started.set()
        await asyncio.sleep(0.1)
        done.append(True)
        return StopAllResult(started=("main (demo)",))

    monkeypatch.setattr(service, "stop_all_own_accounts", slow_stop)
    client = FakeClient()
    notifications = _start(tmp_path, router, client)
    chat = {"id": 42}
    client.updates.put_nowait([{"update_id": 1, "message": {"chat": chat, "text": "/stop_all"}}])
    await _until(lambda: client.sent)
    [confirm, _cancel] = client.buttons[0]
    client.updates.put_nowait(
        [{"update_id": 2, "callback_query": {"id": "q", "data": confirm[0].callback_data, "message": {"chat": chat}}}]
    )
    await asyncio.wait_for(started.wait(), timeout=3)

    await notifications.aclose()

    assert done == [True]


@pytest.mark.asyncio
async def test_dead_command_task_is_only_logged(tmp_path: Path, router: LogRouter, monkeypatch: Any) -> None:
    async def die(self: object) -> None:
        raise RuntimeError("bug in commands")

    monkeypatch.setattr(TelegramCommands, "run", die)
    client = FakeClient()
    notifications = _start(tmp_path, router, client)
    await asyncio.sleep(0.05)
    get_logger().critical("bot_task_died", bot_id="b")
    await _until(lambda: client.sent)  # сповіщення працюють далі
    await notifications.aclose()
    assert "telegram_task_died" in (tmp_path / "backend" / "app.log").read_text(encoding="utf-8")
