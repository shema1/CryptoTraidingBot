"""Торговий процес `python -m app` (T0.6, T0.7): аргументи, коди виходу, підтвердження `--force-takeover`, API.

Без БД: `InstanceLock` і `run_exclusive` підмінені. Реальні процеси — `tests/db/test_instance_lock_process.py`.
"""

from __future__ import annotations

import asyncio
import io
import os
import secrets
import sys
import uuid
from collections.abc import Callable, Coroutine, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest

from app import __main__ as backend
from app.api.server import ApiBindError
from app.core.config import Settings
from app.core.db_role import DbRoleCheckUnavailable, DbRoleUnsafe
from app.core.instance_lock import (
    InstanceLockHeld,
    InstanceLockLost,
    InstanceLockUnavailable,
    LockHolder,
    TakeoverRefused,
)
from app.exchange.rate_limit import (
    IP_REQUESTS,
    BybitHost,
    EndpointGroup,
    ProcessRole,
    RateLimiter,
    RateLimiterError,
    RequestPriority,
    share_capacity,
)
from tests.conftest import FAKE_NOW_MS

ACCOUNT_ID = uuid.UUID("11111111-1111-1111-1111-111111111111")

HOLDER = LockHolder(
    session_pid=777,
    application_name="ctb-backend pid=4321",
    client_os_pid=4321,
    client_addr="172.18.0.1",
    client_port=55210,
    backend_start_ms=1_767_225_000_000,
    state="idle",
    state_change_ms=1_767_225_000_500,
    usename="ctb",
)


HEARTBEAT_PLACEHOLDER = "https://hc.example.invalid/ping/test-only"
# Справжня функція (фікстура `_env` підміняє її для решти тестів).
_REAL_START_HEARTBEAT = backend._start_heartbeat


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("LOG_CONSOLE", "false")
    monkeypatch.setenv("POSTGRES_APP_PASSWORD", "unit-test-only")
    monkeypatch.setenv("LOCK_WAIT_S", "7")
    monkeypatch.setenv("API_TOKEN", secrets.token_urlsafe(32))
    monkeypatch.setenv("HOST_ID", "zq")
    # Заглушки перекривають `.env` розробника: тест не має ні писати в його Telegram, ні залежати від того, чи там
    # заповнено обидві змінні. Самі сповіщення вимкнені; тести, яким вони потрібні, підставляють свої.
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "100000:" + "placeholder-token-for-tests-000000")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "1")
    monkeypatch.setattr(backend.Notifications, "from_settings", lambda settings, **kwargs: None)
    # Так само heartbeat (T5.7): справжній URL з `.env` не має отримувати ping-и тестового процесу.
    monkeypatch.setenv("HEARTBEAT_URL", HEARTBEAT_PLACEHOLDER)
    # Як справжня функція без HEARTBEAT_URL: пара `(task, view)` порожня (з T6.7 `_work` розпаковує пару).
    monkeypatch.setattr(backend, "_start_heartbeat", lambda settings, runtime: (None, None))

    # БД тут немає: права ролі перевіряє `tests/db/test_app_role.py`, а реакцію процесу — тести T0.14 нижче.
    async def role_ok(engine: object) -> None:
        return None

    monkeypatch.setattr(backend, "ensure_app_role", role_ok)


class FakeLock:
    # Журнал створених екземплярів і помилка наступного acquire — скидаються фікстурою `fake_lock`.
    instances: ClassVar[list[FakeLock]] = []
    next_error: ClassVar[BaseException | None] = None

    def __init__(self, url: object, **kwargs: object) -> None:
        self.error: BaseException | None = None
        self.acquire_calls: list[dict[str, object]] = []
        self.released = False
        FakeLock.instances.append(self)

    async def acquire(self, *, wait_ms: int, takeover: object = None) -> None:
        self.acquire_calls.append({"wait_ms": wait_ms, "takeover": takeover})
        if FakeLock.next_error is not None:
            raise FakeLock.next_error

    async def release(self) -> None:
        self.released = True


@pytest.fixture
def fake_lock(monkeypatch: pytest.MonkeyPatch) -> type[FakeLock]:
    FakeLock.instances = []
    FakeLock.next_error = None
    monkeypatch.setattr(backend, "InstanceLock", FakeLock)
    return FakeLock


def _exclusive_raising(error: BaseException) -> Callable[..., Coroutine[Any, Any, None]]:
    async def run_exclusive(lock: object, body: object, **kwargs: object) -> None:
        raise error

    return run_exclusive


def test_force_takeover_without_tty_is_refused_before_touching_db(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO(""))
    monkeypatch.setattr(backend, "_interactive_terminal", lambda: False)

    def no_db(*args: object, **kwargs: object) -> None:
        raise AssertionError("без TTY підключення до БД не повинно відбуватися")

    monkeypatch.setattr(backend, "InstanceLock", no_db)
    assert backend.main(["--force-takeover"]) == backend.EXIT_TAKEOVER_REFUSED


def test_unknown_argument_is_usage_error() -> None:
    with pytest.raises(SystemExit) as info:
        backend.main(["--force"])
    assert info.value.code == 2


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (InstanceLockHeld((HOLDER,)), backend.EXIT_LOCK_HELD),
        (InstanceLockUnavailable("ConnectionRefusedError"), backend.EXIT_DB_UNAVAILABLE),
        (TakeoverRefused("not_confirmed"), backend.EXIT_TAKEOVER_REFUSED),
    ],
)
def test_acquire_failures_map_to_exit_codes(fake_lock: type[FakeLock], error: BaseException, code: int) -> None:
    fake_lock.next_error = error
    assert backend.main([]) == code
    (lock,) = fake_lock.instances
    assert lock.acquire_calls == [{"wait_ms": 7000, "takeover": None}]
    assert lock.released is True


def test_lost_lock_maps_to_exit_code_and_releases(fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backend, "run_exclusive", _exclusive_raising(InstanceLockLost("connection_closed")))
    assert backend.main([]) == backend.EXIT_LOCK_LOST
    assert fake_lock.instances[0].released is True


def test_exit_codes_are_distinct() -> None:
    codes = [
        backend.EXIT_OK,
        backend.EXIT_LOCK_HELD,
        backend.EXIT_DB_UNAVAILABLE,
        backend.EXIT_LOCK_LOST,
        backend.EXIT_TAKEOVER_REFUSED,
        backend.EXIT_STOP_TIMEOUT,
        backend.EXIT_CONFIG_INVALID,
        backend.EXIT_API_BIND_FAILED,
    ]
    assert len(set(codes)) == len(codes)
    assert backend.EXIT_OK == 0
    assert backend.EXIT_UNCAUGHT == 1
    assert all(2 < code < 126 for code in codes[1:])  # не 1 (необроблений виняток), не 2 (argparse), не сигнали


# --- локальний API (T0.7) ---


def test_missing_api_token_refuses_start_before_lock(
    fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("API_TOKEN")
    # Без файла змінних розробника: там токен може бути.
    monkeypatch.setattr(backend, "Settings", lambda: Settings(_env_file=None))
    assert backend.main([]) == backend.EXIT_CONFIG_INVALID
    assert fake_lock.instances == []


def test_missing_api_token_is_checked_before_takeover(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("API_TOKEN")
    monkeypatch.setattr(backend, "Settings", lambda: Settings(_env_file=None))
    monkeypatch.setattr(backend, "_interactive_terminal", lambda: True)

    def no_db(*args: object, **kwargs: object) -> None:
        raise AssertionError("без API_TOKEN підключення до БД не повинно відбуватися")

    monkeypatch.setattr(backend, "InstanceLock", no_db)
    assert backend.main(["--force-takeover"]) == backend.EXIT_CONFIG_INVALID


def test_api_bind_failure_maps_to_exit_code_and_releases(
    fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backend, "run_exclusive", _exclusive_raising(ApiBindError(8000, "EADDRINUSE")))
    assert backend.main([]) == backend.EXIT_API_BIND_FAILED
    assert fake_lock.instances[0].released is True


def test_missing_host_id_refuses_start_before_lock(fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch) -> None:
    """T3.6: без HOST_ID не зібрати жодного clientOrderId і не звірити `allowed_host_id` — процес не стартує."""
    monkeypatch.delenv("HOST_ID")
    monkeypatch.setattr(backend, "Settings", lambda: Settings(_env_file=None))
    assert backend.main([]) == backend.EXIT_CONFIG_INVALID
    assert fake_lock.instances == []


def test_missing_app_password_refuses_start_before_lock(
    fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch
) -> None:
    """T0.14: пароль власника запасним варіантом не є — журнали лишилися б без захисту."""
    monkeypatch.delenv("POSTGRES_APP_PASSWORD")
    monkeypatch.setenv("POSTGRES_PASSWORD", "owner-password-is-set")
    monkeypatch.setattr(backend, "Settings", lambda: Settings(_env_file=None))
    assert backend.main([]) == backend.EXIT_CONFIG_INVALID
    assert fake_lock.instances == []


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (DbRoleUnsafe([("superuser", "ctb")]), backend.EXIT_CONFIG_INVALID),
        (DbRoleCheckUnavailable("TimeoutError"), backend.EXIT_DB_UNAVAILABLE),
    ],
    ids=["unsafe-role", "check-failed"],
)
def test_role_check_stops_the_start_before_any_work(
    fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch, error: Exception, code: int
) -> None:
    """T0.14: під lock, але до API, runtime та ордерів."""

    async def failing(engine: object) -> None:
        raise error

    def no_work(*args: object, **kwargs: object) -> None:
        raise AssertionError("робота не має початися")

    monkeypatch.setattr(backend, "ensure_app_role", failing)
    monkeypatch.setattr(backend, "TradingRuntime", no_work)
    monkeypatch.setattr(backend, "serve_api", no_work)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == code
    assert fake_lock.instances[0].released is True


class FakeRuntime:
    """`TradingRuntime` без БД і біржі: записує аргументи, `run()` чекає скасування або кидає `error`."""

    instances: ClassVar[list[FakeRuntime]] = []
    error: ClassVar[BaseException | None] = None
    # Ставиться, коли зупинка runtime почалась (тест скасовує роботу саме в цей момент).
    stopping: ClassVar[asyncio.Event]

    def __init__(self, settings: Settings, **kwargs: Any) -> None:
        self.settings = settings
        self.kwargs = kwargs
        self.cancelled = False
        self.accounts: dict[uuid.UUID, Any] = {}
        # Чи був lock ще не звільнений, коли зупинка runtime завершилась (зупинка — до звільнення lock).
        self.stopped_before_release: bool | None = None
        FakeRuntime.instances.append(self)

    async def run(self) -> None:
        await asyncio.sleep(0)
        if FakeRuntime.error is not None:
            raise FakeRuntime.error
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled = True
            FakeRuntime.stopping.set()
            for _ in range(5):
                await asyncio.sleep(0)  # зупинка задач акаунтів займає кілька тіків
            self.stopped_before_release = not FakeLock.instances[0].released
            raise


@pytest.fixture
def fake_runtime(monkeypatch: pytest.MonkeyPatch) -> type[FakeRuntime]:
    FakeRuntime.instances = []
    FakeRuntime.error = None
    FakeRuntime.stopping = asyncio.Event()
    monkeypatch.setattr(backend, "TradingRuntime", FakeRuntime)
    return FakeRuntime


async def _run_body(lock: object, body: Callable[[], Coroutine[Any, Any, None]], **kwargs: object) -> None:
    await body()


def test_api_gets_no_alert_center_without_telegram(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Без `TELEGRAM_*` центру немає: API отримує `alerts=None` (503), але торговий процес є."""
    api_kwargs: list[dict[str, object]] = []

    async def fake_serve_api(settings: Settings, lock: object, **kwargs: object) -> None:
        api_kwargs.append(kwargs)
        await asyncio.sleep(0)

    monkeypatch.setattr(backend, "serve_api", fake_serve_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_OK
    assert api_kwargs[0]["alerts"] is None
    assert api_kwargs[0]["trading"] is fake_runtime.instances[0]


def test_work_under_lock_is_the_api_server_and_the_trading_runtime(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    served: list[tuple[Settings, object]] = []
    since: list[object] = []
    hubs: list[object] = []

    async def fake_serve_api(settings: Settings, lock: object, **kwargs: object) -> None:
        await asyncio.sleep(0)  # торговий процес іде паралельно з API, а не замість нього
        served.append((settings, lock))
        since.append(kwargs.get("keys_checked_since_ms"))
        hubs.append(kwargs.get("hub"))

    monkeypatch.setattr(backend, "serve_api", fake_serve_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_OK
    ((settings, lock),) = served
    assert lock is fake_lock.instances[0]
    assert settings.api_token is not None
    (runtime,) = fake_runtime.instances
    assert runtime.settings is settings
    # Той самий lock (gate: `ensure_held`) і та сама межа «перевірено цим процесом», що для `/system/keys`.
    assert runtime.kwargs["instance_lock"] is lock
    assert runtime.kwargs["process_started_at_ms"] == FAKE_NOW_MS
    assert since == [FAKE_NOW_MS]
    # Той самий хаб, що в API і в стрічці цін (T6.3): runtime отримує `note_mark` цієї стрічки.
    on_mark = runtime.kwargs["on_mark"]
    assert getattr(on_mark, "__self__", None) is not None
    assert on_mark.__self__.hub is hubs[0]
    # API завершився — торговий процес скасовано й дочекано.
    assert runtime.cancelled is True
    # Один лімітер торгового процесу (частка `trading`) на всю роботу; закривається разом із нею (T3.8).
    limiter = runtime.kwargs["limiter"]
    assert isinstance(limiter, RateLimiter)
    assert limiter.role is ProcessRole.TRADING
    assert limiter.ip_capacity == share_capacity(IP_REQUESTS, settings.rate_limit_share_trading_pct)

    async def acquire_after_stop() -> None:
        await limiter.for_public(BybitHost.MAINNET).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)

    with pytest.raises(RateLimiterError, match="закрито"):
        asyncio.run(acquire_after_stop())


def test_api_failure_stops_the_trading_runtime_before_the_lock_is_released(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Смерть API зупиняє процес (рішення 0007), але runtime (ES, PPM, звірки) зупиняється й дочікується ще під lock."""

    async def failing_api(settings: Settings, lock: object, **_: object) -> None:
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        raise ApiBindError(8000, "busy")

    monkeypatch.setattr(backend, "serve_api", failing_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_API_BIND_FAILED
    (runtime,) = fake_runtime.instances
    assert runtime.cancelled is True
    assert runtime.stopped_before_release is True
    assert fake_lock.instances[0].released is True
    limiter = runtime.kwargs["limiter"]

    async def acquire_after_stop() -> None:
        await limiter.for_public(BybitHost.MAINNET).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)

    with pytest.raises(RateLimiterError, match="закрито"):
        asyncio.run(acquire_after_stop())


def test_cancel_during_runtime_stop_still_waits_for_the_runtime_before_the_lock_is_released(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    """API упав, runtime зупиняється — і саме тоді приходить SIGTERM або втрата lock (скасування роботи). Робота все
    одно дочікується runtime, закриває лімітер і лише потім віддає скасування (рецензія T5.1 2/3)."""
    order: list[str] = []

    async def failing_api(settings: Settings, lock: object, **_: object) -> None:
        await asyncio.sleep(0)
        raise ApiBindError(8000, "busy")

    async def run_exclusive(lock: object, body: Callable[[], Coroutine[Any, Any, None]], **kwargs: object) -> None:
        work = asyncio.ensure_future(body())
        await FakeRuntime.stopping.wait()
        work.cancel()
        try:
            await work
        except asyncio.CancelledError:
            order.append("work_cancelled")

    monkeypatch.setattr(backend, "serve_api", failing_api)
    monkeypatch.setattr(backend, "run_exclusive", run_exclusive)
    assert backend.main([]) == backend.EXIT_OK
    (runtime,) = fake_runtime.instances
    assert runtime.stopped_before_release is True
    assert order == ["work_cancelled"]
    limiter = runtime.kwargs["limiter"]

    async def acquire_after_stop() -> None:
        await limiter.for_public(BybitHost.MAINNET).acquire(priority=RequestPriority.DATA, group=EndpointGroup.MARKET)

    with pytest.raises(RateLimiterError, match="закрито"):
        asyncio.run(acquire_after_stop())


def test_trading_runtime_failure_stops_the_process_and_the_api(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Збій збирання торгового процесу завершує процес (код 1), API скасовується (рішення власника 2026-11-27)."""
    cancelled: list[bool] = []

    async def hanging_api(settings: Settings, lock: object, **_: object) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    fake_runtime.error = OSError("db down")
    monkeypatch.setattr(backend, "serve_api", hanging_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_UNCAUGHT
    assert cancelled == [True]
    assert fake_lock.instances[0].released is True


# --- підтвердження --force-takeover ---


class FakeNotifications:
    """`Notifications` без мережі: фіксує порядок відносно runtime і звільнення lock."""

    instances: ClassVar[list[FakeNotifications]] = []

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.started = False
        # Закрито, коли торговий процес уже зупинений, а lock ще не звільнений.
        self.closed_after_runtime_before_release: bool | None = None
        # Центр сповіщень, який `_work` передає в API (T6.1).
        self.center = object()

    def start(self) -> None:
        self.started = True

    async def aclose(self, *, deadline_mono: int | None = None) -> None:
        self.deadline_mono = deadline_mono
        self.closed_after_runtime_before_release = (
            FakeRuntime.instances[0].cancelled and not FakeLock.instances[0].released
        )


def test_notifications_start_with_the_runtime_and_stop_after_it(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    FakeNotifications.instances = []

    def from_settings(settings: Settings, **kwargs: Any) -> FakeNotifications:
        value = FakeNotifications(**kwargs)
        FakeNotifications.instances.append(value)
        return value

    api_kwargs: list[dict[str, object]] = []

    async def fake_serve_api(settings: Settings, lock: object, **kwargs: object) -> None:
        api_kwargs.append(kwargs)
        await asyncio.sleep(0.01)

    monkeypatch.setattr(backend.Notifications, "from_settings", from_settings)
    monkeypatch.setattr(backend, "serve_api", fake_serve_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_OK
    (notifications,) = FakeNotifications.instances
    # API отримує той самий торговий процес і центр сповіщень (T6.1).
    assert api_kwargs[0]["trading"] is FakeRuntime.instances[0]
    assert api_kwargs[0]["alerts"] is notifications.center
    assert notifications.started
    assert notifications.closed_after_runtime_before_release is True
    assert notifications.kwargs["started_at_ms"] == FAKE_NOW_MS
    # «Зупинити все» з Telegram будить задачу Emergency Stop зібраного акаунта; не зібраний — `None`.
    emergency = notifications.kwargs["emergency"]
    task = object()
    FakeRuntime.instances[0].accounts = {ACCOUNT_ID: SimpleNamespace(emergency=task)}
    assert emergency(ACCOUNT_ID) is task
    assert emergency(uuid.uuid4()) is None


def test_notifications_stop_in_parallel_with_a_slow_api(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Повільна зупинка API не додається до зупинки сповіщень (інакше разом — понад `BODY_STOP_TIMEOUT_MS`)."""
    order: list[str] = []

    class Closing(FakeNotifications):
        async def aclose(self, *, deadline_mono: int | None = None) -> None:
            assert deadline_mono is not None
            assert FakeRuntime.instances[0].cancelled
            order.append("notifications_closed")

    async def slow_api(settings: Settings, lock: object, **kwargs: object) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.sleep(0.05)
            order.append("api_stopped")
            raise

    async def cancel_soon(lock: object, body: Callable[[], Coroutine[Any, Any, None]], **kwargs: object) -> None:
        task = asyncio.create_task(body())
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    monkeypatch.setattr(backend.Notifications, "from_settings", lambda settings, **kwargs: Closing(**kwargs))
    monkeypatch.setattr(backend, "serve_api", slow_api)
    monkeypatch.setattr(backend, "run_exclusive", cancel_soon)
    assert backend.main([]) == backend.EXIT_OK
    assert order == ["notifications_closed", "api_stopped"]


def test_broken_notifications_setup_does_not_stop_trading(
    fake_lock: type[FakeLock], fake_runtime: type[FakeRuntime], monkeypatch: pytest.MonkeyPatch
) -> None:
    def from_settings(settings: Settings, **kwargs: Any) -> None:
        raise RuntimeError("bug in notifications setup")

    async def fake_serve_api(settings: Settings, lock: object, **kwargs: object) -> None:
        await asyncio.sleep(0.01)

    monkeypatch.setattr(backend.Notifications, "from_settings", from_settings)
    monkeypatch.setattr(backend, "serve_api", fake_serve_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_OK
    (runtime,) = fake_runtime.instances
    assert runtime.cancelled is True


class FakeHeartbeat:
    instances: ClassVar[list[FakeHeartbeat]] = []
    error: ClassVar[BaseException | None] = None

    def __init__(self, client: object, probe: Callable[[], object]) -> None:
        self.probe = probe
        self.running = False
        self.stopped_before_release: bool | None = None
        FakeHeartbeat.instances.append(self)

    async def run(self) -> None:
        self.running = True
        if FakeHeartbeat.error is not None:
            raise FakeHeartbeat.error
        try:
            await asyncio.Event().wait()
        finally:
            self.stopped_before_release = not FakeLock.instances[0].released


@pytest.mark.parametrize("error", [None, RuntimeError("bug in heartbeat")], ids=["works", "dies"])
def test_heartbeat_runs_beside_the_trading_runtime_and_never_stops_it(
    fake_lock: type[FakeLock],
    fake_runtime: type[FakeRuntime],
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException | None,
) -> None:
    FakeHeartbeat.instances = []
    FakeHeartbeat.error = error
    alive_after: list[bool] = []

    async def fake_serve_api(settings: Settings, lock: object, **kwargs: object) -> None:
        await asyncio.sleep(0.02)
        alive_after.append(not FakeRuntime.instances[0].cancelled)

    def liveness_problems(self: FakeRuntime) -> tuple[str, ...]:
        return ()

    died: list[str] = []
    monkeypatch.setattr(backend._log, "critical", lambda event, **fields: died.append(event))
    monkeypatch.setattr(FakeRuntime, "liveness_problems", liveness_problems, raising=False)
    monkeypatch.setattr(backend, "_start_heartbeat", _REAL_START_HEARTBEAT)
    monkeypatch.setattr(backend, "Heartbeat", FakeHeartbeat)
    monkeypatch.setattr(backend, "serve_api", fake_serve_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_OK
    (beat,) = FakeHeartbeat.instances
    assert beat.running
    # Проба — живість саме цього торгового процесу.
    assert beat.probe == FakeRuntime.instances[0].liveness_problems  # type: ignore[attr-defined]
    # Смерть heartbeat не зупинила ні API, ні торговий процес.
    assert alive_after == [True]
    assert died == ([] if error is None else ["heartbeat_task_died"])
    if error is None:
        assert beat.stopped_before_release is True


def test_heartbeat_is_off_without_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HEARTBEAT_URL")
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    assert _REAL_START_HEARTBEAT(settings, None) == (None, None)  # type: ignore[arg-type]


class FakeBackupWatch:
    instances: ClassVar[list[FakeBackupWatch]] = []
    run_error: ClassVar[BaseException | None] = None
    init_error: ClassVar[BaseException | None] = None

    def __init__(self, settings: Settings) -> None:
        if FakeBackupWatch.init_error is not None:
            raise FakeBackupWatch.init_error
        self.stopped_before_release: bool | None = None
        FakeBackupWatch.instances.append(self)

    async def run(self) -> None:
        if FakeBackupWatch.run_error is not None:
            raise FakeBackupWatch.run_error
        try:
            await asyncio.Event().wait()
        finally:
            self.stopped_before_release = not FakeLock.instances[0].released


@pytest.mark.parametrize(
    ("init_error", "run_error", "logged"),
    [
        (None, None, []),
        (None, RuntimeError("bug"), ["backup_watch_died"]),
        (RuntimeError("bug"), None, ["backup_watch_start_failed"]),
    ],
    ids=["works", "dies", "does-not-start"],
)
def test_backup_watch_never_stops_the_trading_runtime(
    fake_lock: type[FakeLock],
    fake_runtime: type[FakeRuntime],
    monkeypatch: pytest.MonkeyPatch,
    init_error: BaseException | None,
    run_error: BaseException | None,
    logged: list[str],
) -> None:
    FakeBackupWatch.instances = []
    FakeBackupWatch.init_error = init_error
    FakeBackupWatch.run_error = run_error
    alive_after: list[bool] = []

    async def fake_serve_api(settings: Settings, lock: object, **kwargs: object) -> None:
        await asyncio.sleep(0.02)
        alive_after.append(not FakeRuntime.instances[0].cancelled)

    errors: list[str] = []
    monkeypatch.setattr(backend._log, "error", lambda event, **fields: errors.append(event))
    # `_env` задає HEARTBEAT_URL, тож перевірка ввімкнена й без BACKUP_DIR.
    monkeypatch.setattr(backend.backup_watch, "BackupWatch", FakeBackupWatch)
    monkeypatch.setattr(backend, "serve_api", fake_serve_api)
    monkeypatch.setattr(backend, "run_exclusive", _run_body)
    assert backend.main([]) == backend.EXIT_OK
    assert alive_after == [True]
    assert errors == logged
    if not logged:
        (watch,) = FakeBackupWatch.instances
        assert watch.stopped_before_release is True


def test_backup_watch_is_off_on_a_development_machine(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HEARTBEAT_URL", "BACKUP_DIR", "BYBIT_LIVE_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    assert backend._start_backup_watch(Settings(_env_file=None)) is None  # type: ignore[call-arg]


def _reader(answer: str | BaseException) -> Callable[[], Coroutine[Any, Any, str]]:
    async def read_line() -> str:
        if isinstance(answer, BaseException):
            raise answer
        return answer

    return read_line


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ("TAKEOVER", True),
        ("TAKEOVER\n", True),
        ("  TAKEOVER  ", True),
        ("takeover", False),
        ("yes", False),
        ("y", False),
        ("", False),
        (EOFError(), False),
    ],
)
async def test_takeover_needs_exact_word(answer: str | BaseException, expected: bool) -> None:
    out = io.StringIO()
    confirmed = await backend.confirm_takeover_on_tty([HOLDER], read_line=_reader(answer), out=out)
    assert confirmed is expected


@pytest.mark.asyncio
async def test_takeover_prompt_describes_holder() -> None:
    out = io.StringIO()
    holders: Sequence[LockHolder] = [HOLDER]
    await backend.confirm_takeover_on_tty(holders, read_line=_reader("no"), out=out)
    text = out.getvalue()
    assert "777" in text  # pid сесії PostgreSQL
    assert "4321" in text  # pid процесу ОС з application_name
    assert "TAKEOVER" in text


# --- рев'ю T0.6 ---


def test_uncaught_exception_is_logged_masked_not_printed_raw(
    fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("LOG_CONSOLE", "true")
    db_password = os.environ["POSTGRES_APP_PASSWORD"]
    fake_lock.next_error = RuntimeError(f"boom postgresql://ctb:{db_password}@127.0.0.1/ctb and plain {db_password}")

    assert backend.main([]) == backend.EXIT_UNCAUGHT

    err = capfd.readouterr().err
    assert db_password not in err
    assert "uncaught_exception" in err
    errors_log = (tmp_path / "logs" / "backend" / "errors.log").read_text(encoding="utf-8")
    assert "uncaught_exception" in errors_log
    assert "RuntimeError" in errors_log
    assert db_password not in errors_log
    assert fake_lock.instances[0].released is True


def test_lost_lock_inside_exception_group_maps_to_lock_lost(
    fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch
) -> None:
    group = ExceptionGroup("робота", [InstanceLockLost("lock_not_held"), ValueError("паралельна помилка")])
    monkeypatch.setattr(backend, "run_exclusive", _exclusive_raising(group))
    assert backend.main([]) == backend.EXIT_LOCK_LOST


def test_takeover_flag_on_terminal_passes_interactive_confirmation(
    fake_lock: type[FakeLock], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backend, "_interactive_terminal", lambda: True)
    fake_lock.next_error = TakeoverRefused("not_confirmed")

    assert backend.main(["--force-takeover"]) == backend.EXIT_TAKEOVER_REFUSED
    assert fake_lock.instances[0].acquire_calls == [{"wait_ms": 7000, "takeover": backend.confirm_takeover_on_tty}]


def test_interactive_terminal_needs_both_stdin_and_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    class Tty(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr(sys, "stdin", Tty())
    monkeypatch.setattr(sys, "stderr", io.StringIO())  # запит пішов би у файл — людина його не побачить
    assert backend._interactive_terminal() is False
    monkeypatch.setattr(sys, "stderr", Tty())
    assert backend._interactive_terminal() is True


@pytest.mark.asyncio
async def test_takeover_confirmation_times_out_as_refusal() -> None:
    async def silent() -> str:
        await asyncio.Event().wait()
        return backend.TAKEOVER_WORD

    confirmed = await backend.confirm_takeover_on_tty([HOLDER], read_line=silent, out=io.StringIO(), timeout_s=0.01)
    assert confirmed is False


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [OSError("stdin"), ValueError("closed file")])
async def test_takeover_confirmation_read_error_is_refusal(error: BaseException) -> None:
    confirmed = await backend.confirm_takeover_on_tty([HOLDER], read_line=_reader(error), out=io.StringIO())
    assert confirmed is False


class _Exited(Exception):
    def __init__(self, code: int) -> None:
        self.code = code


@pytest.mark.parametrize(
    ("reason", "code"), [("lock_lost", backend.EXIT_LOCK_LOST), ("shutdown", backend.EXIT_STOP_TIMEOUT)]
)
def test_stuck_body_exits_hard_with_code(monkeypatch: pytest.MonkeyPatch, reason: str, code: int) -> None:
    def fake_exit(exit_code: int) -> None:
        raise _Exited(exit_code)

    monkeypatch.setattr(backend.os, "_exit", fake_exit)
    with pytest.raises(_Exited) as info:
        backend._exit_stuck(reason)
    assert info.value.code == code
