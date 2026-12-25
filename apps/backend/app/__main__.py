"""Торговий процес (бекенд): `python -m app` (ТЗ §6.4, §14, T0.6, T0.7).

Порядок старту: `Settings` → `configure_logging(process="backend")` → перевірка `API_TOKEN` і `HOST_ID` →
single-instance lock (`app/core/instance_lock.py`) → робота під lock (`run_exclusive`) до SIGTERM/SIGINT →
звільнення lock.
«Робота» — локальний API (`app/api/server.py`, T0.7) на `127.0.0.1:API_PORT`, стрічка каналів UI
(`app/api/sources.py`, T6.3) і, паралельно, торговий процес
(`app/trading/runtime.py`, T5.1): перевірка дозволів ключів (ТЗ §14, T3.6), акаунти цього комп'ютера з потоком,
захистом, Emergency Stop і звірками; цикли ботів — T5.2. Сповіщення й команди Telegram (`app/notify/service.py`,
T5.6) — якщо задано `TELEGRAM_*`: їхній збій торгівлю не зупиняє. Dead-man's switch (`app/core/heartbeat.py`, T5.7) —
якщо задано `HEARTBEAT_URL`: ping лише поки торговий цикл живий. Вік останньої резервної копії
(`app/jobs/backup_watch.py`, T5.21) — лише сповіщення. Лімітер REST торгового процесу (`RateLimiter`, роль `trading`) —
один на всю роботу; черга UID — на акаунт (T3.8).

`--force-takeover` — лише людиною з інтерактивного терміналу після перевірки, що старий процес не працює:
без TTY процес відмовляє ще до підключення до БД (прапорець у конфігу служби launchd/systemd вбивав би робочий
екземпляр при кожному перезапуску). Підтвердження — введення слова `TAKEOVER_WORD`.

Коди виходу — `EXIT_*` нижче (1 — необроблений виняток, 2 — помилка аргументів argparse).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys
import uuid
from collections.abc import Callable, Coroutine, Sequence
from datetime import UTC, datetime
from typing import Any, Final, TextIO

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.realtime import ChannelHub
from app.api.server import ApiBindError, serve_api
from app.api.sources import UiFeed
from app.core.clock import monotonic_ms, now_ms
from app.core.config import Settings
from app.core.db import create_engine, session_factory
from app.core.db_role import DbRoleCheckUnavailable, DbRoleUnsafe, ensure_app_role
from app.core.healthchecks import HeartbeatClient
from app.core.heartbeat import Heartbeat
from app.core.instance_lock import (
    InstanceLock,
    InstanceLockHeld,
    InstanceLockLost,
    InstanceLockUnavailable,
    LockHolder,
    TakeoverRefused,
    run_exclusive,
)
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.core.tty import interactive_terminal as _interactive_terminal
from app.core.tty import read_stdin_line as _read_stdin_line
from app.exchange.rate_limit import ProcessRole, RateLimiter
from app.jobs import backup_watch
from app.notify.router import LogRouter
from app.notify.service import STOP_BUDGET_MS, Notifications
from app.notify.stop_all import EmergencyLookup
from app.protection.emergency import EmergencyWaker
from app.trading.runtime import TradingRuntime

EXIT_OK: Final = 0  # завершення за сигналом
EXIT_LOCK_HELD: Final = 10  # lock тримає інший процес весь `LOCK_WAIT_S` — другий екземпляр не стартує
EXIT_DB_UNAVAILABLE: Final = 11  # БД недоступна весь `LOCK_WAIT_S`
EXIT_LOCK_LOST: Final = 12  # lock втрачено під час роботи (fail-closed: новий старт = звірка, ТЗ §11.1)
EXIT_TAKEOVER_REFUSED: Final = 13  # перехоплення не підтверджено/змінився власник, немає TTY або не записано аудит
EXIT_STOP_TIMEOUT: Final = 14  # після сигналу робота не зупинилась за BODY_STOP_TIMEOUT_MS — аварійне завершення
# Конфіг не дозволяє безпечний старт (немає API_TOKEN/HOST_ID/POSTGRES_APP_PASSWORD — до підключення до БД) або права
# ролі БД не ті, що задумано (`app/core/db_role.py`).
EXIT_CONFIG_INVALID: Final = 15
EXIT_API_BIND_FAILED: Final = 16  # 127.0.0.1:API_PORT зайнятий або недоступний — API (і процес) не стартує
EXIT_UNCAUGHT: Final = 1  # необроблений виняток (записується маскованим `uncaught_exception`)

TAKEOVER_WORD: Final = "TAKEOVER"
# Скільки чекати відповіді людини на запит перехоплення; мовчання = відмова (процес не висить вічно під PTY).
CONFIRM_TIMEOUT_S: Final = 120.0

_log = get_logger("app.main")


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    settings = Settings()
    # Маршрутизатор сповіщень: мовчить, доки `_work` не підключить його до центру (немає `TELEGRAM_*` — ніколи).
    router = LogRouter()
    configure_logging(settings, process="backend", tap=router)
    try:
        if settings.api_token is None:
            # Без токена API був би відкритий будь-якій сторінці браузера (ТЗ §14): не стартуємо взагалі.
            _log.error("api_token_missing", hint="задайте API_TOKEN у файлі змінних оточення (див. .env.example)")
            return EXIT_CONFIG_INVALID
        if settings.host_id is None:
            # HOST_ID входить у кожен clientOrderId і звіряється з `allowed_host_id` акаунта (ТЗ §6.4): без нього
            # не можна ні торгувати, ні навіть закрити позицію — процес не стартує.
            _log.error("host_id_missing", hint="задайте HOST_ID (2 символи [a-z0-9]) — див. .env.example")
            return EXIT_CONFIG_INVALID
        if settings.postgres_app_password is None:
            # Запасного варіанта «від власника БД» немає: журнали мовчки лишилися б без захисту (рішення 0069).
            _log.error(
                "database_password_missing",
                reason="POSTGRES_APP_PASSWORD",
                hint="задайте пароль ролі ctb_app і виконайте 02-app-role.sh — docs/runbooks/getting-started.md",
            )
            return EXIT_CONFIG_INVALID
        if args.force_takeover and not _interactive_terminal():
            _log.error("force_takeover_requires_tty")
            return EXIT_TAKEOVER_REFUSED
        code = asyncio.run(_run(settings, force_takeover=args.force_takeover, router=router))
        _log.info("backend_exit", exit_code=code)
        return code
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — записується маскованим логом (exc_info) і процес завершується з кодом 1
        # Записати маскованим ще до shutdown_logging(): після нього sys.excepthook знову стандартний і надрукував би
        # трасування разом із текстом винятку (URL, тіла запитів) без маскування.
        _log.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    # allow_abbrev=False: скорочення на кшталт `--force` не повинні вмикати перехоплення.
    parser = argparse.ArgumentParser(
        prog="python -m app",
        description="Торговий процес Crypto Trading Bot (ТЗ §6.4).",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--force-takeover",
        action="store_true",
        help=(
            "перехопити lock у сесії, що його тримає (лише з терміналу, після перевірки, що старий процес "
            "не працює; потребує введення TAKEOVER і пишеться в audit_log)"
        ),
    )
    return parser.parse_args(argv)


def _exit_stuck(reason: str) -> None:
    """Робота не зупинилась після скасування: аварійний вихід (ОС закриє сокет, сервер звільнить lock)."""
    code = EXIT_LOCK_LOST if reason == "lock_lost" else EXIT_STOP_TIMEOUT
    _log.critical("backend_stop_timeout", reason=reason, exit_code=code)
    shutdown_logging()
    os._exit(code)


async def _run(settings: Settings, *, force_takeover: bool, router: LogRouter) -> int:
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    if main_task is None:
        raise RuntimeError("_run має виконуватися як задача asyncio")
    stopping: list[str] = []

    def on_signal(sig: signal.Signals) -> None:
        if not stopping:
            stopping.append(sig.name)
            _log.info("shutdown_signal", signal=sig.name)
            main_task.cancel()

    signals = (signal.SIGTERM, signal.SIGINT)
    for sig in signals:
        loop.add_signal_handler(sig, on_signal, sig)
    lock = InstanceLock(settings.database_url())
    _log.info("backend_starting", lock_wait_s=settings.lock_wait_s, force_takeover=force_takeover)
    try:
        await lock.acquire(
            wait_ms=settings.lock_wait_s * 1000,
            takeover=confirm_takeover_on_tty if force_takeover else None,
        )
        await run_exclusive(lock, lambda: _work(settings, lock, router), on_stuck=_exit_stuck)
        return EXIT_OK
    except asyncio.CancelledError:
        if not stopping:
            raise
        return EXIT_OK
    except InstanceLockHeld:
        return EXIT_LOCK_HELD
    except DbRoleUnsafe:
        return EXIT_CONFIG_INVALID
    except (InstanceLockUnavailable, DbRoleCheckUnavailable):
        return EXIT_DB_UNAVAILABLE
    except InstanceLockLost:
        return EXIT_LOCK_LOST
    except TakeoverRefused:
        return EXIT_TAKEOVER_REFUSED
    except ApiBindError as exc:
        _log.error("api_bind_failed", port=exc.port, reason=exc.reason)
        return EXIT_API_BIND_FAILED
    except BaseExceptionGroup as errors:
        # Робота з вкладеною TaskGroup (T0.7, етап 5) може віддати втрату lock усередині групи.
        if errors.subgroup(InstanceLockLost) is not None:
            _log.critical("instance_lock_lost_in_group", error_types=[type(e).__name__ for e in errors.exceptions])
            return EXIT_LOCK_LOST
        raise
    finally:
        await lock.release()
        for sig in signals:
            loop.remove_signal_handler(sig)


async def _work(settings: Settings, lock: InstanceLock, router: LogRouter) -> None:
    """Робота під lock: API і, паралельно, торговий процес (`TradingRuntime`, T5.1): перевірка ключів, акаунти цього
    `HOST_ID`, супервізори Б1 і звірки (`docs/architecture/b2-bot.md`, розділ 4).

    Смерть API зупиняє процес цілком (рішення 0007). Збій збирання торгового процесу — теж: виняток летить назовні
    (`uncaught_exception`, код 1), новий старт іде через звірку (рішення власника 2026-11-27). Коли API завершується,
    торговий процес скасовують і дочікуються його зупинки — він не переживає роботу.

    Сповіщення стартують до торгового процесу (щоб не загубити його перші CRITICAL) і зупиняються після нього.
    """
    # Межа «перевірено цим процесом»: і для `GET /system/keys`, і для допуску ботів (`account_trading_block`), і час
    # старту процесу для звірок (`process_started_at_ms`).
    work_started_ms = now_ms()
    # Один лімітер на процес (частка IP `trading`, ТЗ §6.5): кожен акаунт — у своїй черзі `for_account` (T3.8).
    # Другий лімітер у тому самому процесі подвоїв би частку IP.
    limiter = RateLimiter.from_settings(settings, role=ProcessRole.TRADING)
    tasks: list[asyncio.Task[None]] = []
    engine = None
    notifications = None
    try:
        engine = create_engine(settings.database_url())
        # До першого ордера й запису: роль із зайвими чи забраними правами — старту немає (T0.14).
        await ensure_app_role(engine)
        sessions = session_factory(engine)
        # Хаб створюється до API і до потоків: обидва тримають той самий об'єкт (T6.3).
        hub = ChannelHub()
        feed = UiFeed(hub, sessions, None)
        runtime = TradingRuntime(
            settings,
            sessions=sessions,
            limiter=limiter,
            instance_lock=lock,
            process_started_at_ms=work_started_ms,
            on_mark=feed.note_mark,
        )

        def emergency(account_id: uuid.UUID) -> EmergencyWaker | None:
            account = runtime.accounts.get(account_id)
            return None if account is None else account.emergency

        notifications = _start_notifications(settings, sessions, router, work_started_ms, emergency)
        feed.set_alerts(None if notifications is None else notifications.center)
        trading = asyncio.create_task(runtime.run(), name="trading_runtime")
        heartbeat_task, heartbeat_view = _start_heartbeat(settings, runtime)
        if heartbeat_task is not None:
            tasks.append(heartbeat_task)  # зупиняється разом із роботою; її кінець роботу не завершує
        backup_task = _start_backup_watch(settings)
        if backup_task is not None:
            tasks.append(backup_task)  # так само
        api = asyncio.create_task(
            serve_api(
                settings,
                lock,
                keys_checked_since_ms=work_started_ms,
                trading=runtime,
                alerts=None if notifications is None else notifications.center,
                hub=hub,
                heartbeat=heartbeat_view,
            ),
            name="api",
        )
        ui_feed = asyncio.create_task(feed.run(), name="ui_feed")
        ui_feed.add_done_callback(_ui_feed_done)
        tasks += (api, trading, ui_feed)
        await asyncio.wait((api, trading), return_when=asyncio.FIRST_COMPLETED)
        if api.done():
            api.result()
            return
        trading.result()
        raise RuntimeError("торговий процес завершився без скасування")
    finally:
        # Обидві задачі зупиняються й дочікуються **до** виходу з роботи (тобто до звільнення lock), навіть коли API
        # упав винятком або скасування прийшло вже тут: інакше ES, PPM і звірки жили б після звільнення lock
        # (`run_exclusive`: body володіє своїми задачами; завислу зупинку обриває його `on_stuck`). Скасування
        # самої роботи перекидається після зупинки.
        cancelled = await _stop_tasks(tasks, notifications)
        try:
            await limiter.aclose()
        finally:
            if engine is not None:
                await engine.dispose()
        if cancelled:
            raise asyncio.CancelledError


def _start_notifications(
    settings: Settings,
    sessions: async_sessionmaker[AsyncSession],
    router: LogRouter,
    started_at_ms: int,
    emergency: EmergencyLookup,
) -> Notifications | None:
    """Сповіщення не є умовою торгівлі: збій їх підключення — лог `error`, процес працює без них."""
    try:
        notifications = Notifications.from_settings(
            settings, sessions=sessions, router=router, started_at_ms=started_at_ms, emergency=emergency
        )
        if notifications is not None:
            notifications.start()
        return notifications
    except Exception as exc:  # noqa: BLE001 — fail-open лише для сповіщень: захист і торгівля важливіші
        router.detach()
        _log.error("telegram_start_failed", error_type=type(exc).__name__)
        return None


def _start_heartbeat(settings: Settings, runtime: TradingRuntime) -> tuple[asyncio.Task[None] | None, Heartbeat | None]:
    """Dead-man's switch (T5.7): без `HEARTBEAT_URL` — не запускається. Не умова торгівлі: збій запуску чи смерть
    задачі лише в лозі (сервіс без ping-ів сам підніме тривогу).

    Друге значення — той самий об'єкт, що й задача: `GET /system/heartbeat` читає з нього час останнього
    доставленого ping. URL у це значення не входить.
    """
    url = settings.heartbeat_url
    if url is None:
        _log.info("heartbeat_disabled", hint="задайте HEARTBEAT_URL, щоб увімкнути dead-man's switch")
        return None, None
    try:
        beat = Heartbeat(HeartbeatClient(url=url), runtime.liveness_problems)
        task = asyncio.create_task(beat.run(), name="heartbeat")
        task.add_done_callback(_heartbeat_done)
        return task, beat
    except Exception as exc:  # noqa: BLE001 — fail-open лише для heartbeat: захист і торгівля важливіші
        _log.critical("heartbeat_start_failed", error_type=type(exc).__name__)
        return None, None


def _start_backup_watch(settings: Settings) -> asyncio.Task[None] | None:
    """Warning, коли свіжої резервної копії немає (T5.21). Лише сповіщення: збій запуску чи смерть задачі — у лозі."""
    try:
        if not backup_watch.enabled(settings):
            _log.info("backup_watch_disabled", hint="BACKUP_DIR порожній: копій БД немає, і про це не нагадуємо")
            return None
        task = asyncio.create_task(backup_watch.BackupWatch(settings).run(), name="backup_watch")
        task.add_done_callback(_backup_watch_done)
        return task
    except Exception as exc:  # noqa: BLE001 — fail-open лише для сповіщення: захист і торгівля важливіші
        _log.error("backup_watch_start_failed", error_type=type(exc).__name__)
        return None


def _backup_watch_done(task: asyncio.Task[None]) -> None:
    if task.cancelled():
        return
    error = task.exception()
    _log.error(
        "backup_watch_died",
        error_type=None if error is None else type(error).__name__,
        hint="про стару копію не нагадаємо до перезапуску процесу; торгівля й захист не зачеплені",
    )


def _ui_feed_done(task: asyncio.Task[None]) -> None:
    """Стрічка UI не є умовою торгівлі: її смерть лише в лозі, процес працює далі."""
    if task.cancelled():
        return
    error = task.exception()
    if error is None:
        return
    _log.error(
        "ui_feed_stopped",
        error_type=type(error).__name__,
        hint="канали UI мовчать до перезапуску процесу; торгівля й захист не зачеплені",
    )


def _heartbeat_done(task: asyncio.Task[None]) -> None:
    if task.cancelled():
        return
    error = task.exception()
    _log.critical(
        "heartbeat_task_died",
        error_type=None if error is None else type(error).__name__,
        hint="dead-man's switch не працює до перезапуску процесу; торгівля й захист не зачеплені",
    )


async def _stop_tasks(tasks: Sequence[asyncio.Task[None]], notifications: Notifications | None) -> bool:
    """Скасувати й дочекатися задач роботи. `True` — під час очікування скасували саму роботу (перекинути після).

    Виняток торгового процесу, якого ніхто не прочитав (API впав першим, збій зупинки), — у лог CRITICAL.
    Сповіщення зупиняються після торгового процесу (його CRITICAL зупинки ще доставляються), але паралельно з API:
    послідовно найгірша зупинка API разом із ними не вклалася б у `BODY_STOP_TIMEOUT_MS`.
    """
    deadline_mono = monotonic_ms() + STOP_BUDGET_MS
    for task in tasks:
        task.cancel()
    trading = [task for task in tasks if task.get_name() == "trading_runtime"]
    cancelled = await _wait_all(trading)
    for task in trading:
        if not task.cancelled() and task.exception() is not None:
            _log.critical("trading_runtime_failed", error_type=type(task.exception()).__name__)
    closing: list[asyncio.Task[None]] = []
    if notifications is not None:
        closing.append(asyncio.create_task(notifications.aclose(deadline_mono=deadline_mono), name="telegram_close"))
    cancelled = await _wait_all([*tasks, *closing]) or cancelled
    for task in closing:
        if not task.cancelled() and task.exception() is not None:
            _log.error("telegram_close_failed", error_type=type(task.exception()).__name__)
    return cancelled


async def _wait_all(tasks: Sequence[asyncio.Task[None]]) -> bool:
    """Дочекатися задач попри скасування самого очікування. `True` — скасування було."""
    cancelled = False
    while not all(task.done() for task in tasks):
        try:
            await asyncio.wait(tasks)
        except asyncio.CancelledError:
            cancelled = True
    return cancelled


async def confirm_takeover_on_tty(
    holders: Sequence[LockHolder],
    *,
    read_line: Callable[[], Coroutine[Any, Any, str]] | None = None,
    out: TextIO | None = None,
    timeout_s: float = CONFIRM_TIMEOUT_S,
) -> bool:
    """Показати власників lock і перехопити лише після введення `TAKEOVER_WORD`.

    Інша відповідь, EOF, помилка читання чи мовчання довше `timeout_s` — відмова.
    """
    stream = sys.stderr if out is None else out
    stream.write(_describe_holders(holders, timeout_s))
    stream.flush()
    try:
        async with asyncio.timeout(timeout_s):
            answer = await (read_line or _read_stdin_line)()
    except (EOFError, OSError, ValueError, TimeoutError) as exc:
        _log.warning("force_takeover_no_answer", error_type=type(exc).__name__)
        answer = ""
    confirmed = answer.strip() == TAKEOVER_WORD
    _log.warning("force_takeover_answer", confirmed=confirmed)
    return confirmed


def _iso(ms: int | None) -> str:
    return "?" if ms is None else datetime.fromtimestamp(ms / 1000, tz=UTC).isoformat(timespec="seconds")


def _describe_holders(holders: Sequence[LockHolder], timeout_s: float) -> str:
    lines = ["", "УВАГА: lock торгового процесу тримає інша сесія PostgreSQL:"]
    for h in holders:
        os_pid = "невідомо" if h.client_os_pid is None else str(h.client_os_pid)
        lines.append(
            f"  сесія pid={h.session_pid}, процес ОС pid={os_pid}, application_name={h.application_name!r}, "
            f"користувач={h.usename}, стан={h.state}, старт сесії={_iso(h.backend_start_ms)}"
        )
        if h.client_os_pid is not None:
            lines.append(f"  перевірка процесу: ps -p {h.client_os_pid}")
    lines += [
        "Перехоплення завершить цю сесію. Якщо старий процес ще працює, він втратить lock і завершиться,",
        "але до того може встигнути надіслати ордер. Продовжуйте, лише якщо впевнені, що він не працює.",
        f"Введіть {TAKEOVER_WORD}, щоб перехопити lock (будь-що інше або мовчання {timeout_s:.0f} с — відмова): ",
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    sys.exit(main())
