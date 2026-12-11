"""Підключення сповіщень у торговому процесі (ТЗ §12, T5.6): клієнт, центр, маршрутизація логу, опитувач угод і
вхідні дії (`commands.py`).

Задачі сповіщень не під наглядом торгового процесу: їхня смерть лише пишеться в лог. Зупинка йде паралельно із
зупинкою API і мусить вкластися в `STOP_BUDGET_MS` від початку зупинки процесу (`aclose(deadline_mono=)`), щоб не
з'їсти запас `BODY_STOP_TIMEOUT_MS` (5 с). Якщо Telegram уже не відповідає, доставки перед виходом не чекають.
Прийом команд зупиняється першим, а вже підтвердженого «Зупинити все» чекають (щонайменше `CLOSE_TIMEOUT_MS`):
обірваний запуск лишив би частину акаунтів без Emergency Stop.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Coroutine
from typing import Any, Final, Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import monotonic_ms
from app.core.config import Settings
from app.core.logging import SecretMasker, get_logger
from app.core.telegram import TelegramClient
from app.notify.center import AlertCenter, AlertSender
from app.notify.commands import CommandClient, TelegramCommands
from app.notify.display import origin_label
from app.notify.drift import DriftNotifier
from app.notify.router import LogRouter
from app.notify.stop_all import EmergencyLookup, stop_all_own_accounts
from app.notify.trades import TradeNotifier

# Скільки при зупинці чекати доставки ще не надісланих CRITICAL (напр. записаних перед самим виходом).
FLUSH_TIMEOUT_MS: Final = 1000
CLOSE_TIMEOUT_MS: Final = 500
# Від початку зупинки торгового процесу до кінця зупинки сповіщень (менше за `BODY_STOP_TIMEOUT_MS`).
STOP_BUDGET_MS: Final = 3000
# Навіть із вичерпаним бюджетом задачам і клієнту дається мить на закриття.
_MIN_CLOSE_MS: Final = 50
_FLUSH_POLL_MS: Final = 20

_log = get_logger("app.notify")


class SenderClient(AlertSender, CommandClient, Protocol):
    async def aclose(self) -> None: ...


class Notifications:
    def __init__(
        self,
        *,
        client: SenderClient,
        center: AlertCenter,
        trades: TradeNotifier,
        drift: DriftNotifier,
        router: LogRouter,
        commands: TelegramCommands,
    ) -> None:
        self._client = client
        self._center = center
        self._trades = trades
        self._drift = drift
        self._router = router
        self._commands = commands
        self._tasks: list[asyncio.Task[None]] = []
        self._command_task: asyncio.Task[None] | None = None

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        sessions: async_sessionmaker[AsyncSession],
        router: LogRouter,
        started_at_ms: int,
        emergency: EmergencyLookup,
        client: SenderClient | None = None,
    ) -> Notifications | None:
        """`None` — `TELEGRAM_*` не задані: нічого не підключається. `emergency` — задача Emergency Stop зібраного
        акаунта (для «Зупинити все»)."""
        token, chat_id, host_id = settings.telegram_bot_token, settings.telegram_chat_id, settings.host_id
        if token is None or chat_id is None or host_id is None:
            _log.info("telegram_disabled", hint="потрібні TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID і HOST_ID")
            return None
        sender = client if client is not None else TelegramClient(token=token, chat_id=chat_id)
        center = AlertCenter(
            sender,
            repeat_s=settings.critical_repeat_s,
            scrub=SecretMasker(settings.secret_values()).scrub_text,
            origin=origin_label(host_id),
        )
        trades = TradeNotifier(sessions, center, host_id=host_id, started_at_ms=started_at_ms)
        drift = DriftNotifier(sessions, center, started_at_ms=started_at_ms)
        commands = TelegramCommands(
            sender,
            chat_id=chat_id,
            host_id=host_id,
            acknowledge=center.acknowledge,
            stop_all=lambda: stop_all_own_accounts(sessions, host_id=host_id, emergency=emergency),
        )
        return cls(client=sender, center=center, trades=trades, drift=drift, router=router, commands=commands)

    @property
    def center(self) -> AlertCenter:
        """Центр сповіщень (для API: список CRITICAL і «Підтвердити», T6.1)."""
        return self._center

    def start(self) -> None:
        """Увімкнути маршрутизацію логу й запустити задачі відправки, опитування угод і drift, прийому команд."""
        self._router.attach(asyncio.get_running_loop(), self._center)
        for name, job in (
            ("telegram_center", self._center.run()),
            ("telegram_trades", self._trades.run()),
            ("telegram_drift", self._drift.run()),
        ):
            self._tasks.append(self._spawn(name, job))
        self._command_task = self._spawn("telegram_commands", self._commands.run())
        _log.info("telegram_enabled")

    def _spawn(self, name: str, job: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = asyncio.create_task(job, name=name)
        task.add_done_callback(self._task_done)
        return task

    async def aclose(self, *, deadline_mono: int | None = None) -> None:
        """Дослати невідправлені CRITICAL, зупинити задачі й закрити клієнт. Не кидає, крім скасування.

        `deadline_mono` (`monotonic_ms`) — спільна межа зупинки: кожен крок бере не більше, ніж лишилось.
        """

        def budget_s(limit_ms: int, floor_ms: int = 0) -> float:
            left = limit_ms if deadline_mono is None else min(limit_ms, deadline_mono - monotonic_ms())
            return max(floor_ms, left) / 1000

        try:
            if self._command_task is not None:
                self._command_task.cancel()
                self._tasks.append(self._command_task)
                self._command_task = None
            await self._commands.wait_stops(timeout_s=budget_s(STOP_BUDGET_MS, CLOSE_TIMEOUT_MS))
            await self._flush(budget_s(FLUSH_TIMEOUT_MS))
        finally:
            self._router.detach()
            for task in self._tasks:
                task.cancel()
            if self._tasks:
                await asyncio.wait(self._tasks, timeout=budget_s(CLOSE_TIMEOUT_MS, _MIN_CLOSE_MS))
            try:
                async with asyncio.timeout(budget_s(CLOSE_TIMEOUT_MS, _MIN_CLOSE_MS)):
                    await self._client.aclose()
            except Exception as exc:  # noqa: BLE001 — зупинка процесу не залежить від Telegram
                _log.warning("telegram_close_failed", error_type=type(exc).__name__)

    async def _flush(self, timeout_s: float) -> None:
        if not self._tasks or self._tasks[0].done():
            return
        await asyncio.sleep(0)  # колбеки маршрутизатора, поставлені перед зупинкою
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(timeout_s):
                # Опитування, а не подія: центр не має сигналу «все доставлено», а чекаємо лише при зупинці.
                # Telegram уже не відповідає (`failing`) — чекати нічого.
                while not self._center.failing and any(  # noqa: ASYNC110
                    a.deliveries == 0 and not a.acknowledged for a in self._center.active_critical()
                ):
                    await asyncio.sleep(_FLUSH_POLL_MS / 1000)

    def _task_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        error = task.exception()
        # Рівень не CRITICAL: власні події не маршрутизуються, а торгівля від сповіщень не залежить.
        _log.error(
            "telegram_task_died", task=task.get_name(), error_type=None if error is None else type(error).__name__
        )
