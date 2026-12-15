"""Залежності обробників API (T0.7): контекст процесу, lock торгового процесу, ping БД."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Protocol

from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.audit import AuditWriter
from app.api.confirm_guard import ConfirmationGuard
from app.api.control import AlertsControl, TradingControl
from app.api.errors import ApiError, ErrorCode
from app.api.idempotency import IdempotencyStore
from app.api.realtime import ChannelHub
from app.api.research_cache import ResearchCache
from app.core.clock import monotonic_ms, now_ms
from app.core.code_version import UNKNOWN_VERSION, CodeVersion
from app.core.config import Settings
from app.core.instance_lock import InstanceLockLost
from app.exchange.accounts import AccountKeyStatus
from app.ml.artifacts import load_registered_model
from app.trading.bot_control import ModelLoader

# Перевірка БД для health: `SELECT 1`; помилка або виняток — БД недоступна.
DbPing = Callable[[], Awaitable[None]]
# Стан ключів акаунтів для `GET /system/keys` (`app.exchange.accounts.key_statuses`), без самих ключів.
KeyStatusReader = Callable[[], Awaitable[Sequence[AccountKeyStatus]]]


class LockState(Protocol):
    """Стан single-instance lock (`app.core.instance_lock.InstanceLock`)."""

    @property
    def held(self) -> bool: ...

    def ensure_held(self) -> None: ...


class HeartbeatView(Protocol):
    """Last delivered dead-man's ping (`app.core.heartbeat.Heartbeat`). No URL and no secrets."""

    @property
    def last_delivered_at_ms(self) -> int | None: ...


@dataclass(frozen=True, slots=True, kw_only=True)
class ApiContext:
    """Усе, що API отримує від процесу. Створює `serve_api()` (`app/api/server.py`), у тестах — фейки."""

    settings: Settings
    lock: LockState
    db_ping: DbPing
    idempotency: IdempotencyStore
    audit: AuditWriter
    key_statuses: KeyStatusReader
    # Торговий процес і центр сповіщень (T6.1). `None` — їх немає (немає `TELEGRAM_*`, тести): ендпоінти, що їх
    # потребують, відповідають 503 `TRADING_UNAVAILABLE` / `ALERTS_UNAVAILABLE`.
    trading: TradingControl | None = None
    alerts: AlertsControl | None = None
    # Dead-man's switch object, when `HEARTBEAT_URL` started the task. `None` — ping is off.
    heartbeat: HeartbeatView | None = None
    # Сесії БД обробників (T6.1, група `/bots` і далі). `None` — БД немає (тести без БД): ендпоінти з БД → 503.
    sessions: async_sessionmaker[AsyncSession] | None = None
    # Завантаження артефакту моделі для команд бота (`start_bot`, `set_pending_model`); підміна — лише в тестах,
    # на межі файлів артефакту (як `model_loader` в `app/trading/bot_control.py`).
    model_loader: ModelLoader = load_registered_model
    # Лік невдалих токенів підтвердження і блокування після перебору (`app/api/confirm_guard.py`): один на процес.
    confirm_guard: ConfirmationGuard = field(default_factory=ConfirmationGuard)
    # Кеш зведення досліджень ML Studio (T6.13): один на процес, лише в пам'яті; дійсний, доки не змінився журнал.
    research_cache: ResearchCache = field(default_factory=ResearchCache)
    # Канали UI (T6.3): підписки й черга на клієнта. Події кладе `UiFeed` (`sources.py`) через `hub.publish`.
    hub: ChannelHub = field(default_factory=ChannelHub)
    # Власник записів `api_idempotency_keys`: новий на кожен запуск процесу.
    instance_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    started_ms: int = field(default_factory=now_ms)
    # Версія коду торгового процесу на старті (`app/core/code_version.py`, T6.18 Е2); невідома — обидва поля `None`.
    code_version: CodeVersion = UNKNOWN_VERSION
    started_monotonic_ms: int = field(default_factory=monotonic_ms)


def context(request: Request) -> ApiContext:
    ctx = request.app.state.ctx
    if not isinstance(ctx, ApiContext):
        raise TypeError("app.state.ctx не налаштовано (create_app)")
    return ctx


def db_sessions(request: Request) -> async_sessionmaker[AsyncSession]:
    """Сесії БД обробника; без БД — 503 `DATABASE_UNAVAILABLE` (а не 500)."""
    sessions = context(request).sessions
    if sessions is None:
        raise ApiError(503, ErrorCode.DATABASE_UNAVAILABLE, "БД API не налаштовано")
    return sessions


def require_instance_lock(request: Request) -> None:
    """Залежність для ендпоінтів, що збільшують експозицію (T6.1/T6.2): обробники запитів працюють поза
    `TaskGroup` роботи під lock (контракт `run_exclusive`, T0.6), тож перевіряють lock самі перед дією.
    """
    try:
        context(request).lock.ensure_held()
    except InstanceLockLost as exc:
        raise ApiError(
            503, ErrorCode.INSTANCE_LOCK_LOST, "Торговий процес втратив single-instance lock і завершується"
        ) from exc
