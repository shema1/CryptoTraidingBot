"""Джерела WebSocket-каналів UI (ТЗ §16, T6.3).

`UiFeed` працює в торговому процесі й кличе `ChannelHub.publish` з циклу подій. Кадр — зміна, не знімок:
те, що вже було на старті стрічки, UI бере з REST (`GET /bots`, `/positions`, `/orders`, `/jobs`, `/system/alerts`).

- `bots`, `positions`, `orders` — рядки БД після коміту (`updated_at_ms` і `version`). Писати їх може багато
  модулів; стрічка бачить лише те, що вже збережено.
- `jobs` — теж БД: воркер — інший процес і хаба не має. Активні задачі й щойно завершені.
- `alerts` — `active_critical()` центру сповіщень (пам'ять процесу, без таблиці `alerts`).
- `prices` — mark відкритої позиції з приватного потоку (`note_mark`). Окремої підписки на котирування немає.
"""

from __future__ import annotations

import asyncio
import json
import math
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Final

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.bots import bot_payload, mechanical_versions
from app.api.control import AlertsControl
from app.api.jobs import job_out as _job_out
from app.api.orders import OrderOut
from app.api.positions import PositionOut
from app.api.realtime import ChannelHub
from app.core.clock import now_ms
from app.core.logging import get_logger
from app.jobs.models import Job
from app.trading.models import Bot, Order, Position

_log = get_logger("app.api")

# Як часто читати БД і знімок сповіщень. Mark іде одразу, не чекаючи цього інтервалу.
UI_FEED_POLL_MS: Final = 500
# Один прохід не тримає цикл подій, якщо БД мовчить.
UI_FEED_QUERY_TIMEOUT_S: Final = 2.0

_Sleep = Callable[[float], Awaitable[None]]


@dataclass
class _Cursor:
    """Межа вже побачених версій: `since_ms` включно, `seen` — id → version на цій межі."""

    since_ms: int
    seen: dict[uuid.UUID, int] = field(default_factory=dict)


class UiFeed:
    """Публікує зміни в `hub`. Збій одного проходу стрічку не зупиняє і торгівлю не чіпає."""

    def __init__(
        self,
        hub: ChannelHub,
        sessions: async_sessionmaker[AsyncSession],
        alerts: AlertsControl | None,
        *,
        poll_ms: int = UI_FEED_POLL_MS,
        query_timeout_s: float = UI_FEED_QUERY_TIMEOUT_S,
        sleep: _Sleep | None = None,
    ) -> None:
        if poll_ms <= 0:
            raise ValueError("poll_ms має бути додатним")
        if query_timeout_s <= 0:
            raise ValueError("query_timeout_s має бути додатним")
        opened_ms = now_ms()
        self._hub = hub
        self._sessions = sessions
        self._alerts = alerts
        self._poll_ms = poll_ms
        self._query_timeout_s = query_timeout_s
        self._sleep = sleep if sleep is not None else asyncio.sleep
        self._bots = _Cursor(opened_ms)
        self._positions = _Cursor(opened_ms)
        self._orders = _Cursor(opened_ms)
        self._job_since_ms = opened_ms
        self._jobs_seeded = False
        self._job_fp: dict[uuid.UUID, tuple[object, ...]] = {}
        self._alerts_seeded = False
        self._alerts_fp: tuple[tuple[object, ...], ...] = ()
        self._marks: dict[tuple[str, str], str] = {}

    @property
    def hub(self) -> ChannelHub:
        return self._hub

    def set_alerts(self, alerts: AlertsControl | None) -> None:
        """Підключити центр, зібраний після стрічки (його ще не було в конструкторі)."""
        self._alerts = alerts

    def note_mark(self, *, mode: str, symbol: str, mark: Decimal, ts_ms: int) -> None:
        """Mark відкритої позиції. Той самий mark підряд не повторюється; інша ціна — знову подія."""
        if type(mode) is not str or mode not in {"demo", "testnet", "live"}:
            _log.error("ui_price_rejected")
            return
        if type(symbol) is not str or not symbol or type(ts_ms) is not int or ts_ms < 0 or type(mark) is not Decimal:
            _log.error("ui_price_rejected")
            return
        text = format(mark, "f")
        key = (mode, symbol)
        if self._marks.get(key) == text:
            return
        self._marks[key] = text
        self._hub.publish("prices", {"mode": mode, "symbol": symbol, "mark": text, "ts_ms": ts_ms})

    async def run(self) -> None:
        """До скасування. Помилка проходу — лог і наступний інтервал."""
        while True:
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — UI не валить торговий процес
                _log.error("ui_feed_poll_failed", error_type=type(exc).__name__)
            await self._sleep(self._poll_ms / 1000)

    async def poll_once(self) -> None:
        """Один прохід: БД, потім знімок сповіщень. Для тестів і для `run`."""
        async with asyncio.timeout(self._query_timeout_s):
            async with self._sessions() as session:
                await self._poll_versioned(session, Bot, "bots", self._bots, _bot_data, prepare=_mechanical)
                await self._poll_versioned(session, Position, "positions", self._positions, _position_data)
                await self._poll_versioned(session, Order, "orders", self._orders, _order_data)
                await self._poll_jobs(session)
        self._poll_alerts()

    async def _poll_versioned(
        self,
        session: AsyncSession,
        model: Any,
        channel: str,
        cursor: _Cursor,
        payload: Callable[..., Mapping[str, object]],
        *,
        prepare: Callable[[AsyncSession, Sequence[Any]], Awaitable[Mapping[str, Any]]] | None = None,
    ) -> None:
        """`prepare` дочитує дані для рядків проходу до серіалізації: збій БД тут — збій проходу, а не рядка."""
        rows = (
            await session.scalars(
                select(model).where(model.updated_at_ms >= cursor.since_ms).order_by(model.updated_at_ms, model.id)
            )
        ).all()
        extra = {} if prepare is None else await prepare(session, rows)
        for row in rows:
            version = row.version
            updated_ms = row.updated_at_ms
            if updated_ms < cursor.since_ms:
                continue
            if updated_ms == cursor.since_ms and cursor.seen.get(row.id) == version:
                continue
            try:
                data = payload(row, **extra)
            except Exception as exc:  # noqa: BLE001 — зіпсований рядок не зупиняє решту каналів
                _log.error("ui_row_unreadable", channel=channel, error_type=type(exc).__name__)
                _remember(cursor, row.id, version, updated_ms)
                continue
            self._emit(channel, data)
            _remember(cursor, row.id, version, updated_ms)

    async def _poll_jobs(self, session: AsyncSession) -> None:
        started_ms = now_ms()
        rows = (
            await session.scalars(
                select(Job).where(
                    or_(
                        Job.status.in_(("QUEUED", "RUNNING")),
                        Job.finished_at_ms >= self._job_since_ms,
                    )
                )
            )
        ).all()
        if not self._jobs_seeded:
            self._job_fp = {_job_id(row): _job_fingerprint(row) for row in rows}
            self._jobs_seeded = True
            self._job_since_ms = started_ms
            return
        seen: set[uuid.UUID] = set()
        for row in rows:
            job_id = _job_id(row)
            seen.add(job_id)
            try:
                fingerprint = _job_fingerprint(row)
            except Exception as exc:  # noqa: BLE001
                _log.error("ui_row_unreadable", channel="jobs", error_type=type(exc).__name__)
                self._job_fp[job_id] = ("unreadable",)
                continue
            if self._job_fp.get(job_id) == fingerprint:
                continue
            self._job_fp[job_id] = fingerprint
            try:
                data = _job_data(row)
            except Exception as exc:  # noqa: BLE001
                _log.error("ui_row_unreadable", channel="jobs", error_type=type(exc).__name__)
                continue
            self._emit("jobs", data)
        for job_id in [item for item in self._job_fp if item not in seen]:
            del self._job_fp[job_id]
        self._job_since_ms = started_ms

    def _poll_alerts(self) -> None:
        center = self._alerts
        if center is None:
            return
        current = tuple(sorted(center.active_critical(), key=lambda item: item.alert_id))
        fingerprint = tuple(
            (item.alert_id, item.key, item.text, item.acknowledged, item.deliveries, item.occurrences)
            for item in current
        )
        if not self._alerts_seeded:
            self._alerts_seeded = True
            self._alerts_fp = fingerprint
            return
        if fingerprint == self._alerts_fp:
            return
        self._alerts_fp = fingerprint
        self._emit(
            "alerts",
            {
                "alerts": [
                    {
                        "alert_id": item.alert_id,
                        "key": item.key,
                        "text": item.text,
                        "acknowledged": item.acknowledged,
                        "deliveries": item.deliveries,
                        "occurrences": item.occurrences,
                    }
                    for item in current
                ]
            },
        )

    def _emit(self, channel: str, data: Mapping[str, object]) -> None:
        try:
            cleaned = _json_object(dict(data))
        except TypeError:
            _log.error("ui_event_not_json", channel=channel)
            return
        self._hub.publish(channel, cleaned)


def _remember(cursor: _Cursor, row_id: uuid.UUID, version: int, updated_ms: int) -> None:
    if updated_ms > cursor.since_ms:
        cursor.since_ms = updated_ms
        cursor.seen = {}
    cursor.seen[row_id] = version


async def _mechanical(session: AsyncSession, bots: Sequence[Bot]) -> dict[str, Any]:
    return {"mechanical": await mechanical_versions(session, bots)}


def _bot_data(bot: Bot, *, mechanical: frozenset[str]) -> dict[str, object]:
    return bot_payload(bot, mechanical).model_dump(mode="json")


def _position_data(position: Position) -> dict[str, object]:
    return PositionOut.model_validate(position).model_dump(mode="json")


def _order_data(order: Order) -> dict[str, object]:
    return OrderOut.model_validate(order).model_dump(mode="json")


def _job_data(job: Job) -> dict[str, object]:
    return _job_out(job).model_dump(mode="json")


def _job_id(job: Job) -> uuid.UUID:
    job_id = job.id
    if not isinstance(job_id, uuid.UUID):
        raise TypeError("jobs.id")
    return job_id


def _job_fingerprint(job: Job) -> tuple[object, ...]:
    return (
        job.status,
        format(job.progress, "f"),
        job.progress_message,
        job.heartbeat_at_ms,
        job.finished_at_ms,
        job.attempt,
        job.error,
        job.started_at_ms,
        _stable(job.params),
        _stable(job.result),
    )


def _stable(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=_stable_default)


def _stable_default(value: object) -> str:
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value)


def _json_object(value: Mapping[str, object]) -> dict[str, object]:
    tree = _json_tree(dict(value))
    if not isinstance(tree, dict):
        raise TypeError("payload")
    return tree


def _json_tree(value: object) -> object:
    """JSON без `float`: гроші й ціни лишаються рядками, як у REST."""
    if value is None or isinstance(value, str | bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return format(Decimal(str(value)), "f")
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, list):
        return [_json_tree(item) for item in value]
    if isinstance(value, dict):
        out: dict[str, object] = {}
        for key, item in value.items():
            if type(key) is not str:
                raise TypeError("key")
            out[key] = _json_tree(item)
        return out
    raise TypeError(type(value).__name__)
