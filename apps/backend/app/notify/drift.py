"""Сповіщення про drift моделі (ТЗ §5.7, §12 «WARNING (drift…)», T5.8 2/3 і 4/4): read-only опитувач `drift_checks`
і `jobs`.

Перевірку рахує й записує воркер (`app/jobs/drift.py`), а він у Telegram не пише. Тому торговий процес раз на
`DRIFT_POLL_MS` читає нові рядки й публікує сповіщення в центр (як `trades.py`, не через каталог логу):

| Рядок | Сповіщення (`key`) | Рівень |
| --- | --- | --- |
| `paused` (порушення) | `model_drift_paused\\|<model_version>` | CRITICAL: повторюється до «Підтвердити» |
| `paused` (`UNMEASURABLE` поспіль) | `model_drift_unmeasurable_paused\\|<model_version>` | CRITICAL, як вище |
| порушення без паузи | `model_drift_warning\\|<model_version>\\|<day_ms>` | WARNING |
| `UNMEASURABLE` | `model_drift_unmeasurable\\|<model_version>\\|<day_ms>` | WARNING |
| задача `drift_check` `FAILED` | `drift_check_failed\\|<job_id>` | WARNING |
| до `day_ms + DRIFT_MISSING_AFTER_MS` у моделі бота немає рядка доби | `drift_check_missing\\|<day_ms>` | WARNING |

Перевірку «немає рядка» робить перший прохід після `day_ms + DRIFT_MISSING_AFTER_MS` (06:00 UTC), раз на добу: воркер
не працює чи зайнятий довгою задачею (хук розкладу кличеться лише між задачами), і пропущена доба не надолужується.
Моделі — ботів не в `STOPPED`, крім `rule_only`; доба з `FAILED` задачею тут не повторюється (про неї вже сказано).

Торгове ядро не чіпається: модуль лише читає. Після старту процесу оголошуються й рядки за останні
`DRIFT_NOTIFY_LOOKBACK_MS` (одна доба): перевірка, записана, поки торговий процес не працював, не губиться; повтор
того самого рядка після рестарту — ціна цього. Пауза `DRIFT` від сповіщення не залежить: вона вже в БД.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Final, Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.jobs.models import Job
from app.ml.models import DriftCheck, ModelArtifact
from app.notify.center import Alert, Severity
from app.notify.display import utc_day
from app.trading.models import Bot

DRIFT_POLL_MS: Final = 60_000
DRIFT_NOTIFY_LOOKBACK_MS: Final = 86_400_000
DAY_MS: Final = 86_400_000
# Задача доби ставиться з 01:00 UTC; ще 5 год — на чергу й вимір.
DRIFT_MISSING_AFTER_MS: Final = 6 * 3_600_000
# Запас на транзакцію, що закомітилась пізніше за свій час запису.
_OVERLAP_MS: Final = 60_000
_JOB_KIND: Final = "drift_check"

_log = get_logger("app.notify")


class Publisher(Protocol):
    def publish(self, alert: Alert) -> str | None: ...


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


class DriftNotifier:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        center: Publisher,
        *,
        started_at_ms: int,
        poll_ms: int = DRIFT_POLL_MS,
        sleep: Callable[[int], Awaitable[None]] = _sleep_ms,
    ) -> None:
        self._sessions = sessions
        self._center = center
        self._poll_ms = poll_ms
        self._sleep = sleep
        self._since_ms = started_at_ms - DRIFT_NOTIFY_LOOKBACK_MS
        self._seen_checks: set[int] = set()
        self._seen_jobs: set[uuid.UUID] = set()
        self._missing_checked: set[int] = set()
        self._failing = False

    async def run(self) -> None:
        """Опитувати, доки не скасують. Збій проходу — лог (раз на серію) і наступний прохід."""
        while True:
            try:
                await self.poll_once()
                self._failing = False
            except Exception as exc:  # noqa: BLE001 — сповіщення не критичні для торгівлі; пауза вже в БД
                if not self._failing:
                    self._failing = True
                    _log.warning("telegram_drift_poll_failed", error_type=type(exc).__name__)
            await self._sleep(self._poll_ms)

    async def poll_once(self) -> None:
        polled_at_ms = now_ms()
        since = self._since_ms - _OVERLAP_MS
        async with self._sessions() as session:
            checks = (
                await session.scalars(
                    select(DriftCheck).where(DriftCheck.checked_at_ms >= since).order_by(DriftCheck.id)
                )
            ).all()
            failed = (
                await session.execute(
                    select(Job.id, Job.params, Job.error)
                    .where(Job.kind == _JOB_KIND, Job.status == "FAILED", Job.finished_at_ms >= since)
                    .order_by(Job.finished_at_ms, Job.id)
                )
            ).all()
        for check in checks:
            if check.id not in self._seen_checks:
                self._seen_checks.add(check.id)
                alert = drift_alert(check)
                if alert is not None:
                    self._center.publish(alert)
        for job in failed:
            if job.id not in self._seen_jobs:
                self._seen_jobs.add(job.id)
                params: Mapping[str, Any] = job.params if isinstance(job.params, dict) else {}
                text = "\n".join(
                    (
                        "Перевірку drift моделей не виконано",
                        _day_line(params.get("day_ms")),
                        f"Помилка: {job.error}",
                        "Наступна перевірка — завтра; причина — у логах воркера.",
                        f"job_id: {job.id}",
                    )
                )
                self._center.publish(Alert(Severity.WARNING, f"drift_check_failed|{job.id}", text))
        await self._check_missing(polled_at_ms)
        self._since_ms = polled_at_ms

    async def _check_missing(self, polled_at_ms: int) -> None:
        day_ms = polled_at_ms - polled_at_ms % DAY_MS
        if polled_at_ms < day_ms + DRIFT_MISSING_AFTER_MS or day_ms in self._missing_checked:
            return
        async with self._sessions() as session:
            failed = await session.scalar(
                select(Job.id).where(Job.dedup_key == f"{_JOB_KIND}:{day_ms}", Job.status == "FAILED").limit(1)
            )
            models = (
                await session.scalars(
                    select(ModelArtifact.model_version)
                    .join(Bot, Bot.model_version == ModelArtifact.model_version)
                    .where(Bot.status != "STOPPED", ModelArtifact.label_type != "rule_only")
                    .distinct()
                    .order_by(ModelArtifact.model_version)
                )
            ).all()
            done = set(
                (await session.scalars(select(DriftCheck.model_version).where(DriftCheck.day_ms == day_ms))).all()
            )
        self._missing_checked.add(day_ms)
        missing = [model for model in models if model not in done]
        if failed is not None or not missing:
            return
        text = "\n".join(
            (
                "Перевірку drift моделей сьогодні не виконано",
                _day_line(day_ms),
                f"Моделі: {', '.join(missing)}",
                "Воркер не працює або зайнятий довгою задачею; пропущена доба не надолужується.",
            )
        )
        self._center.publish(Alert(Severity.WARNING, f"drift_check_missing|{day_ms}", text))


def drift_alert(check: DriftCheck) -> Alert | None:
    """Сповіщення для рядка `drift_checks`; перевірка без порушення — `None` (нічого не надсилається)."""
    details: Mapping[str, Any] = check.details if isinstance(check.details, dict) else {}
    features = details.get("features")
    lines_psi = [
        _feature_line(item) for item in (features if isinstance(features, list) else []) if isinstance(item, dict)
    ]
    head = [f"Модель: {check.model_version}", _day_line(check.day_ms)]
    if check.paused and check.breach is None:
        bots = details.get("paused_bots", [])
        text = "\n".join(
            (
                "Drift моделі не виміряно: боти на паузі (DRIFT)",
                *head,
                f"Причина: {check.reason}",
                (
                    f"Останній вимір — drift (порушень поспіль: {details.get('last_breach_streak')}), а нового "
                    "виміру немає."
                    if details.get("pause_cause") == "unmeasurable_after_breach"
                    else f"Не виміряно {details.get('unmeasurable_streak')} перевірки поспіль — бот торгував би без "
                    "drift-моніторингу."
                ),
                f"Боти: {', '.join(str(bot) for bot in bots) if isinstance(bots, list) else bots}",
                "Зняти паузу — лише вручну після усунення причини (докачати історію еталона, перенавчити чи вивести "
                "модель).",
            )
        )
        return Alert(Severity.CRITICAL, f"model_drift_unmeasurable_paused|{check.model_version}", text)
    if check.paused:
        bots = details.get("paused_bots", [])
        text = "\n".join(
            (
                "Drift фіч моделі: боти на паузі (DRIFT)",
                *head,
                f"PSI вище порогу у {check.breach_streak} перевірках поспіль",
                *lines_psi,
                f"Боти: {', '.join(str(bot) for bot in bots) if isinstance(bots, list) else bots}",
                "Зняти паузу — лише вручну після розбору (перенавчання чи виведення моделі).",
            )
        )
        return Alert(Severity.CRITICAL, f"model_drift_paused|{check.model_version}", text)
    if check.breach:
        text = "\n".join(
            (
                "Drift фіч моделі: PSI вище порогу",
                *head,
                f"Порушень поспіль: {check.breach_streak} (на 3-му — пауза DRIFT)",
                *lines_psi,
            )
        )
        return Alert(Severity.WARNING, f"model_drift_warning|{check.model_version}|{check.day_ms}", text)
    if check.reason is not None:
        text = "\n".join(
            ("Drift моделі не виміряно", *head, f"Причина: {check.reason}", "Серію порушень це не змінює.")
        )
        return Alert(Severity.WARNING, f"model_drift_unmeasurable|{check.model_version}|{check.day_ms}", text)
    return None


def _feature_line(item: Mapping[str, Any]) -> str:
    """`назва: PSI x (поріг y)`. Поріг фічі — `max(0.25, p95 нуля)` (T5.8 4/4); у рядках до нього — 0.25."""
    threshold = item.get("threshold", "0.25")
    return f"{item.get('name')}: PSI {item.get('psi')} (поріг {threshold})"


def _day_line(day_ms: object) -> str:
    """Доба перевірки — датою UTC (`day_ms` — початок доби UTC); не число — як є."""
    return f"Доба (UTC): {utc_day(day_ms)}" if type(day_ms) is int else f"Доба (day_ms): {day_ms}"
