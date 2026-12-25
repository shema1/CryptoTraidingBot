"""Вік останньої резервної копії: позначка успіху і перевірка в торговому процесі (ТЗ §12.2, T5.21, рішення 0071).

`dump` після повної копії (БД і `models/` з файлами кожної моделі `APPROVED`) пише позначку
`<LOG_DIR>/backup/last-success-<POSTGRES_DB>.json`.
`BackupWatch` у торговому процесі читає лише її і **ніколи не звертається до `BACKUP_DIR`**: від'єднаний чи завислий
диск копій підвісив би потік, який неможливо скасувати. Тому копію, стерту вже після запису, звідси не видно — про
зниклий диск повідомить наступний `dump`.

Лише сповіщення: на входи, захист, закриття й heartbeat стан копій не впливає.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from app.core.clock import monotonic_ms, now_ms
from app.core.config import Settings
from app.core.logging import get_logger

# Старша копія означає пропущений щоденний запуск (сон, вимкнений ПК, служби не встановлено).
STALE_AFTER_MS: Final = 26 * 3_600_000
# Час копії в майбутньому далі за це — годинник був хибний: справжній вік невідомий, тож копія не рахується свіжою.
FUTURE_TOLERANCE_MS: Final = 3_600_000
# Перша перевірка — теж через цей час: пропущену копію планувальник виконує одразу після ввімкнення комп'ютера.
CHECK_INTERVAL_MS: Final = 900_000
# Повтор того самого стану. Центр сповіщень відкидає WARNING, не доставлене за годину, тож одного разу замало.
REPEAT_MS: Final = 6 * 3_600_000
MARK_FORMAT: Final = 1
# Кінець 9999 року. Більше число в позначці — пошкоджений файл, а не час.
MAX_CREATED_MS: Final = 253_402_300_799_999

REASON_STALE: Final = "stale"
REASON_FUTURE: Final = "future"
REASON_NEVER: Final = "never"
REASON_NOT_CONFIGURED: Final = "not_configured"

_HINTS: Final = {
    REASON_STALE: "щоденна копія не виконується: перевірте розклад і logs/backup/ (docs/runbooks/backup-restore.md)",
    REASON_FUTURE: "час останньої копії в майбутньому: перевірте годинник комп'ютера і зробіть нову копію",
    REASON_NEVER: "вдалої копії в цю теку ще не записано: виконайте `python -m app.jobs.backup dump`",
    REASON_NOT_CONFIGURED: "BACKUP_DIR порожній: копій БД немає зовсім (docs/runbooks/backup-restore.md)",
}

_LOG = get_logger("app.jobs.backup_watch")


@dataclass(frozen=True, slots=True)
class Finding:
    reason: str
    detail: str | None = None
    created_ms: int | None = None


def age_problem(created_ms: int, now: int) -> str | None:
    """`None` — копія свіжа. Одне правило для `backup status` і торгового процесу."""
    if created_ms > now + FUTURE_TOLERANCE_MS:
        return REASON_FUTURE
    return REASON_STALE if now - created_ms > STALE_AFTER_MS else None


def mark_path(settings: Settings) -> Path:
    return settings.log_dir / "backup" / f"last-success-{settings.postgres_db}.json"


def write_mark(settings: Settings, created_ms: int) -> None:
    """Атомарно, 0600. Кидає `OSError`; викликач не робить через це копію невдалою."""
    path = mark_path(settings)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    payload = {
        "format": MARK_FORMAT,
        "database": settings.postgres_db,
        "backup_dir": str(settings.backup_dir),
        "created_ms": created_ms,
    }
    scratch = path.with_name(path.name + ".tmp")
    fd = os.open(scratch, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, ensure_ascii=False) + "\n")
    scratch.replace(path)


def enabled(settings: Settings) -> bool:
    """Без `BACKUP_DIR` перевірка потрібна лише там, де копії обов'язкові: на релізному комп'ютері (`HEARTBEAT_URL`,
    рішення 0062) або з live-ключем. Машина розробки мовчить."""
    return (
        settings.backup_dir is not None or settings.heartbeat_url is not None or settings.bybit_live_api_key is not None
    )


def check(settings: Settings) -> Finding | None:
    """Чи є свіжа копія за позначкою. Читає один малий файл у `LOG_DIR`."""
    if settings.backup_dir is None:
        return Finding(REASON_NOT_CONFIGURED)
    try:
        data = json.loads(mark_path(settings).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return Finding(REASON_NEVER)
    except (OSError, ValueError):
        return Finding(REASON_NEVER, "mark_unreadable")
    if (
        not isinstance(data, dict)
        or data.get("format") != MARK_FORMAT
        or data.get("database") != settings.postgres_db
        or type(data.get("created_ms")) is not int
        or not 0 <= data["created_ms"] <= MAX_CREATED_MS
    ):
        return Finding(REASON_NEVER, "mark_unreadable")
    # Порівнюються рядки налаштування, без звернення до самої теки.
    if data.get("backup_dir") != str(settings.backup_dir):
        return Finding(REASON_NEVER, "backup_dir_changed")
    created_ms: int = data["created_ms"]
    reason = age_problem(created_ms, now_ms())
    return None if reason is None else Finding(reason, created_ms=created_ms)


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


class BackupWatch:
    """Задача торгового процесу: warning `backup_stale` (Telegram), коли свіжої копії немає."""

    def __init__(self, settings: Settings, *, sleep: Callable[[int], Awaitable[None]] = _sleep_ms) -> None:
        self._settings = settings
        self._sleep = sleep
        self._reported: str | None = None
        self._reported_mono = 0

    async def run(self) -> None:
        while True:
            await self._sleep(CHECK_INTERVAL_MS)
            await self.step()

    async def step(self) -> None:
        try:
            self._report(await asyncio.to_thread(check, self._settings))
        except Exception as exc:  # noqa: BLE001 — збій перевірки лише в лозі, наступна — за розкладом
            _LOG.error("backup_check_failed", error_type=type(exc).__name__)

    def _report(self, finding: Finding | None) -> None:
        if finding is None:
            if self._reported is not None:
                self._reported = None
                _LOG.info("backup_fresh")
            return
        now = monotonic_ms()
        if finding.reason == self._reported and now - self._reported_mono < REPEAT_MS:
            return
        created_ms = finding.created_ms
        _LOG.warning(
            "backup_stale",
            reason=finding.reason,
            detail=finding.detail,
            newest_created_ms=created_ms,
            age_h=None if created_ms is None else round((now_ms() - created_ms) / 3_600_000, 1),
            hint=_HINTS[finding.reason],
        )
        # Після запису: незаписане не вважається повідомленим і не мовчить `REPEAT_MS`.
        self._reported = finding.reason
        self._reported_mono = now
