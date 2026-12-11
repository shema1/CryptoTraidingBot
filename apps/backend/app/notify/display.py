"""Як показувати людині час і комп'ютер у сповіщеннях (T5.15).

Лише відображення: усередині бота час і далі — `int` мс UTC (інваріант 2). Людині в Telegram показується **локальний
час комп'ютера** (часовий пояс ОС процесу) зі зсувом від UTC: так текст однозначний і без перерахунку, а зсув
показує, якщо пояс ОС налаштовано неправильно. Доба drift — доба UTC за визначенням (`day_ms`), тож вона
підписується як UTC.
"""

from __future__ import annotations

import re
import socket
from datetime import UTC, datetime, tzinfo
from typing import Final

__all__ = ["EPOCH_MS_MAX", "EPOCH_MS_MIN", "is_epoch_ms_field", "local_time", "origin_label", "utc_day"]

# Поле `*_ms` вважається моментом часу (а не тривалістю), якщо значення в цих межах: 2001-09-09 … 5138 рік.
# Тривалості в логах (`down_ms`, `lock_wait_ms`, …) на порядки менші за 10^12 мс (≈ 31,7 року).
EPOCH_MS_MIN: Final = 1_000_000_000_000
EPOCH_MS_MAX: Final = 100_000_000_000_000
_HOSTNAME_MAX: Final = 40
# Ім'я комп'ютера йде в текст сповіщення: лише безпечні символи, без керівних і розмітки.
_HOSTNAME_UNSAFE: Final = re.compile(r"[^A-Za-z0-9._-]")


def local_time(ts_ms: int, tz: tzinfo | None = None) -> str:
    """`2026-12-12 00:11:03 EET (UTC+02:00)`. `tz=None` — часовий пояс ОС процесу (зсув — на цю дату, з
    урахуванням літнього часу)."""
    moment = datetime.fromtimestamp(ts_ms / 1000, tz=UTC).astimezone(tz)
    offset = moment.strftime("%z") or "+0000"
    name = moment.tzname() or ""
    label = f"UTC{offset[:3]}:{offset[3:]}"
    shown_name = "" if not name or name == label or name.startswith(("+", "-")) else f"{name} "
    return f"{moment:%Y-%m-%d %H:%M:%S} {shown_name}({label})"


def utc_day(day_ms: int) -> str:
    """Доба UTC (початок доби, мс) — дата без часу: `2026-12-11`."""
    return f"{datetime.fromtimestamp(day_ms / 1000, tz=UTC):%Y-%m-%d}"


def is_epoch_ms_field(name: str, value: object) -> bool:
    """Чи показувати поле запису логу як момент часу: назва `*_ms` і ціле в межах дат."""
    return name.endswith("_ms") and type(value) is int and EPOCH_MS_MIN <= value < EPOCH_MS_MAX


def origin_label(host_id: str, hostname: str | None = None) -> str:
    """Який комп'ютер надіслав сповіщення: `HOST_ID` і ім'я ОС (`u1 · Mykola1`). Ім'я — лише для людини: його
    неможливо отримати (чи воно порожнє) — лишається `HOST_ID`."""
    if hostname is None:
        try:
            hostname = socket.gethostname()
        except OSError:
            hostname = ""
    clean = _HOSTNAME_UNSAFE.sub("", hostname.split(".")[0])[:_HOSTNAME_MAX]
    return host_id if not clean or clean == host_id else f"{host_id} · {clean}"
