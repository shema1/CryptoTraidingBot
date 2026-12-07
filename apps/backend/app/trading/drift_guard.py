"""Серія drift моделі проти команд людини (ТЗ §5.7, §6.1; рішення 0049 п. 12; T6.2).

Пауза `DRIFT` ставиться **ботам** (активним у мить щоденної перевірки), а не моделі: бот, який людина стартує, з
якого знімає `DRIFT` або який перемикають на модель, поки серія триває, торгував би до наступної перевірки (до ~25 год).
Тому старт бота (`bot_control.start_bot`), ручне зняття `DRIFT` (`bot_control.release_pause_reason`), pending-модель і
відкат (`bot_control.set_pending_model` / `rollback_model`, цільова модель) звіряють **останній** рядок `drift_checks`
моделі: `paused = true` (серія порушень або `UNMEASURABLE` поспіль дійшла порогу) → відмова `drift_paused`; процедура
`MODEL_SWAP` (`app/trading/model_swap.py`) — `REJECTED` `model_drift_paused` (рев'ю T6.2). Щоб серію було чим
розірвати, щоденна перевірка міряє й модель без активних ботів, поки її серія триває (`app/jobs/drift.models_to_check`).

**Гонка зі щоденною перевіркою.** Перевірка (`app/jobs/drift.record_drift_check`) однією транзакцією пише рядок і
ставить `DRIFT` ботам, що в ту мить не `STOPPED`. Старт, що закомітився пізніше за її вибірку ботів, але раніше за її
коміт, не побачив би ні рядка, ні паузи. Тож обидві сторони беруть `lock_model_drift` (транзакційний advisory-лок
моделі) **першим** блокуванням транзакції й лише після нього читають `drift_checks` / ботів: порядок «лок моделі →
рядок бота» скрізь (перевірка, старт, зняття, запис pending, запис кроку 4 `MODEL_SWAP`), тож взаємного блокування
немає.
"""

from __future__ import annotations

from typing import Final

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.ml.models import DriftCheck

__all__ = ["DRIFT_LOCK_NAMESPACE", "DriftPause", "drift_lock_key", "latest_drift_pause", "lock_model_drift"]

DRIFT_LOCK_NAMESPACE: Final = "ctb:drift:"


def drift_lock_key(model_version: str) -> str:
    """Ключ advisory-локу моделі (`pg_advisory_xact_lock(hashtextextended(key, 0))`)."""
    if type(model_version) is not str or not model_version:
        raise ValueError("model_version має бути непорожнім рядком")
    return f"{DRIFT_LOCK_NAMESPACE}{model_version}"


async def lock_model_drift(session: AsyncSession, model_version: str) -> None:
    """Транзакційний advisory-лок серії drift моделі (до кінця транзакції викликача). Має бути першим блокуванням
    транзакції; чекання обмежує `lock_timeout` транзакції, якщо його задано."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": drift_lock_key(model_version)}
    )


class DriftPause:
    """Останній рядок `drift_checks` моделі вимагав паузи: причина (`details.pause_cause`) і доба перевірки."""

    __slots__ = ("cause", "day_ms")

    def __init__(self, cause: str, day_ms: int) -> None:
        self.cause = cause
        self.day_ms = day_ms


async def latest_drift_pause(session: AsyncSession, model_version: str) -> DriftPause | None:
    """`DriftPause`, якщо **останній** (за добою) рядок `drift_checks` моделі має `paused`; інакше `None`.

    Наступна перевірка без паузи (серія перервана) знімає заборону; ручне зняття серію не відміняє — це робить лише
    перевірка (рішення 0049 п. 12)."""
    row = (
        await session.execute(
            select(DriftCheck.paused, DriftCheck.details, DriftCheck.day_ms)
            .where(DriftCheck.model_version == model_version)
            .order_by(DriftCheck.day_ms.desc())
            .limit(1)
        )
    ).one_or_none()
    if row is None or not row.paused:
        return None
    details = row.details if isinstance(row.details, dict) else {}
    cause = details.get("pause_cause")
    return DriftPause(cause if isinstance(cause, str) else "unknown", int(row.day_ms))
