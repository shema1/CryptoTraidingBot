"""Чи живий торговий цикл (dead-man's switch, ТЗ §12, T5.7): чисті правила над знімком торгового процесу.

Живість — це **поступ циклів**, а не існування процесу: періодичні проходи мають закінчуватися. Результат проходу не
важить (біржа недоступна, звірка з аномаліями — про це вже є сповіщення): тривога зовнішнього сервісу — на випадок,
коли бот мовчить. Будь-яка причина зі списку — heartbeat не надсилається (fail-closed). Завислий event loop окремо
перевіряти не треба: тоді не виконується й сама задача heartbeat.

Знімок складає `TradingRuntime.liveness_problems()`.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Final

__all__ = [
    "BOT_CANDLE_MARGIN_MS",
    "BOT_START_LIMIT_MS",
    "LOOP_STALE_MS",
    "AccountPulse",
    "BotPulse",
    "liveness_problems",
]

# Звірка акаунта (кожні `reconcile_interval_s`, 15 … 30 с) і виконавець time-stop (кожні 15 с) мають завершити прохід
# не пізніше ніж стільки тому. Запас — на паузу 429 і повільну біржу; менші паузи не будять людину.
LOOP_STALE_MS: Final = 180_000
# Бот обробляє свічку раз на таймфрейм: скільки після очікуваного закриття наступної він ще вважається живим.
BOT_CANDLE_MARGIN_MS: Final = 300_000
# Скільки задача бота може стартувати (модель, дані, відновлення) до першого поступу.
BOT_START_LIMIT_MS: Final = 600_000


@dataclass(frozen=True, slots=True)
class BotPulse:
    """Останній поступ задачі бота (монотонний час). `timeframe_ms = None` — задача ще стартує."""

    bot_id: uuid.UUID
    mark_mono_ms: int
    timeframe_ms: int | None


@dataclass(frozen=True, slots=True)
class AccountPulse:
    """Поступ зібраного акаунта. `None` — жоден прохід ще не завершився."""

    account_id: uuid.UUID
    reconcile_mono_ms: int | None
    time_stop_mono_ms: int | None
    # Задачі акаунта, які зараз не виконуються (померли й чекають перезапуску): під наглядом, Emergency Stop, воркери
    # PPM.
    down_tasks: tuple[str, ...]
    bots: tuple[BotPulse, ...]


def liveness_problems(
    *,
    now_mono_ms: int,
    assembled: bool,
    own_accounts: Collection[uuid.UUID],
    accounts: Sequence[AccountPulse],
    down_process_tasks: Sequence[str] = (),
) -> tuple[str, ...]:
    """Причини, чому торговий цикл не вважається живим; порожньо — живий. Коди без часу й лічильників."""
    if not assembled:
        return ("runtime_not_assembled",)
    if not own_accounts:
        return ("no_accounts",)
    present = {pulse.account_id for pulse in accounts}
    problems = [f"account_not_assembled:{account}" for account in own_accounts if account not in present]

    problems += [f"task_down:{name}" for name in down_process_tasks]

    def stalled(mark: int | None) -> bool:
        return mark is None or now_mono_ms - mark > LOOP_STALE_MS

    for pulse in accounts:
        problems += [f"task_down:{name}:{pulse.account_id}" for name in pulse.down_tasks]
        if stalled(pulse.reconcile_mono_ms):
            problems.append(f"reconcile_stalled:{pulse.account_id}")
        if stalled(pulse.time_stop_mono_ms):
            problems.append(f"time_stop_stalled:{pulse.account_id}")
        for bot in pulse.bots:
            limit = BOT_START_LIMIT_MS if bot.timeframe_ms is None else bot.timeframe_ms + BOT_CANDLE_MARGIN_MS
            if now_mono_ms - bot.mark_mono_ms > limit:
                problems.append(f"bot_stalled:{bot.bot_id}")
    return tuple(problems)
