"""Чи живий торговий цикл (dead-man's switch, ТЗ §12, T5.7): чисті правила над знімком торгового процесу.

Живість — це **поступ циклів**, а не існування процесу: періодичні проходи мають закінчуватися. Результат проходу не
важить (біржа недоступна, звірка з аномаліями — про це вже є сповіщення): тривога зовнішнього сервісу — на випадок,
коли бот мовчить. Будь-яка причина зі списку — heartbeat не надсилається (fail-closed). Завислий event loop окремо
перевіряти не треба: тоді не виконується й сама задача heartbeat.

**Акаунти (T5.16).** Тиха причина одна — `no_accounts`: у БД цього комп'ютера немає жодного акаунта, торгувати й
захищати нічого (`QUIET_PROBLEMS` у `app/core/heartbeat.py`). Акаунти є, але жоден не цього `HOST_ID` —
`no_own_accounts`: помилка `HOST_ID` або БД з іншого комп'ютера, позицію звідси ніхто не захищає. Акаунт цього
`HOST_ID`, який процес не збирає (`KEY_SET_MISMATCH`, невідомий `mode`), — `account_<причина>:<id>` завжди, навіть
поруч із робочими (рішення власника 2026-12-15). Чужі акаунти поруч зі своїми — не проблема (ТЗ §6.4).

Знімок складає `TradingRuntime.liveness_problems()`; акаунти — `scan_accounts` при збиранні.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Final, Literal

__all__ = [
    "BOT_CANDLE_MARGIN_MS",
    "BOT_START_LIMIT_MS",
    "LIVENESS_CODES",
    "LOOP_STALE_MS",
    "AccountPulse",
    "BotPulse",
    "RefusalReason",
    "RefusedAccount",
    "liveness_problems",
]

# Звірка акаунта (кожні `reconcile_interval_s`, 15 … 30 с) і виконавець time-stop (кожні 15 с) мають завершити прохід
# не пізніше ніж стільки тому. Запас — на паузу 429 і повільну біржу; менші паузи не будять людину.
LOOP_STALE_MS: Final = 180_000
# Бот обробляє свічку раз на таймфрейм: скільки після очікуваного закриття наступної він ще вважається живим.
BOT_CANDLE_MARGIN_MS: Final = 300_000
# Скільки задача бота може стартувати (модель, дані, відновлення) до першого поступу.
BOT_START_LIMIT_MS: Final = 600_000

# Усі коди `liveness_problems` (частина до `:`): за ними «Потребує уваги» (T6.17) бере текст і важливість. Нова
# причина додається й сюди — `tests/trading/test_liveness.py` звіряє кортеж із літералами модуля.
LIVENESS_CODES: Final[tuple[str, ...]] = (
    "runtime_not_assembled",
    "no_accounts",
    "no_own_accounts",
    "account_key_set_mismatch",
    "account_unknown_mode",
    "account_not_assembled",
    "task_down",
    "reconcile_stalled",
    "time_stop_stalled",
    "bot_stalled",
)


@dataclass(frozen=True, slots=True)
class BotPulse:
    """Останній поступ задачі бота (монотонний час). `timeframe_ms = None` — задача ще стартує."""

    bot_id: uuid.UUID
    mark_mono_ms: int
    timeframe_ms: int | None


# Чому процес не збирає акаунт цього `HOST_ID`: набір ключів не свого режиму, режим, якого код не знає.
RefusalReason = Literal["key_set_mismatch", "unknown_mode"]


@dataclass(frozen=True, slots=True)
class RefusedAccount:
    """Акаунт цього `HOST_ID`, який процес не збирає: захисту з цього процесу в нього немає."""

    account_id: uuid.UUID
    reason: RefusalReason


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
    any_accounts: bool,
    refused_accounts: Sequence[RefusedAccount] = (),
    down_process_tasks: Sequence[str] = (),
) -> tuple[str, ...]:
    """Причини, чому торговий цикл не вважається живим; порожньо — живий. Коди без часу й лічильників.

    `any_accounts` — чи є в БД хоч один акаунт (будь-якого `HOST_ID`); `refused_accounts` — акаунти цього `HOST_ID`, які
    процес не збирає. Обидва — знімок на момент збирання.
    """
    if not assembled:
        return ("runtime_not_assembled",)
    if not any_accounts:
        return ("no_accounts",)
    problems = [f"account_{refused.reason}:{refused.account_id}" for refused in refused_accounts]
    if not own_accounts:
        return tuple(problems) or ("no_own_accounts",)
    present = {pulse.account_id for pulse in accounts}
    problems += [f"account_not_assembled:{account}" for account in own_accounts if account not in present]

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
