"""Каталог подій логу (ТЗ §12, T5.6): що стає сповіщенням, якого рівня, з яким ключем і що знімає стан.

Чисті функції над уже замаскованим записом логу. Правила:

- CRITICAL-запис — сповіщення завжди, навіть якщо події немає в каталозі (нова помилка не губиться);
- warning-запис — лише події з `warning=True`; решта рівнів сповіщенням не стає;
- `key` — тотожність стану: назва події й ідентифікатори об'єкта, без часу, лічильників і тексту помилки;
- власні події `telegram_*` не маршрутизуються ніколи (інакше збій Telegram сам породжував би сповіщення).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Final

from app.notify.center import Alert, Severity
from app.notify.display import is_epoch_ms_field, local_time

OWN_PREFIX: Final = "telegram_"
_CRITICAL_LEVELS: Final = frozenset({"critical", "fatal"})
_WARNING_LEVELS: Final = frozenset({"warning", "warn"})
# Ключ події поза каталогом: ідентифікатори об'єкта. `exec_id`, `client_order_id`, `exchange_order_id` свідомо
# відсутні — інакше кожне виконання давало б окреме сповіщення без верхньої межі.
_FALLBACK_KEY: Final = ("account_id", "bot_id", "order_id", "position_id", "symbol", "task")
# Порядок рядків тексту: спершу — про що, потім решта, `hint` — останнім.
_FIRST_FIELDS: Final = ("account_id", "bot_id", "mode", "symbol", "order_id", "position_id", "run_id")
_HIDDEN_FIELDS: Final = frozenset({"event", "level", "logger", "ts_ms", "exc_info", "exception", "stack", "stack_info"})
_MAX_VALUE: Final = 300


@dataclass(frozen=True, slots=True)
class EventRule:
    title: str
    key: tuple[str, ...] = ()
    warning: bool = False  # сповіщати й warning-запис (рівень сповіщення — рівень запису)
    once: bool = False  # факт, а не стан: доставити один раз, без повторів


def _always(_fields: Mapping[str, Any]) -> bool:
    return True


@dataclass(frozen=True, slots=True)
class Resolver:
    """Подія, що знімає стан: `targets` — події каталогу; їхні ключі будуються з полів цієї події."""

    targets: tuple[str, ...]
    when: Callable[[Mapping[str, Any]], bool] = _always


_ACCOUNT: Final = ("account_id",)
_ORDER: Final = ("order_id",)
_POSITION_SYMBOL: Final = ("account_id", "symbol")

RULES: Final[Mapping[str, EventRule]] = {
    # --- dead-man's switch (ТЗ §12, T5.7) ---
    "heartbeat_not_sent": EventRule("Торговий цикл не живий: heartbeat не надсилається"),
    "heartbeat_unreachable": EventRule("Heartbeat не доходить до зовнішнього сервісу"),
    # T5.16: акаунти в БД є, але жоден не цього `HOST_ID` — одне warning при старті; CRITICAL — `heartbeat_not_sent`.
    # `heartbeat_withheld` свідомо без правила: коротка тиша (старт, перезапуск задачі) і `no_accounts` — лише лог.
    "no_own_accounts": EventRule(
        "Жоден акаунт у БД не прив'язаний до цього комп'ютера (HOST_ID)", ("host_id",), warning=True
    ),
    # T5.17: свій Live-акаунт на комп'ютері без `HEARTBEAT_URL` — warning на кожному старті, ключ — акаунт.
    "live_account_without_heartbeat": EventRule(
        "Live-акаунт працює без dead-man's switch (HEARTBEAT_URL не задано)", ("account_id",), warning=True
    ),
    # --- резервні копії (ТЗ §12.2, T5.21): причина — у ключі, щоб нова причина не злилася з попередньою ---
    "backup_stale": EventRule("Свіжої резервної копії БД і моделей немає", ("reason",), warning=True),
    # --- відправка ордера (ТЗ §7.2, T3.3) ---
    "submission_unknown_escalated": EventRule("Стан ордера невідомий (SUBMISSION_UNKNOWN)", _ORDER),
    "submission_record_failed": EventRule("Результат відправки ордера не записано в БД", _ORDER),
    "submission_resolution_failed": EventRule("Не вдалося з'ясувати долю ордера", _ORDER),
    "submission_cancel_record_failed": EventRule("Скасування ордера не записано в БД", _ORDER),
    "order_request_invalid": EventRule("Запит ордера з БД непридатний", _ORDER),
    "exit_retry_failed": EventRule("Повтор виходу не вдався", ("previous_order_id",)),
    "bot_error_not_recorded": EventRule("Статус ERROR бота не записано", ("bot_id",)),
    # --- ліміти ризику (ТЗ §8.5, T4.2) ---
    "risk_status_changed": EventRule("Статус Risk Engine акаунта змінився", _ACCOUNT, warning=True),
    "risk_drawdown_unconfirmed": EventRule("Просадка за балансом, ще не підтверджена знімком", _ACCOUNT),
    "risk_monitor_failed": EventRule("Монітор лімітів ризику не відпрацював", _ACCOUNT),
    "risk_bot_pause_failed": EventRule("Не вдалося поставити паузу боту за лімітом", ("account_id", "bot_id")),
    # --- Emergency Stop (ТЗ §10, T4.6) ---
    "emergency_stop_requested": EventRule("Потрібен Emergency Stop", ("account_id", "run_id")),
    "emergency_stop_started": EventRule("Emergency Stop запущено", _ACCOUNT),
    # Частоту нагадувань задає сам протокол (`emergency_alert_interval_s`, ТЗ §10.4): кожен його запис — одне
    # повідомлення. Повтори за `critical_repeat_s` (ТЗ §12) несе `emergency_stop_started`.
    "emergency_stop_reminder": EventRule("Emergency Stop ще не досяг цілі", _ACCOUNT, once=True),
    "emergency_stop_completed": EventRule("Emergency Stop завершено", ("account_id", "run_id"), once=True),
    "emergency_stop_reopened": EventRule("Emergency Stop відновлено: на акаунті знову є позиції чи ордери", _ACCOUNT),
    "emergency_close_escalated_ioc": EventRule(
        "Emergency Stop: market не закриває, далі — limit IOC і market по черзі", _ACCOUNT
    ),
    "emergency_foreign_host_order": EventRule(
        "Emergency Stop: ордер з іншого комп'ютера (не чіпається)", ("account_id", "exchange_order_id")
    ),
    "emergency_unrecorded_bot_order": EventRule(
        "Emergency Stop: ордер бота, якого немає в БД", ("account_id", "exchange_order_id")
    ),
    "emergency_order_state_contradicts_exchange": EventRule(
        "Emergency Stop: стан ордера суперечить біржі", ("account_id", "order_id")
    ),
    "emergency_wake_failed": EventRule("Задачу Emergency Stop не вдалося розбудити", _ACCOUNT),
    "emergency_stop_task_died": EventRule("Задача Emergency Stop померла", _ACCOUNT),
    "emergency_stop_loop_failed": EventRule("Прохід Emergency Stop упав", _ACCOUNT),
    "emergency_stop_all_account_failed": EventRule("«Зупинити все»: акаунт не запущено", _ACCOUNT),
    "emergency_release_bot_not_stopped": EventRule(
        "Вихід з Emergency Stop: бота не зупинено", ("account_id", "bot_id")
    ),
    "periodic_emergency_check_failed": EventRule("Перевірка цілі Emergency Stop не вдалася", _ACCOUNT),
    # --- звірка й потік (ТЗ §11) ---
    "startup_reconcile_blocked": EventRule("Стартова звірка заблокована", _ACCOUNT),
    "startup_reconcile_not_confirmed": EventRule("Стартова звірка не підтверджена: є аномалії", _ACCOUNT),
    "startup_reconcile_escalated": EventRule("Стартова звірка не проходить", _ACCOUNT),
    "startup_reconcile_crashed": EventRule("Стартова звірка впала", _ACCOUNT),
    "reconcile_escalated": EventRule("Періодична звірка довго не вдається", _ACCOUNT),
    "private_stream_down": EventRule("Приватний потік біржі недоступний", _ACCOUNT),
    "private_stream_failed": EventRule("Приватний потік біржі впав", _ACCOUNT),
    "private_stream_lost": EventRule("Приватний потік біржі розірвано (reconnect)", _ACCOUNT, warning=True),
    "kline_stream_lost": EventRule("Потік свічок розірвано (reconnect)", ("bot_id", "symbol"), warning=True),
    # --- захист позиції (ТЗ §9) ---
    "protection_deadline_unprotected": EventRule("Позиція без SL після дедлайну", _POSITION_SYMBOL),
    "protection_sl_not_confirmed": EventRule("SL не підтверджено біржею", _POSITION_SYMBOL),
    "protection_unprotected_after_failed_close": EventRule("Позиція без SL, закрити не вдалося", _POSITION_SYMBOL),
    "protection_no_stop_price": EventRule("Немає ціни SL для позиції", _POSITION_SYMBOL),
    "protection_mark_beyond_stop": EventRule("Ціна вже за стопом", _POSITION_SYMBOL),
    "protection_force_close": EventRule("Примусове закриття позиції без SL", _POSITION_SYMBOL),
    "protection_force_close_failed": EventRule("Примусове закриття не вдалося", _POSITION_SYMBOL),
    "protection_degraded": EventRule("Захист позиції деградував", _POSITION_SYMBOL),
    # --- час, інструмент, дані (ТЗ §4, §12) ---
    "clock_drift_exceeded": EventRule("Годинник розходиться з біржею", warning=True),
    "clock_jump_detected": EventRule("Стрибок системного годинника", warning=True),
    "clock_recheck_requested": EventRule("Годинник під сумнівом, потрібна перевірка", ("reason",), warning=True),
    "instrument_not_trading": EventRule("Інструмент не торгується", ("mode", "symbol"), warning=True),
    "data_gap": EventRule("Прогалина в даних", ("source", "exchange", "symbol", "timeframe"), warning=True),
    "bot_data_gap": EventRule("Боту бракує даних (DATA_GAP)", ("bot_id",), warning=True),
    # T5.20 (рішення 0056): зовнішнє закриття датується локальним годинником, який стрибнув уперед.
    "bot_position_closed_in_future": EventRule(
        "Час закриття позиції — у майбутньому: бот не входить, доки свічка його не мине", ("position_id",), warning=True
    ),
    # --- моніторинг моделі (ТЗ §5.7, T5.8): стан триває до ручного відновлення бота ---
    "model_underperforms": EventRule("Модель нижче коридору: бот на паузі (MODEL_UNDERPERFORMS)", ("bot_id",)),
    "corridor_trade_unmeasurable": EventRule("Угоду не виміряти для коридору моделі", ("position_id",)),
    "corridor_evaluation_failed": EventRule("Коридор моделі не оцінено: входи бота заблоковано", ("bot_id",)),
    # T2.32 (рішення 0077): позначка незворотна, тож стан нічим не знімається — повтори до «Підтвердити».
    "model_trial_invalidated": EventRule(
        "Спробу моделі позначено недійсною: її боти нових входів не відкривають", ("trial_id",)
    ),
    # --- локальний API (ТЗ §14, T6.2): інцидент безпеки — повтори CRITICAL, доки людина не підтвердить ---
    "api_confirmation_bruteforce_suspected": EventRule(
        "Підозра на перебір токена підтвердження: підтвердження небезпечних дій тимчасово заблоковано"
    ),
}

_SUBMISSION_TARGETS: Final = (
    "submission_unknown_escalated",
    "submission_record_failed",
    "submission_resolution_failed",
    "submission_cancel_record_failed",
)
_EMERGENCY_TARGETS: Final = (
    "emergency_stop_requested",
    "emergency_stop_started",
    "emergency_stop_reminder",
    "emergency_stop_reopened",
    "emergency_close_escalated_ioc",
    "emergency_wake_failed",
    "emergency_stop_task_died",
    "emergency_stop_loop_failed",
    "emergency_stop_all_account_failed",
    "periodic_emergency_check_failed",
)
_STARTUP_TARGETS: Final = (
    "startup_reconcile_blocked",
    "startup_reconcile_not_confirmed",
    "startup_reconcile_escalated",
    "startup_reconcile_crashed",
)
# `protection_degraded` сюди не входить: SL може бути підтверджений, а символ — ще деградований (`pending_sl`).
_PROTECTION_TARGETS: Final = (
    "protection_deadline_unprotected",
    "protection_sl_not_confirmed",
    "protection_unprotected_after_failed_close",
    "protection_no_stop_price",
    "protection_mark_beyond_stop",
    "protection_force_close",
    "protection_force_close_failed",
)

RESOLVERS: Final[Mapping[str, Resolver]] = {
    "heartbeat_restored": Resolver(("heartbeat_not_sent", "heartbeat_unreachable")),
    "corridor_evaluation_restored": Resolver(("corridor_evaluation_failed",)),
    "submission_unknown_resolved": Resolver(_SUBMISSION_TARGETS),
    "emergency_stop_completed": Resolver(_EMERGENCY_TARGETS),
    "emergency_stop_released": Resolver(_EMERGENCY_TARGETS),
    "risk_status_changed": Resolver(("risk_status_changed",), when=lambda f: f.get("status_after") == "NORMAL"),
    "risk_halt_released": Resolver(("risk_status_changed",)),
    "startup_reconcile_done": Resolver(_STARTUP_TARGETS),
    # Стартова з аномаліями передає акаунт періодичній: боти, виведені нею в роботу, теж знімають стан.
    "periodic_reconcile_resumed": Resolver(_STARTUP_TARGETS),
    "reconcile_recovered": Resolver(("reconcile_escalated",)),
    "private_stream_connected": Resolver(("private_stream_down", "private_stream_failed", "private_stream_lost")),
    "kline_stream_connected": Resolver(("kline_stream_lost",)),
    "position_protected": Resolver(_PROTECTION_TARGETS),
    "position_closed": Resolver((*_PROTECTION_TARGETS, "protection_degraded")),
    # Звірка: позиції на біржі вже немає. Деградацію символу, як і раніше, знімає лише PPM.
    "position_closed_externally": Resolver(_PROTECTION_TARGETS),
    "protection_recovered": Resolver((*_PROTECTION_TARGETS, "protection_degraded")),
    "clock_drift_ok": Resolver(("clock_drift_exceeded",)),
    "clock_jump_reconciled": Resolver(("clock_jump_detected",)),
    "instrument_trading_resumed": Resolver(("instrument_not_trading",)),
    "data_gap_resolved": Resolver(("data_gap",)),
}


def wants(level: str, event: str) -> bool:
    """Чи цікавий запис взагалі (дешева перевірка до маскування)."""
    if event.startswith(OWN_PREFIX):
        return False
    if level in _CRITICAL_LEVELS or event in RESOLVERS:
        return True
    rule = RULES.get(event)
    return level in _WARNING_LEVELS and rule is not None and rule.warning


def _key(event: str, names: tuple[str, ...], fields: Mapping[str, Any]) -> str:
    return "|".join([event, *("" if fields.get(name) is None else str(fields[name]) for name in names)])


def resolved_keys(level: str, fields: Mapping[str, Any]) -> tuple[str, ...]:
    """Ключі сповіщень, стан яких минув із цим записом."""
    resolver = RESOLVERS.get(str(fields.get("event")))
    if resolver is None or not resolver.when(fields):
        return ()
    return tuple(_key(target, RULES[target].key, fields) for target in resolver.targets)


def alert_for(level: str, fields: Mapping[str, Any]) -> Alert | None:
    """Сповіщення за записом логу або `None`."""
    event = str(fields.get("event"))
    if event.startswith(OWN_PREFIX):
        return None
    rule = RULES.get(event)
    if level in _CRITICAL_LEVELS:
        severity = Severity.CRITICAL
    elif level in _WARNING_LEVELS and rule is not None and rule.warning:
        severity = Severity.WARNING
    else:
        return None
    if rule is None:
        present = [f"{name}={fields[name]}" for name in _FALLBACK_KEY if fields.get(name) is not None]
        return Alert(severity, "|".join([event, *present]), _render(None, event, fields))
    return Alert(severity, _key(event, rule.key, fields), _render(rule.title, event, fields))


def is_once(fields: Mapping[str, Any]) -> bool:
    rule = RULES.get(str(fields.get("event")))
    return rule is not None and rule.once


def _cut(value: object) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
    return text if len(text) <= _MAX_VALUE else f"{text[:_MAX_VALUE]}…"


def _render(title: str | None, event: str, fields: Mapping[str, Any]) -> str:
    lines = [event] if title is None else [title, event]
    shown = [name for name in fields if name not in _HIDDEN_FIELDS and name != "hint" and fields[name] is not None]
    shown.sort(key=lambda name: _FIRST_FIELDS.index(name) if name in _FIRST_FIELDS else len(_FIRST_FIELDS))
    for name in shown:
        value = fields[name]
        if isinstance(value, Mapping):
            # Звіт Emergency Stop (ТЗ §10.3 п. 6) та інші словники — по рядку на ключ.
            lines.append(f"{name}:")
            lines += [f"  {key}: {_cut(item)}" for key, item in value.items()]
        elif is_epoch_ms_field(name, value):
            # Момент часу (`from_ms`, `next_retry_at_ms`, …) — локальним часом, а не мілісекундами.
            lines.append(f"{name}: {local_time(value)}")
        else:
            lines.append(f"{name}: {_cut(value)}")
    ts_ms = fields.get("ts_ms")
    if type(ts_ms) is int:
        lines.append(f"Час: {local_time(ts_ms)}")
    if fields.get("hint") is not None:
        lines.append(f"Підказка: {_cut(fields['hint'])}")
    return "\n".join(lines)
