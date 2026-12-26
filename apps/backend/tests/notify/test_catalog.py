"""Каталог подій (`app/notify/catalog.py`, T5.6): що з логу стає сповіщенням, з яким ключем і що його знімає."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from app.notify.catalog import RESOLVERS, RULES, alert_for, resolved_keys, wants
from app.notify.center import Severity

APP = Path(__file__).resolve().parents[2] / "app"

ACCOUNT = "11111111-1111-1111-1111-111111111111"
RUN = "22222222-2222-2222-2222-222222222222"
ORDER = "33333333-3333-3333-3333-333333333333"

# Пункти «Передано з попередніх задач» блоку T5.6 і плану частини 2.
HANDED_OVER_CRITICAL = (
    "submission_unknown_escalated",
    "submission_record_failed",
    "submission_resolution_failed",
    "exit_retry_failed",
    "bot_error_not_recorded",
    "submission_cancel_record_failed",
    "order_request_invalid",
    "risk_status_changed",
    "emergency_stop_requested",
    "risk_drawdown_unconfirmed",
    "risk_monitor_failed",
    "risk_bot_pause_failed",
    "emergency_wake_failed",
    "emergency_stop_started",
    "emergency_stop_reminder",
    "emergency_stop_completed",
    "emergency_stop_reopened",
    "emergency_close_escalated_ioc",
    "emergency_foreign_host_order",
    "emergency_order_state_contradicts_exchange",
    "emergency_unrecorded_bot_order",
    "emergency_stop_task_died",
    "emergency_stop_loop_failed",
    "emergency_stop_all_account_failed",
    "emergency_release_bot_not_stopped",
    "periodic_emergency_check_failed",
    "startup_reconcile_blocked",
    # ТЗ §5.7 (T5.8): правило зупинки моделі.
    "model_underperforms",
    "corridor_trade_unmeasurable",
    "corridor_evaluation_failed",
    # T2.32 (рішення 0077): без сповіщення бот мовчки перестав би входити.
    "model_trial_invalidated",
    # ТЗ §14 (T6.2): перебір токена підтвердження.
    "api_confirmation_bruteforce_suspected",
)
HANDED_OVER_WARNING = (
    "clock_drift_exceeded",
    "clock_jump_detected",
    "clock_recheck_requested",
    "instrument_not_trading",
    "risk_status_changed",
    # ТЗ §12: WARNING — пропуск даних, reconnect.
    "data_gap",
    "bot_data_gap",
    "private_stream_lost",
    "kline_stream_lost",
    # T5.17: свій Live-акаунт на комп'ютері без dead-man's switch (`HEARTBEAT_URL`).
    "live_account_without_heartbeat",
    # T5.20 (рішення 0056): час закриття позиції в майбутньому — бот не входить, доки свічка його не мине.
    "bot_position_closed_in_future",
    # T5.21: копії БД і models/ немає або вона старша за 26 год.
    "backup_stale",
)


def fields(event: str, **extra: Any) -> dict[str, Any]:
    return {"event": event, "ts_ms": 1_767_225_600_000, "level": "critical", "logger": "app.x", **extra}


@pytest.mark.parametrize("event", HANDED_OVER_CRITICAL)
def test_handed_over_critical_events_are_alerts(event: str) -> None:
    assert event in RULES
    assert wants("critical", event)
    alert = alert_for("critical", fields(event, account_id=ACCOUNT))
    assert alert is not None
    assert alert.severity is Severity.CRITICAL
    assert event in alert.text


@pytest.mark.parametrize("event", HANDED_OVER_WARNING)
def test_handed_over_warning_events_are_alerts(event: str) -> None:
    assert wants("warning", event)
    alert = alert_for("warning", fields(event, account_id=ACCOUNT, symbol="BTCUSDT"))
    assert alert is not None
    assert alert.severity is Severity.WARNING


def test_backup_reasons_are_separate_alerts() -> None:
    alerts = [alert_for("warning", fields("backup_stale", reason=reason)) for reason in ("never", "stale")]
    keys = {alert.key for alert in alerts if alert is not None}
    assert len(keys) == 2


def test_catalog_names_exist_in_the_code() -> None:
    """Перейменована в коді подія не повинна мовчки випасти з каталогу."""
    source = "\n".join(
        path.read_text(encoding="utf-8") for path in APP.rglob("*.py") if "notify" not in path.relative_to(APP).parts
    )
    named = set(RULES) | set(RESOLVERS) | {target for resolver in RESOLVERS.values() for target in resolver.targets}
    missing = sorted(name for name in named if not re.search(rf'"{name}"', source))
    assert missing == []


def test_every_resolver_target_has_a_rule() -> None:
    assert {target for resolver in RESOLVERS.values() for target in resolver.targets} <= set(RULES)


def test_uncatalogued_critical_still_goes_to_telegram() -> None:
    alert = alert_for("critical", fields("something_new_broke", account_id=ACCOUNT, symbol="BTCUSDT"))
    assert alert is not None
    assert alert.severity is Severity.CRITICAL
    assert "something_new_broke" in alert.text
    assert "BTCUSDT" in alert.text


@pytest.mark.parametrize("level", ["warning", "error", "info", "debug"])
def test_uncatalogued_noncritical_is_not_an_alert(level: str) -> None:
    assert not wants(level, "something_routine")
    assert alert_for(level, fields("something_routine")) is None


def test_withheld_heartbeat_alone_is_not_an_alert() -> None:
    # T5.16: при одній `no_accounts` (у БД немає жодного акаунта) у Telegram не йде нічого — лише warning у лозі;
    # тиша понад 5 хв за іншої причини — окремий CRITICAL `heartbeat_not_sent`.
    assert not wants("warning", "heartbeat_withheld")
    assert alert_for("warning", fields("heartbeat_withheld", problems=["no_accounts"])) is None


def test_accounts_of_another_computer_warn_once_per_host() -> None:
    # T5.16 (б), рішення власника 2026-12-15: одне зведене warning при старті, ключ — комп'ютер, не кількість.
    alert = alert_for("warning", fields("no_own_accounts", host_id="ab", accounts=2))
    same = alert_for("warning", fields("no_own_accounts", host_id="ab", accounts=3))
    other = alert_for("warning", fields("no_own_accounts", host_id="cd", accounts=2))
    assert alert is not None
    assert same is not None
    assert other is not None
    assert alert.severity is Severity.WARNING
    assert alert.key == same.key
    assert alert.key != other.key


def test_position_closed_in_the_future_is_keyed_by_the_position() -> None:
    # T5.20: подія повторюється на кожному сигналі входу; ключ — позиція, без часу.
    def alert(position_id: str, now_ms: int) -> Any:
        return alert_for(
            "warning",
            fields("bot_position_closed_in_future", bot_id="b", position_id=position_id, now_ms=now_ms),
        )

    first, same, other = alert(ORDER, 1), alert(ORDER, 2), alert(RUN, 1)
    assert first.key == same.key != other.key
    assert "не входить" in first.text


def test_account_skipped_on_this_host_is_critical_but_a_foreign_one_is_silent() -> None:
    # T5.16 (в): свій акаунт, який процес не збирає, — CRITICAL; чужий `HOST_ID` поруч зі своїми — лише info.
    for event in ("account_skipped_unknown_mode", "account_skipped_key_set_mismatch"):
        alert = alert_for("critical", fields(event, account_id=ACCOUNT))
        assert alert is not None
        assert alert.severity is Severity.CRITICAL
    assert alert_for("info", fields("account_skipped_foreign_host", account_id=ACCOUNT)) is None


def test_catalogued_critical_only_event_at_warning_level_is_silent() -> None:
    # `startup_reconcile_blocked` з `STREAM_NOT_CONNECTED` — warning на кожному старті; це не сповіщення.
    assert alert_for("warning", fields("startup_reconcile_blocked", account_id=ACCOUNT)) is None
    assert alert_for("warning", fields("periodic_emergency_check_failed", account_id=ACCOUNT)) is None


@pytest.mark.parametrize("level", ["critical", "warning"])
def test_own_telegram_events_are_never_routed(level: str) -> None:
    assert not wants(level, "telegram_send_failed")
    assert alert_for(level, fields("telegram_loop_failed")) is None


def test_key_ignores_time_counters_and_text() -> None:
    first = alert_for("critical", fields("private_stream_down", account_id=ACCOUNT, down_ms=60_000, attempts=3))
    later = alert_for(
        "critical",
        {**fields("private_stream_down", account_id=ACCOUNT, down_ms=900_000, attempts=40), "ts_ms": 1_767_226_000_000},
    )
    assert first is not None
    assert later is not None
    assert first.key == later.key
    assert first.text != later.text


def test_keys_follow_the_agreed_identity() -> None:
    def key(event: str, **extra: Any) -> str:
        alert = alert_for("critical", fields(event, **extra))
        assert alert is not None
        return alert.key

    # SUBMISSION_UNKNOWN — за ордером, а не за акаунтом.
    a = key("submission_unknown_escalated", order_id=ORDER, account_id=ACCOUNT)
    assert a == key("submission_unknown_escalated", order_id=ORDER, bot_id="x")
    assert a != key("submission_unknown_escalated", order_id=RUN)
    # `emergency_stop_requested` — за запуском.
    b = key("emergency_stop_requested", account_id=ACCOUNT, run_id=RUN, trigger="UI")
    assert b == key("emergency_stop_requested", account_id=ACCOUNT, run_id=RUN, trigger="RISK_HALTED")
    assert b != key("emergency_stop_requested", account_id=ACCOUNT, run_id=ORDER)
    # `startup_reconcile_blocked` — за акаунтом.
    c = key("startup_reconcile_blocked", account_id=ACCOUNT, trading_block="KEY_CHECK")
    assert c == key("startup_reconcile_blocked", account_id=ACCOUNT, trading_block="OTHER")
    assert c != key("startup_reconcile_blocked", account_id=RUN)


def test_uncatalogued_key_is_bounded_by_the_object_not_by_each_execution() -> None:
    first = alert_for("critical", fields("fill_mismatch", account_id=ACCOUNT, symbol="BTCUSDT", exec_id="e1"))
    second = alert_for("critical", fields("fill_mismatch", account_id=ACCOUNT, symbol="BTCUSDT", exec_id="e2"))
    other = alert_for("critical", fields("fill_mismatch", account_id=ACCOUNT, symbol="ETHUSDT", exec_id="e3"))
    assert first is not None
    assert second is not None
    assert other is not None
    assert first.key == second.key != other.key


def _resolves(resolver: str, level: str, target: str, target_level: str = "critical", **ids: Any) -> bool:
    alert = alert_for(target_level, fields(target, **ids))
    assert alert is not None, target
    return alert.key in resolved_keys(level, fields(resolver, **ids))


@pytest.mark.parametrize(
    ("resolver", "level", "target", "ids"),
    [
        ("submission_unknown_resolved", "info", "submission_unknown_escalated", {"order_id": ORDER}),
        ("submission_unknown_resolved", "info", "submission_record_failed", {"order_id": ORDER}),
        ("emergency_stop_completed", "critical", "emergency_stop_started", {"account_id": ACCOUNT, "run_id": RUN}),
        ("emergency_stop_completed", "critical", "emergency_stop_reminder", {"account_id": ACCOUNT, "run_id": RUN}),
        ("emergency_stop_completed", "critical", "emergency_stop_requested", {"account_id": ACCOUNT, "run_id": RUN}),
        ("emergency_stop_released", "warning", "emergency_stop_started", {"account_id": ACCOUNT, "run_id": RUN}),
        ("risk_halt_released", "warning", "risk_status_changed", {"account_id": ACCOUNT}),
        ("startup_reconcile_done", "info", "startup_reconcile_blocked", {"account_id": ACCOUNT}),
        ("startup_reconcile_done", "info", "startup_reconcile_escalated", {"account_id": ACCOUNT}),
        ("reconcile_recovered", "warning", "reconcile_escalated", {"account_id": ACCOUNT}),
        ("periodic_reconcile_resumed", "info", "startup_reconcile_not_confirmed", {"account_id": ACCOUNT}),
        ("private_stream_connected", "info", "private_stream_down", {"account_id": ACCOUNT}),
        ("position_protected", "info", "protection_sl_not_confirmed", {"account_id": ACCOUNT, "symbol": "BTCUSDT"}),
        ("position_closed", "info", "protection_force_close_failed", {"account_id": ACCOUNT, "symbol": "BTCUSDT"}),
        # Зовнішнє закриття не пише `position_closed`: без цього нова тривога захисту того самого символу після
        # «Підтвердити» мовчала б.
        (
            "position_closed_externally",
            "critical",
            "protection_force_close_failed",
            {"account_id": ACCOUNT, "symbol": "BTCUSDT"},
        ),
    ],
)
def test_state_ending_events_resolve_the_alert(resolver: str, level: str, target: str, ids: dict[str, str]) -> None:
    assert wants(level, resolver)
    assert _resolves(resolver, level, target, **ids)


@pytest.mark.parametrize(
    ("resolver", "target", "ids"),
    [
        ("clock_drift_ok", "clock_drift_exceeded", {}),
        ("instrument_trading_resumed", "instrument_not_trading", {"mode": "demo", "symbol": "BTCUSDT"}),
        (
            "data_gap_resolved",
            "data_gap",
            {"source": "kline", "exchange": "bybit", "symbol": "BTCUSDT", "timeframe": "1h"},
        ),
        ("private_stream_connected", "private_stream_lost", {"account_id": ACCOUNT}),
        ("kline_stream_connected", "kline_stream_lost", {"bot_id": "b-1", "symbol": "BTCUSDT"}),
    ],
)
def test_warning_states_are_resolved(resolver: str, target: str, ids: dict[str, str]) -> None:
    assert _resolves(resolver, "info", target, "warning", **ids)


def test_risk_status_normal_resolves_but_halted_does_not() -> None:
    halted = alert_for("critical", fields("risk_status_changed", account_id=ACCOUNT, status_after="HALTED"))
    assert halted is not None
    normal = fields("risk_status_changed", account_id=ACCOUNT, status_after="NORMAL")
    assert halted.key in resolved_keys("info", normal)
    assert alert_for("info", normal) is None
    assert resolved_keys("critical", fields("risk_status_changed", account_id=ACCOUNT, status_after="HALTED")) == ()


def test_resolve_of_another_object_does_not_touch_the_alert() -> None:
    alert = alert_for("critical", fields("submission_unknown_escalated", order_id=ORDER))
    assert alert is not None
    assert alert.key not in resolved_keys("info", fields("submission_unknown_resolved", order_id=RUN))


def test_only_facts_and_protocol_paced_reminders_are_delivered_once() -> None:
    # Нагадування Emergency Stop повторює сам протокол кожні `emergency_alert_interval_s` (ТЗ §10.4).
    once = [name for name, rule in RULES.items() if rule.once]
    assert once == ["emergency_stop_reminder", "emergency_stop_completed"]


def test_completion_reports_of_different_runs_do_not_replace_each_other() -> None:
    first = alert_for("critical", fields("emergency_stop_completed", account_id=ACCOUNT, run_id=RUN))
    second = alert_for("critical", fields("emergency_stop_completed", account_id=ACCOUNT, run_id=ORDER))
    assert first is not None
    assert second is not None
    assert first.key != second.key


def test_confirmed_stop_loss_does_not_hide_a_still_degraded_symbol() -> None:
    ids = {"account_id": ACCOUNT, "symbol": "BTCUSDT"}
    degraded = alert_for("critical", fields("protection_degraded", **ids))
    assert degraded is not None
    assert degraded.key not in resolved_keys("info", fields("position_protected", **ids))
    assert degraded.key in resolved_keys("info", fields("protection_recovered", **ids))
    assert degraded.key in resolved_keys("info", fields("position_closed", **ids))


def test_text_has_title_event_details_and_time_without_traceback() -> None:
    alert = alert_for(
        "critical",
        fields(
            "emergency_stop_completed",
            account_id=ACCOUNT,
            run_id=RUN,
            closed=1,
            report={"symbols": ["BTCUSDT"], "fills": {"count": 2, "fees": "0.1"}},
            exception="Traceback (most recent call last): boom",
            hint="перевірте позиції",
        ),
    )
    assert alert is not None
    lines = alert.text.splitlines()
    assert lines[0] == RULES["emergency_stop_completed"].title
    assert lines[1] == "emergency_stop_completed"
    assert f"account_id: {ACCOUNT}" in lines
    assert 'symbols: ["BTCUSDT"]' in alert.text
    assert "count" in alert.text
    assert "Час: 2026-01-01 02:00:00 EET (UTC+02:00)" in lines  # локальний час комп'ютера (T5.15)
    assert "Traceback" not in alert.text
    assert lines[-1] == "Підказка: перевірте позиції"
    assert "logger" not in alert.text


def test_long_values_are_cut() -> None:
    alert = alert_for("critical", fields("bot_task_died", error="x" * 10_000, bot_id="b"))
    assert alert is not None
    assert len(alert.text) < 1_000


def test_garbage_timestamp_does_not_break_the_alert() -> None:
    alert = alert_for("critical", {"event": "bot_task_died", "ts_ms": "не число"})
    assert alert is not None


def test_epoch_fields_are_shown_as_local_time_and_durations_stay_numbers() -> None:
    """T5.15: момент часу `*_ms` — локальною датою, тривалість — як була."""
    alert = alert_for("critical", fields("bot_task_died", bot_id="b", from_ms=1_767_225_600_000, down_ms=900_000))
    assert alert is not None
    lines = alert.text.splitlines()
    assert "from_ms: 2026-01-01 02:00:00 EET (UTC+02:00)" in lines
    assert "down_ms: 900000" in lines
    assert "1767225600000" not in alert.text
