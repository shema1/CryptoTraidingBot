"""Операції життєвого циклу бота (T5.1, `docs/architecture/b2-bot.md` §3): старт, ручна пауза, зняття `MANUAL`,
зупинка. Причини паузи — кожна: хто знімає автоматично, хто лише вручну, кілька причин одночасно (ТЗ §6.1).

Запис у БД — `test_bot_control_db`.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from app.trading.bot_control import LIVE_START_CONFIRM_MAX_AGE_MS
from app.trading.bot_status import (
    AUTO_EXIT_REASONS,
    BotCommandRefused,
    BotState,
    bot_start,
    bot_stop,
    check_status_transition,
    manual_pause,
    manual_resume,
    resume_after_reconcile,
    with_pause_reason,
    without_pause_reason,
)
from app.trading.models import BOT_STATUSES, PAUSE_REASONS

ACTIVE = ("STARTING", "RUNNING", "PAUSED", "RECONCILING")
MANUAL_ONLY = tuple(sorted(set(PAUSE_REASONS) - AUTO_EXIT_REASONS))


def _state(status: str, *reasons: str) -> BotState:
    return BotState(status=status, pause_reasons=reasons)


@st.composite
def states(draw: st.DrawFn) -> BotState:
    status = draw(st.sampled_from(BOT_STATUSES))
    reasons = draw(st.lists(st.sampled_from(PAUSE_REASONS), unique=True, max_size=4))
    if status == "RUNNING":
        reasons = []
    if status == "PAUSED" and not reasons:
        reasons = ["MANUAL"]
    return BotState(status=status, pause_reasons=tuple(reasons))


# --- старт ---


@pytest.mark.parametrize(
    "reasons", [(), ("MANUAL",), ("UNKNOWN_POSITION", "DAILY_LOSS")], ids=["none", "manual", "two"]
)
def test_start_goes_to_starting_and_keeps_reasons(reasons: tuple[str, ...]) -> None:
    """Рішення власника 2026-11-27: причини, що лишились після зупинки, старт не знімає."""
    assert bot_start(_state("STOPPED", *reasons)) == _state("STARTING", *reasons)


@pytest.mark.parametrize("status", [s for s in BOT_STATUSES if s != "STOPPED"])
def test_start_is_refused_unless_stopped(status: str) -> None:
    state = _state(status, "MANUAL") if status == "PAUSED" else _state(status)
    with pytest.raises(BotCommandRefused) as refused:
        bot_start(state)
    assert refused.value.reason == "not_stopped"
    assert refused.value.status == status


def test_start_never_jumps_to_running() -> None:
    """Зі `STARTING` у `RUNNING`/`PAUSED` бота виводить лише звірка (`resume_after_reconcile`)."""
    after = bot_start(_state("STOPPED"))
    assert after.status == "STARTING"
    assert resume_after_reconcile(after) == _state("RUNNING")


# --- ручна пауза ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("RUNNING"), _state("PAUSED", "MANUAL")),
        (_state("PAUSED", "DAILY_LOSS"), _state("PAUSED", "DAILY_LOSS", "MANUAL")),
        (_state("STARTING"), _state("STARTING", "MANUAL")),
        (_state("RECONCILING", "COOLDOWN"), _state("RECONCILING", "COOLDOWN", "MANUAL")),
        (_state("PAUSED", "MANUAL"), _state("PAUSED", "MANUAL")),
    ],
    ids=["running", "paused", "starting", "reconciling", "already"],
)
def test_manual_pause(before: BotState, after: BotState) -> None:
    assert manual_pause(before) == after


@pytest.mark.parametrize("status", ["STOPPED", "ERROR", "EMERGENCY_STOP"])
def test_manual_pause_is_refused_for_inactive_bots(status: str) -> None:
    with pytest.raises(BotCommandRefused) as refused:
        manual_pause(_state(status))
    assert refused.value.reason == "not_active"


# --- зняття MANUAL ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("PAUSED", "MANUAL"), _state("RUNNING")),
        (_state("PAUSED", "MANUAL", "DAILY_LOSS"), _state("PAUSED", "DAILY_LOSS")),
        (_state("PAUSED", "DAILY_LOSS"), _state("PAUSED", "DAILY_LOSS")),
        (_state("STARTING", "MANUAL"), _state("STARTING")),
        (_state("RECONCILING", "MANUAL"), _state("RECONCILING")),
        (_state("RUNNING"), _state("RUNNING")),
        (_state("ERROR", "MANUAL"), _state("ERROR")),
        (_state("STOPPED", "MANUAL"), _state("STOPPED")),
    ],
    ids=["only-manual", "with-daily-loss", "no-manual", "starting", "reconciling", "running", "error", "stopped"],
)
def test_manual_resume_removes_only_manual(before: BotState, after: BotState) -> None:
    """Зі `STARTING`/`RECONCILING` зняття `MANUAL` статус не змінює: виводить звірка."""
    assert manual_resume(before) == after


@pytest.mark.parametrize("reason", MANUAL_ONLY)
def test_manual_resume_never_removes_other_manual_only_reasons(reason: str) -> None:
    if reason == "MANUAL":
        return
    before = _state("PAUSED", "MANUAL", reason)
    assert manual_resume(before) == _state("PAUSED", reason)


# --- зупинка ---


@pytest.mark.parametrize("status", [*ACTIVE, "ERROR"])
def test_stop_goes_to_stopped_and_keeps_reasons(status: str) -> None:
    before = _state(status, "MANUAL") if status == "PAUSED" else _state(status)
    assert bot_stop(before) == BotState(status="STOPPED", pause_reasons=before.pause_reasons)


def test_stop_of_a_stopped_bot_changes_nothing() -> None:
    assert bot_stop(_state("STOPPED", "MANUAL")) == _state("STOPPED", "MANUAL")


def test_stop_is_refused_from_emergency_stop() -> None:
    """Вихід з `EMERGENCY_STOP` — лише `mark_emergency_released` після `RELEASED` запуску."""
    with pytest.raises(BotCommandRefused) as refused:
        bot_stop(_state("EMERGENCY_STOP"))
    assert refused.value.reason == "emergency_stop"


# --- причини паузи: кожна, авто- і ручний вихід, кілька одночасно ---


@pytest.mark.parametrize("reason", sorted(AUTO_EXIT_REASONS))
def test_auto_reason_leaves_pause_automatically_when_it_is_the_last(reason: str) -> None:
    paused = with_pause_reason(_state("RUNNING"), reason)
    assert paused == _state("PAUSED", reason)
    assert without_pause_reason(paused, reason) == _state("RUNNING")
    # MANUAL-операція її не знімає.
    assert manual_resume(paused) == paused


@pytest.mark.parametrize("reason", MANUAL_ONLY)
def test_manual_only_reason_is_never_removed_by_a_trigger(reason: str) -> None:
    paused = with_pause_reason(_state("RUNNING"), reason)
    with pytest.raises(ValueError, match="лише вручну"):
        without_pause_reason(paused, reason)


@pytest.mark.parametrize("auto", sorted(AUTO_EXIT_REASONS))
def test_two_reasons_leave_pause_only_when_both_are_removed(auto: str) -> None:
    state = with_pause_reason(with_pause_reason(_state("RUNNING"), "MANUAL"), auto)
    assert state == _state("PAUSED", "MANUAL", auto)
    after_auto = without_pause_reason(state, auto)
    assert after_auto == _state("PAUSED", "MANUAL")
    assert manual_resume(after_auto) == _state("RUNNING")
    # В іншому порядку — те саме.
    after_manual = manual_resume(state)
    assert after_manual == _state("PAUSED", auto)
    assert without_pause_reason(after_manual, auto) == _state("RUNNING")


def test_three_reasons_including_a_manual_only_one_keep_the_pause() -> None:
    state = _state("PAUSED", "DAILY_LOSS", "MANUAL", "UNKNOWN_POSITION")
    state = without_pause_reason(manual_resume(state), "DAILY_LOSS")
    assert state == _state("PAUSED", "UNKNOWN_POSITION")


# --- властивості ---

_LIFECYCLE = (("pause", manual_pause), ("resume", manual_resume), ("stop", bot_stop), ("start", bot_start))


@given(state=states(), op=st.sampled_from(_LIFECYCLE))
def test_lifecycle_operations_stay_on_the_graph_or_refuse(state: BotState, op: tuple[str, object]) -> None:
    try:
        after = op[1](state)  # type: ignore[operator]
    except BotCommandRefused:
        return
    assert isinstance(after, BotState)
    check_status_transition(state.status, after.status)
    assert set(state.pause_reasons) - {"MANUAL"} <= set(after.pause_reasons)


@given(state=states(), op=st.sampled_from(_LIFECYCLE))
def test_lifecycle_operations_never_make_a_bot_running_except_resume_from_paused(
    state: BotState, op: tuple[str, object]
) -> None:
    """`RUNNING` дає лише зняття `MANUAL` з `PAUSED`, де інших причин немає (старт стрибає лише в `STARTING`)."""
    try:
        after = op[1](state)  # type: ignore[operator]
    except BotCommandRefused:
        return
    if after.status == "RUNNING" and state.status != "RUNNING":
        assert op[0] == "resume"
        assert state == _state("PAUSED", "MANUAL")


def test_migration_freshness_matches_the_code() -> None:
    """Одне число свіжості підтвердження Live: код (`LIVE_START_CONFIRM_MAX_AGE_MS`) і тригер міграції 0012."""
    path = Path(__file__).resolve().parents[2] / "migrations" / "versions" / "0012_bot_starts.py"
    spec = importlib.util.spec_from_file_location("migration_0012", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.LIVE_START_CONFIRM_MAX_AGE_MS == LIVE_START_CONFIRM_MAX_AGE_MS
    assert f"ctb_unix_now_ms() - {LIVE_START_CONFIRM_MAX_AGE_MS}" in module._BOT_START_BRANCH
