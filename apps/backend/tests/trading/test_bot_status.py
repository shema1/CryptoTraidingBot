"""Модуль статусів бота: граф §6.1, сила статусів, причини паузи (рішення 0031; T3.5).

Запис у БД — `test_bot_status_db`.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from app.trading.bot_status import (
    ALLOWED_STATUS_TRANSITIONS,
    AUTO_EXIT_REASONS,
    BOT_STATUS_STRENGTH,
    MANUAL_RELEASE_REASONS,
    BotState,
    BotStatusViolation,
    check_status_transition,
    emergency_released,
    emergency_stop,
    escalate_error,
    process_start,
    reconcile_trigger,
    release_manual_reason,
    resume_after_reconcile,
    stopped_bot_has_position,
    with_pause_reason,
    without_pause_reason,
)
from app.trading.models import BOT_STATUSES, PAUSE_REASONS

ACTIVE = ("STARTING", "RUNNING", "PAUSED", "RECONCILING")


def _state(status: str, *reasons: str) -> BotState:
    return BotState(status=status, pause_reasons=reasons)


@st.composite
def states(draw: st.DrawFn) -> BotState:
    status = draw(st.sampled_from(BOT_STATUSES))
    if status == "RUNNING":
        reasons: list[str] = []
    else:
        reasons = draw(st.lists(st.sampled_from(PAUSE_REASONS), unique=True, min_size=1 if status == "PAUSED" else 0))
    return BotState(status=status, pause_reasons=tuple(reasons))


# --- Граф §6.1 і сила статусів ---


def test_graph_follows_the_spec() -> None:
    """ТЗ §6.1 + рішення 0031: життєвий цикл, звірка, старт процесу, `ERROR`/`EMERGENCY_STOP` і ручний `STOPPED`."""
    expected = {
        ("STOPPED", "STARTING"),
        ("STARTING", "RUNNING"),
        ("STARTING", "PAUSED"),
        ("RUNNING", "PAUSED"),
        ("PAUSED", "RUNNING"),
        ("RUNNING", "RECONCILING"),
        ("PAUSED", "RECONCILING"),
        ("RECONCILING", "RUNNING"),
        ("RECONCILING", "PAUSED"),
        # Старт процесу (рішення 0031 п. 8).
        ("RUNNING", "STARTING"),
        ("PAUSED", "STARTING"),
        ("RECONCILING", "STARTING"),
        # `OPEN`-позиція `STOPPED`-бота без активного бота на символі (документ блоку, 6.3, крок 6).
        ("STOPPED", "ERROR"),
        *((status, "ERROR") for status in ACTIVE),
        *((status, "EMERGENCY_STOP") for status in (*ACTIVE, "ERROR")),
        *((status, "STOPPED") for status in (*ACTIVE, "ERROR", "EMERGENCY_STOP")),
    }
    assert expected == ALLOWED_STATUS_TRANSITIONS


def test_strength_order() -> None:
    s = BOT_STATUS_STRENGTH
    assert s["EMERGENCY_STOP"] > s["ERROR"] > s["STARTING"] == s["RECONCILING"] > s["PAUSED"] > s["RUNNING"]
    # `STOPPED` — поза силою: його не змінюють тригери, лише життєвий цикл.
    assert set(s) == set(BOT_STATUSES) - {"STOPPED"}


@pytest.mark.parametrize("edge", sorted(ALLOWED_STATUS_TRANSITIONS))
def test_every_allowed_edge_passes(edge: tuple[str, str]) -> None:
    check_status_transition(*edge)


@pytest.mark.parametrize(
    "edge",
    sorted((a, b) for a in BOT_STATUSES for b in BOT_STATUSES if a != b and (a, b) not in ALLOWED_STATUS_TRANSITIONS),
)
def test_every_other_edge_is_a_violation(edge: tuple[str, str]) -> None:
    with pytest.raises(BotStatusViolation):
        check_status_transition(*edge)


def test_same_status_is_not_a_transition() -> None:
    for status in BOT_STATUSES:
        check_status_transition(status, status)


def test_unknown_status_is_a_value_error() -> None:
    with pytest.raises(ValueError, match="статус"):
        check_status_transition("RUNNING", "NOPE")


# --- Стан бота відповідає CHECK-ам `bots` ---


@pytest.mark.parametrize(
    ("status", "reasons"),
    [("RUNNING", ("MANUAL",)), ("PAUSED", ()), ("NOPE", ()), ("PAUSED", ("NOPE",)), ("", ())],
)
def test_impossible_rows_are_rejected(status: str, reasons: tuple[str, ...]) -> None:
    with pytest.raises(ValueError, match=r"статус|причин|RUNNING|PAUSED"):
        BotState(status=status, pause_reasons=reasons)


def test_duplicate_reasons_are_collapsed_in_order() -> None:
    assert _state("PAUSED", "MANUAL", "DRIFT", "MANUAL").pause_reasons == ("MANUAL", "DRIFT")


# --- Тригер звірки ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("RUNNING"), _state("RECONCILING")),
        (_state("PAUSED", "MANUAL"), _state("RECONCILING", "MANUAL")),
        (_state("STARTING"), _state("STARTING")),
        (_state("RECONCILING", "DRIFT"), _state("RECONCILING", "DRIFT")),
        (_state("ERROR"), _state("ERROR")),
        (_state("EMERGENCY_STOP"), _state("EMERGENCY_STOP")),
        (_state("STOPPED"), _state("STOPPED")),
    ],
)
def test_reconcile_trigger(before: BotState, after: BotState) -> None:
    assert reconcile_trigger(before) == after


# --- Старт процесу (рішення 0031 п. 8, Б1 §4; T4.4) ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("RUNNING"), _state("STARTING")),
        (_state("PAUSED", "UNKNOWN_POSITION"), _state("STARTING", "UNKNOWN_POSITION")),
        (_state("RECONCILING", "DAILY_LOSS"), _state("STARTING", "DAILY_LOSS")),
        (_state("STARTING", "MANUAL"), _state("STARTING", "MANUAL")),
        (_state("ERROR", "DRIFT"), _state("ERROR", "DRIFT")),
        (_state("EMERGENCY_STOP"), _state("EMERGENCY_STOP")),
        (_state("STOPPED"), _state("STOPPED")),
    ],
)
def test_process_start(before: BotState, after: BotState) -> None:
    """До запуску потоку й циклів активні боти — `STARTING` з тими самими причинами; `ERROR`, `EMERGENCY_STOP` і
    `STOPPED` лишаються (ТЗ §6.1)."""
    assert process_start(before) == after


# --- Вихід зі звірки — у попередній статус (рішення 0031 п. 1, 8) ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("RECONCILING"), _state("RUNNING")),
        (_state("RECONCILING", "UNKNOWN_POSITION"), _state("PAUSED", "UNKNOWN_POSITION")),
        (_state("STARTING"), _state("RUNNING")),
        (_state("STARTING", "DAILY_LOSS"), _state("PAUSED", "DAILY_LOSS")),
        (_state("RUNNING"), _state("RUNNING")),
        (_state("PAUSED", "MANUAL"), _state("PAUSED", "MANUAL")),
        (_state("ERROR"), _state("ERROR")),
        (_state("EMERGENCY_STOP"), _state("EMERGENCY_STOP")),
        (_state("STOPPED"), _state("STOPPED")),
    ],
)
def test_resume_after_reconcile(before: BotState, after: BotState) -> None:
    assert resume_after_reconcile(before) == after


# --- Ескалація в `ERROR` ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("RUNNING"), _state("ERROR")),
        (_state("PAUSED", "MANUAL"), _state("ERROR", "MANUAL")),
        (_state("STARTING"), _state("ERROR")),
        (_state("RECONCILING", "DRIFT"), _state("ERROR", "DRIFT")),
        (_state("ERROR"), _state("ERROR")),
        (_state("EMERGENCY_STOP"), _state("EMERGENCY_STOP")),
        (_state("STOPPED"), _state("STOPPED")),
    ],
)
def test_escalate_error(before: BotState, after: BotState) -> None:
    assert escalate_error(before) == after


# --- Emergency Stop (крок 1, T4.6) ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("RUNNING"), _state("EMERGENCY_STOP")),
        (_state("PAUSED", "DAILY_LOSS"), _state("EMERGENCY_STOP", "DAILY_LOSS")),
        (_state("STARTING"), _state("EMERGENCY_STOP")),
        (_state("RECONCILING", "UNKNOWN_POSITION"), _state("EMERGENCY_STOP", "UNKNOWN_POSITION")),
        (_state("ERROR", "DRIFT"), _state("EMERGENCY_STOP", "DRIFT")),
        (_state("EMERGENCY_STOP"), _state("EMERGENCY_STOP")),
        (_state("STOPPED"), _state("STOPPED")),
    ],
)
def test_emergency_stop(before: BotState, after: BotState) -> None:
    """Б1 §6.4 крок 1: усі боти акаунта, крім `STOPPED`, — `EMERGENCY_STOP` з тими самими причинами (`STOPPED` не
    змінюється: інакше порушився б `uq_bots_account_id_symbol_active`)."""
    assert emergency_stop(before) == after
    check_status_transition(before.status, after.status)


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("EMERGENCY_STOP"), _state("STOPPED")),
        (_state("EMERGENCY_STOP", "DAILY_LOSS"), _state("STOPPED", "DAILY_LOSS")),
        (_state("STOPPED"), _state("STOPPED")),
        (_state("RUNNING"), _state("RUNNING")),
        (_state("PAUSED", "MANUAL"), _state("PAUSED", "MANUAL")),
        (_state("ERROR"), _state("ERROR")),
        (_state("RECONCILING"), _state("RECONCILING")),
    ],
)
def test_emergency_released(before: BotState, after: BotState) -> None:
    """Вихід з Emergency Stop (рішення 0031 п. 9, T4.6 3/3): лише `EMERGENCY_STOP` → `STOPPED`, причини лишаються."""
    assert emergency_released(before) == after
    check_status_transition(before.status, after.status)


# --- `OPEN`-позиція `STOPPED`-бота (T4.4) ---


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (_state("STOPPED"), _state("ERROR")),
        (_state("RUNNING"), _state("RUNNING")),
        (_state("STARTING"), _state("STARTING")),
        (_state("PAUSED", "MANUAL"), _state("PAUSED", "MANUAL")),
        (_state("ERROR"), _state("ERROR")),
        (_state("EMERGENCY_STOP"), _state("EMERGENCY_STOP")),
    ],
)
def test_stopped_bot_has_position(before: BotState, after: BotState) -> None:
    """Лише `STOPPED` → `ERROR` (ребро графа §6.1 для стартової звірки); активні статуси не змінюються."""
    assert stopped_bot_has_position(before) == after
    check_status_transition(before.status, after.status)


# --- Причини паузи ---


@pytest.mark.parametrize(
    ("before", "reason", "after"),
    [
        (_state("RUNNING"), "DAILY_LOSS", _state("PAUSED", "DAILY_LOSS")),
        (_state("PAUSED", "MANUAL"), "DAILY_LOSS", _state("PAUSED", "MANUAL", "DAILY_LOSS")),
        (_state("PAUSED", "DAILY_LOSS"), "DAILY_LOSS", _state("PAUSED", "DAILY_LOSS")),
        (_state("RECONCILING"), "UNKNOWN_POSITION", _state("RECONCILING", "UNKNOWN_POSITION")),
        (_state("STARTING"), "DAILY_LOSS", _state("STARTING", "DAILY_LOSS")),
        (_state("ERROR"), "DRIFT", _state("ERROR", "DRIFT")),
        (_state("EMERGENCY_STOP"), "COOLDOWN", _state("EMERGENCY_STOP", "COOLDOWN")),
        (_state("STOPPED"), "INSTRUMENT_NOT_TRADING", _state("STOPPED", "INSTRUMENT_NOT_TRADING")),
    ],
)
def test_with_pause_reason(before: BotState, reason: str, after: BotState) -> None:
    assert with_pause_reason(before, reason) == after


@pytest.mark.parametrize(
    ("before", "reason", "after"),
    [
        (_state("PAUSED", "DAILY_LOSS"), "DAILY_LOSS", _state("RUNNING")),
        (_state("PAUSED", "MANUAL", "DAILY_LOSS"), "DAILY_LOSS", _state("PAUSED", "MANUAL")),
        (_state("PAUSED", "MANUAL"), "DAILY_LOSS", _state("PAUSED", "MANUAL")),
        (_state("RECONCILING", "COOLDOWN"), "COOLDOWN", _state("RECONCILING")),
        (_state("STARTING", "COOLDOWN"), "COOLDOWN", _state("STARTING")),
        (_state("ERROR", "COOLDOWN"), "COOLDOWN", _state("ERROR")),
        (_state("EMERGENCY_STOP", "COOLDOWN"), "COOLDOWN", _state("EMERGENCY_STOP")),
        (_state("STOPPED", "COOLDOWN"), "COOLDOWN", _state("STOPPED")),
        (_state("RUNNING"), "COOLDOWN", _state("RUNNING")),
    ],
)
def test_without_pause_reason(before: BotState, reason: str, after: BotState) -> None:
    assert without_pause_reason(before, reason) == after


def test_auto_exit_reasons_follow_the_spec() -> None:
    """ТЗ §6.1: автоматично знімаються лише ці причини. Решту знімає людина (T6.2), не тригер."""
    assert (
        frozenset({"DAILY_LOSS", "COOLDOWN", "DATA_GAP", "INSTRUMENT_NOT_TRADING", "MODEL_SWAP", "LEVERAGE_MISMATCH"})
        == AUTO_EXIT_REASONS
    )
    assert frozenset(PAUSE_REASONS) > AUTO_EXIT_REASONS


@pytest.mark.parametrize("reason", sorted(set(PAUSE_REASONS) - AUTO_EXIT_REASONS))
def test_manual_only_reason_cannot_be_removed_automatically(reason: str) -> None:
    with pytest.raises(ValueError, match="вручну"):
        without_pause_reason(_state("PAUSED", reason), reason)


@pytest.mark.parametrize("reason", ["NOPE", ""])
def test_unknown_reason_is_rejected(reason: str) -> None:
    with pytest.raises(ValueError, match="невідому причину"):
        with_pause_reason(_state("RUNNING"), reason)
    with pytest.raises(ValueError, match="невідому причину"):
        without_pause_reason(_state("RUNNING"), reason)


# --- Властивості для всіх станів ---

_TRIGGERS = (
    ("reconcile", reconcile_trigger),
    ("emergency_stop", emergency_stop),
    ("error", escalate_error),
    ("process_start", process_start),
    *((f"pause:{r}", lambda s, r=r: with_pause_reason(s, r)) for r in PAUSE_REASONS),
)
_ALL_OPS = (
    *_TRIGGERS,
    ("resume", resume_after_reconcile),
    ("stopped_position", stopped_bot_has_position),
    ("emergency_released", emergency_released),
    *((f"unpause:{r}", lambda s, r=r: without_pause_reason(s, r)) for r in sorted(AUTO_EXIT_REASONS)),
)


@given(state=states(), op=st.sampled_from(_ALL_OPS))
def test_every_operation_stays_on_the_graph(state: BotState, op: tuple[str, object]) -> None:
    after = op[1](state)  # type: ignore[operator]
    assert isinstance(after, BotState)
    check_status_transition(state.status, after.status)


@given(state=states(), op=st.sampled_from(_TRIGGERS))
def test_a_trigger_never_weakens_the_status_nor_touches_stopped(state: BotState, op: tuple[str, object]) -> None:
    """Слабший тригер не перезаписує сильніший статус; `STOPPED` тригери не змінюють (рішення 0031 п. 3)."""
    after = op[1](state)  # type: ignore[operator]
    if state.status == "STOPPED":
        assert after.status == "STOPPED"
    else:
        assert BOT_STATUS_STRENGTH[after.status] >= BOT_STATUS_STRENGTH[state.status]


@given(state=states(), op=st.sampled_from(_ALL_OPS))
def test_reasons_are_kept_except_the_one_removed(state: BotState, op: tuple[str, object]) -> None:
    """Жодна операція не губить причину паузи, крім тієї, яку знімає явно."""
    name = op[0]
    after = op[1](state)  # type: ignore[operator]
    removed = name.split(":", 1)[1] if name.startswith("unpause:") else None
    assert set(state.pause_reasons) - {removed} <= set(after.pause_reasons)


@given(state=states())
def test_resume_goes_to_the_previous_status_by_reasons(state: BotState) -> None:
    after = resume_after_reconcile(state)
    if state.status in ("RECONCILING", "STARTING"):
        status = "PAUSED" if state.pause_reasons else "RUNNING"
        assert after == BotState(status=status, pause_reasons=state.pause_reasons)
    else:
        assert after == state


# --- Єдиний писач `bots.status` / `pause_reasons` ---


def test_only_the_status_module_writes_bot_status() -> None:
    """Рішення 0031 п. 3: статус і причини паузи пише лише `app/trading/bot_status.py`."""
    app = Path(__file__).resolve().parents[2] / "app"
    writes = re.compile(
        r"update\(Bot\)|insert\(Bot\)|\bBot\(|\bbot\.(status|pause_reasons)\s*=[^=]|(?i:update\s+bots\b)"
    )
    offenders = [
        str(path.relative_to(app))
        for path in app.rglob("*.py")
        if path.relative_to(app).as_posix() not in ("trading/bot_status.py", "trading/models.py")
        and writes.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


# --- ручне зняття причин «лише вручну» (T6.2) ---


def test_manual_release_is_called_only_by_the_human_command() -> None:
    """Рев'ю T6.2: причину «лише вручну» знімає лише `bot_control.release_pause_reason` (умови: підтвердження Live,
    допуск акаунта, серія drift). Виклик `release_manual_reason` / `mark_reason_released` деінде — автоматичний вихід
    повз ці умови (ТЗ §6.1)."""
    app = Path(__file__).resolve().parents[2] / "app"
    calls = re.compile(r"\b(release_manual_reason|mark_reason_released)\(")
    callers = sorted(
        path.relative_to(app).as_posix() for path in app.rglob("*.py") if calls.search(path.read_text(encoding="utf-8"))
    )
    assert callers == ["trading/bot_control.py", "trading/bot_status.py"]


@pytest.mark.parametrize("reason", sorted(MANUAL_RELEASE_REASONS))
def test_release_manual_reason_drops_it_and_resumes_when_none_left(reason: str) -> None:
    assert release_manual_reason(BotState("PAUSED", (reason,)), reason) == BotState("RUNNING", ())
    assert release_manual_reason(BotState("PAUSED", (reason, "COOLDOWN")), reason) == BotState("PAUSED", ("COOLDOWN",))


def test_manual_release_reasons_are_the_manual_only_ones_of_tz_6_1() -> None:
    """ТЗ §6.1: «лише вручну» — усе, що не знімається автоматично, крім `MANUAL` (його знімає `manual_resume`)."""
    assert frozenset({"DRIFT", "MODEL_UNDERPERFORMS", "UNKNOWN_POSITION", "FOREIGN_HOST_ORDERS"}) == (
        MANUAL_RELEASE_REASONS
    )
    assert frozenset(PAUSE_REASONS) - AUTO_EXIT_REASONS - {"MANUAL"} == MANUAL_RELEASE_REASONS


@pytest.mark.parametrize("reason", ["MANUAL", "DAILY_LOSS", "COOLDOWN", "DATA_GAP", "MODEL_SWAP", "LEVERAGE_MISMATCH"])
def test_release_manual_reason_refuses_other_reasons(reason: str) -> None:
    with pytest.raises(ValueError, match="не знімає"):
        release_manual_reason(BotState("PAUSED", (reason,)), reason)


@pytest.mark.parametrize("status", ["STOPPED", "STARTING", "RECONCILING", "ERROR", "EMERGENCY_STOP"])
def test_release_manual_reason_keeps_any_other_status(status: str) -> None:
    after = release_manual_reason(BotState(status, ("UNKNOWN_POSITION", "MANUAL")), "UNKNOWN_POSITION")
    assert after == BotState(status, ("MANUAL",))


def test_release_of_an_absent_reason_changes_nothing() -> None:
    state = BotState("PAUSED", ("MANUAL",))
    assert release_manual_reason(state, "DRIFT") == state
