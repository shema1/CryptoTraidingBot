"""Критерії «торговий цикл живий» (`app/trading/liveness.py`, T5.7): будь-яка причина — heartbeat не надсилається."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from app.trading.liveness import (
    BOT_CANDLE_MARGIN_MS,
    BOT_START_LIMIT_MS,
    LOOP_STALE_MS,
    AccountPulse,
    BotPulse,
    liveness_problems,
)

NOW = 10_000_000_000
HOUR = 3_600_000
ACCOUNT = uuid.uuid4()
OTHER = uuid.uuid4()
BOT = uuid.uuid4()


def _pulse(**overrides: Any) -> AccountPulse:
    values: dict[str, Any] = {
        "account_id": ACCOUNT,
        "reconcile_mono_ms": NOW - 20_000,
        "time_stop_mono_ms": NOW - 15_000,
        "down_tasks": (),
        "bots": (BotPulse(BOT, NOW - HOUR, HOUR),),
    }
    values.update(overrides)
    return AccountPulse(**values)


def _problems(
    *accounts: AccountPulse, assembled: bool = True, own: tuple[uuid.UUID, ...] = (ACCOUNT,)
) -> tuple[str, ...]:
    return liveness_problems(now_mono_ms=NOW, assembled=assembled, own_accounts=own, accounts=accounts)


def test_working_loop_has_no_problems() -> None:
    assert _problems(_pulse()) == ()


def test_not_assembled_process_is_not_alive() -> None:
    assert _problems(assembled=False, own=()) == ("runtime_not_assembled",)


def test_process_without_accounts_is_not_alive() -> None:
    # Торгового циклу немає — heartbeat не має заспокоювати.
    assert _problems(own=()) == ("no_accounts",)


def test_own_account_that_was_not_assembled_is_reported() -> None:
    assert _problems(_pulse(), own=(ACCOUNT, OTHER)) == (f"account_not_assembled:{OTHER}",)


@pytest.mark.parametrize("mark", [None, NOW - LOOP_STALE_MS - 1])
def test_stalled_or_never_finished_reconcile(mark: int | None) -> None:
    assert _problems(_pulse(reconcile_mono_ms=mark)) == (f"reconcile_stalled:{ACCOUNT}",)


@pytest.mark.parametrize("mark", [None, NOW - LOOP_STALE_MS - 1])
def test_stalled_or_never_finished_time_stop(mark: int | None) -> None:
    assert _problems(_pulse(time_stop_mono_ms=mark)) == (f"time_stop_stalled:{ACCOUNT}",)


def test_age_equal_to_the_limit_is_still_alive() -> None:
    assert _problems(_pulse(reconcile_mono_ms=NOW - LOOP_STALE_MS, time_stop_mono_ms=NOW - LOOP_STALE_MS)) == ()


def test_dead_account_task_is_reported() -> None:
    assert _problems(_pulse(down_tasks=("stream",))) == (f"task_down:stream:{ACCOUNT}",)


def test_bot_waiting_for_its_candle_is_alive_up_to_the_margin() -> None:
    at_limit = BotPulse(BOT, NOW - HOUR - BOT_CANDLE_MARGIN_MS, HOUR)
    late = BotPulse(BOT, NOW - HOUR - BOT_CANDLE_MARGIN_MS - 1, HOUR)
    assert _problems(_pulse(bots=(at_limit,))) == ()
    assert _problems(_pulse(bots=(late,))) == (f"bot_stalled:{BOT}",)


def test_starting_bot_has_a_bounded_time_to_report() -> None:
    assert _problems(_pulse(bots=(BotPulse(BOT, NOW - BOT_START_LIMIT_MS, None),))) == ()
    assert _problems(_pulse(bots=(BotPulse(BOT, NOW - BOT_START_LIMIT_MS - 1, None),))) == (f"bot_stalled:{BOT}",)


def test_account_without_bots_is_alive_by_its_account_loops() -> None:
    assert _problems(_pulse(bots=())) == ()


def test_every_problem_of_every_account_is_listed() -> None:
    first = _pulse(reconcile_mono_ms=None)
    second = _pulse(account_id=OTHER, time_stop_mono_ms=None, bots=())
    assert _problems(first, second, own=(ACCOUNT, OTHER)) == (
        f"reconcile_stalled:{ACCOUNT}",
        f"time_stop_stalled:{OTHER}",
    )


def test_dead_process_task_is_reported() -> None:
    problems = liveness_problems(
        now_mono_ms=NOW,
        assembled=True,
        own_accounts=(ACCOUNT,),
        accounts=(_pulse(),),
        down_process_tasks=("guard_clock",),
    )
    assert problems == ("task_down:guard_clock",)
