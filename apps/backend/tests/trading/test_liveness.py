"""Критерії «торговий цикл живий» (`app/trading/liveness.py`, T5.7, T5.16): будь-яка причина — heartbeat не
надсилається."""

from __future__ import annotations

import inspect
import re
import uuid
from typing import Any, get_args

import pytest

from app.trading.liveness import (
    BOT_CANDLE_MARGIN_MS,
    BOT_START_LIMIT_MS,
    LIVENESS_CODES,
    LOOP_STALE_MS,
    AccountPulse,
    BotPulse,
    RefusalReason,
    RefusedAccount,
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
    *accounts: AccountPulse,
    assembled: bool = True,
    own: tuple[uuid.UUID, ...] = (ACCOUNT,),
    any_accounts: bool = True,
    refused: tuple[RefusedAccount, ...] = (),
) -> tuple[str, ...]:
    return liveness_problems(
        now_mono_ms=NOW,
        assembled=assembled,
        own_accounts=own,
        accounts=accounts,
        any_accounts=any_accounts,
        refused_accounts=refused,
    )


def test_working_loop_has_no_problems() -> None:
    assert _problems(_pulse()) == ()


def test_codes_tuple_matches_the_codes_of_the_function() -> None:
    """T6.17: за `LIVENESS_CODES` «Потребує уваги» бере текст; новий код без запису в кортежі — падіння тут."""
    source = inspect.getsource(liveness_problems).split('"""')[2]
    literals = set(re.findall(r'"([a-z_]+)[:"]', source))
    literals |= {f"account_{reason}" for reason in get_args(RefusalReason)}
    assert "bot_stalled" in literals
    assert literals == set(LIVENESS_CODES)
    assert len(LIVENESS_CODES) == len(set(LIVENESS_CODES))


def test_not_assembled_process_is_not_alive() -> None:
    assert _problems(assembled=False, own=()) == ("runtime_not_assembled",)
    assert _problems(assembled=False, own=(), any_accounts=False) == ("runtime_not_assembled",)
    refused = (RefusedAccount(OTHER, "key_set_mismatch"),)
    assert _problems(assembled=False, own=(), refused=refused) == ("runtime_not_assembled",)


def test_process_without_accounts_is_not_alive() -> None:
    # У БД немає жодного акаунта: торгового циклу немає — heartbeat не має заспокоювати. Єдина тиха причина (T5.16).
    assert _problems(own=(), any_accounts=False) == ("no_accounts",)


def test_accounts_of_another_computer_only_are_not_no_accounts() -> None:
    # T5.16 (б): акаунти є, але жоден не цього `HOST_ID` — помилка `HOST_ID` або БД з іншого комп'ютера.
    assert _problems(own=()) == ("no_own_accounts",)


@pytest.mark.parametrize("reason", ["key_set_mismatch", "unknown_mode"])
def test_refused_own_account_is_reported_instead_of_no_own_accounts(reason: RefusalReason) -> None:
    # T5.16 (в): акаунт цього `HOST_ID`, який процес не збирає, — не «чужі акаунти».
    refused = (RefusedAccount(OTHER, reason),)
    assert _problems(own=(), refused=refused) == (f"account_{reason}:{OTHER}",)


def test_refused_own_account_is_reported_next_to_a_working_one() -> None:
    # Рішення власника 2026-12-15: свій акаунт без захисту з цього процесу — цикл не живий, навіть поруч із робочим.
    refused = (RefusedAccount(OTHER, "key_set_mismatch"), RefusedAccount(BOT, "unknown_mode"))
    assert _problems(_pulse(), refused=refused) == (
        f"account_key_set_mismatch:{OTHER}",
        f"account_unknown_mode:{BOT}",
    )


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
        any_accounts=True,
        down_process_tasks=("guard_clock",),
    )
    assert problems == ("task_down:guard_clock",)
