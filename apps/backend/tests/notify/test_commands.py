"""Вхідні дії Telegram (`app/notify/commands.py`, ТЗ §10.1, §12, T5.6): «Підтвердити», «Зупинити все» з підтвердженням.

Час — лише `FakeClock`; `step()` — один `getUpdates` з обробкою; задачі «Зупинити все» чекає `wait_stops()`.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from app.core.clock import FakeClock
from app.core.telegram import Button, TelegramRejected, TelegramRetryAfter, TelegramUnavailable
from app.notify.commands import CANCEL_WAIT_S, CONFIRM_TTL_MS, StopAllResult, TelegramCommands

CHAT = 4242
STRANGER = 999


class FakeBot:
    """Черга оновлень і все, що бот надіслав. `send_failures` — винятки наступних `send_message` по черзі."""

    def __init__(self) -> None:
        self.batches: list[list[object] | BaseException] = []
        self.polls: list[tuple[int | None, int]] = []
        self.sent: list[tuple[str, Sequence[Sequence[Button]]]] = []
        self.answers: list[tuple[str, str]] = []
        self.send_failures: list[BaseException] = []
        self.answer_failure: BaseException | None = None
        self._ids = itertools.count(100)

    async def get_updates(self, *, offset: int | None, timeout_s: int) -> list[object]:
        self.polls.append((offset, timeout_s))
        if not self.batches:
            return []
        batch = self.batches.pop(0)
        if isinstance(batch, BaseException):
            raise batch
        return batch

    async def send_message(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> int:
        if self.send_failures:
            raise self.send_failures.pop(0)
        self.sent.append((text, buttons))
        return len(self.sent)

    async def answer_callback_query(self, callback_query_id: str, text: str) -> None:
        if self.answer_failure is not None:
            raise self.answer_failure
        self.answers.append((callback_query_id, text))

    def message(self, text: str, *, chat: int = CHAT) -> dict[str, Any]:
        return {"update_id": next(self._ids), "message": {"message_id": 1, "chat": {"id": chat}, "text": text}}

    def press(self, data: str, *, chat: int = CHAT) -> dict[str, Any]:
        update_id = next(self._ids)
        return {
            "update_id": update_id,
            "callback_query": {"id": f"cq-{update_id}", "data": data, "message": {"chat": {"id": chat}}},
        }

    @property
    def texts(self) -> list[str]:
        return [text for text, _ in self.sent]


class World:
    def __init__(self) -> None:
        self.bot = FakeBot()
        self.acked: list[str] = []
        self.known_alerts: set[str] = set()
        self.stops = 0
        self.stop_result: StopAllResult | BaseException = StopAllResult(started=("main (demo)",))
        self.sleeps: list[float] = []
        nonces = (f"nonce{n}" for n in itertools.count(1))
        self.commands = TelegramCommands(
            self.bot,
            chat_id=str(CHAT),
            host_id="m1",
            acknowledge=self._acknowledge,
            stop_all=self._stop_all,
            sleep=self._sleep,
            new_nonce=lambda: next(nonces),
        )

    def _acknowledge(self, alert_id: str) -> bool:
        self.acked.append(alert_id)
        return alert_id in self.known_alerts

    async def _stop_all(self) -> StopAllResult:
        self.stops += 1
        if isinstance(self.stop_result, BaseException):
            raise self.stop_result
        return self.stop_result

    async def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)

    async def feed(self, *updates: object) -> None:
        self.bot.batches.append(list(updates))
        await self.commands.step()
        await self.commands.wait_stops(timeout_s=1)

    def confirm_data(self) -> str:
        """`callback_data` кнопки підтвердження з останнього повідомлення з кнопками."""
        buttons = next(buttons for _, buttons in reversed(self.bot.sent) if buttons)
        return buttons[0][0].callback_data


@pytest.fixture
def world() -> World:
    return World()


pytestmark = pytest.mark.asyncio


# ------------------------------------------------------------------ «Зупинити все»


@pytest.mark.parametrize("text", ["/stop_all", "/stop_all@my_trading_bot", "Зупинити все", "  зупинити ВСЕ  "])
async def test_stop_command_only_asks_for_confirmation(world: World, text: str) -> None:
    await world.feed(world.bot.message(text))

    assert world.stops == 0
    [(prompt, buttons)] = world.bot.sent
    assert "m1" in prompt
    assert str(CONFIRM_TTL_MS // 1000) in prompt
    assert [row[0].callback_data for row in buttons] == ["stop:nonce1", "cancel:nonce1"]


async def test_confirmed_stop_runs_once_and_reports(world: World) -> None:
    await world.feed(world.bot.message("/stop_all"))
    data = world.confirm_data()

    await world.feed(world.bot.press(data))
    await world.feed(world.bot.press(data))  # nonce одноразовий

    assert world.stops == 1
    assert any("main (demo)" in text for text in world.bot.texts)
    assert "НЕ запущено" in world.bot.texts[-1]
    assert len(world.bot.answers) == 2


async def test_two_presses_in_one_batch_stop_once(world: World) -> None:
    await world.feed(world.bot.message("/stop_all"))
    data = world.confirm_data()

    await world.feed(world.bot.press(data), world.bot.press(data))

    assert world.stops == 1


async def test_confirmation_expires_after_ttl(world: World, fake_clock: FakeClock) -> None:
    await world.feed(world.bot.message("/stop_all"))
    data = world.confirm_data()
    fake_clock.advance(CONFIRM_TTL_MS)

    await world.feed(world.bot.press(data))

    assert world.stops == 0
    assert "НЕ запущено" in world.bot.texts[-1]


async def test_confirmation_just_before_ttl_is_accepted(world: World, fake_clock: FakeClock) -> None:
    await world.feed(world.bot.message("/stop_all"))
    fake_clock.advance(CONFIRM_TTL_MS - 1)

    await world.feed(world.bot.press(world.confirm_data()))

    assert world.stops == 1


async def test_new_command_replaces_the_previous_nonce(world: World) -> None:
    await world.feed(world.bot.message("/stop_all"))
    old = world.confirm_data()
    await world.feed(world.bot.message("/stop_all"))
    new = world.confirm_data()

    await world.feed(world.bot.press(old))
    assert world.stops == 0

    await world.feed(world.bot.press(new))  # чужа / стара кнопка не «спалює» чинний nonce
    assert world.stops == 1


@pytest.mark.parametrize("data", ["stop:forged", "stop:", "stop", "garbage", "", "stop:nonce1x"])
async def test_forged_callback_does_not_stop(world: World, data: str) -> None:
    await world.feed(world.bot.message("/stop_all"))

    await world.feed(world.bot.press(data))

    assert world.stops == 0


async def test_confirm_without_a_command_does_not_stop(world: World) -> None:
    await world.feed(world.bot.press("stop:nonce1"))

    assert world.stops == 0


async def test_cancel_discards_the_nonce(world: World) -> None:
    await world.feed(world.bot.message("/stop_all"))
    data = world.confirm_data()

    await world.feed(world.bot.press("cancel:nonce1"))
    await world.feed(world.bot.press(data))

    assert world.stops == 0


async def test_failed_accounts_are_reported(world: World) -> None:
    world.stop_result = StopAllResult(started=("a (demo)",), failed=("b (testnet)",))
    await world.feed(world.bot.message("/stop_all"))

    await world.feed(world.bot.press(world.confirm_data()))

    report = world.bot.texts[-1]
    assert "a (demo)" in report
    assert "b (testnet)" in report
    assert "НЕ запущено" in report


async def test_account_this_backend_does_not_run_is_not_reported_as_being_closed(world: World) -> None:
    world.stop_result = StopAllResult(started=("a (demo)",), unattended=("live (live)",))
    await world.feed(world.bot.message("/stop_all"))

    await world.feed(world.bot.press(world.confirm_data()))

    lines = world.bot.texts[-1].splitlines()
    [attended] = [line for line in lines if "a (demo)" in line]
    [alone] = [line for line in lines if "live (live)" in line]
    assert "Звіт" in attended
    assert "НЕ закриваються" in alone
    assert "вручну" in alone
    assert "Звіт" not in alone


async def test_button_of_an_undelivered_prompt_still_works(world: World) -> None:
    """Тайм-аут після того, як Telegram прийняв запит: кнопка в чаті є, тож вона має діяти."""
    world.bot.send_failures = [TelegramUnavailable("down")] * 3
    await world.feed(world.bot.message("/stop_all"))
    assert world.bot.sent == []

    await world.feed(world.bot.press("stop:nonce1"))

    assert world.stops == 1


@pytest.mark.parametrize("document", ["docs/runbooks/getting-started.md", "docs/runbooks/emergency-stop.md"])
async def test_runbooks_name_the_confirmation_ttl_from_the_code(document: str) -> None:
    text = (Path(__file__).parents[4] / document).read_text(encoding="utf-8")

    assert f"{CONFIRM_TTL_MS // 1000} с" in text


async def test_stop_that_ignores_cancellation_does_not_double_the_wait(world: World) -> None:
    release = asyncio.Event()

    async def stubborn() -> StopAllResult:
        while not release.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await release.wait()
        return StopAllResult(started=())

    world.commands._stop_all = stubborn
    await world.feed(world.bot.message("/stop_all"))
    world.bot.batches.append([world.bot.press(world.confirm_data())])
    await world.commands.step()
    loop = asyncio.get_running_loop()
    started = loop.time()

    await world.commands.wait_stops(timeout_s=1)

    assert loop.time() - started < 1 + CANCEL_WAIT_S + 0.5  # не 2 × 1 с
    release.set()
    await asyncio.sleep(0.01)


async def test_no_own_accounts_is_reported(world: World) -> None:
    world.stop_result = StopAllResult(started=())
    await world.feed(world.bot.message("/stop_all"))

    await world.feed(world.bot.press(world.confirm_data()))

    assert "немає акаунтів" in world.bot.texts[-1]


async def test_failed_stop_is_reported_and_the_next_attempt_works(world: World) -> None:
    world.stop_result = OSError("db is down: password=hunter2")
    await world.feed(world.bot.message("/stop_all"))

    await world.feed(world.bot.press(world.confirm_data()))

    assert "НЕ запущено" in world.bot.texts[-1]
    assert "hunter2" not in world.bot.texts[-1]
    world.stop_result = StopAllResult(started=("main (demo)",))
    await world.feed(world.bot.message("/stop_all"))
    await world.feed(world.bot.press(world.confirm_data()))
    assert world.stops == 2


async def test_stop_runs_even_when_telegram_replies_fail(world: World) -> None:
    await world.feed(world.bot.message("/stop_all"))
    data = world.confirm_data()
    world.bot.answer_failure = TelegramUnavailable("down")
    world.bot.send_failures = [TelegramUnavailable("down")] * 10

    await world.feed(world.bot.press(data))

    assert world.stops == 1


async def test_prompt_is_retried_after_flood_limit(world: World) -> None:
    world.bot.send_failures = [TelegramRetryAfter(600), TelegramUnavailable("down")]

    await world.feed(world.bot.message("/stop_all"))

    assert len(world.bot.sent) == 1
    assert world.sleeps
    assert max(world.sleeps) <= 10  # довгу паузу Telegram команда не чекає повністю


async def test_ttl_counts_from_the_delivered_prompt(world: World, fake_clock: FakeClock) -> None:
    async def slow_sleep(seconds: float) -> None:
        fake_clock.advance(int(seconds * 1000))

    world.commands._sleep = slow_sleep
    world.bot.send_failures = [TelegramRetryAfter(10)]
    await world.feed(world.bot.message("/stop_all"))
    fake_clock.advance(CONFIRM_TTL_MS - 1)

    await world.feed(world.bot.press(world.confirm_data()))

    assert world.stops == 1


async def test_stop_keeps_running_when_polling_is_cancelled(world: World) -> None:
    release = asyncio.Event()
    done: list[bool] = []

    async def slow_stop() -> StopAllResult:
        await release.wait()
        done.append(True)
        return StopAllResult(started=("main (demo)",))

    world.commands._stop_all = slow_stop
    await world.feed(world.bot.message("/stop_all"))
    world.bot.batches.append([world.bot.press(world.confirm_data())])
    poll = asyncio.create_task(world.commands.step())
    await asyncio.sleep(0)
    poll.cancel()
    release.set()
    await world.commands.wait_stops(timeout_s=1)

    assert done == [True]


async def test_hanging_stop_is_cancelled_after_the_timeout(world: World) -> None:
    async def hang() -> StopAllResult:
        await asyncio.Event().wait()
        raise AssertionError("не досяжно")

    world.commands._stop_all = hang
    await world.feed(world.bot.message("/stop_all"))
    world.bot.batches.append([world.bot.press(world.confirm_data())])
    await world.commands.step()

    await asyncio.wait_for(world.commands.wait_stops(timeout_s=0.05), timeout=2)


# ------------------------------------------------------------------ лише `TELEGRAM_CHAT_ID`


async def test_another_chat_gets_no_reply_and_no_effect(world: World) -> None:
    world.known_alerts.add("a1")

    await world.feed(world.bot.message("/stop_all", chat=STRANGER), world.bot.press("ack:a1", chat=STRANGER))

    assert world.bot.sent == []
    assert world.bot.answers == []
    assert world.acked == []


async def test_another_chat_cannot_press_the_confirmation(world: World) -> None:
    await world.feed(world.bot.message("/stop_all"))

    await world.feed(world.bot.press(world.confirm_data(), chat=STRANGER))

    assert world.stops == 0


@pytest.mark.parametrize(
    "update",
    [
        None,
        "text",
        {},
        {"update_id": "7"},
        {"update_id": 7, "message": None},
        {"update_id": 7, "message": {"chat": {"id": str(CHAT)}, "text": "/stop_all"}},
        {"update_id": 7, "message": {"chat": {"id": CHAT}}},
        {"update_id": 7, "message": {"chat": {"id": CHAT}, "text": 5}},
        {"update_id": 7, "edited_message": {"chat": {"id": CHAT}, "text": "/stop_all"}},
        {"update_id": 7, "callback_query": {"id": "x", "data": "stop:nonce1"}},
        {"update_id": 7, "callback_query": {"data": "ack:a1", "message": {"chat": {"id": CHAT}}}},
    ],
)
async def test_malformed_updates_are_ignored(world: World, update: object) -> None:
    await world.feed(update)

    assert world.bot.sent == []
    assert world.stops == 0
    assert world.acked == []


@pytest.mark.parametrize("text", ["/stop", "/stopall", "зупинити", "/stop_all now please", "привіт"])
async def test_other_texts_do_nothing(world: World, text: str) -> None:
    await world.feed(world.bot.message(text))

    assert world.bot.sent == []


async def test_help_names_the_command(world: World) -> None:
    await world.feed(world.bot.message("/start"))

    assert "/stop_all" in world.bot.texts[0]


# ------------------------------------------------------------------ «Підтвердити»


async def test_ack_button_only_acknowledges(world: World) -> None:
    world.known_alerts.add("abcdef0123456789")

    await world.feed(world.bot.press("ack:abcdef0123456789"))

    assert world.acked == ["abcdef0123456789"]
    assert world.stops == 0
    assert world.bot.sent == []
    [(_, answer)] = world.bot.answers
    assert "Повтори зупинено" in answer


async def test_ack_of_a_gone_alert_says_so(world: World) -> None:
    await world.feed(world.bot.press("ack:0000000000000000"))

    [(_, answer)] = world.bot.answers
    assert "неактуальне" in answer


# ------------------------------------------------------------------ опитування


async def test_offset_advances_past_every_update_even_a_broken_one(world: World) -> None:
    world.bot.batches = [[{"update_id": 5, "message": 1}, {"update_id": 9, "callback_query": []}], []]

    await world.commands.step()
    await world.commands.step()

    assert world.bot.polls[0][0] is None
    assert world.bot.polls[1][0] == 10
    assert world.bot.polls[1][1] > 0  # long polling


async def test_a_crashing_handler_does_not_repeat_the_update(world: World) -> None:
    def boom(_alert_id: str) -> bool:
        raise RuntimeError("bug")

    world.commands._acknowledge = boom
    update = world.bot.press("ack:a1")

    await world.feed(update, world.bot.message("/stop_all"))
    await world.commands.step()

    assert len(world.bot.sent) == 1  # наступне оновлення тієї ж пачки оброблено
    offset = world.bot.polls[-1][0]
    assert offset is not None
    assert offset > update["update_id"]


async def test_updates_accumulated_before_start_are_skipped(world: World) -> None:
    old = world.bot.message("/stop_all")
    world.bot.batches = [[old]]

    await world.commands.skip_backlog()

    assert world.bot.polls == [(-1, 0)]
    assert world.stops == 0
    [(notice, buttons)] = world.bot.sent  # людина знає, що команду не виконано
    assert "пропущено" in notice
    assert buttons == ()
    await world.commands.step()
    assert world.bot.polls[-1][0] == old["update_id"] + 1


async def test_nothing_to_skip_sends_nothing(world: World) -> None:
    await world.commands.skip_backlog()

    assert world.bot.sent == []


async def test_skipped_update_of_a_stranger_sends_nothing(world: World) -> None:
    world.bot.batches = [[world.bot.message("/stop_all", chat=STRANGER)]]

    await world.commands.skip_backlog()

    assert world.bot.sent == []


async def test_nothing_is_handled_until_the_backlog_is_skipped(world: World) -> None:
    world.bot.batches = [TelegramUnavailable("down"), TelegramRetryAfter(7), [world.bot.press("ack:a1")], []]

    await world.commands.skip_backlog()

    assert [offset for offset, _ in world.bot.polls] == [-1, -1, -1]
    assert world.acked == []
    assert world.sleeps == [1, 7]


async def test_poll_failures_back_off_and_recover(world: World) -> None:
    world.bot.batches = [
        TelegramUnavailable("down"),
        TelegramUnavailable("down"),
        TelegramRejected(409, "Conflict: terminated by other getUpdates request"),
        [world.bot.press("ack:a1")],
        TelegramUnavailable("down"),
    ]

    for _ in range(5):
        await world.commands.step()

    assert world.acked == ["a1"]
    assert world.sleeps == [1, 2, 60, 1]


async def test_run_survives_an_unexpected_failure(world: World) -> None:
    world.bot.batches = [[], RuntimeError("bug"), [world.bot.press("ack:a1")]]
    reached = asyncio.Event()

    async def sleep(seconds: float) -> None:
        await asyncio.sleep(0)

    def acknowledge(alert_id: str) -> bool:
        reached.set()
        return True

    world.commands._sleep = sleep
    world.commands._acknowledge = acknowledge
    task = asyncio.create_task(world.commands.run())
    await asyncio.wait_for(reached.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
