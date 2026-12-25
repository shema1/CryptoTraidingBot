"""Центр сповіщень (`app/notify/center.py`, T5.6): дедуплікація, повтори CRITICAL, черга, збої Telegram.

Час — лише `FakeClock`: `step()` надсилає не більше одного повідомлення і повертає, за скільки мс буде наступна робота.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import pytest

from app.core.clock import FakeClock
from app.core.telegram import Button, TelegramRejected, TelegramRetryAfter, TelegramUnavailable
from app.notify.center import (
    ACK_PREFIX,
    NONCRITICAL_TTL_MS,
    QUIET_INTERVALS,
    Alert,
    AlertCenter,
    Severity,
)

REPEAT_S = 300
REPEAT_MS = REPEAT_S * 1000


class FakeSender:
    """Записує тексти; `failures` — винятки наступних відправок по черзі."""

    def __init__(self, *failures: BaseException) -> None:
        self.failures: list[BaseException] = list(failures)
        self.sent: list[str] = []
        self.buttons: list[Sequence[Sequence[Button]]] = []
        self.attempts = 0
        self.delivered = asyncio.Event()

    async def send_message(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> int:
        self.attempts += 1
        if self.failures:
            raise self.failures.pop(0)
        self.sent.append(text)
        self.buttons.append(buttons)
        self.delivered.set()
        return len(self.sent)


class HangingSender(FakeSender):
    async def send_message(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> int:
        self.attempts += 1
        await asyncio.Event().wait()
        raise AssertionError("не досяжно")


def _center(sender: FakeSender, **kwargs: object) -> AlertCenter:
    options: dict[str, object] = {"repeat_s": REPEAT_S, "send_interval_ms": 0, "jitter": lambda: 0.0}
    options.update(kwargs)
    return AlertCenter(sender, **options)  # type: ignore[arg-type]


def critical(key: str = "k", text: str = "немає SL") -> Alert:
    return Alert(Severity.CRITICAL, key, text)


def warning(key: str = "w", text: str = "reconnect") -> Alert:
    return Alert(Severity.WARNING, key, text)


def info(key: str = "i", text: str = "угоду відкрито") -> Alert:
    return Alert(Severity.INFO, key, text)


async def drain(center: AlertCenter, clock: FakeClock, *, horizon_ms: int = 0) -> None:
    """Виконати все, що настане не пізніше `horizon_ms` від поточного моменту."""
    end = clock.monotonic_ms() + horizon_ms
    for _ in range(1000):
        delay = await center.step()
        if delay is None or clock.monotonic_ms() + delay > end:
            return
        clock.advance(delay)
    raise AssertionError("центр не зупиняється")


# ------------------------------------------------------------------ CRITICAL: повтори, підтвердження, стан


@pytest.mark.asyncio
async def test_critical_is_sent_at_once_and_repeated_every_interval(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)

    center.publish(critical())
    await drain(center, fake_clock)
    assert len(sender.sent) == 1
    assert "CRITICAL" in sender.sent[0]
    assert "немає SL" in sender.sent[0]

    fake_clock.advance(REPEAT_MS - 1)
    await drain(center, fake_clock)
    assert len(sender.sent) == 1

    fake_clock.advance(1)
    await drain(center, fake_clock)
    assert len(sender.sent) == 2
    assert "Повтор №1" in sender.sent[1]

    await drain(center, fake_clock, horizon_ms=REPEAT_MS)
    assert len(sender.sent) == 3


@pytest.mark.asyncio
async def test_duplicate_occurrences_do_not_send_extra_messages(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    first = center.publish(critical(text="order 1"))
    await drain(center, fake_clock)

    for _ in range(10):
        fake_clock.advance(20_000)
        assert center.publish(critical(text="order 1 ще раз")) == first
        await drain(center, fake_clock)

    # 200 с < інтервалу повтору: лише перше повідомлення.
    assert len(sender.sent) == 1
    fake_clock.advance(REPEAT_MS)
    await drain(center, fake_clock)
    assert "order 1 ще раз" in sender.sent[1]
    assert "Подій: 11" in sender.sent[1]


@pytest.mark.asyncio
async def test_different_keys_are_independent(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)

    first = center.publish(critical("order:1", "перший"))
    second = center.publish(critical("order:2", "другий"))
    await drain(center, fake_clock)

    assert first != second
    assert len(sender.sent) == 2


@pytest.mark.asyncio
async def test_acknowledge_stops_repeats_but_not_a_new_condition(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    alert_id = center.publish(critical())
    assert alert_id is not None
    await drain(center, fake_clock)

    assert center.acknowledge(alert_id) is True
    # Стан триває (подія повторюється кожні 20 с) — повідомлень немає.
    for _ in range(60):
        fake_clock.advance(20_000)
        center.publish(critical())
        await drain(center, fake_clock)
    assert len(sender.sent) == 1

    # Тиша довша за два інтервали повтору — наступна поява це вже новий випадок.
    fake_clock.advance(2 * REPEAT_MS)
    new_id = center.publish(critical())
    await drain(center, fake_clock)
    assert new_id != alert_id
    assert len(sender.sent) == 2


@pytest.mark.asyncio
async def test_acknowledge_unknown_id_is_refused(fake_clock: FakeClock) -> None:
    center = _center(FakeSender())

    assert center.acknowledge("nope") is False


@pytest.mark.asyncio
async def test_resolve_stops_repeats_and_allows_a_new_alert(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    center.publish(critical())
    await drain(center, fake_clock)

    center.resolve("k")
    await drain(center, fake_clock, horizon_ms=10 * REPEAT_MS)
    assert len(sender.sent) == 1
    assert center.active_critical() == ()

    center.publish(critical())
    await drain(center, fake_clock)
    assert len(sender.sent) == 2


@pytest.mark.asyncio
async def test_resolve_before_delivery_still_delivers_once(fake_clock: FakeClock) -> None:
    sender = FakeSender(TelegramUnavailable("down"))
    center = _center(sender)
    center.publish(critical())
    await center.step()  # перша спроба не вдалась
    center.resolve("k")

    await drain(center, fake_clock, horizon_ms=10 * REPEAT_MS)

    assert len(sender.sent) == 1
    assert center.active_critical() == ()


@pytest.mark.asyncio
async def test_resolve_unknown_key_is_harmless(fake_clock: FakeClock) -> None:
    center = _center(FakeSender())

    center.resolve("missing")


@pytest.mark.asyncio
async def test_active_critical_lists_unresolved(fake_clock: FakeClock) -> None:
    center = _center(FakeSender())
    alert_id = center.publish(critical("order:1", "перший"))
    await drain(center, fake_clock)

    [active] = center.active_critical()

    assert (active.alert_id, active.key, active.text, active.acknowledged, active.deliveries) == (
        alert_id,
        "order:1",
        "перший",
        False,
        1,
    )


@pytest.mark.asyncio
async def test_acknowledged_silent_critical_leaves_the_list_without_new_events(fake_clock: FakeClock) -> None:
    """T6.17: після підтвердження черга порожня, `publish`/`step` може довго не бути — запис не висить вічно."""
    center = _center(FakeSender())
    acknowledged = center.publish(critical("k1", "підтверджений"))
    center.publish(critical("k2", "не підтверджений"))
    await drain(center, fake_clock)
    assert acknowledged is not None
    assert center.acknowledge(acknowledged)

    fake_clock.advance(QUIET_INTERVALS * REPEAT_MS // 2)
    assert [alert.key for alert in center.active_critical()] == ["k1", "k2"]
    fake_clock.advance(QUIET_INTERVALS * REPEAT_MS)
    # Непідтверджений лишається, скільки б не мовчав.
    assert [alert.key for alert in center.active_critical()] == ["k2"]


@pytest.mark.asyncio
async def test_active_critical_text_is_scrubbed_for_the_api(fake_clock: FakeClock) -> None:
    """`GET /system/alerts` (T6.1) віддає текст після маскування, як і Telegram; збій маскування текст ховає."""
    center = _center(FakeSender(), scrub=lambda text: text.replace("s3cret-value", "***"))
    center.publish(critical("k1", "ключ s3cret-value у тексті"))

    [active] = center.active_critical()
    assert active.text == "ключ *** у тексті"

    def broken(text: str) -> str:
        raise RuntimeError("scrub failed")

    hidden = _center(FakeSender(), scrub=broken)
    hidden.publish(critical("k2", "ключ s3cret-value"))
    [active] = hidden.active_critical()
    assert "s3cret-value" not in active.text


# ------------------------------------------------------------------ збої Telegram


@pytest.mark.asyncio
async def test_critical_survives_a_long_outage(fake_clock: FakeClock) -> None:
    sender = FakeSender(*[TelegramUnavailable("down")] * 500)
    center = _center(sender)
    center.publish(critical())

    await drain(center, fake_clock, horizon_ms=3 * 3_600_000)
    assert sender.sent == []
    assert [a.key for a in center.active_critical()] == ["k"]

    sender.failures.clear()
    await drain(center, fake_clock, horizon_ms=61_000)
    assert len(sender.sent) == 1


@pytest.mark.asyncio
async def test_backoff_grows_and_is_capped(fake_clock: FakeClock) -> None:
    sender = FakeSender(*[TelegramUnavailable("down")] * 12)
    center = _center(sender)
    center.publish(critical())

    delays = []
    for _ in range(12):
        delay = await center.step()
        assert delay is not None
        delays.append(delay)
        fake_clock.advance(delay)

    assert delays[:4] == [1000, 2000, 4000, 8000]
    assert max(delays) == 60_000


@pytest.mark.asyncio
async def test_jitter_only_lengthens_the_backoff(fake_clock: FakeClock) -> None:
    center = _center(FakeSender(TelegramUnavailable("down")), jitter=lambda: 1.0)
    center.publish(critical())

    assert await center.step() == 1200


@pytest.mark.asyncio
async def test_retry_after_is_honoured(fake_clock: FakeClock) -> None:
    sender = FakeSender(TelegramRetryAfter(120))
    center = _center(sender)
    center.publish(critical())

    assert await center.step() == 120_000
    fake_clock.advance(119_999)
    await center.step()
    assert sender.attempts == 1
    fake_clock.advance(1)
    await center.step()
    assert len(sender.sent) == 1


@pytest.mark.asyncio
async def test_failure_blocks_other_messages_until_backoff_passes(fake_clock: FakeClock) -> None:
    sender = FakeSender(TelegramRetryAfter(10))
    center = _center(sender)
    center.publish(critical("a", "a"))
    await center.step()
    center.publish(critical("b", "b"))

    await center.step()

    assert sender.attempts == 1


@pytest.mark.asyncio
async def test_rejected_critical_is_kept_and_does_not_block_others(fake_clock: FakeClock) -> None:
    sender = FakeSender(TelegramRejected(400, "Bad Request"))
    center = _center(sender)
    center.publish(critical("a", "перший"))
    center.publish(critical("b", "другий"))

    await drain(center, fake_clock)
    assert [t for t in sender.sent if "другий" in t]
    assert [a.key for a in center.active_critical()] == ["a", "b"]

    await drain(center, fake_clock, horizon_ms=61_000)
    assert [t for t in sender.sent if "перший" in t]


@pytest.mark.asyncio
async def test_rejected_noncritical_is_dropped(fake_clock: FakeClock) -> None:
    sender = FakeSender(TelegramRejected(400, "Bad Request"))
    center = _center(sender)
    center.publish(warning())

    await drain(center, fake_clock, horizon_ms=3_600_000)

    assert sender.attempts == 1
    assert center.dropped == 1


@pytest.mark.asyncio
async def test_unexpected_sender_error_is_treated_as_unavailable(fake_clock: FakeClock) -> None:
    sender = FakeSender(RuntimeError("bug"))
    center = _center(sender)
    center.publish(critical())

    assert await center.step() == 1000
    fake_clock.advance(1000)
    await drain(center, fake_clock)
    assert len(sender.sent) == 1


@pytest.mark.asyncio
async def test_cancellation_keeps_the_alert_pending(fake_clock: FakeClock) -> None:
    sender = HangingSender()
    center = _center(sender)
    center.publish(critical())
    task = asyncio.create_task(center.step())
    await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert [a.key for a in center.active_critical()] == ["k"]


@pytest.mark.asyncio
async def test_noncritical_expires_after_ttl(fake_clock: FakeClock) -> None:
    sender = FakeSender(*[TelegramUnavailable("down")] * 1000)
    center = _center(sender)
    center.publish(info())

    await drain(center, fake_clock, horizon_ms=NONCRITICAL_TTL_MS + 120_000)

    assert center.dropped == 1
    assert await center.step() is None


@pytest.mark.asyncio
async def test_noncritical_is_delivered_after_a_short_outage(fake_clock: FakeClock) -> None:
    sender = FakeSender(*[TelegramUnavailable("down")] * 5)
    center = _center(sender)
    center.publish(info())

    await drain(center, fake_clock, horizon_ms=600_000)

    assert len(sender.sent) == 1
    assert center.dropped == 0


# ------------------------------------------------------------------ INFO / WARNING


@pytest.mark.asyncio
@pytest.mark.parametrize("alert", [info(), warning()], ids=["info", "warning"])
async def test_noncritical_is_sent_once(alert: Alert, fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)

    assert center.publish(alert) is None
    await drain(center, fake_clock, horizon_ms=10 * REPEAT_MS)

    assert len(sender.sent) == 1
    assert alert.severity.name in sender.sent[0]


@pytest.mark.asyncio
async def test_noncritical_with_same_key_is_throttled(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    for _ in range(5):
        center.publish(warning())
        fake_clock.advance(30_000)
    await drain(center, fake_clock)
    assert len(sender.sent) == 1

    fake_clock.advance(REPEAT_MS)
    center.publish(warning())
    await drain(center, fake_clock)
    assert len(sender.sent) == 2


@pytest.mark.asyncio
async def test_resolve_clears_the_throttle(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    center.publish(warning())
    center.resolve("w")

    center.publish(warning())
    await drain(center, fake_clock)

    assert len(sender.sent) == 2


@pytest.mark.asyncio
async def test_critical_goes_before_queued_noncritical(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    center.publish(info("1", "перший"))
    center.publish(warning("2", "другий"))
    center.publish(critical("3", "важливе"))

    await drain(center, fake_clock)

    assert "важливе" in sender.sent[0]
    assert "перший" in sender.sent[1]
    assert "другий" in sender.sent[2]


@pytest.mark.asyncio
async def test_queue_overflow_drops_oldest_noncritical_only(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender, max_pending=3)
    for index in range(10):
        center.publish(info(f"i{index}", f"info {index}"))
        center.publish(critical(f"c{index}", f"critical {index}"))

    assert center.dropped == 7
    await drain(center, fake_clock)

    assert sum("CRITICAL" in text for text in sender.sent) == 10
    assert [i for i in range(10) if any(f"info {i}" in t for t in sender.sent)] == [7, 8, 9]


@pytest.mark.asyncio
async def test_dropped_count_is_reported_with_the_next_message(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender, max_pending=1)
    center.publish(info("a", "a"))
    center.publish(info("b", "b"))

    await drain(center, fake_clock)

    assert "Відкинуто INFO/WARNING: 1" in sender.sent[0]
    center.publish(info("c", "c"))
    await drain(center, fake_clock)
    assert "Відкинуто" not in sender.sent[1]


@pytest.mark.asyncio
async def test_sends_are_paced(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender, send_interval_ms=1000)
    center.publish(critical("a"))
    center.publish(critical("b"))

    assert await center.step() == 1000
    await center.step()
    assert sender.attempts == 1
    fake_clock.advance(1000)
    await center.step()
    assert sender.attempts == 2


@pytest.mark.asyncio
async def test_secrets_are_scrubbed_from_the_text(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender, scrub=lambda text: text.replace("s3cret-value", "***"))
    center.publish(critical(text="key s3cret-value leaked"))

    await drain(center, fake_clock)

    assert "s3cret-value" not in sender.sent[0]
    assert "***" in sender.sent[0]


@pytest.mark.asyncio
async def test_failing_scrubber_never_sends_the_raw_text(fake_clock: FakeClock) -> None:
    def broken(_: str) -> str:
        raise RuntimeError("boom")

    sender = FakeSender()
    center = _center(sender, scrub=broken)
    center.publish(critical(text="секретний вміст"))

    await drain(center, fake_clock)

    assert "секретний вміст" not in sender.sent[0]
    assert "CRITICAL" in sender.sent[0]


@pytest.mark.parametrize("repeat_s", [0, -1])
def test_repeat_interval_must_be_positive(repeat_s: int) -> None:
    with pytest.raises(ValueError, match="repeat_s"):
        AlertCenter(FakeSender(), repeat_s=repeat_s)


def test_alert_key_and_text_must_not_be_empty() -> None:
    with pytest.raises(ValueError, match="key"):
        Alert(Severity.INFO, "", "x")
    with pytest.raises(ValueError, match="text"):
        Alert(Severity.INFO, "k", "")


# ------------------------------------------------------------------ run(): викликач не чекає Telegram


@pytest.mark.asyncio
async def test_hanging_telegram_never_delays_the_publisher_or_the_bot_loop(fake_clock: FakeClock) -> None:
    sender = HangingSender()
    center = _center(sender)
    runner = asyncio.create_task(center.run())
    ticks = 0

    async def bot_cycle() -> None:
        nonlocal ticks
        for _ in range(200):
            center.publish(critical(f"order:{ticks}"))
            center.publish(info(f"trade:{ticks}"))
            ticks += 1
            await asyncio.sleep(0)

    try:
        async with asyncio.timeout(2):
            await bot_cycle()
        assert ticks == 200
        assert sender.attempts == 1
        assert not runner.done()
    finally:
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner


@pytest.mark.asyncio
async def test_run_delivers_alerts_published_while_idle(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    runner = asyncio.create_task(center.run())
    try:
        await asyncio.sleep(0.02)
        center.publish(critical())
        async with asyncio.timeout(2):
            await sender.delivered.wait()
    finally:
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner
    assert len(sender.sent) == 1


@pytest.mark.asyncio
async def test_run_survives_a_sender_that_always_fails(fake_clock: FakeClock) -> None:
    sender = FakeSender(*[RuntimeError("bug")] * 100)
    center = _center(sender)
    center.publish(critical())
    runner = asyncio.create_task(center.run())
    try:
        await asyncio.sleep(0.05)
        assert not runner.done()
    finally:
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner


@pytest.mark.asyncio
async def test_a_new_critical_goes_before_overdue_repeats(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    for index in range(3):
        center.publish(critical(f"old-{index}", f"старе {index}"))
    await drain(center, fake_clock)
    fake_clock.advance(REPEAT_MS)  # усі три старі прострочені для повтору
    center.publish(critical("new", "нова тривога"))
    await center.step()
    assert "нова тривога" in sender.sent[-1]


@pytest.mark.asyncio
async def test_failing_reflects_the_last_attempt(fake_clock: FakeClock) -> None:
    sender = FakeSender(TelegramUnavailable("down"))
    center = _center(sender)
    center.publish(critical())
    assert not center.failing
    await center.step()
    assert center.failing
    fake_clock.advance(120_000)
    await center.step()
    assert not center.failing


# ------------------------------------------------------------------ кнопка «Підтвердити»


@pytest.mark.asyncio
async def test_every_repeating_critical_carries_its_ack_button(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    alert_id = center.publish(critical())

    await drain(center, fake_clock, horizon_ms=REPEAT_MS)

    assert len(sender.sent) == 2
    for buttons in sender.buttons:
        [[button]] = buttons
        assert button.text == "Підтвердити"
        assert button.callback_data == f"{ACK_PREFIX}{alert_id}"


@pytest.mark.asyncio
async def test_notices_and_one_time_criticals_have_no_button(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    center.publish(info())
    center.publish(critical("once"))
    center.resolve("once")  # факт, а не стан: повторів не буде — підтверджувати нічого

    await drain(center, fake_clock)

    assert len(sender.sent) == 2
    assert [tuple(buttons) for buttons in sender.buttons] == [(), ()]


@pytest.mark.asyncio
async def test_every_message_names_the_computer(fake_clock: FakeClock) -> None:
    """T5.15: перший рядок кожного повідомлення — рівень і комп'ютер, повтор CRITICAL теж."""
    sender = FakeSender()
    center = _center(sender, origin="u1 · Mykola1")
    center.publish(critical())
    center.publish(warning())
    center.publish(info())
    await drain(center, fake_clock, horizon_ms=REPEAT_S * 1000)
    heads = [text.splitlines()[0] for text in sender.sent]
    assert heads[:3] == [
        "🔴 CRITICAL — 💻 u1 · Mykola1",
        "🟠 WARNING — 💻 u1 · Mykola1",
        "ℹ️ INFO — 💻 u1 · Mykola1",
    ]
    assert heads[3] == "🔴 CRITICAL — 💻 u1 · Mykola1"
    assert "Повтор №1" in sender.sent[3]


@pytest.mark.asyncio
async def test_without_origin_the_head_is_just_the_level(fake_clock: FakeClock) -> None:
    sender = FakeSender()
    center = _center(sender)
    center.publish(info())
    await drain(center, fake_clock)
    assert sender.sent[0].splitlines()[0] == "ℹ️ INFO"
