"""Цикл dead-man's switch (`app/core/heartbeat.py`, T5.7): ping лише коли торговий цикл живий."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

import pytest
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.core.healthchecks import HeartbeatError
from app.core.heartbeat import HEARTBEAT_ESCALATION_MS, HEARTBEAT_INTERVAL_MS, Heartbeat
from tests.conftest import FAKE_NOW_MS

pytestmark = pytest.mark.asyncio


class _Client:
    def __init__(self) -> None:
        self.pings = 0
        self.fail = False
        self.closed = False

    async def ping(self) -> None:
        if self.fail:
            raise HeartbeatError("OSError")
        self.pings += 1

    async def aclose(self) -> None:
        self.closed = True


class _Probe:
    def __init__(self) -> None:
        self.problems: tuple[str, ...] = ()
        self.error: Exception | None = None

    def __call__(self) -> Sequence[str]:
        if self.error is not None:
            raise self.error
        return self.problems


async def _steps(beat: Heartbeat, clock: FakeClock, count: int) -> None:
    for _ in range(count):
        await beat.step()
        clock.advance(HEARTBEAT_INTERVAL_MS)


# Кроків, щоб серія тривала не менше `HEARTBEAT_ESCALATION_MS`.
ESCALATING = HEARTBEAT_ESCALATION_MS // HEARTBEAT_INTERVAL_MS + 1


def _count(logs: Sequence[Mapping[str, Any]], event: str, level: str) -> int:
    return sum(1 for row in logs if row["event"] == event and row["log_level"] == level)


async def test_interval_is_the_one_from_the_spec() -> None:
    assert HEARTBEAT_INTERVAL_MS == 60_000


async def test_alive_loop_pings_every_step(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    await _steps(beat, fake_clock, 3)
    assert client.pings == 3
    assert beat.last_delivered_at_ms == FAKE_NOW_MS + 2 * HEARTBEAT_INTERVAL_MS


async def test_a_skipped_or_failed_ping_keeps_the_last_delivery(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    await beat.step()
    delivered = beat.last_delivered_at_ms
    assert delivered == FAKE_NOW_MS
    probe.problems = ("reconcile_stalled:x",)
    fake_clock.advance(HEARTBEAT_INTERVAL_MS)
    await beat.step()
    client.fail = True
    probe.problems = ()
    fake_clock.advance(HEARTBEAT_INTERVAL_MS)
    await beat.step()
    assert client.pings == 1
    assert beat.last_delivered_at_ms == delivered


async def test_stalled_loop_is_silent_and_escalates_once(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    probe.problems = ("reconcile_stalled:x",)
    with capture_logs() as logs:
        await _steps(Heartbeat(client, probe), fake_clock, ESCALATING + 3)
    assert client.pings == 0
    assert _count(logs, "heartbeat_withheld", "warning") == 1
    assert _count(logs, "heartbeat_not_sent", "critical") == 1


async def test_no_accounts_alone_is_not_critical(fake_clock: FakeClock) -> None:
    # Без акаунтів на цьому комп'ютері нема чого торгувати й захищати: ping не йде, але й CRITICAL немає.
    client, probe = _Client(), _Probe()
    probe.problems = ("no_accounts",)
    with capture_logs() as logs:
        await _steps(Heartbeat(client, probe), fake_clock, ESCALATING + 3)
    assert client.pings == 0
    assert _count(logs, "heartbeat_withheld", "warning") == 1
    assert _count(logs, "heartbeat_not_sent", "critical") == 0


async def test_accounts_of_another_computer_escalate(fake_clock: FakeClock) -> None:
    # T5.16 (б): акаунти в БД є, але жоден не цього `HOST_ID` — позицію звідси ніхто не захищає, тиша неприпустима.
    client, probe = _Client(), _Probe()
    probe.problems = ("no_own_accounts",)
    with capture_logs() as logs:
        await _steps(Heartbeat(client, probe), fake_clock, ESCALATING)
    assert client.pings == 0
    assert _count(logs, "heartbeat_not_sent", "critical") == 1


@pytest.mark.parametrize("problem", ["account_key_set_mismatch:x", "account_unknown_mode:x"])
async def test_refused_own_account_escalates(fake_clock: FakeClock, problem: str) -> None:
    # T5.16 (в): свій акаунт, який процес не збирає, ескалює як звичайна причина.
    client, probe = _Client(), _Probe()
    probe.problems = (problem,)
    with capture_logs() as logs:
        await _steps(Heartbeat(client, probe), fake_clock, ESCALATING)
    assert _count(logs, "heartbeat_not_sent", "critical") == 1


async def test_no_accounts_with_another_reason_still_escalates(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    probe.problems = ("no_accounts", "task_down:guard_clock")
    with capture_logs() as logs:
        await _steps(Heartbeat(client, probe), fake_clock, ESCALATING)
    assert _count(logs, "heartbeat_not_sent", "critical") == 1


async def test_account_without_key_still_escalates(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    probe.problems = ("account_not_assembled:x",)
    with capture_logs() as logs:
        await _steps(Heartbeat(client, probe), fake_clock, ESCALATING)
    assert _count(logs, "heartbeat_not_sent", "critical") == 1


async def test_silence_without_accounts_counts_once_a_real_reason_appears(fake_clock: FakeClock) -> None:
    # Тиша без акаунтів для зовнішнього сервісу — теж тиша: справжня причина після неї ескалює одразу (fail-closed).
    # Рівень `Heartbeat` не знає, звідки причина; у живому процесі це насамперед збій проби (тест нижче).
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    with capture_logs() as logs:
        probe.problems = ("no_accounts",)
        await _steps(beat, fake_clock, ESCALATING)
        probe.problems = ("reconcile_stalled:x",)
        await _steps(beat, fake_clock, 1)
    assert _count(logs, "heartbeat_not_sent", "critical") == 1


async def test_failed_liveness_check_after_a_quiet_silence_escalates_at_once(fake_clock: FakeClock) -> None:
    # Знімок акаунтів `TradingRuntime` фіксується при збиранні, тож у живому процесі після `no_accounts` інша причина —
    # насамперед `liveness_check_failed:*` (T5.16): тиша без акаунтів уже довша за межу, CRITICAL — на першому кроці.
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    with capture_logs() as logs:
        probe.problems = ("no_accounts",)
        await _steps(beat, fake_clock, ESCALATING)
        assert _count(logs, "heartbeat_not_sent", "critical") == 0
        probe.error = RuntimeError("boom")
        await _steps(beat, fake_clock, 1)
    (critical,) = [row for row in logs if row["event"] == "heartbeat_not_sent"]
    assert critical["problems"] == ["liveness_check_failed:RuntimeError"]
    assert client.pings == 0


async def test_short_startup_gap_is_not_critical(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    probe.problems = ("runtime_not_assembled",)
    with capture_logs() as logs:
        await _steps(beat, fake_clock, 1)
        probe.problems = ()
        await _steps(beat, fake_clock, 1)
    assert client.pings == 1
    assert _count(logs, "heartbeat_not_sent", "critical") == 0
    assert _count(logs, "heartbeat_restored", "info") == 0


async def test_recovery_is_reported_and_a_new_series_escalates_again(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    with capture_logs() as logs:
        for _ in range(2):
            probe.problems = ("task_down:stream:x",)
            await _steps(beat, fake_clock, ESCALATING)
            probe.problems = ()
            await _steps(beat, fake_clock, 1)
    assert _count(logs, "heartbeat_not_sent", "critical") == 2
    assert _count(logs, "heartbeat_restored", "info") == 2


async def test_broken_probe_is_fail_closed(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    probe.error = RuntimeError("secret detail")
    with capture_logs() as logs:
        await _steps(Heartbeat(client, probe), fake_clock, 1)
    assert client.pings == 0
    (row,) = [row for row in logs if row["event"] == "heartbeat_withheld"]
    assert row["problems"] == ["liveness_check_failed:RuntimeError"]


async def test_undeliverable_ping_escalates_once_and_recovers(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    client.fail = True
    with capture_logs() as logs:
        await _steps(beat, fake_clock, ESCALATING + 3)
        client.fail = False
        await _steps(beat, fake_clock, 1)
    assert _count(logs, "heartbeat_send_failed", "warning") == 1
    assert _count(logs, "heartbeat_unreachable", "critical") == 1
    assert _count(logs, "heartbeat_restored", "info") == 1


async def test_run_waits_the_interval_and_closes_the_client(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    waits: list[int] = []
    second_wait = asyncio.Event()

    async def sleep(ms: int) -> None:
        waits.append(ms)
        if len(waits) == 2:
            second_wait.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(Heartbeat(client, probe, sleep=sleep).run())
    await asyncio.wait_for(second_wait.wait(), 5)
    assert client.pings == 2
    assert waits == [HEARTBEAT_INTERVAL_MS] * 2
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert client.closed


async def test_hanging_close_does_not_hold_the_shutdown() -> None:
    class _Stuck(_Client):
        async def aclose(self) -> None:
            await asyncio.Event().wait()

    task = asyncio.create_task(Heartbeat(_Stuck(), _Probe()).run())
    await asyncio.sleep(0.01)
    task.cancel()
    done, _ = await asyncio.wait([task], timeout=2)
    assert done


async def test_silence_is_timed_from_the_last_delivered_ping(fake_clock: FakeClock) -> None:
    # Давня одиночна невдача й пропуски — одна тиша; CRITICAL називає причину, чинну на момент порогу.
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    with capture_logs() as logs:
        client.fail = True
        await _steps(beat, fake_clock, 1)
        probe.problems = ("reconcile_stalled:x",)
        await _steps(beat, fake_clock, ESCALATING + 2)
    assert _count(logs, "heartbeat_not_sent", "critical") == 1
    assert _count(logs, "heartbeat_unreachable", "critical") == 0


async def test_a_delivered_ping_restarts_the_silence_timer(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    with capture_logs() as logs:
        client.fail = True
        await _steps(beat, fake_clock, 1)
        client.fail = False
        await _steps(beat, fake_clock, ESCALATING)
        client.fail = True
        await _steps(beat, fake_clock, 1)
    assert _count(logs, "heartbeat_unreachable", "critical") == 0


async def test_changed_reasons_are_logged_again_but_not_the_same_ones(fake_clock: FakeClock) -> None:
    client, probe = _Client(), _Probe()
    beat = Heartbeat(client, probe)
    with capture_logs() as logs:
        probe.problems = ("runtime_not_assembled",)
        await _steps(beat, fake_clock, 2)
        probe.problems = ("reconcile_stalled:x",)
        await _steps(beat, fake_clock, 2)
    reasons = [row["problems"] for row in logs if row["event"] == "heartbeat_withheld"]
    assert reasons == [["runtime_not_assembled"], ["reconcile_stalled:x"]]
