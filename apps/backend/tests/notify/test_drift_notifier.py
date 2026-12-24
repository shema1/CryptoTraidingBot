"""Сповіщення про drift з торгового процесу (ТЗ §5.7, §12, T5.8 2/3 і 4/4): опитувач `drift_checks` і `jobs`."""

from __future__ import annotations

from collections.abc import AsyncIterator
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import URL, delete, insert, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.jobs.models import Job
from app.ml.models import DriftCheck
from app.notify import drift as drift_notify
from app.notify.center import Alert, Severity
from app.notify.display import utc_day
from app.notify.drift import DRIFT_MISSING_AFTER_MS, DRIFT_NOTIFY_LOOKBACK_MS, DriftNotifier, drift_alert
from app.trading.models import Bot
from tests.db.dbutil import make_engine, owner_begin
from tests.db.factories import make_model

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

DAY_MS = 86_400_000
START = 1_767_225_600_000 + 100 * DAY_MS


class Center:
    def __init__(self) -> None:
        self.alerts: list[Alert] = []

    def publish(self, alert: Alert) -> str | None:
        self.alerts.append(alert)
        return None


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    value = make_engine(migrated_db)
    try:
        yield value
    finally:
        async with owner_begin(migrated_db) as conn:
            await conn.execute(delete(Job).where(Job.kind == "drift_check"))
        await value.dispose()


async def _check(engine: AsyncEngine, model: str, day: int, checked_at: int, **values: Any) -> None:
    row: dict[str, Any] = {
        "model_version": model,
        "day_ms": day,
        "outcome": "MEASURED",
        "max_psi": Decimal("0.1"),
        "breach": False,
        "breach_streak": 0,
        "paused": False,
        "details": {"features": [{"name": "atr_pct", "psi": "0.1"}]},
        "checked_at_ms": checked_at,
    }
    row.update(values)
    async with engine.begin() as conn:
        await conn.execute(insert(DriftCheck).values(row))


async def _stop_bots(engine: AsyncEngine, *models: str) -> None:
    """Боти тесту комітяться в спільну БД воркера xdist: зупинені не потрапляють у перевірки інших модулів."""
    async with engine.begin() as conn:
        await conn.execute(update(Bot).where(Bot.model_version.in_(models)).values(status="STOPPED"))


async def test_breach_pause_unmeasurable_and_failed_job_are_announced_once(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(drift_notify, "now_ms", lambda: START + 5000)
    async with engine.begin() as conn:
        model = await make_model(conn)
    day = START - START % DAY_MS
    old = START - DRIFT_NOTIFY_LOOKBACK_MS - 2 * DAY_MS
    await _check(engine, model, day - 5 * DAY_MS, old, breach=True, breach_streak=1, max_psi=Decimal("0.4"))
    await _check(engine, model, day - 2 * DAY_MS, START - 1000)  # без порушення — мовчки
    await _check(engine, model, day - DAY_MS, START - 500, breach=True, breach_streak=2, max_psi=Decimal("0.3"))
    await _check(
        engine,
        model,
        day,
        START + 1000,
        breach=True,
        breach_streak=3,
        paused=True,
        max_psi=Decimal("0.5"),
        details={"features": [{"name": "atr_pct", "psi": "0.5", "threshold": "0.42"}], "paused_bots": ["b-1"]},
    )
    await _check(
        engine,
        model,
        day + DAY_MS,
        START + 2000,
        outcome="UNMEASURABLE",
        reason="current_rows",
        max_psi=None,
        breach=None,
        breach_streak=None,
    )
    async with engine.begin() as conn:
        await conn.execute(
            insert(Job).values(
                kind="drift_check",
                status="FAILED",
                params={"day_ms": day},
                error="HANDLER_ERROR",
                finished_at_ms=START + 3000,
                started_at_ms=START,
                heartbeat_at_ms=START,
            )
        )
    center = Center()
    notifier = DriftNotifier(async_sessionmaker(engine, expire_on_commit=False), center, started_at_ms=START)
    await notifier.poll_once()
    await notifier.poll_once()
    mine = [alert for alert in center.alerts if model in alert.key or alert.key.startswith("drift_check_failed")]
    assert [(alert.severity, alert.key.split("|")[0]) for alert in mine] == [
        (Severity.WARNING, "model_drift_warning"),
        (Severity.CRITICAL, "model_drift_paused"),
        (Severity.WARNING, "model_drift_unmeasurable"),
        (Severity.WARNING, "drift_check_failed"),
    ]
    warning, critical, unmeasurable, _failed = mine
    assert warning.key == f"model_drift_warning|{model}|{day - DAY_MS}"
    assert critical.key == f"model_drift_paused|{model}"
    assert "atr_pct: PSI 0.5 (поріг 0.42)" in critical.text
    assert "PSI вище порогу у 3 перевірках поспіль" in critical.text
    assert "(поріг 0.25)" in warning.text  # рядок до T5.8 4/4 — без порогу фічі
    assert "b-1" in critical.text
    assert "current_rows" in unmeasurable.text


async def test_pause_after_unmeasurable_checks_is_its_own_critical() -> None:
    """T5.8 4/4: пауза через `UNMEASURABLE` поспіль — CRITICAL з причиною, а не текст про PSI."""
    check = DriftCheck(
        model_version="m-1",
        day_ms=START - START % DAY_MS,
        outcome="UNMEASURABLE",
        reason="reference_rows",
        max_psi=None,
        breach=None,
        breach_streak=None,
        paused=True,
        details={"features": [], "unmeasurable_streak": 3, "paused_bots": ["b-1"]},
        checked_at_ms=START,
    )
    alert = drift_alert(check)
    assert alert is not None
    assert (alert.severity, alert.key) == (Severity.CRITICAL, "model_drift_unmeasurable_paused|m-1")
    assert "reference_rows" in alert.text
    assert "Доба (UTC): 2026-04-11" in alert.text.splitlines()  # дата, а не day_ms (T5.15)
    assert str(check.day_ms) not in alert.text
    assert "3 перевірки поспіль" in alert.text
    assert "b-1" in alert.text
    assert "PSI" not in alert.text
    after = DriftCheck(
        **{
            **{column: getattr(check, column) for column in ("model_version", "day_ms", "outcome", "reason")},
            "max_psi": None,
            "breach": None,
            "breach_streak": None,
            "paused": True,
            "details": {"unmeasurable_streak": 1, "pause_cause": "unmeasurable_after_breach", "last_breach_streak": 4},
            "checked_at_ms": START,
        }
    )
    late = drift_alert(after)
    assert late is not None
    assert late.key == "model_drift_unmeasurable_paused|m-1"
    assert "порушень поспіль: 4" in late.text


async def test_poll_failure_is_logged_once_and_polling_goes_on(engine: AsyncEngine) -> None:
    calls: list[int] = []

    class Broken:
        def __call__(self) -> AsyncSession:
            raise RuntimeError("db down")

    async def sleep(ms: int) -> None:
        calls.append(ms)
        if len(calls) == 3:
            raise StopAsyncIteration

    notifier = DriftNotifier(Broken(), Center(), started_at_ms=START, poll_ms=7, sleep=sleep)  # type: ignore[arg-type]
    with pytest.raises(StopAsyncIteration):
        await notifier.run()
    assert calls == [7, 7, 7]


async def test_missing_check_of_the_day_is_announced_once_after_six_hours(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.db.factories import make_account, make_bot

    day = START + 50 * DAY_MS
    async with engine.begin() as conn:
        checked = await make_model(conn)
        missing = await make_model(conn)
        stopped_only = await make_model(conn)
        await make_bot(conn, await make_account(conn, "demo"), "demo", model_version=checked)
        await make_bot(conn, await make_account(conn, "demo"), "demo", model_version=missing)
        await make_bot(conn, await make_account(conn, "demo"), "demo", status="STOPPED", model_version=stopped_only)
    await _check(engine, checked, day, day + 2 * 3_600_000)
    try:
        await _missing_scenario(engine, monkeypatch, day, checked, missing, stopped_only)
    finally:
        await _stop_bots(engine, checked, missing)


async def _missing_scenario(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, day: int, checked: str, missing: str, stopped_only: str
) -> None:
    center = Center()
    notifier = DriftNotifier(async_sessionmaker(engine, expire_on_commit=False), center, started_at_ms=day)
    clock = {"now": day + DRIFT_MISSING_AFTER_MS - 1}
    monkeypatch.setattr(drift_notify, "now_ms", lambda: clock["now"])
    await notifier.poll_once()
    assert [alert for alert in center.alerts if alert.key.startswith("drift_check_missing")] == []
    clock["now"] = day + DRIFT_MISSING_AFTER_MS
    await notifier.poll_once()
    clock["now"] += 60_000
    await notifier.poll_once()
    [alert] = [alert for alert in center.alerts if alert.key.startswith("drift_check_missing")]
    assert (alert.severity, alert.key) == (Severity.WARNING, f"drift_check_missing|{day}")
    assert missing in alert.text
    assert checked not in alert.text
    assert stopped_only not in alert.text


async def test_missing_check_is_not_repeated_for_a_failed_job_of_the_day(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.db.factories import make_account, make_bot

    day = START + 60 * DAY_MS
    async with engine.begin() as conn:
        model = await make_model(conn)
        await make_bot(conn, await make_account(conn, "demo"), "demo", model_version=model)
        await conn.execute(
            insert(Job).values(
                kind="drift_check",
                status="FAILED",
                params={"day_ms": day},
                dedup_key=f"drift_check:{day}",
                error="HANDLER_ERROR",
                finished_at_ms=day + 2 * 3_600_000,
                started_at_ms=day + 3_600_000,
                heartbeat_at_ms=day + 3_600_000,
            )
        )
    center = Center()
    notifier = DriftNotifier(async_sessionmaker(engine, expire_on_commit=False), center, started_at_ms=day)
    monkeypatch.setattr(drift_notify, "now_ms", lambda: day + DRIFT_MISSING_AFTER_MS)
    try:
        await notifier.poll_once()
    finally:
        await _stop_bots(engine, model)
    keys = [alert.key.split("|")[0] for alert in center.alerts if f"Доба (UTC): {utc_day(day)}" in alert.text]
    assert "drift_check_failed" in keys
    assert "drift_check_missing" not in keys
