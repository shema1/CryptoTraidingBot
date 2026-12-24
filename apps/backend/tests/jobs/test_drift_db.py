"""Щоденна перевірка drift на справжній тестовій БД (ТЗ §5.7, T5.8 2/3 і 4/4, рішення 0049).

Вимір підмінено (`measure=`): тут перевіряється запис, серія порушень, пауза `DRIFT` активних ботів моделі однією
транзакцією з рядком, ідемпотентність доби й розклад задачі. Сам PSI — `tests/ml/test_drift.py`.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import insert, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.data.models import Candle, FundingRate, LiquidationsHourly, LongShortRatio, OpenInterest, PremiumIndex
from app.jobs.drift import (
    DRIFT,
    DRIFT_JOB_PRIORITY,
    DRIFT_SETTLE_MS,
    DRIFT_UNMEASURABLE_PAUSE_STREAK,
    JOB_KIND_DRIFT,
    drift_day,
    models_to_check,
    parse_drift_job_params,
    record_drift_check,
    run_drift_checks,
    schedule_drift_job,
)
from app.jobs.models import Job
from app.ml.drift import (
    DAY_MS,
    DRIFT_WINDOW_MS,
    MEASURED,
    PSI_WARNING,
    REASON_CURRENT_ROWS,
    DriftMeasurement,
    FeatureDrift,
    current_window,
    load_drift_data,
    unmeasurable,
)
from app.ml.features import (
    FEATURE_LOOKBACK_MS,
    FUNDING_MAX_STALE_MS,
    HOUR_MS,
    SOURCE_FUNDING,
    SOURCE_LIQUIDATIONS,
    SOURCE_LONG_SHORT,
    SOURCE_OPEN_INTEREST,
    SOURCE_PREMIUM,
)
from app.ml.models import DriftCheck, ModelArtifact
from app.trading.models import Bot
from tests.db.factories import SYMBOL, T0, make_account, make_bot, make_model

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

D = Decimal
DAY0 = T0 + 60 * DAY_MS  # північ UTC з запасом на 30-денне вікно
NOW = DAY0 + 2 * HOUR_MS


def _sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


def _measurement(psi: str | None, null_p95: str = "0.1") -> DriftMeasurement:
    """`None` — `UNMEASURABLE`; інакше одна ключова фіча з цим PSI і порогом `max(0.25, null_p95)`."""
    if psi is None:
        return unmeasurable(REASON_CURRENT_ROWS, reference_ms=(0, 1), current_ms=current_window(DAY0))
    feature = FeatureDrift("atr_pct", 5.0, D(psi), 10, D(null_p95), max(PSI_WARNING, D(null_p95)), D("8.283089"))
    return DriftMeasurement(MEASURED, None, (feature,), 800, 720, (0, 1), current_window(DAY0), null_windows=61)


class Script:
    """Підмінений вимір: PSI за порядком викликів; рахує виклики за моделями."""

    def __init__(self, *values: str | None, only: str | None = None) -> None:
        self.values = list(values)
        self.only = only  # інші моделі — без зсуву
        self.calls: list[tuple[str, int]] = []

    async def __call__(self, _sessions: Any, model_version: str, day_ms: int) -> DriftMeasurement:
        self.calls.append((model_version, day_ms))
        if self.only is not None and model_version != self.only:
            return _measurement("0.01")
        return _measurement(self.values.pop(0))


async def _check(conn: AsyncConnection, day: int, script: Script) -> list[Any]:
    return list(await run_drift_checks(_sessions(conn), day_ms=day, measure=script, now_ms_value=day + HOUR_MS))


async def _bot(conn: AsyncConnection, bot: uuid.UUID) -> tuple[str, list[str]]:
    row = (await conn.execute(select(Bot.status, Bot.pause_reasons).where(Bot.id == bot))).one()
    return row.status, list(row.pause_reasons)


async def _rows(conn: AsyncConnection, model: str) -> list[Any]:
    return list(
        (
            await conn.execute(
                select(DriftCheck.__table__).where(DriftCheck.model_version == model).order_by(DriftCheck.day_ms)
            )
        ).all()
    )


async def _world(conn: AsyncConnection) -> tuple[str, uuid.UUID]:
    account = await make_account(conn, "demo")
    model = await make_model(conn, status="CANDIDATE", live_corridor={"n_trades": [1], "p5_cum_r": ["-1"]})
    bot = await make_bot(conn, account, "demo", model_version=model)
    return model, bot


# --- серія порушень і пауза ---


async def test_one_breach_is_a_warning_without_pause(conn: AsyncConnection) -> None:
    model, bot = await _world(conn)
    with capture_logs() as logs:
        [result] = await _check(conn, DAY0, Script("0.4"))
    assert (result.recorded, result.breach_streak, result.paused) == (True, 1, False)
    [row] = await _rows(conn, model)
    assert (row.outcome, row.max_psi, row.breach, row.breach_streak, row.paused) == (MEASURED, D("0.4"), True, 1, False)
    assert row.details["features"] == [
        {
            "name": "atr_pct",
            "gain": "5",
            "psi": "0.4",
            "bins": 10,
            "null_p95": "0.1",
            "threshold": "0.25",
            "psi_ceiling": "8.283089",
        }
    ]
    assert (row.details["null_quantile"], row.details["null_windows"]) == ("0.95", 61)
    assert row.checked_at_ms == DAY0 + HOUR_MS
    assert await _bot(conn, bot) == ("RUNNING", [])
    assert [entry["event"] for entry in logs if entry["log_level"] == "warning"] == ["drift_check_breach"]


async def test_three_breaches_in_a_row_pause_every_active_bot_of_the_model(conn: AsyncConnection) -> None:
    model, bot = await _world(conn)
    account = await make_account(conn, "testnet")
    paused_bot = await make_bot(
        conn, account, "testnet", status="PAUSED", pause_reasons=["DAILY_LOSS"], model_version=model
    )
    stopped = await make_bot(conn, await make_account(conn, "demo"), "demo", status="STOPPED", model_version=model)
    other_model = await make_model(conn)
    other = await make_bot(conn, await make_account(conn, "demo"), "demo", model_version=other_model)
    await _check(conn, DAY0, Script("0.3", only=model))
    await _check(conn, DAY0 + DAY_MS, Script("0.26", only=model))
    assert await _bot(conn, bot) == ("RUNNING", [])
    with capture_logs() as logs:
        results = await _check(conn, DAY0 + 2 * DAY_MS, Script("0.5", only=model))
    [result] = [item for item in results if item.model_version == model]
    assert (result.breach_streak, result.paused) == (3, True)
    assert set(result.paused_bots) == {bot, paused_bot}
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    assert await _bot(conn, paused_bot) == ("PAUSED", ["DAILY_LOSS", DRIFT])
    assert await _bot(conn, stopped) == ("STOPPED", [])
    assert await _bot(conn, other) == ("RUNNING", [])
    rows = await _rows(conn, model)
    assert [(row.breach_streak, row.paused) for row in rows] == [(1, False), (2, False), (3, True)]
    assert sorted(rows[-1].details["paused_bots"]) == sorted([str(bot), str(paused_bot)])
    critical = [entry for entry in logs if entry["log_level"] == "critical"]
    assert [entry["event"] for entry in critical] == ["drift_check_paused"]
    assert critical[0]["model_version"] == model
    assert critical[0]["max_psi"] == "0.5"


async def test_psi_exactly_at_the_threshold_resets_the_streak(conn: AsyncConnection) -> None:
    model, bot = await _world(conn)
    for offset, psi in enumerate(("0.3", "0.3", "0.25", "0.3", "0.3")):
        await _check(conn, DAY0 + offset * DAY_MS, Script(psi))
    assert [row.breach_streak for row in await _rows(conn, model)] == [1, 2, 0, 1, 2]
    assert await _bot(conn, bot) == ("RUNNING", [])


async def test_psi_above_the_floor_but_within_the_empirical_null_is_not_a_breach(conn: AsyncConnection) -> None:
    """Поріг фічі — `max(0.25, p95 нуля)` (рішення 0049, T5.8 4/4): PSI 0.4 при p95 0.5 серію не продовжує."""
    model, bot = await _world(conn)
    sessions = _sessions(conn)
    for offset, (psi, null_p95) in enumerate((("0.6", "0.5"), ("0.4", "0.5"), ("0.5", "0.5"), ("0.500001", "0.5"))):
        day = DAY0 + offset * DAY_MS
        await record_drift_check(
            sessions,
            model_version=model,
            day_ms=day,
            measurement=_measurement(psi, null_p95),
            now_ms_value=day + HOUR_MS,
        )
    rows = await _rows(conn, model)
    assert [(row.max_psi, row.breach, row.breach_streak) for row in rows] == [
        (D("0.6"), True, 1),
        (D("0.4"), False, 0),
        (D("0.5"), False, 0),
        (D("0.500001"), True, 1),
    ]
    assert rows[0].details["features"][0]["threshold"] == "0.5"
    assert await _bot(conn, bot) == ("RUNNING", [])


async def test_unmeasurable_check_neither_breaks_nor_extends_the_streak(conn: AsyncConnection) -> None:
    model, bot = await _world(conn)
    for offset, psi in enumerate(("0.3", "0.3", None)):
        await _check(conn, DAY0 + offset * DAY_MS, Script(psi))
    assert await _bot(conn, bot) == ("RUNNING", [])
    rows = await _rows(conn, model)
    assert (rows[-1].outcome, rows[-1].reason, rows[-1].breach, rows[-1].breach_streak) == (
        "UNMEASURABLE",
        REASON_CURRENT_ROWS,
        None,
        None,
    )
    await _check(conn, DAY0 + 3 * DAY_MS, Script("0.3"))
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])


async def test_three_unmeasurable_checks_in_a_row_pause_the_bots_of_the_model(conn: AsyncConnection) -> None:
    """Рішення власника (T5.8 4/4): стійкий `UNMEASURABLE` — бот без drift-моніторингу; на третьому поспіль (без
    `MEASURED` між ними) — `DRIFT`, і щодня далі, поки виміру немає. Серію порушень це не змінює."""
    model, bot = await _world(conn)
    assert DRIFT_UNMEASURABLE_PAUSE_STREAK == 3
    with capture_logs() as logs:
        for offset, psi in enumerate((None, None, "0.1", None, None)):
            await _check(conn, DAY0 + offset * DAY_MS, Script(psi))
        # Вимір між ними обнулив лік: дві `UNMEASURABLE` після нього — ще без паузи.
        assert await _bot(conn, bot) == ("RUNNING", [])
        [third] = await _check(conn, DAY0 + 5 * DAY_MS, Script(None))
    assert (third.paused, third.paused_bots, third.unmeasurable_streak) == (True, (bot,), 3)
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    rows = await _rows(conn, model)
    assert [row.paused for row in rows] == [False, False, False, False, False, True]
    assert [row.details.get("unmeasurable_streak") for row in rows] == [1, 2, None, 1, 2, 3]
    assert (rows[-1].outcome, rows[-1].breach, rows[-1].breach_streak) == ("UNMEASURABLE", None, None)
    assert rows[-1].details["paused_bots"] == [str(bot)]
    assert [entry["event"] for entry in logs if entry["log_level"] == "critical"] == ["drift_check_unmeasurable_paused"]
    # Людина зняла паузу, а виміру все ще немає — наступна доба ставить `DRIFT` знову.
    await conn.execute(
        update(Bot).where(Bot.id == bot).values(status="RUNNING", pause_reasons=[], version=Bot.version + 1)
    )
    [fourth] = await _check(conn, DAY0 + 6 * DAY_MS, Script(None))
    assert (fourth.paused, fourth.unmeasurable_streak) == (True, 4)
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    # Серія порушень іде лише за виміряними: `UNMEASURABLE` її не обривала.
    [measured] = await _check(conn, DAY0 + 7 * DAY_MS, Script("0.3"))
    assert (measured.breach_streak, measured.paused, measured.unmeasurable_streak) == (1, False, None)


async def test_unmeasurable_right_after_an_active_breach_series_keeps_the_pause(conn: AsyncConnection) -> None:
    """Рев'ю T5.8 4/4: серія ≥ 3, людина зняла паузу, а наступна перевірка не виміряна — останній відомий стан
    drift, тож `DRIFT` знову (fail-closed), а не 2–3 доби торгівлі до третього `UNMEASURABLE`."""
    model, bot = await _world(conn)
    for offset in range(3):
        await _check(conn, DAY0 + offset * DAY_MS, Script("0.4"))
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    await conn.execute(
        update(Bot).where(Bot.id == bot).values(status="RUNNING", pause_reasons=[], version=Bot.version + 1)
    )
    [result] = await _check(conn, DAY0 + 3 * DAY_MS, Script(None))
    assert (result.paused, result.unmeasurable_streak, result.breach_streak) == (True, 1, None)
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    row = (await _rows(conn, model))[-1]
    assert (row.details["pause_cause"], row.details["last_breach_streak"]) == ("unmeasurable_after_breach", 3)
    # Серія без паузи (дві поспіль) — `UNMEASURABLE` паузи не ставить.
    other, other_bot = await _world(conn)
    for offset, psi in enumerate(("0.4", "0.4", None)):
        await _check(conn, DAY0 + offset * DAY_MS, Script(psi, only=other))
    assert await _bot(conn, other_bot) == ("RUNNING", [])


async def test_saturated_threshold_is_logged(conn: AsyncConnection) -> None:
    """Рев'ю T5.8 4/4: поріг ≥ 90 % досяжного максимуму PSI — warning, а не мовчазне вимкнення фічі."""
    await _world(conn)

    async def saturated(_sessions: Any, _model_version: str, _day_ms: int) -> DriftMeasurement:
        return _measurement("0.1", "7.6")

    with capture_logs() as logs:
        await _check(conn, DAY0, Script("0.1"))
        await run_drift_checks(_sessions(conn), day_ms=DAY0 + DAY_MS, measure=saturated, now_ms_value=NOW)
    near = [entry for entry in logs if entry["event"] == "drift_threshold_near_ceiling"]
    assert [entry["day_ms"] for entry in near] == [DAY0 + DAY_MS]
    assert near[0]["saturated"] == ["atr_pct"]


async def test_ongoing_drift_pauses_again_after_a_manual_resume(conn: AsyncConnection) -> None:
    model, bot = await _world(conn)
    for offset in range(3):
        await _check(conn, DAY0 + offset * DAY_MS, Script("0.4"))
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    # Людина зняла DRIFT (T6.2) — тут напряму, як це зробить ручна дія з OCC.
    await conn.execute(
        update(Bot).where(Bot.id == bot).values(status="RUNNING", pause_reasons=[], version=Bot.version + 1)
    )
    await _check(conn, DAY0 + 3 * DAY_MS, Script("0.4"))
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    assert [row.paused for row in await _rows(conn, model)] == [False, False, True, True]


async def test_one_broken_model_does_not_stop_the_others_and_fails_the_job(conn: AsyncConnection) -> None:
    from app.jobs.drift import DriftChecksIncomplete

    broken, _ = await _world(conn)
    healthy, _ = await _world(conn)
    calls: list[str] = []

    async def measure(_sessions: Any, model_version: str, _day_ms: int) -> DriftMeasurement:
        calls.append(model_version)
        if model_version == broken:
            raise RuntimeError("compute failed")
        return _measurement("0.01")

    with capture_logs() as logs, pytest.raises(DriftChecksIncomplete) as error:
        await run_drift_checks(_sessions(conn), day_ms=DAY0, measure=measure, now_ms_value=NOW)
    assert broken in calls
    assert healthy in calls
    assert error.value.model_versions == (broken,)
    assert await _rows(conn, broken) == []
    assert [row.max_psi for row in await _rows(conn, healthy)] == [D("0.01")]
    failed = [entry for entry in logs if entry["event"] == "drift_check_model_failed"]
    assert [(entry["model_version"], entry["error_type"]) for entry in failed] == [(broken, "RuntimeError")]
    # Повтор доби бере лише незаписану модель.
    calls.clear()
    await run_drift_checks(_sessions(conn), day_ms=DAY0, measure=Script("0.02", only=broken), now_ms_value=NOW)
    assert [row.max_psi for row in await _rows(conn, broken)] == [D("0.02")]


async def test_paused_model_without_active_bots_is_checked_until_the_series_breaks(conn: AsyncConnection) -> None:
    """Рев'ю T6.2: модель на паузі drift, чиї боти всі зупинені, перевіряється далі — інакше серію нічому розірвати, і
    старт чи перемикання на модель заборонені назавжди (`app/trading/drift_guard.py`). Після перерваної серії модель
    без активних ботів більше не перевіряється. `RETIRED` не перевіряється навіть на паузі."""
    model, bot = await _world(conn)
    for offset in range(3):
        await _check(conn, DAY0 + offset * DAY_MS, Script("0.4"))
    assert await _bot(conn, bot) == ("PAUSED", [DRIFT])
    await conn.execute(
        update(Bot).where(Bot.id == bot).values(status="STOPPED", pause_reasons=[], version=Bot.version + 1)
    )
    retired, retired_bot = await _world(conn)
    for offset in range(3):
        await _check(conn, DAY0 + offset * DAY_MS, Script("0.4", only=retired))
    await conn.execute(
        update(Bot).where(Bot.id == retired_bot).values(status="STOPPED", pause_reasons=[], version=Bot.version + 1)
    )
    await conn.execute(update(ModelArtifact).where(ModelArtifact.model_version == retired).values(status="RETIRED"))
    # Членство, а не рівність: закомічені рядки інших модулів тієї самої БД воркера теж видно.
    async with _sessions(conn)() as session:
        checked, _skipped = await models_to_check(session)
    assert model in checked
    assert retired not in checked
    [still] = [
        item for item in await _check(conn, DAY0 + 3 * DAY_MS, Script("0.4", only=model)) if item.model_version == model
    ]
    assert (still.paused, still.paused_bots) == (True, ())
    assert await _bot(conn, bot) == ("STOPPED", [])
    [broken] = [
        item
        for item in await _check(conn, DAY0 + 4 * DAY_MS, Script("0.01", only=model))
        if item.model_version == model
    ]
    assert (broken.breach_streak, broken.paused) == (0, False)
    async with _sessions(conn)() as session:
        checked, _skipped = await models_to_check(session)
    assert model not in checked
    script = Script(only=model)
    await _check(conn, DAY0 + 5 * DAY_MS, script)
    assert model not in {called for called, _day in script.calls}


async def test_rule_only_models_are_not_checked(conn: AsyncConnection) -> None:
    account = await make_account(conn, "demo")
    model = await make_model(conn, label_type="rule_only", algorithm="rule", artifact_path=None)
    await make_bot(conn, account, "demo", model_version=model)
    script = Script()
    assert await _check(conn, DAY0, script) == []
    assert script.calls == []
    assert await _rows(conn, model) == []


# --- ідемпотентність і атомарність ---


async def test_second_run_of_the_same_day_measures_and_writes_nothing(conn: AsyncConnection) -> None:
    model, _bot = await _world(conn)
    first = Script("0.4")
    await _check(conn, DAY0, first)
    second = Script("0.9")
    assert await _check(conn, DAY0, second) == []
    assert second.calls == []
    assert [row.max_psi for row in await _rows(conn, model)] == [D("0.4")]


async def test_racing_record_of_the_same_day_does_not_pause_twice(conn: AsyncConnection) -> None:
    model, bot = await _world(conn)
    for offset in range(2):
        await _check(conn, DAY0 + offset * DAY_MS, Script("0.4"))
    sessions = _sessions(conn)
    first = await record_drift_check(
        sessions, model_version=model, day_ms=DAY0 + 2 * DAY_MS, measurement=_measurement("0.4"), now_ms_value=NOW
    )
    assert first.paused
    version = (await conn.execute(select(Bot.version).where(Bot.id == bot))).scalar_one()
    again = await record_drift_check(
        sessions, model_version=model, day_ms=DAY0 + 2 * DAY_MS, measurement=_measurement("0.9"), now_ms_value=NOW
    )
    assert (again.recorded, again.paused, again.paused_bots) == (False, False, ())
    assert (await conn.execute(select(Bot.version).where(Bot.id == bot))).scalar_one() == version
    assert len(await _rows(conn, model)) == 3


async def test_failed_pause_leaves_no_row_of_the_day(owner_conn: AsyncConnection) -> None:
    conn = owner_conn  # тригер-збій у транзакції тесту створює лише власник
    model, bot = await _world(conn)
    for offset in range(2):
        await _check(conn, DAY0 + offset * DAY_MS, Script("0.4"))
    await conn.execute(
        text(
            "CREATE FUNCTION pg_temp.ctb_test_fail_bots_update() RETURNS trigger LANGUAGE plpgsql AS"
            " $$ BEGIN RAISE EXCEPTION 'bots update failed (test)'; END $$"
        )
    )
    await conn.execute(
        text(
            "CREATE TRIGGER ctb_test_fail_bots_update BEFORE UPDATE ON bots"
            " FOR EACH ROW EXECUTE FUNCTION pg_temp.ctb_test_fail_bots_update()"
        )
    )
    from app.jobs.drift import DriftChecksIncomplete

    with pytest.raises(DriftChecksIncomplete) as error:
        await _check(conn, DAY0 + 2 * DAY_MS, Script("0.4"))
    assert isinstance(error.value.__cause__, DBAPIError)
    assert "bots update failed" in str(error.value.__cause__)
    assert error.value.model_versions == (model,)
    assert len(await _rows(conn, model)) == 2
    assert await _bot(conn, bot) == ("RUNNING", [])


async def test_database_keeps_one_check_per_model_and_day_and_never_changes_it(owner_conn: AsyncConnection) -> None:
    conn = owner_conn  # перевіряється сам тригер append-only: у `ctb_app` прав на зміну немає взагалі
    model, _bot_id = await _world(conn)
    await _check(conn, DAY0, Script("0.1"))
    base: dict[str, Any] = {
        "model_version": model,
        "day_ms": DAY0,
        "outcome": "MEASURED",
        "max_psi": D("0.1"),
        "breach": False,
        "breach_streak": 0,
        "paused": False,
        "details": {},
        "checked_at_ms": NOW,
    }
    cases: list[tuple[dict[str, Any], str]] = [
        ({}, "uq_drift_checks_model_version_day_ms"),
        ({"day_ms": DAY0 + 1}, "ck_drift_checks_day_ms_is_utc_midnight"),
        ({"day_ms": DAY0 + DAY_MS, "paused": True}, "ck_drift_checks_paused_only_on_breach"),
        ({"day_ms": DAY0 + DAY_MS, "breach_streak": 2}, "ck_drift_checks_streak_matches_breach"),
        ({"day_ms": DAY0 + DAY_MS, "max_psi": None}, "ck_drift_checks_measured_has_verdict"),
        (
            {"day_ms": DAY0 + DAY_MS, "outcome": "UNMEASURABLE", "reason": "made_up", "max_psi": None},
            "ck_drift_checks_reason_known",
        ),
    ]
    for override, constraint in cases:
        with pytest.raises(IntegrityError) as excinfo:
            async with conn.begin_nested():
                await conn.execute(insert(DriftCheck).values({**base, **override}))
        assert constraint in str(excinfo.value.orig), constraint
    for statement in ("UPDATE drift_checks SET paused = paused", "DELETE FROM drift_checks"):
        with pytest.raises(DBAPIError, match=r"append-only|forbid|заборон"):
            async with conn.begin_nested():
                await conn.execute(text(statement))


# --- розклад задачі ---


async def test_one_job_per_utc_day_after_the_settle_delay(conn: AsyncConnection) -> None:
    sessions = _sessions(conn)
    async with sessions() as session, session.begin():
        assert drift_day(DAY0 + DRIFT_SETTLE_MS - 1) == DAY0 - DAY_MS
        first = await schedule_drift_job(session, now_ms_value=DAY0 + DRIFT_SETTLE_MS)
        assert first is not None
        assert await schedule_drift_job(session, now_ms_value=DAY0 + 5 * HOUR_MS) is None
    job = (await conn.execute(select(Job.__table__).where(Job.id == first))).one()
    assert (job.kind, job.priority, job.params, job.dedup_key) == (
        JOB_KIND_DRIFT,
        DRIFT_JOB_PRIORITY,
        {"day_ms": DAY0},
        f"drift_check:{DAY0}",
    )
    # Завершена (навіть невдала) задача доби не ставиться вдруге того самого дня.
    await conn.execute(update(Job).where(Job.id == first).values(status="FAILED", finished_at_ms=NOW, error="X"))
    async with sessions() as session, session.begin():
        assert await schedule_drift_job(session, now_ms_value=DAY0 + 20 * HOUR_MS) is None
        assert await schedule_drift_job(session, now_ms_value=DAY0 + DAY_MS + DRIFT_SETTLE_MS) is not None


async def test_job_params_are_a_utc_midnight() -> None:
    assert parse_drift_job_params({"day_ms": DAY0}) == DAY0
    for broken in ({}, {"day_ms": "1"}, {"day_ms": DAY0 + 1}, {"day_ms": 0}, None):
        with pytest.raises(ValueError, match="day_ms"):
            parse_drift_job_params(broken)


# --- дані виміру з БД ---


async def test_drift_data_never_reads_at_or_after_the_window_end(conn: AsyncConnection) -> None:
    start, end = DAY0 - DRIFT_WINDOW_MS, DAY0
    first = start - FEATURE_LOOKBACK_MS
    for open_ms in (first - HOUR_MS, first, end - HOUR_MS, end, end + HOUR_MS):
        await conn.execute(
            insert(Candle).values(
                exchange="bybit",
                symbol=SYMBOL,
                timeframe="1h",
                open_time_ms=open_ms,
                open=D(1),
                high=D(2),
                low=D(1),
                close=D(1),
                volume=D(10),
            )
        )
    for ts in (first - HOUR_MS, first, end - HOUR_MS, end):
        series = {"exchange": "bybit", "symbol": SYMBOL, "interval": "1h", "ts_ms": ts}
        await conn.execute(insert(OpenInterest).values(**series, open_interest=D(5)))
        await conn.execute(insert(PremiumIndex).values(**series, open=D(0), high=D(1), low=D(0), close=D(0)))
        await conn.execute(insert(LongShortRatio).values(**series, buy_ratio=D("0.5"), sell_ratio=D("0.5")))
        await conn.execute(
            insert(LiquidationsHourly).values(
                **series,
                long_count=1,
                long_qty=D(1),
                long_notional=D(1),
                short_count=0,
                short_qty=D(0),
                short_notional=D(0),
            )
        )
    for ts in (first - FUNDING_MAX_STALE_MS - 1, first - FUNDING_MAX_STALE_MS, end):
        await conn.execute(
            insert(FundingRate).values(exchange="bybit", symbol=SYMBOL, funding_time_ms=ts, rate=D("0.0001"))
        )
    async with _sessions(conn)() as session:
        data = await load_drift_data(
            session,
            symbol=SYMBOL,
            window=(start, end),
            sources=frozenset(
                {SOURCE_OPEN_INTEREST, SOURCE_PREMIUM, SOURCE_LONG_SHORT, SOURCE_LIQUIDATIONS, SOURCE_FUNDING}
            ),
        )
        bare = await load_drift_data(session, symbol=SYMBOL, window=(start, end), sources=frozenset())
    assert [bar.open_time_ms for bar in data.candles] == [first, end - HOUR_MS]
    assert [point.ts_ms for point in data.open_interest] == [first, end - HOUR_MS]
    assert [point.ts_ms for point in data.premium] == [first, end - HOUR_MS]
    assert [point.ts_ms for point in data.long_short] == [first, end - HOUR_MS]
    assert [point.ts_ms for point in data.liquidations] == [first, end - HOUR_MS]
    assert [point.ts_ms for point in data.funding] == [first - FUNDING_MAX_STALE_MS]
    assert (bare.open_interest, bare.premium, bare.long_short, bare.liquidations, bare.funding) == ((), (), (), (), ())


# --- хук розкладу воркера ---


async def test_worker_runs_the_schedule_hook_and_survives_its_failure(conn: AsyncConnection) -> None:
    import asyncio

    from app.jobs.worker import run_worker
    from tests.exchange.factories import make_fake

    stop = asyncio.Event()
    calls: list[int] = []

    async def schedule(_sessions: Any) -> None:
        calls.append(len(calls))
        if len(calls) == 1:
            raise RuntimeError("schedule broke")
        stop.set()

    async def sleep(_seconds: float) -> None:
        await asyncio.sleep(0)

    with capture_logs() as logs:
        await run_worker(
            _sessions(conn), make_fake(), handlers={}, stop=stop, sleep=sleep, schedule=schedule, schedule_interval_ms=0
        )
    assert calls == [0, 1]
    failed = [entry for entry in logs if entry["event"] == "worker_schedule_failed"]
    assert [entry["error_type"] for entry in failed] == ["RuntimeError"]


async def test_default_worker_handles_and_schedules_drift() -> None:
    from app.jobs.drift import schedule_daily_jobs
    from app.jobs.worker import default_handlers, default_schedule, handle_drift

    assert default_handlers()[JOB_KIND_DRIFT] is handle_drift
    assert default_schedule() is schedule_daily_jobs


# --- вимір зареєстрованої моделі: артефакт, рецепт і ряди з БД ---


async def test_measure_registered_reads_the_recipe_booster_and_candles_from_the_database(
    conn: AsyncConnection, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import dataclasses

    from app.jobs import drift as drift_job
    from app.ml.artifacts import ArtifactError
    from app.ml.drift import REASON_ARTIFACT, feature_gains, key_features
    from tests.ml.test_artifacts import _written_meta, registered
    from tests.ml.test_drift import _walk

    day = T0 + 200 * DAY_MS
    reference = (T0 + 60 * DAY_MS, T0 + 150 * DAY_MS)  # 90 діб: 61 вікно нуля
    bars = _walk(T0, [0.004] * (200 * 24), seed=5)
    await conn.execute(
        insert(Candle),
        [
            {
                "exchange": "bybit",
                "symbol": SYMBOL,
                "timeframe": "1h",
                "open_time_ms": bar.open_time_ms,
                "open": D(repr(bar.open)),
                "high": D(repr(bar.high)),
                "low": D(repr(bar.low)),
                "close": D(repr(bar.close)),
                "volume": D(repr(bar.volume)),
            }
            for bar in bars
        ],
    )
    loaded = registered(_written_meta(tmp_path), "CANDIDATE")
    loaded = dataclasses.replace(loaded, metadata={**loaded.metadata, "train_range_ms": list(reference)})
    assert loaded.metadata["trade_symbol"] == SYMBOL
    seen: list[str] = []

    async def fake_load(_session: Any, model_version: str) -> Any:
        seen.append(model_version)
        return loaded

    monkeypatch.setattr(drift_job, "load_registered_model", fake_load)
    result = await drift_job.measure_registered(_sessions(conn), "m-x", day)
    assert seen == ["m-x"]
    expected_key = key_features(feature_gains(loaded))
    assert expected_key, "випадковий бустер без жодного розщеплення — тест нічого не перевіряє"
    assert result.outcome == MEASURED
    assert [item.name for item in result.features] == list(expected_key)
    assert result.reference_ms == reference
    assert result.current_ms == current_window(day)
    assert result.reference_rows == 90 * 24
    assert result.null_windows == 61
    assert result.current_rows == 30 * 24

    # Look-ahead наскрізно: абсурдні свічки від `day` (волатильність ×50) результат доби не змінюють.
    future = _walk(day, [0.2] * (10 * 24), seed=9)
    await conn.execute(
        insert(Candle),
        [
            {
                "exchange": "bybit",
                "symbol": SYMBOL,
                "timeframe": "1h",
                "open_time_ms": bar.open_time_ms,
                "open": D(repr(bar.open)),
                "high": D(repr(bar.high)),
                "low": D(repr(bar.low)),
                "close": D(repr(bar.close)),
                "volume": D(repr(bar.volume)),
            }
            for bar in future
        ],
    )
    again = await drift_job.measure_registered(_sessions(conn), "m-x", day)
    assert again.details() == result.details()
    later = await drift_job.measure_registered(_sessions(conn), "m-x", day + 5 * DAY_MS)
    assert later.max_psi is not None
    assert result.max_psi is not None
    assert later.max_psi > result.max_psi

    async def broken(_session: Any, _model_version: str) -> Any:
        raise ArtifactError("хеш файлу моделі не збігається")

    monkeypatch.setattr(drift_job, "load_registered_model", broken)
    failed = await drift_job.measure_registered(_sessions(conn), "m-x", day)
    assert (failed.outcome, failed.reason) == ("UNMEASURABLE", REASON_ARTIFACT)
