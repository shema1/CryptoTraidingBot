"""ML Studio: дослідження з вердиктом через API (T6.13). Логіку етапів перевіряє `tests/ml/test_research_summary.py`;
тут — відповідь, 404, кеш за відбитком журналу і з'єднання розрахунку лише для читання."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from app.api import research_cache
from app.api.research_cache import RESEARCH_SLOW_MS, ResearchCache, journal_fingerprint, run_isolated
from app.core.clock import FakeClock, use_clock
from app.ml.models import Experiment, ExperimentTrial, ModelArtifact
from app.ml.research_summary import (
    REASON_NO_COMPLETE_TRIAL,
    REASON_TRIAL_INVALIDATED,
    STAGE_TRAINING,
    VERDICT_REJECTED,
)
from app.ml.validation import HOUR_MS
from tests.api.dbapi import Api, error_of
from tests.db.factories import invalidate, make_admission, model_values

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

BTC = "BTC/USDT:USDT"


def _experiment_id() -> str:
    return f"exp-{uuid.uuid4().int % 10**9:09d}"


async def _failed_experiment(api: Api) -> tuple[str, int]:
    """Експеримент з однією FAILED-спробою: G1 не рахується, вердикт — зупинка на навчанні."""
    experiment_id = _experiment_id()
    await api.sql(
        insert(Experiment).values(
            id=experiment_id,
            research_line=BTC,
            symbols=[BTC],
            timeframe="1h",
            label_type="meta",
            primary_strategy={"name": "ema_cross", "params": {"fast": 20, "slow": 50}},
            params={"stage": "meta_model", "target": {"tp_atr_mult": "2", "sl_atr_mult": "1", "horizon_bars": 24}},
            seed=1,
            data_from_ms=0,
            data_to_ms=1000 * HOUR_MS,
        )
    )
    row = await api.sql(
        insert(ExperimentTrial)
        .values(
            experiment_id=experiment_id,
            trial_no=1,
            state="FAILED",
            params={"failed_at": "entry_rule"},
            oos_results=[],
            oos_entry_ms=[],
            metrics={},
        )
        .returning(ExperimentTrial.id)
    )
    return experiment_id, int(row.scalar_one())


async def test_list_has_journal_numbers_and_a_verdict_per_experiment(api_factory: Any) -> None:
    api: Api = await api_factory()
    experiment_id, trial_id = await _failed_experiment(api)
    response = await api.get("/models/research")
    assert response.status_code == 200, response.text
    body = response.json()
    trials = int((await api.sql(select(func.count()).select_from(ExperimentTrial))).scalar_one())
    assert body["journal"]["trial_count"] == trials
    item = next(row for row in body["items"] if row["experiment_id"] == experiment_id)
    assert (item["kind"], item["verdict"], item["stopped_at"]) == ("model", VERDICT_REJECTED, STAGE_TRAINING)
    assert item["reasons"] == [{"code": REASON_NO_COMPLETE_TRIAL, "detail": None}]
    assert item["stages"][0]["stage"] == STAGE_TRAINING
    assert item["trial_id"] is None
    assert item["trial_count"] == 1
    assert trial_id > 0


async def test_detail_and_gate_on_demand(api_factory: Any) -> None:
    api: Api = await api_factory()
    experiment_id, trial_id = await _failed_experiment(api)
    detail = await api.get(f"/models/research/{experiment_id}")
    assert detail.status_code == 200, detail.text
    body = detail.json()
    assert body["item"]["experiment_id"] == experiment_id
    assert [row["id"] for row in body["trials"]] == [trial_id]
    assert body["gate"] is None
    assert body["opening_limit"] == 2
    gate = await api.get(f"/models/research/{experiment_id}/trials/{trial_id}/gate")
    assert gate.status_code == 200, gate.text
    assert [reason["code"] for reason in gate.json()["reasons"]] == [REASON_NO_COMPLETE_TRIAL]


async def test_unknown_experiment_and_foreign_trial_are_404(api_factory: Any) -> None:
    api: Api = await api_factory()
    experiment_id, _trial_id = await _failed_experiment(api)
    _other, foreign = await _failed_experiment(api)
    missing = await api.get(f"/models/research/{_experiment_id()}")
    gate_missing = await api.get(f"/models/research/{_experiment_id()}/trials/{foreign}/gate")
    foreign_trial = await api.get(f"/models/research/{experiment_id}/trials/{foreign}/gate")
    bad_id = await api.get("/models/research/nope")
    assert (missing.status_code, error_of(missing)["code"]) == (404, "EXPERIMENT_NOT_FOUND")
    assert (gate_missing.status_code, error_of(gate_missing)["code"]) == (404, "EXPERIMENT_NOT_FOUND")
    assert (foreign_trial.status_code, error_of(foreign_trial)["code"]) == (404, "TRIAL_NOT_FOUND")
    assert bad_id.status_code == 422


async def test_list_is_cached_until_the_journal_changes(api_factory: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    api: Api = await api_factory()
    await _failed_experiment(api)
    runs: list[int] = []
    original = research_cache.run_isolated

    async def counted(sessions: Any, work: Any) -> Any:
        runs.append(1)
        return await original(sessions, work)

    monkeypatch.setattr(research_cache, "run_isolated", counted)
    first = await api.get("/models/research")
    second = await api.get("/models/research")
    assert first.status_code == second.status_code == 200
    assert len(runs) == 1
    experiment_id, _trial = await _failed_experiment(api)
    third = await api.get("/models/research")
    assert len(runs) == 2
    assert any(row["experiment_id"] == experiment_id for row in third.json()["items"])


async def test_a_mark_changes_the_cached_list_and_names_the_model(api_factory: Any) -> None:
    """T2.32: після позначки зведення з кешу не віддається, а сторінка каже, що модель спроби не торгує."""
    api: Api = await api_factory()
    async with api.engine.begin() as conn:
        admission = await make_admission(conn)
    path = f"/models/research/{admission.experiment_id}"
    before = (await api.get(path)).json()
    listed = await api.get("/models/research")
    assert [(row["model_version"], row["trial_invalidated"]) for row in before["models"]] == [
        (admission.evidence, False)
    ]
    async with api.engine.begin() as conn:
        await invalidate(conn, admission.trial_id)
    after = (await api.get(path)).json()
    assert [(row["model_version"], row["trial_invalidated"]) for row in after["models"]] == [(admission.evidence, True)]

    def _row(body: Any) -> Any:
        return next(row for row in body["items"] if row["experiment_id"] == admission.experiment_id)

    fresh = _row((await api.get("/models/research")).json())
    assert _row(listed.json()) != fresh
    assert (fresh["verdict"], [reason["code"] for reason in fresh["reasons"]]) == (
        VERDICT_REJECTED,
        [REASON_TRIAL_INVALIDATED],
    )


async def test_isolated_work_runs_read_only(api_factory: Any) -> None:
    api: Api = await api_factory()

    async def write(sessions: async_sessionmaker[AsyncSession]) -> None:
        async with sessions() as session, session.begin():
            await session.execute(
                insert(Experiment).values(
                    id=_experiment_id(),
                    research_line=BTC,
                    symbols=[BTC],
                    timeframe="1h",
                    label_type="meta",
                    primary_strategy={},
                    params={},
                    seed=1,
                    data_from_ms=0,
                    data_to_ms=1,
                )
            )

    with pytest.raises(DBAPIError, match="read-only"):
        await run_isolated(api.sessions, write)


@pytest.mark.parametrize(
    "failure",
    [DBAPIError("SELECT 1", None, Exception("lock timeout")), ConnectionRefusedError("db down")],
    ids=["dbapi", "oserror"],
)
async def test_busy_journal_or_dead_database_is_503(
    api_factory: Any, monkeypatch: pytest.MonkeyPatch, failure: Exception
) -> None:
    api: Api = await api_factory()
    experiment_id, trial_id = await _failed_experiment(api)

    async def broken(sessions: Any, work: Any) -> Any:
        raise failure

    monkeypatch.setattr(research_cache, "run_isolated", broken)
    for path in (
        "/models/research",
        f"/models/research/{experiment_id}",
        f"/models/research/{experiment_id}/trials/{trial_id}/gate",
    ):
        response = await api.get(path)
        assert (response.status_code, error_of(response)["code"]) == (503, "DATABASE_UNAVAILABLE"), path


async def test_fingerprint_changes_with_model_status_even_if_the_clock_steps_back(api_factory: Any) -> None:
    api: Api = await api_factory()
    experiment_id, _trial = await _failed_experiment(api)
    version = f"m-{experiment_id}"
    await api.sql(
        insert(ModelArtifact).values(
            model_values(version, experiment_id=experiment_id, status="TRAINED", status_changed_at_ms=10**15)
        )
    )
    before = await journal_fingerprint(api.sessions)
    # Мітка переходу менша за поточний максимум — відбиток однаково інший.
    await api.sql(
        update(ModelArtifact)
        .where(ModelArtifact.model_version == version)
        .values(status="RETIRED", status_changed_at_ms=10**15 - 1)
    )
    after = await journal_fingerprint(api.sessions)
    assert before != after


async def test_isolated_work_takes_the_journal_advisory_lock_read_only(api_factory: Any) -> None:
    # Перегляд G1 бере `pg_advisory_xact_lock` журналу; на з'єднанні лише для читання це дозволено.
    api: Api = await api_factory()

    async def lock(sessions: async_sessionmaker[AsyncSession]) -> str:
        async with sessions() as session, session.begin():
            await session.execute(text("SELECT pg_advisory_xact_lock(42)"))
            return str((await session.execute(text("SHOW transaction_read_only"))).scalar_one())

    assert await run_isolated(api.sessions, lock) == "on"


@pytest.mark.parametrize(
    ("took_ms", "event"),
    [(RESEARCH_SLOW_MS, "research_compute"), (RESEARCH_SLOW_MS + 1, "research_compute_slow")],
    ids=["at_limit", "over_limit"],
)
async def test_slow_compute_is_logged_as_the_signal_to_move_it_to_the_worker(
    monkeypatch: pytest.MonkeyPatch, took_ms: int, event: str
) -> None:
    # Межа рішення 0059: розрахунок довший за `RESEARCH_SLOW_MS` — warning `research_compute_slow`.
    clock = FakeClock(now_ms=10**12)

    async def slow(sessions: Any, work: Any) -> str:
        clock.advance(took_ms)
        return "done"

    monkeypatch.setattr(research_cache, "run_isolated", slow)
    with use_clock(clock), capture_logs() as logs:
        assert await ResearchCache().run(Any, Any) == "done"  # type: ignore[arg-type]
    record = next(item for item in logs if item["event"].startswith("research_compute"))
    assert (record["event"], record["duration_ms"]) == (event, took_ms)
