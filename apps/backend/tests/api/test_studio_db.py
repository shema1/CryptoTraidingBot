"""ML Studio: постановка Optuna, журнал, фолди і звіт slippage (T6.9)."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import delete, insert, text

from app.api.jobs import (
    OPTUNA_FORM_EQUITY,
    OPTUNA_FORM_MARGIN,
    OPTUNA_FORM_MAX_NOTIONAL,
    OPTUNA_FORM_MIN_EQUITY,
    OPTUNA_FORM_SEED,
    OPTUNA_FORM_TRIALS,
    OPTUNA_FORM_TRIALS_MAX,
    OPTUNA_FORM_TRIALS_MIN,
)
from app.core.clock import now_ms
from app.jobs.models import Job
from app.ml.decision import DEFAULT_MIN_CONFIDENCE, DEFAULT_MIN_EDGE_ATR
from app.ml.models import Experiment, ExperimentTrial, HoldoutOpening, ModelArtifact
from app.ml.optuna_search import OPTUNA_TRIALS_MAX, OPTUNA_TRIALS_MIN
from app.ml.research import (
    DEFAULT_INITIAL_EQUITY,
    DEFAULT_MAINTENANCE_MARGIN_RATE,
    DEFAULT_MAX_NOTIONAL_PER_SYMBOL_USD,
    DEFAULT_MIN_EQUITY_USD,
    DEFAULT_SEED,
)
from app.ml.trade_sim import TargetParams
from app.ml.validation import costs_payload, target_payload
from app.risk.costs import CostModel
from tests.api.dbapi import Api, error_of
from tests.db.factories import model_values

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

SYMBOL = "BTC/USDT:USDT"
DEDUP = f"optuna:{SYMBOL}"


def _optuna_params(*, experiment_id: str | None = None) -> dict[str, Any]:
    stored: dict[str, Any] = {
        "strategy": "ema_cross",
        "n_trials": 100,
        "seed": 1,
        "symbols": [SYMBOL, "ETH/USDT:USDT"],
        "trading_symbol": SYMBOL,
        "initial_equity": "10000",
        "maintenance_margin_rate": "0.01",
        "min_equity_usd": "1000",
        "max_notional_per_symbol_usd": "50000",
    }
    if experiment_id is not None:
        stored["experiment_id"] = experiment_id
    return stored


async def _clear_optuna(api: Api) -> None:
    await api.owner_sql(delete(Job).where(Job.dedup_key == DEDUP))


async def test_optuna_spec_matches_the_search_and_research_defaults(api_factory: Any) -> None:
    api: Api = await api_factory()
    spec = (await api.get("/jobs/optuna/spec")).json()
    assert (spec["n_trials_min"], spec["n_trials_max"]) == (OPTUNA_TRIALS_MIN, OPTUNA_TRIALS_MAX)
    assert (OPTUNA_FORM_TRIALS_MIN, OPTUNA_FORM_TRIALS_MAX, OPTUNA_FORM_TRIALS) == (
        OPTUNA_TRIALS_MIN,
        OPTUNA_TRIALS_MAX,
        OPTUNA_TRIALS_MIN,
    )
    assert spec["n_trials_default"] == OPTUNA_FORM_TRIALS
    assert spec["seed_default"] == OPTUNA_FORM_SEED == DEFAULT_SEED
    assert spec["initial_equity"] == OPTUNA_FORM_EQUITY == format(DEFAULT_INITIAL_EQUITY, "f")
    assert spec["maintenance_margin_rate"] == OPTUNA_FORM_MARGIN == format(DEFAULT_MAINTENANCE_MARGIN_RATE, "f")
    assert spec["min_equity_usd"] == OPTUNA_FORM_MIN_EQUITY == format(DEFAULT_MIN_EQUITY_USD, "f")
    assert (
        spec["max_notional_per_symbol_usd"]
        == OPTUNA_FORM_MAX_NOTIONAL
        == format(DEFAULT_MAX_NOTIONAL_PER_SYMBOL_USD, "f")
    )
    assert spec["target"] == target_payload(TargetParams())
    assert spec["min_edge_atr"] == format(DEFAULT_MIN_EDGE_ATR, "f")
    assert spec["min_confidence"] == format(DEFAULT_MIN_CONFIDENCE, "f")
    assert {item["name"] for item in spec["strategies"]} == {"ema_cross", "breakout"}
    assert spec["ranges"]["num_leaves"] == [8, 64]
    assert SYMBOL in spec["symbols"]
    assert spec["trading_symbol"] == SYMBOL


async def test_enqueue_optuna_uses_settings_symbols_and_does_not_duplicate(api_factory: Any) -> None:
    api: Api = await api_factory()
    await _clear_optuna(api)
    spec = (await api.get("/jobs/optuna/spec")).json()
    first = await api.call("POST", "/jobs/optuna", json={})
    second = await api.call("POST", "/jobs/optuna", json={"strategy": "breakout", "n_trials": 200})
    assert first.status_code == second.status_code == 202
    body = first.json()
    assert body["id"] == second.json()["id"]
    assert body["kind"] == "optuna_meta"
    assert body["status"] == "QUEUED"
    assert body["params"]["strategy"] == "ema_cross"
    assert body["params"]["n_trials"] == spec["n_trials_default"]
    assert body["params"]["symbols"] == spec["symbols"]
    assert body["params"]["trading_symbol"] == spec["trading_symbol"]
    assert "experiment_id" not in body["params"]
    audit = await api.audit("job.optuna.enqueue", target=body["id"])
    assert len(audit) == 2


async def test_enqueue_rejects_a_budget_outside_the_contract(api_factory: Any) -> None:
    api: Api = await api_factory()
    low = await api.call("POST", "/jobs/optuna", json={"n_trials": 10})
    margin = await api.call("POST", "/jobs/optuna", json={"maintenance_margin_rate": "1"})
    extra = await api.call("POST", "/jobs/optuna", json={"fast": 10})
    assert low.status_code == margin.status_code == extra.status_code == 422


async def test_resume_optuna_creates_a_new_row_and_keeps_the_failed_one(api_factory: Any) -> None:
    api: Api = await api_factory()
    await _clear_optuna(api)
    failed = await _insert_job(api, "FAILED", experiment_id="exp-1001")
    response = await api.call("POST", f"/jobs/{failed}/resume")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["id"] != str(failed)
    assert body["status"] == "QUEUED"
    assert body["params"]["experiment_id"] == "exp-1001"
    assert body["attempt"] == 1
    old = await _job(api, failed)
    assert old.status == "FAILED"
    audit = await api.audit("job.optuna.resume", target=str(failed))
    assert len(audit) == 1
    stored = (
        await api.sql(
            text("SELECT result FROM audit_log WHERE action = 'job.optuna.resume' AND target = :target").bindparams(
                target=str(failed)
            )
        )
    ).scalar_one()
    assert stored["resumed_job_id"] == body["id"]


async def test_resume_returns_the_active_job_without_a_third_row(api_factory: Any) -> None:
    api: Api = await api_factory()
    await _clear_optuna(api)
    failed = await _insert_job(api, "FAILED")
    active = await _insert_job(api, "QUEUED")
    response = await api.call("POST", f"/jobs/{failed}/resume")
    assert response.status_code == 200
    assert response.json()["id"] == str(active)
    rows = (await api.sql(text("SELECT count(*) FROM jobs WHERE dedup_key = :key").bindparams(key=DEDUP))).scalar_one()
    assert rows == 2


@pytest.mark.parametrize("status", ["DONE", "QUEUED", "RUNNING"])
async def test_resume_of_a_job_that_is_not_stopped_is_refused_or_returned(api_factory: Any, status: str) -> None:
    api: Api = await api_factory()
    await _clear_optuna(api)
    job = await _insert_job(api, status)
    response = await api.call("POST", f"/jobs/{job}/resume")
    if status == "DONE":
        assert response.status_code == 409
        assert error_of(response)["details"]["reason"] == "optuna_not_resumable"
        return
    assert response.status_code == 200
    assert response.json()["id"] == str(job)


async def test_resume_of_another_kind_is_refused(api_factory: Any) -> None:
    api: Api = await api_factory()
    job = await _insert_job(api, "FAILED", kind="refresh_instruments", dedup=None)
    response = await api.call("POST", f"/jobs/{job}/resume")
    assert response.status_code == 409
    assert error_of(response)["details"]["reason"] == "not_optuna"


async def test_resume_with_broken_params_does_not_create_a_row(api_factory: Any) -> None:
    api: Api = await api_factory()
    await _clear_optuna(api)
    job = await _insert_job(api, "FAILED", params={"symbols": [SYMBOL]})
    before = (await api.sql(text("SELECT count(*) FROM jobs"))).scalar_one()
    response = await api.call("POST", f"/jobs/{job}/resume")
    assert response.status_code == 409
    assert error_of(response)["details"]["reason"] == "optuna_bad_params"
    assert (await api.sql(text("SELECT count(*) FROM jobs"))).scalar_one() == before


async def test_job_with_a_non_object_params_is_listed(api_factory: Any) -> None:
    api: Api = await api_factory()
    job = await _insert_job(api, "QUEUED", kind=f"api_test_{uuid.uuid4().hex[:8]}", dedup=None, params={})
    await api.sql(text("UPDATE jobs SET params = '[]'::jsonb, result = '[]'::jsonb WHERE id = :id").bindparams(id=job))
    card = (await api.get(f"/jobs/{job}")).json()
    assert card["params"] == {}
    assert card["result"] is None
    listed = (await api.get("/jobs", params={"kind": card["kind"]})).json()["items"]
    assert listed[0]["params"] == {}


async def test_journal_lists_fold_metrics_and_holdout_openings(api_factory: Any) -> None:
    api: Api = await api_factory()
    before = (await api.get("/models/journal")).json()["trial_count"]
    experiment_id = f"exp-{uuid.uuid4().int % 100_000_000 + 1}"
    version = f"studio-{uuid.uuid4().hex[:12]}"
    start = 1_700_000_000_000 + (uuid.uuid4().int % 100_000) * 3_600_000
    end = start + 86_400_000
    now = now_ms()
    await api.sql(
        insert(Experiment).values(
            id=experiment_id,
            research_line=SYMBOL,
            symbols=[SYMBOL, "ETH/USDT:USDT"],
            timeframe="1h",
            label_type="meta",
            primary_strategy={"name": "ema_cross", "params": {"fast": 20, "slow": 50}},
            params={
                "target": target_payload(TargetParams()),
                "validation": {"holdout_from_ms": start, "holdout_to_ms": end},
            },
            seed=1,
            data_from_ms=start - 86_400_000,
            data_to_ms=end,
            n_trials_line=12,
            dsr=Decimal("0.97"),
            pbo=Decimal("0.31"),
            created_at_ms=now,
        )
    )
    await api.sql(
        insert(ExperimentTrial).values(
            experiment_id=experiment_id,
            trial_no=1,
            state="COMPLETE",
            params={},
            oos_results=["1.5"],
            oos_entry_ms=[start],
            metrics={
                "line_trial_no": 4,
                "holdout_opened": False,
                "folds": [
                    {
                        "fold_index": 0,
                        "test_start_ms": start,
                        "test_end_ms": end,
                        "trading": {
                            "symbol": SYMBOL,
                            "metrics": {"n_trades": 3, "total_net_usd": "10", "profit_factor": "1.2"},
                        },
                        "all_symbols": {
                            "n_trades": 5,
                            "total_net_usd": "12",
                            "per_symbol": [
                                {"symbol": SYMBOL, "metrics": {"n_trades": 3, "total_net_usd": "10"}},
                                {"symbol": "ETH/USDT:USDT", "metrics": {"n_trades": 2, "total_net_usd": "2"}},
                            ],
                        },
                        "meta": {
                            "unfiltered": {"metrics": {"total_net_usd": "4"}},
                            "scored_unfiltered": {"metrics": {"total_net_usd": "6"}},
                        },
                    }
                ],
            },
            created_at_ms=now,
        )
    )
    await api.sql(
        insert(ModelArtifact).values(model_values(version, metadata_json={"cost_model": costs_payload(CostModel())}))
    )
    await api.sql(
        insert(HoldoutOpening).values(
            research_line=SYMBOL,
            holdout_from_ms=start,
            holdout_to_ms=end,
            opening_no=1,
            experiment_id=experiment_id,
            model_version=version,
            opened_at_ms=now,
        )
    )
    journal = (await api.get("/models/journal")).json()
    assert journal["trial_count"] == before + 1
    segment = next(item for item in journal["openings"] if item["holdout_from_ms"] == start)
    assert (segment["openings"], segment["limit"]) == (1, 2)
    page = (await api.get("/models/experiments", params={"research_line": SYMBOL})).json()
    item = next(row for row in page["items"] if row["id"] == experiment_id)
    assert item["trial_count"] == 1
    assert item["journal_n_at_opening"] == 12
    assert Decimal(item["dsr"]) == Decimal("0.97")
    assert Decimal(item["pbo"]) == Decimal("0.31")
    assert item["target"]["tp_atr_mult"] == "2"
    assert item["holdout_from_ms"] == start
    trials = (await api.get(f"/models/experiments/{experiment_id}/trials")).json()["items"]
    assert len(trials) == 1
    fold = trials[0]["folds"][0]
    assert fold["trading"]["total_net_usd"] == "10"
    assert fold["all_symbols"]["n_trades"] == 5
    assert [row["symbol"] for row in fold["symbols"]] == [SYMBOL, "ETH/USDT:USDT"]
    assert fold["unfiltered"]["total_net_usd"] == "4"
    assert fold["scored_unfiltered"]["total_net_usd"] == "6"
    assert trials[0]["invalidated"] is False
    missing = await api.get("/models/experiments/exp-987654321/trials")
    assert missing.status_code == 404
    assert error_of(missing)["code"] == "EXPERIMENT_NOT_FOUND"


async def test_slippage_report_is_read_only(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = f"studio-{uuid.uuid4().hex[:12]}"
    await api.sql(
        insert(ModelArtifact).values(model_values(version, metadata_json={"cost_model": costs_payload(CostModel())}))
    )
    report = (await api.get(f"/models/{version}/slippage")).json()
    assert report["model_version"] == version
    assert report["current_cost_model"]["taker_fee_rate"] == costs_payload(CostModel())["taker_fee_rate"]
    assert report["calibration_modes"] == ["demo", "live"]
    assert report["by_mode"] == {}
    assert {item["leg"] for item in report["legs"]} == {"ENTRY", "STOP", "TARGET"}
    missing = await api.get(f"/models/missing-{uuid.uuid4().hex[:8]}/slippage")
    assert missing.status_code == 404
    bare = f"studio-{uuid.uuid4().hex[:12]}"
    await api.sql(insert(ModelArtifact).values(model_values(bare, metadata_json={})))
    refused = await api.get(f"/models/{bare}/slippage")
    assert refused.status_code == 409
    assert error_of(refused)["details"]["reason"] == "calibration_unreadable"


async def _insert_job(
    api: Api,
    status: str,
    *,
    experiment_id: str | None = None,
    kind: str = "optuna_meta",
    dedup: str | None = DEDUP,
    params: dict[str, Any] | None = None,
) -> uuid.UUID:
    now = now_ms()
    values: dict[str, Any] = {
        "kind": kind,
        "status": status,
        "params": _optuna_params(experiment_id=experiment_id) if params is None else params,
        "dedup_key": dedup,
    }
    if status == "RUNNING":
        values.update(started_at_ms=now, heartbeat_at_ms=now)
    if status in ("DONE", "FAILED", "CANCELED"):
        values.update(started_at_ms=now, heartbeat_at_ms=now, finished_at_ms=now)
    if status == "FAILED":
        values["error"] = "HANDLER_ERROR"
    async with api.engine.begin() as conn:
        return (await conn.execute(insert(Job).values(**values).returning(Job.id))).scalar_one()


async def _job(api: Api, job_id: uuid.UUID) -> Any:
    async with api.engine.connect() as conn:
        return (await conn.execute(text("SELECT status FROM jobs WHERE id = :id").bindparams(id=job_id))).one()
