"""Група `/models` з БД (T6.1, частина 3, ТЗ §5.4, §16): список і метрики; approve — T6.2."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from sqlalchemy import select, update

from app.ml.models import ModelArtifact
from tests.api.dbapi import Api, error_of
from tests.risk.gate_world import insert_model

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

OTHER_SYMBOL = "ETH/USDT:USDT"
METRICS = {"holdout_net_pf": 1.35, "trades": 212, "dsr": 0.97, "pbo": 0.31}


async def _model(api: Api, **kw: Any) -> str:
    async with api.engine.begin() as conn:
        version = await insert_model(conn, **kw)
    return version


async def _set_metadata(api: Api, version: str, **extra: Any) -> None:
    async with api.engine.begin() as conn:
        current = (
            await conn.execute(select(ModelArtifact.metadata_json).where(ModelArtifact.model_version == version))
        ).scalar_one()
        await conn.execute(
            update(ModelArtifact)
            .where(ModelArtifact.model_version == version)
            .values(metadata_json={**current, **extra})
        )


async def test_list_filters_by_status_symbol_and_label(api_factory: Any) -> None:
    api: Api = await api_factory()
    candidate = await _model(api, status="CANDIDATE")
    approved = await _model(api, status="APPROVED")
    eth = await _model(api, status="CANDIDATE", symbol=OTHER_SYMBOL)
    rule = await _model(api, status="CANDIDATE", label_type="rule_only")

    async def versions(**params: Any) -> set[str]:
        response = await api.get("/models", params={"limit": 500, **params})
        assert response.status_code == 200, response.text
        return {item["model_version"] for item in response.json()["items"]}

    assert {candidate, approved, eth, rule} <= await versions()
    approved_set = await versions(status="APPROVED")
    assert approved in approved_set
    assert not {candidate, eth, rule} & approved_set
    eth_set = await versions(trade_symbol=OTHER_SYMBOL)
    assert eth in eth_set
    assert not {candidate, approved, rule} & eth_set
    rule_set = await versions(label_type="rule_only")
    assert rule in rule_set
    assert not {candidate, approved, eth} & rule_set


async def test_list_pages_by_text_cursor_newest_first(api_factory: Any) -> None:
    api: Api = await api_factory()
    created = [await _model(api, symbol=OTHER_SYMBOL, status="CANDIDATE") for _ in range(3)]
    seen: list[str] = []
    cursor: str | None = None
    for _ in range(500):
        params: dict[str, Any] = {"limit": 1, "trade_symbol": OTHER_SYMBOL}
        if cursor is not None:
            params["cursor"] = cursor
        page = (await api.get("/models", params=params)).json()
        assert len(page["items"]) == 1
        seen.append(page["items"][0]["model_version"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert len(seen) == len(set(seen))
    assert set(created) <= set(seen)
    assert seen.index(created[2]) < seen.index(created[0])
    bad = await api.get("/models", params={"cursor": "garbage"})
    assert bad.status_code == 422


async def test_card_shows_metrics_corridor_and_recipe(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _model(api, status="CANDIDATE")
    await _set_metadata(
        api,
        version,
        metrics=METRICS,
        decision_rule={"min_edge_atr": "0.10", "min_confidence": "0.40"},
        n_trials_total=186,
    )
    response = await api.get(f"/models/{version}")
    assert response.status_code == 200, response.text
    card = response.json()
    assert card["model_version"] == version
    assert (card["status"], card["label_type"], card["timeframe"], card["git_dirty"]) == (
        "CANDIDATE",
        "meta",
        "1h",
        False,
    )
    assert card["metrics"] == METRICS
    assert card["decision_rule"] == {"min_edge_atr": "0.10", "min_confidence": "0.40"}
    assert card["live_corridor"] is not None
    assert card["target_params"]["horizon_bars"] == 24
    assert card["n_trials_total"] == 186
    assert "artifact_path" not in card
    listed = (await api.get("/models", params={"trade_symbol": card["trade_symbol"], "limit": 500})).json()["items"]
    item = next(i for i in listed if i["model_version"] == version)
    assert item["metrics"] == METRICS
    assert "live_corridor" not in item


async def test_card_without_metrics_has_null(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _model(api, status="TRAINED")
    card = (await api.get(f"/models/{version}")).json()
    assert card["metrics"] is None
    assert card["decision_rule"] is None
    assert card["primary_strategy"] is None
    assert card["n_trials_total"] is None


async def test_mechanical_artifact_is_marked_also_after_it_retired(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _model(api, status="MECHANICAL")
    card = (await api.get(f"/models/{version}")).json()
    assert (card["status"], card["mechanical"], card["label_type"]) == ("MECHANICAL", True, "rule_only")
    assert (card["live_corridor"], card["n_trials_total"], card["experiment_id"]) == (None, None, None)
    listed = (await api.get("/models", params={"status": "MECHANICAL", "limit": 500})).json()["items"]
    assert version in {item["model_version"] for item in listed}
    async with api.engine.begin() as conn:
        await conn.execute(update(ModelArtifact).where(ModelArtifact.model_version == version).values(status="RETIRED"))
    retired = (await api.get(f"/models/{version}")).json()
    assert (retired["status"], retired["mechanical"]) == ("RETIRED", True)
    ordinary = await _model(api, status="CANDIDATE")
    assert (await api.get(f"/models/{ordinary}")).json()["mechanical"] is False


async def test_unknown_model_is_404(api_factory: Any) -> None:
    api: Api = await api_factory()
    response = await api.get(f"/models/no-such-{uuid.uuid4().hex}")
    assert response.status_code == 404
    assert error_of(response)["code"] == "MODEL_NOT_FOUND"


async def test_approve_without_confirmation_does_not_change_status(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _model(api, status="CANDIDATE", linked=True)
    response = await api.call("POST", f"/models/{version}/approve")
    assert response.status_code == 403
    error = error_of(response)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["action"] == "model.approve"
    assert error["details"]["phrase"] == f"APPROVE MODEL {version}"
    for method in ("PUT", "PATCH"):
        other = await api.call(method, f"/models/{version}/approve", json={"confirm": True})
        assert other.status_code in (404, 405)
    response = await api.call("PATCH", f"/models/{version}", json={"status": "APPROVED"})
    assert response.status_code in (404, 405)
    assert (await api.get(f"/models/{version}")).json()["status"] == "CANDIDATE"
    assert await api.audit("model.approve", target=version) == []
