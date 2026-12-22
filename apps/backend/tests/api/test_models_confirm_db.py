"""Approve моделі і позначка спроби (T6.2 2/4, рішення 0054 і 0015).

Без підтвердження, з хибним токеном чи фразою — відмова, статус і журнал не змінюються. З підтвердженням —
`CANDIDATE → APPROVED` або рядок `trial_invalidations`. Не-`CANDIDATE` і `direct` відмовляють до діалогу.
"""

from __future__ import annotations

import uuid
from typing import Any
from urllib.parse import quote

import httpx
import pytest
from sqlalchemy import insert, select, update

from app.api.confirm import approve_model_phrase, invalidate_trial_phrase
from app.api.models import AuditLog
from app.ml.models import Experiment, ExperimentTrial, ModelArtifact, TrialInvalidation
from tests.api.dbapi import AUTH, Api, error_of
from tests.api.fakes import API_TOKEN, CONFIRM_TOKEN, FakeLockState
from tests.api.test_models_db import _model
from tests.db.factories import HOUR_MS, SYMBOL, T0

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]


async def _call(
    api: Api,
    method: str,
    path: str,
    *,
    phrase: str | None = None,
    token: str = CONFIRM_TOKEN,
    key: str | None = None,
    json: dict[str, Any] | None = None,
) -> httpx.Response:
    headers = {**AUTH, "Idempotency-Key": key or str(uuid.uuid4())}
    if phrase is not None:
        headers["X-Confirm-Token"] = token
        headers["X-Confirm-Phrase"] = quote(phrase, safe="")
    return await api.client.request(method, path, headers=headers, json=json)


async def _approvable(api: Api) -> str:
    version = await _model(api, status="CANDIDATE")
    async with api.engine.begin() as conn:
        corridor, meta = (
            await conn.execute(
                select(ModelArtifact.live_corridor, ModelArtifact.metadata_json).where(
                    ModelArtifact.model_version == version
                )
            )
        ).one()
        await conn.execute(
            update(ModelArtifact)
            .where(ModelArtifact.model_version == version)
            .values(metadata_json={**meta, "live_corridor": corridor, "approval_audit_after_id": 0})
        )
    return version


async def _status(api: Api, version: str) -> str:
    return str((await api.get(f"/models/{version}")).json()["status"])


async def _audit(api: Api, action: str, *, target: str) -> list[Any]:
    """Лише записи цієї цілі: БД воркера ділять тести, і `APPROVED`-фікстура теж пише `model.approve`."""
    async with api.engine.connect() as conn:
        return list(
            (
                await conn.execute(
                    select(
                        AuditLog.id,
                        AuditLog.confirmed,
                        AuditLog.target,
                        AuditLog.account_id,
                        AuditLog.request,
                        AuditLog.idempotency_key,
                    ).where(AuditLog.action == action, AuditLog.target == target)
                )
            ).all()
        )


async def test_candidate_without_confirmation_stays_candidate(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _approvable(api)
    response = await _call(api, "POST", f"/models/{version}/approve")
    assert response.status_code == 403
    error = error_of(response)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["phrase"] == approve_model_phrase(version)
    assert await _status(api, version) == "CANDIDATE"
    assert await _audit(api, "model.approve", target=version) == []


async def test_wrong_token_or_phrase_does_not_approve(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _approvable(api)
    phrase = approve_model_phrase(version)
    wrong_token = await _call(api, "POST", f"/models/{version}/approve", phrase=phrase, token=API_TOKEN)
    wrong_phrase = await _call(api, "POST", f"/models/{version}/approve", phrase="APPROVE MODEL other")
    assert wrong_token.status_code == wrong_phrase.status_code == 403
    assert error_of(wrong_token)["code"] == error_of(wrong_phrase)["code"] == "CONFIRMATION_INVALID"
    assert await _status(api, version) == "CANDIDATE"
    assert await _audit(api, "model.approve", target=version) == []


async def test_confirmed_approve_sets_approved_once_and_hides_the_token(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _approvable(api)
    phrase = approve_model_phrase(version)
    key = f"approve-{uuid.uuid4()}"
    response = await _call(api, "POST", f"/models/{version}/approve", phrase=phrase, key=key)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["status"] == "APPROVED"
    assert "confirmed_audit_id" not in body
    assert "artifact_path" not in body
    assert CONFIRM_TOKEN not in response.text
    audit = await _audit(api, "model.approve", target=version)
    assert len(audit) == 1
    assert (audit[0].confirmed, audit[0].target, audit[0].account_id, audit[0].idempotency_key) == (
        True,
        version,
        None,
        key,
    )
    assert audit[0].request["phrase"] == phrase
    assert CONFIRM_TOKEN not in str(audit[0].request)
    async with api.engine.connect() as conn:
        linked = (
            await conn.execute(select(ModelArtifact.confirmed_audit_id).where(ModelArtifact.model_version == version))
        ).scalar_one()
    assert linked == audit[0].id
    again = await _call(api, "POST", f"/models/{version}/approve", phrase=phrase)
    assert again.status_code == 409
    assert error_of(again)["details"]["reason"] == "model_not_candidate"
    assert len(await _audit(api, "model.approve", target=version)) == 1
    replay = await _call(api, "POST", f"/models/{version}/approve", phrase=phrase, key=key)
    assert replay.status_code == 200
    assert await _status(api, version) == "APPROVED"


@pytest.mark.parametrize(
    ("status", "label_type", "reason"),
    [
        ("TRAINED", "meta", "model_not_candidate"),
        ("CANDIDATE", "direct", "direct_not_approvable"),
        ("MECHANICAL", "rule_only", "model_not_candidate"),
    ],
    ids=["trained", "direct", "mechanical"],
)
async def test_model_that_cannot_be_approved_refuses_before_confirmation(
    api_factory: Any, status: str, label_type: str, reason: str
) -> None:
    api: Api = await api_factory()
    version = await _model(api, status=status, label_type=label_type)
    response = await _call(api, "POST", f"/models/{version}/approve", phrase=approve_model_phrase(version))
    assert response.status_code == 409
    assert error_of(response)["details"]["reason"] == reason
    assert await _status(api, version) == status
    assert await _audit(api, "model.approve", target=version) == []


async def test_unknown_model_is_404_before_confirmation(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = f"missing-{uuid.uuid4().hex[:8]}"
    response = await _call(api, "POST", f"/models/{version}/approve", phrase=approve_model_phrase(version))
    assert response.status_code == 404
    assert error_of(response)["code"] == "MODEL_NOT_FOUND"
    assert await _audit(api, "model.approve", target=version) == []


async def test_approve_without_the_lock_does_not_write_an_audit(api_factory: Any) -> None:
    api: Api = await api_factory()
    version = await _approvable(api)
    lost = await api_factory(lock=FakeLockState(held=False))
    response = await _call(lost, "POST", f"/models/{version}/approve", phrase=approve_model_phrase(version))
    assert response.status_code == 503
    assert error_of(response)["code"] == "INSTANCE_LOCK_LOST"
    assert await _status(api, version) == "CANDIDATE"
    assert await _audit(api, "model.approve", target=version) == []


async def _trial(api: Api) -> int:
    experiment_id = f"exp-{uuid.uuid4().hex[:8]}"
    async with api.engine.begin() as conn:
        await conn.execute(
            insert(Experiment).values(
                id=experiment_id,
                research_line=SYMBOL,
                symbols=[SYMBOL],
                timeframe="1h",
                label_type="meta",
                primary_strategy={},
                params={},
                seed=1,
                data_from_ms=T0,
                data_to_ms=T0 + HOUR_MS,
            )
        )
        inserted = await conn.execute(
            insert(ExperimentTrial)
            .values(
                experiment_id=experiment_id,
                trial_no=1,
                state="FAILED",
                params={},
                oos_results=[],
                oos_entry_ms=[],
                metrics={},
            )
            .returning(ExperimentTrial.id)
        )
    return int(inserted.scalar_one())


async def _marks(api: Api, trial_id: int) -> list[Any]:
    async with api.engine.connect() as conn:
        return list(
            (
                await conn.execute(
                    select(TrialInvalidation.reason, TrialInvalidation.confirmed_audit_id).where(
                        TrialInvalidation.trial_id == trial_id
                    )
                )
            ).all()
        )


async def test_trial_invalidation_without_confirmation_writes_nothing(api_factory: Any) -> None:
    api: Api = await api_factory()
    trial_id = await _trial(api)
    response = await _call(api, "POST", f"/models/trials/{trial_id}/invalidate", json={"reason": "витік у фічах"})
    assert response.status_code == 403
    error = error_of(response)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["phrase"] == invalidate_trial_phrase(trial_id, "витік у фічах")
    assert await _marks(api, trial_id) == []
    assert await _audit(api, "trial.invalidate", target=str(trial_id)) == []


async def test_wrong_phrase_does_not_invalidate(api_factory: Any) -> None:
    api: Api = await api_factory()
    trial_id = await _trial(api)
    response = await _call(
        api,
        "POST",
        f"/models/trials/{trial_id}/invalidate",
        phrase="INVALIDATE TRIAL 1 інша причина",
        json={"reason": "витік у фічах"},
    )
    assert response.status_code == 403
    assert error_of(response)["code"] == "CONFIRMATION_INVALID"
    assert await _marks(api, trial_id) == []


async def test_confirmed_invalidation_is_permanent_and_hides_the_token(api_factory: Any) -> None:
    api: Api = await api_factory()
    trial_id = await _trial(api)
    reason = "витік у фічах"
    phrase = invalidate_trial_phrase(trial_id, reason)
    response = await _call(
        api, "POST", f"/models/trials/{trial_id}/invalidate", phrase=phrase, json={"reason": f"  {reason}  "}
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["trial_id"], body["reason"]) == (trial_id, reason)
    assert CONFIRM_TOKEN not in response.text
    marks = await _marks(api, trial_id)
    assert len(marks) == 1
    assert marks[0].reason == reason
    audit = await _audit(api, "trial.invalidate", target=str(trial_id))
    assert len(audit) == 1
    assert (audit[0].confirmed, audit[0].target, audit[0].account_id) == (True, str(trial_id), None)
    assert audit[0].request["phrase"] == phrase
    assert audit[0].request["reason"] == reason
    assert CONFIRM_TOKEN not in str(audit[0].request)
    assert marks[0].confirmed_audit_id == audit[0].id
    again = await _call(api, "POST", f"/models/trials/{trial_id}/invalidate", phrase=phrase, json={"reason": reason})
    assert again.status_code == 409
    assert error_of(again)["details"]["reason"] == "already_invalidated"
    assert len(await _audit(api, "trial.invalidate", target=str(trial_id))) == 1
    assert len(await _marks(api, trial_id)) == 1


async def test_candidate_without_the_approval_floor_stays_candidate(api_factory: Any) -> None:
    """Підтвердження, записане для моделі без позначки «після CANDIDATE», версію не затверджує."""
    api: Api = await api_factory()
    version = await _model(api, status="CANDIDATE")
    response = await _call(api, "POST", f"/models/{version}/approve", phrase=approve_model_phrase(version))
    assert response.status_code == 409
    assert error_of(response)["details"]["reason"] == "approval_not_after_candidate"
    assert await _status(api, version) == "CANDIDATE"
    audit = await _audit(api, "model.approve", target=version)
    assert len(audit) == 1
    assert audit[0].confirmed is True
    async with api.engine.connect() as conn:
        linked = (
            await conn.execute(select(ModelArtifact.confirmed_audit_id).where(ModelArtifact.model_version == version))
        ).scalar_one()
    assert linked is None


async def test_unknown_trial_and_blank_reason_are_refused(api_factory: Any) -> None:
    api: Api = await api_factory()
    missing = await _call(
        api,
        "POST",
        "/models/trials/999999/invalidate",
        phrase=invalidate_trial_phrase(999999, "витік"),
        json={"reason": "витік"},
    )
    assert missing.status_code == 404
    assert error_of(missing)["code"] == "TRIAL_NOT_FOUND"
    assert await _audit(api, "trial.invalidate", target="999999") == []
    trial_id = await _trial(api)
    blank = await _call(api, "POST", f"/models/trials/{trial_id}/invalidate", json={"reason": "   "})
    assert blank.status_code == 422
    assert await _marks(api, trial_id) == []
    assert await _audit(api, "trial.invalidate", target=str(trial_id)) == []
