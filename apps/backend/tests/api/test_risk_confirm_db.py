"""Послаблення лімітів через `PUT /risk/accounts/{id}/config` (T6.2 2/4, рішення 0054).

Без підтвердження, з хибним токеном чи фразою — відмова і жодна нова версія. З підтвердженням — версія
`loosening` і одноразовий `audit_log` `risk.config.loosen` того самого акаунта. Посилення підтвердження не питає.
"""

from __future__ import annotations

import uuid
from typing import Any
from urllib.parse import quote

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.api.confirm import loosen_risk_phrase
from app.exchange.models import ExchangeAccount
from tests.api.dbapi import AUTH, Api, error_of
from tests.api.fakes import API_TOKEN, CONFIRM_TOKEN, FakeLockState, make_app, make_settings
from tests.api.test_risk_db import BASE, _account, _put, _versions

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

LOOSE = {**BASE, "risk_per_trade_pct": "0.01"}


async def _name(api: Api, account: uuid.UUID) -> str:
    async with api.engine.connect() as conn:
        return (await conn.execute(select(ExchangeAccount.name).where(ExchangeAccount.id == account))).scalar_one()


async def _put_confirmed(
    api: Api,
    account: uuid.UUID,
    body: dict[str, Any],
    phrase: str,
    *,
    token: str = CONFIRM_TOKEN,
    key: str | None = None,
) -> httpx.Response:
    headers = {
        **AUTH,
        "Idempotency-Key": key or str(uuid.uuid4()),
        "X-Confirm-Token": token,
        "X-Confirm-Phrase": quote(phrase, safe=""),
    }
    return await api.client.put(f"/risk/accounts/{account}/config", headers=headers, json=body)


async def test_loosening_without_confirmation_names_the_phrase_and_writes_nothing(
    api_factory: Any, engine: Any
) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    name = await _name(api, account)
    response = await _put(api, account, LOOSE)
    assert response.status_code == 403
    error = error_of(response)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["action"] == "risk.config.loosen"
    assert error["details"]["phrase"] == loosen_risk_phrase(name)
    assert error["details"]["loosened_fields"] == ["risk_per_trade_pct"]
    assert CONFIRM_TOKEN not in response.text
    assert await _versions(api, account) == [(1, False, None)]
    assert await api.audit("risk.config.loosen", account_id=account) == []


async def test_wrong_token_or_phrase_does_not_loosen(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    phrase = loosen_risk_phrase(await _name(api, account))
    wrong_token = await _put_confirmed(api, account, LOOSE, phrase, token=API_TOKEN)
    wrong_phrase = await _put_confirmed(api, account, LOOSE, "LOOSEN RISK someone-else")
    assert wrong_token.status_code == wrong_phrase.status_code == 403
    assert error_of(wrong_token)["code"] == error_of(wrong_phrase)["code"] == "CONFIRMATION_INVALID"
    assert await _versions(api, account) == [(1, False, None)]
    assert await api.audit("risk.config.loosen", account_id=account) == []


async def test_confirmed_loosening_saves_one_version_and_hides_the_token(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine, mode="live")
    assert (await _put(api, account, BASE)).status_code == 200
    phrase = loosen_risk_phrase(await _name(api, account))
    key = f"loosen-{uuid.uuid4()}"
    response = await _put_confirmed(api, account, LOOSE, phrase, key=key)
    assert response.status_code == 200, response.text
    saved = response.json()
    assert (saved["version"], saved["changed"], saved["loosening"]) == (2, True, True)
    assert CONFIRM_TOKEN not in response.text
    versions = await _versions(api, account)
    assert [(v, loosening) for v, loosening, _audit in versions] == [(1, False), (2, True)]
    assert versions[1][2] is not None
    audit = await api.audit("risk.config.loosen", account_id=account)
    assert len(audit) == 1
    assert audit[0].confirmed is True
    assert audit[0].idempotency_key == key
    assert audit[0].account_id == account
    assert "risk_per_trade_pct" in audit[0].target
    assert audit[0].request["phrase"] == phrase
    assert CONFIRM_TOKEN not in str(audit[0].request)
    assert len(await api.audit("risk.config.save", account_id=account)) == 1
    replay = await _put_confirmed(api, account, LOOSE, phrase, key=key)
    assert replay.status_code == 200
    assert await _versions(api, account) == versions


async def test_first_version_looser_than_default_needs_confirmation(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    phrase = loosen_risk_phrase(await _name(api, account))
    refused = await _put(api, account, LOOSE)
    assert refused.status_code == 403
    saved = await _put_confirmed(api, account, LOOSE, phrase)
    assert saved.status_code == 200, saved.text
    assert (saved.json()["version"], saved.json()["loosening"]) == (1, True)
    version, loosening, audit_id = (await _versions(api, account))[0]
    assert (version, loosening) == (1, True)
    assert audit_id is not None


async def test_tightening_still_needs_no_confirmation_even_without_the_lock(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    lost = await api_factory(lock=FakeLockState(held=False))
    tightened = await _put(lost, account, {**BASE, "risk_per_trade_pct": "0.003"})
    assert tightened.status_code == 200, tightened.text
    assert tightened.json()["loosening"] is False
    phrase = loosen_risk_phrase(await _name(api, account))
    refused = await _put_confirmed(lost, account, LOOSE, phrase)
    assert refused.status_code == 503
    assert error_of(refused)["code"] == "INSTANCE_LOCK_LOST"
    assert await api.audit("risk.config.loosen", account_id=account) == []
    assert [row[0] for row in await _versions(api, account)] == [1, 2]


async def test_loosening_without_confirm_token_configured_is_503(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    app = make_app(settings=make_settings(confirm_token=None), sessions=sessions)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8000") as client:
        response = await client.put(
            f"/risk/accounts/{account}/config",
            headers={**AUTH, "Idempotency-Key": str(uuid.uuid4())},
            json=LOOSE,
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "CONFIRMATION_UNAVAILABLE"
    assert await _versions(api, account) == [(1, False, None)]


async def test_loosening_one_account_does_not_change_another(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    demo = await _account(engine, mode="demo")
    live = await _account(engine, mode="live")
    assert (await _put(api, demo, BASE)).status_code == 200
    assert (await _put(api, live, BASE)).status_code == 200
    saved = await _put_confirmed(api, live, LOOSE, loosen_risk_phrase(await _name(api, live)))
    assert saved.status_code == 200, saved.text
    assert await _versions(api, demo) == [(1, False, None)]
    assert [row[1] for row in await _versions(api, live)] == [False, True]
