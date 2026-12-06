"""`POST/GET /system/accounts` з БД (T6.1, частина 3, ТЗ §6.4, §16): акаунт створюється лише з `allowed_host_id` =
`HOST_ID` цього комп'ютера, змінити його через API не можна; ключів у відповідях немає."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest
from sqlalchemy import func, select

from app.exchange.models import ExchangeAccount
from app.risk.models import SystemState
from tests.api.dbapi import HOST, Api, error_of, free_key_set
from tests.api.fakes import FakeTrading
from tests.db.factories import make_account

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]


def _body(mode: str = "demo", **kw: Any) -> dict[str, Any]:
    return {"name": f"acc-{uuid.uuid4().hex[:10]}", "mode": mode, **kw}


async def _count(api: Api, name: str) -> int:
    async with api.engine.connect() as conn:
        return int(
            await conn.scalar(select(func.count()).select_from(ExchangeAccount).where(ExchangeAccount.name == name))
            or 0
        )


async def test_create_uses_this_host_and_mode_key_set(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    await free_key_set(engine, "testnet")
    body = _body("testnet")
    key = f"acc-{uuid.uuid4()}"
    response = await api.call("POST", "/system/accounts", key=key, json=body)
    assert response.status_code == 201, response.text
    created = response.json()
    assert (created["name"], created["mode"], created["exchange"]) == (body["name"], "testnet", "bybit")
    assert created["allowed_host_id"] == HOST
    assert created["env_key_set"] == "BYBIT_TESTNET"
    assert created["this_host"] is True
    assert created["key_check_result"] is None
    account_id = uuid.UUID(created["id"])
    async with api.engine.connect() as conn:
        row = (
            await conn.execute(
                select(
                    ExchangeAccount.allowed_host_id, ExchangeAccount.env_key_set, ExchangeAccount.key_check_result
                ).where(ExchangeAccount.id == account_id)
            )
        ).one()
        state = await conn.scalar(select(SystemState.risk_status).where(SystemState.account_id == account_id))
    assert tuple(row) == (HOST, "BYBIT_TESTNET", None)
    assert state == "NORMAL"
    audit = await api.audit("account.create", account_id=account_id)
    assert len(audit) == 1
    assert (audit[0].confirmed, audit[0].idempotency_key, audit[0].target) == (False, key, body["name"])


async def test_host_id_cannot_be_chosen_through_api(api_factory: Any) -> None:
    api: Api = await api_factory()
    body = _body("demo", allowed_host_id="zz")
    response = await api.call("POST", "/system/accounts", json=body)
    assert response.status_code == 422
    assert error_of(response)["code"] == "VALIDATION_ERROR"
    assert await _count(api, body["name"]) == 0


async def test_without_host_id_nothing_is_created(api_factory: Any) -> None:
    api: Api = await api_factory(host_id=None)
    body = _body("demo")
    response = await api.call("POST", "/system/accounts", json=body)
    assert response.status_code == 409
    assert error_of(response)["code"] == "HOST_ID_NOT_CONFIGURED"
    assert await _count(api, body["name"]) == 0
    assert await api.audit("account.create", target=body["name"]) == []


async def test_second_account_of_same_mode_is_refused_and_leaves_no_audit(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    await free_key_set(engine, "demo")
    first = _body("demo")
    assert (await api.call("POST", "/system/accounts", json=first)).status_code == 201
    second = _body("demo")
    response = await api.call("POST", "/system/accounts", json=second)
    assert response.status_code == 409
    assert error_of(response)["code"] == "ACCOUNT_EXISTS"
    assert await _count(api, second["name"]) == 0
    assert await api.audit("account.create", target=second["name"]) == []


async def test_duplicate_name_is_refused(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    await free_key_set(engine, "demo")
    first = _body("demo")
    assert (await api.call("POST", "/system/accounts", json=first)).status_code == 201
    await free_key_set(engine, "demo")
    response = await api.call("POST", "/system/accounts", json={**first, "mode": "demo"})
    assert response.status_code == 409
    assert error_of(response)["code"] == "ACCOUNT_EXISTS"
    assert await _count(api, first["name"]) == 1


async def test_retry_with_same_key_creates_one_account(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    await free_key_set(engine, "demo")
    body = _body("demo")
    key = f"acc-{uuid.uuid4()}"
    first = await api.call("POST", "/system/accounts", key=key, json=body)
    second = await api.call("POST", "/system/accounts", key=key, json=body)
    assert first.status_code == second.status_code == 201
    assert second.headers["Idempotency-Replayed"] == "true"
    assert second.json() == first.json()
    assert await _count(api, body["name"]) == 1


async def test_concurrent_creation_of_same_mode_yields_one_account(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    await free_key_set(engine, "live")
    bodies = [_body("live"), _body("live")]
    responses = await asyncio.gather(*(api.call("POST", "/system/accounts", json=body) for body in bodies))
    assert sorted(r.status_code for r in responses) == [201, 409]
    assert {error_of(r)["code"] for r in responses if r.status_code == 409} == {"ACCOUNT_EXISTS"}


async def test_list_shows_accounts_without_secrets(api_factory: Any, engine: Any) -> None:
    trading = FakeTrading()
    api: Api = await api_factory(trading=trading)
    async with engine.begin() as conn:
        mine = await make_account(conn, "demo", host_id=HOST)
        other = await make_account(conn, "testnet", host_id="zz")
    trading.assembled = frozenset({mine})
    response = await api.get("/system/accounts", params={"limit": 500})
    assert response.status_code == 200
    items = {item["id"]: item for item in response.json()["items"]}
    assert items[str(mine)]["this_host"] is True
    assert items[str(mine)]["assembled"] is True
    assert items[str(other)]["this_host"] is False
    assert items[str(other)]["assembled"] is False
    for item in items.values():
        assert "key_check_details" not in item
        assert "api_key" not in str(item).lower()


async def test_list_without_trading_process_reports_assembled_unknown(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory(trading=None)
    async with engine.begin() as conn:
        account = await make_account(conn, "demo", host_id=HOST)
    items = {i["id"]: i for i in (await api.get("/system/accounts", params={"limit": 500})).json()["items"]}
    assert items[str(account)]["assembled"] is None


async def test_list_filters_and_pages(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    async with engine.begin() as conn:
        ids = [await make_account(conn, "testnet", host_id=HOST) for _ in range(3)]
    seen: list[str] = []
    cursor: str | None = None
    for _ in range(500):
        params: dict[str, Any] = {"limit": 1, "mode": "testnet"}
        if cursor is not None:
            params["cursor"] = cursor
        page = (await api.get("/system/accounts", params=params)).json()
        assert len(page["items"]) == 1
        assert page["items"][0]["mode"] == "testnet"
        seen.append(page["items"][0]["id"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert len(seen) == len(set(seen))
    assert {str(i) for i in ids} <= set(seen)
    # Нові першими: останній створений іде раніше за перший.
    assert seen.index(str(ids[2])) < seen.index(str(ids[0]))
