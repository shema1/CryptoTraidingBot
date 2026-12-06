"""Група `/risk` з БД (T6.1, частина 3, ТЗ §8.1, §16): конфіг акаунта, `PUT` лише посилення, статус."""

from __future__ import annotations

import asyncio
import uuid
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import func, insert, select, update

from app.risk.models import EmergencyRun, EquitySnapshot, RiskConfig, SystemState
from tests.api.dbapi import HOST, Api, error_of
from tests.db.factories import make_account

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

BASE: dict[str, Any] = {"max_notional_per_symbol_usd": "50000", "min_equity_usd": "100"}


async def _account(engine: Any, mode: str = "demo") -> uuid.UUID:
    async with engine.begin() as conn:
        return await make_account(conn, mode, host_id=HOST)


async def _versions(api: Api, account: uuid.UUID) -> list[Any]:
    async with api.engine.connect() as conn:
        return list(
            (
                await conn.execute(
                    select(RiskConfig.version, RiskConfig.loosening, RiskConfig.confirmed_audit_id)
                    .where(RiskConfig.account_id == account)
                    .order_by(RiskConfig.version)
                )
            ).all()
        )


async def _put(api: Api, account: uuid.UUID, body: dict[str, Any], key: str | None = None) -> Any:
    return await api.call("PUT", f"/risk/accounts/{account}/config", key=key, json=body)


async def test_first_version_within_defaults_is_saved_without_confirmation(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    key = f"risk-{uuid.uuid4()}"
    response = await _put(api, account, {**BASE, "risk_per_trade_pct": "0.004"}, key)
    assert response.status_code == 200, response.text
    saved = response.json()
    assert (saved["version"], saved["changed"], saved["loosening"]) == (1, True, False)
    assert saved["limits"]["risk_per_trade_pct"] == "0.004"
    assert saved["limits"]["max_open_positions"] == 3
    assert saved["limits"]["max_funding_rate_abs"] is None
    assert await _versions(api, account) == [(1, False, None)]
    audit = await api.audit("risk.config.save", account_id=account)
    assert len(audit) == 1
    assert (audit[0].confirmed, audit[0].idempotency_key, audit[0].target) == (False, key, "1")
    read = (await api.get(f"/risk/accounts/{account}/config")).json()
    assert read["version"] == 1
    assert read["limits"] == saved["limits"]
    assert read["created_at_ms"] > 0


async def test_tightening_makes_new_version(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    response = await _put(api, account, {**BASE, "risk_per_trade_pct": "0.003", "cooldown_bars": 12, "max_leverage": 2})
    assert response.status_code == 200, response.text
    assert (response.json()["version"], response.json()["changed"]) == (2, True)
    assert await _versions(api, account) == [(1, False, None), (2, False, None)]
    assert (await api.get(f"/risk/accounts/{account}/config")).json()["limits"]["max_leverage"] == "2"


@pytest.mark.parametrize(
    ("changes", "fields"),
    [
        ({"risk_per_trade_pct": "0.006"}, ["risk_per_trade_pct"]),
        ({"max_leverage": "4"}, ["max_leverage"]),
        ({"cooldown_bars": 4}, ["cooldown_bars"]),
        ({"min_equity_usd": "50"}, ["min_equity_usd"]),
        ({"max_funding_rate_abs": None}, []),
        ({"risk_per_trade_pct": "0.001", "max_trades_per_day": 20}, ["max_trades_per_day"]),
    ],
    ids=["risk-up", "leverage-up", "cooldown-down", "min-equity-down", "funding-same", "mixed-tight-and-loose"],
)
async def test_loosening_is_refused_without_confirmation(
    api_factory: Any, engine: Any, changes: dict[str, Any], fields: list[str]
) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (
        await _put(api, account, {**BASE, "risk_per_trade_pct": "0.004", "max_funding_rate_abs": None})
    ).status_code == 200
    audits_before = len(await api.audit("risk.config.save", account_id=account))
    response = await _put(api, account, {**BASE, "risk_per_trade_pct": "0.004", **changes})
    if not fields:
        # Не послаблення (значення те саме): без змін.
        assert response.status_code == 200
        assert response.json()["changed"] is False
        return
    assert response.status_code == 403, response.text
    error = error_of(response)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["reason"] == "risk_loosening_unconfirmed"
    assert error["details"]["loosened_fields"] == fields
    assert await _versions(api, account) == [(1, False, None)]
    assert len(await api.audit("risk.config.save", account_id=account)) == audits_before


async def test_removing_funding_limit_is_loosening(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, {**BASE, "max_funding_rate_abs": "0.001"})).status_code == 200
    response = await _put(api, account, {**BASE, "max_funding_rate_abs": None})
    assert response.status_code == 403
    assert error_of(response)["details"]["loosened_fields"] == ["max_funding_rate_abs"]


async def test_first_version_looser_than_default_is_refused(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    response = await _put(api, account, {**BASE, "risk_per_trade_pct": "0.01"})
    assert response.status_code == 403
    assert error_of(response)["details"]["loosened_fields"] == ["risk_per_trade_pct"]
    assert await _versions(api, account) == []
    assert (await api.get(f"/risk/accounts/{account}/config")).status_code == 404


async def test_identical_limits_do_not_create_a_version(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    response = await _put(api, account, BASE)
    assert response.status_code == 200
    assert (response.json()["version"], response.json()["changed"]) == (1, False)
    assert await _versions(api, account) == [(1, False, None)]
    assert len(await api.audit("risk.config.save", account_id=account)) == 1


async def test_concurrent_tightening_never_loosens_and_never_duplicates_versions(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    first, second = await asyncio.gather(
        _put(api, account, {**BASE, "risk_per_trade_pct": "0.004"}),
        _put(api, account, {**BASE, "risk_per_trade_pct": "0.003"}),
    )
    assert {first.status_code, second.status_code} <= {200, 403, 409}
    assert 200 in (first.status_code, second.status_code)
    versions = await _versions(api, account)
    assert [v.version for v in versions] == list(range(1, len(versions) + 1))
    assert not any(v.loosening for v in versions)
    for response in (first, second):
        if response.status_code == 409:
            assert error_of(response)["code"] == "COMMAND_REFUSED"
            assert error_of(response)["details"]["reason"] == "risk_config_conflict"


async def test_accounts_are_independent(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    demo, live = await _account(engine, "demo"), await _account(engine, "live")
    assert (await _put(api, demo, {**BASE, "risk_per_trade_pct": "0.001"})).status_code == 200
    assert (await _put(api, live, BASE)).json()["version"] == 1
    assert (await api.get(f"/risk/accounts/{live}/config")).json()["limits"]["risk_per_trade_pct"] == "0.005"


async def test_unknown_account_and_missing_config(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    ghost = uuid.uuid4()
    for response in (
        await _put(api, ghost, BASE),
        await api.get(f"/risk/accounts/{ghost}/config"),
        await api.get(f"/risk/accounts/{ghost}/status"),
    ):
        assert response.status_code == 404
        assert error_of(response)["code"] == "ACCOUNT_NOT_FOUND"
    account = await _account(engine)
    response = await api.get(f"/risk/accounts/{account}/config")
    assert response.status_code == 404
    assert error_of(response)["code"] == "RISK_CONFIG_NOT_FOUND"


async def test_status_of_fresh_account(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    response = await api.get(f"/risk/accounts/{account}/status")
    assert response.status_code == 200, response.text
    status = response.json()
    assert status["account_id"] == str(account)
    assert (status["risk_status"], status["emergency_stop"], status["config_version"], status["equity"]) == (
        "NORMAL",
        None,
        None,
        None,
    )
    assert status["last_reconcile_at_ms"] is None


async def test_status_with_equity_config_and_emergency_run(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    async with engine.begin() as conn:
        await conn.execute(
            insert(EquitySnapshot).values(
                account_id=account,
                ts_ms=1_000,
                equity=Decimal("900"),
                wallet_balance=Decimal("880"),
                unrealized_pnl=Decimal("20"),
                peak_equity=Decimal("1000"),
                day_start_equity=Decimal("950"),
            )
        )
        await conn.execute(
            insert(EquitySnapshot).values(
                account_id=account,
                ts_ms=2_000,
                equity=Decimal("1100"),
                wallet_balance=Decimal("1100"),
                unrealized_pnl=Decimal("0"),
                peak_equity=Decimal("1100"),
                day_start_equity=Decimal("1000"),
            )
        )
        run = (
            await conn.execute(insert(EmergencyRun).values(account_id=account, trigger="UI").returning(EmergencyRun.id))
        ).scalar_one()
        await conn.execute(
            update(SystemState)
            .where(SystemState.account_id == account)
            .values(emergency_run_id=run, last_reconcile_at_ms=5)
        )
    status = (await api.get(f"/risk/accounts/{account}/status")).json()
    assert status["config_version"] == 1
    assert status["last_reconcile_at_ms"] == 5
    assert status["emergency_stop"]["run_id"] == str(run)
    assert (status["emergency_stop"]["status"], status["emergency_stop"]["trigger"]) == ("RUNNING", "UI")
    equity = status["equity"]
    # Береться останній знімок.
    assert equity["ts_ms"] == 2_000
    assert equity["equity"] == "1100"
    assert Decimal(equity["drawdown_pct"]) == 0
    assert Decimal(equity["day_pnl_pct"]) == Decimal("0.1")


async def test_status_derives_drawdown_and_day_result(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    async with engine.begin() as conn:
        await conn.execute(
            insert(EquitySnapshot).values(
                account_id=account,
                ts_ms=1_000,
                equity=Decimal("900"),
                wallet_balance=Decimal("880"),
                unrealized_pnl=Decimal("20"),
                peak_equity=Decimal("1000"),
                day_start_equity=Decimal("950"),
            )
        )
    equity = (await api.get(f"/risk/accounts/{account}/status")).json()["equity"]
    assert Decimal(equity["drawdown_pct"]) == Decimal("0.1")
    assert abs(Decimal(equity["day_pnl_pct"]) - Decimal("-0.052632")) < Decimal("0.000001")
    assert isinstance(equity["drawdown_pct"], str)


async def test_status_list_contains_every_account(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    first, second = await _account(engine, "demo"), await _account(engine, "testnet")
    response = await api.get("/risk/status")
    assert response.status_code == 200
    ids = {item["account_id"] for item in response.json()["accounts"]}
    assert {str(first), str(second)} <= ids


async def test_risk_config_writes_are_only_through_the_service_function(api_factory: Any, engine: Any) -> None:
    """Версії лише додаються: старі рядки не змінюються (append-only тригер БД) — API не обходить його."""
    api: Api = await api_factory()
    account = await _account(engine)
    await _put(api, account, BASE)
    await _put(api, account, {**BASE, "risk_per_trade_pct": "0.004"})
    async with engine.connect() as conn:
        count = await conn.scalar(select(func.count()).select_from(RiskConfig).where(RiskConfig.account_id == account))
    assert count == 2
