"""Групи `/risk`, `/system/accounts`, `/data`, `/models`, `/jobs` (T6.1, частина 3) без БД: захист команд,
валідація тіл, OpenAPI. Поведінка з БД — `test_*_db.py`."""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest
from fastapi.testclient import TestClient

from tests.api.fakes import AUTH, BASE_URL, FakeLockState, FakeTrading, make_app

ID = uuid.UUID("44444444-4444-4444-8444-444444444444")
KEY = "0123456789abcdef-groups-0001"
LIMITS = {"max_notional_per_symbol_usd": "50000", "min_equity_usd": "100"}

MUTATIONS = [
    ("POST", "/system/accounts"),
    ("PUT", f"/risk/accounts/{ID}/config"),
    ("POST", "/data/backfill"),
    ("POST", f"/jobs/{ID}/cancel"),
    ("POST", f"/jobs/{ID}/restart"),
]


def _client() -> TestClient:
    return TestClient(make_app(trading=FakeTrading()), base_url=BASE_URL, raise_server_exceptions=False)


class TestMutationsRequireIdempotencyKey:
    @pytest.mark.parametrize(("method", "path"), MUTATIONS, ids=[f"{m} {p}" for m, p in MUTATIONS])
    def test_without_key_is_400(self, method: str, path: str) -> None:
        with _client() as client:
            assert client.request(method, path, headers=AUTH).status_code == 400


class TestRiskBody:
    @pytest.mark.parametrize(
        "body",
        [
            {},
            {"min_equity_usd": "100"},
            {**LIMITS, "extra": 1},
            {**LIMITS, "risk_per_trade_pct": "0.05"},
            {**LIMITS, "risk_per_trade_pct": "0"},
            {**LIMITS, "risk_per_trade_pct": 0.004},
            {**LIMITS, "max_open_positions": 2.5},
            {**LIMITS, "max_leverage": "NaN"},
            {**LIMITS, "max_funding_rate_abs": "1"},
            {**LIMITS, "min_liq_distance_sl_multiple": "1"},
            {**LIMITS, "max_slippage_bps": "1E-99999999"},
            {**LIMITS, "max_notional_per_symbol_usd": "1E+99999999"},
            {**LIMITS, "min_equity_usd": "1" + "0" * 40},
        ],
        ids=[
            "empty",
            "missing-notional",
            "extra-field",
            "risk-above-2pct",
            "risk-zero",
            "float-rejected",
            "fractional-int",
            "nan",
            "funding-not-below-1",
            "liq-multiple-not-above-1",
            "tiny-exponent",
            "huge-exponent",
            "too-many-digits",
        ],
    )
    def test_invalid_body_is_422_before_the_database(self, body: dict[str, Any]) -> None:
        with _client() as client:
            response = client.put(f"/risk/accounts/{ID}/config", headers={**AUTH, "Idempotency-Key": KEY}, json=body)
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "VALIDATION_ERROR"


class TestAccountBody:
    @pytest.mark.parametrize(
        "body",
        [
            {},
            {"name": "x"},
            {"mode": "demo"},
            {"name": "", "mode": "demo"},
            {"name": "x" * 65, "mode": "demo"},
            {"name": "x", "mode": "paper"},
            {"name": "x", "mode": "demo", "allowed_host_id": "ab"},
            {"name": "x", "mode": "demo", "env_key_set": "BYBIT_LIVE"},
        ],
        ids=[
            "empty",
            "no-mode",
            "no-name",
            "empty-name",
            "long-name",
            "bad-mode",
            "host-id-forbidden",
            "key-set-forbidden",
        ],
    )
    def test_invalid_body_is_422(self, body: dict[str, Any]) -> None:
        with _client() as client:
            response = client.post("/system/accounts", headers={**AUTH, "Idempotency-Key": KEY}, json=body)
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "VALIDATION_ERROR"


class TestQueryValidation:
    @pytest.mark.parametrize(
        "path",
        [
            "/data/gaps?limit=0",
            "/data/gaps?limit=501",
            "/data/gaps?state=maybe",
            "/data/gaps?source=nope",
            "/data/gaps?symbol=BTCUSDT",
            "/data/gaps?timeframe=x",
            "/models?status=NOPE",
            "/models?trade_symbol=BTCUSDT",
            "/jobs?status=NOPE",
            "/jobs?kind=Bad-Kind",
            "/system/accounts?mode=paper",
            f"/jobs/{ID}x",
        ],
    )
    def test_bad_query_is_422(self, path: str) -> None:
        with _client() as client:
            response = client.get(path, headers=AUTH)
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "VALIDATION_ERROR"


class TestUnavailable:
    def test_account_creation_checks_nothing_without_database(self) -> None:
        with _client() as client:
            response = client.post(
                "/system/accounts", headers={**AUTH, "Idempotency-Key": KEY}, json={"name": "a", "mode": "demo"}
            )
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"

    def test_emergency_stop_without_database_is_unavailable(self) -> None:
        """Запуск і вихід є (T6.2 3/4); без БД — 503, а не «маршруту немає»."""
        paths = (
            "/system/emergency-stop",
            f"/system/accounts/{ID}/emergency-stop",
            f"/system/accounts/{ID}/emergency-stop/release",
            "/system/emergency-stop/release",
            f"/risk/accounts/{ID}/halt/release",
            f"/risk/accounts/{ID}/anchors/reset",
        )
        with _client() as client:
            for index, path in enumerate(paths):
                response = client.post(path, headers={**AUTH, "Idempotency-Key": f"{KEY}-{index}"})
                assert response.status_code == 503, path
                assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"
            missing = client.post(f"/risk/accounts/{ID}/loosen", headers={**AUTH, "Idempotency-Key": f"{KEY}-missing"})
        assert missing.status_code in (404, 405)


class TestOpenApi:
    def _schema(self) -> dict[str, Any]:
        return make_app(trading=FakeTrading()).openapi()

    def test_routes_are_documented(self) -> None:
        paths = self._schema()["paths"]
        expected = {
            ("/system/accounts", "post"),
            ("/system/accounts", "get"),
            ("/risk/accounts/{account_id}/config", "get"),
            ("/risk/accounts/{account_id}/config", "put"),
            ("/risk/accounts/{account_id}/status", "get"),
            ("/risk/status", "get"),
            ("/data/gaps", "get"),
            ("/data/backfill", "post"),
            ("/models", "get"),
            ("/models/{model_version}", "get"),
            ("/models/{model_version}/approve", "post"),
            ("/models/trials/{trial_id}/invalidate", "post"),
            ("/jobs", "get"),
            ("/jobs/{job_id}", "get"),
            ("/jobs/{job_id}/cancel", "post"),
            ("/jobs/{job_id}/restart", "post"),
        }
        assert {(p, m) for p, ops in paths.items() for m in ops} >= expected

    def test_money_and_ratio_fields_are_strings(self) -> None:
        schemas = self._schema()["components"]["schemas"]
        for name, fields in {
            "RiskLimitsOut": ("risk_per_trade_pct", "max_leverage", "max_notional_per_symbol_usd", "min_equity_usd"),
            "EquityOut": ("equity", "wallet_balance", "unrealized_pnl", "peak_equity", "day_start_equity"),
            "JobOut": ("progress",),
        }.items():
            properties = schemas[name]["properties"]
            for field in fields:
                rendered = json.dumps(properties[field])
                assert '"number"' not in rendered, (name, field, rendered)
                assert '"string"' in rendered, (name, field, rendered)

    def test_risk_body_documents_default_and_range_for_field_help(self) -> None:
        schemas = self._schema()["components"]["schemas"]
        properties = schemas["RiskLimitsIn"]["properties"]
        assert properties["max_open_positions"]["default"] == 3
        assert properties["max_open_positions"]["minimum"] == 1
        assert properties["max_open_positions"]["maximum"] == 100
        assert "default" not in properties["max_notional_per_symbol_usd"]
        assert "max_notional_per_symbol_usd" in schemas["RiskLimitsIn"]["required"]


def test_lock_is_not_required_for_risk_tightening_and_job_actions() -> None:
    """Ці дії лише зменшують ризик чи не торкаються торгівлі: втрата lock їх не блокує (на відміну від start)."""
    app = make_app(lock=FakeLockState(held=False), trading=FakeTrading())
    with TestClient(app, base_url=BASE_URL, raise_server_exceptions=False) as client:
        response = client.post(f"/jobs/{ID}/cancel", headers={**AUTH, "Idempotency-Key": KEY})
    # Без БД відповідь 503 DATABASE_UNAVAILABLE, а не INSTANCE_LOCK_LOST.
    assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"
