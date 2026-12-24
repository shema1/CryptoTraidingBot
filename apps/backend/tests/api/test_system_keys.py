"""`GET /system/keys` — статус перевірки ключів без самих ключів (ТЗ §14, §16, T3.6).

Стан ключів — підставний читач (`FakeKeyStatuses`); логіка допуску (`key_statuses`) перевіряється на БД у
`tests/exchange/test_accounts.py`.
"""

from __future__ import annotations

import uuid

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from app.api import system
from app.exchange.accounts import AccountKeyStatus, TradingBlock
from app.exchange.key_check import key_fingerprint
from tests.api.fakes import AUTH, BASE_URL, FakeKeyStatuses, make_app, make_settings

KEY = "AAkeyForSystemKeysTest1"
SECRET = "AAsecretForSystemKeysTest0123456789"  # noqa: S105 — вигаданий рядок


def _status(**overrides: object) -> AccountKeyStatus:
    values: dict[str, object] = {
        "account_id": uuid.UUID("00000000-0000-4000-8000-000000000001"),
        "name": "demo-main",
        "mode": "demo",
        "allowed_host_id": "mc",
        "key_check_result": "OK",
        "key_check_at_ms": 1_700_000_000_000,
        "reason": "ok",
        "warnings": ("no_ip_whitelist",),
        "unverifiable_confirmed": False,
        "block": None,
    }
    values.update(overrides)
    return AccountKeyStatus(**values)  # type: ignore[arg-type]


def _client(reader: FakeKeyStatuses, **settings: object) -> TestClient:
    app = make_app(
        settings=make_settings(
            host_id="mc",
            bybit_demo_api_key=SecretStr(KEY),
            bybit_demo_api_secret=SecretStr(SECRET),
            **settings,
        ),
        key_statuses=reader,
    )
    return TestClient(app, base_url=BASE_URL, raise_server_exceptions=False)


def test_keys_returns_result_time_and_block_per_account() -> None:
    reader = FakeKeyStatuses(
        statuses=[
            _status(),
            _status(
                account_id=uuid.UUID("00000000-0000-4000-8000-000000000002"),
                name="live-main",
                mode="live",
                key_check_result="WITHDRAW_ENABLED",
                reason="withdraw_permission",
                warnings=(),
                block=TradingBlock.KEY_CHECK,
            ),
            _status(
                account_id=uuid.UUID("00000000-0000-4000-8000-000000000003"),
                name="pc-testnet",
                mode="testnet",
                allowed_host_id="pc",
                key_check_result=None,
                key_check_at_ms=None,
                reason=None,
                warnings=(),
                block=TradingBlock.HOST_ID_MISMATCH,
            ),
        ]
    )
    with _client(reader) as client:
        response = client.get("/system/keys", headers=AUTH)
    assert response.status_code == 200
    body = response.json()
    assert body["host_id"] == "mc"
    assert body["accounts"] == [
        {
            "account_id": "00000000-0000-4000-8000-000000000001",
            "name": "demo-main",
            "mode": "demo",
            "allowed_host_id": "mc",
            "key_check_result": "OK",
            "key_check_at_ms": 1_700_000_000_000,
            "reason": "ok",
            "warnings": ["no_ip_whitelist"],
            "unverifiable_confirmed": False,
            "trading_block": None,
        },
        {
            "account_id": "00000000-0000-4000-8000-000000000002",
            "name": "live-main",
            "mode": "live",
            "allowed_host_id": "mc",
            "key_check_result": "WITHDRAW_ENABLED",
            "key_check_at_ms": 1_700_000_000_000,
            "reason": "withdraw_permission",
            "warnings": [],
            "unverifiable_confirmed": False,
            "trading_block": "KEY_CHECK",
        },
        {
            "account_id": "00000000-0000-4000-8000-000000000003",
            "name": "pc-testnet",
            "mode": "testnet",
            "allowed_host_id": "pc",
            "key_check_result": None,
            "key_check_at_ms": None,
            "reason": None,
            "warnings": [],
            "unverifiable_confirmed": False,
            "trading_block": "HOST_ID_MISMATCH",
        },
    ]
    assert reader.calls == 1


def test_keys_response_never_contains_key_secret_or_fingerprint() -> None:
    reader = FakeKeyStatuses(statuses=[_status()])
    with _client(reader) as client:
        response = client.get("/system/keys", headers=AUTH)
    assert response.status_code == 200
    for value in (KEY, SECRET, key_fingerprint(SecretStr(KEY))):
        assert value not in response.text


def test_keys_requires_token() -> None:
    reader = FakeKeyStatuses(statuses=[_status()])
    with _client(reader) as client:
        response = client.get("/system/keys")
    assert response.status_code == 401
    assert reader.calls == 0


def test_keys_read_failure_is_500_without_details() -> None:
    reader = FakeKeyStatuses(error=RuntimeError(f"postgresql://user:{SECRET}@127.0.0.1/db"))
    with _client(reader) as client:
        response = client.get("/system/keys", headers=AUTH)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "INTERNAL_ERROR"
    assert SECRET not in response.text


def test_unknown_stored_result_is_shown_as_check_failed_and_stays_blocked() -> None:
    reader = FakeKeyStatuses(statuses=[_status(key_check_result="SOMETHING_NEW", block=TradingBlock.KEY_CHECK)])
    with _client(reader) as client:
        account = client.get("/system/keys", headers=AUTH).json()["accounts"][0]
    assert account["key_check_result"] == "CHECK_FAILED"
    assert account["trading_block"] == "KEY_CHECK"


def test_missing_trade_permission_is_shown_with_the_missing_names() -> None:
    reader = FakeKeyStatuses(
        statuses=[
            _status(
                key_check_result="TRADE_PERMISSION_MISSING",
                reason="missing_trade_permission:ContractTrade.Position",
                warnings=("unknown_permission:FiatP2P.FiatP2POrder",),
                block=TradingBlock.KEY_CHECK,
            )
        ]
    )
    with _client(reader) as client:
        account = client.get("/system/keys", headers=AUTH).json()["accounts"][0]
    assert account["key_check_result"] == "TRADE_PERMISSION_MISSING"
    assert account["reason"] == "missing_trade_permission:ContractTrade.Position"
    assert account["warnings"] == ["unknown_permission:FiatP2P.FiatP2POrder"]
    assert account["trading_block"] == "KEY_CHECK"


def test_keys_is_in_openapi_without_idempotency_header() -> None:
    with _client(FakeKeyStatuses()) as client:
        schema = client.get("/openapi.json", headers=AUTH).json()
    operation = schema["paths"]["/system/keys"]["get"]
    assert all(p.get("name") != "Idempotency-Key" for p in operation.get("parameters", []))
    assert "KeysResponse" in schema["components"]["schemas"]


def test_hung_database_is_503_not_a_hanging_request(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(system, "KEYS_DB_TIMEOUT_MS", 10)
    with _client(FakeKeyStatuses(hang=True)) as client:
        response = client.get("/system/keys", headers=AUTH)
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"
