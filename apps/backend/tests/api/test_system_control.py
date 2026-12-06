"""`POST /system/accounts/{id}/reconcile` і `/system/alerts` (T6.1, частина 1): порт торгового процесу, центр."""

from __future__ import annotations

import uuid

import pytest
from fastapi.testclient import TestClient

from app.notify.center import ActiveAlert
from tests.api.fakes import AUTH, BASE_URL, FakeAlerts, FakeLockState, FakeTrading, MemoryIdempotencyStore, make_app

ACCOUNT = uuid.UUID("11111111-1111-4111-8111-111111111111")
OTHER = uuid.UUID("22222222-2222-4222-8222-222222222222")
KEY = "0123456789abcdef-reconcile-1"


def _client(**kwargs: object) -> tuple[TestClient, MemoryIdempotencyStore]:
    store = MemoryIdempotencyStore()
    app = make_app(store=store, **kwargs)  # type: ignore[arg-type]
    return TestClient(app, base_url=BASE_URL, raise_server_exceptions=False), store


def _post(client: TestClient, path: str, key: str = KEY) -> object:
    return client.post(path, headers={**AUTH, "Idempotency-Key": key})


def _alert(alert_id: str = "a1", *, acknowledged: bool = False) -> ActiveAlert:
    return ActiveAlert(alert_id, "key:1", "текст", acknowledged, 2, 3)


class TestReconcileRequest:
    def test_triggers_reconcile_of_assembled_account(self) -> None:
        trading = FakeTrading(assembled=frozenset({ACCOUNT}))
        client, _ = _client(trading=trading)
        response = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        assert response.status_code == 202  # type: ignore[attr-defined]
        assert response.json() == {"account_id": str(ACCOUNT), "requested": True}  # type: ignore[attr-defined]
        assert trading.requests == [(ACCOUNT, "api_request")]

    def test_retry_with_same_key_does_not_trigger_again(self) -> None:
        trading = FakeTrading(assembled=frozenset({ACCOUNT}))
        client, _ = _client(trading=trading)
        first = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        second = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        assert first.status_code == second.status_code == 202  # type: ignore[attr-defined]
        assert second.headers["Idempotency-Replayed"] == "true"  # type: ignore[attr-defined]
        assert len(trading.requests) == 1

    def test_account_not_assembled_by_this_process(self) -> None:
        trading = FakeTrading(assembled=frozenset({OTHER}))
        client, _ = _client(trading=trading)
        response = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        assert response.status_code == 409  # type: ignore[attr-defined]
        assert response.json()["error"]["code"] == "ACCOUNT_NOT_ASSEMBLED"  # type: ignore[attr-defined]
        assert trading.requests == []

    def test_no_trading_process_is_503(self) -> None:
        client, _ = _client()
        response = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        assert response.status_code == 503  # type: ignore[attr-defined]
        assert response.json()["error"]["code"] == "TRADING_UNAVAILABLE"  # type: ignore[attr-defined]

    def test_invalid_account_id_is_validation_error(self) -> None:
        client, _ = _client(trading=FakeTrading())
        response = _post(client, "/system/accounts/not-a-uuid/reconcile")
        assert response.status_code == 422  # type: ignore[attr-defined]
        assert response.json()["error"]["code"] == "VALIDATION_ERROR"  # type: ignore[attr-defined]

    def test_requires_token_and_idempotency_key(self) -> None:
        trading = FakeTrading(assembled=frozenset({ACCOUNT}))
        client, _ = _client(trading=trading)
        no_token = client.post(f"/system/accounts/{ACCOUNT}/reconcile", headers={"Idempotency-Key": KEY})
        no_key = client.post(f"/system/accounts/{ACCOUNT}/reconcile", headers=AUTH)
        assert no_token.status_code == 401
        assert no_key.status_code == 400
        assert trading.requests == []

    def test_trigger_failure_is_500_and_not_replayed(self) -> None:
        trading = FakeTrading(assembled=frozenset({ACCOUNT}), error=RuntimeError("boom"))
        client, _ = _client(trading=trading)
        first = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        again = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        assert first.status_code == 500  # type: ignore[attr-defined]
        assert again.status_code == 409  # type: ignore[attr-defined]
        assert again.json()["error"]["code"] == "IDEMPOTENCY_RESULT_UNKNOWN"  # type: ignore[attr-defined]

    def test_works_when_lock_is_lost(self) -> None:
        # Звірка лише зменшує ризик (блокує входи до підтвердження), тож `require_instance_lock` не потрібен.
        trading = FakeTrading(assembled=frozenset({ACCOUNT}))
        client, _ = _client(trading=trading, lock=FakeLockState(held=False))
        response = _post(client, f"/system/accounts/{ACCOUNT}/reconcile")
        assert response.status_code == 202  # type: ignore[attr-defined]


class TestAlerts:
    def test_lists_active_critical(self) -> None:
        client, _ = _client(alerts=FakeAlerts([_alert("a1"), _alert("a2", acknowledged=True)]))
        response = client.get("/system/alerts", headers=AUTH)
        assert response.status_code == 200
        assert response.json() == {
            "alerts": [
                {
                    "alert_id": "a1",
                    "key": "key:1",
                    "text": "текст",
                    "acknowledged": False,
                    "deliveries": 2,
                    "occurrences": 3,
                },
                {
                    "alert_id": "a2",
                    "key": "key:1",
                    "text": "текст",
                    "acknowledged": True,
                    "deliveries": 2,
                    "occurrences": 3,
                },
            ]
        }

    def test_empty_list(self) -> None:
        client, _ = _client(alerts=FakeAlerts())
        assert client.get("/system/alerts", headers=AUTH).json() == {"alerts": []}

    def test_without_center_is_503(self) -> None:
        client, _ = _client()
        response = client.get("/system/alerts", headers=AUTH)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "ALERTS_UNAVAILABLE"

    def test_acknowledge_stops_repeats(self) -> None:
        alerts = FakeAlerts([_alert("a1")])
        client, _ = _client(alerts=alerts)
        response = _post(client, "/system/alerts/a1/ack")
        assert response.status_code == 200  # type: ignore[attr-defined]
        assert response.json() == {"alert_id": "a1", "acknowledged": True}  # type: ignore[attr-defined]
        assert alerts.alerts[0].acknowledged is True

    def test_unknown_alert_is_404(self) -> None:
        client, _ = _client(alerts=FakeAlerts([_alert("a1")]))
        response = _post(client, "/system/alerts/missing/ack")
        assert response.status_code == 404  # type: ignore[attr-defined]
        assert response.json()["error"]["code"] == "ALERT_NOT_FOUND"  # type: ignore[attr-defined]

    def test_acknowledge_without_center_is_503(self) -> None:
        client, _ = _client()
        response = _post(client, "/system/alerts/a1/ack")
        assert response.status_code == 503  # type: ignore[attr-defined]
        assert response.json()["error"]["code"] == "ALERTS_UNAVAILABLE"  # type: ignore[attr-defined]

    @pytest.mark.parametrize("alert_id", ["a" * 129, "a b", "a/b"])
    def test_malformed_alert_id_never_reaches_center(self, alert_id: str) -> None:
        alerts = FakeAlerts([_alert("a1")])
        client, _ = _client(alerts=alerts)
        response = _post(client, f"/system/alerts/{alert_id.replace(' ', '%20')}/ack")
        assert response.status_code in (404, 422)  # type: ignore[attr-defined]
        assert alerts.alerts[0].acknowledged is False

    def test_acknowledge_requires_idempotency_key(self) -> None:
        alerts = FakeAlerts([_alert("a1")])
        client, _ = _client(alerts=alerts)
        assert client.post("/system/alerts/a1/ack", headers=AUTH).status_code == 400
        assert alerts.alerts[0].acknowledged is False
