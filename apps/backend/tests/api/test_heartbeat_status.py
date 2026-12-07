"""`GET /system/heartbeat` (ТЗ §12, T6.7): час останнього доставленого ping і чинні причини пропуску."""

from __future__ import annotations

from fastapi.testclient import TestClient

from tests.api.fakes import AUTH, FakeTrading, make_app


class _View:
    def __init__(self, at: int | None) -> None:
        self.last_delivered_at_ms = at


def test_disabled_without_a_runtime_is_unknown() -> None:
    with TestClient(make_app(), base_url="http://127.0.0.1:8000") as client:
        response = client.get("/system/heartbeat", headers=AUTH)
    assert response.status_code == 200
    assert response.json() == {"enabled": False, "last_delivered_at_ms": None, "problems": None}
    assert "url" not in response.text


def test_reports_the_last_delivery_and_current_problems() -> None:
    trading = FakeTrading()
    trading.problems = ("bot_stalled:x", "reconcile_stalled:y")
    app = make_app(trading=trading, heartbeat=_View(1_700_000_000_000))
    with TestClient(app, base_url="http://127.0.0.1:8000") as client:
        body = client.get("/system/heartbeat", headers=AUTH).json()
    assert body == {
        "enabled": True,
        "last_delivered_at_ms": 1_700_000_000_000,
        "problems": ["bot_stalled:x", "reconcile_stalled:y"],
    }


def test_an_empty_probe_means_the_loop_is_alive() -> None:
    app = make_app(trading=FakeTrading(), heartbeat=_View(None))
    with TestClient(app, base_url="http://127.0.0.1:8000") as client:
        body = client.get("/system/heartbeat", headers=AUTH).json()
    assert body["enabled"] is True
    assert body["last_delivered_at_ms"] is None
    assert body["problems"] == []


def test_a_failing_probe_hides_the_exception_text() -> None:
    trading = FakeTrading()
    trading.liveness_error = RuntimeError("secret-host.example")
    app = make_app(trading=trading, heartbeat=_View(5))
    with TestClient(app, base_url="http://127.0.0.1:8000") as client:
        response = client.get("/system/heartbeat", headers=AUTH)
    assert response.status_code == 200
    assert response.json()["problems"] == ["liveness_check_failed:RuntimeError"]
    assert "secret-host" not in response.text
