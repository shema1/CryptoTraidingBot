"""Offline OpenAPI export (T6.4): no server, no `.env`, placeholder bearer stays out of the schema."""

from __future__ import annotations

import json
from typing import Any

import pytest

from app.api.schema_export import _INSTANCE_ID, _PLACEHOLDER_BEARER, _PLACEHOLDER_CONFIRM, dump_openapi, main


def test_dump_openapi_is_the_local_api_schema() -> None:
    schema = dump_openapi()
    assert schema["openapi"].startswith("3.")
    assert "/system/health" in schema["paths"]
    assert schema["components"]["securitySchemes"]["bearerAuth"] == {"type": "http", "scheme": "bearer"}


def test_dump_openapi_is_stable_and_has_no_placeholder_secrets() -> None:
    first = dump_openapi()
    second = dump_openapi()
    assert first == second
    raw = json.dumps(first)
    assert _PLACEHOLDER_BEARER not in raw
    assert _PLACEHOLDER_CONFIRM not in raw
    assert _INSTANCE_ID not in raw


def test_dump_openapi_ignores_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "not-loopback")
    monkeypatch.setenv("API_TOKEN", "short")
    monkeypatch.setenv("CONFIRM_TOKEN", "also-short")
    schema = dump_openapi()
    assert "/system/health" in schema["paths"]


def test_main_prints_one_json_document(capsys: pytest.CaptureFixture[str]) -> None:
    main()
    captured = capsys.readouterr()
    assert captured.err == ""
    payload: dict[str, Any] = json.loads(captured.out)
    assert payload["paths"]["/system/health"]["get"]["responses"]["200"]
