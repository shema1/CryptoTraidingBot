"""Offline OpenAPI export for the web type generator (T6.4).

`python -m app.api.schema_export` prints `create_app(ctx).openapi()` as JSON.
It does not start a server, does not read `.env`, and does not use the process
token. A placeholder bearer exists only so `create_app` accepts the context;
that value is not part of the schema.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from typing import Any

from pydantic import SecretStr
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource

from app.api.app import create_app
from app.api.audit import AuditWriter
from app.api.context import ApiContext
from app.api.idempotency import IdempotencyRecord, StoredResponse
from app.core.config import Settings
from app.exchange.accounts import AccountKeyStatus

# Placeholders satisfy Settings validators. They are not credentials and must not appear in the schema.
_PLACEHOLDER_BEARER = "schema-export-bearer.0123456789ABCdef~"
_PLACEHOLDER_CONFIRM = "schema-export-confirm.9876543210FEDcba~"
_INSTANCE_ID = "schema-export"


class _OfflineSettings(Settings):
    """Defaults plus explicit init values. Environment and `.env` are not sources."""

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        del settings_cls, env_settings, dotenv_settings, file_secret_settings
        return (init_settings,)


class _HeldLock:
    @property
    def held(self) -> bool:
        return True

    def ensure_held(self) -> None:
        return None


class _UnusedStore:
    """Satisfies `IdempotencyStore`. Schema export never serves a request."""

    async def begin(self, record: IdempotencyRecord) -> IdempotencyRecord | None:
        del record
        raise RuntimeError("schema export does not serve HTTP")

    async def complete(self, key: str, owner: str, response: StoredResponse, *, now_ms: int) -> bool:
        del key, owner, response, now_ms
        raise RuntimeError("schema export does not serve HTTP")

    async def fail(self, key: str, owner: str, *, now_ms: int) -> bool:
        del key, owner, now_ms
        raise RuntimeError("schema export does not serve HTTP")


async def _db_ok() -> None:
    return None


async def _no_keys() -> Sequence[AccountKeyStatus]:
    return ()


def schema_context() -> ApiContext:
    """Context whose OpenAPI document does not depend on this machine's `.env`."""
    # `_env_file=None` stops pydantic-settings from opening `.env` while it builds sources,
    # even though `settings_customise_sources` then drops the dotenv source.
    settings = _OfflineSettings(
        _env_file=None,
        api_token=SecretStr(_PLACEHOLDER_BEARER),
        confirm_token=SecretStr(_PLACEHOLDER_CONFIRM),
    )
    return ApiContext(
        settings=settings,
        lock=_HeldLock(),
        db_ping=_db_ok,
        idempotency=_UnusedStore(),
        audit=AuditWriter.from_settings(settings),
        key_statuses=_no_keys,
        instance_id=_INSTANCE_ID,
    )


def dump_openapi() -> dict[str, Any]:
    """OpenAPI document of the local API, built without a server."""
    return create_app(schema_context()).openapi()


def main() -> None:
    sys.stdout.write(json.dumps(dump_openapi(), ensure_ascii=False, separators=(",", ":")))
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
