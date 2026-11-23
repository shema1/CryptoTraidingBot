"""Часові параметри PPM (`ProtectionPolicy`, ТЗ §9.2; T4.3) — без БД."""

from __future__ import annotations

import pytest

from app.protection.manager import ProtectionPolicy


def test_policy_validation() -> None:
    with pytest.raises(ValueError, match="deadline_read_ms"):
        ProtectionPolicy(timeout_ms=1_000, retry_ms=1_000, deadline_read_ms=1_000)
    with pytest.raises(ValueError, match="> 0"):
        ProtectionPolicy(timeout_ms=0, retry_ms=1_000)
    assert ProtectionPolicy(timeout_ms=5_000, retry_ms=5_000).deadline_read_ms == 1_000


def test_policy_from_settings() -> None:
    from app.core.config import Settings

    settings = Settings(_env_file=None, protection_timeout_s=7, protection_retry_s=2)  # type: ignore[call-arg]
    assert ProtectionPolicy.from_settings(settings) == ProtectionPolicy(timeout_ms=7_000, retry_ms=2_000)
