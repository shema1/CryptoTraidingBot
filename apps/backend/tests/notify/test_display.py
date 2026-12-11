"""Відображення часу й комп'ютера в сповіщеннях (T5.15). Пояс процесу — Київ (`conftest.local_tz`)."""

from __future__ import annotations

from datetime import UTC, timedelta, timezone

import pytest

from app.notify.display import is_epoch_ms_field, local_time, origin_label, utc_day

WINTER_MS = 1_767_225_600_000  # 2026-01-01 00:00:00 UTC
SUMMER_MS = 1_782_864_000_000  # 2026-07-01 00:00:00 UTC


def test_local_time_is_in_the_process_zone_with_offset() -> None:
    assert local_time(WINTER_MS) == "2026-01-01 02:00:00 EET (UTC+02:00)"


def test_local_time_follows_daylight_saving_on_that_date() -> None:
    assert local_time(SUMMER_MS) == "2026-07-01 03:00:00 EEST (UTC+03:00)"


def test_explicit_zone_without_name_shows_only_the_offset() -> None:
    assert local_time(WINTER_MS, timezone(timedelta(hours=-5))) == "2025-12-31 19:00:00 (UTC-05:00)"
    assert local_time(WINTER_MS, UTC) == "2026-01-01 00:00:00 UTC (UTC+00:00)"


def test_utc_day_is_a_date() -> None:
    assert utc_day(WINTER_MS) == "2026-01-01"


@pytest.mark.parametrize(
    ("name", "value", "expected"),
    [
        ("from_ms", WINTER_MS, True),
        ("down_ms", 900_000, False),  # тривалість
        ("lock_wait_ms", 60_000, False),
        ("from_ms", "1767225600000", False),  # не int
        ("from_ms", True, False),
        ("count", WINTER_MS, False),  # назва не `*_ms`
    ],
)
def test_epoch_field_detection(name: str, value: object, expected: bool) -> None:
    assert is_epoch_ms_field(name, value) is expected


def test_origin_label_names_host_id_and_hostname() -> None:
    assert origin_label("u1", "Mykola1") == "u1 · Mykola1"
    assert origin_label("w1", "desktop.local") == "w1 · desktop"


def test_origin_label_strips_unsafe_characters_and_falls_back_to_host_id() -> None:
    assert origin_label("u1", "<b>pc</b>\n") == "u1 · bpcb"
    assert origin_label("u1", "") == "u1"
    assert origin_label("u1", "u1") == "u1"
    assert len(origin_label("u1", "x" * 500)) <= len("u1 · ") + 40


def test_origin_label_survives_hostname_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken() -> str:
        raise OSError("no hostname")

    monkeypatch.setattr("app.notify.display.socket.gethostname", broken)
    assert origin_label("u1") == "u1"
