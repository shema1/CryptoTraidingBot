"""Передстартова перевірка (`app.jobs.preflight`): чисті функції, звіт і відсутність значень секретів у виводі."""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, Field, SecretStr, ValidationError

from app.api.freshness import DataDelayItem, DataDelayResponse
from app.core.config import Settings
from app.jobs.preflight import (
    Check,
    _candle_check,
    _live_secret_checks,
    _settings_checks,
    env_names,
    exit_code,
    format_report,
    parse_git_counts,
    parse_node_version,
    parse_pmset_sleep,
    parse_revisions,
    settings_errors,
)


def test_node_version_parses_major_and_minor() -> None:
    assert parse_node_version("v26.15.1\n") == (26, 15)
    assert parse_node_version("20.19.0") == (20, 19)
    assert parse_node_version("не node") is None


def test_revisions_skip_alembic_log_lines() -> None:
    output = (
        "INFO  [alembic.runtime.migration] Context impl PostgresqlImpl.\n"
        "INFO  [alembic.runtime.migration] Will assume transactional DDL.\n"
        "0024_funding_interval (head)\n"
    )
    assert parse_revisions(output) == {"0024_funding_interval"}
    assert parse_revisions("") == set()


def test_revisions_accept_current_without_head_marker() -> None:
    assert parse_revisions("0023_app_role\n0024_funding_interval (head)\n") == {
        "0023_app_role",
        "0024_funding_interval",
    }


def test_pmset_sleep_reads_sleep_line_not_displaysleep() -> None:
    output = " displaysleep 10 (sleep prevented by caffeinate)\n sleep 0 (sleep prevented by caffeinate)\n"
    assert parse_pmset_sleep(output) == 0
    assert parse_pmset_sleep(" displaysleep 10\n") is None
    assert parse_pmset_sleep(" sleep 15\n") == 15


def test_env_names_return_names_only() -> None:
    text = "# коментар\nPOSTGRES_PASSWORD=supersecret\n  API_TOKEN = tok\nlower=1\n"
    assert env_names(text) == {"POSTGRES_PASSWORD", "API_TOKEN"}


def test_git_counts_parse_behind_and_ahead() -> None:
    assert parse_git_counts("0\t1\n") == (0, 1)
    assert parse_git_counts("3 0") == (3, 0)
    assert parse_git_counts("fatal: bad revision") is None


def test_exit_code_fails_only_on_fail() -> None:
    assert exit_code([Check("a", "ok"), Check("b", "warn"), Check("c", "info")]) == 0
    assert exit_code([Check("a", "ok"), Check("b", "fail", "x")]) == 1
    assert exit_code([]) == 0


def test_report_says_not_ready_when_fail_present() -> None:
    report = format_report("dev", [Check("міграції", "fail", "не на головній версії")])
    assert "Не готово" in report
    assert "Можна продовжувати" not in report
    assert "Не перевіряє" in report


def test_report_says_can_continue_with_warnings_only() -> None:
    report = format_report("run", [Check("диск", "ok"), Check("Telegram", "warn", "не задано")])
    assert "Можна продовжувати" in report
    assert "попереджень 1" in report


class _Model(BaseModel):
    postgres_port: Annotated[int, Field(ge=1, le=65535)]
    api_token: SecretStr


def test_settings_errors_hide_input_values() -> None:
    marker = "VALUE-MARKER-123"
    try:
        _Model.model_validate({"postgres_port": marker, "api_token": "ok"})
    except ValidationError as exc:
        checks = settings_errors(exc)
    else:  # pragma: no cover — перевірка має впасти з помилкою
        raise AssertionError("очікувалась помилка валідації")
    report = format_report("dev", checks)
    assert marker not in report
    assert "postgres_port" in report
    assert all(check.status == "fail" for check in checks)


def test_candle_check_reports_missing_and_stale_series() -> None:
    now = 10 * 3_600_000
    missing = DataDelayResponse(
        as_of_ms=now,
        items=[DataDelayItem(symbol="BTC/USDT:USDT", timeframe="1h", last_open_time_ms=None, delay_ms=None)],
    )
    assert _candle_check(missing).status == "warn"
    assert "BTC/USDT:USDT" in _candle_check(missing).detail

    stale = DataDelayResponse(
        as_of_ms=now,
        items=[DataDelayItem(symbol="ETH/USDT:USDT", timeframe="1h", last_open_time_ms=0, delay_ms=5 * 3_600_000)],
    )
    assert _candle_check(stale).status == "warn"

    fresh = DataDelayResponse(
        as_of_ms=now,
        items=[DataDelayItem(symbol="ETH/USDT:USDT", timeframe="1h", last_open_time_ms=0, delay_ms=0)],
    )
    assert _candle_check(fresh).status == "ok"


def test_missing_required_settings_are_named_without_values() -> None:
    marker = "db-value-marker"
    partial = Settings.model_construct(
        api_token=None,
        host_id="m4",
        postgres_password=SecretStr(marker),
        postgres_readonly_password=None,
        postgres_app_password=None,
    )
    check = _settings_checks(partial, "dev")[0]
    assert check.status == "fail"
    assert check.detail == "не задано: API_TOKEN, POSTGRES_READONLY_PASSWORD, POSTGRES_APP_PASSWORD"

    full = Settings.model_construct(
        api_token=SecretStr("tok"),
        host_id="m4",
        postgres_password=SecretStr(marker),
        postgres_readonly_password=SecretStr(marker),
        postgres_app_password=SecretStr(marker),
    )
    check = _settings_checks(full, "dev")[0]
    assert check.status == "ok"
    assert marker not in check.detail

    no_owner = full.model_copy(update={"postgres_password": None})
    assert _settings_checks(no_owner, "dev")[0].detail == "не задано: POSTGRES_PASSWORD"


def test_live_secrets_require_separate_confirm_token() -> None:
    same = Settings.model_construct(
        confirm_token=SecretStr("abc"),
        api_token=SecretStr("abc"),
        bybit_live_api_key=SecretStr("k"),
        bybit_live_api_secret=SecretStr("s"),
    )
    checks = _live_secret_checks(same)
    assert checks[0].status == "fail"
    assert checks[1].status == "ok"

    missing = Settings.model_construct(confirm_token=None, api_token=SecretStr("abc"))
    checks = _live_secret_checks(missing)
    assert checks[0].status == "fail"
    assert checks[1].status == "fail"
