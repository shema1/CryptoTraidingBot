"""Конфіг `Settings`: консервативні defaults, валідація, секрети як `SecretStr` (ТЗ §14, T0.3)."""

from __future__ import annotations

import ast
import os
from pathlib import Path
from typing import Annotated

import pytest
from pydantic import BaseModel, Field, SecretBytes, SecretStr, ValidationError

from app.api.confirm import MAX_CONFIRM_TOKEN_LEN
from app.core.config import CONFIRM_TOKEN_MAX_LEN, REPO_ROOT, Settings

DB_PASSWORD = "db-Pa55word-for-tests"
RO_PASSWORD = "ro-Pa55word-for-tests"


@pytest.fixture(autouse=True)
def _no_postgres_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Defaults перевіряються без `POSTGRES_*` оточення: `scripts/test_backend.sh` чи профіль shell їх експортують."""
    for name in [key for key in os.environ if key.upper().startswith("POSTGRES_")]:
        monkeypatch.delenv(name)


def _settings(**kwargs: object) -> Settings:
    return Settings(_env_file=None, **kwargs)  # type: ignore[arg-type]


def test_defaults() -> None:
    settings = _settings()
    assert settings.log_level == "INFO"
    assert settings.log_dir == REPO_ROOT / "logs"
    assert settings.log_max_bytes == 50 * 1024 * 1024
    assert settings.log_backup_count == 10
    assert settings.log_console is True
    assert settings.postgres_password is None
    assert settings.postgres_app_password is None
    assert settings.lock_wait_s == 60


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("log_max_bytes", 0),
        ("log_max_bytes", 1024 * 1024 - 1),
        ("log_max_bytes", 1024 * 1024 * 1024 + 1),
        ("log_backup_count", 0),
        ("log_backup_count", 101),
        ("log_level", "TRACE"),
        ("lock_wait_s", -1),
        ("lock_wait_s", 601),
    ],
)
def test_out_of_range_values_are_rejected(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        _settings(**{field: value})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("log_max_bytes", 1024 * 1024),
        ("log_max_bytes", 1024 * 1024 * 1024),
        ("log_backup_count", 1),
        ("log_backup_count", 100),
        ("lock_wait_s", 0),
        ("lock_wait_s", 600),
    ],
)
def test_boundary_values_are_accepted(field: str, value: int) -> None:
    assert getattr(_settings(**{field: value}), field) == value


def test_values_are_read_from_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("LOG_DIR", str(tmp_path))
    monkeypatch.setenv("LOG_MAX_BYTES", str(2 * 1024 * 1024))
    monkeypatch.setenv("LOG_BACKUP_COUNT", "3")
    monkeypatch.setenv("LOG_CONSOLE", "false")
    settings = _settings()
    assert settings.log_dir == tmp_path
    assert settings.log_max_bytes == 2 * 1024 * 1024
    assert settings.log_backup_count == 3
    assert settings.log_console is False


def test_relative_log_dir_is_resolved_from_repo_root(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOG_DIR", "var/logs")
    assert _settings().log_dir == REPO_ROOT / "var" / "logs"


def test_settings_are_immutable() -> None:
    settings = _settings()
    with pytest.raises(ValidationError):
        settings.log_level = "DEBUG"  # type: ignore[misc]  # перевіряємо саме заборону


def test_secret_values_returns_only_set_secrets() -> None:
    assert _settings().secret_values() == []
    settings = _settings(postgres_password=SecretStr(DB_PASSWORD), postgres_readonly_password=SecretStr(RO_PASSWORD))
    assert sorted(settings.secret_values()) == sorted([DB_PASSWORD, RO_PASSWORD])


def test_testnet_key_is_a_secret_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ключ Testnet для contract-набору (T3.2): `SecretStr`, не видно в `repr`/дампі, маскер логів знає значення."""
    key, secret = "TESTNETkey0123456789", "TESTNETsecret0123456789abcdef"
    monkeypatch.setenv("BYBIT_TESTNET_API_KEY", key)
    monkeypatch.setenv("BYBIT_TESTNET_API_SECRET", secret)
    settings = _settings()
    assert type(settings.bybit_testnet_api_key) is SecretStr
    assert type(settings.bybit_testnet_api_secret) is SecretStr
    assert sorted(settings.secret_values()) == sorted([key, secret])
    for text in (repr(settings), str(settings), settings.model_dump_json()):
        assert key not in text
        assert secret not in text


def test_secrets_are_hidden_in_repr_str_and_dump() -> None:
    settings = _settings(postgres_password=SecretStr(DB_PASSWORD))
    assert DB_PASSWORD not in repr(settings)
    assert DB_PASSWORD not in str(settings)
    assert DB_PASSWORD not in settings.model_dump_json()


class _Keys(BaseModel):
    api_key: SecretStr
    api_secret: SecretStr


class _NestedSettings(Settings):
    keys: _Keys | None = None
    blobs: list[SecretStr] = Field(default_factory=list)
    by_name: dict[str, SecretStr] = Field(default_factory=dict)
    raw: SecretBytes | None = None


def test_secret_values_walks_nested_models_and_collections() -> None:
    settings = _NestedSettings(  # type: ignore[call-arg]
        _env_file=None,
        keys=_Keys(api_key=SecretStr("nested-key-111"), api_secret=SecretStr("nested-secret-222")),
        blobs=[SecretStr("list-secret-333")],
        by_name={"a": SecretStr("dict-secret-444")},
        raw=SecretBytes(b"bytes-secret-555"),
    )
    assert sorted(settings.secret_values()) == sorted(
        ["nested-key-111", "nested-secret-222", "list-secret-333", "dict-secret-444", "bytes-secret-555"]
    )


class _StrictSecretSettings(Settings):
    token: Annotated[SecretStr, Field(min_length=40)] | None = None


def test_validation_error_does_not_echo_input(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOKEN", "short-real-secret-ABC")
    with pytest.raises(ValidationError) as info:
        _StrictSecretSettings(_env_file=None)  # type: ignore[call-arg]
    assert "short-real-secret-ABC" not in str(info.value)
    assert "short-real-secret-ABC" not in repr(info.value)


# --- База даних (T0.4) ---


@pytest.mark.parametrize("host", ["10.0.0.5", "db.example.com", "0.0.0.0", ""])  # noqa: S104 — перевіряємо відмову
def test_postgres_host_must_be_loopback(host: str) -> None:
    with pytest.raises(ValidationError):
        _settings(postgres_host=host)


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "::1"])
def test_postgres_loopback_hosts_are_accepted(host: str) -> None:
    assert _settings(postgres_host=host).postgres_host == host


@pytest.mark.parametrize("port", [0, 65536])
def test_postgres_port_bounds(port: int) -> None:
    with pytest.raises(ValidationError):
        _settings(postgres_port=port)


def test_database_url_main_and_test() -> None:
    settings = _settings(postgres_app_password=DB_PASSWORD, postgres_db="ctb", postgres_port=5433)
    main = settings.database_url()
    test = settings.database_url(test=True)
    assert (main.drivername, main.host, main.port, main.database) == ("postgresql+asyncpg", "127.0.0.1", 5433, "ctb")
    assert test.database == "ctb_test"
    assert main.password == DB_PASSWORD


def test_database_url_hides_password() -> None:
    settings = _settings(postgres_app_password=DB_PASSWORD, postgres_password=DB_PASSWORD)
    for url in (settings.database_url(), settings.owner_database_url()):
        assert DB_PASSWORD not in repr(url)
        assert DB_PASSWORD not in str(url)


def test_database_url_requires_password() -> None:
    with pytest.raises(ValueError, match="POSTGRES_APP_PASSWORD"):
        _settings().database_url()
    with pytest.raises(ValueError, match="POSTGRES_PASSWORD"):
        _settings().owner_database_url()


# --- Роль застосунку й власник БД (T0.14, рішення 0069) ---


def test_the_app_never_connects_as_the_owner() -> None:
    owner_secret = "owner-" + DB_PASSWORD
    settings = _settings(postgres_user="ctb", postgres_password=owner_secret, postgres_app_password=DB_PASSWORD)
    app, owner = settings.database_url(), settings.owner_database_url(test=True)
    assert (app.username, app.password) == ("ctb_app", DB_PASSWORD)
    assert (owner.username, owner.password, owner.database) == ("ctb", owner_secret, "ctb_test")


def test_a_missing_app_password_has_no_fallback_to_the_owner() -> None:
    with pytest.raises(ValueError, match="POSTGRES_APP_PASSWORD"):
        _settings(postgres_password=DB_PASSWORD).database_url()


def test_the_owner_may_not_be_the_app_role() -> None:
    with pytest.raises(ValidationError, match="ctb_app"):
        _settings(postgres_user="ctb_app")


def test_only_migrations_and_backups_use_the_owner() -> None:
    """Будь-який інший виклик повернув би застосунку права на `DISABLE TRIGGER`."""
    backend = REPO_ROOT / "apps" / "backend"
    names = {"owner_database_url", "postgres_password", "postgres_user"}
    users = {
        path.relative_to(backend).as_posix()
        for path in [*(backend / "app").rglob("*.py"), backend / "migrations" / "env.py"]
        if any(
            isinstance(node, ast.Attribute) and node.attr in names
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        )
    }
    assert users == {"app/core/config.py", "app/jobs/backup.py", "migrations/env.py"}


# ---------------------------------------------------------------- локальний API (T0.7)

API_TOKEN = "t0k3n-for-config-tests_0123456789-ABC"  # 37 символів token68


def test_api_defaults_are_conservative() -> None:
    settings = _settings()
    assert settings.api_port == 8000
    assert settings.api_token is None  # без токена торговий процес не стартує (app/__main__.py)
    assert settings.api_allowed_origins == ("http://127.0.0.1:5173",)


def test_api_bind_host_is_loopback_constant() -> None:
    from app.core.config import API_BIND_HOST

    assert API_BIND_HOST == "127.0.0.1"
    assert "api_host" not in Settings.model_fields


@pytest.mark.parametrize("port", [0, 80, 1023, 65536])
def test_api_port_bounds(port: int) -> None:
    with pytest.raises(ValidationError):
        _settings(api_port=port)


@pytest.mark.parametrize("port", [1024, 65535])
def test_api_port_boundaries_are_accepted(port: int) -> None:
    assert _settings(api_port=port).api_port == port


def test_api_token_is_secret_and_masked_in_logs() -> None:
    settings = _settings(api_token=API_TOKEN)
    assert isinstance(settings.api_token, SecretStr)
    assert API_TOKEN not in repr(settings)
    assert API_TOKEN in settings.secret_values()


@pytest.mark.parametrize(
    "token",
    [
        "x" * 31,  # коротший за API_TOKEN_MIN_LEN
        "token with spaces 0123456789abcdef",
        'token"quote0123456789abcdefghijklmn',
        "токен-кирилицею-0123456789abcdefghij",
        "=" + "a" * 40,  # token68: «=» лише в кінці
        "a" * 32,  # рев'ю T0.7: довжина є, ентропії немає
        "12" * 20,
        "abcdefghi" * 4,  # 9 різних символів
    ],
)
def test_weak_or_malformed_api_token_is_rejected_without_echo(token: str) -> None:
    with pytest.raises(ValidationError) as exc:
        _settings(api_token=token)
    assert token not in str(exc.value)
    assert "API_TOKEN" in str(exc.value)


@pytest.mark.parametrize("token", ["Az09._~+/-" * 4 + "==", API_TOKEN])
def test_valid_api_tokens_are_accepted(token: str) -> None:
    settings = _settings(api_token=token)
    assert settings.api_token is not None
    assert settings.api_token.get_secret_value() == token


# ---------------------------------------------------------------- токен підтвердження (T6.2, рішення 0054)

CONFIRM_TOKEN = "c0nf1rm-for-config-tests_9876543210-XYZ"


def test_confirm_token_is_optional_secret_and_masked() -> None:
    assert _settings().confirm_token is None  # без нього небезпечні дії відповідають 503
    settings = _settings(api_token=API_TOKEN, confirm_token=CONFIRM_TOKEN)
    assert isinstance(settings.confirm_token, SecretStr)
    assert CONFIRM_TOKEN not in repr(settings)
    assert CONFIRM_TOKEN in settings.secret_values()


@pytest.mark.parametrize("token", ["x" * 31, "a" * 40, "token with spaces 0123456789abcdef", "=" + "b" * 40])
def test_weak_confirm_token_is_rejected_without_echo(token: str) -> None:
    with pytest.raises(ValidationError) as exc:
        _settings(confirm_token=token)
    assert token not in str(exc.value)
    assert "CONFIRM_TOKEN" in str(exc.value)


def test_confirm_token_longer_than_the_header_limit_is_rejected() -> None:
    """Рев'ю T6.2: довший токен не пройшов би межу заголовка `X-Confirm-Token` — кожне підтвердження давало б 422."""
    longest = (CONFIRM_TOKEN * 20)[:CONFIRM_TOKEN_MAX_LEN]
    assert _settings(confirm_token=longest).confirm_token is not None
    too_long = longest + "Q"
    with pytest.raises(ValidationError) as exc:
        _settings(confirm_token=too_long)
    assert too_long not in str(exc.value)
    assert "CONFIRM_TOKEN" in str(exc.value)
    assert CONFIRM_TOKEN_MAX_LEN == MAX_CONFIRM_TOKEN_LEN == 512


def test_confirm_token_must_differ_from_api_token() -> None:
    with pytest.raises(ValidationError) as exc:
        _settings(api_token=API_TOKEN, confirm_token=API_TOKEN)
    assert API_TOKEN not in str(exc.value)
    assert "CONFIRM_TOKEN" in str(exc.value)


def test_api_origins_from_environment_are_split_normalized_and_deduplicated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_ALLOWED_ORIGINS", " http://LOCALHOST:5173 ,http://127.0.0.1:4173,http://localhost:5173, ")
    assert Settings(_env_file=None).api_allowed_origins == ("http://localhost:5173", "http://127.0.0.1:4173")


def test_empty_api_origins_variable_means_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_ALLOWED_ORIGINS", "")
    assert Settings(_env_file=None).api_allowed_origins == ("http://127.0.0.1:5173",)


def test_api_origins_may_be_empty_list(monkeypatch: pytest.MonkeyPatch) -> None:
    # Порожній allowlist: браузер не може звертатися до API (лише curl/скрипти без Origin).
    monkeypatch.setenv("API_ALLOWED_ORIGINS", " , ")
    assert Settings(_env_file=None).api_allowed_origins == ()


@pytest.mark.parametrize(
    "origin",
    [
        "*",
        "null",
        "http://evil.com:80",
        "http://evil.com",
        "http://192.168.1.10:5173",
        "http://0.0.0.0:5173",
        "http://127.0.0.1",  # без порту
        "http://127.0.0.1:5173/",  # зі шляхом
        "http://127.0.0.1:5173/app",
        "http://127.0.0.1:05173",
        "http://127.0.0.1:0",
        "http://127.0.0.1:70000",
        "ftp://127.0.0.1:21",
        "http://user@127.0.0.1:5173",
        "http://127.0.0.1.nip.io:5173",
        "http://[::1]",
    ],
)
def test_non_loopback_or_malformed_origin_is_rejected(origin: str) -> None:
    with pytest.raises(ValidationError, match="API_ALLOWED_ORIGINS"):
        _settings(api_allowed_origins=(origin,))


@pytest.mark.parametrize(
    "origin", ["http://127.0.0.1:5173", "http://localhost:4173", "https://localhost:8443", "http://[::1]:5173"]
)
def test_loopback_origins_are_accepted(origin: str) -> None:
    assert _settings(api_allowed_origins=(origin,)).api_allowed_origins == (origin,)


def test_rate_limit_shares_default_to_the_spec() -> None:
    settings = _settings()
    assert (
        settings.rate_limit_share_trading_pct,
        settings.rate_limit_share_worker_pct,
        settings.rate_limit_share_collector_pct,
    ) == (50, 30, 20)


def test_rate_limit_shares_must_sum_to_100() -> None:
    with pytest.raises(ValidationError, match="100"):
        _settings(
            rate_limit_share_trading_pct=40,
            rate_limit_share_worker_pct=40,
            rate_limit_share_collector_pct=40,
        )


def test_rate_limit_shares_are_read_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RATE_LIMIT_SHARE_TRADING_PCT", "40")
    monkeypatch.setenv("RATE_LIMIT_SHARE_WORKER_PCT", "40")
    monkeypatch.setenv("RATE_LIMIT_SHARE_COLLECTOR_PCT", "20")
    assert _settings().rate_limit_share_trading_pct == 40


def test_rate_limit_role_is_not_a_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    # `.env` спільний для торгового процесу, воркера й колектора — роль задає точка входу процесу.
    monkeypatch.setenv("RATE_LIMIT_ROLE", "collector")
    assert "rate_limit_role" not in Settings.model_fields
    assert not hasattr(_settings(), "rate_limit_role")


_FIVE = (
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
    "SOL/USDT:USDT",
    "XRP/USDT:USDT",
    "BNB/USDT:USDT",
)


def test_market_data_defaults_match_the_spec() -> None:
    from app.core.config import DEFAULT_BACKFILL_START_MS, DEFAULT_RESEARCH_SYMBOLS, DEFAULT_TRADING_SYMBOL

    settings = _settings()
    assert settings.trading_symbol == DEFAULT_TRADING_SYMBOL == "BTC/USDT:USDT"
    assert settings.research_symbols == DEFAULT_RESEARCH_SYMBOLS
    assert len(settings.research_symbols) == 8
    assert settings.backfill_start_ms == DEFAULT_BACKFILL_START_MS == 1_577_836_800_000
    assert settings.backfill_interval_s == 600


def test_research_symbols_are_read_from_a_comma_separated_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RESEARCH_SYMBOLS", "BTC/USDT:USDT, ETH/USDT:USDT, SOL/USDT:USDT, XRP/USDT:USDT, BNB/USDT:USDT")
    monkeypatch.setenv("TRADING_SYMBOL", "ETH/USDT:USDT")
    settings = _settings()
    assert settings.research_symbols == _FIVE
    assert settings.trading_symbol == "ETH/USDT:USDT"


def test_empty_research_symbols_variable_means_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RESEARCH_SYMBOLS", "")
    monkeypatch.setenv("BACKFILL_START_MS", "")
    assert _settings().research_symbols[0] == "BTC/USDT:USDT"
    assert _settings().backfill_start_ms == 1_577_836_800_000


@pytest.mark.parametrize(
    "value",
    [
        _FIVE[:4],
        (*_FIVE, "DOGE/USDT:USDT", "ADA/USDT:USDT", "LTC/USDT:USDT", "LINK/USDT:USDT"),
        ("BTC/USDT:USDT", "BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT", "XRP/USDT:USDT"),
        ("btc/usdt:usdt", "ETH/USDT:USDT", "SOL/USDT:USDT", "XRP/USDT:USDT", "BNB/USDT:USDT"),
        ("BTCUSDT", "ETH/USDT:USDT", "SOL/USDT:USDT", "XRP/USDT:USDT", "BNB/USDT:USDT"),
    ],
)
def test_research_symbols_outside_the_fixed_list_rules_are_rejected(value: tuple[str, ...]) -> None:
    with pytest.raises(ValidationError, match="RESEARCH_SYMBOLS"):
        _settings(research_symbols=value)


@pytest.mark.parametrize("symbol", ["btc/usdt:usdt", "BTCUSDT", "BTC/USDT", ""])
def test_trading_symbol_must_be_canonical(symbol: str) -> None:
    with pytest.raises(ValidationError, match="TRADING_SYMBOL"):
        _settings(trading_symbol=symbol)


def test_backfill_start_must_be_aligned_to_one_hour() -> None:
    with pytest.raises(ValidationError, match="BACKFILL_START_MS"):
        _settings(backfill_start_ms=1_577_836_800_000 + 1)


@pytest.mark.parametrize("seconds", [59, 86_401])
def test_backfill_interval_bounds(seconds: int) -> None:
    with pytest.raises(ValidationError):
        _settings(backfill_interval_s=seconds)


@pytest.mark.parametrize("seconds", [60, 86_400])
def test_backfill_interval_boundaries_are_accepted(seconds: int) -> None:
    assert _settings(backfill_interval_s=seconds).backfill_interval_s == seconds


# --- recvWindow приватних запитів Bybit (ТЗ §4.3, T1.6) ---


def test_recv_window_defaults_to_the_bybit_default_and_covers_the_drift_limit() -> None:
    from app.core.clock import CLOCK_DRIFT_LIMIT_MS
    from app.core.config import DEFAULT_RECV_WINDOW_MS, RECV_WINDOW_MAX_MS, RECV_WINDOW_MIN_MS

    assert _settings().recv_window_ms == DEFAULT_RECV_WINDOW_MS == 5_000
    # Годинник може відставати від біржі до ліміту розбіжності, і ще треба час на передачу запиту.
    assert RECV_WINDOW_MIN_MS == 2 * CLOCK_DRIFT_LIMIT_MS
    assert RECV_WINDOW_MIN_MS <= DEFAULT_RECV_WINDOW_MS <= RECV_WINDOW_MAX_MS == 10_000


@pytest.mark.parametrize("value", [1_999, 10_001, 0, -5_000])
def test_recv_window_bounds(value: int) -> None:
    with pytest.raises(ValidationError):
        _settings(recv_window_ms=value)


@pytest.mark.parametrize("value", [2_000, 10_000])
def test_recv_window_boundaries_are_accepted(value: int) -> None:
    assert _settings(recv_window_ms=value).recv_window_ms == value


def test_empty_recv_window_variable_means_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RECV_WINDOW_MS", "")
    assert _settings().recv_window_ms == 5_000


def test_unknown_escalation_default_and_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    """ТЗ §7.2 крок 6: 60 с за замовчуванням; межі 30 … 600 (рішення 0028)."""
    assert _settings().unknown_escalation_s == 60
    for value in (30, 600):
        assert _settings(unknown_escalation_s=value).unknown_escalation_s == value
    for value in (29, 601, 0, -60):
        with pytest.raises(ValidationError):
            _settings(unknown_escalation_s=value)
    monkeypatch.setenv("UNKNOWN_ESCALATION_S", "")
    assert _settings().unknown_escalation_s == 60


# --- Приватний WebSocket (ТЗ §11.2, T3.5) ---


def test_ws_stale_default_follows_the_spec() -> None:
    from app.core.config import DEFAULT_WS_STALE_S, WS_STALE_MAX_S, WS_STALE_MIN_S
    from app.exchange.bybit_private_ws import DEFAULT_WS_STALE_MS, WS_STALE_MAX_MS, WS_STALE_MIN_MS

    assert _settings().ws_stale_s == DEFAULT_WS_STALE_S == 30
    assert (WS_STALE_MIN_S, WS_STALE_MAX_S) == (10, 120)
    # Адаптер бере ті самі числа, у мс.
    assert (DEFAULT_WS_STALE_MS, WS_STALE_MIN_MS, WS_STALE_MAX_MS) == (30_000, 10_000, 120_000)


@pytest.mark.parametrize("value", [9, 121, 0, -30])
def test_ws_stale_bounds(value: int) -> None:
    with pytest.raises(ValidationError):
        _settings(ws_stale_s=value)


@pytest.mark.parametrize("value", [10, 120])
def test_ws_stale_boundaries_are_accepted(value: int) -> None:
    assert _settings(ws_stale_s=value).ws_stale_s == value


# --- Цикл бота: тайм-аут входу (ТЗ §7.1, b2 §6 і §14, T5.2) ---


def test_entry_timeout_default_and_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    """Рішення власника 2026-11-27: 30 с за замовчуванням, межі 5 … 60."""
    from app.core.config import DEFAULT_ENTRY_TIMEOUT_S, ENTRY_TIMEOUT_MAX_S, ENTRY_TIMEOUT_MIN_S

    assert _settings().entry_timeout_s == DEFAULT_ENTRY_TIMEOUT_S == 30
    assert (ENTRY_TIMEOUT_MIN_S, ENTRY_TIMEOUT_MAX_S) == (5, 60)
    for value in (5, 60):
        assert _settings(entry_timeout_s=value).entry_timeout_s == value
    for value in (4, 61, 0, -30):
        with pytest.raises(ValidationError):
            _settings(entry_timeout_s=value)
    monkeypatch.setenv("ENTRY_TIMEOUT_S", "")
    assert _settings().entry_timeout_s == 30


# --- Position Protection Manager (ТЗ §9.2, §9.4, T4.3; документ блоку Б1, розділ 9) ---


def test_protection_defaults_follow_the_spec_and_block_document() -> None:
    from app.core.config import (
        DEFAULT_PROTECTION_RETRY_S,
        DEFAULT_PROTECTION_TIMEOUT_S,
        PROTECTION_RETRY_MAX_S,
        PROTECTION_RETRY_MIN_S,
        PROTECTION_TIMEOUT_MAX_S,
        PROTECTION_TIMEOUT_MIN_S,
    )

    settings = _settings()
    # ТЗ §9.2: за замовчуванням 5 с; `protection_retry_s` — власник, 2026-11-18.
    assert settings.protection_timeout_s == DEFAULT_PROTECTION_TIMEOUT_S == 5
    assert settings.protection_retry_s == DEFAULT_PROTECTION_RETRY_S == 5
    assert (PROTECTION_TIMEOUT_MIN_S, PROTECTION_TIMEOUT_MAX_S) == (3, 30)
    assert (PROTECTION_RETRY_MIN_S, PROTECTION_RETRY_MAX_S) == (1, 60)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("protection_timeout_s", 2),
        ("protection_timeout_s", 31),
        ("protection_timeout_s", 0),
        ("protection_timeout_s", -5),
        ("protection_retry_s", 0),
        ("protection_retry_s", 61),
        ("protection_retry_s", -1),
    ],
)
def test_protection_bounds(field: str, value: int) -> None:
    with pytest.raises(ValidationError):
        _settings(**{field: value})


@pytest.mark.parametrize(
    ("field", "value"),
    [("protection_timeout_s", 3), ("protection_timeout_s", 30), ("protection_retry_s", 1), ("protection_retry_s", 60)],
)
def test_protection_boundaries_are_accepted(field: str, value: int) -> None:
    assert getattr(_settings(**{field: value}), field) == value


# --- Emergency Stop (ТЗ §10.3–§10.4, T4.6; документ блоку Б1, розділ 9) ---


def test_emergency_defaults_follow_the_block_document_and_the_owner() -> None:
    from decimal import Decimal

    from app.core.config import (
        DEFAULT_EMERGENCY_ALERT_INTERVAL_S,
        DEFAULT_EMERGENCY_IOC_SLIPPAGE_PCT,
        DEFAULT_EMERGENCY_MAX_ATTEMPTS,
        EMERGENCY_ALERT_INTERVAL_MAX_S,
        EMERGENCY_ALERT_INTERVAL_MIN_S,
        EMERGENCY_IOC_SLIPPAGE_MAX_PCT,
        EMERGENCY_IOC_SLIPPAGE_MIN_PCT,
        EMERGENCY_MAX_ATTEMPTS_MAX,
        EMERGENCY_MAX_ATTEMPTS_MIN,
    )

    settings = _settings()
    # Б1 §9: 5 спроб і 300 с — власник, 2026-11-18; ціна IOC — власник, 2026-11-26 (план T4.6).
    assert settings.emergency_max_attempts == DEFAULT_EMERGENCY_MAX_ATTEMPTS == 5
    assert settings.emergency_alert_interval_s == DEFAULT_EMERGENCY_ALERT_INTERVAL_S == 300
    assert settings.emergency_ioc_slippage_pct == DEFAULT_EMERGENCY_IOC_SLIPPAGE_PCT == Decimal("1")
    assert type(settings.emergency_ioc_slippage_pct) is Decimal
    assert (EMERGENCY_MAX_ATTEMPTS_MIN, EMERGENCY_MAX_ATTEMPTS_MAX) == (1, 20)
    assert (EMERGENCY_ALERT_INTERVAL_MIN_S, EMERGENCY_ALERT_INTERVAL_MAX_S) == (60, 3600)
    assert (Decimal("0.5"), Decimal("5")) == (EMERGENCY_IOC_SLIPPAGE_MIN_PCT, EMERGENCY_IOC_SLIPPAGE_MAX_PCT)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("emergency_max_attempts", 0),
        ("emergency_max_attempts", 21),
        ("emergency_max_attempts", -1),
        ("emergency_alert_interval_s", 59),
        ("emergency_alert_interval_s", 3601),
        ("emergency_alert_interval_s", 0),
        ("emergency_ioc_slippage_pct", "0.49"),
        ("emergency_ioc_slippage_pct", "5.01"),
        ("emergency_ioc_slippage_pct", "0"),
        ("emergency_ioc_slippage_pct", "-1"),
        ("emergency_ioc_slippage_pct", "NaN"),
        ("emergency_ioc_slippage_pct", "Infinity"),
    ],
)
def test_emergency_bounds(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        _settings(**{field: value})


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("emergency_max_attempts", 1, 1),
        ("emergency_max_attempts", 20, 20),
        ("emergency_alert_interval_s", 60, 60),
        ("emergency_alert_interval_s", 3600, 3600),
        ("emergency_ioc_slippage_pct", "0.5", "0.5"),
        ("emergency_ioc_slippage_pct", "5", "5"),
    ],
)
def test_emergency_boundaries_are_accepted(field: str, value: object, expected: object) -> None:
    from decimal import Decimal

    got = getattr(_settings(**{field: value}), field)
    assert got == (Decimal(expected) if isinstance(expected, str) else expected)


def test_emergency_slippage_is_read_from_the_environment_as_decimal(monkeypatch: pytest.MonkeyPatch) -> None:
    from decimal import Decimal

    monkeypatch.setenv("EMERGENCY_IOC_SLIPPAGE_PCT", "2.5")
    assert _settings().emergency_ioc_slippage_pct == Decimal("2.5")


# --- RiskGate (ТЗ §8.4 п. 6, T4.1; документ блоку Б1, розділ 9) ---


def test_risk_gate_ages_follow_the_block_document() -> None:
    from app.core.config import (
        DEFAULT_EQUITY_SNAPSHOT_MAX_AGE_S,
        DEFAULT_MAX_RECONCILE_AGE_S,
        EQUITY_SNAPSHOT_MAX_AGE_MAX_S,
        EQUITY_SNAPSHOT_MAX_AGE_MIN_S,
        MAX_RECONCILE_AGE_MAX_S,
        MAX_RECONCILE_AGE_MIN_S,
    )

    settings = _settings()
    assert settings.max_reconcile_age_s == DEFAULT_MAX_RECONCILE_AGE_S == 60
    assert settings.equity_snapshot_max_age_s == DEFAULT_EQUITY_SNAPSHOT_MAX_AGE_S == 180
    assert (MAX_RECONCILE_AGE_MIN_S, MAX_RECONCILE_AGE_MAX_S) == (40, 600)
    assert (EQUITY_SNAPSHOT_MAX_AGE_MIN_S, EQUITY_SNAPSHOT_MAX_AGE_MAX_S) == (120, 900)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_reconcile_age_s", 39),
        ("max_reconcile_age_s", 601),
        ("max_reconcile_age_s", 0),
        ("equity_snapshot_max_age_s", 119),
        ("equity_snapshot_max_age_s", 901),
        ("equity_snapshot_max_age_s", -1),
    ],
)
def test_risk_gate_age_bounds(field: str, value: int) -> None:
    with pytest.raises(ValidationError):
        _settings(**{field: value})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_reconcile_age_s", 40),
        ("max_reconcile_age_s", 600),
        ("equity_snapshot_max_age_s", 120),
        ("equity_snapshot_max_age_s", 900),
    ],
)
def test_risk_gate_age_boundaries_are_accepted(field: str, value: int) -> None:
    assert getattr(_settings(**{field: value}), field) == value


# --- T4.5: періодична звірка (ТЗ §11.2, документ блоку Б1, розділ 9) ---


def test_periodic_reconcile_defaults_follow_the_spec() -> None:
    from app.core.config import (
        DEFAULT_RECONCILE_ESCALATION_S,
        DEFAULT_RECONCILE_INTERVAL_S,
        RECONCILE_ESCALATION_MAX_S,
        RECONCILE_ESCALATION_MIN_S,
        RECONCILE_INTERVAL_MAX_S,
        RECONCILE_INTERVAL_MIN_S,
    )

    settings = _settings()
    assert settings.reconcile_interval_s == DEFAULT_RECONCILE_INTERVAL_S == 20
    assert settings.reconcile_escalation_s == DEFAULT_RECONCILE_ESCALATION_S == 60
    # ТЗ §11.2: REST-звірка кожні 15–30 с; межі ескалації — власник, 2026-11-25.
    assert (RECONCILE_INTERVAL_MIN_S, RECONCILE_INTERVAL_MAX_S) == (15, 30)
    assert (RECONCILE_ESCALATION_MIN_S, RECONCILE_ESCALATION_MAX_S) == (30, 600)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("reconcile_interval_s", 14),
        ("reconcile_interval_s", 31),
        ("reconcile_interval_s", 0),
        ("reconcile_escalation_s", 29),
        ("reconcile_escalation_s", 601),
        ("reconcile_escalation_s", -1),
    ],
)
def test_periodic_reconcile_bounds(field: str, value: int) -> None:
    with pytest.raises(ValidationError):
        _settings(**{field: value})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("reconcile_interval_s", 15),
        ("reconcile_interval_s", 30),
        ("reconcile_escalation_s", 30),
        ("reconcile_escalation_s", 600),
    ],
)
def test_periodic_reconcile_boundaries_are_accepted(field: str, value: int) -> None:
    # `max_reconcile_age_s` за замовчуванням (60) покриває 2 × 30.
    assert getattr(_settings(**{field: value}), field) == value


@pytest.mark.parametrize(
    ("interval", "max_age"),
    [(30, 59), (25, 49), (21, 41)],
    ids=["30-59", "25-49", "21-41"],
)
def test_reconcile_age_must_cover_two_intervals(interval: int, max_age: int) -> None:
    """Б1 §9: `max_reconcile_age_s ≥ 2 × reconcile_interval_s` — один пропущений прохід не блокує входи."""
    with pytest.raises(ValidationError, match="MAX_RECONCILE_AGE_S"):
        _settings(reconcile_interval_s=interval, max_reconcile_age_s=max_age)


@pytest.mark.parametrize(("interval", "max_age"), [(30, 60), (20, 40), (15, 40)], ids=["30-60", "20-40", "15-40"])
def test_reconcile_age_covering_two_intervals_is_accepted(interval: int, max_age: int) -> None:
    settings = _settings(reconcile_interval_s=interval, max_reconcile_age_s=max_age)
    assert (settings.reconcile_interval_s, settings.max_reconcile_age_s) == (interval, max_age)


# --- T3.6: HOST_ID і ключі всіх режимів ---


def test_host_id_defaults_to_none_and_is_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _settings().host_id is None
    monkeypatch.setenv("HOST_ID", "m1")
    assert _settings().host_id == "m1"


@pytest.mark.parametrize("value", ["M1", "m", "abc", "m-", "м1", " m1", "m1 "], ids=repr)
def test_malformed_host_id_is_rejected(value: str) -> None:
    with pytest.raises(ValidationError, match="HOST_ID"):
        _settings(host_id=value)


@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
def test_keys_of_every_mode_are_secrets(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    key, secret = f"{mode.upper()}key0123456789", f"{mode.upper()}secret0123456789abc"
    monkeypatch.setenv(f"BYBIT_{mode.upper()}_API_KEY", key)
    monkeypatch.setenv(f"BYBIT_{mode.upper()}_API_SECRET", secret)
    settings = _settings()
    assert type(getattr(settings, f"bybit_{mode}_api_key")) is SecretStr
    assert type(getattr(settings, f"bybit_{mode}_api_secret")) is SecretStr
    assert sorted(settings.secret_values()) == sorted([key, secret])
    for text in (repr(settings), str(settings), settings.model_dump_json()):
        assert key not in text
        assert secret not in text


# --- Telegram-сповіщення (ТЗ §12, T5.6) ---

TELEGRAM_TOKEN = "123456789:AAExampleExampleExampleExample_-1234"


def test_telegram_is_off_by_default() -> None:
    settings = _settings()
    assert settings.telegram_bot_token is None
    assert settings.telegram_chat_id is None
    assert settings.critical_repeat_s == 300


def test_telegram_token_is_a_secret_known_to_the_masker() -> None:
    settings = _settings(telegram_bot_token=TELEGRAM_TOKEN, telegram_chat_id="-1001234567890")
    assert isinstance(settings.telegram_bot_token, SecretStr)
    assert TELEGRAM_TOKEN in settings.secret_values()
    assert TELEGRAM_TOKEN not in repr(settings)


@pytest.mark.parametrize("value", [60, 3600])
def test_critical_repeat_bounds_are_accepted(value: int) -> None:
    assert _settings(critical_repeat_s=value).critical_repeat_s == value


@pytest.mark.parametrize("value", [0, 59, 3601])
def test_critical_repeat_out_of_range_is_rejected(value: int) -> None:
    with pytest.raises(ValidationError):
        _settings(critical_repeat_s=value)


@pytest.mark.parametrize(
    "token",
    [
        "abc",
        "123456789",
        "123456789:",
        ":AAExampleExampleExampleExample",
        "123456789:short",
        "123456789:AAExampleExample/../getMe_xxxxxxxxxx",
        "123456789:AAExample ExampleExampleExample",
        "123456789:AAExampleExampleExampleExample?x=1",
        "123456789:AAExampleExampleExampleExample#frag",
    ],
    ids=["no-colon", "digits", "empty-key", "empty-id", "short", "path", "space", "query", "fragment"],
)
def test_malformed_telegram_token_is_rejected_without_echo(token: str) -> None:
    # Токен входить у шлях URL Bot API: зайві символи не повинні пройти.
    with pytest.raises(ValidationError) as caught:
        _settings(telegram_bot_token=token, telegram_chat_id="1")
    assert token not in str(caught.value)


@pytest.mark.parametrize("chat_id", ["1", "123456789", "-1001234567890"])
def test_numeric_telegram_chat_id_is_accepted(chat_id: str) -> None:
    settings = _settings(telegram_bot_token=TELEGRAM_TOKEN, telegram_chat_id=chat_id)
    assert settings.telegram_chat_id == chat_id


@pytest.mark.parametrize("chat_id", ["@channel", "1.5", "- 1", "chat", "1,2"])
def test_non_numeric_telegram_chat_id_is_rejected(chat_id: str) -> None:
    with pytest.raises(ValidationError):
        _settings(telegram_bot_token=TELEGRAM_TOKEN, telegram_chat_id=chat_id)


@pytest.mark.parametrize(
    "kwargs",
    [{"telegram_bot_token": TELEGRAM_TOKEN}, {"telegram_chat_id": "1"}],
    ids=["token-only", "chat-only"],
)
def test_telegram_token_and_chat_id_come_together(kwargs: dict[str, str]) -> None:
    # Половина налаштування — мовчазна відсутність сповіщень: помилка при старті, а не тиша під час збою.
    with pytest.raises(ValidationError, match="TELEGRAM_CHAT_ID"):
        _settings(**kwargs)


# --- dead-man's switch (T5.7) ---

HEARTBEAT = "https://hc.example.invalid/ping/00000000-test-only"


def test_heartbeat_url_is_optional_and_secret() -> None:
    assert _settings().heartbeat_url is None
    settings = _settings(heartbeat_url=HEARTBEAT)
    assert settings.heartbeat_url is not None
    assert settings.heartbeat_url.get_secret_value() == HEARTBEAT
    assert HEARTBEAT not in repr(settings)
    assert HEARTBEAT in settings.secret_values()


@pytest.mark.parametrize(
    "url",
    [
        "http://hc.example.invalid/ping/x",
        "hc.example.invalid/ping/x",
        "https:///ping/x",
        "https://user:pass@hc.example.invalid/ping/x",
        "https://hc.example.invalid/ping/x y",
        "https://hc.example.invalid/ping/x#frag",
        "https://hc.example.invalid:99999/ping/x",
        "https://hc.example.invalid/" + "x" * 500,
    ],
    ids=["http", "no-scheme", "no-host", "userinfo", "space", "fragment", "port", "too-long"],
)
def test_malformed_heartbeat_url_is_rejected_without_echo(url: str) -> None:
    with pytest.raises(ValidationError) as caught:
        _settings(heartbeat_url=url)
    assert url not in str(caught.value)
