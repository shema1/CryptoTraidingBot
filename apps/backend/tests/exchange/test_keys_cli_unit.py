"""CLI підтвердження ключа без БД: термінал, текст запиту, аргументи, коди виходу (ТЗ §14, рішення 0032, T3.6)."""

from __future__ import annotations

import asyncio
import io
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from pydantic import SecretStr

import app.keys as keys_cli
from app.core.config import Settings
from app.exchange.key_check import key_fingerprint
from app.keys import ConfirmOutcome, ConfirmPrompt, ask_on_tty, describe

KEY = "AAkeyForKeysCliUnit1"
SECRET = "AAsecretForKeysCliUnit0123456789"  # noqa: S105 — вигаданий рядок
REASON = "перевірено в кабінеті Bybit: Withdraw вимкнено"
CHECKED_AT = 1_767_225_600_000


def _settings(host: str | None = "mc", *, app_password: str | None = SECRET) -> Settings:
    values: dict[str, Any] = {
        "bybit_demo_api_key": SecretStr(KEY),
        "bybit_demo_api_secret": SecretStr(SECRET),
        "postgres_password": SecretStr(SECRET),
        "postgres_app_password": app_password,
    }
    if host is not None:
        values["host_id"] = host
    return Settings(_env_file=None, **values)


# --- Термінал ---


def _prompt() -> ConfirmPrompt:
    return ConfirmPrompt(
        account_name="demo-main",
        mode="demo",
        host_id="mc",
        checked_at_ms=CHECKED_AT,
        reason="unknown_permission:FiatP2P.FiatP2POrder",
        permissions={"FiatP2P": ["FiatP2POrder"], "ContractTrade": ["Order", "Position"]},
        one_time=False,
        key_note="ctb-bot",
        fingerprint=key_fingerprint(SecretStr(KEY)),
        target=key_fingerprint(SecretStr(KEY)) + "/scope:0",
    )


def _line(value: str | BaseException) -> Callable[[], Awaitable[str]]:
    async def read() -> str:
        if isinstance(value, BaseException):
            raise value
        return value

    return read


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ("demo-main\n", True),
        ("  demo-main  \n", True),
        ("yes\n", False),
        ("DEMO-MAIN\n", False),
        ("\n", False),
        (EOFError(), False),
        (OSError("tty closed"), False),
    ],
    ids=["exact", "spaces", "yes", "case", "empty", "eof", "os-error"],
)
async def test_tty_confirms_only_with_exact_account_name(answer: str | BaseException, expected: bool) -> None:
    out = io.StringIO()
    assert await ask_on_tty(_prompt(), read_line=_line(answer), out=out) is expected
    assert "demo-main" in out.getvalue()


@pytest.mark.asyncio
async def test_tty_silence_is_a_refusal() -> None:
    async def never() -> str:
        await asyncio.Event().wait()
        return "demo-main"

    assert await ask_on_tty(_prompt(), read_line=never, out=io.StringIO(), timeout_s=0.01) is False


def test_prompt_shows_state_and_warning_without_the_key() -> None:
    text = describe(_prompt(), 120)
    assert "Withdraw" in text
    assert "FiatP2P: FiatP2POrder" in text
    assert "'ctb-bot'" in text
    assert "не відкликається" in text
    assert key_fingerprint(SecretStr(KEY)) in text
    assert KEY not in text
    assert SECRET not in text


# --- Точка входу ---


def test_main_requires_tty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(keys_cli, "Settings", lambda: _settings())
    monkeypatch.setattr(keys_cli, "interactive_terminal", lambda: False)
    monkeypatch.setattr(keys_cli, "configure_logging", lambda *a, **k: None)
    called: list[object] = []
    monkeypatch.setattr(keys_cli, "run", lambda *a, **k: called.append(a))
    assert keys_cli.main(["confirm", "--account", "demo-main", "--reason", REASON]) == keys_cli.EXIT_NO_TTY
    assert called == []


def test_main_requires_host_id(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(keys_cli, "Settings", lambda: _settings(None))
    monkeypatch.setattr(keys_cli, "interactive_terminal", lambda: True)
    monkeypatch.setattr(keys_cli, "configure_logging", lambda *a, **k: None)
    assert keys_cli.main(["confirm", "--account", "demo-main", "--reason", REASON]) == keys_cli.EXIT_CONFIG_INVALID


def test_main_requires_the_app_role_password(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T0.14: код 15 і назва змінної, а не `uncaught_exception` з кодом 1."""
    monkeypatch.setattr(keys_cli, "Settings", lambda: _settings(app_password=None))
    monkeypatch.setattr(keys_cli, "interactive_terminal", lambda: True)
    monkeypatch.setattr(keys_cli, "configure_logging", lambda *a, **k: None)
    monkeypatch.setattr(keys_cli, "run", lambda *a, **k: pytest.fail("без пароля до БД не звертаємось"))
    assert keys_cli.main(["confirm", "--account", "demo-main", "--reason", REASON]) == keys_cli.EXIT_CONFIG_INVALID
    assert "POSTGRES_APP_PASSWORD" in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv",
    [
        ["confirm", "--account", "demo-main"],
        ["confirm", "--reason", REASON],
        ["confirm", "--account", "demo-main", "--reason", "ok"],
        ["confirm", "--acc", "demo-main", "--reason", REASON],
        [],
    ],
    ids=["no-reason", "no-account", "short-reason", "abbrev", "no-command"],
)
def test_main_rejects_bad_arguments(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        keys_cli.main(argv)
    assert exc.value.code == 2


@pytest.mark.parametrize(
    ("outcome", "code"),
    [
        (ConfirmOutcome.CONFIRMED, keys_cli.EXIT_OK),
        (ConfirmOutcome.ALREADY_CONFIRMED, keys_cli.EXIT_OK),
        (ConfirmOutcome.NOT_CONFIRMED, keys_cli.EXIT_NOT_CONFIRMED),
        (ConfirmOutcome.KEY_CHANGED, keys_cli.EXIT_REFUSED),
        (ConfirmOutcome.CHANGED_DURING_CONFIRM, keys_cli.EXIT_REFUSED),
    ],
    ids=lambda value: str(value),
)
def test_every_outcome_has_a_message_and_exit_code(outcome: ConfirmOutcome, code: int) -> None:
    assert keys_cli._EXIT_CODES.get(outcome, keys_cli.EXIT_REFUSED) == code
    assert set(keys_cli._MESSAGES) == set(ConfirmOutcome)


def test_blocked_unconfirmed_hint_points_to_this_command() -> None:
    # Підказка в CRITICAL `key_unverifiable` (accounts.py) веде саме сюди.
    from pathlib import Path

    import app.exchange.accounts as accounts

    assert "python -m app.keys confirm --account" in Path(accounts.__file__).read_text(encoding="utf-8")


def test_control_characters_from_the_exchange_are_not_printed_raw() -> None:
    prompt = _prompt()
    hostile = ConfirmPrompt(
        account_name=prompt.account_name,
        mode=prompt.mode,
        host_id=prompt.host_id,
        checked_at_ms=prompt.checked_at_ms,
        reason="bad\x1b[2Kreason",
        permissions={"X\rY": ["a\x07b"]},
        one_time=False,
        key_note="n\x1b]0;t\x07",
        fingerprint=prompt.fingerprint,
        target=prompt.target,
    )
    text = describe(hostile, 120)
    for control in ("\x1b", "\r", "\x07"):
        assert control not in text


class _Engine:
    def __init__(self) -> None:
        self.disposed = False

    async def dispose(self) -> None:
        self.disposed = True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcome", "code"),
    [
        (ConfirmOutcome.CONFIRMED, keys_cli.EXIT_OK),
        (ConfirmOutcome.NOT_CONFIRMED, keys_cli.EXIT_NOT_CONFIRMED),
        (ConfirmOutcome.KEY_CHANGED, keys_cli.EXIT_REFUSED),
    ],
    ids=["confirmed", "declined", "refused"],
)
async def test_run_prints_message_returns_code_and_disposes_engine(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], outcome: ConfirmOutcome, code: int
) -> None:
    engine = _Engine()
    seen: dict[str, Any] = {}

    async def fake_confirm(sessions: object, settings: Settings, **kwargs: Any) -> ConfirmOutcome:
        seen.update(kwargs)
        return outcome

    monkeypatch.setattr(keys_cli, "create_engine", lambda url: engine)
    monkeypatch.setattr(keys_cli, "session_factory", lambda eng: object())
    monkeypatch.setattr(keys_cli, "confirm_unverifiable", fake_confirm)
    assert await keys_cli.run(_settings(), account_name="demo-main", reason=REASON) == code
    assert engine.disposed is True
    assert seen["account_name"] == "demo-main"
    assert seen["reason"] == REASON
    err = capsys.readouterr().err
    assert keys_cli._MESSAGES[outcome] in err
    assert KEY not in err
    assert SECRET not in err


def test_main_runs_confirm_on_a_tty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(keys_cli, "Settings", lambda: _settings())
    monkeypatch.setattr(keys_cli, "interactive_terminal", lambda: True)
    monkeypatch.setattr(keys_cli, "configure_logging", lambda *a, **k: None)
    calls: list[dict[str, Any]] = []

    async def fake_run(settings: Settings, **kwargs: Any) -> int:
        calls.append(kwargs)
        return keys_cli.EXIT_OK

    monkeypatch.setattr(keys_cli, "run", fake_run)
    argv = ["confirm", "--account", "demo-main", "--reason", "  " + REASON + "  "]
    assert keys_cli.main(argv) == keys_cli.EXIT_OK
    assert calls == [{"account_name": "demo-main", "reason": REASON}]


def test_one_time_prompt_says_the_exchange_returned_no_permission_list() -> None:
    from dataclasses import replace

    text = describe(replace(_prompt(), permissions={}, one_time=True), 120)
    assert "НЕ повернула переліку дозволів" in text
    assert "одноразове" in text


def _condition(text: str) -> str:
    """Речення «Підтверджуйте, лише якщо …» — те, під чим людина підписується назвою акаунта."""
    start = text.index("Підтверджуйте, лише якщо")
    return text[start : text.index("Ключ із правом виводу", start)].replace("\n", " ")


def test_one_time_condition_requires_the_trade_permissions_too() -> None:
    """Переліку немає — брак торгових дозволів перевірка не побачить: це частина умови, а не лише порада (T3.12)."""
    from dataclasses import replace

    text = describe(replace(_prompt(), permissions={}, one_time=True), 120)
    condition = _condition(text)
    assert "ВИМКНЕНО Withdraw" in condition
    assert "«Контракт: Ордери» і «Позиції» УВІМКНЕНО" in condition
    assert "не поставить SL" in condition
    assert text.count("«Контракт: Ордери»") == 1  # без дублювання


def test_condition_with_a_permission_list_is_only_about_withdrawals() -> None:
    # Перелік є: ключ на запис без торгових дозволів сюди не доходить (`TRADE_PERMISSION_MISSING`).
    text = describe(_prompt(), 120)
    assert "ВИМКНЕНО Withdraw" in _condition(text)
    assert "«Контракт: Ордери»" not in text


def test_refusal_message_says_how_to_fix_missing_trade_permissions() -> None:
    message = keys_cli._MESSAGES[ConfirmOutcome.NOT_UNVERIFIABLE]
    assert "TRADE_PERMISSION_MISSING" in message
    assert "перезапустіть бекенд" in message
