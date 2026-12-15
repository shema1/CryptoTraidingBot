"""Вибір акаунтів торгового процесу (`scan_accounts`, `app/trading/runtime.py`, T5.16): свої, відхилені свої, чужі;
скільки чужих не тестового режиму — про них сповіщення навіть на машині розробки (T5.17).

На БД ці стани перевіряє `tests/trading/test_runtime.py`; тут — два, яких на спільній тестовій БД не відтворити:
порожня `exchange_accounts` (DELETE/TRUNCATE блокують FK і append-only тригери) і невідомий `mode` (CHECK у схемі).
"""

from __future__ import annotations

import uuid

from structlog.testing import capture_logs

from app.exchange.bybit import ExchangeMode
from app.exchange.models import ExchangeAccount
from app.trading.liveness import RefusedAccount
from app.trading.runtime import scan_accounts

HOST = "aa"
FOREIGN_HOST = "zz"


def _row(*, mode: str = "demo", host: str = HOST, key_set: str | None = None) -> ExchangeAccount:
    return ExchangeAccount(
        id=uuid.uuid4(),
        name=f"acc-{uuid.uuid4().hex[:8]}",
        exchange="bybit",
        mode=mode,
        env_key_set=key_set if key_set is not None else f"BYBIT_{mode.upper()}",
        allowed_host_id=host,
    )


def test_empty_table_has_no_accounts_at_all() -> None:
    scan = scan_accounts([], HOST)
    assert (scan.total, scan.own, scan.refused, scan.foreign_non_test) == (0, (), (), 0)


def test_only_foreign_accounts_are_neither_own_nor_refused() -> None:
    scan = scan_accounts([_row(host=FOREIGN_HOST), _row(host=FOREIGN_HOST, mode="testnet")], HOST)
    assert (scan.total, scan.own, scan.refused, scan.foreign_non_test) == (2, (), (), 0)


def test_own_foreign_and_refused_accounts_are_told_apart() -> None:
    own = _row()
    foreign = _row(host=FOREIGN_HOST, key_set="BYBIT_X1")
    mismatched = _row(mode="testnet", key_set="BYBIT_X2")
    unknown = _row(mode="paper")
    with capture_logs() as logs:
        scan = scan_accounts([own, foreign, mismatched, unknown], HOST)
    assert scan.total == 4
    assert [(account.account_id, account.mode) for account in scan.own] == [(own.id, ExchangeMode.DEMO)]
    assert scan.refused == (
        RefusedAccount(mismatched.id, "key_set_mismatch"),
        RefusedAccount(unknown.id, "unknown_mode"),
    )
    # Свій акаунт, який процес не збирає, лишається без захисту звідси — CRITICAL; чужий — лише info.
    assert {entry["event"]: entry["log_level"] for entry in logs} == {
        "account_skipped_foreign_host": "info",
        "account_skipped_key_set_mismatch": "critical",
        "account_skipped_unknown_mode": "critical",
    }


def test_foreign_host_wins_over_an_unknown_mode() -> None:
    # Акаунт іншого комп'ютера процес не розбирає далі: його режим і ключі — справа того комп'ютера.
    with capture_logs() as logs:
        scan = scan_accounts([_row(host=FOREIGN_HOST, mode="paper")], HOST)
    assert (scan.total, scan.own, scan.refused) == (1, (), ())
    # T5.17: тихі лише явно тестові режими — невідомий режим чужого акаунта рахується як не тестовий (fail-closed).
    assert scan.foreign_non_test == 1
    assert [entry["event"] for entry in logs] == ["account_skipped_foreign_host"]


def test_foreign_live_account_is_not_a_test_one() -> None:
    # T5.17: чужий Live — сповіщення навіть на машині розробки без `HEARTBEAT_URL`.
    scan = scan_accounts([_row(host=FOREIGN_HOST, mode=ExchangeMode.LIVE.value), _row(host=FOREIGN_HOST)], HOST)
    assert (scan.total, scan.foreign_non_test) == (2, 1)


def test_own_and_refused_accounts_do_not_count_as_foreign() -> None:
    rows = [
        _row(mode=ExchangeMode.LIVE.value),
        _row(mode=ExchangeMode.LIVE.value, key_set="BYBIT_X3"),
        _row(mode="paper"),
    ]
    scan = scan_accounts(rows, HOST)
    assert (len(scan.own), len(scan.refused), scan.foreign_non_test) == (1, 2, 0)
