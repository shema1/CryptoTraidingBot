"""Читання віддаленої БД через тунель (`app.jobs.remote_ro`): параметри з'єднання і поведінка без пароля."""

from __future__ import annotations

import pytest

from app.jobs import remote_ro


def test_connection_is_loopback_read_only_role() -> None:
    kwargs = remote_ro.connect_kwargs("pw-for-test", port=15432)
    assert kwargs["host"] == "127.0.0.1"
    assert kwargs["user"] == "ctb_readonly"
    assert kwargs["database"] == "ctb"
    assert kwargs["server_settings"] == {"default_transaction_read_only": "on"}


def test_main_refuses_without_password(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv(remote_ro.RO_ENV_VAR, raising=False)
    assert remote_ro.main([]) == 2
    out = capsys.readouterr().out
    assert remote_ro.RO_ENV_VAR in out
