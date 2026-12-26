"""Зіпсована чинна версія `risk_config` (T6.23, рішення 0079): `GET` — 409 зі стабільним кодом, `PUT` — лише з
підтвердженням людини, хоч би якими були нові значення. Вміст рядка не потрапляє ні у відповідь, ні в лог.
"""

from __future__ import annotations

import uuid
from typing import Any

import httpx
import pytest
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import async_sessionmaker
from structlog.testing import capture_logs

from app.api import risk as risk_api
from app.api.confirm import loosen_risk_phrase
from app.risk import config as config_module
from app.risk.limits import RiskLimits
from app.risk.models import RiskConfig
from tests.api.dbapi import AUTH, Api, error_of
from tests.api.fakes import API_TOKEN, FakeLockState, make_app, make_settings
from tests.api.test_risk_confirm_db import _name, _put_confirmed
from tests.api.test_risk_db import BASE, _account, _put, _versions
from tests.db.factories import add_risk_config_row

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

ALL_FIELDS = sorted(RiskLimits.model_fields)
MARK = "0.98765"
"""Значення зіпсованого рядка: його не має бути ні у відповіді, ні в лозі."""
BROKEN: dict[str, Any] = {**BASE, "risk_per_trade_pct": MARK, "bogus_field": "1"}


async def _break(api: Api, account: uuid.UUID, params: Any = None) -> int:
    async with api.engine.begin() as conn:
        return await add_risk_config_row(conn, account, BROKEN if params is None else params)


async def _broken_account(api: Api, mode: str = "demo") -> uuid.UUID:
    """Акаунт із читною версією 1 і зіпсованою версією 2."""
    account = await _account(api.engine, mode)
    assert (await _put(api, account, BASE)).status_code == 200
    assert await _break(api, account) == 2
    return account


@pytest.mark.parametrize(
    "params",
    [
        BROKEN,
        {**BASE, "risk_per_trade_pct": "0.5"},
        {**BASE, "extra": "1"},
        {"min_equity_usd": "100"},
        {},
        [],
    ],
    ids=["mixed", "out-of-range", "unknown-field", "field-missing", "empty", "not-an-object"],
)
async def test_unreadable_limits_are_a_409_not_a_500(api_factory: Any, engine: Any, params: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    await _break(api, account, params)
    read = await api.get(f"/risk/accounts/{account}/config")
    assert read.status_code == 409, read.text
    assert error_of(read)["code"] == "RISK_CONFIG_INVALID"
    assert error_of(read)["details"] == {"version": 2}
    saved = await _put(api, account, BASE)
    assert saved.status_code == 403, saved.text
    assert error_of(saved)["code"] == "CONFIRMATION_REQUIRED"


async def test_nothing_from_the_broken_row_is_answered_or_logged(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _broken_account(api)
    phrase = loosen_risk_phrase(await _name(api, account))
    with capture_logs() as logs:
        answers = [
            await api.get(f"/risk/accounts/{account}/config"),
            await _put(api, account, BASE),
            await _put_confirmed(api, account, BASE, phrase),
        ]
    assert [answer.status_code for answer in answers] == [409, 403, 200]
    seen = "".join(answer.text for answer in answers) + repr(logs)
    assert MARK not in seen
    assert "bogus_field" not in seen


async def test_any_save_over_unreadable_limits_needs_a_confirmation(api_factory: Any, engine: Any) -> None:
    """Навіть значення в межах дефолтів: порівняти немає з чим, а зіпсована версія могла бути суворішою."""
    api: Api = await api_factory()
    account = await _broken_account(api)
    tight = {**BASE, "risk_per_trade_pct": "0.0001", "max_leverage": "1", "max_notional_per_symbol_usd": "10"}
    for body in (BASE, tight):
        response = await _put(api, account, body)
        assert response.status_code == 403, response.text
        error = error_of(response)
        assert error["code"] == "CONFIRMATION_REQUIRED"
        details = error["details"]
        assert details["reason"] == "risk_previous_unreadable"
        assert details["unreadable_version"] == 2
        assert sorted(details["loosened_fields"]) == ALL_FIELDS
        assert details["action"] == "risk.config.loosen"
        assert details["phrase"] == loosen_risk_phrase(await _name(api, account))
    assert [row[0] for row in await _versions(api, account)] == [1, 2]
    assert await api.audit("risk.config.loosen", account_id=account) == []


async def test_wrong_token_or_phrase_does_not_replace_unreadable_limits(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _broken_account(api)
    phrase = loosen_risk_phrase(await _name(api, account))
    for response in (
        await _put_confirmed(api, account, BASE, phrase, token=API_TOKEN),
        await _put_confirmed(api, account, BASE, "LOOSEN RISK someone-else"),
    ):
        assert response.status_code == 403
        assert error_of(response)["code"] == "CONFIRMATION_INVALID"
    assert [row[0] for row in await _versions(api, account)] == [1, 2]
    assert await api.audit("risk.config.loosen", account_id=account) == []


async def test_confirmed_save_repairs_the_account(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _broken_account(api)
    response = await _put_confirmed(api, account, BASE, loosen_risk_phrase(await _name(api, account)))
    assert response.status_code == 200, response.text
    saved = response.json()
    assert (saved["version"], saved["changed"], saved["loosening"]) == (3, True, True)
    audit = await api.audit("risk.config.loosen", account_id=account)
    assert len(audit) == 1
    assert audit[0].confirmed is True
    assert audit[0].request["unreadable_version"] == 2
    assert sorted(audit[0].request["loosened_fields"]) == ALL_FIELDS
    versions = await _versions(api, account)
    assert (versions[2].loosening, versions[2].confirmed_audit_id is not None) == (True, True)
    # Далі — звичайні правила: читання працює, посилення без підтвердження, послаблення з ним.
    read = await api.get(f"/risk/accounts/{account}/config")
    assert read.status_code == 200
    assert read.json()["version"] == 3
    assert read.json()["limits"] == saved["limits"]
    tighter = await _put(api, account, {**BASE, "risk_per_trade_pct": "0.004"})
    assert (tighter.status_code, tighter.json()["loosening"]) == (200, False)
    looser = await _put(api, account, BASE)
    assert looser.status_code == 403
    assert error_of(looser)["details"]["reason"] == "risk_loosening_unconfirmed"
    assert error_of(looser)["details"]["loosened_fields"] == ["risk_per_trade_pct"]
    assert "unreadable_version" not in error_of(looser)["details"]


async def test_first_row_unreadable_is_not_the_first_version(api_factory: Any, engine: Any) -> None:
    """Зіпсовано єдиний рядок акаунта: це не «лімітів ще немає», поблажки першої версії немає."""
    api: Api = await api_factory()
    account = await _account(engine)
    assert await _break(api, account) == 1
    assert (await api.get(f"/risk/accounts/{account}/config")).status_code == 409
    refused = await _put(api, account, {**BASE, "max_notional_per_symbol_usd": "1000000000000"})
    assert refused.status_code == 403
    assert "max_notional_per_symbol_usd" in error_of(refused)["details"]["loosened_fields"]


async def test_repair_needs_the_lock_and_a_configured_token(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _broken_account(api)
    phrase = loosen_risk_phrase(await _name(api, account))
    lost = await _put_confirmed(await api_factory(lock=FakeLockState(held=False)), account, BASE, phrase)
    assert lost.status_code == 503
    assert error_of(lost)["code"] == "INSTANCE_LOCK_LOST"
    app = make_app(
        settings=make_settings(confirm_token=None), sessions=async_sessionmaker(engine, expire_on_commit=False)
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8000") as client:
        response = await client.put(
            f"/risk/accounts/{account}/config", headers={**AUTH, "Idempotency-Key": str(uuid.uuid4())}, json=BASE
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "CONFIRMATION_UNAVAILABLE"
    assert [row[0] for row in await _versions(api, account)] == [1, 2]


async def test_other_accounts_are_not_touched(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    other = await _account(engine, "live")
    assert (await _put(api, other, BASE)).status_code == 200
    await _broken_account(api)
    assert (await api.get(f"/risk/accounts/{other}/config")).status_code == 200
    assert (await _put(api, other, {**BASE, "risk_per_trade_pct": "0.004"})).status_code == 200


async def test_status_still_answers_with_the_saved_version(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _broken_account(api)
    status = await api.get(f"/risk/accounts/{account}/status")
    assert status.status_code == 200
    assert status.json()["config_version"] == 2


# ---------------------------------------------------------------- гонка між попереднім читанням і записом


def _between_preview_and_write(monkeypatch: pytest.MonkeyPatch, action: Any) -> None:
    """Виконати `action` одразу після попереднього читання `PUT`, до його транзакції запису."""
    original = risk_api._preview_limits
    done = False

    async def preview(*args: Any, **kwargs: Any) -> Any:
        nonlocal done
        result = await original(*args, **kwargs)
        if not done:
            done = True
            await action()
        return result

    monkeypatch.setattr(risk_api, "_preview_limits", preview)


async def test_broken_after_preview_a_tightening_is_refused(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    _between_preview_and_write(monkeypatch, lambda: _break(api, account))
    tight = {**BASE, "risk_per_trade_pct": "0.001"}
    lost = await _put(api, account, tight)
    assert lost.status_code == 409, lost.text
    assert error_of(lost)["details"]["reason"] == "risk_config_conflict"
    # Повтор порівнює вже з нечитною версією і питає підтвердження.
    response = await _put(api, account, tight)
    assert response.status_code == 403, response.text
    assert error_of(response)["details"]["reason"] == "risk_previous_unreadable"
    assert sorted(error_of(response)["details"]["loosened_fields"]) == ALL_FIELDS
    assert [row[0] for row in await _versions(api, account)] == [1, 2]


async def test_broken_after_preview_a_confirmed_loosening_is_asked_again(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Людина підтверджувала одне поле, а порівняти вже немає з чим: те підтвердження не підходить."""
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    phrase = loosen_risk_phrase(await _name(api, account))
    _between_preview_and_write(monkeypatch, lambda: _break(api, account))
    loose = {**BASE, "risk_per_trade_pct": "0.01"}
    first = await _put_confirmed(api, account, loose, phrase)
    assert first.status_code == 409, first.text
    assert error_of(first)["details"]["reason"] == "risk_config_conflict"
    assert [row[0] for row in await _versions(api, account)] == [1, 2]
    second = await _put_confirmed(api, account, loose, phrase)
    assert second.status_code == 200, second.text
    audit = await api.audit("risk.config.loosen", account_id=account)
    assert [row.request.get("unreadable_version") for row in audit] == [None, 2]


async def test_stricter_version_after_preview_does_not_take_the_old_confirmation(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Підтверджено одне поле, а поверх суворішої версії збереження послабило б ще два: їх у журналі не було б."""
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    phrase = loosen_risk_phrase(await _name(api, account))
    stricter = {**BASE, "max_leverage": "1", "max_open_positions": 1}
    _between_preview_and_write(monkeypatch, lambda: _break(api, account, stricter))
    loose = {**BASE, "risk_per_trade_pct": "0.01"}
    first = await _put_confirmed(api, account, loose, phrase)
    assert first.status_code == 409, first.text
    assert error_of(first)["details"]["reason"] == "risk_config_conflict"
    assert [row[0] for row in await _versions(api, account)] == [1, 2]
    second = await _put_confirmed(api, account, loose, phrase)
    assert second.status_code == 200, second.text
    audit = await api.audit("risk.config.loosen", account_id=account)
    assert sorted(audit[-1].request["loosened_fields"]) == ["max_leverage", "max_open_positions", "risk_per_trade_pct"]
    versions = await _versions(api, account)
    assert len(audit) == 2  # перше підтвердження лишилось у журналі невикористаним
    assert (versions[2].loosening, versions[2].confirmed_audit_id is not None) == (True, True)


async def test_tightening_over_a_new_version_still_passes(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    _between_preview_and_write(monkeypatch, lambda: _break(api, account, {**BASE, "risk_per_trade_pct": "0.004"}))
    response = await _put(api, account, {**BASE, "risk_per_trade_pct": "0.001"})
    assert response.status_code == 200, response.text
    assert (response.json()["version"], response.json()["loosening"]) == (3, False)


async def test_repaired_after_preview_is_compared_with_the_repaired_version(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    api: Api = await api_factory()
    account = await _broken_account(api)
    phrase = loosen_risk_phrase(await _name(api, account))
    _between_preview_and_write(monkeypatch, lambda: _break(api, account, BASE))  # `BASE` читний: решта — дефолти
    response = await _put_confirmed(api, account, {**BASE, "risk_per_trade_pct": "0.001"}, phrase)
    assert response.status_code == 200, response.text
    assert (response.json()["version"], response.json()["loosening"]) == (4, False)
    versions = await _versions(api, account)
    assert (versions[3].loosening, versions[3].confirmed_audit_id) == (False, None)


# ---------------------------------------------------------------- гонка всередині транзакції запису


def _after_assessment(monkeypatch: pytest.MonkeyPatch, module: Any, call: int, action: Any) -> None:
    """Виконати `action` одразу після `call`-ї оцінки послаблення, яку робить `module`."""
    original = module.assess_limits_change
    calls = 0

    async def assess(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        result = await original(*args, **kwargs)
        calls += 1
        if calls == call:
            await action()
        return result

    monkeypatch.setattr(module, "assess_limits_change", assess)


STRICTER = {**BASE, "risk_per_trade_pct": "0.0005"}


@pytest.mark.parametrize("rival", [BROKEN, STRICTER], ids=["unreadable", "stricter"])
async def test_version_committed_before_the_insert_is_a_409_and_the_retry_asks(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch, rival: Any
) -> None:
    """Версія з'явилась після оцінки в `save_risk_limits`: без підтвердження нічого не пишеться."""
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    _after_assessment(monkeypatch, config_module, 1, lambda: _break(api, account, rival))
    body = {**BASE, "risk_per_trade_pct": "0.001"}
    lost = await _put(api, account, body)
    assert lost.status_code == 409, lost.text
    assert error_of(lost)["details"]["reason"] == "risk_config_conflict"
    assert [row[0] for row in await _versions(api, account)] == [1, 2]
    assert len(await api.audit("risk.config.save", account_id=account)) == 1
    retry = await _put(api, account, body)
    assert retry.status_code == 403, retry.text
    assert error_of(retry)["code"] == "CONFIRMATION_REQUIRED"


async def test_rival_version_with_a_gap_is_a_conflict_too(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ручний запис одразу з номером 7: `UNIQUE` мовчить, але чинною стала б чужа версія, а не наша."""
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200

    async def rival() -> None:
        async with engine.begin() as conn:
            await conn.execute(
                insert(RiskConfig).values(account_id=account, version=7, params=STRICTER, loosening=False)
            )

    _after_assessment(monkeypatch, config_module, 1, rival)
    lost = await _put(api, account, {**BASE, "risk_per_trade_pct": "0.001"})
    assert lost.status_code == 409, lost.text
    assert error_of(lost)["details"]["reason"] == "risk_config_conflict"
    assert [row[0] for row in await _versions(api, account)] == [1, 7]


@pytest.mark.parametrize("rival", [BROKEN, STRICTER], ids=["unreadable", "stricter"])
async def test_unchanged_is_not_answered_for_a_version_that_appeared_meanwhile(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch, rival: Any
) -> None:
    """`changed = false` каже «ліміти вже такі»: за чужої нової версії це неправда."""
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    _after_assessment(monkeypatch, risk_api, 2, lambda: _break(api, account, rival))
    response = await _put(api, account, BASE)
    assert response.status_code == 409, response.text
    assert error_of(response)["details"]["reason"] == "risk_config_conflict"


@pytest.mark.parametrize("rival", [BROKEN, STRICTER], ids=["unreadable", "stricter"])
async def test_confirmation_is_not_spent_on_a_version_nobody_was_shown(
    api_factory: Any, engine: Any, monkeypatch: pytest.MonkeyPatch, rival: Any
) -> None:
    """Версія з'явилась між оцінкою обробника й оцінкою запису: підтвердження стосувалося іншого порівняння."""
    api: Api = await api_factory()
    account = await _account(engine)
    assert (await _put(api, account, BASE)).status_code == 200
    phrase = loosen_risk_phrase(await _name(api, account))
    # Перша оцінка обробника — попередня (до підтвердження), друга — у транзакції запису.
    _after_assessment(monkeypatch, risk_api, 2, lambda: _break(api, account, rival))
    with capture_logs() as logs:
        lost = await _put_confirmed(api, account, {**BASE, "risk_per_trade_pct": "0.01"}, phrase)
    # Запис відкочено після INSERT: лог не каже, що ліміти збережено.
    assert [entry["event"] for entry in logs if entry["event"].endswith("_saved")] == []
    assert lost.status_code == 409, lost.text
    assert error_of(lost)["details"]["reason"] == "risk_config_conflict"
    assert [row[0] for row in await _versions(api, account)] == [1, 2]
