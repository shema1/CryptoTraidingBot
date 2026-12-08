"""Emergency Stop, вихід, `HALTED` і перезакріплення якорів через API (T6.2 3/4, рішення 0054).

Запуск не питає підтвердження і не пише ключ ідемпотентності. Вихід, зняття `HALTED` і перезакріплення —
лише з токеном і фразою; без них, з хибним токеном чи фразою, з підтвердженням, яке не підходить до стану,
дія не відбувається.
"""

from __future__ import annotations

import uuid
from typing import Any
from urllib.parse import quote

import pytest
from sqlalchemy import func, insert, select, update

from app.api.confirm import release_emergency_phrase, release_halt_phrase, reset_anchors_phrase
from app.exchange.fake import FakeExchangeAdapter
from app.risk.models import EmergencyRun, EmergencyStep, EquitySnapshot, SystemState
from tests.api.dbapi import HOST, Api, error_of
from tests.api.fakes import API_TOKEN, CONFIRM_TOKEN, FakeLockState, FakeTrading, MemoryIdempotencyStore
from tests.db.factories import make_account

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]


async def _account(engine: Any, host_id: str = HOST) -> uuid.UUID:
    async with engine.begin() as conn:
        return await make_account(conn, host_id=host_id)


async def _name(api: Api, account: uuid.UUID) -> str:
    from app.exchange.models import ExchangeAccount

    async with api.engine.connect() as conn:
        return (await conn.execute(select(ExchangeAccount.name).where(ExchangeAccount.id == account))).scalar_one()


def _trading(account: uuid.UUID, adapter: FakeExchangeAdapter | None = None) -> FakeTrading:
    return FakeTrading(
        assembled=frozenset({account}),
        adapters={} if adapter is None else {account: adapter},
    )


async def _post(
    api: Api,
    path: str,
    *,
    phrase: str | None = None,
    token: str | None = None,
    key: str | None = None,
    confirm: bool = False,
) -> Any:
    extra = {"Authorization": f"Bearer {API_TOKEN}", "Idempotency-Key": key or str(uuid.uuid4())}
    if confirm or phrase is not None or token is not None:
        extra["X-Confirm-Token"] = CONFIRM_TOKEN if token is None else token
        extra["X-Confirm-Phrase"] = quote(phrase or "", safe="")
    return await api.client.post(path, headers=extra)


async def _runs(api: Api, account: uuid.UUID) -> list[Any]:
    async with api.engine.connect() as conn:
        return list(
            (
                await conn.execute(
                    select(EmergencyRun.id, EmergencyRun.status, EmergencyRun.confirmed_audit_id).where(
                        EmergencyRun.account_id == account
                    )
                )
            ).all()
        )


async def test_start_needs_no_confirmation_and_repeats_the_same_run(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "e1")
    trading = _trading(account)
    store = MemoryIdempotencyStore()
    store.begin_error = ConnectionError("store down")
    api: Api = await api_factory(host_id="e1", trading=trading, store=store)
    key = f"stop-{uuid.uuid4()}"
    first = await _post(api, f"/system/accounts/{account}/emergency-stop", key=key)
    assert first.status_code == 202, first.text
    body = first.json()
    assert body["account_id"] == str(account)
    assert CONFIRM_TOKEN not in first.text
    assert store.calls["begin"] == 0
    assert body["unattended"] is False
    assert trading.wakes == [(account, uuid.UUID(body["run_id"]))]
    audit = await api.audit("emergency.stop", account_id=account)
    assert len(audit) == 1
    assert audit[0].confirmed is False
    assert audit[0].idempotency_key == key
    assert CONFIRM_TOKEN not in str(audit[0].request)

    again = await _post(api, f"/system/accounts/{account}/emergency-stop")
    assert again.status_code == 202
    assert again.json()["run_id"] == body["run_id"]
    assert len(await _runs(api, account)) == 1


async def test_start_refuses_a_foreign_host_and_stop_all_skips_it(api_factory: Any, engine: Any) -> None:
    own = await _account(engine, "e2")
    foreign = await _account(engine, "zz")
    api: Api = await api_factory(host_id="e2")
    refused = await _post(api, f"/system/accounts/{foreign}/emergency-stop")
    assert refused.status_code == 409
    assert error_of(refused)["details"]["reason"] == "foreign_host"
    assert await _runs(api, foreign) == []

    stopped = await _post(api, "/system/emergency-stop")
    assert stopped.status_code == 202, stopped.text
    started = {item["account_id"] for item in stopped.json()["started"]}
    assert started == {str(own)}
    assert str(foreign) not in started
    assert stopped.json()["failed"] == []
    assert stopped.json()["unattended"] == [str(own)]
    assert await _runs(api, foreign) == []
    assert len(await _runs(api, own)) == 1


async def test_release_without_confirmation_writes_nothing(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "e3")
    trading = _trading(account, FakeExchangeAdapter())
    api: Api = await api_factory(host_id="e3", trading=trading)
    assert (await _post(api, f"/system/accounts/{account}/emergency-stop")).status_code == 202
    phrase = release_emergency_phrase(await _name(api, account))
    refused = await _post(api, f"/system/accounts/{account}/emergency-stop/release")
    assert refused.status_code == 403
    error = error_of(refused)
    assert error["code"] == "CONFIRMATION_REQUIRED"
    assert error["details"]["phrase"] == phrase
    assert error["details"]["action"] == "emergency.release"
    assert await api.audit("emergency.release", account_id=account) == []
    assert [row.status for row in await _runs(api, account)] == ["RUNNING"]

    wrong_phrase = await _post(
        api, f"/system/accounts/{account}/emergency-stop/release", phrase="RELEASE EMERGENCY other"
    )
    assert wrong_phrase.status_code == 403
    assert error_of(wrong_phrase)["code"] == "CONFIRMATION_INVALID"
    wrong = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase, token=API_TOKEN)
    assert wrong.status_code == 403
    assert error_of(wrong)["code"] == "CONFIRMATION_INVALID"
    assert await api.audit("emergency.release", account_id=account) == []


async def test_release_of_a_running_stop_is_refused_after_confirmation(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "e4")
    api: Api = await api_factory(host_id="e4", trading=_trading(account, FakeExchangeAdapter()))
    assert (await _post(api, f"/system/accounts/{account}/emergency-stop")).status_code == 202
    phrase = release_emergency_phrase(await _name(api, account))
    key = f"release-{uuid.uuid4()}"
    refused = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase, key=key)
    assert refused.status_code == 409, refused.text
    assert error_of(refused)["details"]["reason"] == "not_completed"
    assert CONFIRM_TOKEN not in refused.text
    audit = await api.audit("emergency.release", account_id=account)
    assert len(audit) == 1
    assert audit[0].confirmed is True
    assert audit[0].request["phrase"] == phrase
    assert CONFIRM_TOKEN not in str(audit[0].request)
    runs = await _runs(api, account)
    assert runs[0].status == "RUNNING"
    assert runs[0].confirmed_audit_id is None
    replay = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase, key=key)
    assert replay.status_code == 409
    assert len(await api.audit("emergency.release", account_id=account)) == 1


async def test_release_before_the_account_is_assembled_does_not_ask_for_confirmation(
    api_factory: Any, engine: Any
) -> None:
    account = await _account(engine, "e5")
    api: Api = await api_factory(host_id="e5", trading=FakeTrading())
    assert (await _post(api, f"/system/accounts/{account}/emergency-stop")).status_code == 202
    phrase = release_emergency_phrase(await _name(api, account))
    refused = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase)
    assert refused.status_code == 409
    assert error_of(refused)["code"] == "ACCOUNT_NOT_ASSEMBLED"
    assert await api.audit("emergency.release", account_id=account) == []


async def test_confirmed_release_after_completion(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "e6")
    api: Api = await api_factory(host_id="e6", trading=_trading(account, FakeExchangeAdapter()))
    started = await _post(api, f"/system/accounts/{account}/emergency-stop")
    assert started.status_code == 202, started.text
    run_id = uuid.UUID(started.json()["run_id"])
    async with api.engine.begin() as conn:
        started_at = (
            await conn.execute(select(EmergencyRun.started_at_ms).where(EmergencyRun.id == run_id))
        ).scalar_one()
        await conn.execute(
            update(EmergencyRun)
            .where(EmergencyRun.id == run_id)
            .values(status="COMPLETED", completed_at_ms=started_at, current_step=6)
        )
        await conn.execute(
            update(SystemState).where(SystemState.account_id == account).values(last_reconcile_at_ms=started_at + 1)
        )
    phrase = release_emergency_phrase(await _name(api, account))
    released = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase)
    assert released.status_code == 200, released.text
    body = released.json()
    assert body["run_id"] == str(run_id)
    assert body["left"] == []
    runs = await _runs(api, account)
    assert runs[0].status == "RELEASED"
    assert runs[0].confirmed_audit_id is not None
    async with api.engine.connect() as conn:
        state = (
            await conn.execute(select(SystemState.emergency_run_id).where(SystemState.account_id == account))
        ).scalar_one()
    assert state is None

    # Запис уже використано: новий вихід не приймає новий аудит, бо запуску більше немає.
    again = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase)
    assert again.status_code == 409
    assert error_of(again)["details"]["reason"] == "no_active_run"


async def test_confirmation_older_than_completion_is_rejected(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "e7")
    api: Api = await api_factory(host_id="e7", trading=_trading(account, FakeExchangeAdapter()))
    started = await _post(api, f"/system/accounts/{account}/emergency-stop")
    run_id = uuid.UUID(started.json()["run_id"])
    async with api.engine.begin() as conn:
        await conn.execute(
            update(EmergencyRun)
            .where(EmergencyRun.id == run_id)
            .values(status="COMPLETED", completed_at_ms=9_000_000_000_000, current_step=6)
        )
    phrase = release_emergency_phrase(await _name(api, account))
    refused = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase)
    assert refused.status_code == 403, refused.text
    assert error_of(refused)["code"] == "CONFIRMATION_INVALID"
    assert error_of(refused)["details"]["reason"] == "confirmation_rejected"
    assert (await _runs(api, account))[0].status == "COMPLETED"
    assert (await _runs(api, account))[0].confirmed_audit_id is None


async def test_halt_release_and_reanchor_need_confirmation(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "e8")
    api: Api = await api_factory(host_id="e8", trading=_trading(account, FakeExchangeAdapter()))
    name = await _name(api, account)
    halt = await _post(api, f"/risk/accounts/{account}/halt/release")
    assert halt.status_code == 403
    assert error_of(halt)["details"]["phrase"] == release_halt_phrase(name)
    assert await api.audit("risk.halted.release", account_id=account) == []

    wrong = await _post(api, f"/risk/accounts/{account}/halt/release", phrase="RELEASE HALT other", token=API_TOKEN)
    assert wrong.status_code == 403
    assert error_of(wrong)["code"] == "CONFIRMATION_INVALID"
    assert await api.audit("risk.halted.release", account_id=account) == []

    not_halted = await _post(api, f"/risk/accounts/{account}/halt/release", phrase=release_halt_phrase(name))
    assert not_halted.status_code == 409, not_halted.text
    assert error_of(not_halted)["details"]["reason"] == "not_halted"
    assert len(await api.audit("risk.halted.release", account_id=account)) == 1

    anchors_refused = await _post(api, f"/risk/accounts/{account}/anchors/reset")
    assert anchors_refused.status_code == 403
    assert error_of(anchors_refused)["details"]["phrase"] == reset_anchors_phrase(name)
    assert await api.audit("risk.anchors.reset", account_id=account) == []

    reset = await _post(api, f"/risk/accounts/{account}/anchors/reset", phrase=reset_anchors_phrase(name))
    assert reset.status_code == 200, reset.text
    assert reset.json()["equity"] == "10000"
    assert CONFIRM_TOKEN not in reset.text
    async with api.engine.connect() as conn:
        count = (
            await conn.execute(
                select(func.count()).select_from(EquitySnapshot).where(EquitySnapshot.account_id == account)
            )
        ).scalar_one()
    assert count == 1
    audit = await api.audit("risk.anchors.reset", account_id=account)
    assert len(audit) == 1
    assert audit[0].confirmed is True
    assert audit[0].request["phrase"] == reset_anchors_phrase(name)


async def test_release_all_without_an_active_run_does_not_ask_for_confirmation(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "e9")
    api: Api = await api_factory(host_id="e9", trading=_trading(account, FakeExchangeAdapter()))
    refused = await _post(api, "/system/emergency-stop/release", phrase="RELEASE EMERGENCY ALL")
    assert refused.status_code == 409
    assert error_of(refused)["details"]["reason"] == "no_active_run"
    assert await api.audit("emergency.release", account_id=account) == []


async def _mark_completed(api: Api, account: uuid.UUID, run_id: uuid.UUID) -> None:
    async with api.engine.begin() as conn:
        started_at = (
            await conn.execute(select(EmergencyRun.started_at_ms).where(EmergencyRun.id == run_id))
        ).scalar_one()
        await conn.execute(
            update(EmergencyRun)
            .where(EmergencyRun.id == run_id)
            .values(status="COMPLETED", completed_at_ms=started_at, current_step=6)
        )
        await conn.execute(
            update(SystemState).where(SystemState.account_id == account).values(last_reconcile_at_ms=started_at + 1)
        )


async def test_release_all_skips_an_unassembled_account_without_a_500(api_factory: Any, engine: Any) -> None:
    host = "eb"
    attended = await _account(engine, host)
    other = await _account(engine, host)
    api: Api = await api_factory(host_id=host, trading=_trading(attended, FakeExchangeAdapter()))
    started = await _post(api, f"/system/accounts/{attended}/emergency-stop")
    assert started.status_code == 202, started.text
    assert started.json()["unattended"] is False
    other_started = await _post(api, f"/system/accounts/{other}/emergency-stop")
    assert other_started.status_code == 202
    assert other_started.json()["unattended"] is True
    await _mark_completed(api, attended, uuid.UUID(started.json()["run_id"]))
    await _mark_completed(api, other, uuid.UUID(other_started.json()["run_id"]))
    released = await _post(api, "/system/emergency-stop/release", phrase="RELEASE EMERGENCY ALL")
    assert released.status_code == 409, released.text
    error = error_of(released)
    assert error["code"] == "COMMAND_REFUSED"
    assert error["details"]["reason"] == "partial"
    assert error["details"]["skipped"] == [str(other)]
    assert error["details"]["released"][0]["account_id"] == str(attended)
    assert (await _runs(api, attended))[0].status == "RELEASED"
    assert (await _runs(api, other))[0].status == "COMPLETED"


async def test_lost_lock_blocks_release_before_the_audit(api_factory: Any, engine: Any) -> None:
    account = await _account(engine, "ea")
    api: Api = await api_factory(
        host_id="ea", trading=_trading(account, FakeExchangeAdapter()), lock=FakeLockState(held=False)
    )
    assert (await _post(api, f"/system/accounts/{account}/emergency-stop")).status_code == 202
    phrase = release_emergency_phrase(await _name(api, account))
    refused = await _post(api, f"/system/accounts/{account}/emergency-stop/release", phrase=phrase)
    assert refused.status_code == 503
    assert error_of(refused)["code"] == "INSTANCE_LOCK_LOST"
    assert await api.audit("emergency.release", account_id=account) == []


async def test_steps_read_the_active_run_and_hide_long_errors(api_factory: Any, engine: Any) -> None:
    api: Api = await api_factory()
    account = await _account(engine)
    missing = await api.get(f"/system/accounts/{uuid.uuid4()}/emergency-stop/steps")
    assert missing.status_code == 404
    assert error_of(missing)["code"] == "ACCOUNT_NOT_FOUND"
    empty = await api.get(f"/system/accounts/{account}/emergency-stop/steps")
    assert empty.status_code == 200, empty.text
    assert empty.json() == {
        "account_id": str(account),
        "run_id": None,
        "status": None,
        "current_step": None,
        "truncated": False,
        "steps": [],
    }
    async with engine.begin() as conn:
        run = (
            await conn.execute(
                insert(EmergencyRun).values(account_id=account, trigger="UI", current_step=3).returning(EmergencyRun.id)
            )
        ).scalar_one()
        await conn.execute(
            insert(EmergencyStep).values(
                run_id=run,
                step_no=2,
                attempt=1,
                status="FAILED",
                error="cancel_incomplete",
                started_at_ms=1_000,
                finished_at_ms=1_100,
            )
        )
        await conn.execute(
            insert(EmergencyStep).values(
                run_id=run,
                step_no=3,
                attempt=1,
                status="FAILED",
                error="connection reset by peer",
                started_at_ms=1_200,
                finished_at_ms=1_300,
            )
        )
        await conn.execute(
            insert(EmergencyStep).values(
                run_id=run,
                step_no=3,
                attempt=2,
                status="STARTED",
                started_at_ms=1_400,
            )
        )
    body = (await api.get(f"/system/accounts/{account}/emergency-stop/steps")).json()
    assert (body["run_id"], body["status"], body["current_step"], body["truncated"]) == (str(run), "RUNNING", 3, False)
    assert [(step["step_no"], step["attempt"], step["error"]) for step in body["steps"]] == [
        (2, 1, "cancel_incomplete"),
        (3, 1, None),
        (3, 2, None),
    ]
