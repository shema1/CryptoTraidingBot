"""Підтвердження людиною небезпечних дій `/bots` з БД (T6.2 1/4, рішення 0054): старт Live, pending-модель і відкат
Live-бота, ручне зняття причин паузи «лише вручну», вихід з `ERROR`, звірка `drift_checks` у старті.

Харнес — `tests/api/test_bots_db.py` (`_make`, `World`): дані комітяться, кожен тест створює свої акаунти й боти.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Iterator
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine

from app.api.confirm import resume_live_phrase, rollback_live_phrase, start_live_phrase, swap_live_phrase
from app.api.confirm_guard import CONFIRM_LOCKOUT_MS, CONFIRM_MAX_FAILURES
from app.api.models import AuditLog
from app.core.clock import FakeClock, SystemClock, now_ms, use_clock
from app.ml.models import DriftCheck
from app.trading.models import Bot, BotModelSwap, BotStart
from tests.api.fakes import API_TOKEN, CONFIRM_TOKEN
from tests.api.test_bots_db import AUTH, World, _error, _make, _settings
from tests.db.dbutil import make_engine
from tests.db.factories import SYMBOL

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

DAY_MS = 86_400_000


@pytest.fixture(autouse=True)
def real_clock(fake_clock: FakeClock) -> Iterator[None]:
    with use_clock(SystemClock()):
        yield


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(migrated_db)
    try:
        yield eng
    finally:
        await eng.dispose()


@pytest_asyncio.fixture
async def make(engine: AsyncEngine) -> AsyncIterator[Any]:
    clients: list[httpx.AsyncClient] = []

    async def factory(**kw: Any) -> World:
        return await _make(engine, clients, **kw)

    try:
        yield factory
    finally:
        for client in clients:
            await client.aclose()


async def _confirmed(
    world: World, method: str, path: str, *, phrase: str, token: str = CONFIRM_TOKEN, **kw: Any
) -> httpx.Response:
    headers = {
        **AUTH,
        "Idempotency-Key": str(uuid.uuid4()),
        "X-Confirm-Token": token,
        "X-Confirm-Phrase": quote(phrase, safe=""),
    }
    return await world.client.request(method, path, headers=headers, **kw)


async def _audit_rows(world: World, action: str) -> list[Any]:
    async with world.sessions() as session:
        stmt = select(AuditLog).where(AuditLog.action == action, AuditLog.bot_id == world.bot).order_by(AuditLog.id)
        return list((await session.scalars(stmt)).all())


async def _swap_rows(world: World) -> list[Any]:
    async with world.engine.connect() as conn:
        return list(
            (
                await conn.execute(
                    select(BotModelSwap.kind, BotModelSwap.model_version).where(BotModelSwap.bot_id == world.bot)
                )
            ).all()
        )


def _no_secret_in(rows: list[Any]) -> None:
    for row in rows:
        text = repr((row.target, row.reason, row.request, row.result))
        assert CONFIRM_TOKEN not in text
        assert API_TOKEN not in text


async def _drift_check(world: World, *, day: int, paused: bool, model: str | None = None) -> None:
    await world.sql(
        insert(DriftCheck).values(
            model_version=model or world.model,
            day_ms=day * DAY_MS,
            outcome="MEASURED",
            reason=None,
            max_psi=Decimal("0.4") if paused else Decimal("0.01"),
            breach=paused,
            breach_streak=3 if paused else 0,
            paused=paused,
            details={"pause_cause": "BREACH_STREAK"} if paused else {},
            checked_at_ms=now_ms(),
        )
    )


# --- старт Live ---


async def test_live_start_asks_for_the_phrase_then_starts_with_one_confirmed_audit(make: Any) -> None:
    world = await make(mode="live")
    phrase = f"START LIVE {SYMBOL} {world.model}"
    asked = await world.call("POST", f"/bots/{world.bot}/start")
    assert asked.status_code == 403
    assert _error(asked)["code"] == "CONFIRMATION_REQUIRED"
    assert _error(asked)["details"] == {"action": "bot.start.live", "phrase": phrase}
    assert await _audit_rows(world, "bot.start.live") == []

    response = await _confirmed(world, "POST", f"/bots/{world.bot}/start", phrase=phrase)
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "STARTING"
    confirmed = await _audit_rows(world, "bot.start.live")
    assert [(r.confirmed, r.target, r.account_id, r.request) for r in confirmed] == [
        (True, world.model, world.account, {"phrase": phrase})
    ]
    async with world.engine.connect() as conn:
        used = (await conn.execute(select(BotStart.confirmed_audit_id).where(BotStart.bot_id == world.bot))).all()
    assert [r.confirmed_audit_id for r in used] == [confirmed[0].id]
    assert [r.target for r in await world.audit("bot.start")] == [world.model]
    _no_secret_in(confirmed + await _audit_rows(world, "bot.start"))


async def test_live_start_replay_with_the_same_key_starts_once(make: Any) -> None:
    world = await make(mode="live")
    headers = {
        **AUTH,
        "Idempotency-Key": f"live-{uuid.uuid4()}",
        "X-Confirm-Token": CONFIRM_TOKEN,
        "X-Confirm-Phrase": quote(f"START LIVE {SYMBOL} {world.model}", safe=""),
    }
    first = await world.client.post(f"/bots/{world.bot}/start", headers=headers)
    second = await world.client.post(f"/bots/{world.bot}/start", headers=headers)
    assert first.status_code == second.status_code == 200
    assert second.headers["Idempotency-Replayed"] == "true"
    assert await world.starts() == 1
    assert len(await _audit_rows(world, "bot.start.live")) == 1


@pytest.mark.parametrize(
    ("token", "phrase"),
    [
        (API_TOKEN, "START LIVE {symbol} {model}"),
        (CONFIRM_TOKEN + "x", "START LIVE {symbol} {model}"),
        (CONFIRM_TOKEN, "START LIVE {symbol} other-model"),
        (CONFIRM_TOKEN, "START DEMO {symbol} {model}"),
    ],
    ids=["api-token", "wrong-token", "other-model", "other-action"],
)
async def test_live_start_with_wrong_confirmation_is_403_and_nothing_written(
    make: Any, token: str, phrase: str
) -> None:
    world = await make(mode="live")
    response = await _confirmed(
        world, "POST", f"/bots/{world.bot}/start", phrase=phrase.format(symbol=SYMBOL, model=world.model), token=token
    )
    assert response.status_code == 403
    assert _error(response)["code"] == "CONFIRMATION_INVALID"
    assert CONFIRM_TOKEN not in response.text
    assert (await world.row()).status == "STOPPED"
    assert await world.starts() == 0
    assert await _audit_rows(world, "bot.start.live") == []


async def test_live_start_without_confirm_token_configured_is_503(make: Any) -> None:
    world = await make(mode="live", settings=_settings().model_copy(update={"confirm_token": None}))
    response = await _confirmed(world, "POST", f"/bots/{world.bot}/start", phrase=f"START LIVE {SYMBOL} {world.model}")
    assert response.status_code == 503
    assert _error(response)["code"] == "CONFIRMATION_UNAVAILABLE"
    assert (await world.row()).status == "STOPPED"


async def test_demo_start_ignores_confirmation_headers(make: Any) -> None:
    world = await make()
    response = await _confirmed(world, "POST", f"/bots/{world.bot}/start", phrase="anything", token=API_TOKEN)
    assert response.status_code == 200, response.text
    assert await _audit_rows(world, "bot.start.live") == []


async def test_live_start_of_a_running_bot_is_409_without_asking(make: Any) -> None:
    world = await make(mode="live", status="RUNNING")
    before = await _audit_rows(world, "bot.start.live")  # підтвердження, з яким фабрика «запустила» бота
    response = await world.call("POST", f"/bots/{world.bot}/start")
    assert (response.status_code, _error(response)["details"]["reason"]) == (409, "not_stopped")
    assert [r.id for r in await _audit_rows(world, "bot.start.live")] == [r.id for r in before]


async def test_start_is_refused_while_the_model_is_paused_by_drift(make: Any) -> None:
    world = await make(mode="live")
    await _drift_check(world, day=20_000, paused=True)
    response = await _confirmed(world, "POST", f"/bots/{world.bot}/start", phrase=f"START LIVE {SYMBOL} {world.model}")
    assert response.status_code == 409
    error = _error(response)
    assert (error["details"]["reason"], error["details"]["pause_cause"]) == ("drift_paused", "BREACH_STREAK")
    assert (await world.row()).status == "STOPPED"
    assert await world.starts() == 0  # підтвердження лишилося невикористаним


# --- pending-модель Live ---


async def test_live_pending_model_set_with_confirmation(make: Any) -> None:
    world = await make(mode="live", status="RUNNING")
    other = await world.extra_model(status="APPROVED")
    path = f"/bots/{world.bot}/pending-model"
    asked = await world.call("PUT", path, json={"model_version": other})
    assert (asked.status_code, _error(asked)["details"]["phrase"]) == (403, f"SWAP LIVE {SYMBOL} {other}")

    response = await _confirmed(world, "PUT", path, phrase=f"SWAP LIVE {SYMBOL} {other}", json={"model_version": other})
    assert response.status_code == 200, response.text
    assert response.json()["pending_model_version"] == other
    confirmed = await _audit_rows(world, "bot.model.swap.live")
    assert [(r.confirmed, r.target) for r in confirmed] == [(True, other)]
    async with world.engine.connect() as conn:
        swaps = (
            await conn.execute(
                select(BotModelSwap.kind, BotModelSwap.confirmed_audit_id).where(BotModelSwap.bot_id == world.bot)
            )
        ).all()
    assert [(s.kind, s.confirmed_audit_id) for s in swaps] == [("SET", confirmed[0].id)]
    _no_secret_in(confirmed)


async def test_live_pending_model_refusals_come_before_asking(make: Any) -> None:
    world = await make(mode="live", status="RUNNING")
    same = await world.call("PUT", f"/bots/{world.bot}/pending-model", json={"model_version": world.model})
    assert (same.status_code, _error(same)["details"]["reason"]) == (409, "same_model")
    stopped = await make(mode="live")
    other = await stopped.extra_model(status="APPROVED")
    response = await stopped.call("PUT", f"/bots/{stopped.bot}/pending-model", json={"model_version": other})
    assert (response.status_code, _error(response)["details"]["reason"]) == (409, "stopped")
    assert await _audit_rows(world, "bot.model.swap.live") == []
    assert await _audit_rows(stopped, "bot.model.swap.live") == []


async def test_live_rollback_with_confirmation(make: Any) -> None:
    world = await make(mode="live", status="RUNNING")
    previous = world.model
    current = await world.extra_model(status="APPROVED")
    # Pending Live — лише з рядком `bot_model_swaps` (тригер БД): ставимо через API, а перемикання — як MODEL_SWAP.
    swap_phrase = f"SWAP LIVE {SYMBOL} {current}"
    put = await _confirmed(
        world, "PUT", f"/bots/{world.bot}/pending-model", phrase=swap_phrase, json={"model_version": current}
    )
    assert put.status_code == 200, put.text
    await world.sql(
        update(Bot)
        .where(Bot.id == world.bot)
        .values(model_version=current, pending_model_version=None, previous_model_version=previous)
    )
    path = f"/bots/{world.bot}/pending-model/rollback"
    asked = await world.call("POST", path)
    assert (asked.status_code, _error(asked)["details"]["phrase"]) == (403, f"ROLLBACK LIVE {SYMBOL} {previous}")
    response = await _confirmed(world, "POST", path, phrase=f"ROLLBACK LIVE {SYMBOL} {previous}")
    assert response.status_code == 200, response.text
    assert response.json()["pending_model_version"] == previous
    rows = await _audit_rows(world, "bot.model.swap.live")
    assert [(r.confirmed, r.target, r.request["kind"]) for r in rows] == [
        (True, current, "SET"),
        (True, previous, "ROLLBACK"),
    ]


@pytest.mark.parametrize("command", ["set", "rollback"])
async def test_live_pending_with_wrong_token_is_403_and_nothing_written(make: Any, command: str) -> None:
    world = await make(mode="live", status="RUNNING")
    target = await world.extra_model(status="APPROVED")
    if command == "rollback":
        # Попередня модель — як після перемикання (pending Live — лише через підтверджений API, тригер БД).
        put = await _confirmed(
            world,
            "PUT",
            f"/bots/{world.bot}/pending-model",
            phrase=swap_live_phrase(SYMBOL, target),
            json={"model_version": target},
        )
        assert put.status_code == 200, put.text
        await world.sql(
            update(Bot)
            .where(Bot.id == world.bot)
            .values(model_version=target, pending_model_version=None, previous_model_version=world.model)
        )
        target = world.model
    swaps_before = await _swap_rows(world)
    audits_before = len(await _audit_rows(world, "bot.model.swap.live"))
    if command == "set":
        response = await _confirmed(
            world,
            "PUT",
            f"/bots/{world.bot}/pending-model",
            phrase=swap_live_phrase(SYMBOL, target),
            token=API_TOKEN,
            json={"model_version": target},
        )
    else:
        response = await _confirmed(
            world,
            "POST",
            f"/bots/{world.bot}/pending-model/rollback",
            phrase=rollback_live_phrase(SYMBOL, target),
            token=API_TOKEN,
        )
    assert (response.status_code, _error(response)["code"]) == (403, "CONFIRMATION_INVALID")
    assert API_TOKEN not in response.text
    assert await _swap_rows(world) == swaps_before
    assert len(await _audit_rows(world, "bot.model.swap.live")) == audits_before
    async with world.engine.connect() as conn:
        assert await conn.scalar(select(Bot.pending_model_version).where(Bot.id == world.bot)) is None


async def test_pending_to_a_model_paused_by_drift_is_409(make: Any) -> None:
    """Рев'ю T6.2: модель на паузі drift не стає pending (а отже й моделлю бота через MODEL_SWAP)."""
    world = await make(mode="live", status="RUNNING")
    other = await world.extra_model(status="APPROVED")
    await _drift_check(world, day=20_000, paused=True, model=other)
    response = await _confirmed(
        world,
        "PUT",
        f"/bots/{world.bot}/pending-model",
        phrase=swap_live_phrase(SYMBOL, other),
        json={"model_version": other},
    )
    assert (response.status_code, _error(response)["details"]["reason"]) == (409, "drift_paused")
    assert await _swap_rows(world) == []


async def test_repeated_wrong_tokens_lock_confirmations_with_429(make: Any) -> None:
    """Перебір `CONFIRM_TOKEN` (рев'ю T6.2): після `CONFIRM_MAX_FAILURES` невдалих токенів поспіль — 429
    `CONFIRMATION_LOCKED` і `Retry-After`, навіть з правильним токеном; бот не стартує."""
    world = await make(mode="live")
    path = f"/bots/{world.bot}/start"
    phrase = start_live_phrase(SYMBOL, world.model)
    for _ in range(CONFIRM_MAX_FAILURES):
        wrong = await _confirmed(world, "POST", path, phrase=phrase, token=API_TOKEN)
        assert _error(wrong)["code"] == "CONFIRMATION_INVALID"
    locked = await _confirmed(world, "POST", path, phrase=phrase)
    assert (locked.status_code, _error(locked)["code"]) == (429, "CONFIRMATION_LOCKED")
    # Справжній монотонний годинник: від 5-ї невдачі минув якийсь час — межі, а не точне значення.
    left_ms = _error(locked)["details"]["retry_after_ms"]
    assert 0 < left_ms <= CONFIRM_LOCKOUT_MS
    assert int(locked.headers["Retry-After"]) == -(-left_ms // 1000)
    assert (await world.row()).status == "STOPPED"
    assert await world.starts() == 0
    assert await _audit_rows(world, "bot.start.live") == []


# --- ручне зняття причин паузи ---


async def test_demo_release_of_the_last_reason_resumes_and_writes_audit(make: Any) -> None:
    world = await make(status="PAUSED", reasons=("UNKNOWN_POSITION",))
    response = await world.call("DELETE", f"/bots/{world.bot}/pause-reasons/UNKNOWN_POSITION")
    assert response.status_code == 200, response.text
    assert (response.json()["status"], response.json()["pause_reasons"]) == ("RUNNING", [])
    assert [r.target for r in await world.audit("bot.pause_reason.release")] == ["UNKNOWN_POSITION"]


async def test_release_keeps_other_reasons_and_absent_reason_is_a_no_op(make: Any) -> None:
    world = await make(status="PAUSED", reasons=("FOREIGN_HOST_ORDERS", "MANUAL"))
    response = await world.call("DELETE", f"/bots/{world.bot}/pause-reasons/FOREIGN_HOST_ORDERS")
    assert (response.json()["status"], response.json()["pause_reasons"]) == ("PAUSED", ["MANUAL"])
    again = await world.call("DELETE", f"/bots/{world.bot}/pause-reasons/FOREIGN_HOST_ORDERS")
    assert (again.status_code, again.json()["pause_reasons"]) == (200, ["MANUAL"])
    assert len(await world.audit("bot.pause_reason.release")) == 1


@pytest.mark.parametrize("reason", ["MANUAL", "DAILY_LOSS", "NOPE"])
async def test_release_of_other_reasons_is_422(make: Any, reason: str) -> None:
    world = await make(status="PAUSED", reasons=("MANUAL",))
    response = await world.call("DELETE", f"/bots/{world.bot}/pause-reasons/{reason}")
    assert (response.status_code, _error(response)["code"]) == (422, "VALIDATION_ERROR")
    assert (await world.row()).pause_reasons == ["MANUAL"]


async def test_release_of_unknown_bot_is_404_and_without_trading_process_503(make: Any) -> None:
    world = await make(status="PAUSED", reasons=("DRIFT",))
    missing = await world.call("DELETE", f"/bots/{uuid.uuid4()}/pause-reasons/DRIFT")
    assert (missing.status_code, _error(missing)["code"]) == (404, "BOT_NOT_FOUND")
    offline = await make(status="PAUSED", reasons=("DRIFT",), trading=False)
    response = await offline.call("DELETE", f"/bots/{offline.bot}/pause-reasons/DRIFT")
    assert (response.status_code, _error(response)["code"]) == (503, "TRADING_UNAVAILABLE")
    assert (await offline.row()).pause_reasons == ["DRIFT"]


async def test_drift_is_not_released_while_the_model_is_paused_by_drift(make: Any) -> None:
    world = await make(status="PAUSED", reasons=("DRIFT",))
    await _drift_check(world, day=20_000, paused=True)
    response = await world.call("DELETE", f"/bots/{world.bot}/pause-reasons/DRIFT")
    assert (response.status_code, _error(response)["details"]["reason"]) == (409, "drift_paused")
    assert (await world.row()).pause_reasons == ["DRIFT"]
    await _drift_check(world, day=20_001, paused=False)
    released = await world.call("DELETE", f"/bots/{world.bot}/pause-reasons/DRIFT")
    assert (released.status_code, released.json()["status"]) == (200, "RUNNING")


async def test_live_release_asks_for_confirmation_bound_to_the_bot_version(make: Any) -> None:
    world = await make(mode="live", status="PAUSED", reasons=("MODEL_UNDERPERFORMS",))
    path = f"/bots/{world.bot}/pause-reasons/MODEL_UNDERPERFORMS"
    phrase = f"RESUME LIVE {SYMBOL} MODEL_UNDERPERFORMS"
    asked = await world.call("DELETE", path)
    assert (asked.status_code, _error(asked)["code"]) == (403, "CONFIRMATION_REQUIRED")
    assert _error(asked)["details"]["phrase"] == phrase
    assert (await world.row()).pause_reasons == ["MODEL_UNDERPERFORMS"]
    version = (await world.get(f"/bots/{world.bot}")).json()["version"]

    response = await _confirmed(world, "DELETE", path, phrase=phrase)
    assert response.status_code == 200, response.text
    assert (response.json()["status"], response.json()["pause_reasons"]) == ("RUNNING", [])
    confirmed = await _audit_rows(world, "bot.pause_reason.release.live")
    assert [(r.confirmed, r.target) for r in confirmed] == [(True, f"MODEL_UNDERPERFORMS@{version}")]
    assert [r.target for r in await world.audit("bot.pause_reason.release")] == ["MODEL_UNDERPERFORMS"]
    _no_secret_in(confirmed)


async def test_live_drift_release_is_confirmed_and_checked_against_the_drift_series(make: Any) -> None:
    """Live-зняття `DRIFT`: підтвердження людини, потім звірка серії drift. Серія триває — 409 `drift_paused`, а
    підтвердження лишається невикористаним (наступна спроба — новим); серію перервано — бот відновлюється."""
    world = await make(mode="live", status="PAUSED", reasons=("DRIFT",))
    path = f"/bots/{world.bot}/pause-reasons/DRIFT"
    phrase = resume_live_phrase(SYMBOL, "DRIFT")
    await _drift_check(world, day=20_000, paused=True)
    asked = await world.call("DELETE", path)
    assert (asked.status_code, _error(asked)["details"]["phrase"]) == (403, phrase)
    refused = await _confirmed(world, "DELETE", path, phrase=phrase)
    assert (refused.status_code, _error(refused)["details"]["reason"]) == (409, "drift_paused")
    assert (await world.row()).pause_reasons == ["DRIFT"]
    await _drift_check(world, day=20_001, paused=False)
    released = await _confirmed(world, "DELETE", path, phrase=phrase)
    assert released.status_code == 200, released.text
    assert (released.json()["status"], released.json()["pause_reasons"]) == ("RUNNING", [])
    confirmed = await _audit_rows(world, "bot.pause_reason.release.live")
    assert [r.confirmed for r in confirmed] == [True, True]
    assert [r.target for r in await world.audit("bot.pause_reason.release")] == ["DRIFT"]


async def test_live_release_with_wrong_phrase_is_403(make: Any) -> None:
    world = await make(mode="live", status="PAUSED", reasons=("UNKNOWN_POSITION",))
    response = await _confirmed(
        world, "DELETE", f"/bots/{world.bot}/pause-reasons/UNKNOWN_POSITION", phrase=f"RESUME LIVE {SYMBOL} DRIFT"
    )
    assert (response.status_code, _error(response)["code"]) == (403, "CONFIRMATION_INVALID")
    assert (await world.row()).pause_reasons == ["UNKNOWN_POSITION"]


async def test_live_release_of_absent_reason_needs_no_confirmation(make: Any) -> None:
    world = await make(mode="live", status="PAUSED", reasons=("MANUAL",))
    response = await world.call("DELETE", f"/bots/{world.bot}/pause-reasons/DRIFT")
    assert (response.status_code, response.json()["pause_reasons"]) == (200, ["MANUAL"])
    assert await _audit_rows(world, "bot.pause_reason.release.live") == []


# --- вихід з ERROR ---


async def test_bot_leaves_error_through_stop_without_confirmation(make: Any) -> None:
    world = await make(mode="live", status="ERROR")
    response = await world.call("POST", f"/bots/{world.bot}/stop")
    assert (response.status_code, response.json()["status"]) == (200, "STOPPED")
    assert len(await world.audit("bot.stop")) == 1
