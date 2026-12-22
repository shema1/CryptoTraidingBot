"""Групи `/bots`, `/positions`, `/orders` з БД (T6.1, частина 2): створення, список, картка, команди бота,
pending-модель, `audit_log`, ідемпотентність, відмови (ТЗ §6, §16).

Дані комітяться (доменні операції відкривають власні транзакції); кожен тест створює свої акаунти й боти і фільтрує
списки за `account_id`. Запити — через `httpx.AsyncClient` у циклі подій тесту (async-движок прив'язаний до нього).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy import Text, func, insert, select, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.models import AuditLog
from app.core.clock import FakeClock, SystemClock, now_ms, use_clock
from app.core.config import Settings
from app.exchange.key_check import key_fingerprint
from app.exchange.models import ExchangeAccount
from app.ml.features import DERIVATIVE_SOURCES, SOURCE_LIQUIDATIONS, feature_columns
from app.ml.models import ModelArtifact
from app.trading.models import Bot, BotStart, Position
from tests.api.fakes import API_TOKEN, BASE_URL, FakeLockState, FakeTrading, make_app, make_settings
from tests.db.dbutil import make_engine
from tests.db.factories import SYMBOL, make_account, make_bot, make_order, position_values
from tests.risk.gate_world import insert_model

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOST = "t6"
KEY = "T6keyForApiBotsTest01"
SECRET = "T6secretForApiBotsTest0123456789"  # noqa: S105 — вигаданий рядок
OTHER_SYMBOL = "ETH/USDT:USDT"
AUTH = {"Authorization": f"Bearer {API_TOKEN}"}


def _settings() -> Settings:
    values: dict[str, Any] = {"host_id": HOST}
    for mode in ("demo", "testnet", "live"):
        values[f"bybit_{mode}_api_key"] = SecretStr(KEY)
        values[f"bybit_{mode}_api_secret"] = SecretStr(SECRET)
    return make_settings(**values)


async def _loaded(session: AsyncSession, model_version: str) -> object:
    """Підставний `load_registered_model`: файлів моделі в тестовій БД немає (межа — файли артефакту)."""
    sources = frozenset(DERIVATIVE_SOURCES) - {SOURCE_LIQUIDATIONS}
    return SimpleNamespace(
        metadata={"label_type": "meta", "recipe": {"feature_columns": list(feature_columns(sources))}}
    )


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


@dataclass
class World:
    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    client: httpx.AsyncClient
    account: uuid.UUID
    bot: uuid.UUID
    model: str
    mode: str

    async def call(self, method: str, path: str, *, key: str | None = None, **kw: Any) -> httpx.Response:
        headers = {**AUTH, "Idempotency-Key": key or str(uuid.uuid4())}
        return await self.client.request(method, path, headers=headers, **kw)

    async def get(self, path: str, **kw: Any) -> httpx.Response:
        return await self.client.get(path, headers=AUTH, **kw)

    async def sql(self, stmt: Any) -> Any:
        async with self.engine.begin() as conn:
            return await conn.execute(stmt)

    async def row(self, bot: uuid.UUID | None = None) -> Any:
        async with self.engine.connect() as conn:
            return (
                await conn.execute(
                    select(Bot.status, Bot.pause_reasons, Bot.pending_model_version, Bot.previous_model_version).where(
                        Bot.id == (bot or self.bot)
                    )
                )
            ).one()

    async def audit(self, action: str, bot: uuid.UUID | None = None) -> list[Any]:
        async with self.engine.connect() as conn:
            return list(
                (
                    await conn.execute(
                        select(
                            AuditLog.confirmed, AuditLog.idempotency_key, AuditLog.target, AuditLog.account_id
                        ).where(AuditLog.action == action, AuditLog.bot_id == (bot or self.bot))
                    )
                ).all()
            )

    async def starts(self) -> int:
        async with self.engine.connect() as conn:
            return int(
                await conn.scalar(select(func.count()).select_from(BotStart).where(BotStart.bot_id == self.bot)) or 0
            )

    async def extra_model(self, **kw: Any) -> str:
        async with self.engine.begin() as conn:
            return await insert_model(conn, **kw)


async def _make(
    engine: AsyncEngine,
    stack: list[httpx.AsyncClient],
    *,
    mode: str = "demo",
    status: str = "STOPPED",
    reasons: tuple[str, ...] | None = None,
    trading: bool = True,
    assembled: bool = True,
    lock: FakeLockState | None = None,
    settings: Settings | None = None,
) -> World:
    checked_at = now_ms()
    async with engine.begin() as conn:
        # `env_key_set` унікальний, а допуск вимагає саме `BYBIT_<MODE>`: акаунти попередніх тестів звільняють набір.
        await conn.execute(
            update(ExchangeAccount)
            .where(ExchangeAccount.env_key_set == f"BYBIT_{mode.upper()}")
            .values(env_key_set="BYBIT_OLD_" + func.upper(func.left(func.md5(func.cast(ExchangeAccount.id, Text)), 12)))
        )
        account = await make_account(conn, mode, host_id=HOST)
        await conn.execute(
            update(ExchangeAccount)
            .where(ExchangeAccount.id == account)
            .values(
                env_key_set=f"BYBIT_{mode.upper()}",
                key_check_result="OK",
                key_check_at_ms=checked_at,
                key_check_details={"key_fingerprint": key_fingerprint(SecretStr(KEY))},
            )
        )
        model = await insert_model(conn, status="APPROVED" if mode == "live" else "CANDIDATE")
        if reasons is None:
            reasons = ("MANUAL",) if status == "PAUSED" else ()
        bot = await make_bot(conn, account, mode, status=status, model_version=model, pause_reasons=list(reasons))
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    fake = FakeTrading(assembled=frozenset({account}) if assembled else frozenset(), process_started_at_ms=checked_at)
    app = make_app(
        settings=settings or _settings(),
        sessions=sessions,
        trading=fake if trading else None,
        model_loader=_loaded,
        lock=lock,
    )
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL)
    stack.append(client)
    return World(engine=engine, sessions=sessions, client=client, account=account, bot=bot, model=model, mode=mode)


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


def _error(response: httpx.Response) -> dict[str, Any]:
    body = response.json()["error"]
    assert isinstance(body, dict)
    return body


# --- створення ---


async def test_create_bot_is_stopped_with_account_mode_and_audit(make: Any) -> None:
    world = await make()
    key = f"create-{uuid.uuid4()}"
    body = {"account_id": str(world.account), "symbol": SYMBOL, "model_version": world.model, "max_hold_bars": 6}
    response = await world.call("POST", "/bots", key=key, json=body)
    assert response.status_code == 201, response.text
    created = response.json()
    assert (created["status"], created["mode"], created["timeframe"], created["max_hold_bars"]) == (
        "STOPPED",
        "demo",
        "1h",
        6,
    )
    assert created["model_version"] == world.model
    assert created["pause_reasons"] == []
    bot_id = uuid.UUID(created["id"])
    rows = await world.audit("bot.create", bot_id)
    assert len(rows) == 1
    assert (rows[0].confirmed, rows[0].idempotency_key, rows[0].target, rows[0].account_id) == (
        False,
        key,
        world.model,
        world.account,
    )


async def test_create_bot_retry_with_same_key_creates_one_bot(make: Any) -> None:
    world = await make()
    key = f"create-{uuid.uuid4()}"
    body = {"account_id": str(world.account), "symbol": SYMBOL, "model_version": world.model}
    first = await world.call("POST", "/bots", key=key, json=body)
    second = await world.call("POST", "/bots", key=key, json=body)
    assert first.status_code == second.status_code == 201
    assert second.headers["Idempotency-Replayed"] == "true"
    assert second.json() == first.json()
    listed = (await world.get("/bots", params={"account_id": str(world.account)})).json()["items"]
    assert len(listed) == 2  # бот зі світу тесту й один створений


@pytest.mark.parametrize(
    ("override", "status", "code", "reason"),
    [
        ({"account_id": str(uuid.uuid4())}, 404, "ACCOUNT_NOT_FOUND", None),
        ({"model_version": "no-such-model"}, 404, "MODEL_NOT_FOUND", None),
        ({"symbol": OTHER_SYMBOL}, 422, "VALIDATION_ERROR", "model_symbol_mismatch"),
    ],
    ids=["no-account", "no-model", "symbol-mismatch"],
)
async def test_create_bot_refusals(
    make: Any, override: dict[str, Any], status: int, code: str, reason: str | None
) -> None:
    world = await make()
    body = {"account_id": str(world.account), "symbol": SYMBOL, "model_version": world.model, **override}
    response = await world.call("POST", "/bots", json=body)
    assert response.status_code == status
    error = _error(response)
    assert error["code"] == code
    if reason is not None:
        assert error["details"]["reason"] == reason
    listed = (await world.get("/bots", params={"account_id": str(world.account)})).json()["items"]
    assert len(listed) == 1  # нового бота немає


@pytest.mark.parametrize("model_status", ["TRAINED", "RETIRED"])
async def test_create_bot_refuses_model_that_cannot_trade(make: Any, model_status: str) -> None:
    world = await make()
    model = await world.extra_model(status=model_status)
    response = await world.call(
        "POST", "/bots", json={"account_id": str(world.account), "symbol": SYMBOL, "model_version": model}
    )
    assert response.status_code == 422
    assert _error(response)["details"]["reason"] == "model_not_bindable"


@pytest.mark.parametrize("mode", ["demo", "testnet"])
async def test_mechanical_model_makes_a_mechanical_bot_in_demo_and_testnet(make: Any, mode: str) -> None:
    world = await make(mode=mode)
    model = await world.extra_model(status="MECHANICAL")
    response = await world.call(
        "POST", "/bots", json={"account_id": str(world.account), "symbol": SYMBOL, "model_version": model}
    )
    assert response.status_code == 201, response.text
    created = response.json()
    assert (created["mechanical"], created["pending_mechanical"]) == (True, False)
    card = (await world.get(f"/bots/{created['id']}")).json()
    assert card["mechanical"] is True
    listed = (await world.get("/bots", params={"account_id": str(world.account)})).json()["items"]
    assert {item["id"]: item["mechanical"] for item in listed} == {created["id"]: True, str(world.bot): False}


async def test_live_account_never_gets_a_bot_with_a_mechanical_model(make: Any) -> None:
    world = await make(mode="live")
    model = await world.extra_model(status="MECHANICAL")
    response = await world.call(
        "POST", "/bots", json={"account_id": str(world.account), "symbol": SYMBOL, "model_version": model}
    )
    assert response.status_code == 422
    assert _error(response)["details"]["reason"] == "mechanical_model_live"
    listed = (await world.get("/bots", params={"account_id": str(world.account)})).json()["items"]
    assert [item["id"] for item in listed] == [str(world.bot)]


async def test_pending_mechanical_model_is_marked(make: Any) -> None:
    world = await make(status="RUNNING")
    model = await world.extra_model(status="MECHANICAL")
    response = await world.call("PUT", f"/bots/{world.bot}/pending-model", json={"model_version": model})
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["pending_model_version"], body["mechanical"], body["pending_mechanical"]) == (model, False, True)


# --- список, картка, пагінація ---


async def test_list_filters_and_pages_without_losing_or_repeating_bots(make: Any) -> None:
    world = await make()
    ids = {str(world.bot)}
    for _ in range(4):
        response = await world.call(
            "POST", "/bots", json={"account_id": str(world.account), "symbol": SYMBOL, "model_version": world.model}
        )
        ids.add(response.json()["id"])
    seen: list[str] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"account_id": str(world.account), "limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        page = (await world.get("/bots", params=params)).json()
        seen += [item["id"] for item in page["items"]]
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert pages == 3
    assert len(seen) == len(set(seen)) == 5
    assert set(seen) == ids
    assert (await world.get("/bots", params={"account_id": str(world.account), "status": "RUNNING"})).json()[
        "items"
    ] == []
    assert (
        len((await world.get("/bots", params={"account_id": str(world.account), "mode": "demo"})).json()["items"]) == 5
    )


async def test_list_rejects_bad_cursor(make: Any) -> None:
    world = await make()
    response = await world.get("/bots", params={"cursor": "!!!"})
    assert response.status_code == 422
    assert _error(response)["code"] == "VALIDATION_ERROR"


async def test_card_shows_open_position_and_active_orders(make: Any) -> None:
    world = await make(status="RUNNING")
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(Position).values(position_values(world.bot, world.account, entry_price=Decimal("65000.50")))
        )
        await make_order(conn, world.account, "demo", world.bot, state="OPEN")
        await make_order(conn, world.account, "demo", world.bot, state="FILLED", filled_qty=Decimal("0.010"))
    card = (await world.get(f"/bots/{world.bot}")).json()
    assert card["status"] == "RUNNING"
    assert card["account_name"].startswith("acc-")
    assert card["active_orders"] == 1
    assert card["open_position"]["entry_price"] == "65000.50"
    assert card["open_position"]["qty"] == "0.010"
    assert card["open_position"]["protection_status"] == "PROTECTED"


async def test_card_of_unknown_bot_is_404(make: Any) -> None:
    world = await make()
    response = await world.get(f"/bots/{uuid.uuid4()}")
    assert response.status_code == 404
    assert _error(response)["code"] == "BOT_NOT_FOUND"


# --- start ---


async def test_start_demo_bot_goes_to_starting_and_writes_audit(make: Any) -> None:
    world = await make()
    key = f"start-{uuid.uuid4()}"
    response = await world.call("POST", f"/bots/{world.bot}/start", key=key)
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "STARTING"
    assert (await world.row()).status == "STARTING"
    assert await world.starts() == 1
    rows = await world.audit("bot.start")
    assert [(r.confirmed, r.idempotency_key, r.target) for r in rows] == [(False, key, world.model)]


async def test_start_retry_with_same_key_starts_once(make: Any) -> None:
    world = await make()
    key = f"start-{uuid.uuid4()}"
    first = await world.call("POST", f"/bots/{world.bot}/start", key=key)
    second = await world.call("POST", f"/bots/{world.bot}/start", key=key)
    assert first.status_code == second.status_code == 200
    assert second.headers["Idempotency-Replayed"] == "true"
    assert await world.starts() == 1
    assert len(await world.audit("bot.start")) == 1


async def test_start_second_time_with_new_key_is_refused(make: Any) -> None:
    world = await make()
    await world.call("POST", f"/bots/{world.bot}/start")
    response = await world.call("POST", f"/bots/{world.bot}/start")
    assert response.status_code == 409
    error = _error(response)
    assert error["code"] == "COMMAND_REFUSED"
    assert error["details"]["reason"] == "not_stopped"
    assert await world.starts() == 1


async def test_start_live_bot_without_confirmation_is_403_and_stays_stopped(make: Any) -> None:
    """Підтвердження Live — T6.2: через `/bots/{id}/start` Live-бот не стартує."""
    world = await make(mode="live")
    response = await world.call("POST", f"/bots/{world.bot}/start")
    assert response.status_code == 403
    assert _error(response)["code"] == "CONFIRMATION_REQUIRED"
    assert (await world.row()).status == "STOPPED"
    assert await world.starts() == 0
    assert await world.audit("bot.start") == []


async def test_start_account_not_assembled_is_409(make: Any) -> None:
    world = await make(assembled=False)
    response = await world.call("POST", f"/bots/{world.bot}/start")
    assert response.status_code == 409
    assert _error(response)["details"]["reason"] == "account_not_assembled"
    assert (await world.row()).status == "STOPPED"


async def test_start_without_trading_process_is_503(make: Any) -> None:
    world = await make(trading=False)
    response = await world.call("POST", f"/bots/{world.bot}/start")
    assert response.status_code == 503
    assert _error(response)["code"] == "TRADING_UNAVAILABLE"
    assert (await world.row()).status == "STOPPED"


async def test_start_with_lost_instance_lock_is_503_and_stays_stopped(make: Any) -> None:
    world = await make(lock=FakeLockState(held=False))
    response = await world.call("POST", f"/bots/{world.bot}/start")
    assert response.status_code == 503
    assert _error(response)["code"] == "INSTANCE_LOCK_LOST"
    assert (await world.row()).status == "STOPPED"
    assert await world.starts() == 0


async def test_start_unknown_bot_is_404(make: Any) -> None:
    world = await make()
    response = await world.call("POST", f"/bots/{uuid.uuid4()}/start")
    assert response.status_code == 404
    assert _error(response)["code"] == "BOT_NOT_FOUND"


async def test_start_symbol_busy_is_409(make: Any) -> None:
    world = await make()
    other = uuid.UUID(
        (
            await world.call(
                "POST", "/bots", json={"account_id": str(world.account), "symbol": SYMBOL, "model_version": world.model}
            )
        ).json()["id"]
    )
    assert (await world.call("POST", f"/bots/{world.bot}/start")).status_code == 200
    response = await world.call("POST", f"/bots/{other}/start")
    assert response.status_code == 409
    assert _error(response)["details"]["reason"] == "symbol_busy"


# --- pause / resume / stop ---


async def test_pause_resume_stop_cycle_writes_audit(make: Any) -> None:
    world = await make(status="RUNNING")
    paused = await world.call("POST", f"/bots/{world.bot}/pause")
    assert (paused.status_code, paused.json()["status"], paused.json()["pause_reasons"]) == (200, "PAUSED", ["MANUAL"])
    resumed = await world.call("POST", f"/bots/{world.bot}/resume")
    assert (resumed.status_code, resumed.json()["status"], resumed.json()["pause_reasons"]) == (200, "RUNNING", [])
    stopped = await world.call("POST", f"/bots/{world.bot}/stop")
    assert (stopped.status_code, stopped.json()["status"]) == (200, "STOPPED")
    for action in ("bot.pause", "bot.resume", "bot.stop"):
        assert len(await world.audit(action)) == 1, action


async def test_resume_keeps_other_pause_reasons(make: Any) -> None:
    world = await make(status="PAUSED", reasons=("MANUAL", "UNKNOWN_POSITION"))
    response = await world.call("POST", f"/bots/{world.bot}/resume")
    assert response.status_code == 200
    assert (response.json()["status"], response.json()["pause_reasons"]) == ("PAUSED", ["UNKNOWN_POSITION"])


async def test_resume_without_trading_process_is_503(make: Any) -> None:
    world = await make(status="PAUSED", trading=False)
    response = await world.call("POST", f"/bots/{world.bot}/resume")
    assert response.status_code == 503
    assert _error(response)["code"] == "TRADING_UNAVAILABLE"
    assert (await world.row()).status == "PAUSED"


async def test_pause_of_stopped_bot_is_409_and_not_audited(make: Any) -> None:
    world = await make()
    response = await world.call("POST", f"/bots/{world.bot}/pause")
    assert response.status_code == 409
    assert _error(response)["details"]["reason"] == "not_active"
    assert await world.audit("bot.pause") == []


async def test_stop_with_open_position_is_409_and_bot_keeps_running(make: Any) -> None:
    world = await make(status="RUNNING")
    async with world.engine.begin() as conn:
        await conn.execute(insert(Position).values(position_values(world.bot, world.account)))
    response = await world.call("POST", f"/bots/{world.bot}/stop")
    assert response.status_code == 409
    assert _error(response)["details"]["reason"] == "position_open"
    assert (await world.row()).status == "RUNNING"
    assert await world.audit("bot.stop") == []


async def test_stop_works_without_trading_process(make: Any) -> None:
    world = await make(status="RUNNING", trading=False)
    response = await world.call("POST", f"/bots/{world.bot}/stop")
    assert (response.status_code, response.json()["status"]) == (200, "STOPPED")


# --- pending-модель ---


async def test_set_clear_pending_model(make: Any) -> None:
    world = await make(status="RUNNING")
    other = await world.extra_model()
    response = await world.call("PUT", f"/bots/{world.bot}/pending-model", json={"model_version": other})
    assert response.status_code == 200, response.text
    assert response.json()["pending_model_version"] == other
    assert response.json()["model_version"] == world.model  # поточну модель змінює лише MODEL_SWAP
    assert [r.target for r in await world.audit("bot.model.set")] == [other]
    cleared = await world.call("DELETE", f"/bots/{world.bot}/pending-model")
    assert (cleared.status_code, cleared.json()["pending_model_version"]) == (200, None)
    assert len(await world.audit("bot.model.clear")) == 1
    again = await world.call("DELETE", f"/bots/{world.bot}/pending-model")
    assert (again.status_code, again.json()["pending_model_version"]) == (200, None)
    assert len(await world.audit("bot.model.clear")) == 1  # нічого не змінилось — запису немає


async def test_set_pending_same_model_and_stopped_bot_are_refused(make: Any) -> None:
    world = await make(status="RUNNING")
    same = await world.call("PUT", f"/bots/{world.bot}/pending-model", json={"model_version": world.model})
    assert (same.status_code, _error(same)["details"]["reason"]) == (409, "same_model")
    stopped = await make()
    other = await stopped.extra_model()
    response = await stopped.call("PUT", f"/bots/{stopped.bot}/pending-model", json={"model_version": other})
    assert (response.status_code, _error(response)["details"]["reason"]) == (409, "stopped")
    assert (await stopped.row()).pending_model_version is None


@pytest.mark.parametrize(
    ("market", "field"), [({"symbol": OTHER_SYMBOL}, "symbol"), ({"timeframe": "4h"}, "timeframe")]
)
async def test_set_pending_model_of_another_market_is_409(make: Any, market: dict[str, str], field: str) -> None:
    world = await make(status="RUNNING")
    other = await world.extra_model(**market)
    response = await world.call("PUT", f"/bots/{world.bot}/pending-model", json={"model_version": other})
    details = _error(response)["details"]
    assert (response.status_code, details["reason"], details["field"]) == (409, "model_market_differs", field)
    assert (await world.row()).pending_model_version is None


async def test_rollback_without_previous_model_is_409(make: Any) -> None:
    world = await make(status="RUNNING")
    response = await world.call("POST", f"/bots/{world.bot}/pending-model/rollback")
    assert response.status_code == 409
    assert _error(response)["details"]["reason"] == "no_previous_model"


async def test_rollback_sets_previous_model_as_pending(make: Any) -> None:
    world = await make(status="RUNNING")
    # Активний бот міняє `previous_model_version` лише разом із моделлю (як процедура MODEL_SWAP; гард БД).
    previous = world.model
    current = await world.extra_model()
    await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=current))
    await world.sql(
        update(Bot)
        .where(Bot.id == world.bot)
        .values(model_version=current, pending_model_version=None, previous_model_version=previous)
    )
    response = await world.call("POST", f"/bots/{world.bot}/pending-model/rollback")
    assert response.status_code == 200, response.text
    assert response.json()["pending_model_version"] == previous
    assert [r.target for r in await world.audit("bot.model.rollback")] == [previous]


async def test_start_on_a_model_of_another_market_is_409(make: Any) -> None:
    world = await make()
    await world.sql(
        update(ModelArtifact).where(ModelArtifact.model_version == world.model).values(trade_symbol=OTHER_SYMBOL)
    )
    response = await world.call("POST", f"/bots/{world.bot}/start")
    assert (response.status_code, _error(response)["details"]["reason"]) == (409, "model_market_differs")
    assert (await world.row()).status == "STOPPED"


async def test_rollback_to_a_model_of_another_market_is_409(make: Any) -> None:
    world = await make(status="RUNNING")
    previous = world.model
    current = await world.extra_model()
    await world.sql(update(Bot).where(Bot.id == world.bot).values(pending_model_version=current))
    await world.sql(
        update(Bot)
        .where(Bot.id == world.bot)
        .values(model_version=current, pending_model_version=None, previous_model_version=previous)
    )
    await world.sql(update(ModelArtifact).where(ModelArtifact.model_version == previous).values(timeframe="4h"))
    response = await world.call("POST", f"/bots/{world.bot}/pending-model/rollback")
    assert (response.status_code, _error(response)["details"]["reason"]) == (409, "model_market_differs")
    assert (await world.row()).pending_model_version is None


async def test_live_pending_model_without_confirmation_is_403(make: Any) -> None:
    world = await make(mode="live", status="RUNNING")
    other = await world.extra_model(status="APPROVED")
    put = await world.call("PUT", f"/bots/{world.bot}/pending-model", json={"model_version": other})
    assert (put.status_code, _error(put)["code"]) == (403, "CONFIRMATION_REQUIRED")
    assert (await world.row()).pending_model_version is None
    assert await world.audit("bot.model.set") == []


# --- positions, orders ---


async def test_positions_list_card_and_decimals_as_strings(make: Any) -> None:
    world = await make(status="RUNNING")
    async with world.engine.begin() as conn:
        await conn.execute(
            insert(Position).values(
                position_values(
                    world.bot,
                    world.account,
                    qty=Decimal("0.0100"),
                    entry_price=Decimal("65000.50"),
                    sl_price=Decimal("64000"),
                    tp_price=Decimal("1E+5"),
                )
            )
        )
        await conn.execute(
            insert(Position).values(
                position_values(
                    world.bot,
                    world.account,
                    status="CLOSED",
                    qty=Decimal("0.5"),
                    closed_at_ms=2_000,
                    opened_at_ms=1_000,
                    realized_pnl=Decimal("-1.25"),
                    close_reason="SL",
                )
            )
        )
    listed = (await world.get("/positions", params={"bot_id": str(world.bot)})).json()
    assert [p["status"] for p in listed["items"]] == ["OPEN", "CLOSED"] or [p["status"] for p in listed["items"]] == [
        "CLOSED",
        "OPEN",
    ]
    only_open = (await world.get("/positions", params={"bot_id": str(world.bot), "status": "OPEN"})).json()["items"]
    assert len(only_open) == 1
    position = only_open[0]
    assert (position["qty"], position["entry_price"], position["sl_price"], position["tp_price"]) == (
        "0.0100",
        "65000.50",
        "64000",
        "100000",
    )
    assert position["realized_pnl"] is None
    card = await world.get(f"/positions/{position['id']}")
    assert card.status_code == 200
    assert card.json() == position
    closed = (await world.get("/positions", params={"bot_id": str(world.bot), "status": "CLOSED"})).json()["items"][0]
    assert closed["realized_pnl"] == "-1.25"


async def test_position_unknown_is_404(make: Any) -> None:
    world = await make()
    response = await world.get(f"/positions/{uuid.uuid4()}")
    assert (response.status_code, _error(response)["code"]) == (404, "POSITION_NOT_FOUND")


async def test_orders_list_filters_pages_and_card(make: Any) -> None:
    world = await make(status="RUNNING")
    created: list[uuid.UUID] = []
    async with world.engine.begin() as conn:
        for index in range(3):
            created.append(
                await make_order(
                    conn,
                    world.account,
                    "demo",
                    world.bot,
                    state="OPEN" if index else "FILLED",
                    qty=Decimal("0.0100"),
                    filled_qty=Decimal("0.0100") if index == 0 else Decimal(0),
                    price=Decimal("65000.5") if index else None,
                    order_type="LIMIT" if index else "MARKET",
                )
            )
    first = (await world.get("/orders", params={"bot_id": str(world.bot), "limit": 2})).json()
    assert len(first["items"]) == 2
    assert first["next_cursor"] is not None
    second = (
        await world.get("/orders", params={"bot_id": str(world.bot), "limit": 2, "cursor": first["next_cursor"]})
    ).json()
    assert len(second["items"]) == 1
    assert second["next_cursor"] is None
    assert {o["id"] for o in first["items"] + second["items"]} == {str(i) for i in created}
    open_only = (await world.get("/orders", params={"bot_id": str(world.bot), "state": "OPEN"})).json()["items"]
    assert len(open_only) == 2
    order = open_only[0]
    assert (order["qty"], order["price"], order["filled_qty"]) == ("0.0100", "65000.5", "0")
    assert order["client_order_id"].startswith("tb" + "aa")
    assert (await world.get(f"/orders/{order['id']}")).json() == order
    other = (await world.get("/orders", params={"bot_id": str(uuid.uuid4())})).json()
    assert other == {"items": [], "next_cursor": None}


async def test_order_unknown_is_404(make: Any) -> None:
    world = await make()
    response = await world.get(f"/orders/{uuid.uuid4()}")
    assert (response.status_code, _error(response)["code"]) == (404, "ORDER_NOT_FOUND")


async def test_reads_do_not_need_idempotency_key_and_require_token(make: Any) -> None:
    world = await make()
    assert (await world.client.get("/bots")).status_code == 401
    assert (await world.client.get("/positions")).status_code == 401
    assert (await world.client.get("/orders")).status_code == 401
