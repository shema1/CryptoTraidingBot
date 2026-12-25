"""Фейки й тестові маршрути для unit-тестів API (T0.7). Продакшн-коду тут немає."""

from __future__ import annotations

import asyncio
import secrets
import uuid
from collections import Counter
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any

from fastapi import FastAPI, Request, WebSocket
from fastapi.responses import JSONResponse
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.app import create_app
from app.api.audit import AuditWriter
from app.api.confirm_guard import ConfirmationGuard
from app.api.context import ApiContext, HeartbeatView
from app.api.idempotency import IdempotencyRecord, IdempotencyStatus, IdempotencyStore, StoredResponse
from app.core.clock import now_ms
from app.core.config import Settings
from app.core.instance_lock import InstanceLockLost
from app.exchange.accounts import AccountKeyStatus
from app.exchange.types import PositionSide
from app.ml.artifacts import load_registered_model
from app.notify.center import ActiveAlert
from app.trading.bot_control import ModelLoader
from app.trading.manual import ManualOrderResult

# Токен генерується на кожен запуск тестів: у коді немає жодного «секрету»-літерала.
API_TOKEN = secrets.token_urlsafe(32)
AUTH = {"Authorization": f"Bearer {API_TOKEN}"}
# Токен підтвердження небезпечних дій (T6.2) — теж свій на кожен запуск і ≠ API_TOKEN.
CONFIRM_TOKEN = secrets.token_urlsafe(32)
UI_ORIGIN = "http://127.0.0.1:5173"
API_PORT = 8000
BASE_URL = f"http://127.0.0.1:{API_PORT}"


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "api_token": SecretStr(API_TOKEN),
        "confirm_token": SecretStr(CONFIRM_TOKEN),
        "api_port": API_PORT,
        "api_allowed_origins": (UI_ORIGIN,),
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


@dataclass
class FakeLockState:
    held: bool = True

    def ensure_held(self) -> None:
        if not self.held:
            raise InstanceLockLost("test_lost")


@dataclass
class FakeDbPing:
    error: BaseException | None = None
    hang: bool = False
    calls: int = 0

    async def __call__(self) -> None:
        self.calls += 1
        if self.hang:
            await asyncio.Event().wait()
        if self.error is not None:
            raise self.error


@dataclass
class FakeKeyStatuses:
    """Стан ключів для `GET /system/keys` без БД; `error` — збій читання."""

    statuses: list[AccountKeyStatus] = field(default_factory=list)
    error: BaseException | None = None
    hang: bool = False
    calls: int = 0

    async def __call__(self) -> list[AccountKeyStatus]:
        self.calls += 1
        if self.hang:
            await asyncio.Event().wait()
        if self.error is not None:
            raise self.error
        return list(self.statuses)


@dataclass
class _RecordingWaker:
    """Задача Emergency Stop у фейку: запам'ятовує `wake` після коміту запуску."""

    owner: Any

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        self.owner.wakes.append((account_id, run_id))


@dataclass
class FakeTrading:
    """Торговий процес для `/system/accounts/{id}/reconcile` без реальних акаунтів."""

    assembled: frozenset[uuid.UUID] = frozenset()
    process_started_at_ms: int = 0
    requests: list[tuple[uuid.UUID, str]] = field(default_factory=list)
    error: BaseException | None = None
    # Адаптери зібраних акаунтів (вихід з Emergency Stop, `HALTED`, якорі). Немає ключа — `KeyError`.
    adapters: dict[uuid.UUID, Any] = field(default_factory=dict)
    wakes: list[tuple[uuid.UUID, uuid.UUID]] = field(default_factory=list)
    problems: tuple[str, ...] = ()
    liveness_error: BaseException | None = None
    ready: bool = True
    # Причини годинника за акаунтом (немає — не блокує); `clock_unknown` — контролю годинника ще немає.
    clock: dict[uuid.UUID, tuple[str, ...]] = field(default_factory=dict)
    clock_unknown: bool = False
    degraded: set[uuid.UUID] = field(default_factory=set)
    unconfirmed: set[uuid.UUID] = field(default_factory=set)

    def clock_block_reasons(self, account_id: uuid.UUID) -> tuple[str, ...] | None:
        return None if self.clock_unknown else self.clock.get(account_id, ())

    def protection_degraded(self, account_id: uuid.UUID) -> bool:
        if account_id not in self.assembled:
            raise KeyError(account_id)
        return account_id in self.degraded

    def reconcile_confirmed(self, account_id: uuid.UUID) -> bool:
        if account_id not in self.assembled:
            raise KeyError(account_id)
        return account_id not in self.unconfirmed

    def liveness_problems(self) -> tuple[str, ...]:
        if self.liveness_error is not None:
            raise self.liveness_error
        return self.problems

    async def request_reconcile(self, account_id: uuid.UUID, reason: str) -> None:
        if account_id not in self.assembled:
            raise KeyError(account_id)
        if self.error is not None:
            raise self.error
        self.requests.append((account_id, reason))

    def adapter(self, account_id: uuid.UUID) -> Any:
        try:
            return self.adapters[account_id]
        except KeyError:
            raise KeyError(account_id) from None

    def emergency_waker(self, account_id: uuid.UUID) -> _RecordingWaker | None:
        if account_id not in self.assembled:
            return None
        return _RecordingWaker(self)

    manual_tests: list[dict[str, Any]] = field(default_factory=list)
    closes: list[dict[str, Any]] = field(default_factory=list)
    manual_error: BaseException | None = None

    async def place_manual_test(
        self,
        *,
        account_id: uuid.UUID,
        bot_id: uuid.UUID,
        side: PositionSide,
        sl_pct: Decimal,
        confirm_audit_id: int,
    ) -> ManualOrderResult:
        if account_id not in self.assembled:
            raise KeyError(account_id)
        if self.manual_error is not None:
            raise self.manual_error
        self.manual_tests.append(
            {
                "account_id": account_id,
                "bot_id": bot_id,
                "side": side,
                "sl_pct": sl_pct,
                "confirm_audit_id": confirm_audit_id,
            }
        )
        return ManualOrderResult(
            order_id=uuid.uuid4(),
            client_order_id="tbfake" + uuid.uuid4().hex[:30],
            state="OPEN",
            symbol="BTC/USDT:USDT",
            side="BUY" if side is PositionSide.LONG else "SELL",
            qty=Decimal("0.001"),
            sl_price=Decimal("100"),
        )

    async def close_position(
        self, *, account_id: uuid.UUID, position_id: uuid.UUID, confirm_audit_id: int
    ) -> ManualOrderResult:
        if account_id not in self.assembled:
            raise KeyError(account_id)
        if self.manual_error is not None:
            raise self.manual_error
        self.closes.append({"account_id": account_id, "position_id": position_id, "confirm_audit_id": confirm_audit_id})
        return ManualOrderResult(
            order_id=uuid.uuid4(),
            client_order_id="tbfake" + uuid.uuid4().hex[:30],
            state="OPEN",
            symbol="BTC/USDT:USDT",
            side="SELL",
            qty=Decimal("0.001"),
            sl_price=None,
        )


@dataclass
class FakeAlerts:
    """Центр сповіщень для `/system/alerts`: `acknowledge` ставить прапорець, як справжній."""

    alerts: list[ActiveAlert] = field(default_factory=list)

    def active_critical(self) -> tuple[ActiveAlert, ...]:
        return tuple(self.alerts)

    def acknowledge(self, alert_id: str) -> bool:
        for index, alert in enumerate(self.alerts):
            if alert.alert_id == alert_id:
                self.alerts[index] = replace(alert, acknowledged=True)
                return True
        return False


@dataclass
class MemoryIdempotencyStore:
    """Сховище в пам'яті з тією самою семантикою, що й `DbIdempotencyStore`, і з ін'єкцією збоїв."""

    records: dict[str, IdempotencyRecord] = field(default_factory=dict)
    begin_error: BaseException | None = None
    complete_error: BaseException | None = None
    fail_error: BaseException | None = None
    calls: Counter[str] = field(default_factory=Counter)

    async def begin(self, record: IdempotencyRecord) -> IdempotencyRecord | None:
        self.calls["begin"] += 1
        if self.begin_error is not None:
            raise self.begin_error
        existing = self.records.get(record.key)
        if existing is not None:
            return existing
        self.records[record.key] = record
        return None

    async def complete(self, key: str, owner: str, response: StoredResponse, *, now_ms: int) -> bool:
        self.calls["complete"] += 1
        if self.complete_error is not None:
            raise self.complete_error
        return self._finish(key, owner, IdempotencyStatus.COMPLETED, response)

    async def fail(self, key: str, owner: str, *, now_ms: int) -> bool:
        self.calls["fail"] += 1
        if self.fail_error is not None:
            raise self.fail_error
        return self._finish(key, owner, IdempotencyStatus.FAILED, None)

    def _finish(self, key: str, owner: str, status: IdempotencyStatus, response: StoredResponse | None) -> bool:
        current = self.records.get(key)
        if current is None or current.owner != owner or current.status is not IdempotencyStatus.IN_PROGRESS:
            return False
        self.records[key] = replace(current, status=status, response=response)
        return True


@dataclass
class Routes:
    """Лічильники викликів тестових обробників і «ворота» для конкурентних тестів."""

    calls: Counter[str] = field(default_factory=Counter)
    keys: list[str | None] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)


def make_app(
    *,
    store: IdempotencyStore | None = None,
    lock: FakeLockState | None = None,
    db_ping: FakeDbPing | None = None,
    settings: Settings | None = None,
    instance_id: str = "test-instance",
    key_statuses: FakeKeyStatuses | None = None,
    trading: FakeTrading | None = None,
    alerts: FakeAlerts | None = None,
    heartbeat: HeartbeatView | None = None,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    model_loader: ModelLoader | None = None,
    confirm_guard: ConfirmationGuard | None = None,
    started_ms: int | None = None,
) -> FastAPI:
    settings = settings or make_settings()
    ctx = ApiContext(
        settings=settings,
        lock=lock or FakeLockState(),
        db_ping=db_ping or FakeDbPing(),
        idempotency=store or MemoryIdempotencyStore(),
        audit=AuditWriter.from_settings(settings),
        key_statuses=key_statuses or FakeKeyStatuses(),
        instance_id=instance_id,
        trading=trading,
        alerts=alerts,
        heartbeat=heartbeat,
        sessions=sessions,
        model_loader=model_loader or load_registered_model,
        confirm_guard=confirm_guard or ConfirmationGuard(),
        started_ms=now_ms() if started_ms is None else started_ms,
    )
    app = create_app(ctx)
    routes = Routes()
    app.state.routes = routes

    @app.post("/test/actions", status_code=201)
    async def create_action(request: Request) -> dict[str, Any]:
        routes.calls["actions"] += 1
        routes.keys.append(getattr(request.state, "idempotency_key", None))
        return {"n": routes.calls["actions"], "echo": await request.json()}

    @app.delete("/test/actions/{action_id}")
    async def delete_action(action_id: int) -> dict[str, int]:
        routes.calls["delete"] += 1
        return {"deleted": action_id}

    @app.post("/test/fail")
    async def fail() -> None:
        routes.calls["fail"] += 1
        raise RuntimeError("handler failed")

    @app.post("/test/conflict")
    async def conflict() -> JSONResponse:
        routes.calls["conflict"] += 1
        return JSONResponse({"error": {"code": "TEST_CONFLICT", "message": "конфлікт"}}, status_code=409)

    @app.post("/test/slow")
    async def slow() -> dict[str, bool]:
        routes.calls["slow"] += 1
        routes.entered.set()
        await routes.release.wait()
        return {"done": True}

    @app.post("/test/big")
    async def big() -> JSONResponse:
        routes.calls["big"] += 1
        return JSONResponse({"blob": "x" * (2 * 1024 * 1024)})

    @app.get("/test/read")
    async def read() -> dict[str, int]:
        routes.calls["read"] += 1
        return {"n": routes.calls["read"]}

    @app.websocket("/test/ws")
    async def ws(websocket: WebSocket) -> None:
        routes.calls["ws"] += 1
        await websocket.accept()
        await websocket.send_json({"hello": True})
        await websocket.close()

    return app


def routes_of(app: FastAPI) -> Routes:
    routes = app.state.routes
    assert isinstance(routes, Routes)
    return routes


@dataclass
class RawResponse:
    status: int
    headers: list[tuple[bytes, bytes]]
    body: bytes

    def header(self, name: str) -> str | None:
        values = [v.decode("latin-1") for k, v in self.headers if k.decode("latin-1").lower() == name.lower()]
        return values[0] if values else None


async def asgi_call(
    app: Any,
    *,
    method: str = "GET",
    path: str = "/system/health",
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
    client: tuple[str, int] | None = ("127.0.0.1", 50000),
) -> RawResponse:
    """Сирий ASGI-запит: точний контроль над заголовками (відсутній чи дубльований Host, два Authorization)."""
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": headers or [],
        "client": client,
        "server": ("127.0.0.1", API_PORT),
    }
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    status = 0
    response_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def send(message: dict[str, Any]) -> None:
        nonlocal status, response_headers
        if message["type"] == "http.response.start":
            status = message["status"]
            response_headers = list(message.get("headers", []))
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    await app(scope, receive, send)
    return RawResponse(status=status, headers=response_headers, body=b"".join(chunks))
