"""Спільна обв'язка інтеграційних тестів груп API з БД (T6.1, частина 3): движок, годинник, застосунок з
`httpx.AsyncClient`. Продакшн-коду тут немає. Фікстури імпортують у тест-модулі за іменем."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import Text, func, select, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.models import AuditLog
from app.core.clock import FakeClock, SystemClock, use_clock
from app.exchange.models import ExchangeAccount
from tests.api.fakes import (
    API_TOKEN,
    BASE_URL,
    FakeLockState,
    FakeTrading,
    MemoryIdempotencyStore,
    make_app,
    make_settings,
)
from tests.db.dbutil import make_engine, owner_begin

HOST = "t6"
AUTH = {"Authorization": f"Bearer {API_TOKEN}"}


@pytest.fixture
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
class Api:
    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    client: httpx.AsyncClient

    async def call(self, method: str, path: str, *, key: str | None = None, **kw: Any) -> httpx.Response:
        headers = {**AUTH, "Idempotency-Key": key or str(uuid.uuid4())}
        return await self.client.request(method, path, headers=headers, **kw)

    async def get(self, path: str, **kw: Any) -> httpx.Response:
        return await self.client.get(path, headers=AUTH, **kw)

    async def sql(self, stmt: Any) -> Any:
        async with self.engine.begin() as conn:
            return await conn.execute(stmt)

    async def owner_sql(self, stmt: Any) -> None:
        """Прибирання (`DELETE`), якого роль застосунку не може."""
        async with owner_begin(self.engine) as conn:
            await conn.execute(stmt)

    async def audit(self, action: str, **where: Any) -> list[Any]:
        stmt = select(
            AuditLog.confirmed, AuditLog.idempotency_key, AuditLog.target, AuditLog.account_id, AuditLog.request
        ).where(AuditLog.action == action)
        for name, value in where.items():
            stmt = stmt.where(getattr(AuditLog, name) == value)
        async with self.engine.connect() as conn:
            return list((await conn.execute(stmt)).all())


async def free_key_set(engine: AsyncEngine, mode: str) -> None:
    """`env_key_set` унікальний: акаунти попередніх тестів звільняють `BYBIT_<MODE>`."""
    async with engine.begin() as conn:
        await conn.execute(
            update(ExchangeAccount)
            .where(ExchangeAccount.env_key_set == f"BYBIT_{mode.upper()}")
            .values(env_key_set="BYBIT_OLD_" + func.upper(func.left(func.md5(func.cast(ExchangeAccount.id, Text)), 12)))
        )


@pytest_asyncio.fixture
async def api_factory(engine: AsyncEngine) -> AsyncIterator[Any]:
    """`await api_factory(host_id=…, trading=…, lock=…)` → `Api`; клієнти закриваються після тесту."""
    clients: list[httpx.AsyncClient] = []

    async def build(
        *,
        host_id: str | None = HOST,
        trading: FakeTrading | None = None,
        lock: FakeLockState | None = None,
        store: MemoryIdempotencyStore | None = None,
    ) -> Api:
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        app = make_app(
            settings=make_settings(host_id=host_id), sessions=sessions, trading=trading, lock=lock, store=store
        )
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL)
        clients.append(client)
        return Api(engine=engine, sessions=sessions, client=client)

    try:
        yield build
    finally:
        for client in clients:
            await client.aclose()


def error_of(response: httpx.Response) -> dict[str, Any]:
    body = response.json()["error"]
    assert isinstance(body, dict)
    return body
