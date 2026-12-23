"""INFO «угоду відкрито / закрито» (`app/notify/trades.py`, T5.6): read-only опитувач `positions`."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import URL, insert, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.clock import FakeClock
from app.notify.center import Alert, Severity
from app.notify.trades import MECHANICAL_LINE, TradeNotifier
from app.trading.models import Position
from tests.db.dbutil import make_engine
from tests.db.factories import SYMBOL, make_account, make_bot, make_mechanical_model, make_model, position_values

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

START = 1_767_225_600_000


class Center:
    def __init__(self) -> None:
        self.alerts: list[Alert] = []

    def publish(self, alert: Alert) -> str | None:
        self.alerts.append(alert)
        return None


@pytest_asyncio.fixture
async def engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    value = make_engine(migrated_db)
    try:
        yield value
    finally:
        await value.dispose()


class World:
    def __init__(self, engine: AsyncEngine, host: str) -> None:
        self.engine = engine
        self.host = host
        self.sessions: async_sessionmaker[AsyncSession] = async_sessionmaker(engine, expire_on_commit=False)
        self.center = Center()
        self.notifier = TradeNotifier(self.sessions, self.center, host_id=host, started_at_ms=START)

    async def bot(self, *, host: str | None = None) -> tuple[uuid.UUID, uuid.UUID]:
        async with self.engine.begin() as conn:
            account = await make_account(conn, host_id=host or self.host)
            return account, await make_bot(conn, account)

    async def position(self, account: uuid.UUID, bot: uuid.UUID, **values: Any) -> uuid.UUID:
        fields = {"opened_at_ms": START + 1_000, "entry_price": Decimal("65000"), "updated_at_ms": START + 1_000}
        fields.update(values)
        async with self.engine.begin() as conn:
            row = await conn.execute(
                insert(Position).values(position_values(bot, account, **fields)).returning(Position.id)
            )
            return row.scalar_one()

    async def close(self, position: uuid.UUID, *, at_ms: int, status: str = "CLOSED") -> None:
        async with self.engine.begin() as conn:
            await conn.execute(
                update(Position)
                .where(Position.id == position)
                .values(
                    status=status,
                    closed_at_ms=at_ms,
                    updated_at_ms=at_ms,
                    realized_pnl=Decimal("-1.2500"),
                    close_reason="EXIT",
                )
            )

    def texts(self, position: uuid.UUID) -> list[str]:
        return [alert.text for alert in self.center.alerts if alert.key.endswith(str(position))]


@pytest_asyncio.fixture
async def world(engine: AsyncEngine, fake_clock: FakeClock) -> World:
    fake_clock.set_now(START + 2_000)
    # Власний `HOST_ID` на тест: тестова БД спільна на прогін, чужі позиції опитувач не бачить.
    return World(engine, uuid.uuid4().hex[:2])


async def test_new_position_is_announced_once_and_then_its_close(world: World, fake_clock: FakeClock) -> None:
    account, bot = await world.bot()
    await world.notifier.poll_once()
    position = await world.position(account, bot)
    await world.notifier.poll_once()
    await world.notifier.poll_once()
    [opened] = world.texts(position)
    assert "відкрито" in opened
    assert all(part in opened for part in (SYMBOL, "LONG", "0.01", "65000"))
    assert "Час: 2026-01-01 02:00:01 EET (UTC+02:00)" in opened.splitlines()  # час відкриття, локальний (T5.15)
    await world.close(position, at_ms=START + 5_000)
    fake_clock.set_now(START + 6_000)
    await world.notifier.poll_once()
    await world.notifier.poll_once()
    [_, closed] = world.texts(position)
    assert "закрито" in closed
    assert all(part in closed for part in ("-1.25", "EXIT"))
    assert "Час: 2026-01-01 02:00:05 EET (UTC+02:00)" in closed.splitlines()  # час закриття
    assert {alert.severity for alert in world.center.alerts} == {Severity.INFO}


@pytest.mark.parametrize("own_model", [True, False], ids=["signal-trade", "manual-test"])
async def test_trades_of_a_mechanical_bot_say_so(world: World, own_model: bool) -> None:
    async with world.engine.begin() as conn:
        model = await make_mechanical_model(conn)
        ordinary = await make_model(conn)
        account = await make_account(conn, host_id=world.host)
        bot = await make_bot(conn, account, model_version=model)
        plain_account = await make_account(conn, host_id=world.host)
        plain = await make_bot(conn, plain_account, model_version=ordinary)
    position = await world.position(account, bot, model_version=model if own_model else None)
    other = await world.position(plain_account, plain, model_version=ordinary)
    await world.close(position, at_ms=START + 1_500)
    await world.notifier.poll_once()
    opened, closed = world.texts(position)
    assert MECHANICAL_LINE in opened.splitlines()
    assert MECHANICAL_LINE in closed.splitlines()
    [text] = world.texts(other)
    assert MECHANICAL_LINE not in text


async def test_position_from_before_the_start_is_not_announced_as_new(world: World) -> None:
    account, bot = await world.bot()
    position = await world.position(account, bot, opened_at_ms=START - 3_600_000, updated_at_ms=START - 3_600_000)
    await world.notifier.poll_once()
    assert world.texts(position) == []
    await world.close(position, at_ms=START + 5_000)
    await world.notifier.poll_once()
    [closed] = world.texts(position)
    assert "закрито" in closed


async def test_position_opened_and_closed_between_polls_gives_both(world: World) -> None:
    account, bot = await world.bot()
    await world.notifier.poll_once()
    position = await world.position(account, bot)
    await world.close(position, at_ms=START + 1_500, status="CLOSED_EXTERNALLY")
    await world.notifier.poll_once()
    opened, closed = world.texts(position)
    assert "відкрито" in opened
    assert "закрито" in closed


async def test_old_closed_position_touched_later_is_silent(world: World) -> None:
    account, bot = await world.bot()
    position = await world.position(account, bot, opened_at_ms=START - 7_200_000, updated_at_ms=START - 7_200_000)
    await world.close(position, at_ms=START - 3_600_000)
    async with world.engine.begin() as conn:
        await conn.execute(update(Position).where(Position.id == position).values(updated_at_ms=START + 1_000))
    await world.notifier.poll_once()
    assert world.texts(position) == []


async def test_another_host_is_not_reported(world: World) -> None:
    account, bot = await world.bot(host="zz" if world.host != "zz" else "yy")
    position = await world.position(account, bot)
    await world.notifier.poll_once()
    assert world.texts(position) == []


async def test_poll_failure_does_not_stop_the_loop(fake_clock: FakeClock) -> None:
    calls = 0

    def broken_sessions() -> Any:
        nonlocal calls
        calls += 1
        raise OSError("db is down")

    slept: list[int] = []

    async def sleep(ms: int) -> None:
        slept.append(ms)
        if len(slept) == 3:
            raise RuntimeError("stop the test")

    notifier = TradeNotifier(broken_sessions, Center(), host_id="aa", started_at_ms=START, sleep=sleep)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="stop the test"):
        await notifier.run()
    assert calls == 3
