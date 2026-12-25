"""Стенд PPM: справжня тестова БД + `FakeExchangeAdapter` + віртуальний час (T4.3).

Час у тестах — лише `FakeClock` (правило `testing.md`): `VirtualSleep` поступається циклу кількістю тіків, пропорційною
паузі (`5 + ms // 10`: 1 тік ≈ 10 мс), і лише потім пересуває годинник. Тому виклик фейкової біржі (синхронний
усередині) «встигає» раніше за таймер `_bounded`, виклик із затримкою `HangingAdapter.read_latency_ticks` встигає лише
за достатнього бюджету (≈ 10 мс на тік), а виклик, що завис, — ніколи: таймер спрацьовує й годинник іде вперед рівно
на бюджет.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.clock import FakeClock
from app.exchange.fake import FakeCall, FakeExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Fill as ExchangeFill
from app.exchange.types import Order, OrderType, PlaceOrderRequest, Position, PositionProtection, PositionSide, Side
from app.protection.manager import ProtectionManager, ProtectionPolicy
from app.risk.models import SystemState
from app.trading.fills import FillResult, ingest_fill
from app.trading.models import Bot
from app.trading.models import Position as PositionRow
from app.trading.order_state import OrderRef, begin_submission
from app.trading.submission import SubmissionPolicy
from tests.exchange.factories import SYMBOL, make_fake
from tests.protection.world import HOST, World, created_order, make_world

D = Decimal
TIMEOUT_MS = 5_000
RETRY_MS = 5_000


class VirtualSleep:
    """`sleeper` PPM: кілька тіків циклу, потім годинник +`ms`. Скасований до того — годинник не рухається."""

    YIELDS = 5
    MS_PER_TICK = 10

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.slept: list[int] = []
        # Паузи цієї тривалості не закінчуються, доки тест не відпустить подію. Час, який тест додав, поки вони тривали,
        # у них зараховано: пауза закінчується через `ms` від свого початку (за монотонним годинником), а не пізніше.
        self.held: dict[int, asyncio.Event] = {}

    async def __call__(self, ms: int) -> None:
        ends_at = self.clock.monotonic_ms() + ms
        for _ in range(self.YIELDS + max(ms, 0) // self.MS_PER_TICK):
            await asyncio.sleep(0)
        if ms in self.held:
            await self.held[ms].wait()
            self.clock.advance(max(ends_at - self.clock.monotonic_ms(), 0))
        elif ms > 0:
            self.clock.advance(ms)
        self.slept.append(ms)


class HangingAdapter:
    """Обгортка фейку: обрані методи (для обраних символів) зависають до `release()` (повільна біржа)."""

    def __init__(self, fake: FakeExchangeAdapter) -> None:
        self._fake = fake
        self.hang: dict[str, set[str] | None] = {}
        self._released = asyncio.Event()
        self.started: list[str] = []
        # Затримка відповіді `fetch_positions` у тіках циклу (≈ 10 мс віртуального часу на тік, див. `VirtualSleep`).
        self.read_latency_ticks = 0
        # Скільки наступних читань позиції повернуть протилежну сторону (застарілий стан попередньої позиції).
        self.flip_side_reads = 0
        # Наступні читання позиції повернуть ці знімки замість поточного стану (REST відстає від WS).
        self.lagging_reads: list[Position] = []
        # Викликається раз — посеред наступного читання позиції (напр. рух годинника за повільної біржі).
        self.during_read: Callable[[], None] | None = None
        # Умовні ордери, які «біржа» додає до `fetch_open_orders` (залишкові TP/SL, ручні).
        self.extra_open_orders: list[Order] = []

    def release(self) -> None:
        self._released.set()

    async def _maybe_hang(self, method: str, symbol: str | None) -> None:
        if method in self.hang:
            symbols = self.hang[method]
            if symbols is None or symbol in symbols:
                self.started.append(method)
                await self._released.wait()

    async def set_position_protection(self, request: PositionProtection) -> None:
        await self._maybe_hang("set_position_protection", request.symbol)
        await self._fake.set_position_protection(request)

    async def fetch_positions(
        self, *, priority: RequestPriority, symbols: Collection[str] | None = None
    ) -> list[Position]:
        await self._maybe_hang("fetch_positions", None if symbols is None else next(iter(symbols)))
        for _ in range(self.read_latency_ticks):
            await asyncio.sleep(0)
        positions = await self._fake.fetch_positions(priority=priority, symbols=symbols)
        if self.during_read is not None:
            hook, self.during_read = self.during_read, None
            hook()
        if self.lagging_reads:
            return [self.lagging_reads.pop(0)]
        if self.flip_side_reads and positions:
            self.flip_side_reads -= 1
            opposite = {PositionSide.LONG: PositionSide.SHORT, PositionSide.SHORT: PositionSide.LONG}
            positions = [p.model_copy(update={"side": opposite[p.side], "stop_loss": None}) for p in positions]
        return positions

    async def fetch_open_orders(self, *, priority: RequestPriority, symbol: str | None = None) -> list[Order]:
        orders = await self._fake.fetch_open_orders(priority=priority, symbol=symbol)
        return orders + [o for o in self.extra_open_orders if symbol is None or o.symbol == symbol]

    async def place_order(self, request: PlaceOrderRequest, *, priority: RequestPriority) -> Any:
        await self._maybe_hang("place_order", request.symbol)
        return await self._fake.place_order(request, priority=priority)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._fake, name)


class FlakySessions:
    """Фабрика сесій, що падає на наступних `n` викликах (збій БД на межі: з'єднання недоступне)."""

    def __init__(self, sessions: Any) -> None:
        self._sessions = sessions
        self.failures = 0

    def fail_next(self, n: int = 1) -> None:
        self.failures = n

    def __call__(self) -> Any:
        if self.failures > 0:
            self.failures -= 1
            raise ConnectionRefusedError("injected: БД недоступна")
        return self._sessions()


class Equity:
    def __init__(self) -> None:
        self.requests = 0

    def request(self) -> None:
        self.requests += 1


class Waker:
    def __init__(self) -> None:
        self.woken: list[uuid.UUID] = []

    def wake(self, *, account_id: uuid.UUID, run_id: uuid.UUID) -> None:
        self.woken.append(run_id)


@dataclass
class Harness:
    world: World
    fake: FakeExchangeAdapter
    adapter: Any
    clock: FakeClock
    sleep: VirtualSleep
    ppm: ProtectionManager
    equity: Equity
    waker: Waker
    flaky: FlakySessions
    reconciles: list[str] = field(default_factory=list)

    async def entry(
        self,
        *,
        side: str = "BUY",
        qty: str = "0.010",
        sl: str | None = "59000",
        tp: str | None = "62000",
        native: bool = True,
        symbol: str = SYMBOL,
        notify: bool = True,
        bot: uuid.UUID | None = None,
    ) -> tuple[ExchangeFill, FillResult]:
        """Вхід бота: ордер у БД (SL/TP — намір), відправка на фейк (з нативним SL/TP чи без), fill → БД → PPM."""
        ref, permit = await created_order(
            self.world, side=side, qty=qty, reduce_only=False, sl=sl, tp=tp, symbol=symbol, bot=bot
        )
        ref = await begin_submission(self.world.sessions, ref, permit=permit)
        await self.fake.place_order(
            _request(ref, symbol=symbol, side=side, qty=qty, sl=sl if native else None, tp=tp if native else None),
            priority=RequestPriority.RECONCILE,
        )
        [fill] = [
            f
            for f in await self.fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0)
            if f.client_order_id == ref.client_order_id
        ]
        result = await ingest_fill(self.world.sessions, account_id=self.world.account, fill=fill, source="WS")
        if notify:
            self.ppm.fill_recorded(account_id=self.world.account, fill=fill, result=result)
        return fill, result

    async def ingest_new_fills(self, *, notify: bool = True) -> list[FillResult]:
        """Нові fills біржі (напр. спрацював SL) → БД → PPM, як дозавантаження супервізора."""
        out = []
        for fill in await self.fake.fetch_executions(priority=RequestPriority.RECONCILE, start_ms=0):
            result = await ingest_fill(self.world.sessions, account_id=self.world.account, fill=fill, source="REST")
            if result.outcome.value == "RECORDED":
                out.append(result)
                if notify:
                    self.ppm.fill_recorded(account_id=self.world.account, fill=fill, result=result)
        return out

    async def settle(self) -> None:
        await self.ppm.idle()

    async def position(self, symbol: str = SYMBOL) -> PositionRow:
        async with self.world.sessions() as session:
            return (
                await session.execute(
                    select(PositionRow)
                    .where(PositionRow.account_id == self.world.account, PositionRow.symbol == symbol)
                    .order_by(PositionRow.opened_at_ms.desc())
                    .limit(1)
                )
            ).scalar_one()

    async def bot_status(self) -> str:
        async with self.world.sessions() as session:
            return (await session.execute(select(Bot.status).where(Bot.id == self.world.bot))).scalar_one()

    async def emergency_run(self) -> uuid.UUID | None:
        async with self.world.sessions() as session:
            return await session.scalar(
                select(SystemState.emergency_run_id).where(SystemState.account_id == self.world.account)
            )

    def exchange_position(self, symbol: str = SYMBOL) -> Position | None:
        """Позиція фейку без виклику адаптера (не потрапляє в журнал `calls`)."""
        if symbol not in self.fake._positions:
            return None
        return self.fake._position_snapshot(symbol)

    def close_orders(self) -> list[FakeCall]:
        return [c for c in self.fake.calls_to("place_order") if place_request(c).reduce_only]


def place_request(call: FakeCall) -> PlaceOrderRequest:
    request = call.args["request"]
    assert isinstance(request, PlaceOrderRequest)
    return request


def protection_request(call: FakeCall) -> PositionProtection:
    request = call.args["request"]
    assert isinstance(request, PositionProtection)
    return request


def _request(ref: OrderRef, *, symbol: str, side: str, qty: str, sl: str | None, tp: str | None) -> PlaceOrderRequest:
    assert ref.client_order_id is not None
    return PlaceOrderRequest(
        symbol=symbol,
        client_order_id=ref.client_order_id,
        side=Side(side),
        order_type=OrderType.MARKET,
        qty=D(qty),
        reduce_only=False,
        stop_loss=None if sl is None else D(sl),
        take_profit=None if tp is None else D(tp),
    )


async def make_harness(
    engine: AsyncEngine,
    clock: FakeClock,
    *,
    hanging: bool = False,
    fake: FakeExchangeAdapter | None = None,
    timeout_ms: int = TIMEOUT_MS,
    on_worker_died: Callable[[str], None] | None = None,
) -> Harness:
    world = await make_world(engine)
    fake = fake if fake is not None else make_fake(wallet_balance="100000")
    adapter: Any = HangingAdapter(fake) if hanging else fake
    sleep = VirtualSleep(clock)
    equity = Equity()
    waker = Waker()
    reconciles: list[str] = []

    async def reconcile(reason: str) -> None:
        reconciles.append(reason)

    flaky = FlakySessions(world.sessions)
    ppm = ProtectionManager(
        sessions=flaky,  # type: ignore[arg-type]
        adapter=adapter,
        account_id=world.account,
        policy=ProtectionPolicy(timeout_ms=timeout_ms, retry_ms=RETRY_MS),
        submission_policy=SubmissionPolicy(recv_window_ms=5_000, escalation_ms=60_000),
        host_id=HOST,
        sleeper=sleep,
        equity=equity,
        reconcile=reconcile,
        emergency=waker,
        on_worker_died=on_worker_died,
    )
    return Harness(
        world=world,
        fake=fake,
        adapter=adapter,
        clock=clock,
        sleep=sleep,
        ppm=ppm,
        equity=equity,
        waker=waker,
        flaky=flaky,
        reconciles=reconciles,
    )
