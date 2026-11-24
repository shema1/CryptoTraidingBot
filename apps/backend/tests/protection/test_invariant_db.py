"""Інваріант захисту (ТЗ §9.2; AGENTS.md інваріант 9; T4.3) — property-тест на `FakeExchangeAdapter`.

    позиція без підтвердженого біржового SL існує не довше `protection_timeout_s` від першого fill.

Для будь-якої послідовності збоїв (нативний SL є чи ні; відмови, `ZERO_POSITION`, таймаути, 5xx і зависання
`set_position_protection`; таймаути читання позиції; mark-ціна вже за SL) рівно одне з двох:
- SL підтверджено (позиція `PROTECTED`, SL стоїть на біржі) не пізніше дедлайну, закриття не відправлялося;
  (затримка читання позиції — до 1,2 с віртуального часу, довше за бюджет останнього читання)
- примусове закриття `reduceOnly` (пріоритет `PROTECTION`) відправлено не пізніше дедлайну, бот `ERROR`.

Справжня тестова БД; кожен приклад — свій акаунт, свій фейк і свій віртуальний годинник.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from decimal import Decimal

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from sqlalchemy.engine import URL

from app.core.clock import FakeClock, use_clock
from app.exchange.fake import Fault
from app.exchange.rate_limit import RequestPriority
from tests.db.dbutil import make_engine
from tests.exchange.factories import FAKE_NOW_MS, SYMBOL
from tests.protection.harness import TIMEOUT_MS, make_harness, place_request

pytestmark = [pytest.mark.integration, pytest.mark.slow]

D = Decimal

_SET_FAULTS = {
    "rejected": lambda: Fault.rejected(code="BAD_SL"),
    "zero_position": lambda: Fault.rejected(code="ZERO_POSITION"),
    "timeout": Fault.timeout,
    "timeout_applied": lambda: Fault.timeout(applied=True),
    "unavailable": Fault.unavailable,
}


@dataclass(frozen=True)
class Scenario:
    native: bool
    set_faults: tuple[str, ...]
    read_timeouts: int
    hang_set: bool
    mark_beyond: bool
    read_latency_ticks: int


scenarios = st.builds(
    Scenario,
    native=st.booleans(),
    set_faults=st.lists(st.sampled_from(sorted(_SET_FAULTS)), max_size=6).map(tuple),
    read_timeouts=st.integers(min_value=0, max_value=25),
    hang_set=st.booleans(),
    mark_beyond=st.booleans(),
    # ≈ 10 мс віртуального часу на тік: до 1,2 с — довше за бюджет останнього читання (1 с).
    read_latency_ticks=st.integers(min_value=0, max_value=120),
)


async def _run(url: URL, scenario: Scenario) -> None:
    clock = FakeClock(now_ms=FAKE_NOW_MS, monotonic_ms=1_000_000)
    engine = make_engine(url)
    with use_clock(clock):
        h = await make_harness(engine, clock, hanging=True)
        try:
            if scenario.hang_set:
                h.adapter.hang["set_position_protection"] = None
            h.adapter.read_latency_ticks = scenario.read_latency_ticks
            if scenario.mark_beyond:
                h.fake.set_price(SYMBOL, last=D("60000"), mark=D("58500"))
            fill, result = await h.entry(native=scenario.native and not scenario.mark_beyond, notify=False)
            for kind in scenario.set_faults:
                h.fake.fail_next("set_position_protection", _SET_FAULTS[kind]())
            if scenario.read_timeouts:
                h.fake.fail_next("fetch_positions", Fault.timeout(), times=scenario.read_timeouts)
            h.ppm.fill_recorded(account_id=h.world.account, fill=fill, result=result)
            await asyncio.wait_for(h.settle(), timeout=30)

            deadline = fill.ts_ms + TIMEOUT_MS
            closes = h.close_orders()
            row = await h.position()
            if closes:
                first = closes[0]
                assert first.ts_ms <= deadline, (scenario, first.ts_ms - deadline)
                assert first.priority is RequestPriority.PROTECTION
                assert place_request(first).reduce_only
                assert await h.bot_status() == "ERROR"
            else:
                exchange = h.exchange_position()
                assert row.protection_status == "PROTECTED", scenario
                assert exchange is not None
                assert exchange.stop_loss is not None
                assert row.updated_at_ms <= deadline, (scenario, row.updated_at_ms - deadline)
                assert await h.bot_status() == "RUNNING"
            if scenario.mark_beyond:
                assert closes, "mark за SL — закриття, а не постановка SL"
                assert h.fake.calls_to("set_position_protection") == []
                if not scenario.read_timeouts and not scenario.read_latency_ticks:
                    assert closes[0].ts_ms == fill.ts_ms  # перше ж читання бачить mark за SL
        finally:
            h.adapter.release()
            await h.ppm.stop()
            await engine.dispose()


@settings(
    max_examples=30,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)
@given(scenario=scenarios)
def test_position_is_never_unprotected_longer_than_the_timeout(migrated_db: URL, scenario: Scenario) -> None:
    asyncio.run(_run(migrated_db, scenario))
