"""Mark відкритої позиції для UI (T6.3): спостерігач не стоїть на шляху захисту."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest
from structlog.testing import capture_logs

from app.exchange.types import MarginMode, PositionSide, PositionUpdate
from app.exchange.types import Position as ExchangePosition
from app.reconcile.stream import AccountStream

SYMBOL = "BTC/USDT:USDT"


class _Protection:
    def __init__(self) -> None:
        self.updates = 0

    def fill_recorded(self, **_kwargs: object) -> None:
        return None

    def position_updated(self, *, account_id: uuid.UUID, update: PositionUpdate) -> None:
        self.updates += 1


def _position(mark: str = "60000.5") -> ExchangePosition:
    return ExchangePosition(
        symbol=SYMBOL,
        side=PositionSide.LONG,
        qty=Decimal("0.01"),
        entry_price=Decimal("60000"),
        mark_price=Decimal(mark),
        liq_price=None,
        leverage=Decimal("1"),
        margin_mode=MarginMode.ISOLATED,
        stop_loss=None,
        take_profit=None,
        unrealized_pnl=Decimal("0"),
        updated_at_ms=1_700_000_000_000,
    )


def _stream(on_mark: Any, protection: _Protection) -> AccountStream:
    return AccountStream(
        sessions=object(),  # type: ignore[arg-type]
        adapter=object(),  # type: ignore[arg-type]
        account_id=uuid.uuid4(),
        clock=object(),  # type: ignore[arg-type]
        equity=object(),  # type: ignore[arg-type]
        protection=protection,  # type: ignore[arg-type]
        on_mark=on_mark,
    )


@pytest.mark.asyncio
async def test_open_position_reports_mark_and_a_raising_observer_still_reaches_protection() -> None:
    seen: list[tuple[str, Decimal, int]] = []

    def on_mark(symbol: str, mark: Decimal, ts_ms: int) -> None:
        seen.append((symbol, mark, ts_ms))
        raise RuntimeError("ui down")

    protection = _Protection()
    stream = _stream(on_mark, protection)
    update = PositionUpdate(symbol=SYMBOL, position=_position())
    with capture_logs() as logs:
        await stream.handle(update)
    assert protection.updates == 1
    assert seen == [(SYMBOL, Decimal("60000.5"), 1_700_000_000_000)]
    assert any(entry["event"] == "ui_mark_failed" for entry in logs)
    assert all("60000" not in str(entry) for entry in logs)


@pytest.mark.asyncio
async def test_flat_position_does_not_report_a_mark() -> None:
    seen: list[str] = []
    protection = _Protection()
    stream = _stream(lambda symbol, _mark, _ts: seen.append(symbol), protection)
    await stream.handle(PositionUpdate(symbol=SYMBOL, position=None))
    assert protection.updates == 1
    assert seen == []
