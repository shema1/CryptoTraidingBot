"""Позиція бота з fills (ТЗ §9.2, §9.3, §15; документ блоку Б1 §6.2; T4.3).

Писачі `positions` — лише Position Protection Manager (цей модуль) і звірка (T4.4/T4.5). Розмір, середня ціна, PnL і
межі позиції — лише з `fills` (`load_position_legs` + `track_position`), ніколи з відповіді біржі чи `orders.qty`.

Межі позиції (one-way, ТЗ §0): позиція — це fills символу акаунта від першого fill входу, поки нетто-кількість не
повернеться в 0. Fill, що проходить через 0 (розворот одним виконанням), закриває позицію, а залишок — нова
експозиція, якої бот не відкривав: її не усиновлюємо (ТЗ §11.4, «невідома позиція» — звірка), лише CRITICAL.

Хто відкриває позицію: лише fill **вхідного** ордера, відправленого цим застосунком (`reduce_only = False`, походження
не `EXCHANGE`). Ордер біржі (`EXCHANGE`: TP/SL позиції, ліквідація, ручна угода без `orderLinkId`) позиції не
відкриває — він лише прив'язується до відкритої позиції символу; без неї це невідома експозиція для звірки.

Time-stop (ТЗ §6.6, T5.3, `docs/architecture/b2-bot.md` §6): `_create` — єдине місце, де народжується позиція, тож
`max_hold_bars` і ATR входу (`entry_atr`) вона бере тут, із сигналу входу **за будь-якого його статусу** (сигнал
частково виконаного входу міг стати `EXPIRED_UNEXECUTED` раніше, ніж дійшли fills). Сигнал без числа (до міграції
0013) — `horizon_bars` моделі сигналу. Збій читання моделі вставку не зриває: поле порожнє, CRITICAL
`position_max_hold_bars_unknown`, захист іде далі (позиція лише під біржовим SL). Вхід без сигналу (`MANUAL_TEST`) —
без time-stop.

Транзакції: `apply_fill`/`refresh_position` пишуть у сесію викликача (коміт — за ним) і не чіпають рядок `bots`
(Б1 §6.2, T0.4). Порядок блокувань: рядок позиції (`FOR UPDATE`) → рядок ордера (`link_position`). `positions.version`
росте на кожному записі (OCC зі звіркою, Б1 §8).
"""

from __future__ import annotations

import dataclasses
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final

from sqlalchemy import Row, and_, func, insert, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.ml.artifacts import target_params_of
from app.ml.models import ModelArtifact
from app.risk.models import LedgerEntry
from app.risk.numbers import fixed_context
from app.trading.models import Fill, Order, Position, Signal
from app.trading.order_state import link_position
from app.trading.pnl import FillLeg, fills_pnl

_LOG = get_logger("app.protection.positions")

UNPROTECTED: Final = "ENTRY_FILLED_UNPROTECTED"
PROTECTED: Final = "PROTECTED"
# `positions.close_reason`: чим закрито — ордером бота (`reduceOnly`, зокрема примусове закриття PPM), ордером біржі
# (спрацювання SL/TP позиції, ліквідація, ADL, ручна угода без id), розворотом одним fill (CRITICAL) чи звіркою:
# біржа позиції не бачить, а fills її не закривають (`CLOSED_EXTERNALLY`, `close_externally`, T4.4).
CLOSE_REASONS: Final = ("EXIT", "EXCHANGE", "FLIPPED", "EXTERNAL")
_SIDE_OF_ENTRY: Final = {"BUY": "LONG", "SELL": "SHORT"}


@dataclass(frozen=True, slots=True)
class PositionTrack:
    """Позиція за fills від першого входу (`track_position`).

    `qty` — відкритий розмір (0 — закрита); `opened_qty` — найбільший розмір за життя позиції (для закритої — розмір
    угоди); `realized_pnl` і `fees` — лише по fills до закриття включно; `closed_at_ms` — час fill, що закрив позицію;
    `flipped` — цей fill пройшов через 0; `closing_exec_id` — його `exec_id`; `legs_used` — скільки fills належить
    позиції (решта — вже наступна позиція символу)."""

    side: str
    qty: Decimal
    opened_qty: Decimal
    entry_price: Decimal | None
    realized_pnl: Decimal
    fees: Decimal
    closed_at_ms: int | None
    flipped: bool
    closing_exec_id: str | None
    legs_used: int

    @property
    def closed(self) -> bool:
        return self.closed_at_ms is not None


@fixed_context
def track_position(side: str, legs: Sequence[FillLeg]) -> PositionTrack:
    """Позиція `side` (`LONG`/`SHORT`) з fills у порядку виконання: до першого повернення нетто-кількості в 0.

    Перший fill має відкривати позицію в бік `side`, інакше `ValueError` (fills чужої позиції): викликач — CRITICAL.
    """
    if side not in ("LONG", "SHORT"):
        raise ValueError(f"сторона позиції {side!r} не LONG/SHORT")
    ordered = sorted(legs, key=lambda leg: (leg.ts_ms, leg.exec_id))
    if not ordered:
        raise ValueError("позиція без жодного fill")
    direction = 1 if side == "LONG" else -1
    signed = Decimal(0)
    peak = Decimal(0)
    used = len(ordered)
    closed_at: int | None = None
    flipped = False
    closing: str | None = None
    for index, leg in enumerate(ordered):
        delta = leg.qty if leg.side == "BUY" else -leg.qty
        if index == 0 and delta * direction <= 0:
            raise ValueError(f"перший fill позиції {side} — {leg.side}: fills не цієї позиції")
        signed += delta
        peak = max(peak, signed * direction)
        if signed * direction <= 0:
            used = index + 1
            closed_at = leg.ts_ms
            flipped = signed != 0
            closing = leg.exec_id
            break
    state = fills_pnl(ordered[:used])
    return PositionTrack(
        side=side,
        qty=Decimal(0) if closed_at is not None else state.qty,
        opened_qty=peak,
        entry_price=None if closed_at is not None else state.avg_entry_price,
        realized_pnl=state.realized_pnl,
        fees=state.fees,
        closed_at_ms=closed_at,
        flipped=flipped,
        closing_exec_id=closing,
        legs_used=used,
    )


@dataclass(frozen=True, slots=True)
class PositionChange:
    """Що стало з позицією після запису (для PPM): чи щойно створена, чи закрита, стан захисту, розмір."""

    position_id: uuid.UUID
    account_id: uuid.UUID
    bot_id: uuid.UUID
    symbol: str
    side: str
    qty: Decimal
    status: str
    protection_status: str | None
    unprotected_since_ms: int | None
    sl_price: Decimal | None
    tp_price: Decimal | None
    created: bool
    closed: bool
    flipped: bool
    version: int
    # Виходи за fills перевищили входи, позицію не закрито: PPM дозавантажує fills символу й повторює.
    needs_backfill: bool = False
    # Позицію закрито саме цим записом (а не прочитано вже закриту): PPM робить знімок капіталу й прибирання один раз.
    newly_closed: bool = False
    closed_at_ms: int | None = None


class PositionAnomaly(Exception):
    """Fill не вкладається в позицію бота (вхід без бота, вхід проти відкритої позиції, fills чужої позиції).

    Нічого не записано; викликач — CRITICAL і тригер звірки (ТЗ §11.4)."""


def unlinked_entries(account_id: uuid.UUID) -> Any:
    """`SELECT orders.id` виконаних вхідних ордерів акаунта без позиції (`filled_qty > 0`, `position_id IS NULL`, не
    `EXCHANGE`) — той самий предикат, що «вхід без позиції» в `RiskGate` (п. 3). Fill записано, а позицію — ні (збій
    чи рестарт між транзакціями, сирота після імпорту): позицію створить `apply_fill`. Користуються PPM (`start()`,
    перевірка символу) і звірка (T4.4/T4.5); колонки й фільтри додає викликач."""
    return select(Order.id).where(
        Order.account_id == account_id,
        Order.reduce_only.is_(False),
        Order.origin != "EXCHANGE",
        Order.filled_qty > 0,
        Order.position_id.is_(None),
    )


async def apply_fill(
    session: AsyncSession, *, account_id: uuid.UUID, order_id: uuid.UUID, finalize_flip: bool = False
) -> PositionChange | None:
    """Позиція після запису fill ордера `order_id` (fills — уже в БД, `app/trading/fills.py`).

    - Вхід без позиції → нова `OPEN` позиція `ENTRY_FILLED_UNPROTECTED` (`unprotected_since_ms` = час першого fill
      біржі) і `orders.position_id` в тій самій транзакції.
    - Вхід, ордер біржі чи вихід при відкритій позиції символу → прив'язка ордера (якщо ще без позиції) і перерахунок
      з fills; позиція закрилась — фіналізація (`CLOSED`, чистий PnL, `closed_at_ms`).
    - Ордер біржі чи вихід без відкритої позиції — `None` (нічого робити: позиції бота немає).

    `PositionAnomaly` — вхід проти відкритої позиції іншої сторони чи бота, вхід без бота. Сесія й коміт — викликача.
    """
    order = (
        await session.execute(
            select(
                Order.id,
                Order.account_id,
                Order.mode,
                Order.bot_id,
                Order.origin,
                Order.symbol,
                Order.side,
                Order.reduce_only,
                Order.position_id,
                Order.signal_id,
                Order.tp_price,
            ).where(Order.id == order_id)
        )
    ).one_or_none()
    if order is None:
        raise LookupError(f"ордера {order_id} немає")
    if order.account_id != account_id:
        raise PositionAnomaly(f"ордер {order_id} іншого акаунта")
    if order.position_id is not None:
        linked = await _lock(session, order.position_id)
        if linked.status != "OPEN":
            # Позицію вже закрито іншим шляхом (дозавантаження після читання позиції), а задача з цим fill стояла в
            # черзі позаду. Fill не пізніший за закриття вже врахований — це штатно; пізніший — fills після закриття
            # (помилка обліку): CRITICAL. Закриту позицію не перераховуємо.
            last_fill = (await session.execute(select(func.max(Fill.ts_ms)).where(Fill.order_id == order_id))).scalar()
            counted = last_fill is not None and linked.closed_at_ms is not None and last_fill <= linked.closed_at_ms
            (_LOG.info if counted else _LOG.critical)(
                "fill_of_closed_position" if counted else "fill_after_position_closed",
                order_id=str(order_id),
                position_id=str(linked.id),
                account_id=str(account_id),
                symbol=order.symbol,
            )
            return _change(linked, created=False, flipped=False)
        return await refresh_position(session, linked, finalize_flip=finalize_flip)
    position = await _open_position(session, account_id=account_id, symbol=order.symbol)
    is_entry = not order.reduce_only and order.origin != "EXCHANGE"
    if position is None:
        if not is_entry:
            return None
        if order.bot_id is None:
            raise PositionAnomaly(f"вхід {order_id} без бота: позицію ніхто не веде")
        return await _create(session, order)
    if is_entry and (_SIDE_OF_ENTRY[order.side] != position.side or order.bot_id != position.bot_id):
        raise PositionAnomaly(
            f"вхід {order_id} ({order.side}, бот {order.bot_id}) проти відкритої позиції {position.id} "
            f"({position.side}, бот {position.bot_id})"
        )
    await link_position(session, order_id=order.id, position_id=position.id)
    return await refresh_position(session, position, finalize_flip=finalize_flip)


async def refresh_position(session: AsyncSession, position: Position, *, finalize_flip: bool = False) -> PositionChange:
    """Перерахувати відкриту позицію з fills (рядок має бути взятий `FOR UPDATE` у цій транзакції) і записати.

    Закрилась (сума виходів за fills = сумі входів) — `CLOSED`, `realized_pnl` = чистий PnL (реалізований − комісії +
    funding з `ledger`), `closed_at_ms` — час fill, що закрив. Запис — `version + 1`.

    Виходи за fills **більші** за входи (fill «проходить через 0») найчастіше означають, що частина fills входу ще не
    дійшла (WS загубив, REST запізнюється; Б1 §6.2): позиція не закривається, повертається `needs_backfill=True` —
    PPM дозавантажує fills символу й повторює. `finalize_flip=True` (після дозавантаження) — розворот справжній:
    `CLOSED` з `close_reason = FLIPPED` і CRITICAL; залишок — невідома позиція для звірки.
    """
    if position.status != "OPEN":
        raise ValueError(f"позиція {position.id} уже {position.status}")
    entry_start = await _first_entry_fill_ms(session, position.id)
    opened_at = min(position.opened_at_ms, entry_start) if entry_start is not None else position.opened_at_ms
    legs = await load_position_legs(session, position=position, start_ms=opened_at)
    track = track_position(position.side, legs)
    if track.flipped and not finalize_flip:
        _LOG.warning(
            "position_exits_exceed_entries",
            position_id=str(position.id),
            account_id=str(position.account_id),
            symbol=position.symbol,
            exec_id=track.closing_exec_id,
        )
        return dataclasses.replace(_change(position, created=False, flipped=True), needs_backfill=True)
    values: dict[str, object] = {
        "opened_at_ms": opened_at,
        "version": Position.version + 1,
        "updated_at_ms": now_ms(),
    }
    if position.protection_status == UNPROTECTED and position.unprotected_since_ms is not None:
        # Запізнілий ранній fill входу зсуває відлік дедлайну назад — лише консервативніше (раніше).
        values["unprotected_since_ms"] = min(position.unprotected_since_ms, opened_at)
    if track.closed_at_ms is not None:
        funding = await _funding(session, position=position, opened_at_ms=opened_at, closed_at_ms=track.closed_at_ms)
        values.update(
            status="CLOSED",
            qty=track.opened_qty,
            realized_pnl=track.realized_pnl - track.fees + funding,
            closed_at_ms=track.closed_at_ms,
            close_reason=await _close_reason(session, track),
        )
        if track.flipped:
            _LOG.critical(
                "position_flipped_by_fill",
                position_id=str(position.id),
                account_id=str(position.account_id),
                bot_id=str(position.bot_id),
                symbol=position.symbol,
                exec_id=track.closing_exec_id,
            )
    else:
        values.update(qty=track.qty, entry_price=track.entry_price)
    updated = (
        await session.execute(
            update(Position)
            .where(Position.id == position.id, Position.version == position.version)
            .values(**values)
            .returning(Position)
            .execution_options(synchronize_session=False)
        )
    ).scalar_one()
    await session.refresh(updated)
    if track.closed:
        _LOG.info(
            "position_closed",
            position_id=str(updated.id),
            account_id=str(updated.account_id),
            bot_id=str(updated.bot_id),
            symbol=updated.symbol,
            realized_pnl=str(updated.realized_pnl),
            close_reason=updated.close_reason,
            closed_at_ms=updated.closed_at_ms,
        )
    return dataclasses.replace(_change(updated, created=False, flipped=track.flipped), newly_closed=track.closed)


async def close_externally(session: AsyncSession, position: Position, *, closed_at_ms: int) -> PositionChange:
    """Біржа позиції не бачить, а fills (після дозавантаження й очікування лагу журналу виконань) її не закривають
    (ТЗ §11.4 «позиція в БД, на біржі немає»; звірка T4.4/T4.5): `CLOSED_EXTERNALLY`, `close_reason = EXTERNAL`.

    Рядок має бути взятий `FOR UPDATE` у цій транзакції. PnL — лише з завантажених fills: реалізований по виходах, що
    є, − комісії + funding з `ledger` до `closed_at_ms`; частина без виходу в PnL не потрапляє (виходу немає в fills —
    ціни закриття ми не знаємо). `qty` — найбільший розмір за fills (розмір угоди). Викликач — CRITICAL."""
    if position.status != "OPEN":
        raise ValueError(f"позиція {position.id} уже {position.status}")
    if type(closed_at_ms) is not int or closed_at_ms < 0:
        raise ValueError("closed_at_ms має бути int мс ≥ 0")
    entry_start = await _first_entry_fill_ms(session, position.id)
    opened_at = min(position.opened_at_ms, entry_start) if entry_start is not None else position.opened_at_ms
    legs = await load_position_legs(session, position=position, start_ms=opened_at)
    track = track_position(position.side, legs)
    if track.closed:
        raise ValueError(f"позицію {position.id} закривають fills: це не зовнішнє закриття")
    funding = await _funding(session, position=position, opened_at_ms=opened_at, closed_at_ms=closed_at_ms)
    updated = (
        await session.execute(
            update(Position)
            .where(Position.id == position.id, Position.version == position.version)
            .values(
                status="CLOSED_EXTERNALLY",
                qty=track.opened_qty,
                realized_pnl=track.realized_pnl - track.fees + funding,
                closed_at_ms=closed_at_ms,
                close_reason="EXTERNAL",
                opened_at_ms=opened_at,
                version=Position.version + 1,
                updated_at_ms=now_ms(),
            )
            .returning(Position)
            .execution_options(synchronize_session=False)
        )
    ).scalar_one()
    await session.refresh(updated)
    return dataclasses.replace(_change(updated, created=False, flipped=False), newly_closed=True)


async def mark_protected(
    session: AsyncSession, *, position_id: uuid.UUID, stop_loss: Decimal, take_profit: Decimal | None
) -> PositionChange | None:
    """Біржа підтвердила SL позиції (ненульовий `stop_loss` з WS/REST, ТЗ §9.2): `PROTECTED`, `sl_price` — підтверджене
    значення (з нього відновлюється зниклий SL, Б1 §6.2). `None` — позиція вже не `OPEN`."""
    position = await _lock(session, position_id)
    if position.status != "OPEN":
        return None
    if (
        position.protection_status == PROTECTED
        and position.sl_price == stop_loss
        and (take_profit is None or position.tp_price == take_profit)
    ):
        return _change(position, created=False, flipped=False)
    values: dict[str, object] = {
        "protection_status": PROTECTED,
        "unprotected_since_ms": None,
        "sl_price": stop_loss,
        "version": Position.version + 1,
        "updated_at_ms": now_ms(),
    }
    if take_profit is not None:
        values["tp_price"] = take_profit
    updated = (
        await session.execute(
            update(Position)
            .where(Position.id == position.id, Position.version == position.version)
            .values(**values)
            .returning(Position)
            .execution_options(synchronize_session=False)
        )
    ).scalar_one()
    await session.refresh(updated)
    if position.protection_status != PROTECTED:
        _LOG.info(
            "position_protected",
            position_id=str(updated.id),
            account_id=str(updated.account_id),
            bot_id=str(updated.bot_id),
            symbol=updated.symbol,
            sl_price=str(stop_loss),
        )
    return _change(updated, created=False, flipped=False)


async def load_position_legs(session: AsyncSession, *, position: Position, start_ms: int) -> list[FillLeg]:
    """Fills символу акаунта від `start_ms`, крім fills ордерів, прив'язаних до **іншої** позиції (закриття попередньої
    позиції в ту саму мілісекунду). Межу «до закриття» ставить `track_position`."""
    rows = (
        await session.execute(
            select(Fill.exec_id, Fill.side, Fill.price, Fill.qty, Fill.fee, Fill.fee_currency, Fill.ts_ms)
            .join(Order, Order.id == Fill.order_id)
            .where(
                Fill.account_id == position.account_id,
                Fill.symbol == position.symbol,
                Fill.ts_ms >= start_ms,
                or_(Order.position_id.is_(None), Order.position_id == position.id),
            )
            .order_by(Fill.ts_ms, Fill.exec_id)
        )
    ).all()
    return [
        FillLeg(
            exec_id=row.exec_id,
            side=row.side,
            price=row.price,
            qty=row.qty,
            fee=row.fee,
            fee_currency=row.fee_currency,
            ts_ms=row.ts_ms,
        )
        for row in rows
    ]


async def lock_position(session: AsyncSession, position_id: uuid.UUID) -> Position:
    """Рядок позиції `FOR UPDATE` (свіжий з БД)."""
    return await _lock(session, position_id)


async def open_position(session: AsyncSession, *, account_id: uuid.UUID, symbol: str) -> Position | None:
    """Відкрита позиція символу акаунта `FOR UPDATE` або `None` (одна на символ —
    `uq_positions_account_id_symbol_open`)."""
    return await _open_position(session, account_id=account_id, symbol=symbol)


# --- внутрішнє ---


async def _lock(session: AsyncSession, position_id: uuid.UUID) -> Position:
    position = (
        await session.execute(
            select(Position)
            .where(Position.id == position_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one()
    return position


async def _open_position(session: AsyncSession, *, account_id: uuid.UUID, symbol: str) -> Position | None:
    return (
        await session.execute(
            select(Position)
            .where(Position.account_id == account_id, Position.symbol == symbol, Position.status == "OPEN")
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()


async def _create(session: AsyncSession, order: Row[Any]) -> PositionChange:
    """Нова позиція з першого fill входу `order` (рядок `apply_fill`)."""
    order_id: uuid.UUID = order.id
    first_ts, entry_qty = (
        await session.execute(select(func.min(Fill.ts_ms), func.sum(Fill.qty)).where(Fill.order_id == order_id))
    ).one()
    if first_ts is None:
        raise LookupError(f"у входу {order_id} немає fills")
    model_version: str | None = None
    max_hold_bars: int | None = None
    entry_atr: Decimal | None = None
    horizon_error: str | None = None
    signal_id = order.signal_id
    if signal_id is not None:
        # Статус сигналу не фільтрується (рев'ю T5.2): позиція є — її time-stop береться з сигналу входу.
        signal = (
            await session.execute(
                select(Signal.model_version, Signal.max_hold_bars, Signal.entry_atr).where(Signal.id == signal_id)
            )
        ).one_or_none()
        if signal is not None:
            model_version, max_hold_bars, entry_atr = signal.model_version, signal.max_hold_bars, signal.entry_atr
            if max_hold_bars is None:
                max_hold_bars, horizon_error = await _model_horizon(session, model_version)
    now = now_ms()
    position_id: uuid.UUID = (
        await session.execute(
            insert(Position)
            .values(
                bot_id=order.bot_id,
                account_id=order.account_id,
                mode=order.mode,
                symbol=order.symbol,
                side=_SIDE_OF_ENTRY[order.side],
                status="OPEN",
                qty=entry_qty,
                tp_price=order.tp_price,
                protection_status=UNPROTECTED,
                unprotected_since_ms=first_ts,
                signal_id=signal_id,
                model_version=model_version,
                max_hold_bars=max_hold_bars,
                entry_atr=entry_atr,
                opened_at_ms=first_ts,
                updated_at_ms=now,
            )
            .returning(Position.id)
        )
    ).scalar_one()
    await link_position(session, order_id=order_id, position_id=position_id)
    position = await _lock(session, position_id)
    _LOG.warning(
        "position_opened_unprotected",
        position_id=str(position_id),
        account_id=str(position.account_id),
        bot_id=str(position.bot_id),
        symbol=position.symbol,
        side=position.side,
        unprotected_since_ms=first_ts,
    )
    if horizon_error is not None:
        _LOG.critical(
            "position_max_hold_bars_unknown",
            position_id=str(position_id),
            account_id=str(position.account_id),
            bot_id=str(position.bot_id),
            symbol=position.symbol,
            model_version=model_version,
            error=horizon_error,
            hint="горизонт моделі сигналу не прочитано: time-stop не діє, позиція лише під біржовим SL",
        )
    change = await refresh_position(session, position)
    return dataclasses.replace(change, created=True)


async def _model_horizon(session: AsyncSession, model_version: str) -> tuple[int | None, str | None]:
    """`horizon_bars` моделі сигналу (`target_params`) — `max_hold_bars` сигналу без числа. Будь-який збій — `(None,
    причина)`: читання в savepoint, тож зламаний рядок моделі не зриває транзакцію вставки позиції."""
    try:
        async with session.begin_nested():
            metadata = (
                await session.execute(
                    select(ModelArtifact.metadata_json).where(ModelArtifact.model_version == model_version)
                )
            ).scalar_one()
        return target_params_of(metadata).horizon_bars, None
    except Exception as exc:  # noqa: BLE001 — b2 §6: збій читання моделі не має права зірвати вставку позиції
        return None, f"{type(exc).__name__}: {str(exc)[:200]}"


async def _first_entry_fill_ms(session: AsyncSession, position_id: uuid.UUID) -> int | None:
    """Найраніший fill вхідних ордерів позиції (не `EXCHANGE`): початок позиції й відліку дедлайну."""
    value: int | None = (
        await session.execute(
            select(func.min(Fill.ts_ms))
            .join(Order, Order.id == Fill.order_id)
            .where(Order.position_id == position_id, Order.reduce_only.is_(False), Order.origin != "EXCHANGE")
        )
    ).scalar()
    return value


async def _funding(session: AsyncSession, *, position: Position, opened_at_ms: int, closed_at_ms: int) -> Decimal:
    """Funding символу з журналу (`ledger`, `FUNDING`, «+» отримано) за `(opened_at_ms, closed_at_ms]` (як
    `funding_over_hold`). Журнал може відставати від балансу: виплата, якої ще немає в журналі, у PnL позиції не
    потрапить (відомий залишковий ризик — funding малий відносно SL)."""
    total = (
        await session.execute(
            select(func.coalesce(func.sum(LedgerEntry.amount), 0)).where(
                and_(
                    LedgerEntry.account_id == position.account_id,
                    LedgerEntry.kind == "FUNDING",
                    LedgerEntry.symbol == position.symbol,
                    LedgerEntry.ts_ms > opened_at_ms,
                    LedgerEntry.ts_ms <= closed_at_ms,
                )
            )
        )
    ).scalar_one()
    return Decimal(total)


async def _close_reason(session: AsyncSession, track: PositionTrack) -> str:
    if track.flipped:
        return "FLIPPED"
    origin = (
        await session.execute(
            select(Order.origin).join(Fill, Fill.order_id == Order.id).where(Fill.exec_id == track.closing_exec_id)
        )
    ).scalar_one()
    return "EXCHANGE" if origin == "EXCHANGE" else "EXIT"


def _change(position: Position, *, created: bool, flipped: bool) -> PositionChange:
    return PositionChange(
        position_id=position.id,
        account_id=position.account_id,
        bot_id=position.bot_id,
        symbol=position.symbol,
        side=position.side,
        qty=position.qty,
        status=position.status,
        protection_status=position.protection_status,
        unprotected_since_ms=position.unprotected_since_ms,
        sl_price=position.sl_price,
        tp_price=position.tp_price,
        created=created,
        closed=position.status != "OPEN",
        flipped=flipped,
        version=position.version,
        closed_at_ms=position.closed_at_ms,
    )
