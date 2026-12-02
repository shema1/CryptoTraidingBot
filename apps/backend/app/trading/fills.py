"""Виконання (fills): запис з дедуплікацією за `exec_id`, зіставлення з ордером, стан ордера від fill (ТЗ §7.2, §11.2;
T3.4).

Ті самі виконання приходять і з приватного WS, і з REST-дозавантаження (`fetch_executions`), у будь-якому порядку й
з дублями. Дедуплікацію тримає БД (`fills.exec_id UNIQUE`, `ON CONFLICT DO NOTHING`), а не перевірка в коді: повтор
того самого `exec_id` — `DUPLICATE` без запису; той самий `exec_id` з іншим змістом — `FillMismatch` (CRITICAL).

Зіставлення з ордером — за id ордера біржі в межах акаунта, далі за нашим `clientOrderId`:
- знайдено — рядок ордера блокується `FOR UPDATE` до вставки fill: конкурентні fills того самого ордера (WS і REST
  одночасно) рахуються по черзі, і кеш `filled_qty` (`order_state.sync_filled_qty`) бачить їх усі;
- ордера немає і `clientOrderId` порожній — ордер створила біржа (спрацювання TP/SL позиції, ліквідація, ADL):
  `order_state.import_exchange_order` (`origin = 'EXCHANGE'`, `bot_id` — активний бот акаунта на символі);
- ордера немає, але `clientOrderId` є — ручний ордер або ордер іншого комп'ютера: fill **не** пишеться
  (`UNKNOWN_ORDER`, CRITICAL), рішення — за звіркою (ТЗ §11.4, T4.4);
- розбіжність акаунта, символу, сторони чи id — `FillMismatch` (CRITICAL), нічого не пишеться.

Стан ордера від fill — лише через `order_state.transition_order` з джерелом `WS`/`REST`: `SUBMITTING` → `OPEN` →
`PARTIALLY_FILLED`/`FILLED`, `SUBMISSION_UNKNOWN`/`OPEN`/`PENDING_CANCEL` → `PARTIALLY_FILLED`/`FILLED`,
`PARTIALLY_FILLED` → `FILLED`. Застарілий fill (ордер уже далі) — без переходу. Fill ордера в `REJECTED` чи
`CREATED` пишеться (PnL і позиція рахуються лише з fills, T0.4), але це CRITICAL: ордер, який вважали не відправленим,
виконався (`FillResult.contradicts_order_state` — викликач переводить акаунт у звірку). Позицію обробник не чіпає й
рядок `bots` не оновлює (T0.4); імпорт ордера біржі з `bot_id` лише бере `FOR SHARE` на бота через тригер
`ctb_bot_children_guard()` (коротко, у межах транзакції fill; взаємне блокування — повтор `40P01`). Позиції — Position
Protection Manager і звірка (T4.3, T4.4).

`ingest_fill` — окрема транзакція на fill з повтором при взаємному блокуванні (SQLSTATE `40P01`) і гонці імпорту
ордера біржі (`23505`); `backfill_fills` — дозавантаження через REST. Сума, середня ціна, комісії й PnL — лише з
`fills` (`app/trading/pnl.py`).
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import ExecType
from app.exchange.types import Fill as ExchangeFill
from app.trading.models import Bot, Fill, Order, Position
from app.trading.order_state import (
    EXCHANGE_ID_EDGES,
    ExchangeOrderImport,
    FilledQty,
    OrderRef,
    import_exchange_order,
    sync_filled_qty,
    transition_order,
)
from app.trading.pnl import FillLeg

_LOG = get_logger("app.trading.fills")

FILL_SOURCES: Final = ("WS", "REST")
# Скільки разів `ingest_fill` пробує транзакцію (включно з першою) при взаємному блокуванні чи гонці імпорту.
INGEST_ATTEMPTS: Final = 3
_RETRYABLE_SQLSTATES: Final = frozenset({"40P01", "23505"})  # deadlock_detected, unique_violation (імпорт ордера)
# Виконання, яке за визначенням зменшує позицію: ліквідація (bust) і ADL.
_REDUCING_EXEC_TYPES: Final = frozenset({ExecType.BUST_TRADE, ExecType.ADL_TRADE})


class FillOutcome(StrEnum):
    RECORDED = "RECORDED"
    DUPLICATE = "DUPLICATE"
    UNKNOWN_ORDER = "UNKNOWN_ORDER"


@dataclass(frozen=True, slots=True)
class FillResult:
    """Результат запису fill. `order_id`/`order_state` — `None` лише для `UNKNOWN_ORDER`.

    `contradicts_order_state` — fill записано, але він суперечить стану ордера (ордер у `CREATED`/`REJECTED` або сума
    fills `CANCELED`/`EXPIRED` ордера дорівнює `qty`): позиція могла відкритися поза відомим ботові станом — викликач
    переводить акаунт у звірку, як і для `FillMismatch`/`UNKNOWN_ORDER` (рев'ю T3.4).
    """

    outcome: FillOutcome
    exec_id: str
    order_id: uuid.UUID | None
    order_state: str | None
    contradicts_order_state: bool = False


class FillMismatch(Exception):
    """Fill суперечить БД (інший акаунт, символ, сторона, id ордера; той самий `exec_id` з іншим змістом).

    Нічого не пишеться; викликач — CRITICAL і звірка (ТЗ §11.4). Повтор того самого fill дасть ту саму помилку.
    """


class FillIngestError(Exception):
    """Дозавантаження записало все, що змогло, але частину fills записати не вдалося (кожен — CRITICAL у лозі).

    `earliest_ts_ms` — найранішій `ts_ms` невдалих fills: наступне дозавантаження має стартувати не пізніше (T3.5)."""

    def __init__(self, failed: Sequence[str], *, earliest_ts_ms: int | None = None) -> None:
        super().__init__(f"не записано fills: {', '.join(failed)}")
        self.failed = tuple(failed)
        self.earliest_ts_ms = earliest_ts_ms


@dataclass(frozen=True, slots=True)
class BackfillResult:
    """Підсумок `backfill_fills`. `last_ts_ms` — найбільший `ts_ms` отриманих fills; `None` — біржа нічого не
    віддала. Курсор наступного дозавантаження веде викликач: супервізор потоку (`app/reconcile/stream.py`) бере старт
    від найранішого неперевіреного REST-вікна з перекриттям, бо найновіший записаний fill може бути новішим за
    пропущений.
    `contradictions` — записані fills з `contradicts_order_state` (викликач переводить акаунт у звірку, T3.5)."""

    recorded: int
    duplicates: int
    unknown_orders: int
    last_ts_ms: int | None
    contradictions: int = 0


@dataclass(frozen=True, slots=True)
class _OrderRow:
    id: uuid.UUID
    account_id: uuid.UUID
    client_order_id: str | None
    exchange_order_id: str | None
    symbol: str
    side: str


async def record_fill(session: AsyncSession, *, account_id: uuid.UUID, fill: ExchangeFill, source: str) -> FillResult:
    """Записати fill у транзакції викликача (коміт — за викликачем). Див. docstring модуля.

    Вставка fill, кеш ордера й перехід стану — в одному savepoint: збій будь-якого кроку не лишає fill без кешу чи
    кеш без fill.
    """
    if type(fill) is not ExchangeFill:
        raise ValueError("fill має бути app.exchange.types.Fill")
    if source not in FILL_SOURCES:
        raise ValueError("fill приходить лише з біржі (WS/REST)")
    mode = (
        await session.execute(select(ExchangeAccount.mode).where(ExchangeAccount.id == account_id))
    ).scalar_one_or_none()
    if mode is None:
        raise LookupError(f"акаунта {account_id} немає")
    order = await _match_order(session, account_id=account_id, fill=fill)
    if order is None and fill.client_order_id is not None:
        _LOG.critical(
            "fill_unknown_order",
            exec_id=fill.exec_id,
            client_order_id=fill.client_order_id,
            exchange_order_id=fill.exchange_order_id,
            symbol=fill.symbol,
            account_id=str(account_id),
            source=source,
        )
        return FillResult(outcome=FillOutcome.UNKNOWN_ORDER, exec_id=fill.exec_id, order_id=None, order_state=None)
    async with session.begin_nested():
        if order is None:
            ref = await import_exchange_order(
                session,
                await _exchange_order(session, account_id=account_id, mode=mode, fill=fill),
                source=source,
                reason="exchange_fill",
                # Тип умовного ордера біржі — лише тут: окремої колонки немає, за ним цикл бота відрізняє
                # спрацювання SL від TP і від ручного закриття (slippage, T5.3 3/3).
                payload={
                    "exec_id": fill.exec_id,
                    "exec_type": fill.exec_type.value,
                    "stop_order_type": None if fill.stop_order_type is None else fill.stop_order_type.value,
                },
            )
            order_id = ref.id
        else:
            order_id = order.id
        inserted = (
            await session.execute(
                pg_insert(Fill)
                .values(
                    exec_id=fill.exec_id,
                    order_id=order_id,
                    account_id=account_id,
                    mode=mode,
                    symbol=fill.symbol,
                    side=fill.side.value,
                    price=fill.price,
                    qty=fill.qty,
                    fee=fill.fee,
                    fee_currency=fill.fee_currency,
                    is_maker=fill.is_maker,
                    ts_ms=fill.ts_ms,
                )
                .on_conflict_do_nothing(index_elements=[Fill.exec_id])
                .returning(Fill.id)
            )
        ).scalar_one_or_none()
        if inserted is None:
            await _check_duplicate(session, account_id=account_id, order_id=order_id, fill=fill)
            state = (await session.execute(select(Order.state).where(Order.id == order_id))).scalar_one()
            _LOG.debug("fill_duplicate", exec_id=fill.exec_id, order_id=str(order_id), source=source)
            return FillResult(outcome=FillOutcome.DUPLICATE, exec_id=fill.exec_id, order_id=order_id, order_state=state)
        cache = await sync_filled_qty(session, order_id)
        state, contradiction = await _advance(session, cache, fill=fill, source=source)
    _LOG.info(
        "fill_recorded",
        exec_id=fill.exec_id,
        order_id=str(order_id),
        client_order_id=cache.ref.client_order_id,
        symbol=fill.symbol,
        side=fill.side.value,
        qty=str(fill.qty),
        price=str(fill.price),
        filled_qty=str(cache.filled_qty),
        order_state=state,
        source=source,
    )
    return FillResult(
        outcome=FillOutcome.RECORDED,
        exec_id=fill.exec_id,
        order_id=order_id,
        order_state=state,
        contradicts_order_state=contradiction,
    )


async def ingest_fill(
    sessions: async_sessionmaker[AsyncSession], *, account_id: uuid.UUID, fill: ExchangeFill, source: str
) -> FillResult:
    """`record_fill` у власній транзакції. Взаємне блокування (`40P01`) чи гонка імпорту ордера біржі (`23505`) —
    повтор усієї транзакції до `INGEST_ATTEMPTS` разів (T0.4). Будь-який інший збій — CRITICAL і виняток далі:
    викликач (WS-споживач, дозавантаження) переводить акаунт у звірку."""
    for attempt in range(1, INGEST_ATTEMPTS + 1):
        try:
            async with sessions() as session, session.begin():
                return await record_fill(session, account_id=account_id, fill=fill, source=source)
        except DBAPIError as exc:
            sqlstate = getattr(exc.orig, "sqlstate", None)
            if sqlstate in _RETRYABLE_SQLSTATES and attempt < INGEST_ATTEMPTS:
                _LOG.warning("fill_ingest_retry", exec_id=fill.exec_id, sqlstate=sqlstate, attempt=attempt)
                continue
            _log_failed(fill, account_id=account_id, source=source, error=exc)
            raise
        except Exception as exc:
            _log_failed(fill, account_id=account_id, source=source, error=exc)
            raise
    raise AssertionError("недосяжно: остання спроба повертає або кидає")  # pragma: no cover


async def backfill_fills(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    *,
    account_id: uuid.UUID,
    start_ms: int,
    end_ms: int | None = None,
    symbol: str | None = None,
    priority: RequestPriority = RequestPriority.RECONCILE,
    on_recorded: Callable[[], None] | None = None,
    on_result: Callable[[ExchangeFill, FillResult], None] | None = None,
    on_unknown: Callable[[ExchangeFill], None] | None = None,
) -> BackfillResult:
    """Дозавантажити виконання через REST (`fetch_executions`, ТЗ §11.2) і записати кожне (`ingest_fill`, `REST`).

    Збій біржі — виняток адаптера (нічого не записано, «порожньо» не буває). Fill, який не вдалося записати, не
    зупиняє решту: після всіх — `FillIngestError` з переліком (кожен уже CRITICAL у лозі). `on_recorded` викликається,
    якщо записано хоч один новий fill (знімок капіталу після fill, ТЗ §15). `on_result` — кожен **новий** fill
    (`RECORDED`) одразу після запису: fill входу з будь-якого джерела йде в PPM символу (T3.5, T4.3). `on_unknown` —
    кожен fill `UNKNOWN_ORDER` (не записано): стартова звірка шукає за ним ордер-сироту й імпортує його (T4.4).
    """
    fills = await adapter.fetch_executions(priority=priority, start_ms=start_ms, end_ms=end_ms, symbol=symbol)
    counts = dict.fromkeys(FillOutcome, 0)
    contradictions = 0
    failed: list[str] = []
    failed_ts: list[int] = []
    for fill in fills:
        try:
            result = await ingest_fill(sessions, account_id=account_id, fill=fill, source="REST")
        except Exception:  # noqa: BLE001 — уже CRITICAL в `ingest_fill`; решта fills записується, далі виняток
            failed.append(fill.exec_id)
            failed_ts.append(fill.ts_ms)
            continue
        counts[result.outcome] += 1
        contradictions += result.contradicts_order_state
        if on_result is not None and result.outcome is FillOutcome.RECORDED:
            on_result(fill, result)
        if on_unknown is not None and result.outcome is FillOutcome.UNKNOWN_ORDER:
            on_unknown(fill)
    if counts[FillOutcome.RECORDED] and on_recorded is not None:
        on_recorded()
    if failed:
        raise FillIngestError(failed, earliest_ts_ms=min(failed_ts))
    return BackfillResult(
        recorded=counts[FillOutcome.RECORDED],
        duplicates=counts[FillOutcome.DUPLICATE],
        unknown_orders=counts[FillOutcome.UNKNOWN_ORDER],
        last_ts_ms=max((fill.ts_ms for fill in fills), default=None),
        contradictions=contradictions,
    )


async def load_fill_legs(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    symbol: str,
    start_ms: int | None = None,
    end_ms: int | None = None,
) -> list[FillLeg]:
    """Fills акаунта за символом з `ts_ms` у `[start_ms, end_ms)` у порядку виконання — вхід для `pnl.fills_pnl`."""
    query = select(Fill.exec_id, Fill.side, Fill.price, Fill.qty, Fill.fee, Fill.fee_currency, Fill.ts_ms).where(
        Fill.account_id == account_id, Fill.symbol == symbol
    )
    if start_ms is not None:
        query = query.where(Fill.ts_ms >= start_ms)
    if end_ms is not None:
        query = query.where(Fill.ts_ms < end_ms)
    rows = (await session.execute(query.order_by(Fill.ts_ms, Fill.exec_id))).all()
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


# --- внутрішнє ---


async def _match_order(session: AsyncSession, *, account_id: uuid.UUID, fill: ExchangeFill) -> _OrderRow | None:
    """Ордер fill за id біржі (в межах акаунта), далі за `clientOrderId`; рядок блокується `FOR UPDATE`."""
    columns = (Order.id, Order.account_id, Order.client_order_id, Order.exchange_order_id, Order.symbol, Order.side)
    row = (
        await session.execute(
            select(*columns)
            .where(Order.account_id == account_id, Order.exchange_order_id == fill.exchange_order_id)
            .with_for_update()
        )
    ).one_or_none()
    if row is None and fill.client_order_id is not None:
        row = (
            await session.execute(
                select(*columns).where(Order.client_order_id == fill.client_order_id).with_for_update()
            )
        ).one_or_none()
    if row is None:
        return None
    order = _OrderRow(
        id=row.id,
        account_id=row.account_id,
        client_order_id=row.client_order_id,
        exchange_order_id=row.exchange_order_id,
        symbol=row.symbol,
        side=row.side,
    )
    problem: str | None = None
    if order.account_id != account_id:
        problem = "ордер іншого акаунта"
    elif fill.client_order_id is not None and order.client_order_id not in (None, fill.client_order_id):
        problem = "clientOrderId fill не цього ордера"
    elif order.exchange_order_id is not None and order.exchange_order_id != fill.exchange_order_id:
        problem = "id ордера біржі fill не цього ордера"
    elif (order.symbol, order.side) != (fill.symbol, fill.side.value):
        problem = "символ або сторона fill не збігаються з ордером"
    if problem is not None:
        _mismatch(problem, fill=fill, account_id=account_id, order_id=order.id)
    return order


async def _exchange_order(
    session: AsyncSession, *, account_id: uuid.UUID, mode: str, fill: ExchangeFill
) -> ExchangeOrderImport:
    """Ордер біржі з першого fill. `reduce_only` — лише коли виконання за визначенням зменшує позицію (ліквідація,
    ADL): з fill не видно, чи це SL/TP позиції, чи ручний ордер без id, а хибне «лише зменшує» небезпечніше."""
    bot_id = (
        await session.execute(
            select(Bot.id).where(Bot.account_id == account_id, Bot.symbol == fill.symbol, Bot.status != "STOPPED")
        )
    ).scalar_one_or_none()
    position_id = (
        await session.execute(
            select(Position.id).where(
                Position.account_id == account_id, Position.symbol == fill.symbol, Position.status == "OPEN"
            )
        )
    ).scalar_one_or_none()
    limit = fill.is_maker  # мейкерське виконання можливе лише в лімітного ордера
    return ExchangeOrderImport(
        account_id=account_id,
        mode=mode,
        bot_id=bot_id,
        position_id=position_id,
        symbol=fill.symbol,
        side=fill.side.value,
        order_type="LIMIT" if limit else "MARKET",
        reduce_only=fill.exec_type in _REDUCING_EXEC_TYPES,
        qty=fill.qty,
        exchange_order_id=fill.exchange_order_id,
        price=fill.price if limit else None,
    )


async def _check_duplicate(
    session: AsyncSession, *, account_id: uuid.UUID, order_id: uuid.UUID, fill: ExchangeFill
) -> None:
    """Повтор `exec_id`: той самий зміст — дубль; інший — `FillMismatch` (savepoint викликача відкочується)."""
    stored = (
        await session.execute(
            select(
                Fill.order_id,
                Fill.account_id,
                Fill.symbol,
                Fill.side,
                Fill.price,
                Fill.qty,
                Fill.fee,
                Fill.fee_currency,
                Fill.ts_ms,
            ).where(Fill.exec_id == fill.exec_id)
        )
    ).one()
    expected = (
        order_id,
        account_id,
        fill.symbol,
        fill.side.value,
        fill.price,
        fill.qty,
        fill.fee,
        fill.fee_currency,
        fill.ts_ms,
    )
    if tuple(stored) != expected:
        _mismatch("той самий exec_id з іншим змістом", fill=fill, account_id=account_id, order_id=order_id)


async def _advance(session: AsyncSession, cache: FilledQty, *, fill: ExchangeFill, source: str) -> tuple[str, bool]:
    """Стан ордера за кешем fills; застарілий fill — без переходу. Повертає стан після запису і чи fill суперечить
    стану ордера (тоді — CRITICAL і звірка у викликача)."""
    ref: OrderRef = cache.ref
    target = "FILLED" if cache.filled_qty >= cache.qty else "PARTIALLY_FILLED"
    payload = {"exec_id": fill.exec_id, "filled_qty": cache.filled_qty}

    def exchange_id(from_state: str, to_state: str) -> str | None:
        # Перший факт біржі (`EXCHANGE_ID_EDGES`) вимагає id завжди — навіть якщо його вже записав
        # `record_exchange_order_id` (рев'ю T3.4): той самий id тригер дозволяє, збіг перевірив `_match_order`.
        # На інших ребрах — лише якщо ще не записаний.
        if (from_state, to_state) in EXCHANGE_ID_EDGES or cache.exchange_order_id is None:
            return fill.exchange_order_id
        return None

    if ref.state == "SUBMITTING":
        ref = await transition_order(
            session,
            ref,
            "OPEN",
            source=source,
            reason="fill",
            payload=payload,
            exchange_order_id=exchange_id("SUBMITTING", "OPEN"),
        )
    if ref.state in ("SUBMISSION_UNKNOWN", "OPEN", "PENDING_CANCEL") or (
        ref.state == "PARTIALLY_FILLED" and target == "FILLED"
    ):
        ref = await transition_order(
            session,
            ref,
            target,
            source=source,
            reason="fill",
            payload=payload,
            exchange_order_id=exchange_id(ref.state, target),
        )
    elif ref.state in ("CREATED", "REJECTED") or (ref.state in ("CANCELED", "EXPIRED") and target == "FILLED"):
        # Ордер, який вважали не відправленим / не виконаним, виконався: fill записано, рішення — за звіркою.
        _LOG.critical(
            "fill_contradicts_order_state",
            exec_id=fill.exec_id,
            order_id=str(ref.id),
            client_order_id=ref.client_order_id,
            order_state=ref.state,
            filled_qty=str(cache.filled_qty),
            qty=str(cache.qty),
        )
        return ref.state, True
    return ref.state, False


def _mismatch(problem: str, *, fill: ExchangeFill, account_id: uuid.UUID, order_id: uuid.UUID) -> None:
    _LOG.critical(
        "fill_mismatch",
        problem=problem,
        exec_id=fill.exec_id,
        order_id=str(order_id),
        client_order_id=fill.client_order_id,
        exchange_order_id=fill.exchange_order_id,
        symbol=fill.symbol,
        account_id=str(account_id),
    )
    raise FillMismatch(f"{problem}: exec_id {fill.exec_id}")


def _log_failed(fill: ExchangeFill, *, account_id: uuid.UUID, source: str, error: BaseException) -> None:
    _LOG.critical(
        "fill_ingest_failed",
        exec_id=fill.exec_id,
        client_order_id=fill.client_order_id,
        exchange_order_id=fill.exchange_order_id,
        symbol=fill.symbol,
        account_id=str(account_id),
        source=source,
        error_type=type(error).__name__,
    )
