"""Фактичний slippage ордерів бота в `decision_log.slippage_atr` (ТЗ §5.5, §5.2.2; b2 §6 «Slippage»; T5.3 3/3).

Писач — цикл бота (`BotLoop`, наприкінці кожної свічки): обробник fills рядок бота й позицію не чіпає (Б1), тому
писати там не можна. Рядок — один на ордер: частковий `UNIQUE decision_log(order_id) WHERE slippage_atr IS NOT
NULL` (міграція 0013) і `ON CONFLICT DO NOTHING` — повтор свічки, другий екземпляр циклу чи рестарт не дублюють
рядок (інваріант 11), інакше дублі спотворили б середні перекалібрування (T5.8).

**Одиниці й знак** (рішення власника 2026-12-02): частки ATR(t-1) входу (`signals.entry_atr` / `positions.entry_atr`),
«+» — проти угоди: купили дорожче або продали дешевше за опорну ціну. Середня ціна — лише з `fills` (інваріант 8).

**Опорна ціна за типом** (`SlippageKind`, `reason_code` рядка):
- `ENTRY` — вхідний ордер бота (`origin = 'BOT'`, не `reduce_only`, із сигналом): від `open[t]`
  (`signals.reference_price`);
- `TIME_STOP` — вихід з ознакою `orders.exit_reason = 'TIME_STOP'`: від `open` свічки межі (`time_stop_start_ms +
  max_hold_bars` барів — та сама межа, що `scan_time_stops`); ціну дає `open_of` (буфер бота: на Testnet свічки в
  БД не пишуться, рішення 0044). Немає її ще в буфері — рядка поки немає, наступна свічка спробує знову;
- `STOP_LOSS` / `TAKE_PROFIT` — ордер, створений біржею (`origin = 'EXCHANGE'`) зі `stopOrderType` першого fill у
  `payload` події імпорту (`fills.py`): від `positions.sl_price` / `tp_price`, і лише коли позиція вже не `OPEN` —
  інакше fills виходу ще можуть доходити, а рядок пишеться один раз.

Без рядка: виходи PPM і Emergency Stop (`BOT`, `reduce_only`, без ознаки time-stop), ручні закриття з біржі (ордер
`EXCHANGE` без типу умовного ордера), ліквідація й ADL (`EXCHANGE`, `reduce_only`), ордери без опорної ціни чи ATR
(напр. сигнали до міграції 0013), ордери без сигналу (немає моделі, що відкрила угоду). Кандидати — ордери, створені
не раніше за `SLIPPAGE_LOOKBACK_MS`: ордер, якому рядок не написати ніколи, не перечитується вічно.

**Очікуване моделлю** — `CostModel` моделі, що відкрила угоду (`expected_slippage_atr`): версія — `model_version`
сигналу входу (вхід) або сигналу позиції (виходи), модель витрат — `models.metadata_json.cost_model` (те саме джерело,
з яким gate рахував розмір входу; `CostModels` — кеш за версією). Не модель циклу: після `MODEL_SWAP` рядки ордерів
старої моделі інакше отримали б чужу модель витрат (рев'ю T5.3, T5.4 3/3). Нога — як у симуляторі (`trade_sim`):
вхід і time-stop — `ENTRY`, SL — `STOP`, TP — `TARGET`; пишеться в `details` разом із цінами й версією моделі ордера.
Модель витрат, що не читається, чи межа time-stop, яку не порахувати (таймфрейм бота поза `Timeframe`, T5.12), —
error `slippage_row_failed` лише для рядків цієї моделі чи цього ордера.
**Систематичне перевищення** — середнє останніх `SLIPPAGE_SERIES` рядків одного типу бота понад середнє
очікуване: warning раз на серію (`SlippageWatch`), доки середнє не повернеться в межу моделі. Перекалібрування
моделі витрат — звіт `app/ml/slippage_calibration.py` (T5.8 3/4), поза цим модулем.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final

from sqlalchemy import and_, exists, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from app.core.logging import get_logger
from app.exchange.types import StopOrderType, Timeframe
from app.ml.artifacts import cost_model_of
from app.ml.models import ModelArtifact
from app.risk.costs import CostModel, SlippageLeg
from app.risk.numbers import require_decimal
from app.trading.models import ORDER_TERMINAL_STATES, Bot, DecisionLog, Fill, Order, OrderEvent, Position, Signal
from app.trading.time_stop import TIME_STOP_EXIT_REASON, time_stop_start_ms

__all__ = [
    "DETAIL_DELAY_MS",
    "DETAIL_EXPECTED",
    "DETAIL_MODEL_VERSION",
    "SLIPPAGE_DECISION",
    "SLIPPAGE_LOOKBACK_MS",
    "SLIPPAGE_SERIES",
    "SLIPPAGE_STAGE",
    "CostModels",
    "SlippageAlert",
    "SlippageKind",
    "SlippageRecord",
    "SlippageWatch",
    "check_series",
    "exceeds_cost_model",
    "expected_slippage_atr",
    "record_slippage",
    "slippage_atr",
    "slippage_series",
]

_LOG = get_logger(__name__)

# Ордери, старші за це, кандидатами не є (тиждень — 168 свічок 1h): рестарт після довшого простою рядків не допише.
SLIPPAGE_LOOKBACK_MS: Final = 7 * 24 * 3_600_000
# Скільки останніх рядків одного типу усереднює попередження про перевищення моделі витрат (рішення власника).
SLIPPAGE_SERIES: Final = 20
SLIPPAGE_STAGE: Final = "RESULT"
# Ключі `details` рядка, які читає калібрування (`app/ml/slippage_calibration.py`, T5.8): одна назва для писача
# й читача.
DETAIL_EXPECTED: Final = "expected_slippage_atr"
DETAIL_MODEL_VERSION: Final = "model_version"
DETAIL_DELAY_MS: Final = "delay_ms"
SLIPPAGE_DECISION: Final = "SLIPPAGE"
_QUANTUM: Final = Decimal("1e-10")
_SIDES: Final = ("BUY", "SELL")


class SlippageKind(StrEnum):
    """Тип рядка slippage — `reason_code` у `decision_log`."""

    ENTRY = "ENTRY"
    STOP_LOSS = "STOP_LOSS"
    TAKE_PROFIT = "TAKE_PROFIT"
    TIME_STOP = "TIME_STOP"


# Нога моделі витрат для очікуваного slippage — як у симуляторі угоди (`trade_sim`): time-stop — market, нога входу.
_LEGS: Final[Mapping[SlippageKind, SlippageLeg]] = MappingProxyType(
    {
        SlippageKind.ENTRY: SlippageLeg.ENTRY,
        SlippageKind.TIME_STOP: SlippageLeg.ENTRY,
        SlippageKind.STOP_LOSS: SlippageLeg.STOP,
        SlippageKind.TAKE_PROFIT: SlippageLeg.TARGET,
    }
)
_EXCHANGE_KINDS: Final[Mapping[str, SlippageKind]] = MappingProxyType(
    {
        StopOrderType.STOP_LOSS.value: SlippageKind.STOP_LOSS,
        StopOrderType.TAKE_PROFIT.value: SlippageKind.TAKE_PROFIT,
    }
)


# --- чисті функції ---


def slippage_atr(*, side: str, reference: Decimal, average: Decimal, atr: Decimal) -> Decimal:
    """Slippage ордера `side` (`BUY`/`SELL`) у частках ATR, «+» — проти угоди: `BUY` — `(average − reference) / atr`,
    `SELL` — `(reference − average) / atr`. Округлення — до `1e-10` (банківське)."""
    if side not in _SIDES:
        raise ValueError("side має бути BUY або SELL")
    require_decimal("reference", reference, positive=True)
    require_decimal("average", average, positive=True)
    require_decimal("atr", atr, positive=True)
    diff = average - reference if side == "BUY" else reference - average
    return (diff / atr).quantize(_QUANTUM, rounding=ROUND_HALF_EVEN)


def expected_slippage_atr(costs: CostModel, *, kind: SlippageKind, reference: Decimal, atr: Decimal) -> Decimal:
    """Slippage, закладений моделлю витрат для цього типу, у частках ATR (`CostModel.slippage / atr`)."""
    require_decimal("atr", atr, positive=True)
    shift = costs.slippage(price=reference, atr=atr, leg=_LEGS[SlippageKind(kind)])
    return (shift / atr).quantize(_QUANTUM, rounding=ROUND_HALF_EVEN)


def exceeds_cost_model(rows: Sequence[tuple[Decimal, Decimal]]) -> bool | None:
    """Чи середнє фактичного slippage (`rows`: `(фактичний, очікуваний)`) більше за середнє очікуваного. `None` —
    рядків менше за `SLIPPAGE_SERIES` (серії ще немає)."""
    if len(rows) < SLIPPAGE_SERIES:
        return None
    window = rows[:SLIPPAGE_SERIES]
    actual = sum((row[0] for row in window), Decimal(0))
    expected = sum((row[1] for row in window), Decimal(0))
    return actual > expected  # середні з однаковим знаменником


class SlippageWatch:
    """Попередження про систематичне перевищення — раз на серію для кожного типу (стан у пам'яті циклу бота:
    після рестарту поточна серія попереджає ще раз)."""

    def __init__(self) -> None:
        self._flagged: set[SlippageKind] = set()

    def update(self, kind: SlippageKind, rows: Sequence[tuple[Decimal, Decimal]]) -> bool:
        """`True` — серія щойно почала перевищувати модель (час попередити)."""
        verdict = exceeds_cost_model(rows)
        if verdict is None:
            return False
        if not verdict:
            self._flagged.discard(kind)
            return False
        if kind in self._flagged:
            return False
        self._flagged.add(kind)
        return True


# --- БД ---


class CostModels:
    """Модель витрат за версією моделі — `cost_model` рядка `models` (`metadata_json`, те саме джерело, що gate).
    Кеш у пам'яті циклу бота: рецепт зареєстрованої моделі не змінюється (`load_registered_model` звіряє файли з
    ним). Збій читання не кешується — наступна свічка спробує знову."""

    def __init__(self) -> None:
        self._cache: dict[str, CostModel] = {}

    async def get(self, session: AsyncSession, model_version: str) -> CostModel:
        cached = self._cache.get(model_version)
        if cached is not None:
            return cached
        metadata = await session.scalar(
            select(ModelArtifact.metadata_json).where(ModelArtifact.model_version == model_version)
        )
        if not isinstance(metadata, Mapping):
            raise LookupError(f"моделі {model_version} немає в реєстрі")
        costs = cost_model_of(metadata)
        self._cache[model_version] = costs
        return costs


@dataclass(frozen=True, slots=True)
class SlippageRecord:
    """Записаний рядок slippage."""

    order_id: uuid.UUID
    signal_id: uuid.UUID | None
    kind: SlippageKind
    slippage_atr: Decimal
    expected_atr: Decimal
    reference_price: Decimal
    average_price: Decimal
    atr: Decimal
    model_version: str


@dataclass(frozen=True, slots=True)
class SlippageAlert:
    """Серія одного типу перевищує модель витрат."""

    kind: SlippageKind
    mean_slippage_atr: Decimal
    mean_expected_atr: Decimal
    rows: int


@dataclass(frozen=True, slots=True)
class _Candidate:
    order_id: uuid.UUID
    side: str
    signal_id: uuid.UUID | None
    kind: SlippageKind
    reference: Decimal
    atr: Decimal
    model_version: str  # модель, що відкрила угоду: сигнал входу або сигнал позиції
    reference_ms: int | None  # відкриття опорної свічки (вхід — `t`, time-stop — межа); SL/TP — немає


async def record_slippage(
    sessions: async_sessionmaker[AsyncSession],
    *,
    bot_id: uuid.UUID,
    now: int,
    cost_models: CostModels,
    open_of: Callable[[int], Decimal | None],
) -> list[SlippageRecord]:
    """Дописати рядки slippage термінальних ордерів бота з виконанням (див. docstring модуля). Повертає лише щойно
    записані: рядок, який уже є (повтор), — `ON CONFLICT DO NOTHING`, у результат не входить."""
    async with sessions() as session, session.begin():
        candidates = await _candidates(session, bot_id=bot_id, now=now, open_of=open_of)
        if not candidates:
            return []
        executions = await _executions(session, [candidate.order_id for candidate in candidates])
        written: list[SlippageRecord] = []
        for candidate in candidates:
            execution = executions.get(candidate.order_id)
            if execution is None:
                continue  # `filled_qty > 0`, а fills ще немає (кеш і fills пишуться разом — недосяжно)
            try:
                # Рядок одного ордера не зриває решту (рев'ю T5.3): збій — error, savepoint, наступний кандидат.
                async with session.begin_nested():
                    costs = await cost_models.get(session, candidate.model_version)
                    record = await _insert(session, candidate, execution, bot_id=bot_id, now=now, costs=costs)
            except Exception as exc:  # noqa: BLE001 — журнал: рядок цього ордера пропущено, наступна свічка спробує
                _LOG.error(
                    "slippage_row_failed",
                    bot_id=str(bot_id),
                    order_id=str(candidate.order_id),
                    kind=candidate.kind.value,
                    model_version=candidate.model_version,
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                )
                continue
            if record is not None:
                written.append(record)
    return written


async def slippage_series(
    session: AsyncSession, *, bot_id: uuid.UUID, kind: SlippageKind
) -> list[tuple[Decimal, Decimal]]:
    """Останні `SLIPPAGE_SERIES` рядків типу `kind` бота: `(фактичний, очікуваний)`, найновіші першими. Рядок без
    очікуваного в `details` (не нашого писача) пропускається."""
    rows = (
        await session.execute(
            select(DecisionLog.slippage_atr, DecisionLog.details)
            .where(
                DecisionLog.bot_id == bot_id,
                DecisionLog.stage == SLIPPAGE_STAGE,
                DecisionLog.decision == SLIPPAGE_DECISION,
                DecisionLog.reason_code == SlippageKind(kind).value,
                DecisionLog.slippage_atr.is_not(None),
            )
            .order_by(DecisionLog.id.desc())
            .limit(SLIPPAGE_SERIES)
        )
    ).all()
    series: list[tuple[Decimal, Decimal]] = []
    for actual, details in rows:
        expected = details.get(DETAIL_EXPECTED) if isinstance(details, Mapping) else None
        if actual is None or not isinstance(expected, str):
            continue
        series.append((actual, Decimal(expected)))
    return series


async def check_series(
    sessions: async_sessionmaker[AsyncSession],
    watch: SlippageWatch,
    *,
    bot_id: uuid.UUID,
    kinds: Iterable[SlippageKind],
) -> list[SlippageAlert]:
    """Перевірити серії типів, що щойно отримали рядок; повертає нові попередження (раз на серію)."""
    alerts: list[SlippageAlert] = []
    async with sessions() as session:
        for kind in sorted(set(kinds)):
            series = await slippage_series(session, bot_id=bot_id, kind=kind)
            if watch.update(kind, series):
                count = Decimal(len(series))
                alerts.append(
                    SlippageAlert(
                        kind=kind,
                        mean_slippage_atr=(sum((row[0] for row in series), Decimal(0)) / count).quantize(_QUANTUM),
                        mean_expected_atr=(sum((row[1] for row in series), Decimal(0)) / count).quantize(_QUANTUM),
                        rows=len(series),
                    )
                )
    return alerts


# --- внутрішнє ---


@dataclass(frozen=True, slots=True)
class _Execution:
    average: Decimal
    first_fill_ms: int


async def _insert(
    session: AsyncSession,
    candidate: _Candidate,
    execution: _Execution,
    *,
    bot_id: uuid.UUID,
    now: int,
    costs: CostModel,
) -> SlippageRecord | None:
    record = SlippageRecord(
        order_id=candidate.order_id,
        signal_id=candidate.signal_id,
        kind=candidate.kind,
        slippage_atr=slippage_atr(
            side=candidate.side, reference=candidate.reference, average=execution.average, atr=candidate.atr
        ),
        expected_atr=expected_slippage_atr(
            costs, kind=candidate.kind, reference=candidate.reference, atr=candidate.atr
        ),
        reference_price=candidate.reference,
        average_price=execution.average,
        atr=candidate.atr,
        model_version=candidate.model_version,
    )
    details = _details(record)
    # Затримка виконання від опорної свічки: пізній вихід (повтори, розбіжність розміру, простій) видно в рядку,
    # а не лише як великий slippage (рев'ю T5.3; калібрування T5.8 відсікає рядки з `delay_ms` > 60 с, від'ємним
    # чи без нього).
    details["first_fill_ms"] = execution.first_fill_ms
    if candidate.reference_ms is not None:
        details["reference_ms"] = candidate.reference_ms
        details[DETAIL_DELAY_MS] = execution.first_fill_ms - candidate.reference_ms
    inserted = (
        await session.execute(
            pg_insert(DecisionLog)
            .values(
                bot_id=bot_id,
                signal_id=record.signal_id,
                order_id=record.order_id,
                stage=SLIPPAGE_STAGE,
                decision=SLIPPAGE_DECISION,
                reason_code=record.kind.value,
                slippage_atr=record.slippage_atr,
                details=details,
                ts_ms=now,
            )
            .on_conflict_do_nothing(
                index_elements=[DecisionLog.order_id], index_where=DecisionLog.slippage_atr.is_not(None)
            )
            .returning(DecisionLog.id)
        )
    ).scalar_one_or_none()
    return None if inserted is None else record


def _details(record: SlippageRecord) -> dict[str, Any]:
    return {
        "kind": record.kind.value,
        "reference_price": format(record.reference_price, "f"),
        "average_price": format(record.average_price, "f"),
        "atr": format(record.atr, "f"),
        DETAIL_EXPECTED: format(record.expected_atr, "f"),
        DETAIL_MODEL_VERSION: record.model_version,
    }


async def _candidates(
    session: AsyncSession, *, bot_id: uuid.UUID, now: int, open_of: Callable[[int], Decimal | None]
) -> list[_Candidate]:
    entry_signal = aliased(Signal)
    position_signal = aliased(Signal)
    import_payload = (
        select(OrderEvent.payload)
        .where(OrderEvent.order_id == Order.id, OrderEvent.from_state.is_(None))
        .order_by(OrderEvent.id)
        .limit(1)
        .scalar_subquery()
    )
    written = exists().where(DecisionLog.order_id == Order.id, DecisionLog.slippage_atr.is_not(None))
    rows = (
        await session.execute(
            select(
                Order.id,
                Order.side,
                Order.origin,
                Order.signal_id,
                Order.exit_reason,
                entry_signal.reference_price.label("entry_reference"),
                entry_signal.entry_atr.label("entry_signal_atr"),
                entry_signal.entry_candle_open_time_ms.label("entry_ms"),
                entry_signal.model_version.label("entry_model"),
                Position.status.label("position_status"),
                Position.signal_id.label("position_signal_id"),
                Position.sl_price,
                Position.tp_price,
                Position.entry_atr.label("position_atr"),
                Position.max_hold_bars,
                Position.opened_at_ms,
                position_signal.entry_candle_open_time_ms.label("position_entry_ms"),
                position_signal.entry_atr.label("position_signal_atr"),
                position_signal.model_version.label("position_model"),
                Bot.timeframe,
                import_payload.label("import_payload"),
            )
            .join(Bot, Bot.id == Order.bot_id)
            .outerjoin(entry_signal, entry_signal.id == Order.signal_id)
            .outerjoin(Position, Position.id == Order.position_id)
            .outerjoin(position_signal, position_signal.id == Position.signal_id)
            .where(
                Order.bot_id == bot_id,
                Order.state.in_(ORDER_TERMINAL_STATES),
                Order.filled_qty > 0,
                Order.created_at_ms >= now - SLIPPAGE_LOOKBACK_MS,
                ~written,
                or_(
                    and_(Order.origin == "BOT", Order.reduce_only.is_(False), Order.signal_id.is_not(None)),
                    Order.exit_reason == TIME_STOP_EXIT_REASON,
                    and_(Order.origin == "EXCHANGE", Order.reduce_only.is_(False), Order.position_id.is_not(None)),
                ),
            )
            .order_by(Order.created_at_ms, Order.id)
        )
    ).all()
    candidates: list[_Candidate] = []
    for row in rows:
        try:
            candidate = _classify(row, open_of=open_of)
        except ValueError as exc:
            # Межу time-stop не порахувати (таймфрейм бота поза `Timeframe`, T5.12): лише рядок цього ордера.
            _LOG.error(
                "slippage_row_failed",
                bot_id=str(bot_id),
                order_id=str(row.id),
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            continue
        if candidate is not None:
            candidates.append(candidate)
    return candidates


def _classify(row: Any, *, open_of: Callable[[int], Decimal | None]) -> _Candidate | None:
    """Тип і опорна ціна ордера-кандидата; `None` — рядка немає (поки або взагалі)."""
    if row.origin == "BOT" and row.exit_reason is None and row.signal_id is not None:
        return _candidate(
            row,
            SlippageKind.ENTRY,
            row.entry_reference,
            row.entry_signal_atr,
            row.signal_id,
            model_version=row.entry_model,
            reference_ms=row.entry_ms,
        )
    exit_atr = row.position_atr if row.position_atr is not None else row.position_signal_atr
    if row.exit_reason == TIME_STOP_EXIT_REASON:
        if row.max_hold_bars is None or row.opened_at_ms is None:
            return None
        bar_ms = Timeframe(row.timeframe).duration_ms
        start = time_stop_start_ms(entry_open_ms=row.position_entry_ms, opened_at_ms=row.opened_at_ms, bar_ms=bar_ms)
        boundary = start + row.max_hold_bars * bar_ms
        return _candidate(
            row,
            SlippageKind.TIME_STOP,
            open_of(boundary),
            exit_atr,
            row.position_signal_id,
            model_version=row.position_model,
            reference_ms=boundary,
        )
    if row.origin == "EXCHANGE":
        payload = row.import_payload
        stop = payload.get("stop_order_type") if isinstance(payload, Mapping) else None
        kind = _EXCHANGE_KINDS.get(stop) if isinstance(stop, str) else None
        if kind is None or row.position_status in (None, "OPEN"):
            return None
        reference = row.sl_price if kind is SlippageKind.STOP_LOSS else row.tp_price
        return _candidate(row, kind, reference, exit_atr, row.position_signal_id, model_version=row.position_model)
    return None


def _candidate(
    row: Any,
    kind: SlippageKind,
    reference: Decimal | None,
    atr: Decimal | None,
    signal_id: uuid.UUID | None,
    *,
    model_version: str | None,
    reference_ms: int | None = None,
) -> _Candidate | None:
    if reference is None or atr is None or reference <= 0 or atr <= 0 or model_version is None:
        return None
    return _Candidate(
        order_id=row.id,
        side=row.side,
        signal_id=signal_id,
        kind=kind,
        reference=reference,
        atr=atr,
        model_version=model_version,
        reference_ms=reference_ms,
    )


async def _executions(session: AsyncSession, order_ids: Sequence[uuid.UUID]) -> dict[uuid.UUID, _Execution]:
    """Середня ціна виконання з `fills` (інваріант 8: `Σ price·qty / Σ qty`) і час першого fill."""
    rows = (
        await session.execute(
            select(Fill.order_id, func.sum(Fill.price * Fill.qty), func.sum(Fill.qty), func.min(Fill.ts_ms))
            .where(Fill.order_id.in_(order_ids))
            .group_by(Fill.order_id)
        )
    ).all()
    return {
        order_id: _Execution(average=notional / qty, first_fill_ms=int(first))
        for order_id, notional, qty, first in rows
        if qty is not None and qty > 0
    }
