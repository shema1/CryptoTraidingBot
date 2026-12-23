"""Коридор результатів моделі: правило зупинки після кожної закритої угоди (ТЗ §5.7; T5.8 1/3, рішення 0049).

Коридор рахує перехід моделі в `CANDIDATE` (`ml.statistics.live_corridor`, блочний bootstrap out-of-sample угод
рецепта) і пише в `models.live_corridor`: для кожного N — 5-й перцентиль сумарного R (`p5_cum_r`) і найдовша серія
збитків зразка (`max_loss_streak`). Тут він лише читається.

**Угода** — закрита позиція бота з сигналом (`positions.signal_id`; `MANUAL_TEST` без сигналу — не угода моделі).
**R угоди** — той самий знаменник, що в бектесті (`BacktestTrade.r_multiple`): чистий PnL позиції
(`positions.realized_pnl`: fills, комісії, funding) / (`loss_per_unit` × виконана кількість входу). `loss_per_unit` —
бюджет стопа на одиницю з `PositionSize`: `RiskGate` кладе його в допуск, `create_order` — у `details` рядка
`decision_log` `RISK`/`APPROVE` вхідного ордера; виконана кількість — `orders.filled_qty` цього ордера.

**Серія** — на `(bot_id, model_version)`, де версія — модель **сигналу входу** (не модель циклу після `MODEL_SWAP`),
у порядку входу (`opened_at_ms`). Серія збитків — `risk.limits.next_consecutive_losses` (та сама функція, що в
лімітах і бектесті); `CLOSED_EXTERNALLY` — збиток за будь-якого PnL (рішення 0040), а в сумарний R іде
`min(R, −1)` (рішення власника 2026-12-04, 0049 п. 2): fill виходу загубився, PnL позиції — лише комісії й funding,
і без поправки сумарний R був би завищений приблизно на 1R. R з PnL пишеться в `details.r_from_pnl`.

**Порушення:** сумарний R строго нижче `p5_cum_r[N]` (після кінця коридору — останнього; на угоді `n_trades + 1` —
один warning `live_corridor_exhausted`) **або** серія строго більша за 1.5 × `max_loss_streak`. У Demo і Live
(`CORRIDOR_STOP_MODES`) — причина `MODEL_UNDERPERFORMS` (знімає лише людина, ТЗ §6.1) і CRITICAL
`model_underperforms` (Telegram); на Testnet ціни нереалістичні — лише warning `live_corridor_breach_testnet`.

**Одна оцінка на позицію** тримає БД (`bot_trade_results`, міграція 0016): PK `position_id` і UNIQUE кроку серії;
рядок і причина паузи — однією транзакцією, `ON CONFLICT DO NOTHING` — повтор свічки чи другий екземпляр циклу не
дублює оцінку й не ставить паузу вдруге.

**Fail-closed:** угода, яку не виміряти (немає `loss_per_unit`, виконаної кількості чи PnL), — рядок
`UNMEASURABLE` без зміни серії, CRITICAL `corridor_trade_unmeasurable` і в Demo/Live — пауза (людина розбирається).

**Механічний артефакт** (позначка `metadata_json.mechanical`, T5.18, рішення 0065) коридору не має: у Demo/Testnet його
угода — рядок `NO_CORRIDOR` з R і серією, без порогу й без паузи. Невимірна угода — як у всіх. Ознака — позначка, а не
статус: угода, закрита після `RETIRED`, теж оцінюється. У Live винятку немає: модель без коридору — `ValueError`.

Зламаний коридор моделі — `ValueError`, рядка немає: `has_unevaluated_trades` лишається `True`, і цикл бота не
входить (`CORRIDOR_PENDING`), доки оцінка не пройде.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Final

from sqlalchemy import exists, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import get_logger
from app.ml.models import MECHANICAL_KEY, ModelArtifact
from app.risk.limits import next_consecutive_losses
from app.risk.numbers import fixed_context, require_decimal
from app.trading.bot_status import add_pause_reason
from app.trading.models import BotTradeResultRow, DecisionLog, Order, Position, Signal

_LOG = get_logger(__name__)

MODEL_UNDERPERFORMS: Final = "MODEL_UNDERPERFORMS"
# Причина відмови входу, поки закрита угода бота не оцінена (рішення 0049).
CORRIDOR_PENDING: Final = "CORRIDOR_PENDING"
# ТЗ §5.7: зупиняє лише в Demo і Live; на Testnet ціни нереалістичні — коридор лише пишеться в лог.
CORRIDOR_STOP_MODES: Final[frozenset[str]] = frozenset({"demo", "live"})
# Межа серії збитків — 1.5 × максимуму бектесту, у цілих: `2 × серія > 3 × максимум`.
_STREAK_NUMERATOR: Final = 3
_STREAK_DENOMINATOR: Final = 2

# R позиції `CLOSED_EXTERNALLY` у серії — не більше повного збитку стопа (рішення 0049 п. 2).
_FULL_LOSS_R: Final = Decimal(-1)

MEASURED: Final = "MEASURED"
UNMEASURABLE: Final = "UNMEASURABLE"
# Угода механічного артефакту: R і серія є, порогу й паузи немає (ТЗ §5.7, рішення 0065).
NO_CORRIDOR: Final = "NO_CORRIDOR"
_MECHANICAL_MODES: Final[frozenset[str]] = frozenset({"demo", "testnet"})


# --- чисті функції ---


@dataclass(frozen=True, slots=True)
class Corridor:
    """`models.live_corridor`: `p5_cum_r[N-1]` — поріг сумарного R після N угод; `max_loss_streak` — серія зразка."""

    p5_cum_r: tuple[Decimal, ...]
    max_loss_streak: int


@dataclass(frozen=True, slots=True)
class SeriesState:
    """Стан серії `(bot_id, model_version)` після `n_trades` виміряних угод."""

    n_trades: int = 0
    cum_r: Decimal = Decimal(0)
    loss_streak: int = 0


@dataclass(frozen=True, slots=True)
class CorridorVerdict:
    threshold_cum_r: Decimal
    below_corridor: bool
    streak_exceeded: bool
    exhausted: bool  # угод більше, ніж у коридорі: поріг — останній
    first_beyond: bool  # перша угода після кінця коридору (warning один раз)

    @property
    def breach(self) -> bool:
        return self.below_corridor or self.streak_exceeded


def parse_corridor(payload: Any) -> Corridor:
    """`live_corridor` з метаданих (рядки Decimal, `ml.statistics.corridor_payload`). Зламаний — `ValueError`."""
    if not isinstance(payload, Mapping):
        raise ValueError("live_corridor: очікувався об'єкт")
    n_trades = payload.get("n_trades")
    p5 = payload.get("p5_cum_r")
    streak = payload.get("max_loss_streak")
    if not isinstance(n_trades, list) or not isinstance(p5, list) or not p5 or len(n_trades) != len(p5):
        raise ValueError("live_corridor: n_trades і p5_cum_r мають бути непорожніми списками однакової довжини")
    if n_trades != list(range(1, len(p5) + 1)):
        raise ValueError("live_corridor: n_trades має бути 1..N без пропусків")
    values: list[Decimal] = []
    for item in p5:
        if type(item) is not str:
            raise ValueError("live_corridor: p5_cum_r — рядки Decimal")
        try:
            value = Decimal(item)
        except InvalidOperation as exc:
            raise ValueError(f"live_corridor: p5_cum_r {item!r} — не Decimal") from exc
        if not value.is_finite():
            raise ValueError("live_corridor: p5_cum_r має бути скінченним")
        values.append(value)
    if type(streak) is not int or streak < 0:
        raise ValueError("live_corridor: max_loss_streak має бути int ≥ 0")
    return Corridor(p5_cum_r=tuple(values), max_loss_streak=streak)


@fixed_context
def trade_r(*, net_pnl: Decimal, loss_per_unit: Decimal, entry_qty: Decimal) -> Decimal:
    """R угоди = чистий PnL / (`loss_per_unit` × виконана кількість входу) — знаменник бектесту."""
    require_decimal("net_pnl", net_pnl)
    require_decimal("loss_per_unit", loss_per_unit, positive=True)
    require_decimal("entry_qty", entry_qty, positive=True)
    return net_pnl / (loss_per_unit * entry_qty)


def counted_r(r_multiple: Decimal, *, closed_externally: bool) -> Decimal:
    """R, що йде в серію: `CLOSED_EXTERNALLY` — щонайменше повний збиток стопа, `min(R, −1)` (рішення 0049 п. 2)."""
    require_decimal("r_multiple", r_multiple)
    return min(r_multiple, _FULL_LOSS_R) if closed_externally else r_multiple


@fixed_context
def next_series(state: SeriesState, r_multiple: Decimal, *, closed_externally: bool) -> SeriesState:
    """Стан після ще однієї угоди. Серія збитків — як у лімітах; `CLOSED_EXTERNALLY` — збиток (рішення 0040) з
    `min(R, −1)` у сумарному R (рішення 0049 п. 2)."""
    counted = counted_r(r_multiple, closed_externally=closed_externally)
    return SeriesState(
        n_trades=state.n_trades + 1,
        cum_r=state.cum_r + counted,
        loss_streak=next_consecutive_losses(state.loss_streak, counted),
    )


def check_corridor(corridor: Corridor, state: SeriesState) -> CorridorVerdict:
    """Чи стан серії порушує коридор (строго нижче порогу N або серія строго більша за 1.5 × максимуму)."""
    if state.n_trades < 1:
        raise ValueError("n_trades має бути ≥ 1: оцінюється стан після угоди")
    size = len(corridor.p5_cum_r)
    exhausted = state.n_trades > size
    threshold = corridor.p5_cum_r[min(state.n_trades, size) - 1]
    return CorridorVerdict(
        threshold_cum_r=threshold,
        below_corridor=state.cum_r < threshold,
        streak_exceeded=_STREAK_DENOMINATOR * state.loss_streak > _STREAK_NUMERATOR * corridor.max_loss_streak,
        exhausted=exhausted,
        first_beyond=state.n_trades == size + 1,
    )


# --- оцінка закритих угод бота ---


@dataclass(frozen=True, slots=True)
class BotTradeResult:
    """Записана оцінка однієї угоди (для логу й тестів)."""

    position_id: uuid.UUID
    model_version: str
    outcome: str
    r_multiple: Decimal | None
    n_trades: int | None
    cum_r: Decimal | None
    loss_streak: int | None
    threshold_cum_r: Decimal | None
    max_loss_streak: int | None  # `None` — коридору немає (механічний артефакт)
    below_corridor: bool
    streak_exceeded: bool
    paused: bool
    first_beyond: bool
    problem: str | None = None

    @property
    def breach(self) -> bool:
        return self.below_corridor or self.streak_exceeded


def _unevaluated(bot_id: uuid.UUID) -> Any:
    return (
        Position.bot_id == bot_id,
        Position.status != "OPEN",
        Position.signal_id.is_not(None),
        ~exists().where(BotTradeResultRow.position_id == Position.id),
    )


async def has_unevaluated_trades(session: AsyncSession, bot_id: uuid.UUID) -> bool:
    """Чи є в бота закрита угода без оцінки: тоді новий вхід — `CORRIDOR_PENDING` (fail-closed)."""
    found = await session.scalar(select(Position.id).where(*_unevaluated(bot_id)).limit(1))
    return found is not None


async def evaluate_closed_trades(
    sessions: async_sessionmaker[AsyncSession],
    *,
    bot_id: uuid.UUID,
    account_id: uuid.UUID,
    symbol: str,
    mode: str,
    now_ms_value: int,
) -> list[BotTradeResult]:
    """Оцінити закриті угоди бота без оцінки, у порядку входу, кожну — своєю транзакцією. Повертає записані.

    Зламаний коридор моделі — `ValueError` (оцінки немає, вхід заблоковано до виправлення); раніше записані угоди
    лишаються записаними."""
    async with sessions() as session:
        candidates = (
            (
                await session.execute(
                    select(Position.id).where(*_unevaluated(bot_id)).order_by(Position.opened_at_ms, Position.id)
                )
            )
            .scalars()
            .all()
        )
    written: list[BotTradeResult] = []
    for position_id in candidates:
        result = await _evaluate_one(sessions, position_id, bot_id=bot_id, mode=mode, now_ms_value=now_ms_value)
        if result is None:
            continue
        written.append(result)
        _log_result(result, bot_id=bot_id, account_id=account_id, symbol=symbol, mode=mode)
    return written


@dataclass(frozen=True, slots=True)
class _Measure:
    r_multiple: Decimal | None
    problem: str | None
    details: dict[str, Any]


async def _evaluate_one(
    sessions: async_sessionmaker[AsyncSession],
    position_id: uuid.UUID,
    *,
    bot_id: uuid.UUID,
    mode: str,
    now_ms_value: int,
) -> BotTradeResult | None:
    async with sessions() as session, session.begin():
        row = (
            await session.execute(
                select(
                    Position.account_id,
                    Position.status,
                    Position.realized_pnl,
                    Position.signal_id,
                    Signal.model_version,
                )
                .join(Signal, Signal.id == Position.signal_id)
                .where(Position.id == position_id)
            )
        ).one()
        model_version: str = row.model_version
        model = (
            await session.execute(
                select(ModelArtifact.live_corridor, ModelArtifact.metadata_json).where(
                    ModelArtifact.model_version == model_version
                )
            )
        ).one()
        mechanical = mode in _MECHANICAL_MODES and model.metadata_json.get(MECHANICAL_KEY) is True
        corridor = None if mechanical else parse_corridor(model.live_corridor)
        measure = await _measure(session, row.signal_id, row.realized_pnl)
        measure.details["position_status"] = row.status
        measure.details["corridor_n_trades"] = None if corridor is None else len(corridor.p5_cum_r)
        stops = mode in CORRIDOR_STOP_MODES
        if measure.r_multiple is None:
            result = BotTradeResult(
                position_id=position_id,
                model_version=model_version,
                outcome=UNMEASURABLE,
                r_multiple=None,
                n_trades=None,
                cum_r=None,
                loss_streak=None,
                threshold_cum_r=None,
                max_loss_streak=None if corridor is None else corridor.max_loss_streak,
                below_corridor=False,
                streak_exceeded=False,
                paused=stops,
                first_beyond=False,
                problem=measure.problem,
            )
        else:
            externally = row.status == "CLOSED_EXTERNALLY"
            state = next_series(
                await _series(session, bot_id, model_version), measure.r_multiple, closed_externally=externally
            )
            verdict = None if corridor is None else check_corridor(corridor, state)
            measure.details["r_from_pnl"] = format(measure.r_multiple, "f")
            result = BotTradeResult(
                position_id=position_id,
                model_version=model_version,
                outcome=NO_CORRIDOR if verdict is None else MEASURED,
                r_multiple=counted_r(measure.r_multiple, closed_externally=externally),
                n_trades=state.n_trades,
                cum_r=state.cum_r,
                loss_streak=state.loss_streak,
                threshold_cum_r=None if verdict is None else verdict.threshold_cum_r,
                max_loss_streak=None if corridor is None else corridor.max_loss_streak,
                below_corridor=verdict is not None and verdict.below_corridor,
                streak_exceeded=verdict is not None and verdict.streak_exceeded,
                paused=verdict is not None and stops and verdict.breach,
                first_beyond=verdict is not None and verdict.first_beyond,
            )
        inserted = await session.scalar(
            pg_insert(BotTradeResultRow)
            .values(
                position_id=position_id,
                bot_id=bot_id,
                account_id=row.account_id,
                mode=mode,
                model_version=model_version,
                outcome=result.outcome,
                r_multiple=result.r_multiple,
                n_trades=result.n_trades,
                cum_r=result.cum_r,
                loss_streak=result.loss_streak,
                threshold_cum_r=result.threshold_cum_r,
                max_loss_streak=result.max_loss_streak,
                below_corridor=result.below_corridor,
                streak_exceeded=result.streak_exceeded,
                paused=result.paused,
                details=measure.details,
                evaluated_at_ms=now_ms_value,
            )
            # Лише конфлікт позиції — «вже оцінено». Конфлікт кроку серії (`n_trades` зайнятий іншою позицією) —
            # `IntegrityError`: оцінка не мовчить і не ламає порядок серії, повтор — наступна свічка (рев'ю T5.8).
            .on_conflict_do_nothing(index_elements=["position_id"])
            .returning(BotTradeResultRow.id)
        )
        if inserted is None:
            # Оцінку вже записав інший екземпляр циклу (повтор свічки, рестарт): ні рядка, ні паузи вдруге.
            _LOG.info("corridor_trade_already_evaluated", bot_id=str(bot_id), position_id=str(position_id))
            return None
        if result.paused:
            await add_pause_reason(session, bot_id, MODEL_UNDERPERFORMS, now_ms_value=now_ms_value)
    return result


async def _measure(session: AsyncSession, signal_id: uuid.UUID, realized_pnl: Decimal | None) -> _Measure:
    """R угоди з PnL позиції, `loss_per_unit` допуску й виконаної кількості входу; чого бракує — `problem`."""
    details: dict[str, Any] = {"realized_pnl": None if realized_pnl is None else format(realized_pnl, "f")}
    entry = (
        await session.execute(
            select(Order.id, Order.filled_qty).where(Order.signal_id == signal_id, Order.reduce_only.is_(False))
        )
    ).one_or_none()
    if entry is None:
        return _Measure(None, "no_entry_order", details)
    details["entry_order_id"] = str(entry.id)
    details["entry_qty"] = format(entry.filled_qty, "f")
    approval = await session.scalar(
        select(DecisionLog.details)
        .where(DecisionLog.order_id == entry.id, DecisionLog.stage == "RISK", DecisionLog.decision == "APPROVE")
        .order_by(DecisionLog.id.desc())
        .limit(1)
    )
    loss_per_unit = _decimal_field(approval, "loss_per_unit")
    details["loss_per_unit"] = None if loss_per_unit is None else format(loss_per_unit, "f")
    if loss_per_unit is None or loss_per_unit <= 0:
        return _Measure(None, "no_loss_per_unit", details)
    if entry.filled_qty <= 0:
        return _Measure(None, "entry_not_filled", details)
    if realized_pnl is None:
        return _Measure(None, "no_realized_pnl", details)
    r_multiple = trade_r(net_pnl=realized_pnl, loss_per_unit=loss_per_unit, entry_qty=entry.filled_qty)
    return _Measure(r_multiple, None, details)


def _decimal_field(details: Any, name: str) -> Decimal | None:
    if not isinstance(details, Mapping):
        return None
    raw = details.get(name)
    if type(raw) is not str:
        return None
    try:
        value = Decimal(raw)
    except InvalidOperation:
        return None
    return value if value.is_finite() else None


async def _series(session: AsyncSession, bot_id: uuid.UUID, model_version: str) -> SeriesState:
    last = (
        await session.execute(
            select(BotTradeResultRow.n_trades, BotTradeResultRow.cum_r, BotTradeResultRow.loss_streak)
            .where(
                BotTradeResultRow.bot_id == bot_id,
                BotTradeResultRow.model_version == model_version,
                BotTradeResultRow.outcome.in_((MEASURED, NO_CORRIDOR)),
            )
            .order_by(BotTradeResultRow.n_trades.desc())
            .limit(1)
        )
    ).one_or_none()
    if last is None:
        return SeriesState()
    return SeriesState(n_trades=last.n_trades, cum_r=last.cum_r, loss_streak=last.loss_streak)


def _text(value: Decimal | None) -> str | None:
    return None if value is None else format(value, "f")


def _log_result(result: BotTradeResult, *, bot_id: uuid.UUID, account_id: uuid.UUID, symbol: str, mode: str) -> None:
    fields: dict[str, Any] = {
        "bot_id": str(bot_id),
        "account_id": str(account_id),
        "symbol": symbol,
        "mode": mode,
        "position_id": str(result.position_id),
        "model_version": result.model_version,
    }
    if result.outcome == UNMEASURABLE:
        _LOG.critical(
            "corridor_trade_unmeasurable",
            **fields,
            problem=result.problem,
            paused=result.paused,
            hint="угоду не виміряти в R (немає loss_per_unit, виконаної кількості чи PnL) — розібрати вручну "
            "(ТЗ §5.7, рішення 0049); пауза MODEL_UNDERPERFORMS знімається лише вручну",
        )
        return
    series = {
        "n_trades": result.n_trades,
        "r_multiple": _text(result.r_multiple),
        "cum_r": _text(result.cum_r),
        "p5_cum_r": _text(result.threshold_cum_r),
        "loss_streak": result.loss_streak,
        "max_loss_streak": result.max_loss_streak,
    }
    _LOG.info(
        "corridor_trade_evaluated",
        **fields,
        **series,
        outcome=result.outcome,
        breach=result.breach,
        paused=result.paused,
    )
    if result.first_beyond:
        _LOG.warning(
            "live_corridor_exhausted",
            **fields,
            **series,
            hint="угод більше, ніж у коридорі моделі: поріг — останній p5_cum_r (рішення 0049)",
        )
    if not result.breach:
        return
    if result.paused:
        _LOG.critical(
            "model_underperforms",
            **fields,
            **series,
            below_corridor=result.below_corridor,
            streak_exceeded=result.streak_exceeded,
            hint="результат моделі нижче коридору бектесту — бот на паузі MODEL_UNDERPERFORMS, відновлення лише "
            "вручну (ТЗ §5.7)",
        )
    else:
        _LOG.warning(
            "live_corridor_breach_testnet",
            **fields,
            **series,
            below_corridor=result.below_corridor,
            streak_exceeded=result.streak_exceeded,
        )


__all__: Sequence[str] = (
    "CORRIDOR_PENDING",
    "CORRIDOR_STOP_MODES",
    "MEASURED",
    "MODEL_UNDERPERFORMS",
    "NO_CORRIDOR",
    "UNMEASURABLE",
    "BotTradeResult",
    "Corridor",
    "CorridorVerdict",
    "SeriesState",
    "check_corridor",
    "counted_r",
    "evaluate_closed_trades",
    "has_unevaluated_trades",
    "next_series",
    "parse_corridor",
    "trade_r",
)
