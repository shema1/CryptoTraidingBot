"""Цикл бота на закритті свічки (ТЗ §5.5, §5.5.1, §6.3; T5.2 4/5, тайм-аут входу — 5/5).

Контракт — `docs/architecture/b2-bot.md` §5 «Порядок однієї закритої свічки», «Прогрів», «Відновлення», §8–§11.
Одна задача на бота (`run_bot`), під наглядом акаунта в `TradingRuntime` (смерть задачі — бот `ERROR`, захист
акаунта працює далі). Свічки дає `CandleFeed` (WS основний канал, REST резерв), дані й цілісність вікна —
`BotMarketData`.

**Старт задачі** (`run_bot`): рядок бота → перший прохід таймера `entry_timeout_s` (`EntryTimeouts.check`: вік
вхідного ордера після рестарту, до моделі й даних) → модель (`require_model_for_start` + `load_registered_model`,
файли — у потоці) → `BotMarketData.restore()` → `CandleFeed(after_open_ms=)` і таймер `EntryTimeouts.run()` у фонових
задачах (падіння будь-якої — смерть задачі бота) → прогрів інференсу на рядку буфера (без сигналу й ордера) →
застаріла `MODEL_SWAP` (перервана процедура) знімається → відновлення своїх `NEW`/`EXECUTING` (таблиця b2 §5) →
свічки.

**Одна закрита свічка `t-1`** (`on_candle`, під `asyncio.Lock` бота; `T` — відкриття `t`):
1. бот `STOPPED` (або рядка немає) — задача завершується без помилки; інакше свічка обробляється за будь-якого
   статусу (b2 §5). Спершу time-stop: синхронне пробудження виконавця акаунта з межею свічки за часом біржі
   (`TimeStopWaker.wake("candle", exchange_ms=T)`, T5.3 2/3, T5.12; закриття веде виконавець
   `app/trading/time_stop.py`, лок бота на час відправки не тримається) — **до** кроку даних, щоб докачування не
   затримувало закриття; далі `BotMarketData.on_closed` — буфер, запис (Demo/Live), цілісність вікна, `DATA_GAP`;
2. `MODEL_SWAP`
   (`app/trading/model_swap.py`, T5.4 2/3): застаріла причина знімається, є pending і бот без позиції — процедура з
   5 кроків. `DONE` — модель (і буфер, якщо джерела інші) підміняються в пам'яті вже після коміту, вікно нового
   буфера перевіряється заново, і та сама свічка йде далі новою моделлю; інакше — старою; далі коридор результатів
   (`app/trading/corridor.py`, T5.8 1/3, ТЗ §5.7): закриті угоди бота без оцінки — у `bot_trade_results`, порушення
   в Demo/Live — `MODEL_UNDERPERFORMS` (до кандидата: вхід цієї свічки вже бачить паузу). Збій — CRITICAL
   `corridor_evaluation_failed`, свічка йде далі, а вхід блокує відмова `CORRIDOR_PENDING` (крок 9);
3. свої сигнали `NEW`/`EXECUTING`: вхідний ордер термінальний з виконанням — `DONE`, без виконання —
   `EXPIRED_UNEXECUTED` + `decision_log`; ордера немає і сигнал stale — `EXPIRED_UNEXECUTED`; живий ордер — далі за
   його станом;
4. свічку `T` уже оброблено в пам'яті (дубль каналу, повтор після винятку інференсу) — далі нічого; свіжий сигнал `T`
   без ордера (повтор після збою) — відновлення, як у таблиці b2 §5;
5. вікно неціле (`row is None`) — інференсу немає; рядок сигналу `T` уже є в БД — теж (b2 §9);
6. `open[t]` — `CandleFeed.open_price` з межею `T + max_signal_age_ms − OPEN_PRICE_RESERVE_MS`; `None` — входу немає;
7. ряд правила (`BotMarketData.entry_series`: закриті свічки + копія `t` з `open[t]`) → `primary_side`; `None` —
   сигналу немає;
8. ATR(t-1) (`atr_before_entry`, той самий, що в дослідженні) і інференс: meta — `infer_entry`, `rule_only` —
   `accept_primary`. Будь-який виняток — error `bot_inference_failed`, свічка вже позначена обробленою, сигналу немає;
9. сигнал однією транзакцією разом із `decision_log` (`SIGNAL`): `SKIP` — одразу `EXPIRED_UNEXECUTED` з причиною
   правила; `ENTER` з позицією бота, відкритою зараз або ще на `open[t]` (закрита з `closed_at_ms ≥ t`, time-stop —
   і трохи раніше: `_held_at_open`, рішення 0056), чи з живим вхідним ордером (`POSITION_OPEN`), stale
   (`SIGNAL_STALE`), бот не `RUNNING` (`BOT_NOT_RUNNING`), закрита угода без оцінки коридору (`CORRIDOR_PENDING`),
   годинник (`CLOCK_BLOCKED`), інструмент (`INSTRUMENT_BLOCKED`: `entry_block` за кешем, разом з інтервалом funding,
   T2.31), зламане налаштування `bots.config["max_hold_bars"]` (`MAX_HOLD_BARS_INVALID`) — одразу
   `EXPIRED_UNEXECUTED` з другим рядком журналу; інакше `NEW`.
   Сигнал несе `open[t]` (`reference_price`) і ATR(t-1) (`entry_atr`), `ENTER` — ще й
   `max_hold_bars` (`risk.limits.bot_max_hold_bars`: горизонт моделі, бот може лише скоротити; T5.3), який копіює
   позиція входу. `UNIQUE (bot_id, entry_candle_open_time_ms)`: рядок уже є — новий не вставляється, входу немає;
10. вхід (`_enter`): `ensure_held()` (виняток летить далі: lock втрачено) → `gate.admit` (відмова — сигнал
    `EXPIRED_UNEXECUTED`, журнал пише gate) → `set_leverage(permit.leverage)` з межею в залишок допуску (збій —
    `LEVERAGE_FAILED`) → `stream.entries_confirmed` ще раз під локом входів (`ENTRIES_NOT_CONFIRMED`) →
    `check_entry_allowed` у своїй транзакції (`ENTRY_BLOCKED`) → `NEW → EXECUTING` і `create_order(permit=)` однією
    транзакцією (`PermitError` — `PERMIT_EXPIRED`) → `submit_order(RECONCILE, permit=, reconcile=stream.trigger)`.
    Після будь-якої відмови сигнал не лишається в `NEW`.
11. slippage (`app/trading/slippage.py`, T5.3 3/3) — після кроків 1–10, за будь-якого статусу, крім `STOPPED`:
    термінальні ордери бота з виконанням (вхід, time-stop, спрацювання SL/TP біржі після закриття позиції) — по
    рядку `decision_log` (`RESULT`, `SLIPPAGE`) на ордер, `ON CONFLICT DO NOTHING`; очікуване — модель витрат моделі,
    що відкрила угоду (сигнал входу / позиції, T5.4 3/3), а не моделі циклу; середнє останніх 20 рядків типу
    понад модель витрат — warning `slippage_exceeds_cost_model` раз на серію. Збій — error, бот працює далі.

Журнал: `stage = SIGNAL` — рішення моделі й відмови до gate, `RISK` — gate, `ORDER` — плече, звірка, блок входу,
ордер, `RESULT` — фактичний slippage (крок 11). Статус бота цикл не пише (крім `DATA_GAP` через `BotMarketData` і
`MODEL_SWAP` через `ModelSwap` — обидва модулем статусів): `ERROR` після смерті задачі ставить нагляд.
"""

from __future__ import annotations

import asyncio
import functools
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final, Protocol

from sqlalchemy import Select, and_, exists, insert, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.stdlib import BoundLogger

from app.core.clock import CLOCK_DRIFT_LIMIT_MS, monotonic_ms, now_ms
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.bybit import ExchangeMode
from app.exchange.errors import ExchangeError
from app.exchange.instruments import InstrumentEntryBlock, entry_block, rules_rejected_at_ms
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import PositionSide, Timeframe
from app.ml.artifacts import (
    ArtifactError,
    LoadedModel,
    accept_primary,
    cost_model_of,
    infer_entry,
    load_registered_model,
    require_model_for_start,
    strategy_from_metadata,
    target_params_of,
    warm_up_model,
)
from app.ml.decision import ENTER
from app.ml.features import FeatureBuffer, FeatureRows
from app.ml.models import is_mechanical
from app.ml.strategy import primary_side
from app.ml.trade_sim import SimCandle, atr_before_entry
from app.risk.costs import DEFAULT_MAX_SIGNAL_AGE_MS, entry_is_stale
from app.risk.gate import EntryRejection, EntryRequest, ProcessLock, RiskGate
from app.risk.limits import bot_max_hold_bars
from app.risk.permit import EntryPermit, PermitError
from app.trading.bot_data import BotDataSource, BotMarketData, WindowCheck, model_data_sources
from app.trading.candle_feed import CandleFeed, ClosedCandle, KlineSource
from app.trading.corridor import CORRIDOR_PENDING, evaluate_closed_trades, has_unevaluated_trades
from app.trading.entry_timeout import EntryTimeouts
from app.trading.model_swap import ModelSwap, SwapOutcome
from app.trading.models import ORDER_TERMINAL_STATES, Bot, DecisionLog, Order, Position, Signal
from app.trading.order_state import NewOrder, SubmissionBlocked, check_entry_allowed, create_order
from app.trading.slippage import CostModels, SlippageWatch, check_series, record_slippage
from app.trading.submission import SubmissionPolicy, SubmitOutcome, submit_order
from app.trading.time_stop import TIME_STOP_EXIT_REASON, TimeStopWaker

__all__ = [
    "ACTIVE_BOT_STATUSES",
    "OPEN_PRICE_RESERVE_MS",
    "PROCESSED_MEMORY",
    "BotContext",
    "BotLoop",
    "EntryStream",
    "LoadedBotModel",
    "MarketSource",
    "TradingModel",
    "Verdict",
    "load_bot_model",
    "run_bot",
]

_LOG = get_logger(__name__)

# Статуси, у яких задача бота запускається (b2 §5: свічка обробляється, поки бот не `STOPPED`). `ERROR` і
# `EMERGENCY_STOP` нової задачі не отримують: вихід з них — лише людина; задача, що вже йде, працює далі.
ACTIVE_BOT_STATUSES: Final = ("STARTING", "RUNNING", "PAUSED", "RECONCILING")
# Запас від межі `open[t]` до `max_signal_age_ms`: інференс і читання біржі gate мають встигнути до протухання.
OPEN_PRICE_RESERVE_MS: Final = 1_000
# Скільки останніх свічок пам'ятати як «оброблено» (дубль каналу приходить лише на останню).
PROCESSED_MEMORY: Final = 48
_SIGNAL_OPEN: Final = ("NEW", "EXECUTING")
_PRIORITY: Final = RequestPriority.RECONCILE
_EXCHANGE: Final = "bybit"
_SKIP_PREDICTION: Final = "NONE"


@dataclass(frozen=True, slots=True)
class Verdict:
    """Рішення моделі на кандидата: `ENTER` / `SKIP`, прогноз сигналу, `p` і край (`rule_only` — без них)."""

    decision: str
    prediction: str
    probability: Decimal | None
    expected_edge_atr: Decimal | None
    reason: str | None


class TradingModel(Protocol):
    """Модель бота в пам'яті: правило, рішення, прогрів (`LoadedBotModel`; у тестах — заглушка)."""

    @property
    def version(self) -> str: ...

    @property
    def sources(self) -> frozenset[str]: ...

    @property
    def horizon_bars(self) -> int: ...

    @property
    def mechanical(self) -> bool: ...

    def primary(self, series: Sequence[SimCandle]) -> PositionSide | None: ...

    def decide(self, row: FeatureRows, side: PositionSide, *, entry: Decimal, atr: Decimal) -> Verdict: ...

    def warm_up(self, row: FeatureRows) -> None: ...


class LoadedBotModel:
    """Модель із `load_registered_model` для live-інференсу бота в режимі `mode`. `direct` не торгує (рішення 0022)."""

    def __init__(self, loaded: LoadedModel, *, mode: str) -> None:
        metadata = loaded.metadata
        label_type = metadata.get("label_type")
        if label_type not in ("meta", "rule_only"):
            raise ArtifactError(f"live-інференс лише meta або rule_only, не {label_type}")
        version = metadata.get("model_version")
        if type(version) is not str or not version:
            raise ArtifactError("у метаданих немає model_version")
        primary = metadata.get("primary_strategy")
        if not isinstance(primary, Mapping):
            raise ArtifactError("у метаданих немає primary_strategy")
        self._loaded = loaded
        self._mode = mode
        self._label_type = str(label_type)
        self._version = version
        self._spec = strategy_from_metadata(primary)
        self._costs = cost_model_of(metadata)
        self._params = target_params_of(metadata)
        self._sources = model_data_sources(metadata)

    @property
    def version(self) -> str:
        return self._version

    @property
    def sources(self) -> frozenset[str]:
        return self._sources

    @property
    def label_type(self) -> str:
        return self._label_type

    @property
    def mechanical(self) -> bool:
        """Механічний артефакт (рішення 0065): бот перевіряє механіку, а не торгує моделлю."""
        return is_mechanical(self._loaded.metadata)

    @property
    def horizon_bars(self) -> int:
        """Горизонт `target_params` моделі — найдовший time-stop входу (ТЗ §6.6)."""
        return self._params.horizon_bars

    def primary(self, series: Sequence[SimCandle]) -> PositionSide | None:
        """`primary_side` правила моделі на свічці входу — останній у ряді (b2 §5 крок 7)."""
        return primary_side(self._spec, series, len(series) - 1)

    def decide(self, row: FeatureRows, side: PositionSide, *, entry: Decimal, atr: Decimal) -> Verdict:
        """Meta — `infer_entry` (калібрована `p`, `decide_entry`); `rule_only` — `accept_primary` (b2 §5 крок 8)."""
        if self._label_type == "rule_only":
            accepted = accept_primary(self._loaded, side, mode=self._mode)
            return Verdict(ENTER, accepted.value, None, None, None)
        decision = infer_entry(
            self._loaded,
            _row_values(row),
            mode=self._mode,
            columns=row.columns,
            side=side,
            entry=entry,
            atr=atr,
            costs=self._costs,
            params=self._params,
        )
        prediction = side.value if decision.decision == ENTER else _SKIP_PREDICTION
        return Verdict(decision.decision, prediction, decision.probability, decision.expected_edge_atr, decision.reason)

    def warm_up(self, row: FeatureRows) -> None:
        """Прогрів (b2 §5 «Прогрів», `warm_up_model`): статус, схема й бібліотеки, для meta — один прохід бустера на
        рядку буфера, якщо він валідний. Без сигналу й ордера. Розбіжність — виняток (бот не торгує)."""
        valid = row.entry_open_time_ms.size == 1 and bool(row.valid[0])
        warm_up_model(self._loaded, _row_values(row) if valid else None, mode=self._mode, columns=row.columns)


def _row_values(row: FeatureRows) -> list[float]:
    if row.entry_open_time_ms.size != 1:
        raise ValueError("потрібен рівно один рядок фіч")
    return [float(value) for value in row.values[0]]


async def load_bot_model(
    sessions: async_sessionmaker[AsyncSession], *, model_version: str, mode: str
) -> LoadedBotModel:
    """Модель бота: статус дозволяє режим (`require_model_for_start`), файли звірені з БД (`load_registered_model`,
    читання — у потоці). Збій — виняток (задача бота не стартує, бот `ERROR`)."""
    async with sessions() as session:
        await require_model_for_start(session, model_version=model_version, mode=mode)
        loaded = await load_registered_model(session, model_version)
    return LoadedBotModel(loaded, mode=mode)


class MarketData(Protocol):
    """`BotMarketData` для циклу."""

    buffer: FeatureBuffer

    async def on_closed(self, candle: Any) -> WindowCheck: ...

    async def check(self, decision_ms: int) -> WindowCheck: ...

    def entry_series(self, decision_ms: int, entry_open: Decimal) -> tuple[SimCandle, ...]: ...

    def candle_open(self, open_time_ms: int) -> Decimal | None: ...

    async def aclose(self) -> None: ...


class Feed(Protocol):
    """`CandleFeed` для циклу."""

    async def run(self) -> None: ...

    async def next_closed(self) -> ClosedCandle: ...

    async def open_price(self, open_time_ms: int, *, deadline_ms: int) -> Decimal | None: ...


class EntryStream(Protocol):
    """`AccountStream` акаунта: підтверджене покоління звірки і тригер звірки (`submit_order(reconcile=)`)."""

    @property
    def entries_confirmed(self) -> bool: ...

    async def trigger(self, reason: str) -> None: ...


class ClockView(Protocol):
    def state(self, scope: str | None = None) -> Any: ...


class MarketSource(BotDataSource, KlineSource, Protocol):
    """Публічний адаптер режиму бота: свічки, funding, деривативи (`BotMarketData`), потік і `open[t]`
    (`CandleFeed`)."""


@dataclass(frozen=True, slots=True)
class _OpenSignal:
    id: uuid.UUID
    entry_ms: int
    computed_at_ms: int
    decision: str
    order_id: uuid.UUID | None
    order_state: str | None
    filled_qty: Decimal | None


@dataclass(frozen=True, slots=True)
class _EntryNumbers:
    """Числа входу на рядку сигналу (T5.3): `max_hold_bars` — лише `ENTER` без відмови; `open[t]` і ATR(t-1) —
    завжди."""

    max_hold_bars: int | None
    reference_price: Decimal
    entry_atr: Decimal


class BotLoop:
    """Цикл одного бота. Див. docstring модуля."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        bot_id: uuid.UUID,
        account_id: uuid.UUID,
        symbol: str,
        mode: str,
        model: TradingModel,
        data: MarketData,
        feed: Feed,
        gate: RiskGate,
        adapter: ExchangeAdapter,
        stream: EntryStream,
        clock: ClockView,
        instance_lock: ProcessLock,
        bot_lock: asyncio.Lock,
        host_id: str,
        policy: SubmissionPolicy,
        sleeper: Callable[[int], Awaitable[None]],
        entry_timeouts: EntryTimeouts,
        time_stop: TimeStopWaker,
        model_swap: ModelSwap[TradingModel, MarketData],
        max_signal_age_ms: int = DEFAULT_MAX_SIGNAL_AGE_MS,
        on_progress: Callable[[], None] | None = None,
    ) -> None:
        if gate.account_id != account_id:
            raise ValueError("gate іншого акаунта")
        if type(max_signal_age_ms) is not int or not 0 < max_signal_age_ms <= DEFAULT_MAX_SIGNAL_AGE_MS:
            raise ValueError("max_signal_age_ms має бути в (0, DEFAULT_MAX_SIGNAL_AGE_MS]")
        self._sessions = sessions
        self._bot_id = bot_id
        self._account_id = account_id
        self._symbol = symbol
        self._mode = mode
        self._model = model
        self._data = data
        self._feed = feed
        self._gate = gate
        self._adapter = adapter
        self._stream = stream
        self._clock = clock
        self._instance_lock = instance_lock
        self._bot_lock = bot_lock
        self._host_id = host_id
        self._policy = policy
        self._sleeper = sleeper
        self._entry_timeouts = entry_timeouts
        self._time_stop = time_stop
        self._swap = model_swap
        self._max_age_ms = max_signal_age_ms
        self._on_progress = on_progress
        self._processed: set[int] = set()
        self._slippage_watch = SlippageWatch()
        self._corridor_failed = False
        self._cost_models = CostModels()
        self._log = self._bound_log()

    def _bound_log(self) -> BoundLogger:
        """Логер циклу. Для механічного артефакту — ще поле `mechanical`: його видно і в сповіщеннях Telegram."""
        log: BoundLogger = _LOG.bind(
            bot_id=str(self._bot_id), account_id=str(self._account_id), symbol=self._symbol, mode=self._mode
        )
        return log.bind(mechanical=True) if self._model.mechanical else log

    @property
    def model_version(self) -> str:
        """Версія моделі, якою цикл торгує зараз (після `MODEL_SWAP` — нова)."""
        return self._model.version

    # --- задача ---

    async def run(self) -> None:
        """Потік свічок і таймер `entry_timeout_s` у фоні, прогрів, відновлення, далі свічки — доки бот не
        `STOPPED`. Падіння потоку чи таймера — виняток (смерть задачі бота)."""
        feed_task = asyncio.ensure_future(self._feed.run())
        feed_task.set_name(f"bot-candle-feed-{self._bot_id}")
        # Таймер — окрема задача поруч з очікуванням свічки (b2 §6): перший прохід одразу, до відновлення.
        timer_task = asyncio.ensure_future(self._entry_timeouts.run())
        timer_task.set_name(f"bot-entry-timeout-{self._bot_id}")
        background = (feed_task, timer_task)
        try:
            self.warm_up()
            await self.recover()
            self._progressed()
            while True:
                closed = await self._next_closed(background)
                if not await self.on_candle(closed):
                    self._log.info("bot_loop_finished", reason="bot_stopped")
                    return
                self._progressed()
        finally:
            for task in background:
                task.cancel()
            await asyncio.gather(*background, return_exceptions=True)
            await self._data.aclose()

    def _progressed(self) -> None:
        """Відновлення чи свічку оброблено — ознака живості для dead-man's switch (T5.7)."""
        if self._on_progress is not None:
            self._on_progress()

    async def _next_closed(self, background: Sequence[asyncio.Task[None]]) -> ClosedCandle:
        getter = asyncio.ensure_future(self._feed.next_closed())
        try:
            await asyncio.wait([getter, *background], return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            getter.cancel()
            raise
        if getter.done():
            return getter.result()
        getter.cancel()
        for task in background:
            if task.done():
                task.result()  # виняток потоку чи таймера — смерть задачі бота
                raise RuntimeError(f"фонова задача бота {task.get_name()} завершилась без винятку")
        raise AssertionError("недосяжно")  # pragma: no cover

    def warm_up(self) -> None:
        """Прогрів інференсу на рядку буфера до першої торгової свічки (ТЗ §5.5, b2 §5 «Прогрів»)."""
        started = monotonic_ms()
        self._model.warm_up(self._data.buffer.latest())
        self._log.info(
            "bot_warmup_done",
            model_version=self._model.version,
            duration_ms=monotonic_ms() - started,
        )

    # --- відновлення ---

    async def recover(self) -> None:
        """Свої `NEW`/`EXECUTING` після рестарту (b2 §5 «Відновлення»): термінальні ордери закрити, stale — протух,
        свіжий сигнал `ENTER` без ордера — один вхід через gate (як крок 14), якщо він ще можливий."""
        async with self._bot_lock:
            # Причина `MODEL_SWAP` без процедури (лок бота наш) — від перерваної процедури (b2 §7).
            await self._swap.clear_stale()
            # Угода могла закритися, поки процес лежав: оцінка до відновлення, інакше свіжий сигнал протух би з
            # `CORRIDOR_PENDING` (рев'ю T5.8).
            await self._evaluate_corridor()
            fresh = await self._settle_signals()
            for signal in fresh:
                await self._resume(signal)

    async def _resume(self, signal: _OpenSignal) -> None:
        open_price = await self._feed.open_price(signal.entry_ms, deadline_ms=self._open_deadline(signal.entry_ms))
        if open_price is None:
            await self._expire(signal.id, stage="SIGNAL", reason="OPEN_PRICE_UNAVAILABLE")
            return
        series = self._data.entry_series(signal.entry_ms, open_price)
        try:
            atr = atr_before_entry(series, len(series) - 1)
        except ValueError as exc:  # `NoAtr` — підклас: буфер не доходить до свічки входу
            await self._expire(signal.id, stage="SIGNAL", reason="NO_ATR", details={"error": str(exc)[:200]})
            return
        refusal = await self._refusal(signal.entry_ms, signal.computed_at_ms)
        if refusal is not None:
            reason, details = refusal
            await self._expire(signal.id, stage="SIGNAL", reason=reason, details=details)
            return
        self._log.warning("bot_signal_resumed", signal_id=str(signal.id), entry_ms=signal.entry_ms)
        await self._enter(signal.id, atr=atr, reference_price=open_price)

    # --- свічка ---

    async def on_candle(self, closed: ClosedCandle) -> bool:
        """Одна закрита свічка `t-1`. `False` — бот `STOPPED`, задача завершується."""
        async with self._bot_lock:
            status = await self._bot_status()
            if status is None or status == "STOPPED":
                return False
            await self._candle_steps(closed)
            # Після входу, щоб журнал не затримував сигнал (ціль затримки — < 1 с, ТЗ §5.5).
            await self._record_slippage()
            return True

    async def _candle_steps(self, closed: ClosedCandle) -> None:
        """Кроки 1–10 docstring модуля для бота не `STOPPED`."""
        # Time-stop — до кроку даних (T5.12, рев'ю T5.3): докачування (REST) не затримує закриття, а межа свічки за
        # часом біржі (`T`, кінець закритої свічки) іде у `wake`, бо локальний годинник може бути ще до неї.
        await self._time_stop_hook(closed.candle.open_time_ms + closed.candle.timeframe.duration_ms)
        check = await self._data.on_closed(closed.candle)
        decision_ms = check.decision_ms
        check = await self._model_swap_hook(check)
        await self._evaluate_corridor()
        fresh = await self._settle_signals()
        if decision_ms in self._processed:
            self._log.info("bot_candle_already_processed", decision_ms=decision_ms)
            return
        self._remember(decision_ms)
        # Свіжий сигнал без ордера тієї самої свічки (повтор після збою): нового не вставляти — відновлення.
        same = [signal for signal in fresh if signal.entry_ms == decision_ms]
        if same:
            await self._resume(same[0])
            return
        if check.row is None:
            return
        if await self._signal_exists(decision_ms):
            # Рядок цієї свічки вже є (b2 §9): не рахувати й не вставляти вдруге; його веде крок 3 / ордер.
            self._log.info("bot_signal_exists", decision_ms=decision_ms)
            return
        await self._candidate(closed, check.row, decision_ms)

    async def _evaluate_corridor(self) -> None:
        """Коридор результатів (крок 2, ТЗ §5.7, T5.8 1/3, рішення 0049): оцінити закриті угоди бота без оцінки.

        Збій — CRITICAL `corridor_evaluation_failed` (Telegram, ключ `bot_id`) і наступна свічка; задачу бота не
        вбиває (смерть дала б `ERROR`). Вхід при цьому не проходить: неоцінена угода — відмова `CORRIDOR_PENDING` у
        `_refusal` (fail-closed). Без сповіщення бот у `RUNNING` мовчки не торгував би (рев'ю T5.8): перша вдала
        оцінка після збою — info `corridor_evaluation_restored`, що знімає стан сповіщення."""
        try:
            await evaluate_closed_trades(
                self._sessions,
                bot_id=self._bot_id,
                account_id=self._account_id,
                symbol=self._symbol,
                mode=self._mode,
                now_ms_value=now_ms(),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — оцінка не захист; вхід блокує CORRIDOR_PENDING, повтор — свічка
            self._corridor_failed = True
            self._log.critical(
                "corridor_evaluation_failed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
                hint="закриту угоду не оцінено за коридором моделі — нові входи бота заблоковано (CORRIDOR_PENDING); "
                "виправити причину (напр. live_corridor моделі), оцінка повториться на наступній свічці",
            )
            return
        if self._corridor_failed:
            self._corridor_failed = False
            self._log.info("corridor_evaluation_restored")

    async def _record_slippage(self) -> None:
        """Крок 11: slippage термінальних ордерів бота з виконанням у `decision_log` і попередження про систематичне
        перевищення моделі витрат (`app/trading/slippage.py`, b2 §6; T5.3 3/3).

        Це журнал, а не захист і не рішення про вхід: збій — error `bot_slippage_failed` і наступна свічка (рядки
        пишуться лише раз, тож пропуск не дублює й не губить їх, поки ордер у вікні `SLIPPAGE_LOOKBACK_MS`). Задачу
        бота він не вбиває: смерть дала б `ERROR` і зупинила б входи через журнал."""
        try:
            written = await record_slippage(
                self._sessions,
                bot_id=self._bot_id,
                now=now_ms(),
                cost_models=self._cost_models,
                open_of=self._data.candle_open,
            )
            for record in written:
                self._log.info(
                    "bot_slippage_recorded",
                    order_id=str(record.order_id),
                    signal_id=None if record.signal_id is None else str(record.signal_id),
                    kind=record.kind.value,
                    slippage_atr=str(record.slippage_atr),
                    expected_slippage_atr=str(record.expected_atr),
                    model_version=record.model_version,
                )
            if not written:
                return
            alerts = await check_series(
                self._sessions, self._slippage_watch, bot_id=self._bot_id, kinds=[record.kind for record in written]
            )
            for alert in alerts:
                self._log.warning(
                    "slippage_exceeds_cost_model",
                    kind=alert.kind.value,
                    mean_slippage_atr=str(alert.mean_slippage_atr),
                    mean_expected_atr=str(alert.mean_expected_atr),
                    rows=alert.rows,
                    current_model_version=self._model.version,  # рядки серії можуть бути й попередніх моделей
                    hint="фактичний slippage систематично гірший за модель витрат — перекалібрувати (ТЗ §5.2.2, T5.8)",
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — журнал не зупиняє бота; error і повтор на наступній свічці
            self._log.error("bot_slippage_failed", error_type=type(exc).__name__, error=str(exc)[:200])

    async def _time_stop_hook(self, boundary_ms: int) -> None:
        """Time-stop (b2 §5 крок 2, розділ 6; T5.3 2/3): на кожній свічці, за будь-якого статусу, крім `STOPPED`, і
        навіть без кандидата входу — розбудити виконавця акаунта. Синхронно й без мережі: відправку веде виконавець,
        лок бота на час відправки не тримається (b2 §11). `boundary_ms` — межа закритої свічки (`T`) за часом біржі;
        виклик — до `on_closed` (T5.12)."""
        self._time_stop.wake("candle", exchange_ms=boundary_ms)

    async def _model_swap_hook(self, check: WindowCheck) -> WindowCheck:
        """`MODEL_SWAP` на межі свічки (b2 §7, T5.4 2/3; процедура — `app/trading/model_swap.py`). Під локом бота, за
        будь-якого статусу, крім `STOPPED`. Повертає перевірку вікна, з якою свічка йде далі.

        Модель і буфер підміняються лише після коміту кроку 4 (`DONE`); інакше цикл торгує старими. Новий буфер (інші
        джерела моделі) перевіряється заново на цій самій межі: рядок старого буфера має чужу схему. Старий буфер
        закривається (дочікуються його записи свічок)."""
        result = await self._swap.run(current=self._model, data=self._data, decision_ms=check.decision_ms)
        if result.outcome is not SwapOutcome.DONE or result.model is None:
            return check
        previous = self._model.version
        self._model = result.model
        self._log = self._bound_log()
        self._log.info("bot_model_swapped", previous_model_version=previous, model_version=self._model.version)
        if result.data is None:
            return check
        stale, self._data = self._data, result.data
        await stale.aclose()
        return await self._data.check(check.decision_ms)

    def _remember(self, decision_ms: int) -> None:
        self._processed.add(decision_ms)
        if len(self._processed) > PROCESSED_MEMORY:
            self._processed = set(sorted(self._processed)[-PROCESSED_MEMORY:])

    def _open_deadline(self, decision_ms: int) -> int:
        return decision_ms + self._max_age_ms - OPEN_PRICE_RESERVE_MS

    async def _candidate(self, closed: ClosedCandle, row: FeatureRows, decision_ms: int) -> None:
        open_price = await self._feed.open_price(decision_ms, deadline_ms=self._open_deadline(decision_ms))
        if open_price is None:
            self._log.warning("bot_entry_open_unavailable", decision_ms=decision_ms)
            return
        try:
            series = self._data.entry_series(decision_ms, open_price)
            side = self._model.primary(series)
            if side is None:
                return
            atr = atr_before_entry(series, len(series) - 1)
            verdict = self._model.decide(row, side, entry=open_price, atr=atr)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — b2 §5 крок 9: будь-який збій інференсу = без входу цієї свічки
            self._log.error(
                "bot_inference_failed",
                decision_ms=decision_ms,
                model_version=self._model.version,
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            return
        computed = now_ms()
        refusal: tuple[str, dict[str, Any]] | None = None
        max_hold: int | None = None
        if verdict.decision == ENTER:
            refusal = await self._refusal(decision_ms, computed)
            if refusal is None:
                max_hold, refusal = await self._max_hold_bars()
        signal_id = await self._insert_signal(
            decision_ms,
            row=row,
            side=side,
            verdict=verdict,
            computed_at_ms=computed,
            refusal=refusal,
            numbers=_EntryNumbers(max_hold_bars=max_hold, reference_price=open_price, entry_atr=atr),
        )
        self._log.info(
            "bot_signal",
            signal_id=None if signal_id is None else str(signal_id),
            decision_ms=decision_ms,
            primary_signal=side.value,
            decision=verdict.decision,
            reason=verdict.reason if refusal is None else refusal[0],
            probability=None if verdict.probability is None else str(verdict.probability),
            latency_ms=computed - decision_ms,
            candle_source=closed.source.value,
            candle_received_ms=closed.received_at_ms,
        )
        if signal_id is None or verdict.decision != ENTER or refusal is not None:
            return
        await self._enter(signal_id, atr=atr, reference_price=open_price)

    def _held_at_open(self, decision_ms: int) -> Select[tuple[uuid.UUID, int | None]]:
        """Позиція бота, відкрита зараз або ще на `open[t]` (T5.20, рішення 0056): на такій свічці бектест не входить
        ніколи, тож швидко записане закриття не має відкривати live-вхід. Один запит — один знімок БД: перехід
        `OPEN → CLOSED` не проскочить між двома перевірками. `OPEN` — перша, далі — найпізніше закрита.

        Time-stop свічки `t` може виконатися за мить до `open[t]` за годинником біржі (локальний попереду, не більше
        `CLOCK_DRIFT_LIMIT_MS`): такий вихід рахується виходом на `t`. Інше закриття до `open[t]` — усередині `t-1`,
        вхід дозволений."""
        time_stop_filled = exists().where(
            Order.position_id == Position.id,
            Order.bot_id == self._bot_id,
            Order.exit_reason == TIME_STOP_EXIT_REASON,
            Order.filled_qty > 0,
        )
        return (
            select(Position.id, Position.closed_at_ms)
            .where(
                Position.bot_id == self._bot_id,
                or_(
                    Position.status == "OPEN",
                    Position.closed_at_ms >= decision_ms,
                    and_(Position.closed_at_ms >= decision_ms - CLOCK_DRIFT_LIMIT_MS, time_stop_filled),
                ),
            )
            .order_by(Position.closed_at_ms.desc().nulls_first())
            .limit(1)
        )

    async def _refusal(self, decision_ms: int, computed_at_ms: int) -> tuple[str, dict[str, Any]] | None:
        """Умови до gate (b2 §5 кроки 11, 13 і stale): позиція бота, відкрита зараз або на `open[t]`, чи живий вхідний
        ордер, вік сигналу, статус `RUNNING`, неоцінена закрита угода (коридор, T5.8), годинник, інструмент. Перша
        відмова — `(причина, деталі)`."""
        current = now_ms()
        async with self._sessions() as session:
            held = (await session.execute(self._held_at_open(decision_ms))).one_or_none()
            if held is not None:
                details: dict[str, Any] = {"position_id": str(held.id)}
                if held.closed_at_ms is not None:
                    details["closed_at_ms"] = held.closed_at_ms
                    if held.closed_at_ms > current + CLOCK_DRIFT_LIMIT_MS:
                        # Зовнішнє закриття датується локальним годинником: стрибок уперед блокує входи, доки `open`
                        # свічки не мине цей час. Fail-closed, але людина має знати (рішення 0056): подія — в
                        # каталозі сповіщень.
                        self._log.warning(
                            "bot_position_closed_in_future",
                            position_id=str(held.id),
                            closed_at_ms=held.closed_at_ms,
                            now_ms=current,
                            hint="нових входів немає, доки свічка не мине closed_at_ms; захист і закриття працюють. "
                            "Перевірте годинник комп'ютера й синхронізацію часу",
                        )
                return "POSITION_OPEN", details
            live_entry = await session.scalar(
                select(Order.id)
                .where(
                    Order.bot_id == self._bot_id,
                    Order.reduce_only.is_(False),
                    Order.state.not_in(ORDER_TERMINAL_STATES),
                )
                .limit(1)
            )
            if live_entry is not None:
                return "POSITION_OPEN", {"entry_order_id": str(live_entry)}
            if (
                entry_is_stale(
                    computed_at_ms=computed_at_ms,
                    entry_candle_open_time_ms=decision_ms,
                    max_signal_age_ms=self._max_age_ms,
                )
                or current - decision_ms > self._max_age_ms
            ):
                return "SIGNAL_STALE", {"computed_at_ms": computed_at_ms, "now_ms": current}
            status = await session.scalar(select(Bot.status).where(Bot.id == self._bot_id))
            if status != "RUNNING":
                return "BOT_NOT_RUNNING", {"status": status}
            if await has_unevaluated_trades(session, self._bot_id):
                # Правило зупинки невідоме, доки закриту угоду не оцінено (рішення 0049): не входити.
                return CORRIDOR_PENDING, {}
            clock = self._clock.state(str(self._account_id))
            if not clock.entries_allowed:
                reasons = getattr(clock, "block_reasons", ())  # `ClockState` знає причини, протокол gate — ні
                return "CLOCK_BLOCKED", {"block_reasons": [str(reason) for reason in reasons]}
            row = await session.get(InstrumentRow, (_EXCHANGE, self._mode, self._symbol), populate_existing=True)
            block = entry_block(
                status=None if row is None else row.status,
                updated_at_ms=None if row is None else row.updated_at_ms,
                funding_interval_min=None if row is None else row.funding_interval_min,
                rejected_at_ms=await rules_rejected_at_ms(
                    session,
                    account_id=self._account_id,
                    mode=self._mode,
                    symbol=self._symbol,
                    since_ms=None if row is None else row.updated_at_ms,
                ),
                now_ms_value=current,
            )
            if block is InstrumentEntryBlock.FUNDING_INTERVAL and row is not None:
                return "INSTRUMENT_BLOCKED", {
                    "block": str(block),
                    "source": "cache",
                    "funding_interval_min": row.funding_interval_min,
                }
            if block is not None:
                return "INSTRUMENT_BLOCKED", {"block": str(block)}
        return None

    async def _max_hold_bars(self) -> tuple[int | None, tuple[str, dict[str, Any]] | None]:
        """`max_hold_bars` входу: `bots.config["max_hold_bars"]`, не довше за горизонт моделі (ТЗ §6.6, T5.3).
        Зламане налаштування — відмова `MAX_HOLD_BARS_INVALID` (скільки тримати позицію, невідомо: не входити)."""
        async with self._sessions() as session:
            config = await session.scalar(select(Bot.config).where(Bot.id == self._bot_id))
        configured = config.get("max_hold_bars") if isinstance(config, Mapping) else config
        try:
            if not isinstance(config, Mapping):
                raise ValueError("bots.config має бути об'єктом")
            result = bot_max_hold_bars(configured, horizon_bars=self._model.horizon_bars)
        except ValueError as exc:
            self._log.error("bot_max_hold_bars_invalid", configured=repr(configured)[:100], error=str(exc)[:200])
            return None, ("MAX_HOLD_BARS_INVALID", {"configured": repr(configured)[:100], "error": str(exc)[:200]})
        if result.clamped:
            self._log.warning(
                "bot_max_hold_bars_clamped",
                configured=configured,
                horizon_bars=self._model.horizon_bars,
                hint="бот не тримає позицію довше за горизонт моделі (ТЗ §6.6)",
            )
        return result.bars, None

    async def _insert_signal(
        self,
        decision_ms: int,
        *,
        row: FeatureRows,
        side: PositionSide,
        verdict: Verdict,
        computed_at_ms: int,
        refusal: tuple[str, dict[str, Any]] | None,
        numbers: _EntryNumbers,
    ) -> uuid.UUID | None:
        """Сигнал і журнал однією транзакцією. Уже є рядок цієї свічки — `None` (нового не вставляти)."""
        final = verdict.decision == ENTER and refusal is None
        status = "NEW" if final else "EXPIRED_UNEXECUTED"
        async with self._sessions() as session, session.begin():
            signal_id = (
                await session.execute(
                    pg_insert(Signal)
                    .values(
                        bot_id=self._bot_id,
                        entry_candle_open_time_ms=decision_ms,
                        features_candle_open_time_ms=decision_ms - _HOUR_MS,
                        computed_at_ms=computed_at_ms,
                        feature_schema_hash=row.schema_hash,
                        model_version=self._model.version,
                        primary_signal=side.value,
                        prediction=verdict.prediction,
                        probability=verdict.probability,
                        expected_edge_atr=verdict.expected_edge_atr,
                        decision=verdict.decision,
                        status=status,
                        max_hold_bars=numbers.max_hold_bars,
                        reference_price=numbers.reference_price,
                        entry_atr=numbers.entry_atr,
                        created_at_ms=computed_at_ms,
                        updated_at_ms=computed_at_ms,
                    )
                    .on_conflict_do_nothing(index_elements=["bot_id", "entry_candle_open_time_ms"])
                    .returning(Signal.id)
                )
            ).scalar_one_or_none()
            if signal_id is None:
                self._log.warning("bot_signal_duplicate", decision_ms=decision_ms)
                return None
            await session.execute(
                insert(DecisionLog).values(
                    bot_id=self._bot_id,
                    signal_id=signal_id,
                    stage="SIGNAL",
                    decision=verdict.decision,
                    reason_code=verdict.reason,
                    probability=verdict.probability,
                    expected_edge_atr=verdict.expected_edge_atr,
                    details={
                        "primary_signal": side.value,
                        "model_version": self._model.version,
                        "latency_ms": computed_at_ms - decision_ms,
                    },
                    ts_ms=computed_at_ms,
                )
            )
            if refusal is not None:
                reason, details = refusal
                await session.execute(
                    insert(DecisionLog).values(
                        bot_id=self._bot_id,
                        signal_id=signal_id,
                        stage="SIGNAL",
                        decision="EXPIRED_UNEXECUTED",
                        reason_code=reason,
                        details=details,
                        ts_ms=computed_at_ms,
                    )
                )
        return signal_id

    # --- вхід ---

    async def _enter(self, signal_id: uuid.UUID, *, atr: Decimal, reference_price: Decimal) -> None:
        """b2 §5 крок 14. Після будь-якої відмови сигнал `EXPIRED_UNEXECUTED`; `NOT_SENT` закриває `submission`."""
        # Lock процесу втрачено — виняток летить далі: це не відмова сигналу, процес завершується (b2 §5 крок 14).
        self._instance_lock.ensure_held()
        request = EntryRequest(bot_id=self._bot_id, signal_id=signal_id, atr=atr, reference_price=reference_price)
        async with self._gate.admit(request) as outcome:
            if isinstance(outcome, EntryRejection):
                # Журнал відмови вже пише gate (`risk_events`, `decision_log`): другого рядка немає.
                await self._expire(signal_id, stage=None, reason=str(outcome.reason))
                return
            await self._enter_with(signal_id, outcome)

    async def _enter_with(self, signal_id: uuid.UUID, permit: EntryPermit) -> None:
        try:
            await asyncio.wait_for(
                self._adapter.set_leverage(priority=_PRIORITY, symbol=self._symbol, leverage=permit.leverage),
                timeout=permit.remaining_ms / 1_000,
            )
        except (TimeoutError, ExchangeError) as exc:
            await self._expire(
                signal_id,
                stage="ORDER",
                reason="LEVERAGE_FAILED",
                details={"error_type": type(exc).__name__, "leverage": format(permit.leverage, "f")},
            )
            return
        # Блок входів, поставлений після рішення gate (розрив WS, смерть задачі, `block_entries`), не відкликає
        # виданий допуск: перевірка ще раз під локом входів безпосередньо перед write-ahead (рев'ю T5.1 3/3).
        if not self._stream.entries_confirmed:
            await self._expire(signal_id, stage="ORDER", reason="ENTRIES_NOT_CONFIRMED")
            return
        try:
            async with self._sessions() as session, session.begin():
                await check_entry_allowed(session, self._bot_id)
        except SubmissionBlocked as exc:
            await self._expire(signal_id, stage="ORDER", reason="ENTRY_BLOCKED", details={"reason": exc.reason})
            return
        try:
            async with self._sessions() as session, session.begin():
                moved = (
                    await session.execute(
                        update(Signal)
                        .where(Signal.id == signal_id, Signal.status == "NEW")
                        .values(status="EXECUTING", updated_at_ms=now_ms())
                        .returning(Signal.id)
                    )
                ).scalar_one_or_none()
                if moved is None:
                    self._log.warning("bot_signal_not_new", signal_id=str(signal_id))
                    return
                ref = await create_order(
                    session, self._entry_order(signal_id, permit), host_id=self._host_id, permit=permit
                )
        except PermitError as exc:
            await self._expire(signal_id, stage="ORDER", reason="PERMIT_EXPIRED", details={"error": str(exc)[:200]})
            return
        result = await submit_order(
            self._sessions,
            self._adapter,
            ref,
            priority=_PRIORITY,
            policy=self._policy,
            sleeper=self._sleeper,
            host_id=self._host_id,
            permit=permit,
            reconcile=self._stream.trigger,
        )
        log = self._log.info if result.outcome in (SubmitOutcome.ACCEPTED, SubmitOutcome.FOUND) else self._log.warning
        log(
            "bot_entry_submitted",
            signal_id=str(signal_id),
            order_id=str(result.order.id),
            client_order_id=result.order.client_order_id,
            outcome=result.outcome.value,
            state=result.order.state,
        )

    def _entry_order(self, signal_id: uuid.UUID, permit: EntryPermit) -> NewOrder:
        """Вхід бота — `MARKET`; кількість, SL і TP — дослівно з допуску (b2 §5 крок 14, §6)."""
        return NewOrder(
            account_id=self._account_id,
            mode=self._mode,
            bot_id=self._bot_id,
            origin="BOT",
            symbol=self._symbol,
            side="BUY" if permit.side is PositionSide.LONG else "SELL",
            order_type="MARKET",
            reduce_only=False,
            qty=permit.qty,
            signal_id=signal_id,
            sl_price=permit.stop_price,
            tp_price=permit.take_profit_price,
        )

    # --- сигнали ---

    async def _settle_signals(self) -> list[_OpenSignal]:
        """Свої `NEW`/`EXECUTING` (b2 §5 крок 10 і таблиця відновлення). Повертає свіжі `ENTER` без ордера."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(
                        Signal.id,
                        Signal.entry_candle_open_time_ms,
                        Signal.computed_at_ms,
                        Signal.decision,
                        Order.id.label("order_id"),
                        Order.state,
                        Order.filled_qty,
                    )
                    .outerjoin(Order, and_(Order.signal_id == Signal.id, Order.reduce_only.is_(False)))
                    .where(Signal.bot_id == self._bot_id, Signal.status.in_(_SIGNAL_OPEN))
                    .order_by(Signal.entry_candle_open_time_ms)
                )
            ).all()
        current = now_ms()
        fresh: list[_OpenSignal] = []
        for row in rows:
            signal = _OpenSignal(
                id=row.id,
                entry_ms=row.entry_candle_open_time_ms,
                computed_at_ms=row.computed_at_ms,
                decision=row.decision,
                order_id=row.order_id,
                order_state=row.state,
                filled_qty=row.filled_qty,
            )
            if signal.order_id is not None:
                if signal.order_state not in ORDER_TERMINAL_STATES:
                    continue  # ордер живий: сигнал іде за його станом
                if signal.filled_qty is not None and signal.filled_qty > 0:
                    await self._close(signal.id, "DONE")
                else:
                    await self._expire(
                        signal.id,
                        stage="ORDER",
                        reason=f"ENTRY_ORDER_{signal.order_state}",
                        order_id=signal.order_id,
                        details={"order_state": signal.order_state},
                    )
                continue
            stale = (
                entry_is_stale(
                    computed_at_ms=signal.computed_at_ms,
                    entry_candle_open_time_ms=signal.entry_ms,
                    max_signal_age_ms=self._max_age_ms,
                )
                or current - signal.entry_ms > self._max_age_ms
            )
            if stale:
                await self._expire(
                    signal.id,
                    stage="SIGNAL",
                    reason="SIGNAL_STALE",
                    details={"entry_ms": signal.entry_ms, "now_ms": current},
                )
            elif signal.decision != ENTER:
                await self._expire(signal.id, stage="SIGNAL", reason="SIGNAL_SKIPPED")
            else:
                fresh.append(signal)
        return fresh

    async def _close(self, signal_id: uuid.UUID, status: str) -> None:
        async with self._sessions() as session, session.begin():
            changed = (
                await session.execute(
                    update(Signal)
                    .where(Signal.id == signal_id, Signal.status.in_(_SIGNAL_OPEN))
                    .values(status=status, updated_at_ms=now_ms())
                    .returning(Signal.id)
                )
            ).scalar_one_or_none()
        if changed is not None:
            self._log.info("bot_signal_closed", signal_id=str(signal_id), status=status)

    async def _expire(
        self,
        signal_id: uuid.UUID,
        *,
        stage: str | None,
        reason: str,
        details: dict[str, Any] | None = None,
        order_id: uuid.UUID | None = None,
    ) -> None:
        """Сигнал `EXPIRED_UNEXECUTED` лише з `NEW`/`EXECUTING`; рядок журналу — у тій самій транзакції (`stage =
        None` — журнал уже написав gate)."""
        current = now_ms()
        async with self._sessions() as session, session.begin():
            changed = (
                await session.execute(
                    update(Signal)
                    .where(Signal.id == signal_id, Signal.status.in_(_SIGNAL_OPEN))
                    .values(status="EXPIRED_UNEXECUTED", updated_at_ms=current)
                    .returning(Signal.id)
                )
            ).scalar_one_or_none()
            if changed is None:
                return  # сигнал уже закрив інший писач (submission, звірка)
            if stage is not None:
                await session.execute(
                    insert(DecisionLog).values(
                        bot_id=self._bot_id,
                        signal_id=signal_id,
                        order_id=order_id,
                        stage=stage,
                        decision="EXPIRED_UNEXECUTED",
                        reason_code=reason,
                        details=details,
                        ts_ms=current,
                    )
                )
        self._log.info("bot_signal_expired", signal_id=str(signal_id), stage=stage, reason=reason)

    async def _signal_exists(self, decision_ms: int) -> bool:
        async with self._sessions() as session:
            found = await session.scalar(
                select(Signal.id).where(Signal.bot_id == self._bot_id, Signal.entry_candle_open_time_ms == decision_ms)
            )
        return found is not None

    async def _bot_status(self) -> str | None:
        async with self._sessions() as session:
            status: str | None = await session.scalar(select(Bot.status).where(Bot.id == self._bot_id))
        return status


_HOUR_MS: Final = Timeframe.H1.duration_ms


@dataclass(frozen=True, slots=True)
class BotContext:
    """Що задача бота бере в зібраного акаунта й процесу (`TradingRuntime`, b2 §4)."""

    sessions: async_sessionmaker[AsyncSession]
    bot_id: uuid.UUID
    account_id: uuid.UUID
    mode: ExchangeMode
    adapter: ExchangeAdapter
    gate: RiskGate
    stream: EntryStream
    market: MarketSource
    clock: ClockView
    instance_lock: ProcessLock
    bot_lock: asyncio.Lock
    host_id: str
    policy: SubmissionPolicy
    sleeper: Callable[[int], Awaitable[None]]
    entry_timeout_s: int
    # Виконавець time-stop **цього** акаунта (T5.3 2/3): свічка бота його будить.
    time_stop: TimeStopWaker
    # Поступ задачі (T5.7): таймфрейм бота, мс, — після відновлення й кожної обробленої свічки.
    progress: Callable[[int], None] | None = None


async def run_bot(context: BotContext) -> None:
    """Задача бота (b2 §4 «Ізоляція», §5): модель, дані, потік свічок, цикл. Виняток — смерть задачі (бот `ERROR`)."""
    async with context.sessions() as session:
        bot = (
            await session.execute(
                select(Bot.account_id, Bot.mode, Bot.symbol, Bot.timeframe, Bot.model_version).where(
                    Bot.id == context.bot_id
                )
            )
        ).one_or_none()
    if bot is None:
        raise LookupError(f"бота {context.bot_id} немає")
    if bot.account_id != context.account_id or bot.mode != context.mode.value:
        raise ValueError("бот не цього акаунта або режиму")
    mode = context.mode
    entry_timeouts = EntryTimeouts(
        context.sessions,
        context.adapter,
        bot_id=context.bot_id,
        account_id=context.account_id,
        timeout_s=context.entry_timeout_s,
        reconcile=context.stream.trigger,
        sleeper=context.sleeper,
    )
    # Вік ордера після рестарту (b2 §6): старша за тайм-аут відкрита решта входу скасовується на старті задачі, до
    # моделі, даних і відновлення, а не на першій свічці. Далі таймер тікає в `BotLoop.run`.
    await entry_timeouts.check()
    if bot.model_version is None:
        raise ArtifactError("у бота немає model_version")
    model = await load_bot_model(context.sessions, model_version=bot.model_version, mode=bot.mode)
    timeframe = Timeframe(bot.timeframe)
    data = BotMarketData(
        context.sessions,
        context.market,
        bot_id=context.bot_id,
        symbol=bot.symbol,
        mode=context.mode,
        timeframe=timeframe,
        sources=model.sources,
    )
    try:
        after = await data.restore()
    except BaseException:
        await data.aclose()
        raise

    async def build_data(sources: frozenset[str]) -> BotMarketData:
        """Новий буфер для моделі з іншими джерелами (`MODEL_SWAP`, b2 §7 крок 4)."""
        fresh = BotMarketData(
            context.sessions,
            context.market,
            bot_id=context.bot_id,
            symbol=bot.symbol,
            mode=mode,
            timeframe=timeframe,
            sources=sources,
        )
        try:
            await fresh.restore()
        except BaseException:
            await fresh.aclose()
            raise
        return fresh

    async def load_model(model_version: str) -> LoadedBotModel:
        return await load_bot_model(context.sessions, model_version=model_version, mode=bot.mode)

    swap: ModelSwap[TradingModel, MarketData] = ModelSwap(
        context.sessions,
        context.adapter,
        bot_id=context.bot_id,
        account_id=context.account_id,
        symbol=bot.symbol,
        mode=bot.mode,
        load_model=load_model,
        build_data=build_data,
        reconcile=context.stream.trigger,
    )
    feed = CandleFeed(
        context.market,
        symbol=bot.symbol,
        timeframe=timeframe,
        after_open_ms=after,
        sleep=context.sleeper,
        bot_id=str(context.bot_id),
    )
    progress = context.progress
    loop = BotLoop(
        context.sessions,
        bot_id=context.bot_id,
        account_id=context.account_id,
        symbol=bot.symbol,
        mode=bot.mode,
        model=model,
        data=data,
        feed=feed,
        gate=context.gate,
        adapter=context.adapter,
        stream=context.stream,
        clock=context.clock,
        instance_lock=context.instance_lock,
        bot_lock=context.bot_lock,
        host_id=context.host_id,
        policy=context.policy,
        sleeper=context.sleeper,
        entry_timeouts=entry_timeouts,
        time_stop=context.time_stop,
        model_swap=swap,
        on_progress=None if progress is None else functools.partial(progress, timeframe.duration_ms),
    )
    _LOG.info(
        "bot_loop_started",
        bot_id=str(context.bot_id),
        account_id=str(context.account_id),
        symbol=bot.symbol,
        mode=bot.mode,
        model_version=model.version,
        after_open_ms=after,
    )
    await loop.run()
