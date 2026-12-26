"""Перемикання моделі бота `MODEL_SWAP` на межі свічки (ТЗ §5.4.1, `docs/architecture/b2-bot.md` §7; T5.4 2/3).

Pending призначає людина (`app/trading/bot_control.set_pending_model` / `rollback_model`, T5.4 1/3). Виконує його
лише ця процедура: її кличе цикл бота (`BotLoop._model_swap_hook`) на кожній закритій свічці, під `asyncio.Lock` бота,
за будь-якого статусу, крім `STOPPED`. Інший писач моделі бота — немає (гард `ctb_bot_model_guard`, міграція 0014).

**Застаріла `MODEL_SWAP`.** Процедура йде лише під локом бота, тож причина `MODEL_SWAP`, яку бачить початок проходу,
лишилась від перерваної процедури (падіння процесу, збій запису кроку 5): вона знімається одразу — на старті задачі
бота (`BotLoop.recover`) і на кожній свічці.

**Передумова** (без паузи і без мережі; не виконана — нічого не чіпати, чекати наступну межу): є pending; бот
`RUNNING` або `PAUSED`; у БД немає `OPEN`-позиції бота, його виходу в дорозі (`reduce_only` не в термінальному стані) і
входу, який не скасувати чи який уже дав позицію (`CREATED`, `SUBMITTING`, `SUBMISSION_UNKNOWN`, `PARTIALLY_FILLED`,
виконання > 0), а також виконаного входу, чию позицію PPM ще не створив (`filled_qty > 0`, `position_id IS NULL`:
біржа віддає позицію із запізненням, рев'ю T5.4). Вхід `OPEN` / `PENDING_CANCEL` без виконання передумову не зупиняє:
його скасовує крок 2 (ТЗ §5.4.1). Збій БД тут — `FAILED` (паузи ще немає), а не смерть задачі.
Модель бота в БД ≠ модель у пам'яті циклу — `ModelSwapInconsistent` (задача бота вмирає, бот `ERROR`): торгувати
моделлю, якої немає в рядку бота, не можна, а gate однаково відхилив би кожен її сигнал.

**Кроки:**
1. `PAUSED` + `MODEL_SWAP` (`bot_status.add_pause_reason`, своя транзакція): нові входи гаснуть, виходи ні.
2. Скасувати власні живі входи бота (`cancel_recorded_order`, пріоритет `RECONCILE`, причина `MODEL_SWAP`).
   Невизначений результат — тригер звірки (`reconcile`), як у тайм-ауту входу.
3. REST (пріоритет `RECONCILE`): на символі немає відкритих ордерів (будь-яких, включно з умовними й ручними) і
   позиції. Те саме в БД: немає `OPEN`-позиції бота і жодного його нетермінального ордера. Інакше — відкласти.
4. Нова модель: `require_model_for_start` для режиму бота (спробу моделі позначено недійсною — `trial_invalidated`,
   рішення 0077), `require_model_market` для його символу й таймфрейму (T5.19), не на паузі drift (останній рядок
   `drift_checks` моделі не `paused`, рішення 0049 п. 12, T6.2),
   завантаження (`load_model`: у процесі — `load_bot_model`, файли = БД), дані на ринку режиму (`mode_data_refusal`).
   Інші `sources` — новий буфер (`build_data`: новий `BotMarketData` з `restore()`). Прогрів (`warm_up`: статус,
   `assert_runtime` з колонками буфера, для meta — бустер). Потім одна транзакція: advisory lock drift нової моделі
   першим (`drift_guard.lock_model_drift`, як щоденна перевірка) і пауза drift ще раз, статус і ринок моделі ще раз
   під `FOR SHARE`, БД досі без позиції й ордерів бота, `bot_status.write_model_swap` (OCC: модель і pending ті самі,
   пауза `MODEL_SWAP` стоїть). Підміна моделі й буфера в пам'яті — у циклі, лише після коміту.
5. Зняти `MODEL_SWAP` (`finally`, за будь-якого результату). Інші причини тримають `PAUSED`.

**Результат** (`SwapOutcome`): `NONE` — pending немає; `DEFERRED` — передумова чи крок 3 не виконані, або бота
змінили між перевіркою й записом (стара модель лишається, наступна межа); `DONE`; `REJECTED` — модель не може
торгувати цим ботом: статус для режиму, інший символ чи таймфрейм (`model_market_differs`), файли ≠ БД, зіпсований
артефакт, `InferenceBlocked` (схема фіч, препроцесинг, бібліотека), даних моделі немає на ринку режиму, модель на паузі
drift (`model_drift_paused`). Pending очищається (лише той, що перевірено), CRITICAL
`model_swap_rejected`: повторити може лише людина. `FAILED` — тимчасовий збій (біржа, мережа, БД, буфер не зібрався):
pending лишається, повтор на наступній межі, CRITICAL `model_swap_failed` раз на серію (той самий pending і крок),
далі warning. В усіх випадках, крім `DONE`, цикл торгує старою моделлю зі старим буфером.

**Невизначений коміт кроку 4** (рев'ю T5.4). Збій у тілі транзакції, до явного `commit()`, — запису точно немає
(сесія відкочується): `FAILED`. Збій самого `commit()` — статус транзакції за її id (`pg_current_xact_id` →
`pg_xact_status`) у новій сесії: `committed` — `DONE`; `aborted` — `FAILED`; `in progress` (коміт ще в дорозі) або
прочитати не вдалося — `ModelSwapInconsistent` (бот `ERROR`: модель у БД невідома, вирішує людина).

**Довге відкладання.** Перемикання, яке після паузи `MODEL_SWAP_STUCK_DEFERRALS` разів поспіль відкладає крок 3 чи
перевірка запису (ручний чи чужий ордер або позиція на символі), — CRITICAL `model_swap_stuck` раз на серію (той
самий pending): інакше людина могла б думати, що модель уже перемкнулась. Відкладання в передумові (позиція чи
ордер бота в БД) серію обриває, як і серію тимчасових збоїв.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Final, Generic, Protocol, TypeVar

from sqlalchemy import Text, cast, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.bybit import ExchangeMode
from app.exchange.rate_limit import RequestPriority
from app.ml.artifacts import (
    ArtifactError,
    InferenceBlocked,
    ModelMarketDiffers,
    refusal_reason,
    require_model_for_start,
    require_model_market,
)
from app.ml.features import FeatureBuffer, FeatureRows
from app.ml.models import ModelArtifact
from app.protection.emergency import cancel_recorded_order
from app.reconcile.orders import OrderApplyOutcome
from app.trading.bot_data import mode_data_refusal
from app.trading.bot_status import (
    MODEL_SWAP_REASON,
    add_pause_reason,
    clear_pending_model_row,
    remove_pause_reason,
    write_model_swap,
)
from app.trading.drift_guard import latest_drift_pause, lock_model_drift
from app.trading.models import ORDER_TERMINAL_STATES, Bot, Order, Position
from app.trading.order_state import OrderConflict
from app.trading.submission import CancelOutcome

__all__ = [
    "CANCELLABLE_ENTRY_STATES",
    "MODEL_SWAP_CANCEL_REASON",
    "MODEL_SWAP_STUCK_DEFERRALS",
    "ModelSwap",
    "ModelSwapInconsistent",
    "SwapData",
    "SwapModel",
    "SwapOutcome",
    "SwapResult",
]

_LOG = get_logger(__name__)

# Вхід, який крок 2 скасовує: живий на біржі й без виконання. Решта нетермінальних — передумова не виконана.
CANCELLABLE_ENTRY_STATES: Final = frozenset({"OPEN", "PENDING_CANCEL"})
MODEL_SWAP_CANCEL_REASON: Final = "MODEL_SWAP"
_SWAP_STATUSES: Final = frozenset({"RUNNING", "PAUSED"})
# Відкладань після паузи поспіль (межі свічок 1h — доба), після яких перемикання вважається застряглим: CRITICAL.
MODEL_SWAP_STUCK_DEFERRALS: Final = 24
_PRIORITY: Final = RequestPriority.RECONCILE


class SwapModel(Protocol):
    """Що процедура бере в моделі циклу (`LoadedBotModel` / `TradingModel`)."""

    @property
    def version(self) -> str: ...

    @property
    def sources(self) -> frozenset[str]: ...

    def warm_up(self, row: FeatureRows) -> None: ...


class SwapData(Protocol):
    """Що процедура бере в даних бота (`BotMarketData`)."""

    buffer: FeatureBuffer

    async def aclose(self) -> None: ...


M = TypeVar("M", bound=SwapModel)
D = TypeVar("D", bound=SwapData)


class SwapOutcome(StrEnum):
    NONE = "NONE"
    DEFERRED = "DEFERRED"
    DONE = "DONE"
    REJECTED = "REJECTED"
    FAILED = "FAILED"


@dataclass(frozen=True, slots=True)
class SwapResult(Generic[M, D]):
    """Підсумок проходу. `DONE` — `model` нова модель; `data` — новий буфер, якщо джерела інші (інакше `None`: старий
    лишається). Решта — `model` і `data` `None`, цикл торгує старими."""

    outcome: SwapOutcome
    reason: str | None = None
    target: str | None = None
    model: M | None = None
    data: D | None = None


class ModelSwapInconsistent(RuntimeError):
    """Модель бота в БД не та, якою торгує цикл (або невідома після невизначеного коміту). Задача бота вмирає."""


class _Deferred(Exception):
    def __init__(self, reason: str, **details: Any) -> None:
        super().__init__(reason)
        self.reason = reason
        self.details = details


class _Rejected(Exception):
    def __init__(self, reason: str, error: BaseException | None = None, **details: Any) -> None:
        super().__init__(reason)
        self.reason = reason
        self.error = error
        self.details = details


@dataclass(frozen=True, slots=True)
class _Plan:
    target: str
    entries: tuple[uuid.UUID, ...]


class ModelSwap(Generic[M, D]):
    """Процедура `MODEL_SWAP` одного бота. Див. docstring модуля. Не потокобезпечна: кличе лише цикл під локом бота."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        bot_id: uuid.UUID,
        account_id: uuid.UUID,
        symbol: str,
        mode: str,
        load_model: Callable[[str], Awaitable[M]],
        build_data: Callable[[frozenset[str]], Awaitable[D]],
        reconcile: Callable[[str], Awaitable[None]],
    ) -> None:
        if not isinstance(bot_id, uuid.UUID) or not isinstance(account_id, uuid.UUID):
            raise TypeError("bot_id і account_id мають бути UUID")
        self._sessions = sessions
        self._adapter = adapter
        self._bot_id = bot_id
        self._account_id = account_id
        self._symbol = symbol
        self._mode = ExchangeMode(mode)
        self._load_model = load_model
        self._build_data = build_data
        self._reconcile = reconcile
        # Серія тимчасових збоїв: (pending, крок). CRITICAL — на першому збої серії, далі warning.
        self._failing: tuple[str, str] | None = None
        # Серія відкладань після паузи (крок 3 / запис): (pending, скільки поспіль, CRITICAL уже був).
        self._stuck: tuple[str, int, bool] | None = None
        self._log = _LOG.bind(bot_id=str(bot_id), account_id=str(account_id), symbol=symbol, mode=self._mode.value)

    # --- застаріла причина ---

    async def clear_stale(self) -> None:
        """Зняти `MODEL_SWAP`, що лишилась від перерваної процедури (викликач тримає лок бота: процедури зараз
        немає). Причини немає — нічого не пише."""
        async with self._sessions() as session:
            reasons = await session.scalar(select(Bot.pause_reasons).where(Bot.id == self._bot_id))
        if reasons is None or MODEL_SWAP_REASON not in reasons:
            return
        async with self._sessions() as session, session.begin():
            change = await remove_pause_reason(session, self._bot_id, MODEL_SWAP_REASON)
        if change is not None:
            self._log.warning(
                "model_swap_stale_reason_removed",
                status_before=change.status_before,
                status_after=change.status_after,
                pause_reasons=list(change.reasons_after),
                hint="процедуру MODEL_SWAP перервано (рестарт або збій кроку 5); стара модель лишається чинною",
            )

    # --- прохід ---

    async def run(self, *, current: M, data: D, decision_ms: int) -> SwapResult[M, D]:
        """Один прохід на межі свічки `decision_ms`. Див. docstring модуля."""
        try:
            await self.clear_stale()
            plan = await self._precondition(current)
        except (ModelSwapInconsistent, asyncio.CancelledError):
            raise
        except Exception as exc:  # noqa: BLE001 — збій БД до паузи: нічого не змінено, повтор на наступній межі
            self._failed("", "precondition", exc, self._log.bind(decision_ms=decision_ms))
            return SwapResult(SwapOutcome.FAILED, reason=type(exc).__name__)
        if isinstance(plan, SwapResult):
            return plan
        target = plan.target
        log = self._log.bind(decision_ms=decision_ms, model_version=current.version, pending_model_version=target)
        stage = "pause"
        paused = False
        fresh: D | None = None
        done = False
        try:
            paused = True  # навіть якщо коміт кроку 1 невизначений: зняття причини без неї — no-op
            await self._pause(log)
            stage = "cancel_entries"
            await self._cancel_entries(plan.entries, log)
            stage = "exchange_check"
            await self._check_flat()
            stage = "prepare"
            model, fresh = await self._prepare(target, current, data)
            stage = "write"
            await self._write(current.version, target, log)
            done = True
            self._failing = None
            self._stuck = None
            log.info(
                "model_swap_done",
                previous_model_version=current.version,
                new_model_version=target,
                buffer_rebuilt=fresh is not None,
                sources=sorted(model.sources),
            )
            return SwapResult(SwapOutcome.DONE, target=target, model=model, data=fresh)
        except _Deferred as exc:
            log.info("model_swap_deferred", stage=stage, reason=exc.reason, **exc.details)
            self._deferred_after_pause(target, exc, log)
            return SwapResult(SwapOutcome.DEFERRED, reason=exc.reason, target=target)
        except _Rejected as exc:
            self._failing = None
            self._stuck = None
            await self._reject(target, exc, log)
            return SwapResult(SwapOutcome.REJECTED, reason=exc.reason, target=target)
        except ModelSwapInconsistent:
            raise
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — тимчасовий збій: стара модель лишається, повтор на наступній межі
            self._failed(target, stage, exc, log)
            return SwapResult(SwapOutcome.FAILED, reason=type(exc).__name__, target=target)
        finally:
            if fresh is not None and not done:
                await _quiet_close(fresh, log)
            if paused:
                await self._resume(log)

    # --- передумова ---

    async def _precondition(self, current: M) -> _Plan | SwapResult[M, D]:
        async with self._sessions() as session:
            bot = (
                await session.execute(
                    select(Bot.status, Bot.model_version, Bot.pending_model_version).where(Bot.id == self._bot_id)
                )
            ).one_or_none()
            if bot is None:
                return SwapResult(SwapOutcome.NONE)
            if bot.model_version != current.version:
                self._log.critical(
                    "model_swap_memory_mismatch",
                    db_model_version=bot.model_version,
                    model_version=current.version,
                    hint="цикл торгує не моделлю рядка бота; задача бота зупиняється (ERROR)",
                )
                raise ModelSwapInconsistent(f"модель бота в БД {bot.model_version!r}, у циклі {current.version!r}")
            target = bot.pending_model_version
            if target is None:
                self._failing = None
                self._stuck = None
                return SwapResult(SwapOutcome.NONE)
            blocker = await self._db_blocker(session, allow_cancellable=True)
        if bot.status not in _SWAP_STATUSES:
            blocker = ("bot_status", {"status": bot.status})
        if blocker is not None and blocker[0] != "cancellable":
            # Процедура не почалась: серії «застрягло» і «тимчасовий збій» обриваються (рев'ю T5.4, safety-check).
            self._stuck = None
            self._failing = None
            reason, details = blocker
            self._log.info(
                "model_swap_deferred",
                stage="precondition",
                reason=reason,
                model_version=current.version,
                pending_model_version=target,
                **details,
            )
            return SwapResult(SwapOutcome.DEFERRED, reason=reason, target=target)
        entries = () if blocker is None else tuple(blocker[1]["entries"])
        return _Plan(target=target, entries=entries)

    async def _db_blocker(self, session: AsyncSession, *, allow_cancellable: bool) -> tuple[str, dict[str, Any]] | None:
        """Що в БД не дає перемкнути модель: позиція бота або нетермінальний ордер. З `allow_cancellable` входи
        `OPEN` / `PENDING_CANCEL` без виконання — не перешкода, а список для кроку 2 (`("cancellable", {...})`)."""
        position = await session.scalar(
            select(Position.id).where(Position.bot_id == self._bot_id, Position.status == "OPEN").limit(1)
        )
        if position is not None:
            return "position_open", {"position_id": str(position)}
        # Вхід виконано, а позицію PPM ще не створив (окремий крок після запису fill): біржа може ще не віддати
        # позицію (REST із запізненням), тож крок 3 її не побачив би — це теж «позиція є» (рев'ю T5.4).
        unlinked = await session.scalar(
            select(Order.id)
            .where(
                Order.bot_id == self._bot_id,
                Order.reduce_only.is_(False),
                Order.state.in_(ORDER_TERMINAL_STATES),  # нетермінальний виконаний вхід — `entry_in_flight` нижче
                Order.filled_qty > 0,
                Order.position_id.is_(None),
            )
            .limit(1)
        )
        if unlinked is not None:
            return "entry_without_position", {"order_id": str(unlinked)}
        orders = (
            await session.execute(
                select(Order.id, Order.state, Order.reduce_only, Order.filled_qty).where(
                    Order.bot_id == self._bot_id, Order.state.not_in(ORDER_TERMINAL_STATES)
                )
            )
        ).all()
        cancellable: list[uuid.UUID] = []
        for order in orders:
            if order.reduce_only:
                return "exit_in_flight", {"order_id": str(order.id), "order_state": order.state}
            filled = order.filled_qty is not None and order.filled_qty > 0
            if not allow_cancellable or order.state not in CANCELLABLE_ENTRY_STATES or filled:
                return "entry_in_flight", {"order_id": str(order.id), "order_state": order.state}
            cancellable.append(order.id)
        if cancellable:
            return "cancellable", {"entries": cancellable}
        return None

    # --- кроки ---

    async def _pause(self, log: Any) -> None:
        async with self._sessions() as session, session.begin():
            change = await add_pause_reason(session, self._bot_id, MODEL_SWAP_REASON)
        if change is not None:
            log.info(
                "bot_pause_reason_added",
                reason=MODEL_SWAP_REASON,
                status_before=change.status_before,
                status_after=change.status_after,
                pause_reasons=list(change.reasons_after),
            )

    async def _cancel_entries(self, entries: tuple[uuid.UUID, ...], log: Any) -> None:
        for order_id in entries:
            try:
                done = await cancel_recorded_order(
                    self._sessions,
                    self._adapter,
                    order_id,
                    account_id=self._account_id,
                    reason=MODEL_SWAP_CANCEL_REASON,
                    priority=_PRIORITY,
                )
            except OrderConflict:
                # WS чи звірка змінили ордер між читанням і write-ahead: крок 3 покаже, чи він ще живий.
                log.warning("model_swap_cancel_conflict", order_id=str(order_id))
                continue
            outcome = done.result.outcome
            uncertain = (
                outcome is CancelOutcome.FAILED
                or (outcome is CancelOutcome.NOT_ACTIVE and done.applied is None)
                or done.applied is OrderApplyOutcome.ANOMALY
            )
            log.warning(
                "model_swap_entry_canceled",
                order_id=str(order_id),
                outcome=outcome.value,
                applied=None if done.applied is None else done.applied.value,
                error_type=done.result.error_type,
                reconcile=uncertain,
            )
            if uncertain:
                await self._reconcile("model_swap_cancel_uncertain")

    async def _check_flat(self) -> None:
        """Крок 3: біржа (REST) і БД без ордерів і позиції. Інакше `_Deferred`."""
        orders = await self._adapter.fetch_open_orders(priority=_PRIORITY, symbol=self._symbol)
        if orders:
            raise _Deferred("exchange_orders_open", orders=len(orders))
        positions = await self._adapter.fetch_positions(priority=_PRIORITY, symbols=[self._symbol])
        if any(position.symbol == self._symbol and position.qty != 0 for position in positions):
            raise _Deferred("exchange_position_open")
        async with self._sessions() as session:
            blocker = await self._db_blocker(session, allow_cancellable=False)
        if blocker is not None:
            reason, details = blocker
            raise _Deferred(f"db_{reason}", **details)

    async def _prepare(self, target: str, current: M, data: D) -> tuple[M, D | None]:
        """Крок 4 до запису: модель, джерела, буфер, прогрів. Несумісне — `_Rejected`; решта винятків — тимчасові."""
        try:
            async with self._sessions() as session:
                await require_model_for_start(session, model_version=target, mode=self._mode.value)
                await self._require_market(session, target)
                drift = await latest_drift_pause(session, target)
        except ArtifactError as exc:  # `ModelNotTradable` і `ModelTrialInvalidated` (рішення 0077) — підкласи
            raise _Rejected(refusal_reason(exc), exc) from exc
        if drift is not None:
            raise _Rejected("model_drift_paused", pause_cause=drift.cause, day_ms=drift.day_ms)
        try:
            model = await self._load_model(target)
            sources = frozenset(model.sources)
        except (ArtifactError, InferenceBlocked, ValueError) as exc:
            # Файли ≠ БД, зіпсований артефакт, `direct`, колонки рецепта (ValueError `model_data_sources`).
            raise _Rejected("model_not_loadable", exc) from exc
        if model.version != target:
            raise _Rejected("model_version_differs", loaded=model.version)
        refusal = mode_data_refusal(self._mode, sources)
        if refusal is not None:
            raise _Rejected(refusal, sources=sorted(sources))
        fresh: D | None = None
        if sources != frozenset(current.sources):
            fresh = await self._build_data(sources)
        try:
            buffer = (data if fresh is None else fresh).buffer
            try:
                model.warm_up(buffer.latest())
            except (ArtifactError, InferenceBlocked) as exc:
                raise _Rejected("model_incompatible", exc) from exc
        except BaseException:
            if fresh is not None:
                await _quiet_close(fresh, self._log)
            raise
        return model, fresh

    async def _require_market(self, session: AsyncSession, target: str) -> None:
        """Нова модель — для символу й таймфрейму бота (з його рядка в БД), інакше `_Rejected` (T5.19)."""
        bot = (await session.execute(select(Bot.symbol, Bot.timeframe).where(Bot.id == self._bot_id))).one()
        try:
            await require_model_market(session, model_version=target, symbol=bot.symbol, timeframe=bot.timeframe)
        except ModelMarketDiffers as exc:
            raise _Rejected(
                "model_market_differs", exc, field=exc.field, model_value=exc.model_value, bot_value=exc.bot_value
            ) from exc

    async def _write(self, from_model: str, target: str, log: Any) -> None:
        """Крок 4, запис однією транзакцією з явним `commit()`. Збій до коміту — запису немає (виняток далі,
        `FAILED`); збій коміту — статус транзакції за її id (див. docstring модуля, «Невизначений коміт»)."""
        xact: str | None = None
        committing = False
        try:
            async with self._sessions() as session:
                xact = await session.scalar(select(cast(func.pg_current_xact_id(), Text)))
                # Порядок блокувань — як у запиту pending (`bot_control._write_swap`: drift моделі → бот → модель).
                # Лок drift першим: перевірка, що закомітила паузу нової моделі після `_prepare`, видна тут, а та, що
                # чекає на лок, після нашого коміту побачить бота вже на новій моделі й поставить йому `DRIFT`.
                await lock_model_drift(session, target)
                drift = await latest_drift_pause(session, target)
                if drift is not None:
                    raise _Rejected("model_drift_paused", pause_cause=drift.cause, day_ms=drift.day_ms)
                # Далі рядок бота, потім статус моделі під `FOR SHARE`, щоб `RETIRED` не проскочив між перевіркою і
                # записом.
                await session.execute(select(Bot.id).where(Bot.id == self._bot_id).with_for_update(key_share=True))
                await session.execute(
                    select(ModelArtifact.model_version)
                    .where(ModelArtifact.model_version == target)
                    .with_for_update(read=True)
                )
                try:
                    await require_model_for_start(session, model_version=target, mode=self._mode.value)
                    await self._require_market(session, target)
                except ArtifactError as exc:
                    raise _Rejected(refusal_reason(exc), exc) from exc
                blocker = await self._db_blocker(session, allow_cancellable=False)
                if blocker is not None:
                    reason, details = blocker
                    raise _Deferred(f"db_{reason}", **details)
                version = await write_model_swap(session, self._bot_id, from_model=from_model, to_model=target)
                if version is None:
                    raise _Deferred("bot_changed")
                committing = True
                await session.commit()
        except (_Deferred, _Rejected, asyncio.CancelledError):
            raise
        except Exception as exc:
            if not committing or xact is None:
                raise  # до `commit()`: сесія відкотила транзакцію, запису немає
            status = await self._xact_status(xact, log, exc)
            if status == "committed":
                log.warning("model_swap_commit_uncertain_but_written", error_type=type(exc).__name__)
                return
            if status == "aborted":
                raise
            log.critical(
                "model_swap_commit_unknown",
                error_type=type(exc).__name__,
                xact_status=status,
                hint="коміт запису кроку 4 ще не завершився або його статус невідомий; задача бота зупиняється (ERROR)",
            )
            raise ModelSwapInconsistent(f"запис кроку 4 невизначений (статус транзакції {status!r})") from exc

    async def _xact_status(self, xact: str, log: Any, cause: BaseException) -> str | None:
        """`pg_xact_status` транзакції кроку 4 у новій сесії: `committed` / `aborted` / `in progress` / `None`."""
        try:
            async with self._sessions() as session:
                status: str | None = await session.scalar(
                    text("SELECT pg_xact_status(CAST(:xact AS xid8))").bindparams(xact=xact)
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.critical(
                "model_swap_commit_unknown",
                error_type=type(cause).__name__,
                reread_error_type=type(exc).__name__,
                hint="запис кроку 4 невизначений і статус транзакції не прочитати; задача бота зупиняється (ERROR)",
            )
            raise ModelSwapInconsistent("модель бота після запису кроку 4 невідома") from exc
        return status

    async def _resume(self, log: Any) -> None:
        """Крок 5. Збій — error; застарілу причину зніме наступний прохід (`clear_stale`)."""
        try:
            async with self._sessions() as session, session.begin():
                change = await remove_pause_reason(session, self._bot_id, MODEL_SWAP_REASON)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — причину зніме наступна свічка або старт задачі
            log.error("model_swap_resume_failed", error_type=type(exc).__name__, error=str(exc)[:200])
            return
        if change is not None:
            log.info(
                "bot_pause_reason_removed",
                reason=MODEL_SWAP_REASON,
                status_before=change.status_before,
                status_after=change.status_after,
                pause_reasons=list(change.reasons_after),
            )

    async def _reject(self, target: str, exc: _Rejected, log: Any) -> None:
        cleared: bool | None
        try:
            async with self._sessions() as session, session.begin():
                cleared = await clear_pending_model_row(session, self._bot_id, expect_pending=target) is not None
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 — pending лишиться; наступна межа відхилить його знову
            log.error("model_swap_clear_pending_failed", error_type=type(error).__name__, error=str(error)[:200])
            cleared = None
        log.critical(
            "model_swap_rejected",
            reason=exc.reason,
            error_type=None if exc.error is None else type(exc.error).__name__,
            error=None if exc.error is None else str(exc.error)[:200],
            pending_cleared=cleared,
            hint="нова модель не може торгувати цим ботом; стара лишається чинною, pending очищено — повторити може "
            "лише людина (ТЗ §5.4.1)",
            **exc.details,
        )

    def _deferred_after_pause(self, target: str, exc: _Deferred, log: Any) -> None:
        """Серія відкладань після паузи для того самого pending; на `MODEL_SWAP_STUCK_DEFERRALS`-му — CRITICAL раз."""
        count, alerted = (1, False)
        if self._stuck is not None and self._stuck[0] == target:
            count, alerted = self._stuck[1] + 1, self._stuck[2]
        if count >= MODEL_SWAP_STUCK_DEFERRALS and not alerted:
            alerted = True
            log.critical(
                "model_swap_stuck",
                reason=exc.reason,
                deferrals=count,
                hint="перемикання моделі відкладається на кожній межі (ордер чи позиція на символі); бот торгує старою "
                "моделлю — прибрати чужий ордер чи позицію або очистити pending",
                **exc.details,
            )
        self._stuck = (target, count, alerted)

    def _failed(self, target: str, stage: str, exc: BaseException, log: Any) -> None:
        key = (target, stage)
        fields = {"stage": stage, "error_type": type(exc).__name__, "error": str(exc)[:200]}
        if self._failing != key:
            self._failing = key
            log.critical(
                "model_swap_failed",
                hint="перемикання моделі відкладено до наступної межі свічки; стара модель лишається чинною",
                **fields,
            )
        else:
            log.warning("model_swap_failed_again", **fields)


async def _quiet_close(data: SwapData, log: Any) -> None:
    try:
        await data.aclose()
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — буфер, що не знадобився: лише лог
        log.error("model_swap_buffer_close_failed", error_type=type(exc).__name__, error=str(exc)[:200])
