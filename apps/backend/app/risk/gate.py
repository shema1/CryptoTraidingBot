"""`RiskGate` — veto на кожен вхід, що збільшує експозицію (ТЗ §8.1, §8.4; документ блоку Б1, розділ 5; T4.1).

Один gate на акаунт (`exchange_accounts`), без глобального стану: залежності передаються в конструктор. Виходи
`reduceOnly`, SL, примусове закриття й Emergency Stop через gate не проходять і ним не блокуються ніколи.

`async with gate.admit(EntryRequest(...)) as outcome:` — `EntryPermit` (вхід дозволено) або `EntryRejection` (код
причини). Поки блок відкритий, gate тримає **лок входів акаунта** (`AccountStream.entry_lock` — у супервізорі, один на
акаунт, тож і кілька екземплярів gate одного акаунта його ділять): два боти одного акаунта не можуть одночасно
побачити ту саму кількість позицій і обидва увійти. Викликач у блоці робить `create_order(..., permit=)` і
`submit_order(..., permit=)`; write-ahead гасить допуск і звільняє лок до `place_order`. Вихід з блоку без
використання відкликає допуск.

Порядок під локом (Б1 §5): (1) мережа поза транзакцією, пріоритет `RECONCILE` — баланс, усі позиції, котирування
символу бота й символів, на яких БД бачить позиції чи входи (для номіналу), тир 1 risk limit символу бота; разом не
довше `max_signal_age_ms` (інакше `TimeoutError` → `RISK_ERROR`); (2) «зараз» перечитується після мережі, читання БД
однією свіжою сесією без мережі; (3) рішення. Перевірки — у порядку таблиці Б1 §5, перша відмова дає
код; будь-який виняток — відмова `RISK_ERROR` (fail-closed):

0. lock процесу (`ensure_held`) — `RISK_LOCK`;
1. бот `RUNNING`; `system_state` є; Emergency Stop не активний; `risk_status = NORMAL`; `HOST_ID` = `allowed_host_id`;
   покоління звірки акаунта підтверджене цим процесом (`AccountStream.entries_confirmed`);
2. сигнал бота за `signal_id`: `ENTER`, `NEW`/`EXECUTING`, `prediction` = `primary_signal`; не stale за ТЗ §5.5
   (`entry_is_stale`: `computed_at − open` свічки входу ≤ `max_signal_age_ms`, та сама функція, що в бектесті) і на
   момент рішення від відкриття свічки входу минуло не більше `max_signal_age_ms`; `computed_at` не пізніше «зараз» +
   1 с; модель = модель бота й торгує в режимі бота (статус з БД, не з пам'яті), символ і ТФ моделі
   = бота, схема фіч сигналу = моделі, версії бібліотек і препроцесинг = рантайм (`assert_runtime`), немає відкритих
   `data_gaps` символу у вікні фіч сигналу лише для рядів, які читає модель (`app/risk/entry_gaps.py`, T4.9): свічки —
   завжди на `[вхід − FEATURE_LOOKBACK_BARS год, вхід)`, дериватив моделі — у `derivative_window` своєї фічі;
   невідомий набір джерел моделі — усі ряди на повному вікні;
2а. годинник (`ClockGuard.state(str(account_id)).entries_allowed`), правила інструмента (`entry_block`), інтервал
   funding 480 хв і в кеші, і в свіжому котируванні (T2.31; `source` у деталях — `cache` чи `ticker`);
3. немає `ENTRY_FILLED_UNPROTECTED`, «захист погіршений» (PPM, T4.3), виконаних входів бота без позиції і позицій
   біржі без SL на символах ботів акаунта;
4. `risk_config` акаунта і знімок капіталу (пік, початок дня поточної доби UTC; гаманець біржі = гаманець знімка,
   інакше якорі ще без потоку — `RISK_EQUITY_STALE`), далі `assess_entry` — ті самі ліміти
   й розмір, що в бектесті. Опорна ціна входу — котирування (лонг — ask, шорт — bid), SL/TP — від неї за
   `target_params` моделі (ТЗ §6.6). Номінал — не вище межі тиру 1 risk limit (`max_notional_per_symbol_usd`
   стискається до неї); MMR і deduction — тиру 1. `rule_only` у Live — мінімальний легальний лот (ТЗ §5А.11 п. 4);
4а. slippage котирування проти опорної ціни сигналу (`check_entry_slippage`);
5. жодного ордера акаунта в `SUBMITTING` / `SUBMISSION_UNKNOWN`;
6. остання звірка не старша за `max_reconcile_age_s`, знімок капіталу — за `equity_snapshot_max_age_s`.

Позиції акаунта — гірше з двох джерел за символами: біржа (`fetch_positions`) і БД (`OPEN`-позиції, вхідні ордери в
дорозі, виконані входи без позиції; ордери біржі `EXCHANGE` — ні, їхні позиції бачить біржа). Номінал символу —
більший з біржового й БД (за mark-ціною); символ БД без котирування — відмова.

Відмова пишеться окремою короткою транзакцією в `risk_events` (`REJECT`) і `decision_log` (`RISK`, `REJECT`). Статус
бота й акаунта gate не змінює (це монітор лімітів, T4.2). Збій запису — CRITICAL у лог; входу однаково немає.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Final, Protocol

from sqlalchemy import and_, func, insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.instruments import InstrumentEntryBlock, entry_block, rules_rejected_at_ms
from app.exchange.models import ExchangeAccount
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import (
    Instrument,
    Position,
    PositionSide,
    RiskLimitTier,
    Ticker,
    Timeframe,
    is_supported_funding_interval,
)
from app.ml.artifacts import (
    ArtifactError,
    InferenceBlocked,
    ModelTrialInvalidated,
    assert_runtime,
    cost_model_of,
    model_market_mismatch,
    require_model_for_start,
    target_params_of,
)
from app.risk.config import RiskConfigMissing, RiskConfigVersion, load_risk_limits
from app.risk.costs import DEFAULT_MAX_SIGNAL_AGE_MS, CostModel, entry_is_stale
from app.risk.entry_gaps import blocking_entry_gap, entry_gap_windows
from app.risk.equity import utc_day_start_ms
from app.risk.limits import RiskLimits, check_entry_slippage, loss_streak
from app.risk.models import EquitySnapshot, RiskEvent, SystemState
from app.risk.permit import EntryPermit, issue_entry_permit
from app.risk.reasons import RiskReason
from app.risk.sizing import PositionSize, assess_entry, isolated_liq_price, minimum_legal_qty
from app.trading.models import Bot, DecisionLog, Fill, Order, Signal
from app.trading.models import Position as PositionRow

_LOG = get_logger("app.risk.gate")

_PRIORITY: Final = RequestPriority.RECONCILE
# Біржа кешу інструментів і прогалин (ТЗ §15): поки лише Bybit.
_EXCHANGE: Final = "bybit"
# Сигнал не може бути порахований пізніше за «зараз» більше ніж на допуск годинника (ТЗ §4.3, 1 с).
_SIGNAL_FUTURE_TOLERANCE_MS: Final = 1_000
# Вхідні ордери в дорозі (Б1 §5): можуть ще дати позицію.
IN_FLIGHT_ENTRY_STATES: Final = (
    "CREATED",
    "SUBMITTING",
    "SUBMISSION_UNKNOWN",
    "OPEN",
    "PARTIALLY_FILLED",
    "PENDING_CANCEL",
)
UNRESOLVED_STATES: Final = ("SUBMITTING", "SUBMISSION_UNKNOWN")
_ENTERABLE_SIGNAL: Final = ("NEW", "EXECUTING")
_CLOSED_POSITION: Final = ("CLOSED", "CLOSED_EXTERNALLY")


class ProcessLock(Protocol):
    """Single-instance lock торгового процесу (`app/core/instance_lock.py`)."""

    def ensure_held(self) -> None: ...


class EntriesSupervisor(Protocol):
    """Супервізор приватного потоку акаунта (`app/reconcile/stream.py`, `AccountStream`) — один на акаунт у процесі.

    `entry_lock` — лок входів акаунта: він живе в супервізорі, а не в gate, тож кілька екземплярів `RiskGate` одного
    акаунта (наприклад, по одному на бота) однаково серіалізують входи.
    """

    @property
    def account_id(self) -> uuid.UUID: ...

    @property
    def entries_confirmed(self) -> bool: ...

    @property
    def entry_lock(self) -> asyncio.Lock: ...


class ClockStateView(Protocol):
    entries_allowed: bool


class ClockSource(Protocol):
    """`ClockGuard` процесу (`app/data/time_sync.py`). Область звірки акаунта — `str(account_id)`."""

    def state(self, scope: str | None = None) -> Any: ...


class ProtectionState(Protocol):
    """Стан Position Protection Manager (T4.3): «захист погіршений» на якомусь символі акаунта (§9.4)."""

    def degraded(self, account_id: uuid.UUID) -> bool: ...


@dataclass(frozen=True, slots=True)
class EntryRequest:
    """Що просить цикл бота (T5.2). `atr` — ATR(t-1) таймфрейму бота з даних режиму бота; `reference_price` —
    опорна ціна сигналу (`open[t]` свічки входу того самого джерела), з нею gate порівнює котирування (п. 4а)."""

    bot_id: uuid.UUID
    signal_id: uuid.UUID
    atr: Decimal
    reference_price: Decimal

    def __post_init__(self) -> None:
        if not isinstance(self.bot_id, uuid.UUID) or not isinstance(self.signal_id, uuid.UUID):
            raise TypeError("bot_id і signal_id мають бути UUID")
        for name in ("atr", "reference_price"):
            value = getattr(self, name)
            if type(value) is not Decimal or not value.is_finite() or value <= 0:
                raise ValueError(f"{name} має бути додатний скінченний Decimal")


# Частка стопа `[Test Long]`/`[Test Short]` за замовчуванням (рішення власника T6.2 A4): 1% від котирування.
DEFAULT_MANUAL_SL_PCT: Final = Decimal("0.01")


@dataclass(frozen=True, slots=True)
class ManualEntryRequest:
    """Ручний тестовий вхід без сигналу (Demo/Testnet, T6.2, рішення 0036 п. 6).

    `sl_pct` — відстань стопа від котирування (0 < частка < 1). Take-profit і time-stop цей вхід не має.
    """

    bot_id: uuid.UUID
    side: PositionSide
    sl_pct: Decimal = DEFAULT_MANUAL_SL_PCT

    def __post_init__(self) -> None:
        if not isinstance(self.bot_id, uuid.UUID):
            raise TypeError("bot_id має бути UUID")
        if type(self.side) is not PositionSide:
            raise ValueError("side має бути PositionSide")
        if type(self.sl_pct) is not Decimal or not self.sl_pct.is_finite() or not (0 < self.sl_pct < 1):
            raise ValueError("sl_pct має бути Decimal строго між 0 і 1")

    @property
    def signal_id(self) -> None:
        """Допуск без сигналу: журнал відмови пише `signal_id = NULL`."""
        return None


@dataclass(frozen=True, slots=True)
class EntryRejection:
    """Відмова gate: код причини і деталі (у `risk_events` / `decision_log`)."""

    reason: RiskReason
    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _Market:
    balance_wallet: Decimal
    balance_equity: Decimal
    positions: tuple[Position, ...]
    tickers: Mapping[str, Ticker]
    tier: RiskLimitTier


class _Reject(Exception):
    """Відмова перевірки. `signal_ok` — сигнал належить боту, його можна вписати в журнал (складені FK)."""

    def __init__(self, reason: RiskReason, details: dict[str, Any] | None = None, *, signal_ok: bool = False) -> None:
        super().__init__(str(reason))
        self.reason = reason
        self.details: dict[str, Any] = {} if details is None else details
        self.signal_ok = signal_ok


def _funding_interval_reject(source: str, minutes: int | None) -> _Reject:
    details = {
        "block": str(InstrumentEntryBlock.FUNDING_INTERVAL),
        "source": source,
        "funding_interval_min": minutes,
    }
    return _Reject(RiskReason.RISK_INSTRUMENT, details, signal_ok=True)


class RiskGate:
    """Pre-trade перевірки одного акаунта. Див. docstring модуля."""

    def __init__(
        self,
        *,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        account_id: uuid.UUID,
        stream: EntriesSupervisor,
        clock: ClockSource,
        instance_lock: ProcessLock,
        protection: ProtectionState,
        host_id: str | None,
        max_reconcile_age_s: int,
        equity_snapshot_max_age_s: int,
        max_signal_age_ms: int = DEFAULT_MAX_SIGNAL_AGE_MS,
    ) -> None:
        if not isinstance(account_id, uuid.UUID):
            raise TypeError("account_id має бути UUID")
        if stream.account_id != account_id:
            raise ValueError("супервізор потоку іншого акаунта")
        for name, value in (
            ("max_reconcile_age_s", max_reconcile_age_s),
            ("equity_snapshot_max_age_s", equity_snapshot_max_age_s),
            ("max_signal_age_ms", max_signal_age_ms),
        ):
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} має бути додатний int")
        # Вік сигналу — ТЗ §5.5; довший дозволив би вхід на старішому сигналі, ніж у бектесті.
        if max_signal_age_ms > DEFAULT_MAX_SIGNAL_AGE_MS:
            raise ValueError("max_signal_age_ms не може бути більшим за DEFAULT_MAX_SIGNAL_AGE_MS")
        self._sessions = sessions
        self._adapter = adapter
        self._account_id = account_id
        self._stream = stream
        self._clock = clock
        self._instance_lock = instance_lock
        self._protection = protection
        self._host_id = host_id
        self._max_reconcile_age_ms = max_reconcile_age_s * 1_000
        self._equity_max_age_ms = equity_snapshot_max_age_s * 1_000
        self._max_signal_age_ms = max_signal_age_ms
        self._entries = stream.entry_lock

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    @property
    def entries_confirmed(self) -> bool:
        """Покоління звірки цього процесу ще підтверджене (перед write-ahead ручного входу)."""
        return self._stream.entries_confirmed

    @asynccontextmanager
    async def admit(self, request: EntryRequest) -> AsyncIterator[EntryPermit | EntryRejection]:
        """Рішення про вхід під локом входів акаунта. Див. docstring модуля."""
        if type(request) is not EntryRequest:
            raise TypeError("request має бути EntryRequest")
        await self._entries.acquire()
        released = False

        def release() -> None:
            nonlocal released
            if not released:
                released = True
                self._entries.release()

        outcome: EntryPermit | EntryRejection | None = None
        try:
            outcome = await self._decide(request, release)
            yield outcome
        finally:
            if isinstance(outcome, EntryPermit):
                outcome.revoke()
            release()

    @asynccontextmanager
    async def admit_manual(self, request: ManualEntryRequest) -> AsyncIterator[EntryPermit | EntryRejection]:
        """Допуск `[Test Long]`/`[Test Short]` без сигналу. Той самий лок входів, що й `admit`."""
        if type(request) is not ManualEntryRequest:
            raise TypeError("request має бути ManualEntryRequest")
        await self._entries.acquire()
        released = False

        def release() -> None:
            nonlocal released
            if not released:
                released = True
                self._entries.release()

        outcome: EntryPermit | EntryRejection | None = None
        try:
            outcome = await self._decide_manual(request, release)
            yield outcome
        finally:
            if isinstance(outcome, EntryPermit):
                outcome.revoke()
            release()

    async def _decide(self, request: EntryRequest, release: Callable[[], None]) -> EntryPermit | EntryRejection:
        try:
            permit_fields = await self._evaluate(request)
            permit = _issue_permit(permit_fields, release)
        except _Reject as reject:
            await self._record_rejection(request, reject)
            return EntryRejection(reason=reject.reason, details=dict(reject.details))
        except Exception as exc:  # noqa: BLE001 — будь-який збій рішення = відмова входу (fail-closed)
            _LOG.error(
                "risk_gate_error",
                account_id=str(self._account_id),
                bot_id=str(request.bot_id),
                signal_id=str(request.signal_id),
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            failure = _Reject(RiskReason.RISK_ERROR, {"error_type": type(exc).__name__})
            await self._record_rejection(request, failure)
            return EntryRejection(reason=failure.reason, details=dict(failure.details))
        _LOG.info(
            "risk_gate_approved",
            account_id=str(self._account_id),
            bot_id=str(permit.bot_id),
            signal_id=str(permit.signal_id),
            symbol=permit.symbol,
            side=str(permit.side),
            qty=str(permit.qty),
            leverage=str(permit.leverage),
            risk_config_version=permit.risk_config_version,
        )
        return permit

    async def _decide_manual(
        self, request: ManualEntryRequest, release: Callable[[], None]
    ) -> EntryPermit | EntryRejection:
        try:
            permit_fields = await self._evaluate_manual(request)
            permit = _issue_permit(permit_fields, release)
        except _Reject as reject:
            await self._record_rejection(request, reject)
            return EntryRejection(reason=reject.reason, details=dict(reject.details))
        except Exception as exc:  # noqa: BLE001 — будь-який збій рішення = відмова входу (fail-closed)
            _LOG.error(
                "risk_gate_error",
                account_id=str(self._account_id),
                bot_id=str(request.bot_id),
                signal_id=None,
                error_type=type(exc).__name__,
                error=str(exc)[:200],
            )
            failure = _Reject(RiskReason.RISK_ERROR, {"error_type": type(exc).__name__})
            await self._record_rejection(request, failure)
            return EntryRejection(reason=failure.reason, details=dict(failure.details))
        _LOG.info(
            "risk_gate_approved",
            account_id=str(self._account_id),
            bot_id=str(permit.bot_id),
            signal_id=None,
            symbol=permit.symbol,
            side=str(permit.side),
            qty=str(permit.qty),
            leverage=str(permit.leverage),
            risk_config_version=permit.risk_config_version,
            manual_test=True,
        )
        return permit

    # ------------------------------------------------------------------ рішення

    async def _evaluate(self, request: EntryRequest) -> dict[str, Any]:
        # 0 і швидка частина 1 — до мережі: без lock процесу чи без підтвердженої звірки біржу не смикаємо.
        self._check_process_lock()
        if not self._stream.entries_confirmed:
            raise _Reject(RiskReason.RISK_RECONCILE_PENDING)
        async with self._sessions() as session:
            bot = await session.get(Bot, request.bot_id, populate_existing=True)
            # Символи з позиціями чи входами в БД — щоб узяти їхні котирування до транзакції рішення (Б1 §5).
            db_symbols = await self._db_symbols(session) if bot is not None else set()
        if bot is None:
            raise _Reject(RiskReason.RISK_BOT_NOT_RUNNING, {"problem": "bot_missing"})
        if bot.account_id != self._account_id:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "bot_of_other_account"})
        # Мережа не довша за життя сигналу: повтори й черга лімітера не розтягують рішення (TimeoutError → відмова).
        market = await asyncio.wait_for(
            self._read_market(bot.symbol, db_symbols), timeout=self._max_signal_age_ms / 1_000
        )
        # «Зараз» — після мережі: вік сигналу, звірки, знімка й правил рахується від моменту рішення.
        now = now_ms()
        async with self._sessions() as session:
            return await self._decide_with_db(session, request, now, market)

    async def _evaluate_manual(self, request: ManualEntryRequest) -> dict[str, Any]:
        """Ті самі перевірки експозиції, що й у входу бота, без сигналу, моделі, прогалин і slippage проти свічки.

        Стоп — `sl_pct` від котирування, take-profit немає. Витрати — `CostModel()` (дефолт ТЗ §5.4): у ручного
        входу немає артефакту моделі. ATR для запасу slippage — 0 (відстань уже задана часткою ціни).
        """
        self._check_process_lock()
        if not self._stream.entries_confirmed:
            raise _Reject(RiskReason.RISK_RECONCILE_PENDING)
        async with self._sessions() as session:
            bot = await session.get(Bot, request.bot_id, populate_existing=True)
            db_symbols = await self._db_symbols(session) if bot is not None else set()
        if bot is None:
            raise _Reject(RiskReason.RISK_BOT_NOT_RUNNING, {"problem": "bot_missing"})
        if bot.account_id != self._account_id:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "bot_of_other_account"})
        if bot.mode == "live":
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "manual_test_live"})
        market = await asyncio.wait_for(
            self._read_market(bot.symbol, db_symbols), timeout=self._max_signal_age_ms / 1_000
        )
        now = now_ms()
        async with self._sessions() as session:
            return await self._decide_manual_with_db(session, request, now, market)

    def _check_process_lock(self) -> None:
        try:
            self._instance_lock.ensure_held()
        except Exception as exc:  # noqa: BLE001 — будь-яка відповідь, крім «lock наш», — немає входу
            raise _Reject(RiskReason.RISK_LOCK, {"error_type": type(exc).__name__}) from None

    async def _read_market(self, symbol: str, db_symbols: set[str]) -> _Market:
        balance = await self._adapter.fetch_balance(priority=_PRIORITY)
        positions = tuple(await self._adapter.fetch_positions(priority=_PRIORITY))
        tickers: dict[str, Ticker] = {}
        for name in [symbol, *sorted(db_symbols - {symbol})]:
            ticker = await self._adapter.fetch_ticker(priority=_PRIORITY, symbol=name)
            if ticker.symbol != name:
                raise ValueError("біржа віддала котирування іншого символу")
            tickers[name] = ticker
        tier = await self._adapter.fetch_risk_limit_tier1(priority=_PRIORITY, symbol=symbol)
        if tier.symbol != symbol:
            raise ValueError("біржа віддала тир іншого символу")
        return _Market(
            balance_wallet=balance.wallet_balance,
            balance_equity=balance.equity,
            positions=positions,
            tickers=tickers,
            tier=tier,
        )

    async def _db_symbols(self, session: AsyncSession) -> set[str]:
        """Символи, на яких БД бачить позицію чи вхід акаунта (ті самі умови, що в `_exposure`)."""
        positions = await session.execute(
            select(PositionRow.symbol).where(PositionRow.account_id == self._account_id, PositionRow.status == "OPEN")
        )
        entries = await session.execute(select(Order.symbol).where(*self._entry_conditions()))
        return {row[0] for row in positions} | {row[0] for row in entries}

    def _entry_conditions(self) -> tuple[Any, ...]:
        """Вхідні ордери акаунта, що дають або можуть дати позицію: у дорозі або виконані без позиції.

        Ордери біржі (`EXCHANGE`: ручні угоди, ліквідації) сюди не входять: `position_id` їм не пише ніхто, і вони
        блокували б входи акаунта назавжди; їхню позицію бачить `fetch_positions`, а звірка (T4.4) — невідому позицію.
        """
        return (
            Order.account_id == self._account_id,
            Order.reduce_only.is_(False),
            Order.origin != "EXCHANGE",
            (Order.state.in_(IN_FLIGHT_ENTRY_STATES)) | and_(Order.filled_qty > 0, Order.position_id.is_(None)),
        )

    async def _decide_with_db(
        self, session: AsyncSession, request: EntryRequest, now: int, market: _Market
    ) -> dict[str, Any]:
        account_id = self._account_id
        bot = await session.get(Bot, request.bot_id, populate_existing=True)
        if bot is None:
            raise _Reject(RiskReason.RISK_BOT_NOT_RUNNING, {"problem": "bot_missing"})
        # ---- 0 і 1
        state = await self._require_account(session, bot)
        # ---- 2
        signal = await session.get(Signal, request.signal_id, populate_existing=True)
        if signal is None or signal.bot_id != bot.id:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "signal_not_of_bot"})
        side = self._check_signal(signal, now)
        metadata = await self._check_model(session, bot, signal)
        await self._check_gaps(session, bot.symbol, signal, metadata)
        # ---- 2а
        if not self._clock.state(str(account_id)).entries_allowed:
            raise _Reject(RiskReason.RISK_CLOCK, signal_ok=True)
        instrument = await self._instrument(session, bot.mode, bot.symbol, now, market)
        # ---- 3
        await self._check_protection(session, market)
        # ---- 4
        config = await self._risk_config(session)
        snapshot = await self._snapshot(session, now)
        if market.balance_wallet != snapshot.wallet_balance:
            # Гаманець біржі змінився після знімка (депозит, виведення, funding, реалізований PnL): якорі знімка ще без
            # цього потоку, і депозит маскував би денний збиток за живим equity (рев'ю T4.1 → T4.2). Вхід — лише після
            # наступного узгодженого знімка; його запитують fill і `BalanceUpdate`.
            raise _Reject(
                RiskReason.RISK_EQUITY_STALE,
                {
                    "problem": "wallet_moved_since_snapshot",
                    "snapshot_ts_ms": snapshot.ts_ms,
                    "wallet_balance": market.balance_wallet,
                    "snapshot_wallet_balance": snapshot.wallet_balance,
                },
                signal_ok=True,
            )
        exposure = await self._exposure(session, bot, market)
        trades_today = await self._trades_today(session, now)
        streak, bars_since = await self._loss_streak(session, bot, at_bar_open_ms=signal.entry_candle_open_time_ms)
        params = target_params_of(metadata)
        costs = cost_model_of(metadata)
        ticker = market.tickers[bot.symbol]
        entry = ticker.ask if side is PositionSide.LONG else ticker.bid
        sign = Decimal(1) if side is PositionSide.LONG else Decimal(-1)
        stop = entry - sign * params.sl_atr_mult * request.atr
        target = entry + sign * params.tp_atr_mult * request.atr
        tier = market.tier
        limits = config.limits
        if limits.max_notional_per_symbol_usd > tier.risk_limit_value:
            limits = limits.model_copy(update={"max_notional_per_symbol_usd": tier.risk_limit_value})
        decision = assess_entry(
            side=side,
            entry_price=entry,
            stop_price=stop,
            take_profit_price=target,
            atr=request.atr,
            wallet_balance=market.balance_wallet,
            total_equity=market.balance_equity,
            peak_equity=snapshot.peak_equity,
            day_start_equity=snapshot.day_start_equity,
            current_notional=exposure.current_notional,
            bot_open_positions=exposure.bot_open_positions,
            open_positions=exposure.open_positions,
            trades_today=trades_today,
            consecutive_losses=streak,
            bars_since_last_loss=bars_since,
            instrument=instrument,
            limits=limits,
            costs=costs,
            maintenance_margin_rate=tier.maintenance_margin_rate,
            mm_deduction=tier.mm_deduction,
            entry_is_maker=False,
            funding_rate=ticker.funding_rate if limits.max_funding_rate_abs is not None else None,
        )
        if decision.reason is not None or decision.size is None:
            reason = decision.reason if decision.reason is not None else RiskReason.RISK_ERROR
            raise _Reject(reason, {"open_positions": exposure.open_positions}, signal_ok=True)
        size = decision.size
        if metadata.get("label_type") == "rule_only" and bot.mode == "live":
            size = _minimum_size(size, instrument, costs.taker_fee_rate, tier, limits)
        notional = size.qty * max(size.entry_price, size.entry_fill)
        if notional > tier.risk_limit_value:
            raise _Reject(RiskReason.RISK_RISK_LIMIT_TIER, {"notional": str(notional)}, signal_ok=True)
        # ---- 4а
        slip = check_entry_slippage(
            reference=request.reference_price, actual=entry, max_slippage_bps=limits.max_slippage_bps
        )
        if not slip.ok:
            raise _Reject(
                RiskReason.RISK_MAX_SLIPPAGE,
                {"reference": str(request.reference_price), "quote": str(entry)},
                signal_ok=True,
            )
        # ---- 5
        unresolved = await session.scalar(
            select(func.count())
            .select_from(Order)
            .where(Order.account_id == account_id, Order.state.in_(UNRESOLVED_STATES))
        )
        if unresolved:
            raise _Reject(RiskReason.RISK_UNRESOLVED_ORDER, {"orders": int(unresolved)}, signal_ok=True)
        # ---- 6
        if state.last_reconcile_at_ms is None or now - state.last_reconcile_at_ms > self._max_reconcile_age_ms:
            raise _Reject(
                RiskReason.RISK_RECONCILE_STALE, {"last_reconcile_at_ms": state.last_reconcile_at_ms}, signal_ok=True
            )
        if now - snapshot.ts_ms > self._equity_max_age_ms:
            raise _Reject(RiskReason.RISK_EQUITY_STALE, {"snapshot_ts_ms": snapshot.ts_ms}, signal_ok=True)
        return {
            "account_id": account_id,
            "bot_id": bot.id,
            "signal_id": signal.id,
            "symbol": bot.symbol,
            "side": side,
            "qty": size.qty,
            "entry_price": size.entry_price,
            "stop_price": size.stop_price,
            "take_profit_price": size.take_profit_price,
            "leverage": size.leverage,
            "liq_price": size.liq_price,
            "risk_usd": size.risk_usd,
            "loss_per_unit": size.loss_per_unit,
            "risk_config_version": config.version,
        }

    async def _require_account(self, session: AsyncSession, bot: Bot) -> SystemState:
        """Перевірки 0 і 1 (lock, бот `RUNNING`, Emergency Stop, `NORMAL`, `HOST_ID`, підтверджена звірка)."""
        self._check_process_lock()
        if bot.status != "RUNNING":
            raise _Reject(RiskReason.RISK_BOT_NOT_RUNNING, {"bot_status": bot.status})
        state = await session.get(SystemState, self._account_id, populate_existing=True)
        if state is None:
            raise _Reject(RiskReason.RISK_CONFIG, {"problem": "system_state_missing"})
        if state.emergency_run_id is not None:
            raise _Reject(RiskReason.RISK_EMERGENCY_STOP, {"emergency_run_id": str(state.emergency_run_id)})
        if state.risk_status == "HALTED":
            raise _Reject(RiskReason.RISK_HALTED)
        if state.risk_status != "NORMAL":
            raise _Reject(RiskReason.RISK_RESTRICTED, {"risk_status": state.risk_status})
        allowed_host = await session.scalar(
            select(ExchangeAccount.allowed_host_id).where(ExchangeAccount.id == self._account_id)
        )
        if self._host_id is None or allowed_host != self._host_id:
            raise _Reject(RiskReason.RISK_HOST_MISMATCH, {"allowed_host_id": allowed_host, "host_id": self._host_id})
        if not self._stream.entries_confirmed:
            raise _Reject(RiskReason.RISK_RECONCILE_PENDING)
        return state

    async def _decide_manual_with_db(
        self, session: AsyncSession, request: ManualEntryRequest, now: int, market: _Market
    ) -> dict[str, Any]:
        account_id = self._account_id
        bot = await session.get(Bot, request.bot_id, populate_existing=True)
        if bot is None:
            raise _Reject(RiskReason.RISK_BOT_NOT_RUNNING, {"problem": "bot_missing"})
        if bot.account_id != account_id:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "bot_of_other_account"})
        if bot.mode == "live":
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "manual_test_live"})
        state = await self._require_account(session, bot)
        if not self._clock.state(str(account_id)).entries_allowed:
            raise _Reject(RiskReason.RISK_CLOCK)
        instrument = await self._instrument(session, bot.mode, bot.symbol, now, market)
        await self._check_protection(session, market)
        config = await self._risk_config(session)
        snapshot = await self._snapshot(session, now)
        if market.balance_wallet != snapshot.wallet_balance:
            raise _Reject(
                RiskReason.RISK_EQUITY_STALE,
                {
                    "problem": "wallet_moved_since_snapshot",
                    "snapshot_ts_ms": snapshot.ts_ms,
                    "wallet_balance": market.balance_wallet,
                    "snapshot_wallet_balance": snapshot.wallet_balance,
                },
            )
        exposure = await self._exposure(session, bot, market)
        trades_today = await self._trades_today(session, now)
        bar_ms = Timeframe(bot.timeframe).duration_ms
        streak, bars_since = await self._loss_streak(session, bot, at_bar_open_ms=now - now % bar_ms)
        ticker = market.tickers[bot.symbol]
        entry = ticker.ask if request.side is PositionSide.LONG else ticker.bid
        sign = Decimal(1) if request.side is PositionSide.LONG else Decimal(-1)
        stop = entry - sign * entry * request.sl_pct
        if stop <= 0:
            raise _Reject(RiskReason.RISK_STOP_INVALID, {"stop": str(stop)})
        tier = market.tier
        limits = config.limits
        if limits.max_notional_per_symbol_usd > tier.risk_limit_value:
            limits = limits.model_copy(update={"max_notional_per_symbol_usd": tier.risk_limit_value})
        decision = assess_entry(
            side=request.side,
            entry_price=entry,
            stop_price=stop,
            take_profit_price=None,
            atr=Decimal(0),
            wallet_balance=market.balance_wallet,
            total_equity=market.balance_equity,
            peak_equity=snapshot.peak_equity,
            day_start_equity=snapshot.day_start_equity,
            current_notional=exposure.current_notional,
            bot_open_positions=exposure.bot_open_positions,
            open_positions=exposure.open_positions,
            trades_today=trades_today,
            consecutive_losses=streak,
            bars_since_last_loss=bars_since,
            instrument=instrument,
            limits=limits,
            costs=CostModel(),
            maintenance_margin_rate=tier.maintenance_margin_rate,
            mm_deduction=tier.mm_deduction,
            entry_is_maker=False,
            funding_rate=ticker.funding_rate if limits.max_funding_rate_abs is not None else None,
        )
        if decision.reason is not None or decision.size is None:
            reason = decision.reason if decision.reason is not None else RiskReason.RISK_ERROR
            raise _Reject(reason, {"open_positions": exposure.open_positions})
        size = decision.size
        notional = size.qty * max(size.entry_price, size.entry_fill)
        if notional > tier.risk_limit_value:
            raise _Reject(RiskReason.RISK_RISK_LIMIT_TIER, {"notional": str(notional)})
        unresolved = await session.scalar(
            select(func.count())
            .select_from(Order)
            .where(Order.account_id == account_id, Order.state.in_(UNRESOLVED_STATES))
        )
        if unresolved:
            raise _Reject(RiskReason.RISK_UNRESOLVED_ORDER, {"orders": int(unresolved)})
        if state.last_reconcile_at_ms is None or now - state.last_reconcile_at_ms > self._max_reconcile_age_ms:
            raise _Reject(RiskReason.RISK_RECONCILE_STALE, {"last_reconcile_at_ms": state.last_reconcile_at_ms})
        if now - snapshot.ts_ms > self._equity_max_age_ms:
            raise _Reject(RiskReason.RISK_EQUITY_STALE, {"snapshot_ts_ms": snapshot.ts_ms})
        return {
            "account_id": account_id,
            "bot_id": bot.id,
            "signal_id": None,
            "symbol": bot.symbol,
            "side": request.side,
            "qty": size.qty,
            "entry_price": size.entry_price,
            "stop_price": size.stop_price,
            "take_profit_price": None,
            "leverage": size.leverage,
            "liq_price": size.liq_price,
            "risk_usd": size.risk_usd,
            "loss_per_unit": size.loss_per_unit,
            "risk_config_version": config.version,
        }

    def _check_signal(self, signal: Signal, now: int) -> PositionSide:
        if signal.decision != "ENTER" or signal.status not in _ENTERABLE_SIGNAL:
            raise _Reject(
                RiskReason.RISK_SIGNAL_INVALID,
                {"decision": signal.decision, "status": signal.status},
                signal_ok=True,
            )
        if signal.prediction != signal.primary_signal:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "prediction_differs"}, signal_ok=True)
        if signal.computed_at_ms - now > _SIGNAL_FUTURE_TOLERANCE_MS:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "computed_in_future"}, signal_ok=True)
        # ТЗ §5.5: затримка розрахунку від відкриття свічки входу — та сама функція, що в бектесті.
        if entry_is_stale(
            computed_at_ms=signal.computed_at_ms,
            entry_candle_open_time_ms=signal.entry_candle_open_time_ms,
            max_signal_age_ms=self._max_signal_age_ms,
        ):
            delay = signal.computed_at_ms - signal.entry_candle_open_time_ms
            raise _Reject(RiskReason.RISK_SIGNAL_STALE, {"computed_delay_ms": delay}, signal_ok=True)
        # І на момент рішення від відкриття свічки входу минуло не більше: вхід не йде на старій свічці.
        since_open = now - signal.entry_candle_open_time_ms
        if since_open > self._max_signal_age_ms:
            raise _Reject(RiskReason.RISK_SIGNAL_STALE, {"since_entry_open_ms": since_open}, signal_ok=True)
        return PositionSide(signal.primary_signal)

    async def _check_model(self, session: AsyncSession, bot: Bot, signal: Signal) -> Mapping[str, Any]:
        if bot.model_version is None or bot.model_version != signal.model_version:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "model_differs"}, signal_ok=True)
        try:
            # Свіжий рядок (`populate_existing`): після старту бота статус міг змінитися (`RETIRED`), а спробу моделі —
            # стати недійсною (рішення 0077).
            row = await require_model_for_start(session, model_version=bot.model_version, mode=bot.mode)
        except ArtifactError as exc:
            details = {"error": str(exc)[:200]}
            if isinstance(exc, ModelTrialInvalidated):
                details["problem"] = exc.reason
            raise _Reject(RiskReason.RISK_MODEL_STATUS, details, signal_ok=True) from None
        if model_market_mismatch(row, symbol=bot.symbol, timeframe=bot.timeframe) is not None:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "model_market_differs"}, signal_ok=True)
        if signal.feature_schema_hash != row.feature_schema_hash:
            raise _Reject(RiskReason.RISK_SIGNAL_INVALID, {"problem": "feature_schema_differs"}, signal_ok=True)
        metadata: Mapping[str, Any] = row.metadata_json
        if metadata.get("status") != row.status or metadata.get("feature_schema_hash") != row.feature_schema_hash:
            raise _Reject(RiskReason.RISK_MODEL_STATUS, {"problem": "metadata_differs"}, signal_ok=True)
        recipe = metadata.get("recipe")
        columns = recipe.get("feature_columns") if isinstance(recipe, Mapping) else None
        if not isinstance(columns, list):
            raise _Reject(RiskReason.RISK_MODEL_STATUS, {"problem": "no_feature_columns"}, signal_ok=True)
        try:
            assert_runtime(metadata, columns)
        except InferenceBlocked as exc:
            raise _Reject(RiskReason.RISK_MODEL_STATUS, {"error": str(exc)[:200]}, signal_ok=True) from None
        return metadata

    async def _check_gaps(
        self, session: AsyncSession, symbol: str, signal: Signal, metadata: Mapping[str, Any]
    ) -> None:
        # ТЗ §4.2: прогалина у вікні фіч сигналу — лише рядів, які читає модель (T4.9, рішення 0061). Невідомий набір
        # джерел — усі ряди (fail-closed), `entry_gap_windows`.
        windows = entry_gap_windows(metadata, signal.entry_candle_open_time_ms)
        found = await blocking_entry_gap(session, exchange=_EXCHANGE, symbol=symbol, windows=windows)
        if found is not None:
            gap_id, source = found
            raise _Reject(RiskReason.RISK_DATA_GAP, {"data_gap_id": gap_id, "source": source}, signal_ok=True)

    async def _instrument(self, session: AsyncSession, mode: str, symbol: str, now: int, market: _Market) -> Instrument:
        """Правила інструмента з кешу й свіжий інтервал funding з котирування (T2.31, рішення 0073).

        Кеш оновлюється раз на добу, а біржа може змінити інтервал будь-коли, тож 480 хв вимагають обидва джерела."""
        row = await session.get(InstrumentRow, (_EXCHANGE, mode, symbol), populate_existing=True)
        block = entry_block(
            status=None if row is None else row.status,
            updated_at_ms=None if row is None else row.updated_at_ms,
            funding_interval_min=None if row is None else row.funding_interval_min,
            rejected_at_ms=await rules_rejected_at_ms(
                session,
                account_id=self._account_id,
                mode=mode,
                symbol=symbol,
                since_ms=None if row is None else row.updated_at_ms,
            ),
            now_ms_value=now,
        )
        if row is None or (block is not None and block is not InstrumentEntryBlock.FUNDING_INTERVAL):
            raise _Reject(RiskReason.RISK_INSTRUMENT, {"block": None if block is None else str(block)}, signal_ok=True)
        if block is not None:
            raise _funding_interval_reject("cache", row.funding_interval_min)
        quoted = market.tickers[symbol].funding_interval_min
        if not is_supported_funding_interval(quoted):
            raise _funding_interval_reject("ticker", quoted)
        return Instrument(
            symbol=row.symbol,
            tick_size=row.tick_size,
            qty_step=row.qty_step,
            min_qty=row.min_qty,
            min_notional=row.min_notional,
            max_qty=row.max_qty,
            max_leverage=row.max_leverage,
            launch_time_ms=row.launch_time_ms,
            status=row.status,
            funding_interval_min=row.funding_interval_min,
        )

    async def _check_protection(self, session: AsyncSession, market: _Market) -> None:
        unprotected = await session.scalar(
            select(func.count())
            .select_from(PositionRow)
            .where(
                PositionRow.account_id == self._account_id,
                PositionRow.status == "OPEN",
                PositionRow.protection_status == "ENTRY_FILLED_UNPROTECTED",
            )
        )
        if unprotected:
            raise _Reject(RiskReason.RISK_UNPROTECTED, {"unprotected_positions": int(unprotected)}, signal_ok=True)
        if self._protection.degraded(self._account_id):
            raise _Reject(RiskReason.RISK_UNPROTECTED, {"problem": "protection_degraded"}, signal_ok=True)
        orphan = await session.scalar(
            select(func.count())
            .select_from(Order)
            .where(
                Order.account_id == self._account_id,
                Order.reduce_only.is_(False),
                Order.origin != "EXCHANGE",
                Order.filled_qty > 0,
                Order.position_id.is_(None),
            )
        )
        if orphan:
            raise _Reject(RiskReason.RISK_UNPROTECTED, {"filled_entries_without_position": int(orphan)}, signal_ok=True)
        # Біржа — джерело фактів: позиція на символі бота акаунта без SL на біржі — незахищена, хоч би що казала БД.
        bot_symbols = set(
            (
                await session.execute(
                    select(Bot.symbol).where(Bot.account_id == self._account_id, Bot.status != "STOPPED")
                )
            ).scalars()
        )
        naked = sorted(p.symbol for p in market.positions if p.symbol in bot_symbols and p.stop_loss is None)
        if naked:
            raise _Reject(RiskReason.RISK_UNPROTECTED, {"positions_without_sl": naked}, signal_ok=True)

    async def _risk_config(self, session: AsyncSession) -> RiskConfigVersion:
        try:
            return await load_risk_limits(session, self._account_id)
        except RiskConfigMissing:
            raise _Reject(RiskReason.RISK_CONFIG, {"problem": "risk_config_missing"}, signal_ok=True) from None
        except ValueError as exc:
            raise _Reject(RiskReason.RISK_CONFIG, {"error_type": type(exc).__name__}, signal_ok=True) from None

    async def _snapshot(self, session: AsyncSession, now: int) -> EquitySnapshot:
        snapshot = (
            await session.execute(
                select(EquitySnapshot)
                .where(EquitySnapshot.account_id == self._account_id)
                .order_by(EquitySnapshot.ts_ms.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        if snapshot is None:
            raise _Reject(RiskReason.RISK_EQUITY_STALE, {"problem": "no_snapshot"}, signal_ok=True)
        if snapshot.ts_ms < utc_day_start_ms(now):
            # Початок поточної доби ще не зафіксовано: денний ліміт рахувався б від учорашнього якоря.
            raise _Reject(RiskReason.RISK_EQUITY_STALE, {"snapshot_ts_ms": snapshot.ts_ms}, signal_ok=True)
        if snapshot.peak_equity <= 0 or snapshot.day_start_equity <= 0:
            raise _Reject(RiskReason.RISK_EQUITY_STALE, {"problem": "anchors_not_positive"}, signal_ok=True)
        return snapshot

    async def _exposure(self, session: AsyncSession, bot: Bot, market: _Market) -> _Exposure:
        exchange_notional: dict[str, Decimal] = {
            position.symbol: position.qty * position.mark_price for position in market.positions
        }
        db_qty: dict[str, Decimal] = {}
        rows = await session.execute(
            select(PositionRow.symbol, PositionRow.qty).where(
                PositionRow.account_id == self._account_id, PositionRow.status == "OPEN"
            )
        )
        for symbol, qty in rows:
            db_qty[symbol] = db_qty.get(symbol, Decimal(0)) + qty
        entries = await session.execute(
            select(Order.symbol, Order.qty, Order.filled_qty, Order.state).where(*self._entry_conditions())
        )
        for symbol, qty, filled, order_state in entries:
            # Ордер у дорозі може виконатися повністю; виконаний вхід без позиції — щонайменше виконана частина.
            amount = qty if order_state in IN_FLIGHT_ENTRY_STATES else filled
            db_qty[symbol] = db_qty.get(symbol, Decimal(0)) + amount
        symbols = set(exchange_notional) | {symbol for symbol, qty in db_qty.items() if qty > 0}
        prices = {symbol: ticker.mark for symbol, ticker in market.tickers.items()}
        unpriced = sorted(symbol for symbol in db_qty if symbol not in prices)
        if unpriced:
            # БД змінилася між читанням символів і рішенням: номінал невідомий — входу немає.
            raise ValueError(f"немає котирування для символів БД: {unpriced}")
        current = Decimal(0)
        for symbol in symbols:
            from_db = db_qty.get(symbol, Decimal(0)) * prices[symbol] if symbol in db_qty else Decimal(0)
            current += max(exchange_notional.get(symbol, Decimal(0)), from_db)
        return _Exposure(
            open_positions=len(symbols),
            bot_open_positions=1 if bot.symbol in symbols else 0,
            current_notional=current,
        )

    async def _trades_today(self, session: AsyncSession, now: int) -> int:
        count = await session.scalar(
            select(func.count(func.distinct(Fill.order_id)))
            .select_from(Fill)
            .join(Order, Order.id == Fill.order_id)
            .where(
                Fill.account_id == self._account_id,
                Order.reduce_only.is_(False),
                Fill.ts_ms >= utc_day_start_ms(now),
            )
        )
        return int(count or 0)

    async def _loss_streak(self, session: AsyncSession, bot: Bot, *, at_bar_open_ms: int) -> tuple[int, int]:
        """Серія збитків і бари від бару виходу останнього збитку — `loss_streak`, як монітор лімітів (T4.2)."""
        rows = await session.execute(
            select(PositionRow.realized_pnl, PositionRow.closed_at_ms, PositionRow.status)
            .where(PositionRow.bot_id == bot.id, PositionRow.status.in_(_CLOSED_POSITION))
            .order_by(PositionRow.closed_at_ms, PositionRow.id)
        )
        closed: list[tuple[Decimal, int, bool]] = []
        for pnl, closed_at, status in rows:
            if pnl is None or closed_at is None:
                raise ValueError("закрита позиція бота без PnL або часу закриття")
            # `CLOSED_EXTERNALLY` — завжди збиток (рішення власника 2026-11-25, `loss_streak`).
            closed.append((pnl, closed_at, status == "CLOSED_EXTERNALLY"))
        streak = loss_streak(closed, bar_ms=Timeframe(bot.timeframe).duration_ms, at_bar_open_ms=at_bar_open_ms)
        return streak.consecutive_losses, streak.bars_since_last_loss

    # ------------------------------------------------------------------ журнал

    async def _record_rejection(self, request: EntryRequest | ManualEntryRequest, reject: _Reject) -> None:
        details = {key: _jsonable(value) for key, value in reject.details.items()}
        _LOG.warning(
            "risk_gate_rejected",
            account_id=str(self._account_id),
            bot_id=str(request.bot_id),
            signal_id=str(request.signal_id),
            reason=str(reject.reason),
            **{f"detail_{key}": value for key, value in details.items()},
        )
        signal_id = request.signal_id if reject.signal_ok else None
        try:
            async with self._sessions() as session, session.begin():
                bot_ok = await session.scalar(
                    select(Bot.id).where(Bot.id == request.bot_id, Bot.account_id == self._account_id)
                )
                bot_id = request.bot_id if bot_ok is not None else None
                await session.execute(
                    insert(RiskEvent).values(
                        account_id=self._account_id,
                        bot_id=bot_id,
                        signal_id=signal_id if bot_id is not None else None,
                        kind="REJECT",
                        reason_code=str(reject.reason),
                        details=details,
                        ts_ms=now_ms(),
                    )
                )
                if bot_id is not None:
                    await session.execute(
                        insert(DecisionLog).values(
                            bot_id=bot_id,
                            signal_id=signal_id,
                            stage="RISK",
                            decision="REJECT",
                            reason_code=str(reject.reason),
                            details=details,
                            ts_ms=now_ms(),
                        )
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — журнал не відбувся, але входу однаково немає
            _LOG.critical(
                "risk_gate_rejection_not_recorded",
                account_id=str(self._account_id),
                bot_id=str(request.bot_id),
                reason=str(reject.reason),
                error_type=type(exc).__name__,
            )


@dataclass(frozen=True, slots=True)
class _Exposure:
    open_positions: int
    bot_open_positions: int
    current_notional: Decimal


def _minimum_size(
    size: PositionSize, instrument: Instrument, taker_fee_rate: Decimal, tier: RiskLimitTier, limits: RiskLimits
) -> PositionSize:
    """`rule_only` у Live — найменший легальний лот (ТЗ §5А.11 п. 4), якщо він не більший за дозволений розмір."""
    lot_price = min(size.entry_price, size.entry_fill)
    minimum = minimum_legal_qty(instrument, lot_price)
    if minimum is None or minimum > size.qty:
        raise _Reject(RiskReason.RISK_BELOW_MIN_QTY, {"problem": "rule_only_minimum"}, signal_ok=True)
    if minimum == size.qty:
        return size
    liq = isolated_liq_price(
        side=size.side,
        entry=size.entry_fill,
        qty=minimum,
        leverage=size.leverage,
        maintenance_margin_rate=tier.maintenance_margin_rate,
        mm_deduction=tier.mm_deduction,
        taker_fee_rate=taker_fee_rate,
    )
    required = limits.min_liq_distance_sl_multiple * abs(size.entry_fill - size.stop_fill)
    distance = size.entry_fill - liq if size.side is PositionSide.LONG else liq - size.entry_fill
    if distance < required:
        raise _Reject(RiskReason.RISK_LIQ_DISTANCE, {"problem": "rule_only_minimum"}, signal_ok=True)
    return size.model_copy(update={"qty": minimum, "liq_price": liq})


def _issue_permit(fields: dict[str, Any], release: Callable[[], None]) -> EntryPermit:
    """Єдиний виклик `issue_entry_permit` у процесі (статичний тест: лише цей файл)."""
    return issue_entry_permit(**fields, decided_at_ms=now_ms(), release=release)


def _jsonable(value: object) -> object:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, Sequence):
        return [_jsonable(item) for item in value]
    return str(value)
