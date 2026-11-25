"""Стартова звірка акаунта (ТЗ §11.1, §11.4, §6.4; T4.4). Документ блоку — `docs/architecture/b1-trading-loop.md`,
розділ 6.3 «Старт процесу».

Одна процедура на акаунт торгового процесу, після `bot_status.mark_process_start` (боти → `STARTING`) і після
підключення приватного потоку (`AccountStream.connected_at_ms`). Кроки:

0. **Допуск акаунта** — `account_trading_block(...) is None` (ключ перевірено цим процесом, саме ключ із `.env`,
   `HOST_ID` = `allowed_host_id`, T3.6). Інакше — нічого не робиться, боти лишаються `STARTING`. Потік не
   підключений — так само (звірка має стартувати не раніше `connected_at_ms`).
2. **Квитки** `ClockGuard.begin_reconcile(str(account_id))` і `AccountStream.begin_reconcile()` — до **першого**
   запиту до біржі (тобто й до кроку 1): тригер чи стрибок годинника під час будь-якого кроку не загубиться.
1. **Конфігурація акаунта** — `verify_account_config(symbols)` (символи ботів не `STOPPED` і `OPEN`-позицій).
   **Будь-який** виняток (`AdapterConfigError`, а на Demo й збій проби, рішення 0033) — CRITICAL і далі не йдемо:
   боти акаунта не стартують.
3. **Відкриті ордери** (`fetch_open_orders`, `RECONCILE`), класифікація за `client_order_id_origin`:
   - наш формат і наш `HOST_ID`, у БД немає → `ORPHAN` (`import_orphan_order`, подія `REST`, `bot_id` — активний бот
     символу або `None`, рішення 0039), CRITICAL `orphan_order_imported`; його fills — крок 5;
   - наш, але в БД ордер у `CREATED`/`REJECTED` (біржа має ордер, якого «не було») чи термінальний
     (`FILLED`/`CANCELED`/`EXPIRED`) — CRITICAL, аномалія;
   - чужий `HOST_ID` або `BOT_PREFIX_MALFORMED` → усі боти акаунта (крім `STOPPED`) `PAUSED` (`FOREIGN_HOST_ORDERS`),
     CRITICAL `foreign_host_orders`; ордер не чіпається;
   - без префікса `tb` (ручний) → не чіпається, сповіщення (`warning`); умовні TP/SL позиції біржі (без id,
     `stop_order_type`) — не сироти й не ручні;
   - статус `UNKNOWN` (ордер бота) — CRITICAL, аномалія.
4. **Невизначені ордери попереднього процесу** (`created_at_ms < process_started_at_ms`; ордери цього процесу —
   справа їхнього власника, `submission`/PPM): `CREATED`-входи → `NOT_SENT` (`submit_order` без допуску: допуск
   попереднього процесу не пережив рестарт, рішення 0036); `CREATED`-виходи не чіпаються (рішення PPM, лог `warning`);
   `SUBMITTING`/`SUBMISSION_UNKNOWN` → `resolve_unknown(process_restarted=True)` (паралельно — кожен ордер
   незалежний), `Resolution.retry` виконує звірка (`create_order` + `submit_order`, `PROTECTION`). Ескалація —
   аномалія (CRITICAL і бот `ERROR` уже зробив `submission`); `seen_then_missing`/`intent_mismatch` — runbook.
5. **Fills** (`backfill_fills`, `REST`): від останнього fill акаунта, записаного **до старту процесу**
   (`fills.created_at_ms < process_started_at_ms`; fill, записаний уже потоком цього процесу, не зсуває вікно повз
   простій), мінус `FILL_BACKFILL_OVERLAP_MS`; без fills — `FIRST_BACKFILL_LOOKBACK_MS`. Новий fill → PPM символу
   (`ProtectionHooks.fill_recorded`). Fill `UNKNOWN_ORDER` (наш `clientOrderId`, ордера в БД немає) →
   `fetch_order_by_client_id` → імпорт `ORPHAN` → повторне дозавантаження символу від найранішого з (створення
   сироти, fill) з перекриттям; до `ORPHAN_BACKFILL_ROUNDS` раундів, далі — аномалія. Fill чужого `HOST_ID` — пауза
   `FOREIGN_HOST_ORDERS`; ручного ордера з власним id — сповіщення (його позицію звіряє крок 6). Fill, що не
   записався (`FillIngestError`), чи fill, що суперечить стану ордера (ордер, знайдений після `REJECTED`, — лише
   через fills), — аномалія, але не обрив звірки.
6. **Позиції** (ТЗ §11.4) — після кроків 4–5. Спершу входи з fills без позиції (`positions.unlinked_entries`) отримують
   позицію (`apply_fill`, як у PPM; сирота без бота — CRITICAL, її експозиція далі невідома), потім `fetch_positions`
   (`RECONCILE`) звіряється з `OPEN`-позиціями БД:
   - на біржі немає → дозавантаження fills символу від відкриття позиції; fills закрили — `CLOSED` (спрацював SL/TP,
     вихід; розворот при порожній біржі — аномалія); ні — пауза `EXECUTIONS_LAG_MS` (журнал виконань Bybit відстає від
     угоди), ще раз; ні — **свіже** читання позиції символу (знімок міг застаріти): є — звіряти, як нижче; частина
     fills не записалась — лишити `OPEN` (аномалія); інакше — `CLOSED_EXTERNALLY` з PnL із завантажених fills
     (`positions.close_externally`; fill виходу, записаний потоком щойно, закриває позицію fills), CRITICAL; після
     закриття — `check_symbol` (PPM знімає «захист погіршений» порожнього символу);
   - у БД немає (і входу без позиції символу немає) → свіже читання символу (зникла — нічого); є — невідома позиція,
     не усиновлюється: активний бот символу — `PAUSED` (`UNKNOWN_POSITION`), CRITICAL; без активного бота — CRITICAL
     (бот символу є) чи `warning` (символ без ботів — ручна торгівля);
   - інша сторона → CRITICAL, PPM, звірка невдала;
   - інший розмір → дозавантаження fills символу й перерахунок; лишився — CRITICAL, PPM (перевірка SL), звірка
     невдала (`positions.qty` лише з fills, рішення 0039);
   - немає SL на біржі → PPM негайно (`check_symbol`), звірка невдала (ТЗ §11.1 п. 4: SL до виходу зі `STARTING`);
     SL є, а в БД захист не підтверджено → PPM підтверджує;
   - `OPEN`-позиція `STOPPED`-бота → CRITICAL; активний бот символу — `UNKNOWN_POSITION`, без нього бот → `ERROR`
     (бот з'явився між перевіркою й записом — аномалія).
   Без PPM (`protection=None`) «PPM негайно» нікому — CRITICAL `startup_protection_not_connected` раз на прохід.
7. **Плече** позицій, що збіглися стороною (бот у будь-якому статусі — зниження лише зменшує ризик): плече угоди —
   найменше `details.leverage` записів `decision_log` `RISK`/`APPROVE` її входів. Біржа вище — `set_leverage` до
   плеча угоди; не вдалося (будь-який `ExchangeError`) — CRITICAL, активний бот `PAUSED` (`LEVERAGE_MISMATCH`). Нижче —
   не чіпати (підняти = більший ризик), лог. Плеча угоди немає (сирота) — `warning`. Причину `LEVERAGE_MISMATCH` бота
   в `STARTING` знімає успішне виправлення (рішення 0039).
8. **Незавершені сигнали** `NEW`/`EXECUTING` (ТЗ §6.3): вхідний ордер у термінальному стані з виконанням → `DONE`;
   без виконання (`REJECTED`/`EXPIRED`/`CANCELED`) → `EXPIRED_UNEXECUTED` + `decision_log`; активний ордер — за його
   станом; ордера немає: stale (ТЗ §5.5) → `EXPIRED_UNEXECUTED` + `decision_log`, свіжий — циклу бота (T5.2).
9. **Підтвердження** — лише без аномалій: `ClockGuard.check_drift()`, `ClockGuard.confirm_reconciled(ticket)`,
   `AccountStream.confirm_reconciled(token)` (покоління не змінилось, потік підключений); підтверджено —
   `system_state.last_reconcile_at_ms` (лише вперед).
10. **Вихід зі `STARTING`** (Б1 §4): звірку підтверджено, `ClockGuard.state(account).entries_allowed`, у бота немає
   `SUBMITTING`/`SUBMISSION_UNKNOWN` → `bot_status.resume_from_reconcile` (без причин — `RUNNING`, з причинами —
   `PAUSED`). Догрузка свічок (ТЗ §11.1 п. 5) — цикл бота (T5.2).

**Результат** — `StartupReport`: `blocked` (кроки 0–1 не пройдено — боти не стартують), `anomalies` (звірку не
підтверджено — боти лишаються `STARTING`), `failure` — виняток посеред звірки: **передбачений** (`ExchangeError`,
`OrderConflict`, `BotStatusConflict`, таймаут, `40P01`/`40001`/`55P03`) — боти лишаються `STARTING`, викликач
повторює; **непередбачений** (будь-який інший, зокрема `InvariantViolation`) — CRITICAL і боти акаунта `ERROR`
(Б1 §6.3). Кожен крок ідемпотентний: повторна звірка нічого не дублює (`client_order_id UNIQUE`, `exec_id UNIQUE`,
OCC позицій і статусів).

Мережевий виклик ніколи не йде у відкритій транзакції. Статуси ботів — окремими транзакціями (модуль статусів);
`system_state` — окремою транзакцією лише з `last_reconcile_at_ms` (не `risk_status`), без `bots` (Б1 §8). Позиції —
у порядку блокувань PPM (`positions` `FOR UPDATE` → `orders`), з `version + 1`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection
from dataclasses import dataclass
from enum import StrEnum
from typing import ClassVar, Final, Protocol

from sqlalchemy import and_, func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.config import Settings
from app.core.logging import get_logger
from app.data.time_sync import ReconcileTicket
from app.exchange.accounts import TradingBlock, account_trading_block
from app.exchange.adapter import ExchangeAdapter
from app.exchange.models import ExchangeAccount
from app.exchange.rate_limit import RequestPriority
from app.reconcile.common import (
    EXECUTIONS_LAG_MS,
    ORPHAN_BACKFILL_ROUNDS,
    AccountReconcile,
    Anomaly,
    PassState,
    ReconcileClock,
    ReconcileProtection,
    ReconcileStream,
    expected_failure,
)
from app.reconcile.stream import FILL_BACKFILL_OVERLAP_MS, FIRST_BACKFILL_LOOKBACK_MS, ReconcileToken
from app.risk.costs import DEFAULT_MAX_SIGNAL_AGE_MS, entry_is_stale
from app.trading.models import ORDER_TERMINAL_STATES, Bot, DecisionLog, Fill, Order, Signal
from app.trading.order_state import OrderRef, create_order
from app.trading.submission import (
    Resolution,
    ResolutionOutcome,
    Sleep,
    SubmitOutcome,
    resolve_unknown,
    submit_order,
)

__all__ = [
    "EXECUTIONS_LAG_MS",
    "ORPHAN_BACKFILL_ROUNDS",
    "AccountConfigCheck",
    "Anomaly",
    "ReconcileClock",
    "ReconcileStream",
    "StartupBlock",
    "StartupFailure",
    "StartupProtection",
    "StartupReconcile",
    "StartupReport",
]

_LOG = get_logger(__name__)

_SIGNAL_OPEN: Final = ("NEW", "EXECUTING")
_UNRESOLVED: Final = ("SUBMITTING", "SUBMISSION_UNKNOWN")

# PPM акаунта для звірки (назва T4.4; тип — спільний зі звіркою періодичною).
StartupProtection = ReconcileProtection


class AccountConfigCheck(Protocol):
    """Перевірка налаштувань акаунта біржі (`BybitAdapter.verify_account_config`, T3.6): UTA 2.0, isolated, one-way."""

    async def verify_account_config(self, symbols: Collection[str]) -> None: ...


class StartupBlock(StrEnum):
    """Чому стартова звірка не пішла далі допуску й конфігурації: боти акаунта не стартують."""

    TRADING_BLOCKED = "TRADING_BLOCKED"  # `account_trading_block` не `None` (T3.6)
    STREAM_NOT_CONNECTED = "STREAM_NOT_CONNECTED"  # звірка не раніше `connected_at_ms`
    ACCOUNT_CONFIG = "ACCOUNT_CONFIG"  # `verify_account_config` кинув виняток


class StartupFailure(StrEnum):
    """Звірка обірвалась винятком (Б1 §6.3, останній пункт «Періодична»)."""

    EXPECTED = "EXPECTED"  # біржа, гонка OCC, таймаут, `40P01`: боти лишаються `STARTING`, викликач повторює
    UNEXPECTED = "UNEXPECTED"  # будь-що інше: CRITICAL і боти акаунта `ERROR`


@dataclass(frozen=True, slots=True)
class StartupReport:
    """Підсумок стартової звірки. `ok` — звірку пройдено без аномалій і збоїв; `confirmed` — ще й покоління
    підтверджено (крок 9); `resumed` — боти, що вийшли зі `STARTING` (крок 10)."""

    account_id: uuid.UUID
    blocked: StartupBlock | None = None
    trading_block: TradingBlock | None = None
    clock_ticket: ReconcileTicket | None = None
    stream_token: ReconcileToken | None = None
    orphans: tuple[str, ...] = ()  # `clientOrderId` імпортованих сирот
    foreign_orders: tuple[str, ...] = ()  # `clientOrderId` ордерів / fills іншого комп'ютера
    manual_orders: tuple[str, ...] = ()  # id біржі ручних ордерів і ордерів ручних fills
    not_sent: tuple[uuid.UUID, ...] = ()  # `CREATED`-входи, закриті `NOT_SENT`
    resolutions: tuple[Resolution, ...] = ()
    known_orders: tuple[uuid.UUID, ...] = ()  # відомі ордери, чий стан звірка змінила (крок 3, T4.5)
    anomalies: tuple[Anomaly, ...] = ()
    failure: StartupFailure | None = None
    error_type: str | None = None
    errored_bots: tuple[uuid.UUID, ...] = ()  # боти, переведені в `ERROR` (непередбачений збій)
    unknown_positions: tuple[str, ...] = ()  # символи позицій біржі, яких немає в БД
    closed_positions: tuple[uuid.UUID, ...] = ()  # позиції, яких біржа не бачить, закриті fills
    closed_externally: tuple[uuid.UUID, ...] = ()  # позиції, закриті як `CLOSED_EXTERNALLY`
    stopped_bot_positions: tuple[uuid.UUID, ...] = ()  # `OPEN`-позиції `STOPPED`-ботів
    protection_checks: tuple[str, ...] = ()  # символи, передані PPM (`check_symbol`)
    leverage_lowered: tuple[str, ...] = ()
    leverage_mismatch: tuple[str, ...] = ()
    done_signals: tuple[uuid.UUID, ...] = ()
    expired_signals: tuple[uuid.UUID, ...] = ()
    confirmed: bool = False
    resumed: tuple[uuid.UUID, ...] = ()

    @property
    def ok(self) -> bool:
        return self.blocked is None and self.failure is None and not self.anomalies


class StartupReconcile(AccountReconcile):
    """Стартова звірка одного акаунта. Див. docstring модуля; спільні кроки — `reconcile/common.AccountReconcile`.

    `adapter` — адаптер **цього** акаунта (`credentials_for(settings, mode)` його режиму, рішення 0032);
    `account_check` — той самий `BybitAdapter` (метод не входить у `ExchangeAdapter`). `process_started_at_ms` — час
    старту процесу, той самий, що `checked_since_ms` перевірки ключів (T3.6): fills, записані раніше, — попередній
    процес.
    """

    _kind: ClassVar[str] = "startup"

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        adapter: ExchangeAdapter,
        *,
        account_id: uuid.UUID,
        settings: Settings,
        account_check: AccountConfigCheck,
        clock: ReconcileClock,
        stream: ReconcileStream,
        process_started_at_ms: int,
        protection: ReconcileProtection | None = None,
        sleeper: Sleep | None = None,
    ) -> None:
        super().__init__(
            sessions,
            adapter,
            account_id=account_id,
            settings=settings,
            clock=clock,
            stream=stream,
            protection=protection,
            sleeper=sleeper,
        )
        if type(process_started_at_ms) is not int or process_started_at_ms < 0:
            raise ValueError("process_started_at_ms має бути int мс ≥ 0")
        self._account_check = account_check
        self._process_started_at_ms = process_started_at_ms

    async def run(self) -> StartupReport:
        """Кроки 0–10. Виняток посеред звірки не летить далі (крім скасування): передбачений — боти лишаються
        `STARTING` (`failure = EXPECTED`, повтор за викликачем), непередбачений — CRITICAL і боти акаунта `ERROR`."""
        log = {"account_id": str(self._account_id)}
        try:
            return await self._run()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — класифікація збою звірки (Б1 §6.3): переведення в безпечний стан
            if expected_failure(exc):
                _LOG.warning(
                    "startup_reconcile_failed",
                    error_type=type(exc).__name__,
                    error=str(exc)[:200],
                    hint="боти лишаються STARTING (нові входи заблоковано, захист працює); звірку буде повторено",
                    **log,
                )
                return StartupReport(self._account_id, failure=StartupFailure.EXPECTED, error_type=type(exc).__name__)
            _LOG.critical(
                "startup_reconcile_crashed",
                error_type=type(exc).__name__,
                error=str(exc)[:200],
                hint="непередбачений збій звірки: боти акаунта ERROR, вихід — вручну після аналізу",
                **log,
            )
            errored = await self._bots_to_error()
            return StartupReport(
                self._account_id,
                failure=StartupFailure.UNEXPECTED,
                error_type=type(exc).__name__,
                errored_bots=errored,
            )

    async def _run(self) -> StartupReport:
        log = {"account_id": str(self._account_id)}
        # --- крок 0: допуск акаунта (без мережі) ---
        async with self._sessions() as session:
            block = await account_trading_block(
                session, self._account_id, settings=self._settings, checked_since_ms=self._process_started_at_ms
            )
            account = (
                await session.execute(select(ExchangeAccount).where(ExchangeAccount.id == self._account_id))
            ).scalar_one_or_none()
        if block is not None or account is None or self._settings.host_id is None:
            _LOG.critical("startup_reconcile_blocked", reason=StartupBlock.TRADING_BLOCKED, trading_block=block, **log)
            return StartupReport(self._account_id, blocked=StartupBlock.TRADING_BLOCKED, trading_block=block)
        if self._stream.connected_at_ms is None:
            _LOG.warning("startup_reconcile_blocked", reason=StartupBlock.STREAM_NOT_CONNECTED, **log)
            return StartupReport(self._account_id, blocked=StartupBlock.STREAM_NOT_CONNECTED)
        run = PassState(host_id=self._settings.host_id, mode=account.mode)

        # --- крок 2: квитки — до першого запиту до біржі ---
        clock_ticket = self._clock.begin_reconcile(str(self._account_id))
        stream_token = self._stream.begin_reconcile()
        _LOG.info("startup_reconcile_started", generation=stream_token.generation, **log)

        # --- крок 1: конфігурація акаунта ---
        symbols = await self._account_symbols()
        try:
            await self._account_check.verify_account_config(symbols)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — будь-який виняток: боти акаунта не стартують (рішення 0033)
            _LOG.critical(
                "account_config_invalid",
                symbols=symbols,
                error_type=type(exc).__name__,
                error=str(exc),
                hint="боти акаунта не стартують; виправте налаштування акаунта біржі (UTA 2.0, isolated, one-way)",
                **log,
            )
            return StartupReport(
                self._account_id,
                blocked=StartupBlock.ACCOUNT_CONFIG,
                clock_ticket=clock_ticket,
                stream_token=stream_token,
            )

        # --- крок 3: відкриті ордери й стан відомих ордерів ---
        await self._open_orders(run, bot_symbols=set(symbols))

        # --- крок 4: невизначені й невідправлені ордери ---
        await self._close_created_entries(run)
        await self._resolve_unknown(run)

        # --- крок 5: fills ---
        await self._backfill(run)
        await self._pause_for_foreign(run)

        # --- крок 6: позиції (після розв'язання ордерів і дозавантаження fills) ---
        await self._positions(run)
        # --- крок 7: плече ---
        await self._leverage(run)
        # --- крок 8: незавершені сигнали ---
        await self._signals(run)

        def report(*, confirmed: bool = False, resumed: tuple[uuid.UUID, ...] = ()) -> StartupReport:
            return StartupReport(
                self._account_id,
                clock_ticket=clock_ticket,
                stream_token=stream_token,
                orphans=tuple(run.orphans),
                foreign_orders=tuple(run.foreign),
                manual_orders=tuple(run.manual),
                not_sent=tuple(run.not_sent),
                resolutions=tuple(run.resolutions),
                known_orders=tuple(run.known_orders),
                anomalies=tuple(run.anomalies),
                unknown_positions=tuple(run.unknown_positions),
                closed_positions=tuple(run.closed),
                closed_externally=tuple(run.closed_externally),
                stopped_bot_positions=tuple(run.stopped_bot_positions),
                protection_checks=tuple(run.checks),
                leverage_lowered=tuple(run.leverage_lowered),
                leverage_mismatch=tuple(run.leverage_mismatch),
                done_signals=tuple(run.done_signals),
                expired_signals=tuple(run.expired_signals),
                confirmed=confirmed,
                resumed=resumed,
            )

        summary = {
            "orphans": len(run.orphans),
            "foreign_orders": len(run.foreign),
            "manual_orders": len(run.manual),
            "not_sent": len(run.not_sent),
            "resolutions": len(run.resolutions),
            "unknown_positions": list(run.unknown_positions),
            "closed_externally": len(run.closed_externally),
            "leverage_mismatch": list(run.leverage_mismatch),
            "expired_signals": len(run.expired_signals),
        }
        if run.anomalies:
            # Боти лишаються `STARTING`: входи заблоковані, захист працює; кожна аномалія вже CRITICAL у лозі.
            _LOG.critical(
                "startup_reconcile_not_confirmed",
                anomalies=[str(item) for item in run.anomalies],
                hint="боти лишаються STARTING до успішної звірки; причини — у попередніх CRITICAL цього акаунта",
                **summary,
                **log,
            )
            return report()

        # --- крок 9: годинник і підтвердження покоління ---
        await self._clock.check_drift()
        self._clock.confirm_reconciled(clock_ticket)
        if not self._stream.confirm_reconciled(stream_token):
            # Покоління змінилось (тригер, розрив потоку) під час звірки: потрібна нова звірка.
            _LOG.warning("startup_reconcile_generation_changed", generation=stream_token.generation, **log)
            return report()
        if not await self._record_reconcile_time():
            run.anomaly(Anomaly.NO_SYSTEM_STATE)
            return report(confirmed=True)

        # --- крок 10: вихід зі `STARTING` ---
        resumed = await self._resume(("STARTING",))
        _LOG.info("startup_reconcile_done", resumed=[str(bot_id) for bot_id in resumed], **summary, **log)
        return report(confirmed=True, resumed=resumed)

    # --- крок 4 ---

    async def _close_created_entries(self, run: PassState) -> None:
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(Order.id, Order.client_order_id, Order.state, Order.version, Order.reduce_only, Order.symbol)
                    # Лише наміри попереднього процесу: `CREATED` цього процесу відправляє його власник (цикл, PPM).
                    .where(
                        Order.account_id == self._account_id,
                        Order.state == "CREATED",
                        Order.created_at_ms < self._process_started_at_ms,
                    )
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        for row in rows:
            log = {"account_id": str(self._account_id), "order_id": str(row.id), "symbol": row.symbol}
            if row.reduce_only:
                # Вихід без допуску: рішення звірки (крок 6) або PPM, не автоматична відправка намірів попереднього
                # процесу.
                _LOG.warning("startup_created_exit_left", client_order_id=row.client_order_id, **log)
                continue
            ref = OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)
            result = await submit_order(
                self._sessions,
                self._adapter,
                ref,
                priority=RequestPriority.RECONCILE,
                policy=self._policy,
                sleeper=self._sleeper,
                host_id=run.host_id,
                permit=None,
                reconcile=self._stream.trigger,
            )
            if result.outcome is SubmitOutcome.NOT_SENT:
                run.not_sent.append(row.id)
                _LOG.warning("startup_created_entry_not_sent", client_order_id=row.client_order_id, **log)
            elif result.outcome is not SubmitOutcome.ALREADY_RESOLVED:
                # Без допуску `begin_submission` вхід не відправляє (рішення 0036): інший результат — дефект.
                _LOG.critical(
                    "startup_created_entry_not_closed",
                    client_order_id=row.client_order_id,
                    outcome=result.outcome,
                    **log,
                )
                run.anomaly(Anomaly.CREATED_ENTRY_NOT_CLOSED)

    async def _resolve_unknown(self, run: PassState) -> None:
        async with self._sessions() as session:
            order_ids = (
                await session.scalars(
                    select(Order.id)
                    # `process_restarted=True` — лише для ордерів попереднього процесу (контракт `resolve_unknown`):
                    # живу відправку цього процесу (PPM стартує до звірки) розв'язує `submission` сам, інакше —
                    # другий вихід.
                    .where(
                        Order.account_id == self._account_id,
                        Order.state.in_(_UNRESOLVED),
                        Order.created_at_ms < self._process_started_at_ms,
                    )
                    .order_by(Order.created_at_ms, Order.id)
                )
            ).all()
        if not order_ids:
            return
        # Кожен ордер незалежний; розв'язання одного (до `unknown_escalation_s`) не затримує інших.
        results = await asyncio.gather(
            *(self._resolve_one(run, order_id) for order_id in order_ids), return_exceptions=True
        )
        errors = [item for item in results if isinstance(item, BaseException)]
        for error in errors:
            if isinstance(error, asyncio.CancelledError):
                raise error
        if errors:
            # CRITICAL і бот `ERROR` уже зробив `resolve_unknown`/`submit_order`; непередбачений збій — далі.
            raise errors[0]

    async def _resolve_one(self, run: PassState, order_id: uuid.UUID) -> None:
        resolution = await resolve_unknown(
            self._sessions,
            self._adapter,
            order_id,
            policy=self._policy,
            sleeper=self._sleeper,
            priority=RequestPriority.RECONCILE,
            process_restarted=True,
        )
        run.resolutions.append(resolution)
        log = {"account_id": str(self._account_id), "order_id": str(order_id), "outcome": resolution.outcome}
        if resolution.outcome is ResolutionOutcome.ESCALATED:
            # `seen_then_missing` / `intent_mismatch` / біржа недоступна: рішення людини (runbook), бот уже `ERROR`.
            _LOG.critical("startup_resolution_escalated", **log)
            run.anomaly(Anomaly.RESOLUTION_ESCALATED)
        if resolution.retry is None:
            return
        retry = resolution.retry
        async with self._sessions() as session:
            ref = await create_order(session, retry, host_id=run.host_id)
            await session.commit()
        _LOG.warning("startup_exit_retried", retry_order_id=str(ref.id), symbol=retry.symbol, **log)
        result = await submit_order(
            self._sessions,
            self._adapter,
            ref,
            priority=RequestPriority.PROTECTION,
            policy=self._policy,
            sleeper=self._sleeper,
            host_id=run.host_id,
            reconcile=self._stream.trigger,
        )
        if result.outcome is SubmitOutcome.ESCALATED:
            _LOG.critical("startup_exit_retry_escalated", retry_order_id=str(result.order.id), **log)
            run.anomaly(Anomaly.EXIT_RETRY_ESCALATED)

    # --- крок 5 ---

    async def _backfill(self, run: PassState) -> None:
        async with self._sessions() as session:
            horizon = (
                await session.execute(
                    select(func.max(Fill.ts_ms)).where(
                        Fill.account_id == self._account_id, Fill.created_at_ms < self._process_started_at_ms
                    )
                )
            ).scalar_one_or_none()
        if horizon is None:
            horizon = now_ms() - FIRST_BACKFILL_LOOKBACK_MS
        await self._backfill_from(run, start_ms=max(0, horizon - FILL_BACKFILL_OVERLAP_MS), symbol=None)

    # --- крок 8 ---

    async def _signals(self, run: PassState) -> None:
        """Сигнали `NEW`/`EXECUTING` ботів акаунта після рестарту (ТЗ §6.3, «Відновлення після падіння»)."""
        async with self._sessions() as session:
            rows = (
                await session.execute(
                    select(
                        Signal.id,
                        Signal.bot_id,
                        Signal.computed_at_ms,
                        Signal.entry_candle_open_time_ms,
                        Order.id.label("order_id"),
                        Order.state,
                        Order.filled_qty,
                    )
                    .join(Bot, Bot.id == Signal.bot_id)
                    .outerjoin(Order, and_(Order.signal_id == Signal.id, Order.reduce_only.is_(False)))
                    .where(Bot.account_id == self._account_id, Signal.status.in_(_SIGNAL_OPEN))
                    .order_by(Signal.entry_candle_open_time_ms, Signal.id)
                )
            ).all()
        now = now_ms()
        for row in rows:
            if row.order_id is not None:
                if row.state not in ORDER_TERMINAL_STATES:
                    continue  # ордер ще живий: сигнал іде за його станом
                if row.filled_qty > 0:
                    await self._close_signal(run, row.id, row.bot_id, status="DONE", order_id=row.order_id)
                else:
                    await self._close_signal(
                        run,
                        row.id,
                        row.bot_id,
                        status="EXPIRED_UNEXECUTED",
                        order_id=row.order_id,
                        stage="ORDER",
                        reason_code=f"STARTUP_ORDER_{row.state}",
                        details={"order_state": row.state},
                    )
                continue
            stale = (
                entry_is_stale(
                    computed_at_ms=row.computed_at_ms,
                    entry_candle_open_time_ms=row.entry_candle_open_time_ms,
                    max_signal_age_ms=DEFAULT_MAX_SIGNAL_AGE_MS,
                )
                or now - row.entry_candle_open_time_ms > DEFAULT_MAX_SIGNAL_AGE_MS
            )
            if not stale:
                continue  # свіжий сигнал без ордера — рішення циклу бота (T5.2) через RiskGate
            await self._close_signal(
                run,
                row.id,
                row.bot_id,
                status="EXPIRED_UNEXECUTED",
                order_id=None,
                stage="SIGNAL",
                reason_code="STARTUP_SIGNAL_STALE",
                details={"entry_candle_open_time_ms": row.entry_candle_open_time_ms, "now_ms": now},
            )

    async def _close_signal(
        self,
        run: PassState,
        signal_id: uuid.UUID,
        bot_id: uuid.UUID,
        *,
        status: str,
        order_id: uuid.UUID | None,
        stage: str | None = None,
        reason_code: str | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        now = now_ms()
        async with self._sessions() as session, session.begin():
            changed = (
                await session.execute(
                    update(Signal)
                    .where(Signal.id == signal_id, Signal.status.in_(_SIGNAL_OPEN))
                    .values(status=status, updated_at_ms=now)
                    .returning(Signal.id)
                )
            ).scalar_one_or_none()
            if changed is None:
                return  # сигнал уже закрив інший писач
            if stage is not None:
                await session.execute(
                    insert(DecisionLog).values(
                        bot_id=bot_id,
                        signal_id=signal_id,
                        order_id=order_id,
                        stage=stage,
                        decision=status,
                        reason_code=reason_code,
                        details=details,
                        ts_ms=now,
                    )
                )
        (run.done_signals if status == "DONE" else run.expired_signals).append(signal_id)
        _LOG.info(
            "startup_signal_closed",
            account_id=str(self._account_id),
            signal_id=str(signal_id),
            bot_id=str(bot_id),
            status=status,
            reason_code=reason_code,
        )
