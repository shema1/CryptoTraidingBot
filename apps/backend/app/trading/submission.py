"""Відправка ордера й розв'язання `SUBMISSION_UNKNOWN` (ТЗ §7.1–7.2, рішення 0028; T3.3).

`submit_order` — один шлях від `CREATED` до відповіді біржі:
1. запит будується **з рядка БД** (`order_request`) — відправлено рівно те, що записано write-ahead;
2. `begin_submission` — write-ahead `SUBMITTING`. Новий вхід, який не можна починати (немає дійсного допуску
   `RiskGate` цього ордера — рішення 0036, бот не `RUNNING`, у бота є
   невизначений ордер, рядок бота заблоковано довше `ENTRY_LOCK_TIMEOUT_MS`, від створення ордера минуло
   `ENTRY_SEND_TIMEOUT_MS` або запит некоректний), закривається `CREATED → REJECTED` з кодом `NOT_SENT`, сигнал →
   `EXPIRED_UNEXECUTED` (+ рядок `decision_log`). Скасування задачі під час write-ahead: `SUBMITTING`, що встиг
   закомітитись, стає `SUBMISSION_UNKNOWN`, вхід у `CREATED` — `NOT_SENT`;
3. `place_order` поза транзакцією (вхід — не пізніше `created_at_ms + ENTRY_SEND_TIMEOUT_MS`, щоб застряглий у черзі
   лімітера вхід не пішов на біржу на застарілому сигналі); `OrderAck` → `OPEN`, відмова з allowlist
   (`is_definite_rejection`) → `REJECTED` (для входу — сигнал `EXPIRED_UNEXECUTED`), будь-що інше (таймаут, 5xx,
   ліміт, дубль id, retCode 10002, навіть помилка коду) → `SUBMISSION_UNKNOWN`, тригер звірки акаунта (`reconcile`,
   T4.5: нове покоління, боти → `RECONCILING`) і `resolve_unknown`. Скасування задачі посеред відправки лишає ордер
   `SUBMISSION_UNKNOWN` (тригер — теж; розв'яже звірка, T4.5); збій БД після відправки — лог CRITICAL
   `submission_record_failed` і (якщо БД дозволяє) бот `ERROR`;
4. вихід, що виявився `REJECTED` при розв'язанні («не знайдено» чи відхилено біржею), при відкритій позиції
   повторюється **новим** ордером з новим `clientOrderId` (не більше `MAX_EXIT_RETRIES`) з тією самою ознакою
   `exit_reason` (T5.3). Повтор пише `create_exit_retry` (спільний із кроком 4 звірок, T5.12): позиція повтору в БД
   не `OPEN` — повтор не пишеться (warning `exit_retry_skipped_position_closed`), бо на біржі вже інша позиція тієї
   самої сторони; повтор time-stop-виходу, що вперся в частковий UNIQUE (інший живий time-stop-вихід тієї самої
   позиції вже є — його створив виконавець акаунта), не потрібен: warning `exit_retry_superseded`. В обох випадках —
   результат попереднього ордера. Вхід не повторюється ніколи.

**Пізній вхід** (Б1 §2, §6.4; T4.6): між комітом write-ahead і `place_order` входу стан акаунта й бота читається ще
раз — свіжою сесією, якомога ближче до відправки. Активний Emergency Stop (`emergency_run_id`), бот не `RUNNING`, акаунт
не `NORMAL` або збій самої перевірки (fail-closed) — запит **не йде** на біржу. Ордер уже `SUBMITTING`, а графа
`SUBMITTING → REJECTED` з `LOCAL` немає, тож він стає `SUBMISSION_UNKNOWN` з причиною перевірки й розв'язується як
завжди («не знайдено» → `REJECTED`, сигнал `EXPIRED_UNEXECUTED`, вхід не повторюється) — як і вхід, що не встиг до
`ENTRY_SEND_TIMEOUT_MS`. Запит, що вже стоїть у черзі лімітера, ця перевірка не ловить: його чекає крок 6 Emergency
Stop. Виходи (`reduceOnly`) перевірки не мають — Emergency Stop закриття не блокує.

`cancel_order` — скасування з write-ahead (ТЗ §7.1; T4.6): `OPEN`/`PARTIALLY_FILLED` → `PENDING_CANCEL` комітиться
**до** запиту `cancel_order`; `PENDING_CANCEL` (повтор, рестарт) — запит ще раз без переходу; `SUBMITTING` і
`SUBMISSION_UNKNOWN` — запит за `clientOrderId` без переходу (ребра `→ PENDING_CANCEL` у графі немає, а ордер може
бути на біржі; скасування експозиції не збільшує). Підтвердження (`CANCELED` або «встиг виконатися») — лише факт
біржі (WS/REST). Біржа відповіла «не серед активних» — факт читається за `clientOrderId` і повертається викликачу
(`CancelResult.exchange_order`), застосовує його правило `app/reconcile/orders.apply_exchange_order`. Збій запиту
(мережа, ліміт) лишає `PENDING_CANCEL`: звірка такий ордер, живий на біржі, лише бачить серед відкритих, тож повтор
скасування — за викликачем (Emergency Stop — кроки 2 і 5).

`abandon_created` — невідправлений ордер (і вихід), що лишився `CREATED` довше межі викликача, → `REJECTED`
(`NOT_SENT`) без запиту до біржі: напр. вихід, який «kill -9» залишив між `create_order` і `begin_submission`, інакше
висів би вічно й не давав зупинити бота (`ctb_bots_guard`; вихід з Emergency Stop, T4.6).

`resolve_unknown` — алгоритм ТЗ §7.2 з уточненнями рішення 0028:
- перевірка — `fetch_order_by_client_id` раз на `check_interval_ms` (2–3 с); перед кожною стан перечитується з БД
  (WS-обробник T3.5 міг розв'язати ордер раніше — тоді без запису); кожен виклик біржі — не довше `CHECK_TIMEOUT_S`;
- знайдено → id біржі записується одразу (`record_exchange_order_id`): факт «бачили на біржі» живе в БД, і такий
  ордер ні в цьому, ні в наступних викликах (звірка, рестарт) уже не стає «не знайдено → `REJECTED`», лише
  ескалація. Відомий статус → один перехід з `SUBMISSION_UNKNOWN` (`REST`, `exchange_order_id`); статус `UNKNOWN` —
  не «знайдено»; ордер біржі, що не збігається з наміром (`clientOrderId`, id біржі, символ, сторона, `reduceOnly`,
  кількість), — ескалація;
- «не знайдено» рахується лише з відповіді біржі (будь-який збій перевірки — ні, 2б); фінальне рішення — після
  `checks` таких відповідей і не раніше `якір + recv_window + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS` (біржа
  ще могла прийняти запит, 2а). Якір — час події `→ SUBMISSION_UNKNOWN` в `order_events`: це верхня межа часу
  підпису запиту, навіть якщо він стояв у черзі лімітера. Перед рішенням читається позиція символу: вхід при
  наявній позиції — ескалація, а не `REJECTED` (2в);
- біржа недоступна (чи статус невизначений) довше `escalation_ms` від якоря → лог CRITICAL
  `submission_unknown_escalated` (у Telegram — `app/notify/`) і бот `ERROR`; ордер лишається невизначеним, повторний
  виклик — пізніше (звірка T4.4/T4.5). Непередбачений виняток (напр. збій БД) — лог CRITICAL
  `submission_resolution_failed`, спроба перевести бота в `ERROR` і виняток далі.

`SUBMITTING` розв'язується лише з `process_restarted=True`: у живому процесі відправка може бути ще в польоті
(цього код перевірити не може — передає стартова звірка T4.4, а ще виконавець time-stop для власного виходу, що завис
у `SUBMITTING` довше `unknown_escalation_s` без його задачі, T5.12, рішення 0052). Якір і дедлайн — настінний час з
БД; відлік усередині виклику — за монотонним годинником (`monotonic_ms`), тож стрибок системного часу не розтягує й
не вкорочує паузи.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Final, TypeVar

from sqlalchemy import func, insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import CLOCK_DRIFT_LIMIT_MS, monotonic_ms, now_ms
from app.core.config import RECV_WINDOW_MAX_MS, RECV_WINDOW_MIN_MS, Settings
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.errors import (
    ExchangeError,
    ExchangeOutcomeUnknown,
    OrderNotActive,
    RequestRejected,
    is_definite_rejection,
)
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import Order as ExchangeOrder
from app.exchange.types import OrderType, PlaceOrderRequest, Position, PositionSide, Side, TimeInForce
from app.risk.models import SystemState
from app.risk.permit import EntryPermit
from app.trading.bot_status import mark_error
from app.trading.models import EXCHANGE_CODE_KEY, ORDER_TERMINAL_STATES, Bot, DecisionLog, Order, OrderEvent, Signal
from app.trading.models import Position as DbPosition
from app.trading.order_state import (
    NewOrder,
    OrderConflict,
    OrderRef,
    SubmissionBlocked,
    begin_submission,
    create_order,
    exchange_target,
    is_time_stop_conflict,
    record_exchange_order_id,
    transition_order,
)

_LOG = get_logger("app.trading.submission")
_T = TypeVar("_T")

Sleep = Callable[[int], Awaitable[None]]
# Тригер звірки акаунта (`AccountStream.trigger`): нове покоління, боти → `RECONCILING` (Б1 §4). Аргумент — причина.
ReconcileTrigger = Callable[[str], Awaitable[None]]
# Причина тригера звірки, коли ордер став невизначеним (ТЗ §6.1, §11.2).
UNKNOWN_RECONCILE_REASON: Final = "submission_unknown"

# Код відхилення «ордера на біржі немає після вікна перевірки» (ТЗ §7.2 крок 4; перехід `LOCAL`).
NOT_FOUND_CODE: Final = "NOT_FOUND"
# Код «не відправлено»: вхід заблоковано до write-ahead (`CREATED → REJECTED`, рішення 0028).
NOT_SENT_CODE: Final = "NOT_SENT"
# Код відмови біржі, знайденої при розв'язанні, коли біржа не дала причини.
EXCHANGE_REJECTED_CODE: Final = "EXCHANGE_REJECTED"
# Скільки разів поспіль вихід повторюється новим ордером, поки біржа «не бачить» попередніх; далі — ескалація.
MAX_EXIT_RETRIES: Final = 3
# Межі паузи між перевірками й мінімум перевірок за ТЗ §7.2 (до 3 перевірок з інтервалом 2–3 с).
CHECK_INTERVAL_MIN_MS: Final = 2_000
CHECK_INTERVAL_MAX_MS: Final = 3_000
MIN_CHECKS: Final = 3
# Межа одного виклику біржі при розв'язанні: адаптер може тримати запит у черзі лімітера хвилинами (пауза 429,
# IP-бан), а ескалація має прийти не набагато пізніше за `escalation_ms`. Пошук ордера — два приватні запити
# (realtime, потім history), кожен до HTTP_TIMEOUT_MS + 1 с (11 с) у Bybit-адаптері, плюс запас на чергу лімітера.
CHECK_TIMEOUT_S: Final = 25.0
# Нижня межа виклику біржі біля дедлайну ескалації: хоч одна спроба має шанс отримати відповідь.
CHECK_TIMEOUT_MIN_S: Final = 1.0
# Межа відправки входу від створення ордера (`created_at_ms`): write-ahead, черга лімітера, HTTP. Пізніше вхід не
# відправляється взагалі (сигнал застарів, SL/TP рахувались від іншої ціни): до write-ahead — `NOT_SENT`, після —
# невизначеність, що розв'язується як завжди. Виходи цієї межі не мають.
ENTRY_SEND_TIMEOUT_MS: Final = 15_000
# Запас після вікна, в якому біржа ще може прийняти запит: Bybit створює ордер асинхронно, і пошук може його ще не
# бачити в ту мить, коли вікно формально закрилось. Поява ордера в `order/realtime` після відповіді разом із RTT
# доходила до 0,9 с (Testnet 2026-11-19, T3.7), тож 1 с → 2 с (рішення власника T3.10, рішення 0035).
FINAL_CHECK_MARGIN_MS: Final = 2_000
_SIGNAL_OPEN: Final = ("NEW", "EXECUTING")
# Причина `SUBMISSION_UNKNOWN`, коли перевірку перед відправкою входу не вдалося виконати (fail-closed).
SEND_CHECK_FAILED: Final = "send_check_failed"
# Скасування: з цих станів — write-ahead `→ PENDING_CANCEL`; з цих — запит без переходу (див. docstring модуля).
_CANCEL_WRITE_AHEAD_FROM: Final = frozenset({"OPEN", "PARTIALLY_FILLED"})
_CANCEL_WITHOUT_TRANSITION: Final = frozenset({"PENDING_CANCEL", "SUBMISSION_UNKNOWN", "SUBMITTING"})
# Скільки разів перечитати ордер, якщо write-ahead скасування програв гонку (WS чи звірка змінили стан).
CANCEL_ATTEMPTS: Final = 3


@dataclass(frozen=True, slots=True)
class SubmissionPolicy:
    """Параметри розв'язання (ТЗ §7.2): `checks` відповідей «не знайдено» з паузою `check_interval_ms`; остання —
    не раніше `якір + recv_window_ms + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS`; `escalation_ms` — недоступність
    до `ERROR`.
    `recv_window_ms` — той самий, що в адаптера (`from_settings`)."""

    recv_window_ms: int
    escalation_ms: int
    checks: int = MIN_CHECKS
    check_interval_ms: int = 2_500

    def __post_init__(self) -> None:
        for name in ("checks", "check_interval_ms", "recv_window_ms", "escalation_ms"):
            value = getattr(self, name)
            if type(value) is not int or isinstance(value, bool):
                raise ValueError(f"{name} має бути int")
        if self.checks < MIN_CHECKS:
            raise ValueError(f"checks має бути ≥ {MIN_CHECKS} (ТЗ §7.2)")
        if not CHECK_INTERVAL_MIN_MS <= self.check_interval_ms <= CHECK_INTERVAL_MAX_MS:
            raise ValueError(f"check_interval_ms має бути в [{CHECK_INTERVAL_MIN_MS}, {CHECK_INTERVAL_MAX_MS}]")
        if not RECV_WINDOW_MIN_MS <= self.recv_window_ms <= RECV_WINDOW_MAX_MS:
            raise ValueError(f"recv_window_ms має бути в [{RECV_WINDOW_MIN_MS}, {RECV_WINDOW_MAX_MS}]")
        if self.escalation_ms <= self.recv_window_ms + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS:
            raise ValueError("escalation_ms має бути більшим за вікно, в якому біржа ще може прийняти запит")

    @classmethod
    def from_settings(cls, settings: Settings) -> SubmissionPolicy:
        return cls(recv_window_ms=settings.recv_window_ms, escalation_ms=settings.unknown_escalation_s * 1_000)


class ResolutionOutcome(StrEnum):
    FOUND = "FOUND"  # стан біржі застосовано
    NOT_FOUND = "NOT_FOUND"  # `REJECTED` (`NOT_FOUND_CODE`): ордера немає на біржі після вікна перевірки
    ESCALATED = "ESCALATED"  # CRITICAL + бот `ERROR`, ордер лишається невизначеним
    ALREADY_RESOLVED = "ALREADY_RESOLVED"  # стан уже змінив інший обробник (WS, звірка)


class SubmitOutcome(StrEnum):
    ACCEPTED = "ACCEPTED"  # біржа прийняла (`OPEN`)
    REJECTED = "REJECTED"  # біржа відмовила з кодом з allowlist
    NOT_SENT = "NOT_SENT"  # вхід не відправлено (`CREATED → REJECTED`, `NOT_SENT`)
    FOUND = "FOUND"
    NOT_FOUND = "NOT_FOUND"
    ESCALATED = "ESCALATED"
    ALREADY_RESOLVED = "ALREADY_RESOLVED"


@dataclass(frozen=True, slots=True)
class Resolution:
    outcome: ResolutionOutcome
    order: OrderRef
    # Вихід, який треба повторити новим ордером (позиція ще відкрита); `None` — повтору немає.
    retry: NewOrder | None = None


class CancelOutcome(StrEnum):
    REQUESTED = "REQUESTED"  # біржа прийняла скасування; підтвердження — факт біржі (WS/REST)
    NOT_ACTIVE = "NOT_ACTIVE"  # біржа: ордера немає серед активних; факт — `CancelResult.exchange_order`
    ALREADY_TERMINAL = "ALREADY_TERMINAL"  # у БД ордер уже термінальний — запиту не було
    FAILED = "FAILED"  # запит не вдався (мережа, ліміт): `PENDING_CANCEL` лишається, повтор — за викликачем


@dataclass(frozen=True, slots=True)
class CancelResult:
    outcome: CancelOutcome
    order: OrderRef
    # `NOT_ACTIVE`: ордер біржі за `clientOrderId` (`None` — біржа його не знає або факт не прочитано).
    exchange_order: ExchangeOrder | None = None
    # `FAILED` — тип помилки запиту; `NOT_ACTIVE` — тип помилки читання факту.
    error_type: str | None = None


class _EntryNotSent(Exception):
    """Вхід не відправлено після write-ahead (перевірка перед `place_order`): розв'язується як невизначений."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class SubmitResult:
    outcome: SubmitOutcome
    # Останній ордер ланцюжка: для повтореного виходу — новий ордер.
    order: OrderRef


def order_request(row: Order) -> PlaceOrderRequest:
    """Запит на біржу з рядка ордера (намір, записаний write-ahead). SL/TP — тригери за замовчуванням ТЗ §9.1."""
    if row.client_order_id is None:
        raise ValueError("відправляється лише ордер з clientOrderId")
    return PlaceOrderRequest(
        symbol=row.symbol,
        client_order_id=row.client_order_id,
        side=Side(row.side),
        order_type=OrderType(row.order_type),
        qty=row.qty,
        reduce_only=row.reduce_only,
        price=row.price,
        time_in_force=None if row.time_in_force is None else TimeInForce(row.time_in_force),
        stop_loss=row.sl_price,
        take_profit=row.tp_price,
    )


async def submit_order(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    ref: OrderRef,
    *,
    priority: RequestPriority,
    policy: SubmissionPolicy,
    sleeper: Sleep,
    host_id: str,
    permit: EntryPermit | None = None,
    reconcile: ReconcileTrigger | None = None,
) -> SubmitResult:
    """Відправити ордер `ref` (`CREATED`) і довести до відомого результату (див. docstring модуля).

    `reconcile` — тригер звірки акаунта (`AccountStream.trigger`): викликається щоразу, коли ордер ланцюжка стає
    `SUBMISSION_UNKNOWN`, до розв'язання. Збій тригера — CRITICAL, розв'язання йде далі (входи однаково блокує
    `RiskGate` п. 5); без тригера — CRITICAL `submission_reconcile_not_connected` (дефект підключення).

    Вхід — лише з допуском `RiskGate` цього ордера (`permit`, той самий, що в `create_order`; рішення 0036): без нього
    `begin_submission` дає `SubmissionBlocked`, і вхід закривається `NOT_SENT` — так і після рестарту процесу.

    Вихід, що виявився `REJECTED` при розв'язанні, при відкритій позиції повторюється новим ордером з тим самим
    `priority`; після `MAX_EXIT_RETRIES` повторів — ескалація. Пряму відмову біржі (з allowlist) адаптер і цей модуль
    не повторюють: вона точна, рішення — за викликачем (PPM, T4.3). `ACCEPTED`/`FOUND` не означають «позицію
    закрито»: вихід міг бути скасований біржею без fills — стан позиції викликач читає сам.
    """
    current = ref
    retries = 0
    while True:
        result, retry = await _submit_once(
            sessions,
            adapter,
            current,
            priority=priority,
            policy=policy,
            sleeper=sleeper,
            permit=permit if current is ref else None,
            reconcile=reconcile,
        )
        if retry is None:
            return result
        if retries >= MAX_EXIT_RETRIES:
            row = await _load(sessions, result.order.id)
            await _escalate(sessions, row, reason="exit_retries_exhausted")
            return SubmitResult(SubmitOutcome.ESCALATED, result.order)
        retries += 1
        try:
            written = await create_exit_retry(
                sessions, retry, host_id=host_id, log={"previous_order_id": str(result.order.id)}
            )
        except Exception as exc:
            await _exit_retry_failed(sessions, retry, result, exc)
            raise
        if written is None:
            # Повтор не потрібен (живий time-stop-вихід позиції вже є) або небезпечний (позицію в БД закрито): не
            # збій і не бот `ERROR` — результат попереднього ордера.
            return result
        current = written
        _LOG.warning(
            "exit_retried",
            order_id=str(current.id),
            client_order_id=current.client_order_id,
            previous_order_id=str(result.order.id),
            bot_id=None if retry.bot_id is None else str(retry.bot_id),
            symbol=retry.symbol,
            attempt=retries,
        )


async def create_exit_retry(
    sessions: async_sessionmaker[AsyncSession], retry: NewOrder, *, host_id: str, log: Mapping[str, object]
) -> OrderRef | None:
    """Записати повтор виходу (ТЗ §7.2 крок 5; `_exit_retry` / `Resolution.retry`) — новий `CREATED` з новим
    `clientOrderId` і тією самою ознакою `exit_reason`. Спільний для `submit_order` і кроку 4 обох звірок
    (`app/reconcile/common.create_exit_retry`, T5.12). `None` — повтор не записано, слати нічого:

    - **позиція повтору в БД уже не `OPEN`** (T5.12, рев'ю T5.3) — warning `exit_retry_skipped_position_closed`. Повтор
      рахує розмір за позицією біржі тієї самої сторони, а це вже може бути інша (напр. ручна) позиція: закриття старої
      не має її зачепити. Позиція читається `FOR SHARE` у тій самій транзакції, що вставка, тож до коміту повтору її
      не закриють; між комітом і `place_order` вікно лишається (звужене, не закрите) — там страхує `reduceOnly`.
      Повтор без `position_id` (виходи без прив'язки до позиції) — як раніше, без перевірки;
    - **частковий UNIQUE time-stop** (інший живий time-stop-вихід тієї самої позиції вже створив виконавець, T5.3) —
      warning `exit_retry_superseded`: закриття веде той ордер.

    Інша помилка (БД, інше порушення цілісності) летить далі — `CRITICAL` і бот `ERROR` за викликачем.
    `log` — контекст викликача; поля помічника (`symbol`, `bot_id`, `position_id`, …) мають перевагу, тож збіг ключів
    не ламає запис події (`TypeError` став би `exit_retry_failed` і ботом `ERROR`)."""
    context: dict[str, object] = {
        **log,
        "symbol": retry.symbol,
        "bot_id": None if retry.bot_id is None else str(retry.bot_id),
        "position_id": None if retry.position_id is None else str(retry.position_id),
    }
    try:
        async with sessions() as session:
            if retry.position_id is not None:
                status = await session.scalar(
                    select(DbPosition.status).where(DbPosition.id == retry.position_id).with_for_update(read=True)
                )
                if status != "OPEN":
                    _LOG.warning(
                        "exit_retry_skipped_position_closed",
                        **{
                            **context,
                            "position_status": status,
                            "hint": "позицію виходу в БД закрито: позиція біржі тієї самої сторони — інша (напр. "
                            "ручна) або REST ще не показав закриття; повтор її не чіпає, розбирає крок 6 звірки",
                        },
                    )
                    return None
            ref = await create_order(session, retry, host_id=host_id)
            await session.commit()
    except IntegrityError as exc:
        if not is_time_stop_conflict(exc):
            raise
        _LOG.warning("exit_retry_superseded", **context)
        return None
    return ref


async def _exit_retry_failed(
    sessions: async_sessionmaker[AsyncSession], retry: NewOrder, result: SubmitResult, exc: BaseException
) -> None:
    """Вихід не повторено, а позиція відкрита: CRITICAL і бот `ERROR` (якщо БД дозволяє); виняток летить далі."""
    _LOG.critical(
        "exit_retry_failed",
        previous_order_id=str(result.order.id),
        bot_id=None if retry.bot_id is None else str(retry.bot_id),
        symbol=retry.symbol,
        error_type=type(exc).__name__,
    )
    await _bot_error_best_effort(sessions, retry.bot_id, order_id=result.order.id, reason="exit_retry_failed")


async def _submit_once(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    ref: OrderRef,
    *,
    priority: RequestPriority,
    policy: SubmissionPolicy,
    sleeper: Sleep,
    permit: EntryPermit | None,
    reconcile: ReconcileTrigger | None,
) -> tuple[SubmitResult, NewOrder | None]:
    row = await _load(sessions, ref.id)
    if row.client_order_id != ref.client_order_id:
        raise ValueError("clientOrderId у ref не цього ордера")
    entry = not row.reduce_only
    if entry and priority is RequestPriority.PROTECTION:
        # Вхід не має права на `PROTECTION`: цей пріоритет не чекає паузу 429 / `10006` акаунта (T4.8, рішення 0042),
        # і вхід під ним обійшов би паузу акаунта. Дефект викликача — `ValueError`; `CREATED` не лишається, щоб вхід
        # не тримав бота й не відправився пізніше на застарілому сигналі.
        _LOG.critical(
            "entry_priority_protection",
            order_id=str(row.id),
            client_order_id=row.client_order_id,
            bot_id=None if row.bot_id is None else str(row.bot_id),
            symbol=row.symbol,
        )
        if row.state == "CREATED":
            await _not_sent(sessions, row, reason="entry_priority_protection")
        raise ValueError("вхід (reduce_only=False) не можна відправляти з пріоритетом PROTECTION")
    # Запит — до write-ahead: нерозбірний намір не має дійти навіть до `SUBMITTING`.
    try:
        request = order_request(row)
    except Exception as exc:
        _LOG.critical(
            "order_request_invalid",
            order_id=str(row.id),
            client_order_id=row.client_order_id,
            bot_id=None if row.bot_id is None else str(row.bot_id),
            symbol=row.symbol,
            error_type=type(exc).__name__,
        )
        if entry and row.state == "CREATED":
            return await _not_sent(sessions, row, reason="invalid_request"), None
        raise
    entry_deadline = row.created_at_ms + ENTRY_SEND_TIMEOUT_MS
    if entry and row.state == "CREATED" and now_ms() >= entry_deadline:
        # Вхід пролежав у `CREATED` довше межі (рестарт, черга): сигнал і SL/TP застаріли — не відправляти.
        return await _not_sent(sessions, row, reason="entry_stale"), None
    try:
        submitting = await begin_submission(sessions, ref, permit=permit)
    except SubmissionBlocked as blocked:
        return await _not_sent(sessions, row, reason=blocked.reason, blocking=blocked.blocking), None
    except asyncio.CancelledError:
        # Скасування могло прийти вже після коміту write-ahead: `SUBMITTING` без відправки не має лишатися.
        await asyncio.shield(_settle_cancelled_write_ahead(sessions, row.id, reconcile=reconcile))
        raise
    try:
        if entry:
            send_block = await _entry_send_block(sessions, row)
            if send_block is not None:
                _LOG.warning(
                    "entry_not_sent_after_write_ahead",
                    order_id=str(row.id),
                    client_order_id=row.client_order_id,
                    account_id=str(row.account_id),
                    bot_id=None if row.bot_id is None else str(row.bot_id),
                    symbol=row.symbol,
                    reason=send_block,
                )
                raise _EntryNotSent(send_block)  # не відправлено; розв'язання — як невідомого
            remaining_ms = entry_deadline - now_ms()
            if remaining_ms <= 0:
                raise TimeoutError("вхід не встиг до межі відправки")  # не відправлено; розв'язання — як невідомого
            ack = await asyncio.wait_for(adapter.place_order(request, priority=priority), remaining_ms / 1_000)
        else:
            ack = await adapter.place_order(request, priority=priority)
    except asyncio.CancelledError:
        # Задачу скасовано посеред відправки: запит міг піти. Записати невизначеність, навіть якщо скасують ще раз.
        await _record(sessions, row, _apply(sessions, submitting, "SUBMISSION_UNKNOWN", reason="cancelled"))
        await asyncio.shield(_trigger_reconcile(reconcile, row))
        raise
    except Exception as exc:  # noqa: BLE001 — будь-що, крім відмови з allowlist, — невизначеність (ТЗ §7.2)
        if is_definite_rejection(exc) and isinstance(exc, RequestRejected):
            rejected, applied = await _record(
                sessions,
                row,
                _apply(
                    sessions,
                    submitting,
                    "REJECTED",
                    source="REST",
                    reason="exchange_rejected",
                    reject_code=exc.code,
                    reject_reason=exc.reason,
                    expire_signal_of=row if entry else None,
                ),
            )
            outcome = SubmitOutcome.REJECTED if applied else SubmitOutcome.ALREADY_RESOLVED
            return SubmitResult(outcome, rejected), None
        _LOG.warning(
            "submission_unknown",
            order_id=str(ref.id),
            client_order_id=ref.client_order_id,
            bot_id=None if row.bot_id is None else str(row.bot_id),
            symbol=row.symbol,
            reduce_only=row.reduce_only,
            error_type=type(exc).__name__,
        )
        # Діагностика й runbook: запит гарантовано не пішов, розв'язання — лише формальність графа (§7.2 п. 1).
        payload: dict[str, Any] | None = {"sent": False} if isinstance(exc, _EntryNotSent) else None
        if isinstance(exc, ExchangeOutcomeUnknown) and exc.code is not None:
            # За цим кодом правила інструмента перечитуються й тоді, коли стан ордера ще невідомий (T3.14).
            payload = {EXCHANGE_CODE_KEY: exc.code}
        unknown_reason = exc.reason if isinstance(exc, _EntryNotSent) else type(exc).__name__
        await _record(
            sessions,
            row,
            _apply(
                sessions,
                submitting,
                "SUBMISSION_UNKNOWN",
                reason=unknown_reason,
                payload=payload,
            ),
        )
        await _trigger_reconcile(reconcile, row)
        resolution = await resolve_unknown(
            sessions, adapter, ref.id, policy=policy, sleeper=sleeper, priority=_check_priority(priority)
        )
        return SubmitResult(SubmitOutcome(resolution.outcome.value), resolution.order), resolution.retry
    accepted, applied = await _record(
        sessions,
        row,
        _apply(sessions, submitting, "OPEN", source="REST", reason="accepted", exchange_order_id=ack.exchange_order_id),
    )
    return SubmitResult(SubmitOutcome.ACCEPTED if applied else SubmitOutcome.ALREADY_RESOLVED, accepted), None


async def _entry_send_block(sessions: async_sessionmaker[AsyncSession], row: Order) -> str | None:
    """Повторна перевірка перед `place_order` входу (див. docstring модуля): причина «не відправляти» або `None`.

    Свіжа сесія без блокувань: write-ahead уже закомічений, а рядки `system_state` / `bots` можуть змінитися будь-якої
    миті — ця перевірка лише звужує вікно, а решту ловить крок 6 Emergency Stop. Збій читання — `SEND_CHECK_FAILED`.
    """
    try:
        async with sessions() as session:
            state = (
                await session.execute(
                    select(SystemState.risk_status, SystemState.emergency_run_id).where(
                        SystemState.account_id == row.account_id
                    )
                )
            ).one_or_none()
            bot_status = (
                None
                if row.bot_id is None
                else (await session.execute(select(Bot.status).where(Bot.id == row.bot_id))).scalar_one_or_none()
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — fail-closed: не змогли перевірити — не відправляємо
        _LOG.error(
            "entry_send_check_failed",
            order_id=str(row.id),
            client_order_id=row.client_order_id,
            account_id=str(row.account_id),
            symbol=row.symbol,
            error_type=type(exc).__name__,
        )
        return SEND_CHECK_FAILED
    if state is None:
        return "risk_state_missing"
    if state.emergency_run_id is not None:
        return "emergency_stop"
    if row.bot_id is not None and bot_status != "RUNNING":
        return "bot_not_running"
    if state.risk_status != "NORMAL":
        return "risk_halted" if state.risk_status == "HALTED" else "risk_restricted"
    return None


async def cancel_order(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    order_id: uuid.UUID,
    *,
    priority: RequestPriority,
    reason: str,
) -> CancelResult:
    """Скасувати записаний ордер з write-ahead `PENDING_CANCEL` (див. docstring модуля).

    `priority`: аварійне скасування — `PROTECTION`, інше — `RECONCILE`. `CREATED` (не відправлено) — `ValueError` без
    запиту. `SUBMITTING` / `SUBMISSION_UNKNOWN` — запит за `clientOrderId` без переходу: скасування не збільшує
    експозицію, а Emergency Stop після рестарту не чекає звірки, що розв'язує `SUBMITTING` (рев'ю T4.6). Мережеві
    відмови не кидаються (`FAILED`); будь-який інший виняток (збій БД, помилка коду) — далі. `PENDING_CANCEL` після
    `FAILED` сам не дорозв'язується: живий на біржі ордер звірка лише бачить серед відкритих — повтор скасування за
    викликачем (Emergency Stop — кроки 2 і 5). Програна гонка write-ahead `CANCEL_ATTEMPTS` разів — `OrderConflict`.
    """
    if priority not in (RequestPriority.PROTECTION, RequestPriority.RECONCILE):
        raise ValueError("скасування — лише з пріоритетом PROTECTION або RECONCILE")
    for _attempt in range(CANCEL_ATTEMPTS):
        row = await _load(sessions, order_id)
        if row.state in ORDER_TERMINAL_STATES:
            return CancelResult(CancelOutcome.ALREADY_TERMINAL, _ref(row))
        if row.state in _CANCEL_WITHOUT_TRANSITION:
            ref = _ref(row)
            break
        if row.state not in _CANCEL_WRITE_AHEAD_FROM:
            raise ValueError(f"ордер у {row.state} не скасовується: його не відправляли")
        ref, applied = await _apply(sessions, _ref(row), "PENDING_CANCEL", reason=reason)
        if applied:
            break
    else:
        raise OrderConflict(order_id, state=ref.state, version=ref.version)
    log = {
        "order_id": str(row.id),
        "client_order_id": row.client_order_id,
        "exchange_order_id": row.exchange_order_id,
        "account_id": str(row.account_id),
        "bot_id": None if row.bot_id is None else str(row.bot_id),
        "symbol": row.symbol,
        "state": ref.state,
        "reason": reason,
    }
    if row.client_order_id is not None:
        call = adapter.cancel_order(priority=priority, symbol=row.symbol, client_order_id=row.client_order_id)
    elif row.exchange_order_id is not None:
        call = adapter.cancel_order(priority=priority, symbol=row.symbol, exchange_order_id=row.exchange_order_id)
    else:  # pragma: no cover — відправлений ордер без жодного id не проходить write-ahead і `import_exchange_order`
        raise ValueError("ордер без clientOrderId і без id біржі")
    try:
        await asyncio.wait_for(call, CHECK_TIMEOUT_S)
    except OrderNotActive:
        found, error_type = await _read_cancel_fact(adapter, row, priority=priority)
        _LOG.info(
            "cancel_not_active",
            exchange_status=None if found is None else found.status.value,
            fact_error_type=error_type,
            **log,
        )
        return CancelResult(CancelOutcome.NOT_ACTIVE, ref, exchange_order=found, error_type=error_type)
    except (ExchangeError, TimeoutError) as exc:
        _LOG.warning("cancel_failed", error_type=type(exc).__name__, **log)
        return CancelResult(CancelOutcome.FAILED, ref, error_type=type(exc).__name__)
    _LOG.info("cancel_requested", **log)
    return CancelResult(CancelOutcome.REQUESTED, ref)


async def abandon_created(
    sessions: async_sessionmaker[AsyncSession],
    order_id: uuid.UUID,
    *,
    created_before_ms: int,
    reason: str,
) -> SubmitResult:
    """Закрити невідправлений ордер (вхід **або вихід**), що лишився `CREATED`: `CREATED → REJECTED` (`NOT_SENT`,
    `LOCAL`; для входу — сигнал `EXPIRED_UNEXECUTED`). Без запиту до біржі: `CREATED` ще не пройшов write-ahead, тож
    на біржі його немає (ТЗ §7.1).

    Для `CREATED`-виходу, який «kill -9» залишив між `create_order` і `begin_submission` (Emergency Stop, крок 3;
    рев'ю T4.6, Д8): такий ордер ніхто не відправить, а `ctb_bots_guard` не дає зупинити бота з нетермінальним
    ордером. Ордер, створений не раніше `created_before_ms`, — `ValueError` без запису: його відправка цього процесу
    може бути ще попереду (викликач бере межу з запасом, `CREATED_ENTRY_MAX_AGE_MS`). Ордер уже не `CREATED` (гонка з
    відправкою) — `ALREADY_RESOLVED` без запису."""
    row = await _load(sessions, order_id)
    if row.state != "CREATED":
        return SubmitResult(SubmitOutcome.ALREADY_RESOLVED, _ref(row))
    if row.created_at_ms >= created_before_ms:
        raise ValueError(f"ордер {order_id} створено надто нещодавно: відправка може бути ще попереду")
    if row.reduce_only:
        ref, applied = await _apply(
            sessions,
            _ref(row),
            "REJECTED",
            reason=reason,
            reject_code=NOT_SENT_CODE,
            reject_reason=f"вихід не відправлено: {reason}",
            payload={"blocking": []},
        )
        result = SubmitResult(SubmitOutcome.NOT_SENT if applied else SubmitOutcome.ALREADY_RESOLVED, ref)
    else:
        result = await _not_sent(sessions, row, reason=reason)
    _LOG.warning(
        "created_order_abandoned",
        order_id=str(row.id),
        client_order_id=row.client_order_id,
        account_id=str(row.account_id),
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
        reduce_only=row.reduce_only,
        outcome=result.outcome.value,
        reason=reason,
    )
    return result


async def _read_cancel_fact(
    adapter: ExchangeAdapter, row: Order, *, priority: RequestPriority
) -> tuple[ExchangeOrder | None, str | None]:
    """Факт біржі про ордер, якого «немає серед активних»: (ордер або `None`, тип помилки читання або `None`)."""
    if row.client_order_id is None:
        return None, None
    try:
        found = await asyncio.wait_for(
            adapter.fetch_order_by_client_id(priority=priority, symbol=row.symbol, client_order_id=row.client_order_id),
            CHECK_TIMEOUT_S,
        )
    except (ExchangeError, TimeoutError) as exc:
        return None, type(exc).__name__
    return found, None


async def resolve_unknown(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    order_id: uuid.UUID,
    *,
    policy: SubmissionPolicy,
    sleeper: Sleep,
    priority: RequestPriority = RequestPriority.RECONCILE,
    process_restarted: bool = False,
) -> Resolution:
    """Розв'язати невизначений ордер (ТЗ §7.2, рішення 0028; див. docstring модуля). Ідемпотентно: стан, змінений
    кимось іншим, лишається як є; ескальований ордер можна розв'язувати повторно.

    Прямий викликач (звірка T4.4/T4.5, виконавець time-stop) сам виконує `Resolution.retry`: новий вихід пише
    `create_exit_retry` (лише для позиції, відкритої в БД), відправляє `submit_order`. Повтор time-stop-виходу звірка не
    виконує, а будить виконавця (`time_stop.leave_retry_to_executor`, рішення 0052).
    """
    row = await _load(sessions, order_id)
    if row.client_order_id is None:
        raise ValueError("невизначеним буває лише ордер з clientOrderId")
    if row.state == "SUBMITTING" and not process_restarted:
        raise ValueError("ордер у SUBMITTING: відправка цього процесу може бути ще в польоті")
    try:
        return await _resolve(sessions, adapter, row, policy=policy, sleeper=sleeper, priority=priority)
    except Exception as exc:
        _LOG.critical(
            "submission_resolution_failed",
            order_id=str(row.id),
            client_order_id=row.client_order_id,
            bot_id=None if row.bot_id is None else str(row.bot_id),
            symbol=row.symbol,
            reduce_only=row.reduce_only,
            error_type=type(exc).__name__,
        )
        await _bot_error_best_effort(sessions, row.bot_id, order_id=row.id, reason="resolution_failed")
        raise


async def _resolve(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    row: Order,
    *,
    policy: SubmissionPolicy,
    sleeper: Sleep,
    priority: RequestPriority,
) -> Resolution:
    order_id = row.id
    client_order_id = row.client_order_id
    if client_order_id is None:  # перевірено в resolve_unknown; тут — для типу
        raise ValueError("невизначеним буває лише ордер з clientOrderId")
    if row.state == "SUBMITTING":
        await _apply(sessions, _ref(row), "SUBMISSION_UNKNOWN", reason="stale_submitting")
        row = await _load(sessions, order_id)
    if row.state != "SUBMISSION_UNKNOWN":
        return Resolution(ResolutionOutcome.ALREADY_RESOLVED, _ref(row))
    anchor = await _unknown_since(sessions, row)
    final_not_before = anchor + policy.recv_window_ms + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS
    deadline = anchor + policy.escalation_ms
    # Настінний час на початку виклику + монотонний відлік: стрибок системного годинника не змінює пауз і дедлайну.
    wall_start, mono_start = now_ms(), monotonic_ms()

    def clock() -> int:
        return wall_start + (monotonic_ms() - mono_start)

    not_found = 0
    while True:
        wait = policy.check_interval_ms
        if not_found >= policy.checks - 1:
            # Не довше за саме вікно: якір, записаний годинником, що поспішав, не розтягує паузу на величину зсуву.
            window = policy.recv_window_ms + CLOCK_DRIFT_LIMIT_MS + FINAL_CHECK_MARGIN_MS
            wait = max(wait, min(final_not_before - clock(), window))
        await sleeper(wait)
        row = await _load(sessions, order_id)
        if row.state != "SUBMISSION_UNKNOWN":
            return Resolution(ResolutionOutcome.ALREADY_RESOLVED, _ref(row))
        try:
            found = await _bounded(
                adapter.fetch_order_by_client_id(priority=priority, symbol=row.symbol, client_order_id=client_order_id),
                deadline - clock(),
            )
        except Exception as exc:  # noqa: BLE001 — будь-який збій перевірки не є «не знайдено» (рішення 0028, 2б)
            if await _escalate_if_late(sessions, row, deadline, clock(), reason="exchange_unavailable", error=exc):
                return Resolution(ResolutionOutcome.ESCALATED, _ref(row))
            continue
        if found is not None:
            if row.exchange_order_id is None and found.client_order_id == client_order_id:
                # Факт «бачили на біржі» — у БД одразу: далі цей ордер ніколи не стане «не знайдено → REJECTED».
                try:
                    async with sessions() as session, session.begin():
                        await record_exchange_order_id(session, _ref(row), found.exchange_order_id)
                except OrderConflict:
                    continue  # стан змінив інший обробник — наступна ітерація перечитає
                row = await _load(sessions, order_id)
                if row.state != "SUBMISSION_UNKNOWN":
                    # WS (T3.5) чи звірка розв'язали ордер між записом id і перечитуванням: їхній стан лишається.
                    return Resolution(ResolutionOutcome.ALREADY_RESOLVED, _ref(row))
            if not _matches_intent(found, row):
                await _escalate(sessions, row, reason="intent_mismatch")
                return Resolution(ResolutionOutcome.ESCALATED, _ref(row))
            target = exchange_target(found.status)
            if target is None:
                # Біржа має ордер, але статус невідомий (T1.1): це не «знайдено» і не «не знайдено».
                if await _escalate_if_late(sessions, row, deadline, clock(), reason="undecidable_status"):
                    return Resolution(ResolutionOutcome.ESCALATED, _ref(row))
                continue
            positions: list[Position] = []
            if target == "REJECTED" and row.reduce_only:
                # Вихід, відхилений біржею, повторюється так само, як «не знайдений» (ТЗ §7.2 крок 5): потрібна позиція.
                try:
                    positions = await _bounded(
                        adapter.fetch_positions(priority=priority, symbols=[row.symbol]), deadline - clock()
                    )
                except Exception as exc:  # noqa: BLE001 — збій перевірки, не рішення
                    if await _escalate_if_late(
                        sessions, row, deadline, clock(), reason="exchange_unavailable", error=exc
                    ):
                        return Resolution(ResolutionOutcome.ESCALATED, _ref(row))
                    continue
            return await _apply_found(sessions, row, found, target, positions)
        not_found += 1
        if not_found < policy.checks or clock() < final_not_before:
            continue
        if row.exchange_order_id is not None:
            # Ордер уже бачили на біржі (і в попередніх викликах теж): тепер «немає» — кеш realtime очищено або
            # history запізнюється, а не «не існує».
            await _escalate(sessions, row, reason="seen_then_missing")
            return Resolution(ResolutionOutcome.ESCALATED, _ref(row))
        try:
            positions = await _bounded(
                adapter.fetch_positions(priority=priority, symbols=[row.symbol]), deadline - clock()
            )
        except Exception as exc:  # noqa: BLE001 — збій перевірки, не рішення
            if await _escalate_if_late(sessions, row, deadline, clock(), reason="exchange_unavailable", error=exc):
                return Resolution(ResolutionOutcome.ESCALATED, _ref(row))
            continue
        return await _apply_not_found(sessions, row, positions, checks=not_found)


async def _apply_found(
    sessions: async_sessionmaker[AsyncSession],
    row: Order,
    found: ExchangeOrder,
    target: str,
    positions: list[Position],
) -> Resolution:
    rejected = target == "REJECTED"
    ref, applied = await _apply(
        sessions,
        _ref(row),
        target,
        source="REST",
        reason="found_after_unknown",
        exchange_order_id=found.exchange_order_id,
        reject_code=(found.reject_reason or EXCHANGE_REJECTED_CODE) if rejected else None,
        payload={"exchange_status": found.status.value, "filled_qty": found.filled_qty}
        # Вихід, урізаний біржею до позиції (рішення 0035): `qty` наміру в БД не змінюється, урізана — у події.
        | ({"exchange_qty": found.qty} if found.qty != row.qty else {}),
        expire_signal_of=row if rejected and not row.reduce_only else None,
    )
    if not applied:
        return Resolution(ResolutionOutcome.ALREADY_RESOLVED, ref)
    _LOG.info(
        "submission_unknown_resolved",
        order_id=str(row.id),
        client_order_id=row.client_order_id,
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
        state=target,
        exchange_status=found.status.value,
    )
    retry = _exit_retry(row, positions) if rejected and row.reduce_only else None
    return Resolution(ResolutionOutcome.FOUND, ref, retry)


async def _apply_not_found(
    sessions: async_sessionmaker[AsyncSession], row: Order, positions: list[Position], *, checks: int
) -> Resolution:
    if not row.reduce_only and positions:
        # Рішення 0028 (2в): ордера «немає», а позиція за символом є — вхід міг виконатися. Не `REJECTED`.
        await _escalate(sessions, row, reason="position_without_order")
        return Resolution(ResolutionOutcome.ESCALATED, _ref(row))
    ref, applied = await _apply(
        sessions,
        _ref(row),
        "REJECTED",
        reason="not_found",
        reject_code=NOT_FOUND_CODE,
        reject_reason="ордера немає на біржі після вікна перевірки",
        payload={"checks": checks},
        expire_signal_of=None if row.reduce_only else row,
    )
    if not applied:
        return Resolution(ResolutionOutcome.ALREADY_RESOLVED, ref)
    retry = _exit_retry(row, positions) if row.reduce_only else None
    _LOG.warning(
        "submission_unknown_not_found",
        order_id=str(row.id),
        client_order_id=row.client_order_id,
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
        reduce_only=row.reduce_only,
        retry_exit=retry is not None,
    )
    return Resolution(ResolutionOutcome.NOT_FOUND, ref, retry)


async def _not_sent(
    sessions: async_sessionmaker[AsyncSession],
    row: Order,
    *,
    reason: str,
    blocking: tuple[uuid.UUID, ...] = (),
) -> SubmitResult:
    """Невідправлений вхід (рішення 0028): `CREATED → REJECTED` (`NOT_SENT`) і сигнал `EXPIRED_UNEXECUTED` — ордер не
    «висить» у `CREATED`, не тримає бота від зупинки і не відправиться пізніше на застарілому сигналі."""
    ref, applied = await _apply(
        sessions,
        _ref(row),
        "REJECTED",
        reason=reason,
        reject_code=NOT_SENT_CODE,
        reject_reason=f"вхід не відправлено: {reason}",
        payload={"blocking": [str(item) for item in blocking]},
        expire_signal_of=row,
    )
    return SubmitResult(SubmitOutcome.NOT_SENT if applied else SubmitOutcome.ALREADY_RESOLVED, ref)


async def _settle_cancelled_write_ahead(
    sessions: async_sessionmaker[AsyncSession], order_id: uuid.UUID, *, reconcile: ReconcileTrigger | None
) -> None:
    """Скасування під час `begin_submission`: закомічений `SUBMITTING` (відправки не було, але це видно лише тут) →
    `SUBMISSION_UNKNOWN` і тригер звірки; вхід, що лишився `CREATED`, — `NOT_SENT` (після рестарту він однаково
    застарів би)."""
    row: Order | None = None
    try:
        row = await _load(sessions, order_id)
        if row.state == "SUBMITTING":
            await _apply(sessions, _ref(row), "SUBMISSION_UNKNOWN", reason="cancelled")
            await _trigger_reconcile(reconcile, row)
        elif row.state == "CREATED" and not row.reduce_only:
            await _not_sent(sessions, row, reason="cancelled")
    except Exception as exc:  # noqa: BLE001 — скасування вже летить назовні; збій запису — CRITICAL і спроба ERROR
        _LOG.critical("submission_cancel_record_failed", order_id=str(order_id), error_type=type(exc).__name__)
        bot_id = None if row is None else row.bot_id
        await _bot_error_best_effort(sessions, bot_id, order_id=order_id, reason="cancel_record_failed")


async def _trigger_reconcile(reconcile: ReconcileTrigger | None, row: Order) -> None:
    """Тригер звірки акаунта після `SUBMISSION_UNKNOWN` (ТЗ §6.1: бот → `RECONCILING`). Не кидає, крім скасування:
    розв'язання не має чекати чи падати через тригер."""
    log = {
        "order_id": str(row.id),
        "client_order_id": row.client_order_id,
        "account_id": str(row.account_id),
        "bot_id": None if row.bot_id is None else str(row.bot_id),
        "symbol": row.symbol,
    }
    if reconcile is None:
        _LOG.critical(
            "submission_reconcile_not_connected",
            hint="тригер звірки не передано: бот не перейде в RECONCILING (входи блокує RiskGate п. 5)",
            **log,
        )
        return
    try:
        await reconcile(UNKNOWN_RECONCILE_REASON)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — тригер не мав би кидати; розв'язання продовжується
        _LOG.critical("submission_reconcile_trigger_failed", error_type=type(exc).__name__, **log)


def _exit_retry(row: Order, positions: list[Position]) -> NewOrder | None:
    """Новий вихід (ТЗ §7.2 крок 5), якщо позиція, яку закривав `row`, ще відкрита; розмір — не більший за неї."""
    closes = PositionSide.LONG if row.side == Side.SELL.value else PositionSide.SHORT
    open_positions = [p for p in positions if p.symbol == row.symbol and p.side is closes]
    if not open_positions:
        return None
    qty = min(row.qty, open_positions[0].qty)
    return NewOrder(
        account_id=row.account_id,
        mode=row.mode,
        bot_id=row.bot_id,
        origin=row.origin,
        symbol=row.symbol,
        side=row.side,
        order_type=row.order_type,
        reduce_only=True,
        qty=qty,
        signal_id=row.signal_id,
        position_id=row.position_id,
        price=row.price,
        time_in_force=row.time_in_force,
        # Ознака виходу за часом переходить у повтор: інакше повтор випав би з часткового UNIQUE (b2 §6, T5.3).
        exit_reason=row.exit_reason,
    )


def _matches_intent(found: ExchangeOrder, row: Order) -> bool:
    """Знайдений ордер — той самий намір. Bybit урізає `qty` reduceOnly-ордера до розміру позиції (Testnet
    2026-11-19, T3.7; рішення власника T3.10): для виходу `0 < found.qty ≤ row.qty`, для входу — точна рівність."""
    qty_matches = 0 < found.qty <= row.qty if row.reduce_only else found.qty == row.qty
    return (
        found.client_order_id == row.client_order_id
        and (row.exchange_order_id is None or found.exchange_order_id == row.exchange_order_id)
        and found.symbol == row.symbol
        and found.side.value == row.side
        and found.reduce_only == row.reduce_only
        and qty_matches
    )


async def _expire_signal(session: AsyncSession, row: Order, *, reject_code: str | None) -> None:
    """Вхід не повторюється ніколи (ТЗ §7.2 крок 5): сигнал → `EXPIRED_UNEXECUTED` і причина в `decision_log`
    (ТЗ §6.3) — у тій самій транзакції, що й `→ REJECTED`."""
    if row.signal_id is None or row.bot_id is None:
        return
    expired = (
        await session.execute(
            update(Signal)
            .where(Signal.id == row.signal_id, Signal.status.in_(_SIGNAL_OPEN))
            .values(status="EXPIRED_UNEXECUTED", updated_at_ms=now_ms())
            .returning(Signal.id)
        )
    ).scalar_one_or_none()
    if expired is None:
        return
    reason_code = reject_code if reject_code in (NOT_SENT_CODE, NOT_FOUND_CODE) else EXCHANGE_REJECTED_CODE
    await session.execute(
        insert(DecisionLog).values(
            bot_id=row.bot_id,
            signal_id=row.signal_id,
            order_id=row.id,
            stage="ORDER",
            decision="EXPIRED_UNEXECUTED",
            reason_code=reason_code,
            details={"order_state": "REJECTED", "reject_code": reject_code},
            ts_ms=now_ms(),
        )
    )


async def _unknown_since(sessions: async_sessionmaker[AsyncSession], row: Order) -> int:
    """Якір вікна й ескалації: коли ордер востаннє став `SUBMISSION_UNKNOWN` (подія в `order_events`). Не
    `updated_at_ms`: його рухають і записи без переходу (id біржі, `filled_qty`)."""
    async with sessions() as session:
        since = (
            await session.execute(
                select(func.max(OrderEvent.ts_ms)).where(
                    OrderEvent.order_id == row.id, OrderEvent.to_state == "SUBMISSION_UNKNOWN"
                )
            )
        ).scalar_one_or_none()
    if since is None:
        raise ValueError("невизначений ордер без події → SUBMISSION_UNKNOWN")
    return int(since)


async def _escalate_if_late(
    sessions: async_sessionmaker[AsyncSession],
    row: Order,
    deadline: int,
    now: int,
    *,
    reason: str,
    error: BaseException | None = None,
) -> bool:
    expected = error is None or isinstance(error, (ExchangeError, TimeoutError))
    (_LOG.warning if expected else _LOG.error)(
        "submission_check_failed",
        order_id=str(row.id),
        client_order_id=row.client_order_id,
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
        reason=reason,
        error_type=None if error is None else type(error).__name__,
    )
    if now < deadline:
        return False
    await _escalate(sessions, row, reason=reason)
    return True


async def _escalate(sessions: async_sessionmaker[AsyncSession], row: Order, *, reason: str) -> None:
    """ТЗ §7.2 крок 6: CRITICAL (першим — щоб збій БД його не з'їв) і бот `ERROR` (атомарно, `version + 1`;
    `EMERGENCY_STOP` не перетирається). Стан ордера не змінюється: невизначений лишається невизначеним."""
    _LOG.critical(
        "submission_unknown_escalated",
        order_id=str(row.id),
        client_order_id=row.client_order_id,
        bot_id=None if row.bot_id is None else str(row.bot_id),
        symbol=row.symbol,
        reduce_only=row.reduce_only,
        state=row.state,
        reason=reason,
    )
    await _bot_error(sessions, row.bot_id, order_id=row.id, reason=reason)


async def _bot_error(
    sessions: async_sessionmaker[AsyncSession], bot_id: uuid.UUID | None, *, order_id: uuid.UUID, reason: str
) -> None:
    if bot_id is None:
        return
    # Модуль статусів (рішення 0031 п. 3): `EMERGENCY_STOP` сильніший і не перетирається; `STOPPED` не має
    # нетермінальних ордерів (тригер `ctb_bots_guard()`); `ERROR` — уже.
    async with sessions() as session, session.begin():
        changed = await mark_error(session, bot_id)
    if changed is not None:
        _LOG.error("bot_error_after_unknown_order", bot_id=str(bot_id), order_id=str(order_id), reason=reason)


async def _bot_error_best_effort(
    sessions: async_sessionmaker[AsyncSession], bot_id: uuid.UUID | None, *, order_id: uuid.UUID, reason: str
) -> None:
    """Бот `ERROR` після збою, що вже летить назовні: власна помилка (БД недоступна) лише логується."""
    try:
        await _bot_error(sessions, bot_id, order_id=order_id, reason=reason)
    except Exception as exc:  # noqa: BLE001 — первинний виняток уже летить назовні; цей лише логується
        _LOG.critical(
            "bot_error_not_recorded",
            bot_id=None if bot_id is None else str(bot_id),
            order_id=str(order_id),
            reason=reason,
            error_type=type(exc).__name__,
        )


async def _apply(
    sessions: async_sessionmaker[AsyncSession],
    ref: OrderRef,
    to_state: str,
    *,
    reason: str,
    source: str = "LOCAL",
    exchange_order_id: str | None = None,
    reject_code: str | None = None,
    reject_reason: str | None = None,
    payload: dict[str, Any] | None = None,
    expire_signal_of: Order | None = None,
) -> tuple[OrderRef, bool]:
    """Перехід у власній транзакції (+ сигнал `EXPIRED_UNEXECUTED` і `decision_log` у тій самій). Програна гонка (WS
    чи звірка вже змінили стан) — поточний стан і `False`, без запису."""
    async with sessions() as session, session.begin():
        try:
            new_ref = await transition_order(
                session,
                ref,
                to_state,
                source=source,
                reason=reason,
                payload=payload,
                exchange_order_id=exchange_order_id,
                reject_code=reject_code,
                reject_reason=reject_reason,
            )
        except OrderConflict:
            return await _current(session, ref.id), False
        if expire_signal_of is not None:
            await _expire_signal(session, expire_signal_of, reject_code=reject_code)
    return new_ref, True


async def _record(sessions: async_sessionmaker[AsyncSession], row: Order, write: Coroutine[Any, Any, _T]) -> _T:
    """Запис результату відправки під `shield`: скасування задачі в цю мить не лишає `SUBMITTING` з живим ордером на
    біржі — запис доводиться до кінця окремою задачею, а `CancelledError` летить викликачу."""
    return await asyncio.shield(_record_after_send(sessions, row, write))


async def _record_after_send(
    sessions: async_sessionmaker[AsyncSession], row: Order, write: Coroutine[Any, Any, _T]
) -> _T:
    """Запис результату відправки. Збій БД тут лишає ордер у `SUBMITTING`, хоча запит міг піти: CRITICAL, спроба
    перевести бота в `ERROR` (нові входи вже заблоковані `SUBMITTING`) і виняток далі; розв'яже стартова звірка."""
    try:
        return await write
    except Exception as exc:
        _LOG.critical(
            "submission_record_failed",
            order_id=str(row.id),
            client_order_id=row.client_order_id,
            bot_id=None if row.bot_id is None else str(row.bot_id),
            symbol=row.symbol,
            error_type=type(exc).__name__,
        )
        await _bot_error_best_effort(sessions, row.bot_id, order_id=row.id, reason="record_failed")
        raise


async def _bounded(call: Awaitable[_T], remaining_ms: int) -> _T:
    """Виклик біржі не довше `CHECK_TIMEOUT_S`. Поки дедлайн ескалації попереду — і не довше залишку до нього (але не
    менше `CHECK_TIMEOUT_MIN_S`): перевірка, що висить, не відсуває ескалацію на свою тривалість. Коли дедлайн уже
    минув (повторний прохід звірки над ескальованим ордером), — повний `CHECK_TIMEOUT_S`: повільна, але жива біржа
    має розв'язати ордер, а не дати ще одну ескалацію."""
    if remaining_ms <= 0:
        return await asyncio.wait_for(call, CHECK_TIMEOUT_S)
    floor = min(CHECK_TIMEOUT_MIN_S, CHECK_TIMEOUT_S)
    return await asyncio.wait_for(call, min(CHECK_TIMEOUT_S, max(remaining_ms / 1_000, floor)))


async def _load(sessions: async_sessionmaker[AsyncSession], order_id: uuid.UUID) -> Order:
    async with sessions() as session:
        row = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one_or_none()
    if row is None:
        raise LookupError(f"ордера {order_id} немає")
    return row


async def _current(session: AsyncSession, order_id: uuid.UUID) -> OrderRef:
    row = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()
    return _ref(row)


def _ref(row: Order) -> OrderRef:
    return OrderRef(id=row.id, client_order_id=row.client_order_id, state=row.state, version=row.version)


def _check_priority(priority: RequestPriority) -> RequestPriority:
    """Перевірки виходу під захистом ідуть із тим самим пріоритетом; решта — як звірка."""
    return RequestPriority.PROTECTION if priority is RequestPriority.PROTECTION else RequestPriority.RECONCILE
