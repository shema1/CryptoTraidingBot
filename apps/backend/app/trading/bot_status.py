"""Статуси бота: граф ТЗ §6.1, сила статусів, причини паузи, запис з OCC (рішення 0031; T3.5).

**Єдине місце**, що пише `bots.status` і `bots.pause_reasons` (тест `test_only_the_status_module_writes_bot_status`).
Переходи — таблиця `ALLOWED_STATUS_TRANSITIONS`, як граф ордера в `order_state.py`; запис — `UPDATE … WHERE id AND
version` (OCC). Програна гонка — перечитати рядок і застосувати ту саму операцію до свіжого стану; після `attempts`
програшів — `BotStatusConflict`.

Операції (чисті функції над `BotState` і їхні записи в БД):
- тригер звірки (`reconcile_trigger` / `mark_reconciling`, `mark_account_reconciling`): `RUNNING`/`PAUSED` →
  `RECONCILING`; `STARTING` і `RECONCILING` лишаються (покоління звірки росте в супервізорі, `app/reconcile/stream.py`);
- вихід зі звірки (`resume_after_reconcile` / `resume_from_reconcile`): `RECONCILING`/`STARTING` → попередній статус за
  `pause_reasons` — без причин `RUNNING`, з причинами `PAUSED` (рішення 0031 п. 1, 8). Умови виходу (успішна звірка
  в поточному поколінні, потік, годинник, немає невизначених ордерів) перевіряє викликач — T4.4 і T4.5;
- старт процесу (`process_start` / `mark_process_start`, T4.4): до запуску потоку й циклів `RUNNING`/`PAUSED`/
  `RECONCILING` → `STARTING`, причини лишаються; `ERROR`, `EMERGENCY_STOP`, `STOPPED` і `STARTING` не змінюються
  (ТЗ §6.1, рішення 0031 п. 8). Вихід — та сама `resume_from_reconcile` після стартової звірки;
- ескалація (`escalate_error` / `mark_error`): `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING` → `ERROR`, причини лишаються;
- Emergency Stop акаунта (`emergency_stop` / `mark_account_emergency_stop`, крок 1, T4.6): усі боти акаунта, крім
  `STOPPED`, → `EMERGENCY_STOP`, причини лишаються. Вихід — лише вручну, у `STOPPED` (рішення 0031 п. 9; T4.6, T6.2):
  `emergency_released` / `mark_emergency_released` після `RELEASED` запуску (`emergency.release_emergency_stop`);
- `OPEN`-позиція `STOPPED`-бота без активного бота на символі (`stopped_bot_has_position` /
  `mark_stopped_position_error`, стартова звірка T4.4): `STOPPED` → `ERROR`, інші статуси не змінюються;
- причина паузи (`with_pause_reason` / `add_pause_reason`): дописується за будь-якого статусу, `RUNNING` → `PAUSED`;
- зняття причини (`without_pause_reason` / `remove_pause_reason`): лише причини з автоматичним виходом
  (`AUTO_EXIT_REASONS`, ТЗ §6.1); `PAUSED` без причин, що лишились, → `RUNNING`;
- ручне зняття причини «лише вручну» (`release_manual_reason` / `mark_reason_released`, T6.2): лише
  `MANUAL_RELEASE_REASONS` за будь-якого статусу; `PAUSED` без причин, що лишились, → `RUNNING`. Умови (підтвердження
  Live, допуск акаунта, серія drift) перевіряє `app/trading/bot_control.release_pause_reason`. `MANUAL` знімає
  `manual_resume`.

**Сила статусів:** `EMERGENCY_STOP` > `ERROR` > `STARTING` = `RECONCILING` > `PAUSED` > `RUNNING`. Тригер (звірка,
`ERROR`, пауза) ніколи не послаблює статус. `STOPPED` тригери не змінюють (інакше порушився б
`uq_bots_account_id_symbol_active`); виняток — `OPEN`-позиція `STOPPED`-бота (T4.4), ребро `STOPPED → ERROR` у графі.

Життєвий цикл (T5.1, `docs/architecture/b2-bot.md` §3) — команди людини; недоречна для статусу команда —
`BotCommandRefused` (не помилка інваріанта):
- старт (`bot_start` / `mark_bot_start`): `STOPPED → STARTING`, причини лишаються (рішення власника 2026-11-27). Далі
  в `RUNNING`/`PAUSED` бота виводить лише звірка; умови старту перевіряє `app/trading/bot_control.start_bot`;
- ручна пауза (`manual_pause` / `mark_manual_pause`): `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING` + `MANUAL`;
- зняття `MANUAL` (`manual_resume` / `mark_manual_resume`): лише ця причина; `PAUSED` без інших причин → `RUNNING`;
- зупинка (`bot_stop` / `mark_bot_stop`): `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING`/`ERROR` → `STOPPED`, причини
  лишаються; з `EMERGENCY_STOP` — відмова (лише `mark_emergency_released`). Будь-який перехід у `STOPPED` тим самим
  записом очищає `pending_model_version` (`BotStatusChange.pending_cleared`; рішення власника 2026-12-03, T5.4 3/3).
  Відкрита позиція чи нетермінальний ордер — `IntegrityError` від `ctb_bots_guard`.

Створення бота (T6.1, `insert_stopped_bot`): новий рядок завжди `STOPPED` без причин і pending — інші статуси
ставлять лише операції вище; запис в `bots` поза цим модулем заборонено тестом так само, як зміну статусу.

Pending-модель (T5.4, рішення 0047) — той самий рядок і той самий OCC `version`, тому теж тут: `write_pending_model`
(призначити pending, лише якщо модель і статус бота ті самі, що перевірив викликач; умови й підтвердження —
`app/trading/bot_control.set_pending_model` / `rollback_model`), `clear_pending_model_row` (за будь-якого статусу; з
`expect_pending` — лише той pending, який бачив викликач) і `write_model_swap` (крок 4 процедури `MODEL_SWAP`,
`app/trading/model_swap.py`: `model_version` ← pending, pending ← NULL, `previous_model_version` ← стара модель одним
записом). Статус і причини вони не чіпають. Модель активного бота змінюється лише на pending (гард
`ctb_bot_model_guard`, міграція 0014).

Модуль не комітить і не логує: транзакція й лог — за викликачем (лог — після коміту, щоб відкат не лишав запису
про статус, якого в БД немає).
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, Final

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import now_ms
from app.trading.models import BOT_STATUSES, PAUSE_REASONS, Bot

__all__ = [
    "ALLOWED_STATUS_TRANSITIONS",
    "AUTO_EXIT_REASONS",
    "BOT_STATUS_STRENGTH",
    "MANUAL_RELEASE_REASONS",
    "MODEL_SWAP_REASON",
    "STATUS_WRITE_ATTEMPTS",
    "BotCommandRefused",
    "BotState",
    "BotStatusChange",
    "BotStatusConflict",
    "BotStatusViolation",
    "add_pause_reason",
    "bot_start",
    "bot_stop",
    "check_status_transition",
    "clear_pending_model_row",
    "emergency_released",
    "emergency_stop",
    "escalate_error",
    "insert_stopped_bot",
    "manual_pause",
    "manual_resume",
    "mark_account_emergency_stop",
    "mark_account_reconciling",
    "mark_bot_start",
    "mark_bot_stop",
    "mark_emergency_released",
    "mark_error",
    "mark_manual_pause",
    "mark_manual_resume",
    "mark_process_start",
    "mark_reason_released",
    "mark_reconciling",
    "mark_stopped_position_error",
    "process_start",
    "reconcile_trigger",
    "release_manual_reason",
    "remove_pause_reason",
    "resume_after_reconcile",
    "resume_from_reconcile",
    "stopped_bot_has_position",
    "with_pause_reason",
    "without_pause_reason",
    "write_model_swap",
    "write_pending_model",
]

_ACTIVE: Final = ("STARTING", "RUNNING", "PAUSED", "RECONCILING")

ALLOWED_STATUS_TRANSITIONS: Final[frozenset[tuple[str, str]]] = frozenset(
    {
        # Життєвий цикл (T5.1) і звірка (§6.1, §11).
        ("STOPPED", "STARTING"),
        ("STARTING", "RUNNING"),
        ("STARTING", "PAUSED"),
        ("RUNNING", "PAUSED"),
        ("PAUSED", "RUNNING"),
        ("RUNNING", "RECONCILING"),
        ("PAUSED", "RECONCILING"),
        ("RECONCILING", "RUNNING"),
        ("RECONCILING", "PAUSED"),
        # Старт процесу (рішення 0031 п. 8, T4.4).
        ("RUNNING", "STARTING"),
        ("PAUSED", "STARTING"),
        ("RECONCILING", "STARTING"),
        # `OPEN`-позиція `STOPPED`-бота без активного бота на символі (T4.4).
        ("STOPPED", "ERROR"),
        *((status, "ERROR") for status in _ACTIVE),
        *((status, "EMERGENCY_STOP") for status in (*_ACTIVE, "ERROR")),
        # Ручна зупинка, вихід з `ERROR` після аналізу й з Emergency Stop (рішення 0031 п. 9; T5.1, T6.2).
        *((status, "STOPPED") for status in (*_ACTIVE, "ERROR", "EMERGENCY_STOP")),
    }
)

BOT_STATUS_STRENGTH: Final = {
    "RUNNING": 0,
    "PAUSED": 1,
    "STARTING": 2,
    "RECONCILING": 2,
    "ERROR": 3,
    "EMERGENCY_STOP": 4,
}

# ТЗ §6.1: причини, що знімаються автоматично. Решта (`DRIFT`, `MODEL_UNDERPERFORMS`, `UNKNOWN_POSITION`,
# `FOREIGN_HOST_ORDERS`, `MANUAL`) — лише вручну, після рішення людини.
AUTO_EXIT_REASONS: Final[frozenset[str]] = frozenset(
    {"DAILY_LOSS", "COOLDOWN", "DATA_GAP", "INSTRUMENT_NOT_TRADING", "MODEL_SWAP", "LEVERAGE_MISMATCH"}
)
# ТЗ §6.1: причини «лише вручну, після рішення людини», які людина знімає окремою дією (T6.2). `MANUAL` знімає
# `manual_resume`.
MANUAL_RELEASE_REASONS: Final[frozenset[str]] = frozenset(
    {"DRIFT", "MODEL_UNDERPERFORMS", "UNKNOWN_POSITION", "FOREIGN_HOST_ORDERS"}
)

STATUS_WRITE_ATTEMPTS: Final = 5

_RECONCILE_FROM: Final = frozenset({"RUNNING", "PAUSED"})
_PROCESS_START_FROM: Final = frozenset({"RUNNING", "PAUSED", "RECONCILING"})
_RESUME_FROM: Final = frozenset({"RECONCILING", "STARTING"})
_ERROR_FROM: Final = frozenset(_ACTIVE)
_EMERGENCY_FROM: Final = frozenset((*_ACTIVE, "ERROR"))
_MANUAL_PAUSE_FROM: Final = frozenset(_ACTIVE)
_STOP_FROM: Final = frozenset((*_ACTIVE, "ERROR"))


class BotStatusViolation(Exception):
    """Перехід поза графом ТЗ §6.1 — помилка інваріанта, а не гонка."""


class BotCommandRefused(Exception):
    """Команда людини недоречна для поточного статусу бота (T5.1). Стан не змінено; транзакцію викликача відкотити.

    `reason`: `not_stopped` (старт не зі `STOPPED`), `not_active` (пауза `STOPPED`/`ERROR`/`EMERGENCY_STOP`-бота),
    `emergency_stop` (зупинка з `EMERGENCY_STOP` — лише після `RELEASED` запуску)."""

    def __init__(self, reason: str, status: str) -> None:
        super().__init__(f"{reason}: статус бота {status}")
        self.reason = reason
        self.status = status


class BotStatusConflict(Exception):
    """`bots.version` змінювався під час кожної з `attempts` спроб запису. Транзакцію викликача треба відкотити."""

    def __init__(self, bot_id: uuid.UUID) -> None:
        super().__init__(f"bots.version змінювався під час запису статусу: {bot_id}")
        self.bot_id = bot_id


def _known_reason(reason: object) -> str:
    if type(reason) is not str or reason not in PAUSE_REASONS:
        raise ValueError(f"pause_reasons містить невідому причину: {reason!r}")
    return reason


@dataclass(frozen=True, slots=True)
class BotState:
    """Статус і причини паузи одного бота. Ті самі умови, що CHECK-и `bots`; дублі причин згортаються по порядку."""

    status: str
    pause_reasons: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in BOT_STATUSES:
            raise ValueError(f"невідомий статус бота: {self.status!r}")
        reasons = tuple(dict.fromkeys(_known_reason(reason) for reason in self.pause_reasons))
        if self.status == "RUNNING" and reasons:
            raise ValueError("RUNNING не має причин паузи (CHECK running_has_no_reason)")
        if self.status == "PAUSED" and not reasons:
            raise ValueError("PAUSED має щонайменше одну причину (CHECK paused_has_reason)")
        object.__setattr__(self, "pause_reasons", reasons)


def check_status_transition(from_status: str, to_status: str) -> None:
    """Ребро графа §6.1 або той самий статус; інакше `BotStatusViolation`. Невідомий статус — `ValueError`."""
    for status in (from_status, to_status):
        if type(status) is not str or status not in BOT_STATUSES:
            raise ValueError(f"невідомий статус бота: {status!r}")
    if from_status != to_status and (from_status, to_status) not in ALLOWED_STATUS_TRANSITIONS:
        raise BotStatusViolation(f"перехід статусу бота поза графом §6.1: {from_status} → {to_status}")


def reconcile_trigger(state: BotState) -> BotState:
    """Тригер звірки: `RUNNING`/`PAUSED` → `RECONCILING`, причини лишаються. Інші статуси не змінюються."""
    if state.status in _RECONCILE_FROM:
        return BotState(status="RECONCILING", pause_reasons=state.pause_reasons)
    return state


def process_start(state: BotState) -> BotState:
    """Старт процесу: `RUNNING`/`PAUSED`/`RECONCILING` → `STARTING`, причини лишаються. Інші статуси не змінюються."""
    if state.status in _PROCESS_START_FROM:
        return BotState(status="STARTING", pause_reasons=state.pause_reasons)
    return state


def resume_after_reconcile(state: BotState) -> BotState:
    """Вихід із `RECONCILING`/`STARTING` у попередній статус: без причин — `RUNNING`, з причинами — `PAUSED`."""
    if state.status in _RESUME_FROM:
        return BotState(status="PAUSED" if state.pause_reasons else "RUNNING", pause_reasons=state.pause_reasons)
    return state


def escalate_error(state: BotState) -> BotState:
    """`STARTING`/`RUNNING`/`PAUSED`/`RECONCILING` → `ERROR`; причини лишаються (вихід — вручну, T6.2)."""
    if state.status in _ERROR_FROM:
        return BotState(status="ERROR", pause_reasons=state.pause_reasons)
    return state


def emergency_stop(state: BotState) -> BotState:
    """Emergency Stop акаунта (Б1 §6.4, крок 1): `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING`/`ERROR` →
    `EMERGENCY_STOP`, причини лишаються. `STOPPED` не змінюється (`uq_bots_account_id_symbol_active`, рішення 0031
    п. 3): позиції на його символі однаково закриває протокол — ціль включає символи всіх ботів акаунта."""
    if state.status in _EMERGENCY_FROM:
        return BotState(status="EMERGENCY_STOP", pause_reasons=state.pause_reasons)
    return state


def emergency_released(state: BotState) -> BotState:
    """Вихід з Emergency Stop після `RELEASED` запуску (рішення 0031 п. 9, Б1 §11 п. 1; T4.6): `EMERGENCY_STOP` →
    `STOPPED`, причини лишаються (наступний старт іде через `STARTING` і звірку, T5.1). Інші статуси не змінюються."""
    if state.status == "EMERGENCY_STOP":
        return BotState(status="STOPPED", pause_reasons=state.pause_reasons)
    return state


def stopped_bot_has_position(state: BotState) -> BotState:
    """`OPEN`-позиція `STOPPED`-бота (стартова звірка, T4.4): `STOPPED` → `ERROR` — позицію хтось має вести, а
    рішення — за людиною. Інші статуси не змінюються (активний бот іншого статусу — не цей випадок)."""
    if state.status == "STOPPED":
        return BotState(status="ERROR", pause_reasons=state.pause_reasons)
    return state


def with_pause_reason(state: BotState, reason: str) -> BotState:
    """Дописати причину за будь-якого статусу; `RUNNING` → `PAUSED`."""
    reason = _known_reason(reason)
    reasons = state.pause_reasons if reason in state.pause_reasons else (*state.pause_reasons, reason)
    status = "PAUSED" if state.status == "RUNNING" else state.status
    return BotState(status=status, pause_reasons=reasons)


def without_pause_reason(state: BotState, reason: str) -> BotState:
    """Зняти причину з автоматичним виходом; `PAUSED` без причин, що лишились, → `RUNNING`.

    Причину «лише вручну» (ТЗ §6.1) тригер не знімає — `ValueError`.
    """
    reason = _known_reason(reason)
    if reason not in AUTO_EXIT_REASONS:
        raise ValueError(f"причину {reason} знімають лише вручну (ТЗ §6.1)")
    if reason not in state.pause_reasons:
        return state
    reasons = tuple(r for r in state.pause_reasons if r != reason)
    status = "RUNNING" if state.status == "PAUSED" and not reasons else state.status
    return BotState(status=status, pause_reasons=reasons)


def bot_start(state: BotState) -> BotState:
    """Старт людиною: `STOPPED → STARTING`, причини лишаються. Інший статус — `BotCommandRefused("not_stopped")`."""
    if state.status != "STOPPED":
        raise BotCommandRefused("not_stopped", state.status)
    return BotState(status="STARTING", pause_reasons=state.pause_reasons)


def manual_pause(state: BotState) -> BotState:
    """Ручна пауза: дописати `MANUAL` (`RUNNING → PAUSED`). `STOPPED`/`ERROR`/`EMERGENCY_STOP` —
    `BotCommandRefused("not_active")`: пауза там нічого не блокує, а `MANUAL` пережив би старт."""
    if state.status not in _MANUAL_PAUSE_FROM:
        raise BotCommandRefused("not_active", state.status)
    return with_pause_reason(state, "MANUAL")


def manual_resume(state: BotState) -> BotState:
    """Зняти лише `MANUAL` за будь-якого статусу; `PAUSED` без інших причин → `RUNNING`. Інші причини «лише вручну»
    (ТЗ §6.1) ця операція не знімає (T6.2)."""
    if "MANUAL" not in state.pause_reasons:
        return state
    reasons = tuple(r for r in state.pause_reasons if r != "MANUAL")
    status = "RUNNING" if state.status == "PAUSED" and not reasons else state.status
    return BotState(status=status, pause_reasons=reasons)


def release_manual_reason(state: BotState, reason: str) -> BotState:
    """Людина знімає причину «лише вручну» (`MANUAL_RELEASE_REASONS`) за будь-якого статусу; `PAUSED` без причин, що
    лишились, → `RUNNING`. Інші статуси не змінюються (з `ERROR`/`EMERGENCY_STOP` — лише в `STOPPED`, а причина,
    що лишилась на `STOPPED`-боті, інакше поставила б його в `PAUSED` після старту). Інша причина — `ValueError`."""
    reason = _known_reason(reason)
    if reason not in MANUAL_RELEASE_REASONS:
        raise ValueError(f"причину {reason} ця операція не знімає (ТЗ §6.1)")
    if reason not in state.pause_reasons:
        return state
    reasons = tuple(r for r in state.pause_reasons if r != reason)
    status = "RUNNING" if state.status == "PAUSED" and not reasons else state.status
    return BotState(status=status, pause_reasons=reasons)


def bot_stop(state: BotState) -> BotState:
    """Зупинка людиною: `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING`/`ERROR` → `STOPPED`, причини лишаються.
    `STOPPED` не змінюється. `EMERGENCY_STOP` — `BotCommandRefused("emergency_stop")` (вихід — `emergency_released`)."""
    if state.status == "EMERGENCY_STOP":
        raise BotCommandRefused("emergency_stop", state.status)
    if state.status in _STOP_FROM:
        return BotState(status="STOPPED", pause_reasons=state.pause_reasons)
    return state


# --- Запис у БД ---


@dataclass(frozen=True, slots=True)
class BotStatusChange:
    """Записана зміна статусу або причин одного бота (для логу викликача після коміту)."""

    bot_id: uuid.UUID
    account_id: uuid.UUID
    symbol: str
    status_before: str
    status_after: str
    reasons_before: tuple[str, ...]
    reasons_after: tuple[str, ...]
    version_after: int
    # Перехід у `STOPPED` очистив pending-модель (рішення власника 2026-12-03, T5.4 3/3).
    pending_cleared: bool = False


def _now(now_ms_value: int | None) -> int:
    current = now_ms() if now_ms_value is None else now_ms_value
    if type(current) is not int or current < 0:
        raise ValueError("now_ms має бути int мс ≥ 0")
    return current


def _attempts(attempts: int) -> int:
    if type(attempts) is not int or attempts < 1:
        raise ValueError("attempts має бути int ≥ 1")
    return attempts


async def _change(
    session: AsyncSession,
    bot_id: uuid.UUID,
    transition: Callable[[BotState], BotState],
    *,
    attempts: int,
    now_ms_value: int | None,
) -> BotStatusChange | None:
    """Застосувати `transition` до свіжого рядка й записати з OCC. Без змін — `None` і без нового `version`."""
    current = _now(now_ms_value)
    for _attempt in range(_attempts(attempts)):
        bot = await session.get(Bot, bot_id, populate_existing=True)
        if bot is None:
            return None
        before = BotState(status=bot.status, pause_reasons=tuple(bot.pause_reasons))
        after = transition(before)
        if after == before:
            return None
        check_status_transition(before.status, after.status)
        values: dict[str, Any] = {
            "status": after.status,
            "pause_reasons": list(after.pause_reasons),
            "version": bot.version + 1,
            "updated_at_ms": current,
        }
        # Pending не переживає `STOPPED` (зупинка, вихід з `ERROR` і з `EMERGENCY_STOP`): підтвердження Live
        # прив'язане до того запуску, після нового старту pending призначається заново (рішення власника 2026-12-03).
        clears_pending = after.status == "STOPPED" and before.status != "STOPPED" and bot.pending_model_version
        if clears_pending:
            values["pending_model_version"] = None
        updated = (
            await session.execute(
                update(Bot).where(Bot.id == bot.id, Bot.version == bot.version).values(**values).returning(Bot.version)
            )
        ).scalar_one_or_none()
        if updated is not None:
            return BotStatusChange(
                bot_id=bot.id,
                account_id=bot.account_id,
                symbol=bot.symbol,
                status_before=before.status,
                status_after=after.status,
                reasons_before=before.pause_reasons,
                reasons_after=after.pause_reasons,
                version_after=updated,
                pending_cleared=bool(clears_pending),
            )
    raise BotStatusConflict(bot_id)


async def mark_reconciling(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Тригер звірки для одного бота (`reconcile_trigger`)."""
    return await _change(session, bot_id, reconcile_trigger, attempts=attempts, now_ms_value=now_ms_value)


async def mark_account_reconciling(
    session: AsyncSession,
    account_id: uuid.UUID,
    *,
    attempts: int = STATUS_WRITE_ATTEMPTS,
    now_ms_value: int | None = None,
) -> tuple[BotStatusChange, ...]:
    """Тригер звірки для всіх ботів акаунта (розрив WS, аномалія fills, стрибок годинника; ТЗ §11.2 п. 2).

    Кожен бот — окремий OCC-запис у транзакції викликача. Бот, створений після вибірки, не потрапляє: він стартує
    через `STARTING` і звірку (T5.1), тож входів до звірки не матиме.
    """
    current = _now(now_ms_value)
    bot_ids = (
        await session.scalars(select(Bot.id).where(Bot.account_id == account_id, Bot.status.in_(_RECONCILE_FROM)))
    ).all()
    return await _each(session, bot_ids, reconcile_trigger, attempts=attempts, now_ms_value=current)


async def mark_account_emergency_stop(
    session: AsyncSession,
    account_id: uuid.UUID,
    *,
    attempts: int = STATUS_WRITE_ATTEMPTS,
    now_ms_value: int | None = None,
) -> tuple[BotStatusChange, ...]:
    """Emergency Stop для всіх ботів акаунта (`emergency_stop`, крок 1; T4.6).

    Кожен бот — окремий OCC-запис у транзакції викликача; транзакція не бере `system_state` і не пише ордер чи позицію
    (порядок блокувань Б1 §8). Програна гонка застосовує операцію до свіжого рядка. Бот, створений після вибірки,
    стартує через `STARTING`, а вхід йому не дасть `emergency_run_id` (gate і write-ahead); протокол повторює цей
    крок на кожному проході.
    """
    current = _now(now_ms_value)
    bot_ids = (
        await session.scalars(select(Bot.id).where(Bot.account_id == account_id, Bot.status.in_(_EMERGENCY_FROM)))
    ).all()
    return await _each(session, bot_ids, emergency_stop, attempts=attempts, now_ms_value=current)


async def mark_emergency_released(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Вихід бота з `EMERGENCY_STOP` у `STOPPED` (`emergency_released`). Що запуск акаунта вже `RELEASED`, перевіряє
    викликач (`emergency.stop_released_bots`); відкрита позиція чи нетермінальний ордер бота — `IntegrityError` від
    `ctb_bots_guard` (транзакцію викликача відкотити)."""
    return await _change(session, bot_id, emergency_released, attempts=attempts, now_ms_value=now_ms_value)


async def mark_process_start(
    session: AsyncSession,
    account_id: uuid.UUID,
    *,
    attempts: int = STATUS_WRITE_ATTEMPTS,
    now_ms_value: int | None = None,
) -> tuple[BotStatusChange, ...]:
    """Старт процесу для всіх ботів акаунта (`process_start`; T4.4): до запуску потоку й циклів, до стартової звірки.

    Кожен бот — окремий OCC-запис у транзакції викликача. Програна гонка застосовує ту саму операцію до свіжого
    рядка: бот, якого інший писач тим часом перевів у `ERROR`/`STOPPED`, лишається там.
    """
    current = _now(now_ms_value)
    bot_ids = (
        await session.scalars(select(Bot.id).where(Bot.account_id == account_id, Bot.status.in_(_PROCESS_START_FROM)))
    ).all()
    return await _each(session, bot_ids, process_start, attempts=attempts, now_ms_value=current)


async def _each(
    session: AsyncSession,
    bot_ids: Iterable[uuid.UUID],
    transition: Callable[[BotState], BotState],
    *,
    attempts: int,
    now_ms_value: int,
) -> tuple[BotStatusChange, ...]:
    changes: list[BotStatusChange] = []
    for bot_id in sorted(bot_ids):  # один порядок блокувань рядків для всіх писачів — без взаємних блокувань
        change = await _change(session, bot_id, transition, attempts=attempts, now_ms_value=now_ms_value)
        if change is not None:
            changes.append(change)
    return tuple(changes)


async def resume_from_reconcile(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Вихід зі звірки (`resume_after_reconcile`). Умови виходу перевіряє викликач (T4.4, T4.5)."""
    return await _change(session, bot_id, resume_after_reconcile, attempts=attempts, now_ms_value=now_ms_value)


async def mark_error(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Ескалація в `ERROR` (`escalate_error`)."""
    return await _change(session, bot_id, escalate_error, attempts=attempts, now_ms_value=now_ms_value)


async def mark_stopped_position_error(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """`OPEN`-позиція `STOPPED`-бота без активного бота на символі (`stopped_bot_has_position`, T4.4).

    Викликач перевіряє, що на символі немає активного бота: `ERROR` — активний статус для
    `uq_bots_account_id_symbol_active`, тож інакше запис порушив би обмеження (`IntegrityError`)."""
    return await _change(session, bot_id, stopped_bot_has_position, attempts=attempts, now_ms_value=now_ms_value)


async def add_pause_reason(
    session: AsyncSession,
    bot_id: uuid.UUID,
    reason: str,
    *,
    attempts: int = STATUS_WRITE_ATTEMPTS,
    now_ms_value: int | None = None,
) -> BotStatusChange | None:
    """Дописати причину паузи (`with_pause_reason`)."""
    _known_reason(reason)
    return await _change(
        session, bot_id, lambda state: with_pause_reason(state, reason), attempts=attempts, now_ms_value=now_ms_value
    )


async def remove_pause_reason(
    session: AsyncSession,
    bot_id: uuid.UUID,
    reason: str,
    *,
    attempts: int = STATUS_WRITE_ATTEMPTS,
    now_ms_value: int | None = None,
) -> BotStatusChange | None:
    """Зняти причину з автоматичним виходом (`without_pause_reason`); причина «лише вручну» — `ValueError`."""
    if _known_reason(reason) not in AUTO_EXIT_REASONS:
        raise ValueError(f"причину {reason} знімають лише вручну (ТЗ §6.1)")
    return await _change(
        session, bot_id, lambda state: without_pause_reason(state, reason), attempts=attempts, now_ms_value=now_ms_value
    )


async def mark_bot_start(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Старт людиною (`bot_start`). Умови старту — `bot_control.start_bot`; другий активний бот на символі —
    `IntegrityError` від `uq_bots_account_id_symbol_active`."""
    return await _change(session, bot_id, bot_start, attempts=attempts, now_ms_value=now_ms_value)


async def mark_manual_pause(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Ручна пауза (`manual_pause`)."""
    return await _change(session, bot_id, manual_pause, attempts=attempts, now_ms_value=now_ms_value)


async def mark_manual_resume(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Зняти `MANUAL` (`manual_resume`). Що допуск акаунта порожній перед `RUNNING`, перевіряє викликач."""
    return await _change(session, bot_id, manual_resume, attempts=attempts, now_ms_value=now_ms_value)


async def mark_reason_released(
    session: AsyncSession,
    bot_id: uuid.UUID,
    reason: str,
    *,
    attempts: int = STATUS_WRITE_ATTEMPTS,
    now_ms_value: int | None = None,
) -> BotStatusChange | None:
    """Зняти причину «лише вручну» (`release_manual_reason`). Умови — `bot_control.release_pause_reason`."""
    if _known_reason(reason) not in MANUAL_RELEASE_REASONS:
        raise ValueError(f"причину {reason} ця операція не знімає (ТЗ §6.1)")
    return await _change(
        session,
        bot_id,
        lambda state: release_manual_reason(state, reason),
        attempts=attempts,
        now_ms_value=now_ms_value,
    )


async def mark_bot_stop(
    session: AsyncSession, bot_id: uuid.UUID, *, attempts: int = STATUS_WRITE_ATTEMPTS, now_ms_value: int | None = None
) -> BotStatusChange | None:
    """Зупинка людиною (`bot_stop`). Відкрита позиція чи нетермінальний ордер бота — `IntegrityError` від
    `ctb_bots_guard` (транзакцію викликача відкотити)."""
    return await _change(session, bot_id, bot_stop, attempts=attempts, now_ms_value=now_ms_value)


# --- pending-модель (T5.4 1/3) ---


async def insert_stopped_bot(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    mode: str,
    symbol: str,
    timeframe: str,
    model_version: str | None,
    config: dict[str, Any] | None = None,
) -> Bot:
    """Новий бот: `STOPPED`, без причин паузи й pending (значення за замовчуванням таблиці). Режим має збігатися з
    режимом акаунта (складений FK), символ і таймфрейм — канонічні (CHECK). Коміт і `audit_log` — за викликачем
    (T6.1: той самий транзакції)."""
    bot = Bot(
        account_id=account_id,
        mode=mode,
        symbol=symbol,
        timeframe=timeframe,
        model_version=model_version,
        config={} if config is None else config,
    )
    session.add(bot)
    await session.flush()
    return bot


async def write_pending_model(
    session: AsyncSession,
    bot_id: uuid.UUID,
    pending: str,
    *,
    expect_model: str,
    expect_previous: str | None = None,
    excluded_statuses: Iterable[str] = (),
    now_ms_value: int | None = None,
) -> int | None:
    """`pending_model_version` ← `pending`, `version + 1`, лише якщо модель бота — `expect_model`, статус не з
    `excluded_statuses` і (для відкату) `previous_model_version` — `expect_previous`. Інакше рядок не змінено й
    повертається `None` (бот змінився після перевірки); новий `version` — інакше. Статус і причини не чіпає."""
    conditions = [Bot.id == bot_id, Bot.model_version == expect_model]
    excluded = tuple(excluded_statuses)
    if excluded:
        conditions.append(Bot.status.not_in(excluded))
    if expect_previous is not None:
        conditions.append(Bot.previous_model_version == expect_previous)
    version = (
        await session.execute(
            update(Bot)
            .where(*conditions)
            .values(pending_model_version=pending, version=Bot.version + 1, updated_at_ms=_now(now_ms_value))
            .returning(Bot.version)
        )
    ).scalar_one_or_none()
    return None if version is None else int(version)


async def clear_pending_model_row(
    session: AsyncSession,
    bot_id: uuid.UUID,
    *,
    expect_pending: str | None = None,
    now_ms_value: int | None = None,
) -> int | None:
    """Скасувати pending за будь-якого статусу. Pending немає (або з `expect_pending` — він уже інший: людина
    призначила новий після перевірки викликача) — `None`; інакше новий `version`."""
    conditions = [Bot.id == bot_id, Bot.pending_model_version.is_not(None)]
    if expect_pending is not None:
        conditions.append(Bot.pending_model_version == expect_pending)
    version = (
        await session.execute(
            update(Bot)
            .where(*conditions)
            .values(pending_model_version=None, version=Bot.version + 1, updated_at_ms=_now(now_ms_value))
            .returning(Bot.version)
        )
    ).scalar_one_or_none()
    return None if version is None else int(version)


# Причина паузи процедури перемикання моделі (ТЗ §6.1, §5.4.1).
MODEL_SWAP_REASON: Final = "MODEL_SWAP"
# Статуси, у яких запис кроку 4 `MODEL_SWAP` не робиться: бот зупинений, або вихід з цього статусу — лише людина.
_NO_SWAP_WRITE: Final = ("STOPPED", "ERROR", "EMERGENCY_STOP")


async def write_model_swap(
    session: AsyncSession,
    bot_id: uuid.UUID,
    *,
    from_model: str,
    to_model: str,
    now_ms_value: int | None = None,
) -> int | None:
    """Крок 4 `MODEL_SWAP` (ТЗ §5.4.1, b2 §7): `model_version` ← `to_model`, pending ← NULL, `previous_model_version`
    ← `from_model`, `version + 1` — одним записом (інакше гард `ctb_bot_model_guard` відмовить).

    Лише якщо модель бота — досі `from_model`, pending — досі `to_model`, бот у паузі `MODEL_SWAP` (її ставить крок 1)
    і не `STOPPED` / `ERROR` / `EMERGENCY_STOP`. Інакше рядок не змінено й повертається `None` (бота змінили після
    перевірки: людина, Emergency Stop, ескалація). Статус і причини не чіпає: `MODEL_SWAP` знімає крок 5."""
    if from_model == to_model:
        raise ValueError("перемикання на ту саму модель")
    version = (
        await session.execute(
            update(Bot)
            .where(
                Bot.id == bot_id,
                Bot.model_version == from_model,
                Bot.pending_model_version == to_model,
                Bot.status.not_in(_NO_SWAP_WRITE),
                Bot.pause_reasons.contains([MODEL_SWAP_REASON]),
            )
            .values(
                model_version=to_model,
                pending_model_version=None,
                previous_model_version=from_model,
                version=Bot.version + 1,
                updated_at_ms=_now(now_ms_value),
            )
            .returning(Bot.version)
        )
    ).scalar_one_or_none()
    return None if version is None else int(version)
