"""Таблиці торгового ядра: боти, сигнали, ордери, події ордерів, fills, позиції, журнал рішень.

ТЗ §6.1–§6.3, §7, §9, §15; T0.4. Інваріанти, які тримає сама БД (а не лише код):
- один не-`STOPPED` бот на `(account_id, symbol)` (ТЗ §6.2); `PAUSED` завжди має причину, `RUNNING` — жодної;
- один сигнал на свічку `UNIQUE(bot_id, entry_candle_open_time_ms)`; фічі — лише зі свічки до входу;
- `client_order_id UNIQUE` у форматі `tb` + `HOST_ID` + uuid4 hex (36 символів, ТЗ §7.2); порожній лише в ордерів,
  створених самою біржею (`origin = 'EXCHANGE'`: спрацювання TP/SL позиції, ліквідація, ADL);
- один вхідний ордер на сигнал (частковий `UNIQUE(signal_id) WHERE NOT reduce_only`);
- вхідний ордер бота (`origin = 'BOT'`) має сигнал у **кожному** режимі; ручні тестові входи (`MANUAL_TEST`) — лише
  не в Live; імпортовані (`ORPHAN`) та біржові (`EXCHANGE`) ордери не можуть бути у `CREATED`/`SUBMITTING`;
- `fills.exec_id UNIQUE` (дедуплікація WS/REST); fill має символ і сторону свого ордера;
- одна відкрита позиція на `(account_id, symbol)` (one-way mode, ТЗ §0); символ — канонічний (`SYMBOL_RE`);
- режим і акаунт бота, ордера, fill і позиції збігаються (складені FK до `(id, account_id, mode)`);
- тригери міграції: `order_events` — append-only; в `orders` ідентичність ордера незмінна, з термінального стану
  переходів немає, DELETE заборонений; у `bots` акаунт/режим/символ незмінні, а `STOPPED` неможливий, поки
  в бота є відкрита позиція або нетермінальні ордери;
- `bot_starts` (T5.1) — append-only журнал стартів; старт Live — лише з одноразовим свіжим підтвердженням людини,
  прив'язаним до бота й моделі.
Граф переходів станів ордера — `trading/order_state.py` (T3.1), не тут.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any, Final

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from app.core.clock import CLOCK_DRIFT_LIMIT_MS
from app.core.db import MODES, Base, CreatedMs, Money, TimeMs, enum_check, sql_list, symbol_check
from app.exchange.types import CLIENT_ORDER_ID_RE

# --- Бот (ТЗ §6.1) ---
BOT_STATUSES: tuple[str, ...] = (
    "STOPPED",
    "STARTING",
    "RUNNING",
    "PAUSED",
    "RECONCILING",
    "ERROR",
    "EMERGENCY_STOP",
)
PAUSE_REASONS: tuple[str, ...] = (
    "DAILY_LOSS",
    "COOLDOWN",
    "DATA_GAP",
    "INSTRUMENT_NOT_TRADING",
    "MODEL_SWAP",
    "DRIFT",
    "MODEL_UNDERPERFORMS",
    "UNKNOWN_POSITION",
    "FOREIGN_HOST_ORDERS",
    "LEVERAGE_MISMATCH",
    "MANUAL",
)

# --- Сигнал (ТЗ §5.5, §6.3) ---
# Допуск розбіжності локального годинника з біржею (ТЗ §4.3: більше 1 с — блок нових входів). Міграція 0001 має
# те саме число літералом: зміна ліміту потребує нової міграції CHECK `computed_after_entry_open`.
CLOCK_TOLERANCE_MS = CLOCK_DRIFT_LIMIT_MS
DIRECTIONS: tuple[str, ...] = ("LONG", "SHORT")
PREDICTIONS: tuple[str, ...] = ("LONG", "SHORT", "NONE")
SIGNAL_DECISIONS: tuple[str, ...] = ("ENTER", "SKIP")
SIGNAL_STATUSES: tuple[str, ...] = ("NEW", "EXECUTING", "DONE", "EXPIRED_UNEXECUTED")

# --- Ордер (ТЗ §7.1) ---
ORDER_STATES: tuple[str, ...] = (
    "CREATED",
    "SUBMITTING",
    "OPEN",
    "PARTIALLY_FILLED",
    "FILLED",
    "PENDING_CANCEL",
    "CANCELED",
    "REJECTED",
    "EXPIRED",
    "SUBMISSION_UNKNOWN",
)
ORDER_TERMINAL_STATES: tuple[str, ...] = ("FILLED", "CANCELED", "REJECTED", "EXPIRED")
# Ознака виходу, для якої БД тримає «один нетермінальний на позицію» (T5.3, b2 §6).
# `TIME_STOP` — вихід за часом (один нетермінальний на позицію). `MANUAL_CLOSE` — кнопка закриття позиції
# (T6.2): теж `reduceOnly`, індекс time-stop його не чіпає.
ORDER_EXIT_REASONS: tuple[str, ...] = ("TIME_STOP", "MANUAL_CLOSE")
ORDER_SIDES: tuple[str, ...] = ("BUY", "SELL")
ORDER_TYPES: tuple[str, ...] = ("MARKET", "LIMIT")
EVENT_SOURCES: tuple[str, ...] = ("WS", "REST", "LOCAL")
# Походження ордера: BOT — цикл бота (вхід — лише з сигналом); MANUAL_TEST — `[Test Long]`/`[Test Short]` у
# Demo/Testnet (ТЗ §16); ORPHAN — ордер з нашим `HOST_ID`, знайдений при звірці (ТЗ §11.4); EXCHANGE — створений
# біржею (спрацювання TP/SL позиції, ліквідація, ADL) і відомий лише з WS/REST.
ORDER_ORIGINS: tuple[str, ...] = ("BOT", "MANUAL_TEST", "ORPHAN", "EXCHANGE")
# Формат `clientOrderId` (`tb` + HOST_ID + uuid4 hex, 36 символів, ТЗ §7.2) — `CLIENT_ORDER_ID_RE` з
# `app/exchange/types.py` (єдине джерело для CHECK і для `PlaceOrderRequest`).

# --- Запит на перемикання моделі бота (T5.4, міграція 0014) ---
BOT_MODEL_SWAP_KINDS: tuple[str, ...] = ("SET", "ROLLBACK")

# --- Позиція (ТЗ §9, §11.4) ---
POSITION_STATUSES: tuple[str, ...] = ("OPEN", "CLOSED", "CLOSED_EXTERNALLY")
PROTECTION_STATUSES: tuple[str, ...] = ("ENTRY_FILLED_UNPROTECTED", "PROTECTED")

# --- Журнал рішень (ТЗ §5.7, §6.3) ---
DECISION_STAGES: tuple[str, ...] = ("SIGNAL", "RISK", "ORDER", "RESULT")
REASON_CODE_RE = "^[A-Z][A-Z0-9_]*$"


class Bot(Base):
    """Бот: один символ на одному акаунті. `version` — optimistic concurrency (ТЗ §6.4)."""

    __tablename__ = "bots"
    __table_args__ = (
        enum_check("status", BOT_STATUSES),
        enum_check("mode", MODES),
        symbol_check(),
        CheckConstraint("timeframe ~ '^[0-9]+(m|h|d|w)$'", name="timeframe_format"),
        CheckConstraint(f"pause_reasons <@ ARRAY{list(PAUSE_REASONS)}::text[]", name="pause_reasons_known"),
        CheckConstraint("status <> 'PAUSED' OR cardinality(pause_reasons) > 0", name="paused_has_reason"),
        CheckConstraint("status <> 'RUNNING' OR cardinality(pause_reasons) = 0", name="running_has_no_reason"),
        CheckConstraint(
            "pending_model_version IS NULL OR pending_model_version IS DISTINCT FROM model_version",
            name="pending_model_differs",
        ),
        CheckConstraint(
            "previous_model_version IS NULL OR previous_model_version IS DISTINCT FROM model_version",
            name="previous_model_differs",
        ),
        # Pending не живе в `STOPPED`: інакше переживе новий старт і виконається за старим підтвердженням Live
        # (рішення 0047, доповнення 2026-12-03; міграція 0015).
        CheckConstraint("status <> 'STOPPED' OR pending_model_version IS NULL", name="stopped_has_no_pending"),
        CheckConstraint("version >= 1", name="version_positive"),
        ForeignKeyConstraint(["account_id", "mode"], ["exchange_accounts.id", "exchange_accounts.mode"]),
        UniqueConstraint("id", "account_id", "mode"),
        UniqueConstraint("id", "account_id"),
        Index(
            "uq_bots_account_id_symbol_active",
            "account_id",
            "symbol",
            unique=True,
            postgresql_where=text("status <> 'STOPPED'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()")
    )
    account_id: Mapped[uuid.UUID]
    # Режим фіксується при створенні й дорівнює режиму акаунта (ТЗ §13).
    mode: Mapped[str] = mapped_column(Text)
    symbol: Mapped[str] = mapped_column(Text)
    timeframe: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, default="STOPPED", server_default=text("'STOPPED'"))
    pause_reasons: Mapped[list[str]] = mapped_column(ARRAY(Text), default=list, server_default=text("'{}'"))
    model_version: Mapped[str | None] = mapped_column(Text, ForeignKey("models.model_version"))
    pending_model_version: Mapped[str | None] = mapped_column(Text, ForeignKey("models.model_version"))
    # Модель до останнього `MODEL_SWAP` (T5.4, міграція 0014): відкат однією дією кладе її в pending. Активний бот
    # змінює модель лише на pending і тим самим записом запам'ятовує стару тут (гард `ctb_bot_model_guard`).
    previous_model_version: Mapped[str | None] = mapped_column(Text, ForeignKey("models.model_version"))
    config: Mapped[dict[str, Any]] = mapped_column(default=dict, server_default=text("'{}'"))
    version: Mapped[int] = mapped_column(default=1, server_default=text("1"))
    created_at_ms: Mapped[CreatedMs]
    updated_at_ms: Mapped[CreatedMs]


class BotStart(Base):
    """Старт бота людиною (`STOPPED → STARTING`, T5.1, рішення 0045). Append-only, рядок на кожен старт.

    Live — лише з `confirmed_audit_id`: підтверджений запис `audit_log` з дією `bot.start.live` саме для цього бота
    (`bot_id`) і моделі (`target` = `model_version`), не старший за 10 хв за часом БД (тригер
    `ctb_require_confirmed_audit('bot.start.live', 'bot_start')`, міграція 0012). Вихід бота зі `STOPPED` в активний
    статус — лише з рядком цієї таблиці в тій самій транзакції (гард `ctb_bot_start_guard`).
    `UNIQUE (confirmed_audit_id)`: один запис — один старт (колонка в `bots` не годилась би: перезаписується, і один
    запис дозволив би безліч перезапусків). Режим і акаунт — бота (складений FK).
    """

    __tablename__ = "bot_starts"
    __table_args__ = (
        enum_check("mode", MODES),
        CheckConstraint("mode <> 'live' OR confirmed_audit_id IS NOT NULL", name="live_requires_confirmation"),
        ForeignKeyConstraint(["bot_id", "account_id", "mode"], ["bots.id", "bots.account_id", "bots.mode"]),
        UniqueConstraint("confirmed_audit_id"),
        Index("ix_bot_starts_bot_id_started_at_ms", "bot_id", "started_at_ms"),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    bot_id: Mapped[uuid.UUID]
    account_id: Mapped[uuid.UUID]
    mode: Mapped[str] = mapped_column(Text)
    model_version: Mapped[str] = mapped_column(Text, ForeignKey("models.model_version"))
    confirmed_audit_id: Mapped[int | None] = mapped_column(ForeignKey("audit_log.id"))
    started_at_ms: Mapped[TimeMs]


class BotModelSwap(Base):
    """Запит людини на перемикання моделі бота (T5.4 1/3, рішення 0047, ТЗ §5.4.1). Append-only, рядок на запит.

    `kind` — `SET` (призначити pending) або `ROLLBACK` (pending ← `bots.previous_model_version`); `model_version` —
    нова модель (pending), `from_model_version` — модель бота в момент запиту. Live — лише з `confirmed_audit_id`:
    підтверджений `audit_log` `bot.model.swap.live` цього бота (`bot_id`) і нової моделі (`target`), не старший за
    10 хв за часом БД (тригер `ctb_require_confirmed_audit('bot.model.swap.live', 'bot_start')`, міграція 0014).
    `UNIQUE (confirmed_audit_id)`: один запис — один запит. Live-бот отримує pending лише з рядком цієї таблиці в тій
    самій транзакції (гард `ctb_bot_model_guard`). Саме перемикання — процедура `MODEL_SWAP` на межі свічки (T5.4 2/3).
    """

    __tablename__ = "bot_model_swaps"
    __table_args__ = (
        enum_check("mode", MODES),
        enum_check("kind", BOT_MODEL_SWAP_KINDS),
        CheckConstraint("mode <> 'live' OR confirmed_audit_id IS NOT NULL", name="live_requires_confirmation"),
        CheckConstraint("model_version <> from_model_version", name="model_changes"),
        ForeignKeyConstraint(["bot_id", "account_id", "mode"], ["bots.id", "bots.account_id", "bots.mode"]),
        UniqueConstraint("confirmed_audit_id"),
        Index("ix_bot_model_swaps_bot_id_requested_at_ms", "bot_id", "requested_at_ms"),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    bot_id: Mapped[uuid.UUID]
    account_id: Mapped[uuid.UUID]
    mode: Mapped[str] = mapped_column(Text)
    kind: Mapped[str] = mapped_column(Text)
    model_version: Mapped[str] = mapped_column(Text, ForeignKey("models.model_version"))
    from_model_version: Mapped[str] = mapped_column(Text, ForeignKey("models.model_version"))
    confirmed_audit_id: Mapped[int | None] = mapped_column(ForeignKey("audit_log.id"))
    requested_at_ms: Mapped[TimeMs]


class Signal(Base):
    """Сигнал на свічку `t` (ТЗ §5.5). Записується лише коли первинна стратегія дала кандидата."""

    __tablename__ = "signals"
    __table_args__ = (
        enum_check("primary_signal", DIRECTIONS),
        enum_check("prediction", PREDICTIONS),
        enum_check("decision", SIGNAL_DECISIONS),
        enum_check("status", SIGNAL_STATUSES),
        # Look-ahead: фічі рахуються лише зі свічки, що закрилася до відкриття свічки входу.
        CheckConstraint("features_candle_open_time_ms < entry_candle_open_time_ms", name="features_before_entry"),
        # Розрахунок — після відкриття свічки входу, з допуском розбіжності годинника (ТЗ §4.3).
        CheckConstraint(
            f"computed_at_ms >= entry_candle_open_time_ms - {CLOCK_TOLERANCE_MS}", name="computed_after_entry_open"
        ),
        CheckConstraint("probability IS NULL OR (probability >= 0 AND probability <= 1)", name="probability_range"),
        CheckConstraint("max_hold_bars IS NULL OR max_hold_bars > 0", name="max_hold_bars_positive"),
        CheckConstraint("reference_price IS NULL OR reference_price > 0", name="reference_price_positive"),
        CheckConstraint("entry_atr IS NULL OR entry_atr > 0", name="entry_atr_positive"),
        UniqueConstraint("bot_id", "entry_candle_open_time_ms"),
        # Ціль FK ордерів/позицій: сигнал належить тому самому боту.
        UniqueConstraint("id", "bot_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()")
    )
    bot_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("bots.id"))
    entry_candle_open_time_ms: Mapped[TimeMs]
    features_candle_open_time_ms: Mapped[TimeMs]
    computed_at_ms: Mapped[TimeMs]
    feature_schema_hash: Mapped[str] = mapped_column(Text)
    model_version: Mapped[str] = mapped_column(Text, ForeignKey("models.model_version"))
    primary_signal: Mapped[str] = mapped_column(Text)
    prediction: Mapped[str] = mapped_column(Text)
    # Калібрована ймовірність TP і очікувана вигода в ATR (ТЗ §5.5.1); для `rule_only` — NULL.
    probability: Mapped[Decimal | None]
    expected_edge_atr: Mapped[Decimal | None]
    decision: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, default="NEW", server_default=text("'NEW'"))
    # Числа входу (T5.3, міграція 0013): `max_hold_bars` — лише на `ENTER` (min(налаштування бота, `horizon_bars`),
    # `risk.limits.bot_max_hold_bars`), його копіює позиція входу; `reference_price` — `open[t]`, `entry_atr` —
    # ATR(t-1), ті самі, що пішли в gate. Порожні — сигнали до міграції.
    max_hold_bars: Mapped[int | None]
    reference_price: Mapped[Decimal | None]
    entry_atr: Mapped[Decimal | None]
    created_at_ms: Mapped[CreatedMs]
    updated_at_ms: Mapped[CreatedMs]


class Position(Base):
    """Позиція бота (ТЗ §9). Розмір, середня ціна і PnL — з `fills`; поля тут — кеш для звірки та UI."""

    __tablename__ = "positions"
    __table_args__ = (
        enum_check("mode", MODES),
        enum_check("side", DIRECTIONS),
        enum_check("status", POSITION_STATUSES),
        enum_check("protection_status", PROTECTION_STATUSES),
        CheckConstraint("qty >= 0", name="qty_non_negative"),
        CheckConstraint("status <> 'OPEN' OR qty > 0", name="open_has_qty"),
        CheckConstraint("status <> 'OPEN' OR protection_status IS NOT NULL", name="open_has_protection_status"),
        CheckConstraint(
            "protection_status IS DISTINCT FROM 'ENTRY_FILLED_UNPROTECTED' OR unprotected_since_ms IS NOT NULL",
            name="unprotected_has_since",
        ),
        # Порядку opened/closed не вимагаємо: час відкриття може бути локальним, а закриття — біржовим, і
        # невдалий UPDATE на CLOSED_EXTERNALLY залишив би позицію «відкритою» в БД.
        CheckConstraint("(status = 'OPEN') = (closed_at_ms IS NULL)", name="closed_iff_not_open"),
        symbol_check(),
        CheckConstraint("entry_price IS NULL OR entry_price > 0", name="entry_price_positive"),
        CheckConstraint("sl_price IS NULL OR sl_price > 0", name="sl_price_positive"),
        CheckConstraint("tp_price IS NULL OR tp_price > 0", name="tp_price_positive"),
        CheckConstraint("entry_atr IS NULL OR entry_atr > 0", name="entry_atr_positive"),
        CheckConstraint("max_hold_bars IS NULL OR max_hold_bars > 0", name="max_hold_bars_positive"),
        CheckConstraint("version >= 1", name="version_positive"),
        ForeignKeyConstraint(["bot_id", "account_id", "mode"], ["bots.id", "bots.account_id", "bots.mode"]),
        ForeignKeyConstraint(["signal_id", "bot_id"], ["signals.id", "signals.bot_id"]),
        UniqueConstraint("id", "account_id", "mode"),
        # Закриті угоди бота без оцінки коридору (T5.8) — на кожному вході.
        Index("ix_positions_bot_id", "bot_id"),
        Index(
            "uq_positions_account_id_symbol_open",
            "account_id",
            "symbol",
            unique=True,
            postgresql_where=text("status = 'OPEN'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()")
    )
    bot_id: Mapped[uuid.UUID]
    account_id: Mapped[uuid.UUID]
    mode: Mapped[str] = mapped_column(Text)
    symbol: Mapped[str] = mapped_column(Text)
    side: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, default="OPEN", server_default=text("'OPEN'"))
    qty: Mapped[Money]
    entry_price: Mapped[Decimal | None]
    sl_price: Mapped[Decimal | None]
    tp_price: Mapped[Decimal | None]
    sl_trigger_by: Mapped[str | None] = mapped_column(Text)
    tp_trigger_by: Mapped[str | None] = mapped_column(Text)
    protection_status: Mapped[str | None] = mapped_column(Text)
    unprotected_since_ms: Mapped[int | None]
    # ATR(t-1), зафіксований на момент входу (ТЗ §6.6), і time-stop у барах (≤ horizon_bars моделі).
    entry_atr: Mapped[Decimal | None]
    max_hold_bars: Mapped[int | None]
    signal_id: Mapped[uuid.UUID | None]
    model_version: Mapped[str | None] = mapped_column(Text, ForeignKey("models.model_version"))
    realized_pnl: Mapped[Decimal | None]
    close_reason: Mapped[str | None] = mapped_column(Text)
    opened_at_ms: Mapped[TimeMs]
    closed_at_ms: Mapped[int | None]
    version: Mapped[int] = mapped_column(default=1, server_default=text("1"))
    updated_at_ms: Mapped[CreatedMs]


class Order(Base):
    """Ордер (ТЗ §7). Запис у `SUBMITTING` комітиться до мережевого виклику (write-ahead).

    `origin` — походження (`ORDER_ORIGINS`). `bot_id` порожній лише для `ORPHAN`/`EXCHANGE`; `client_order_id`
    порожній лише для `EXCHANGE` (біржа створює ордер сама, напр. при спрацюванні SL позиції — fill такого ордера
    все одно записується у `fills`, бо PnL рахується лише з них). `filled_qty` — кеш суми `fills.qty`.
    Обмежень на поєднання стану й `filled_qty` немає: fill з WS може прийти раніше за відповідь REST.
    """

    __tablename__ = "orders"
    __table_args__ = (
        enum_check("mode", MODES),
        enum_check("state", ORDER_STATES),
        enum_check("side", ORDER_SIDES),
        enum_check("order_type", ORDER_TYPES),
        enum_check("origin", ORDER_ORIGINS),
        symbol_check(),
        CheckConstraint(f"client_order_id ~ '{CLIENT_ORDER_ID_RE}'", name="client_order_id_format"),
        CheckConstraint("client_order_id IS NOT NULL OR origin = 'EXCHANGE'", name="client_order_id_required"),
        CheckConstraint("qty > 0", name="qty_positive"),
        CheckConstraint("filled_qty >= 0 AND filled_qty <= qty", name="filled_qty_range"),
        CheckConstraint("price IS NULL OR price > 0", name="price_positive"),
        CheckConstraint("order_type <> 'LIMIT' OR price IS NOT NULL", name="limit_has_price"),
        CheckConstraint("sl_price IS NULL OR sl_price > 0", name="sl_price_positive"),
        CheckConstraint("tp_price IS NULL OR tp_price > 0", name="tp_price_positive"),
        CheckConstraint("bot_id IS NOT NULL OR origin IN ('ORPHAN', 'EXCHANGE')", name="bot_required"),
        # Інакше складений FK (signal_id, bot_id) з NULL у bot_id не перевірявся б (MATCH SIMPLE).
        CheckConstraint("signal_id IS NULL OR bot_id IS NOT NULL", name="signal_requires_bot"),
        # Вхід бота — лише з сигналом, однаково в Demo, Testnet і Live (один код, AGENTS.md інваріант 4).
        CheckConstraint("origin <> 'BOT' OR reduce_only OR signal_id IS NOT NULL", name="bot_entry_has_signal"),
        CheckConstraint(
            "origin <> 'MANUAL_TEST' OR (mode <> 'live' AND signal_id IS NULL)", name="manual_test_not_live"
        ),
        # Імпортований/біржовий ордер уже існує на біржі: його не можна «відправити» в обхід циклу бота й RiskGate.
        CheckConstraint(
            "origin NOT IN ('ORPHAN', 'EXCHANGE')"
            " OR (state NOT IN ('CREATED', 'SUBMITTING') AND signal_id IS NULL AND exchange_order_id IS NOT NULL)",
            name="imported_not_submittable",
        ),
        CheckConstraint("version >= 1", name="version_positive"),
        # Ознака виходу за часом (T5.3): лише вихід `reduceOnly` своєї позиції; незмінна (тригер міграції 0013).
        CheckConstraint(
            f"exit_reason IS NULL OR (exit_reason IN {sql_list(ORDER_EXIT_REASONS)}"
            " AND reduce_only AND position_id IS NOT NULL)",
            name="exit_reason",
        ),
        ForeignKeyConstraint(["account_id", "mode"], ["exchange_accounts.id", "exchange_accounts.mode"]),
        ForeignKeyConstraint(["bot_id", "account_id", "mode"], ["bots.id", "bots.account_id", "bots.mode"]),
        ForeignKeyConstraint(["signal_id", "bot_id"], ["signals.id", "signals.bot_id"]),
        ForeignKeyConstraint(
            ["position_id", "account_id", "mode"], ["positions.id", "positions.account_id", "positions.mode"]
        ),
        UniqueConstraint("client_order_id"),
        UniqueConstraint("account_id", "exchange_order_id"),
        # Цілі складених FK: fill — того самого акаунта, режиму, символу й сторони; рішення — того самого бота.
        UniqueConstraint("id", "account_id", "mode", "symbol", "side", name="uq_orders_fill_target"),
        UniqueConstraint("id", "bot_id"),
        Index("uq_orders_signal_id_entry", "signal_id", unique=True, postgresql_where=text("NOT reduce_only")),
        Index(
            "ix_orders_bot_id_active",
            "bot_id",
            postgresql_where=text(f"state NOT IN {sql_list(ORDER_TERMINAL_STATES)}"),
        ),
        # Один нетермінальний time-stop-вихід на позицію (інваріант 11, b2 §6). Виходи PPM і Emergency Stop без
        # ознаки сюди не потрапляють: ширший індекс на всі `reduce_only` заборонений (b2 §6).
        Index(
            "uq_orders_time_stop_position_active",
            "position_id",
            unique=True,
            postgresql_where=text(f"exit_reason = 'TIME_STOP' AND state NOT IN {sql_list(ORDER_TERMINAL_STATES)}"),
        ),
        # Один підтверджений запис аудиту — один ордер людини (тест-вхід або закриття). Порожнє — ордери бота,
        # повтори виходу і тестові вставки без API.
        Index(
            "uq_orders_confirmed_audit_id",
            "confirmed_audit_id",
            unique=True,
            postgresql_where=text("confirmed_audit_id IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()")
    )
    account_id: Mapped[uuid.UUID]
    mode: Mapped[str] = mapped_column(Text)
    bot_id: Mapped[uuid.UUID | None]
    origin: Mapped[str] = mapped_column(Text, default="BOT", server_default=text("'BOT'"))
    signal_id: Mapped[uuid.UUID | None]
    position_id: Mapped[uuid.UUID | None]
    client_order_id: Mapped[str | None] = mapped_column(Text)
    exchange_order_id: Mapped[str | None] = mapped_column(Text)
    symbol: Mapped[str] = mapped_column(Text)
    side: Mapped[str] = mapped_column(Text)
    order_type: Mapped[str] = mapped_column(Text)
    reduce_only: Mapped[bool]
    time_in_force: Mapped[str | None] = mapped_column(Text)
    qty: Mapped[Money]
    price: Mapped[Decimal | None]
    sl_price: Mapped[Decimal | None]
    tp_price: Mapped[Decimal | None]
    state: Mapped[str] = mapped_column(Text, default="CREATED", server_default=text("'CREATED'"))
    filled_qty: Mapped[Decimal] = mapped_column(default=Decimal(0), server_default=text("0"))
    reject_code: Mapped[str | None] = mapped_column(Text)
    reject_reason: Mapped[str | None] = mapped_column(Text)
    exit_reason: Mapped[str | None] = mapped_column(Text)
    # Підтвердження людини для ордера з API (T6.2): `bot.manual_test` або `position.close`. Порожнє — не з діалогу.
    confirmed_audit_id: Mapped[int | None] = mapped_column(ForeignKey("audit_log.id"))
    version: Mapped[int] = mapped_column(default=1, server_default=text("1"))
    created_at_ms: Mapped[CreatedMs]
    updated_at_ms: Mapped[CreatedMs]
    submitted_at_ms: Mapped[int | None]


# Ключ `order_events.payload` переходу в `SUBMISSION_UNKNOWN`: код відповіді біржі поза переліком відмов (T3.14).
EXCHANGE_CODE_KEY: Final = "exchange_code"


class OrderEvent(Base):
    """Append-only журнал переходів ордера (ТЗ §7.2). `from_state` порожній лише для першого запису."""

    __tablename__ = "order_events"
    __table_args__ = (
        CheckConstraint(f"from_state IS NULL OR from_state IN {sql_list(ORDER_STATES)}", name="from_state"),
        enum_check("to_state", ORDER_STATES),
        enum_check("source", EVENT_SOURCES),
        Index("ix_order_events_order_id_id", "order_id", "id"),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    order_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("orders.id"))
    from_state: Mapped[str | None] = mapped_column(Text)
    to_state: Mapped[str] = mapped_column(Text)
    source: Mapped[str] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    payload: Mapped[dict[str, Any] | None]
    ts_ms: Mapped[CreatedMs]


class Fill(Base):
    """Виконання (ТЗ §7.2). Дедуплікація за `exec_id`: та сама подія приходить і з WS, і з REST.

    Комісія може бути від'ємною (rebate мейкера).
    """

    __tablename__ = "fills"
    __table_args__ = (
        enum_check("mode", MODES),
        enum_check("side", ORDER_SIDES),
        CheckConstraint("char_length(exec_id) > 0", name="exec_id_not_empty"),
        CheckConstraint("price > 0", name="price_positive"),
        CheckConstraint("qty > 0", name="qty_positive"),
        symbol_check(),
        ForeignKeyConstraint(
            ["order_id", "account_id", "mode", "symbol", "side"],
            ["orders.id", "orders.account_id", "orders.mode", "orders.symbol", "orders.side"],
            name="fk_fills_order",
        ),
        UniqueConstraint("exec_id"),
        Index("ix_fills_order_id", "order_id"),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    exec_id: Mapped[str] = mapped_column(Text)
    order_id: Mapped[uuid.UUID]
    account_id: Mapped[uuid.UUID]
    mode: Mapped[str] = mapped_column(Text)
    symbol: Mapped[str] = mapped_column(Text)
    side: Mapped[str] = mapped_column(Text)
    price: Mapped[Money]
    qty: Mapped[Money]
    fee: Mapped[Money]
    fee_currency: Mapped[str] = mapped_column(Text)
    is_maker: Mapped[bool | None]
    ts_ms: Mapped[TimeMs]
    created_at_ms: Mapped[CreatedMs]


class DecisionLog(Base):
    """Журнал рішень: сигнал → ризик-рішення → ордер → результат (ТЗ §5.7, §6.3)."""

    __tablename__ = "decision_log"
    __table_args__ = (
        enum_check("stage", DECISION_STAGES),
        CheckConstraint(f"reason_code IS NULL OR reason_code ~ '{REASON_CODE_RE}'", name="reason_code_format"),
        CheckConstraint("probability IS NULL OR (probability >= 0 AND probability <= 1)", name="probability_range"),
        ForeignKeyConstraint(["signal_id", "bot_id"], ["signals.id", "signals.bot_id"]),
        # Ордер рішення належить тому самому боту.
        ForeignKeyConstraint(["order_id", "bot_id"], ["orders.id", "orders.bot_id"]),
        Index("ix_decision_log_bot_id_ts_ms", "bot_id", "ts_ms"),
        # Рядок RISK/APPROVE вхідного ордера — знаменник R коридору (T5.8).
        Index("ix_decision_log_order_id", "order_id"),
        # Один рядок slippage на ордер (інваріант 11, T5.3): повтор свічки не дублює рядок і не спотворює середні T5.8.
        Index(
            "uq_decision_log_order_id_slippage",
            "order_id",
            unique=True,
            postgresql_where=text("slippage_atr IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    bot_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("bots.id"))
    signal_id: Mapped[uuid.UUID | None]
    order_id: Mapped[uuid.UUID | None]
    stage: Mapped[str] = mapped_column(Text)
    decision: Mapped[str] = mapped_column(Text)
    reason_code: Mapped[str | None] = mapped_column(Text)
    probability: Mapped[Decimal | None]
    expected_edge_atr: Mapped[Decimal | None]
    # Фактичний slippage (вхід або вихід) у частках ATR (ТЗ §5.5.1).
    slippage_atr: Mapped[Decimal | None]
    details: Mapped[dict[str, Any] | None]
    ts_ms: Mapped[CreatedMs]


# --- Коридор результатів (ТЗ §5.7, T5.8, рішення 0049) ---
# `NO_CORRIDOR` — угода механічного артефакту: R і серія без порогу й паузи (T5.18, рішення 0065).
TRADE_RESULT_OUTCOMES: tuple[str, ...] = ("MEASURED", "UNMEASURABLE", "NO_CORRIDOR")


class BotTradeResultRow(Base):
    """Оцінка закритої угоди бота за коридором моделі (`app/trading/corridor.py`). Append-only (тригер міграції 0016).

    Один рядок на позицію (PK) і один виміряний рядок на крок серії `(bot_id, model_version, n_trades)`: повтор свічки
    чи другий екземпляр циклу не дублює оцінку і не роздвоює серію (інваріант 11). Поля серії — стан після цієї угоди;
    `UNMEASURABLE` (немає `loss_per_unit`, виконаної кількості чи PnL) серію не змінює — поля серії порожні.
    """

    __tablename__ = "bot_trade_results"
    __table_args__ = (
        enum_check("mode", MODES),
        enum_check("outcome", TRADE_RESULT_OUTCOMES),
        CheckConstraint(
            "(outcome = 'MEASURED') = (r_multiple IS NOT NULL AND n_trades IS NOT NULL AND cum_r IS NOT NULL"
            " AND loss_streak IS NOT NULL AND threshold_cum_r IS NOT NULL)",
            name="measured_has_series",
        ),
        CheckConstraint(
            "outcome <> 'UNMEASURABLE' OR (r_multiple IS NULL AND n_trades IS NULL AND cum_r IS NULL"
            " AND loss_streak IS NULL AND threshold_cum_r IS NULL)",
            name="unmeasurable_has_no_series",
        ),
        CheckConstraint(
            "outcome <> 'NO_CORRIDOR' OR (r_multiple IS NOT NULL AND n_trades IS NOT NULL AND cum_r IS NOT NULL"
            " AND loss_streak IS NOT NULL AND threshold_cum_r IS NULL AND max_loss_streak IS NULL"
            " AND NOT below_corridor AND NOT streak_exceeded AND NOT paused AND mode IN ('demo', 'testnet'))",
            name="no_corridor_has_no_threshold",
        ),
        CheckConstraint("outcome <> 'MEASURED' OR max_loss_streak IS NOT NULL", name="measured_has_max_loss_streak"),
        CheckConstraint("n_trades IS NULL OR n_trades > 0", name="n_trades_positive"),
        CheckConstraint("loss_streak IS NULL OR loss_streak >= 0", name="loss_streak_non_negative"),
        CheckConstraint("max_loss_streak >= 0", name="max_loss_streak_non_negative"),
        CheckConstraint("NOT paused OR mode IN ('demo', 'live')", name="paused_only_demo_live"),
        # Бот і позиція — того самого акаунта й режиму.
        ForeignKeyConstraint(["bot_id", "account_id", "mode"], ["bots.id", "bots.account_id", "bots.mode"]),
        ForeignKeyConstraint(
            ["position_id", "account_id", "mode"], ["positions.id", "positions.account_id", "positions.mode"]
        ),
        Index(
            "uq_bot_trade_results_series_step",
            "bot_id",
            "model_version",
            "n_trades",
            unique=True,
            postgresql_where=text("outcome <> 'UNMEASURABLE'"),
        ),
    )

    position_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    # Порядок оцінки (для читання серії й UI); серія ведеться за `n_trades`.
    id: Mapped[int] = mapped_column(Identity(always=True), unique=True)
    bot_id: Mapped[uuid.UUID]
    account_id: Mapped[uuid.UUID]
    mode: Mapped[str] = mapped_column(Text)
    model_version: Mapped[str] = mapped_column(Text, ForeignKey("models.model_version"))
    outcome: Mapped[str] = mapped_column(Text)
    # R угоди: чистий PnL / (`loss_per_unit` × виконана кількість входу) — знаменник бектесту; для
    # `CLOSED_EXTERNALLY` — `min(R, −1)` (рішення 0049 п. 2), R з PnL — у `details.r_from_pnl`.
    r_multiple: Mapped[Decimal | None]
    n_trades: Mapped[int | None]
    cum_r: Mapped[Decimal | None]
    loss_streak: Mapped[int | None]
    # Поріг кроку: `p5_cum_r[N]`, після кінця коридору — останній.
    threshold_cum_r: Mapped[Decimal | None]
    # Порожнє — коридору немає (механічний артефакт, міграція 0021).
    max_loss_streak: Mapped[int | None]
    below_corridor: Mapped[bool]
    streak_exceeded: Mapped[bool]
    # Оцінка вимагала паузи `MODEL_UNDERPERFORMS` (порушення в Demo чи Live); причина могла вже стояти —
    # `add_pause_reason` у тій самій транзакції її не дублює.
    paused: Mapped[bool]
    details: Mapped[dict[str, Any] | None]
    evaluated_at_ms: Mapped[TimeMs]
