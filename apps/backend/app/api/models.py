"""Таблиці локального API: аудит-журнал `audit_log` (ТЗ §14, §15, T0.4) і ключі ідемпотентності `api_idempotency_keys`
(ТЗ §16, T0.7, рішення `docs/decisions/0007-local-api.md`).

`audit_log` — append-only (тригер у міграції 0001).

Небезпечні дії (запуск Live, послаблення ризиків, вихід з `EMERGENCY_STOP`, затвердження моделі) мають запис тут.
На нього посилається `confirmed_audit_id` у `risk_config`, `emergency_runs`, `models`, `trial_invalidations`,
`bot_starts` (міграція 0012: `bot_id` і `target` = `model_version`, не старший 10 хв), `equity_snapshots` і
`system_state.halt_release_audit_id` (міграція 0010: тригери `ctb_equity_reanchor_guard()`,
`ctb_system_state_guard()`); тригер
`ctb_require_confirmed_audit()` (міграції 0001, 0006) перевіряє, що запис має `confirmed = true` і саме потрібну дію
(`AUDIT_ACTION_*` нижче) для того самого акаунта (`risk_config`, `emergency_runs`), моделі (`models`: `target` =
`model_version`) або спроби (`trial_invalidations`: `target` = id спроби); один запис підтверджує лише одну дію
(`UNIQUE (confirmed_audit_id)` у кожній таблиці).
`confirmed = true` ставить лише API після явного підтвердження людини в UI (T0.7, T6.2) і торговий процес при ручному
перехопленні lock після введення підтвердження в терміналі (`AUDIT_ACTION_FORCE_TAKEOVER`, T0.6).
Секрети в `request`/`result` не пишуться (ТЗ §14).
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import CheckConstraint, Identity, Index, Integer, LargeBinary, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.db import Base, CreatedMs, TimeMs, enum_check

# Дії, які підтверджують небезпечні зміни стану. Ті самі літерали — в аргументах тригерів міграції 0001.
AUDIT_ACTION_RISK_LOOSEN = "risk.config.loosen"
AUDIT_ACTION_EMERGENCY_RELEASE = "emergency.release"
# Запуск Emergency Stop з API (T6.2, рішення 0054 п. 9): без `confirmed` — зупинка лише зменшує ризик.
# На ці записи ніхто не посилається (`confirmed_audit_id` виходу — окремий `emergency.release`).
AUDIT_ACTION_EMERGENCY_STOP = "emergency.stop"
AUDIT_ACTION_EMERGENCY_STOP_ALL = "emergency.stop_all"
AUDIT_ACTION_MODEL_APPROVE = "model.approve"
# Позначка спроби лінії недійсною (T2.6, рішення 0015): лишається в N для DSR, не входить у розкид Sharpe і PBO.
AUDIT_ACTION_TRIAL_INVALIDATE = "trial.invalidate"
# Ручне перехоплення single-instance lock (`python -m app` з прапорцем перехоплення, ТЗ §6.4, T0.6). Пишеться
# до завершення сесії-власника; ні на що не посилається (не підтверджує зміну стану в інших таблицях).
AUDIT_ACTION_FORCE_TAKEOVER = "instance.force_takeover"
# Вихід акаунта з `HALTED` зі скиданням якорів капіталу (T4.2, міграція 0010): `system_state.halt_release_audit_id`
# і перезакріплений знімок `equity_snapshots.confirmed_audit_id`. Лише після `RELEASED` Emergency Stop.
AUDIT_ACTION_RISK_HALTED_RELEASE = "risk.halted.release"
# Ручне перезакріплення якорів при зависанні знімків (`equity_snapshots_stalled`, T4.2, рішення 0029).
AUDIT_ACTION_RISK_ANCHORS_RESET = "risk.anchors.reset"
# Старт Live-бота (T5.1, рішення 0045): `bot_id` — бот, `target` — `model_version`, з якою він стартує.
# `bot_starts.confirmed_audit_id`; не старший за `bot_control.LIVE_START_CONFIRM_MAX_AGE_MS` і одноразовий.
AUDIT_ACTION_BOT_START_LIVE = "bot.start.live"
# Призначення pending-моделі Live-бота або відкат (T5.4, рішення 0047): `bot_id` — бот, `target` — нова
# `model_version`. `bot_model_swaps.confirmed_audit_id`; не старший за `bot_control.LIVE_START_CONFIRM_MAX_AGE_MS` і
# одноразовий.
AUDIT_ACTION_BOT_MODEL_SWAP_LIVE = "bot.model.swap.live"
# Ручне зняття причини паузи «лише вручну» з Live-бота (T6.2): `bot_id` — бот, `target` — `<причина>@<bots.version>`
# у мить підтвердження. Перевіряє `bot_control.release_pause_reason` (не тригер БД): не старший за
# `LIVE_START_CONFIRM_MAX_AGE_MS`; одноразовий, бо зняття змінює `bots.version`.
AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE = "bot.pause_reason.release.live"
# Ручний тестовий вхід Demo/Testnet (T6.2 4/4): `bot_id` — бот, `target` — `LONG`/`SHORT`.
# `orders.confirmed_audit_id`; не старший за 10 хв і одноразовий (тригер міграції 0018).
AUDIT_ACTION_BOT_MANUAL_TEST = "bot.manual_test"
# Закриття позиції з API (T6.2 4/4): `target` — id позиції. Той самий `orders.confirmed_audit_id`.
AUDIT_ACTION_POSITION_CLOSE = "position.close"


class AuditLog(Base):
    __tablename__ = "audit_log"
    __table_args__ = (
        CheckConstraint("char_length(actor) > 0", name="actor_not_empty"),
        CheckConstraint("action ~ '^[a-z][a-z0-9_.]*$'", name="action_format"),
        Index("ix_audit_log_ts_ms", "ts_ms"),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    actor: Mapped[str] = mapped_column(Text)
    action: Mapped[str] = mapped_column(Text)
    # Ціль дії — як дані, без FK: журнал не залежить від інших таблиць (і не створює циклу FK з `models`).
    account_id: Mapped[uuid.UUID | None]
    bot_id: Mapped[uuid.UUID | None]
    # Ідентифікатор цілі, якщо це не акаунт/бот (напр. `model_version` для `model.approve`).
    target: Mapped[str | None] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    # Користувач явно підтвердив небезпечну дію в UI (ТЗ §14).
    confirmed: Mapped[bool] = mapped_column(default=False)
    idempotency_key: Mapped[str | None] = mapped_column(Text)
    request: Mapped[dict[str, Any] | None]
    result: Mapped[dict[str, Any] | None]
    ts_ms: Mapped[CreatedMs]


# Ключі ідемпотентності змінюючих запитів API (`app/api/idempotency.py`). Ті самі значення — у коді middleware.
IDEMPOTENCY_KEY_MIN_LEN = 16
IDEMPOTENCY_KEY_MAX_LEN = 128
IDEMPOTENCY_KEY_RE = f"^[A-Za-z0-9_.:-]{{{IDEMPOTENCY_KEY_MIN_LEN},{IDEMPOTENCY_KEY_MAX_LEN}}}$"
IDEMPOTENCY_METHODS: tuple[str, ...] = ("POST", "PUT", "PATCH", "DELETE")
IDEMPOTENCY_STATUSES: tuple[str, ...] = ("IN_PROGRESS", "COMPLETED", "FAILED")


class ApiIdempotencyKey(Base):
    """Змінюючий запит API з `Idempotency-Key` і його збережена відповідь (ТЗ §16, T0.7).

    Рядок вставляється (`IN_PROGRESS`) і комітиться **до** виконання обробника; повтор з тим самим ключем отримує
    збережену відповідь (`COMPLETED`) або 409, але ніколи не виконується вдруге. `FAILED` — обробник упав, результат
    невідомий. `owner` — екземпляр процесу API: `IN_PROGRESS` іншого власника = процес упав посеред обробки.
    Переходи — лише з `IN_PROGRESS` (умовний `UPDATE` у `DbIdempotencyStore`).
    """

    __tablename__ = "api_idempotency_keys"
    __table_args__ = (
        CheckConstraint(f"idempotency_key ~ '{IDEMPOTENCY_KEY_RE}'", name="key_format"),
        enum_check("method", IDEMPOTENCY_METHODS),
        CheckConstraint("request_hash ~ '^[0-9a-f]{64}$'", name="request_hash_format"),
        CheckConstraint("char_length(owner) BETWEEN 1 AND 64", name="owner_not_empty"),
        enum_check("status", IDEMPOTENCY_STATUSES),
        CheckConstraint("response_status BETWEEN 100 AND 599", name="response_status_range"),
        CheckConstraint("(status = 'IN_PROGRESS') = (completed_ms IS NULL)", name="completed_ms_iff_finished"),
        CheckConstraint(
            "(status = 'COMPLETED') = "
            "(response_status IS NOT NULL AND response_headers IS NOT NULL AND response_body IS NOT NULL)",
            name="response_iff_completed",
        ),
    )

    idempotency_key: Mapped[str] = mapped_column(Text, primary_key=True)
    method: Mapped[str] = mapped_column(Text)
    # Шлях запиту — для діагностики; ідентичність запиту — `request_hash` (метод, шлях, query, тіло).
    path: Mapped[str] = mapped_column(Text)
    request_hash: Mapped[str] = mapped_column(Text)
    owner: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text)
    response_status: Mapped[int | None] = mapped_column(Integer)
    # Заголовки відповіді — список пар [назва, значення] без `content-length`.
    response_headers: Mapped[list[Any] | None]
    response_body: Mapped[bytes | None] = mapped_column(LargeBinary)
    created_ms: Mapped[TimeMs]
    completed_ms: Mapped[int | None]
