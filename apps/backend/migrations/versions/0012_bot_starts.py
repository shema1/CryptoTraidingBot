"""Старти ботів `bot_starts` і одноразове підтвердження старту Live (T5.1, рішення 0045, ТЗ §14).

Рядок на кожен старт `STOPPED → STARTING`; append-only. Live — лише з `confirmed_audit_id`: підтверджений запис
`audit_log` з дією `bot.start.live` для того самого бота (`bot_id`) і моделі (`target` = `model_version`), не старший
за `LIVE_START_CONFIRM_MAX_AGE_MS` (10 хв) і не з майбутнього за часом БД. `UNIQUE (confirmed_audit_id)` — один запис
підтверджує один старт. Колонка в `bots` не годилась би: значення перезаписується, і один запис дозволив би безліч
перезапусків (`docs/architecture/b2-bot.md` §4).

`ctb_require_confirmed_audit()` (міграції 0001, 0006) отримує ціль `'bot_start'`: свіжість — за часом БД
(`ctb_unix_now_ms()`), не за `started_at_ms` викликача. `ctb_bot_start_guard()` на `bots`: зі `STOPPED` — лише в
`STARTING` і лише з рядком `bot_starts` цього бота й моделі, вставленим у тій самій транзакції; з `ERROR` /
`EMERGENCY_STOP` в активний статус — ніколи; вставка Live-бота — лише `STOPPED`.
Відкат прибирає гард, таблицю (разом з тригерами) і повертає функцію 0006.

Revision ID: 0012
Revises: 0011
Create Date: 2026-11-27 12:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0012"
down_revision: str | None = "0011"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Те саме число, що `app.trading.bot_control.LIVE_START_CONFIRM_MAX_AGE_MS` (тест звіряє).
LIVE_START_CONFIRM_MAX_AGE_MS = 600_000
# Запис аудиту «з майбутнього» за часом БД — не свіжий (той самий допуск годинника, що `CLOCK_DRIFT_LIMIT_MS`).
CONFIRM_FUTURE_TOLERANCE_MS = 1_000

# Тіло функції 0006 з додатковими гілками; `branch` — що вставити перед ELSE.
_FUNCTION = """
CREATE OR REPLACE FUNCTION ctb_require_confirmed_audit() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    ok boolean;
BEGIN
    IF NEW.confirmed_audit_id IS NULL THEN
        RETURN NEW;
    END IF;
    -- TG_ARGV[0] — потрібна дія; TG_ARGV[1] — ціль: 'account' (той самий акаунт), 'model' (target = model_version), 'trial' (target = id спроби){scope_note}.
    IF TG_ARGV[1] = 'account' THEN
        SELECT EXISTS (
            SELECT 1 FROM audit_log a
            WHERE a.id = NEW.confirmed_audit_id AND a.action = TG_ARGV[0] AND a.confirmed
                AND a.account_id = NEW.account_id
        ) INTO ok;
    ELSIF TG_ARGV[1] = 'model' THEN
        SELECT EXISTS (
            SELECT 1 FROM audit_log a
            WHERE a.id = NEW.confirmed_audit_id AND a.action = TG_ARGV[0] AND a.confirmed
                AND a.target = NEW.model_version
        ) INTO ok;
    ELSIF TG_ARGV[1] = 'trial' THEN
        SELECT EXISTS (
            SELECT 1 FROM audit_log a
            WHERE a.id = NEW.confirmed_audit_id AND a.action = TG_ARGV[0] AND a.confirmed
                AND a.target = NEW.trial_id::text
        ) INTO ok;{branch}
    ELSE
        RAISE EXCEPTION 'ctb_require_confirmed_audit: unknown scope %', TG_ARGV[1];
    END IF;
    IF NOT ok THEN
        RAISE EXCEPTION '%: confirmed_audit_id % must be a confirmed audit_log entry with action % for the same %',
            TG_TABLE_NAME, NEW.confirmed_audit_id, TG_ARGV[0], TG_ARGV[1]
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$
"""
_BOT_START_BRANCH = """
    ELSIF TG_ARGV[1] = 'bot_start' THEN
        -- Старт Live-бота: той самий бот і модель; підтвердження не старше MAX_AGE_MS мс і не з майбутнього за
        -- часом БД (не за `started_at_ms`, який задає викликач).
        SELECT EXISTS (
            SELECT 1 FROM audit_log a
            WHERE a.id = NEW.confirmed_audit_id AND a.action = TG_ARGV[0] AND a.confirmed
                AND a.bot_id = NEW.bot_id AND a.target = NEW.model_version
                AND a.ts_ms >= ctb_unix_now_ms() - MAX_AGE_MS
                AND a.ts_ms <= ctb_unix_now_ms() + FUTURE_MS
        ) INTO ok;""".replace("MAX_AGE_MS", str(LIVE_START_CONFIRM_MAX_AGE_MS)).replace(
    "FUTURE_MS", str(CONFIRM_FUTURE_TOLERANCE_MS)
)

# Активність бота на рівні БД (дзеркало графа ТЗ §6.1 для небезпечних переходів):
# - зі `STOPPED` — лише в `STARTING` (далі в `RUNNING`/`PAUSED` виводить звірка) і лише з рядком `bot_starts` цього
#   бота й моделі, вставленим у **цій самій** транзакції (на її верхньому рівні: рядок із savepoint має інший `xmin`
#   — відмова, fail-closed). `STOPPED → ERROR` (OPEN-позиція `STOPPED`-бота, стартова звірка T4.4) — не старт;
# - з `ERROR` / `EMERGENCY_STOP` в активний статус — ніколи (вихід — лише в `STOPPED`, далі старт);
# - вставка Live-бота — лише `STOPPED` (активним він стає лише через старт).
# Так перехід статусу, а не лише рядок журналу, прив'язаний до підтвердження Live (тригер на `bot_starts`).
_START_GUARD = """
CREATE FUNCTION ctb_bot_start_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.mode = 'live' AND NEW.status <> 'STOPPED' THEN
            RAISE EXCEPTION 'bots: a live bot is created STOPPED and becomes active only through a start (bot %)',
                NEW.id USING ERRCODE = 'restrict_violation';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.status IN ('ERROR', 'EMERGENCY_STOP')
        AND NEW.status IN ('STARTING', 'RUNNING', 'PAUSED', 'RECONCILING') THEN
        RAISE EXCEPTION 'bots: % -> % is forbidden, a bot leaves % only to STOPPED (bot %)',
            OLD.status, NEW.status, OLD.status, NEW.id USING ERRCODE = 'restrict_violation';
    END IF;
    IF OLD.status = 'STOPPED' AND NEW.status NOT IN ('STOPPED', 'ERROR') THEN
        IF NEW.status <> 'STARTING' THEN
            RAISE EXCEPTION 'bots: a start goes STOPPED -> STARTING only, not % (bot %)', NEW.status, NEW.id
                USING ERRCODE = 'restrict_violation';
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM bot_starts s
            WHERE s.bot_id = NEW.id AND s.model_version IS NOT DISTINCT FROM NEW.model_version
                AND s.xmin = pg_current_xact_id()::xid
        ) THEN
            RAISE EXCEPTION 'bots: start of bot % requires a bot_starts row in the same transaction', NEW.id
                USING ERRCODE = 'restrict_violation';
        END IF;
    END IF;
    RETURN NEW;
END
$$
"""


def upgrade() -> None:
    op.create_table(
        "bot_starts",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("bot_id", sa.Uuid(), nullable=False),
        sa.Column("account_id", sa.Uuid(), nullable=False),
        sa.Column("mode", sa.Text(), nullable=False),
        sa.Column("model_version", sa.Text(), nullable=False),
        sa.Column("confirmed_audit_id", sa.BigInteger(), nullable=True),
        sa.Column("started_at_ms", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("mode IN ('demo', 'testnet', 'live')", name=op.f("ck_bot_starts_mode")),
        sa.CheckConstraint(
            "mode <> 'live' OR confirmed_audit_id IS NOT NULL",
            name=op.f("ck_bot_starts_live_requires_confirmation"),
        ),
        sa.ForeignKeyConstraint(
            ["bot_id", "account_id", "mode"],
            ["bots.id", "bots.account_id", "bots.mode"],
            name=op.f("fk_bot_starts_bot_id_account_id_mode_bots"),
        ),
        sa.ForeignKeyConstraint(
            ["confirmed_audit_id"], ["audit_log.id"], name=op.f("fk_bot_starts_confirmed_audit_id_audit_log")
        ),
        sa.ForeignKeyConstraint(
            ["model_version"], ["models.model_version"], name=op.f("fk_bot_starts_model_version_models")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_bot_starts")),
        sa.UniqueConstraint("confirmed_audit_id", name=op.f("uq_bot_starts_confirmed_audit_id")),
    )
    op.create_index("ix_bot_starts_bot_id_started_at_ms", "bot_starts", ["bot_id", "started_at_ms"], unique=False)
    op.execute(
        _FUNCTION.format(
            scope_note=", 'bot_start' (bot_id і target = model_version, свіжість)", branch=_BOT_START_BRANCH
        )
    )
    op.execute(
        "CREATE TRIGGER trg_bot_starts_append_only BEFORE UPDATE OR DELETE ON bot_starts"
        " FOR EACH ROW EXECUTE FUNCTION ctb_forbid_mutation()"
    )
    op.execute(
        "CREATE TRIGGER trg_bot_starts_no_truncate BEFORE TRUNCATE ON bot_starts"
        " FOR EACH STATEMENT EXECUTE FUNCTION ctb_forbid_mutation()"
    )
    op.execute(
        "CREATE TRIGGER trg_bot_starts_confirmed_audit BEFORE INSERT ON bot_starts"
        " FOR EACH ROW EXECUTE FUNCTION ctb_require_confirmed_audit('bot.start.live', 'bot_start')"
    )
    op.execute(_START_GUARD)
    op.execute(
        "CREATE TRIGGER trg_bots_start_guard BEFORE INSERT OR UPDATE OF status ON bots"
        " FOR EACH ROW EXECUTE FUNCTION ctb_bot_start_guard()"
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_bots_start_guard ON bots")
    op.execute("DROP FUNCTION IF EXISTS ctb_bot_start_guard()")
    op.drop_table("bot_starts")
    op.execute(_FUNCTION.format(scope_note="", branch=""))
