"""Попередня модель бота, журнал запитів на перемикання і гард моделі бота (T5.4 1/3, рішення 0047, ТЗ §5.4.1).

- `bots.previous_model_version` — модель до останнього перемикання (крок 4 `MODEL_SWAP` пише її разом із новою
  `model_version`): відкат однією дією кладе її в pending (`docs/architecture/b2-bot.md` §7). FK на `models`,
  CHECK — не та сама, що поточна.
- `bot_model_swaps` — запит людини на перемикання (призначення pending `SET` або відкат `ROLLBACK`), рядок на кожен
  запит; append-only. Live — лише з `confirmed_audit_id`: підтверджений запис `audit_log` з дією
  `bot.model.swap.live` для того самого бота (`bot_id`) і нової моделі (`target` = `model_version`), не старший за
  10 хв і не з майбутнього за часом БД — та сама гілка `'bot_start'` функції `ctb_require_confirmed_audit()`
  (міграція 0012: умови однакові — `bot_id`, `target` = `model_version`, свіжість). `UNIQUE (confirmed_audit_id)` —
  один запис підтверджує один запит. Свіжість — у момент запиту: саме перемикання — на межі свічки без позиції,
  можливо, годинами пізніше.
- `ctb_bot_model_guard()` на `bots` — другий рубіж:
  - Live-бот отримує непорожній pending лише з рядком `bot_model_swaps` цього бота й моделі, вставленим у **тій
    самій** транзакції (як `ctb_bot_start_guard`: рядок із savepoint має інший `xmin` — відмова, fail-closed);
    Live-бот не створюється з pending;
  - активний (не `STOPPED`) бот будь-якого режиму змінює `model_version` лише на свій `pending_model_version`, тим
    самим записом очищає pending і запам'ятовує стару модель у `previous_model_version`; без перемикання
    `previous_model_version` активного бота не змінюється (інакше відкат повернув би довільну модель).
  `STOPPED`-бот не торгує: модель, з якою він стартує, підтверджує старт (`bot.start.live`, міграція 0012).

Відкат прибирає гард, таблицю (разом з тригерами) і колонку.

Revision ID: 0014
Revises: 0013
Create Date: 2026-12-02 18:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0014"
down_revision: str | None = "0013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Знімок на момент міграції (джерело в коді — `app.trading.models.BOT_MODEL_SWAP_KINDS`).
BOT_MODEL_SWAP_KINDS_SQL = "('SET', 'ROLLBACK')"

_MODEL_GUARD = """
CREATE FUNCTION ctb_bot_model_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.mode = 'live' AND NEW.pending_model_version IS NOT NULL THEN
            RAISE EXCEPTION 'bots: a live bot is created without a pending model (bot %)', NEW.id
                USING ERRCODE = 'restrict_violation';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.mode = 'live' AND NEW.pending_model_version IS NOT NULL
        AND NEW.pending_model_version IS DISTINCT FROM OLD.pending_model_version THEN
        IF NOT EXISTS (
            SELECT 1 FROM bot_model_swaps s
            WHERE s.bot_id = NEW.id AND s.model_version = NEW.pending_model_version
                AND s.xmin = pg_current_xact_id()::xid
        ) THEN
            RAISE EXCEPTION 'bots: pending model of live bot % requires a bot_model_swaps row in the same transaction',
                NEW.id USING ERRCODE = 'restrict_violation';
        END IF;
    END IF;
    IF OLD.status <> 'STOPPED' THEN
        IF NEW.model_version IS DISTINCT FROM OLD.model_version THEN
            IF OLD.pending_model_version IS NULL OR NEW.model_version IS DISTINCT FROM OLD.pending_model_version THEN
                RAISE EXCEPTION 'bots: an active bot % changes its model only to its pending model', NEW.id
                    USING ERRCODE = 'restrict_violation';
            END IF;
            IF NEW.pending_model_version IS NOT NULL
                OR NEW.previous_model_version IS DISTINCT FROM OLD.model_version THEN
                RAISE EXCEPTION 'bots: a model swap of bot % clears pending and keeps the old model as previous_model_version',
                    NEW.id USING ERRCODE = 'restrict_violation';
            END IF;
        ELSIF NEW.previous_model_version IS DISTINCT FROM OLD.previous_model_version THEN
            RAISE EXCEPTION 'bots: previous_model_version of an active bot % changes only with a model swap', NEW.id
                USING ERRCODE = 'restrict_violation';
        END IF;
    END IF;
    RETURN NEW;
END
$$
"""


def upgrade() -> None:
    op.add_column("bots", sa.Column("previous_model_version", sa.Text(), nullable=True))
    op.create_foreign_key(
        op.f("fk_bots_previous_model_version_models"), "bots", "models", ["previous_model_version"], ["model_version"]
    )
    op.create_check_constraint(
        op.f("ck_bots_previous_model_differs"),
        "bots",
        "previous_model_version IS NULL OR previous_model_version IS DISTINCT FROM model_version",
    )
    op.create_table(
        "bot_model_swaps",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("bot_id", sa.Uuid(), nullable=False),
        sa.Column("account_id", sa.Uuid(), nullable=False),
        sa.Column("mode", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("model_version", sa.Text(), nullable=False),
        sa.Column("from_model_version", sa.Text(), nullable=False),
        sa.Column("confirmed_audit_id", sa.BigInteger(), nullable=True),
        sa.Column("requested_at_ms", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("mode IN ('demo', 'testnet', 'live')", name=op.f("ck_bot_model_swaps_mode")),
        sa.CheckConstraint(f"kind IN {BOT_MODEL_SWAP_KINDS_SQL}", name=op.f("ck_bot_model_swaps_kind")),
        sa.CheckConstraint(
            "mode <> 'live' OR confirmed_audit_id IS NOT NULL",
            name=op.f("ck_bot_model_swaps_live_requires_confirmation"),
        ),
        sa.CheckConstraint("model_version <> from_model_version", name=op.f("ck_bot_model_swaps_model_changes")),
        sa.ForeignKeyConstraint(
            ["bot_id", "account_id", "mode"],
            ["bots.id", "bots.account_id", "bots.mode"],
            name=op.f("fk_bot_model_swaps_bot_id_account_id_mode_bots"),
        ),
        sa.ForeignKeyConstraint(
            ["confirmed_audit_id"], ["audit_log.id"], name=op.f("fk_bot_model_swaps_confirmed_audit_id_audit_log")
        ),
        sa.ForeignKeyConstraint(
            ["model_version"], ["models.model_version"], name=op.f("fk_bot_model_swaps_model_version_models")
        ),
        sa.ForeignKeyConstraint(
            ["from_model_version"],
            ["models.model_version"],
            name=op.f("fk_bot_model_swaps_from_model_version_models"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_bot_model_swaps")),
        sa.UniqueConstraint("confirmed_audit_id", name=op.f("uq_bot_model_swaps_confirmed_audit_id")),
    )
    op.create_index(
        "ix_bot_model_swaps_bot_id_requested_at_ms", "bot_model_swaps", ["bot_id", "requested_at_ms"], unique=False
    )
    op.execute(
        "CREATE TRIGGER trg_bot_model_swaps_append_only BEFORE UPDATE OR DELETE ON bot_model_swaps"
        " FOR EACH ROW EXECUTE FUNCTION ctb_forbid_mutation()"
    )
    op.execute(
        "CREATE TRIGGER trg_bot_model_swaps_no_truncate BEFORE TRUNCATE ON bot_model_swaps"
        " FOR EACH STATEMENT EXECUTE FUNCTION ctb_forbid_mutation()"
    )
    # Гілка 'bot_start' (міграція 0012): той самий бот (`bot_id`) і модель (`target` = `model_version`), свіжість за
    # часом БД. Дія інша — підтвердження старту перемикання не підтверджує, і навпаки.
    op.execute(
        "CREATE TRIGGER trg_bot_model_swaps_confirmed_audit BEFORE INSERT ON bot_model_swaps"
        " FOR EACH ROW EXECUTE FUNCTION ctb_require_confirmed_audit('bot.model.swap.live', 'bot_start')"
    )
    op.execute(_MODEL_GUARD)
    op.execute(
        "CREATE TRIGGER trg_bots_model_guard BEFORE INSERT OR UPDATE OF"
        " model_version, pending_model_version, previous_model_version ON bots"
        " FOR EACH ROW EXECUTE FUNCTION ctb_bot_model_guard()"
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_bots_model_guard ON bots")
    op.execute("DROP FUNCTION IF EXISTS ctb_bot_model_guard()")
    op.drop_table("bot_model_swaps")
    op.drop_constraint(op.f("ck_bots_previous_model_differs"), "bots", type_="check")
    op.drop_constraint(op.f("fk_bots_previous_model_version_models"), "bots", type_="foreignkey")
    op.drop_column("bots", "previous_model_version")
