"""Оцінки закритих угод бота за коридором результатів (T5.8 1/3, рішення 0049, ТЗ §5.7).

- `bot_trade_results` — одна оцінка на позицію (PK `position_id`): R угоди (чистий PnL / (`loss_per_unit` ×
  виконана кількість входу)), стан серії `(bot_id, model_version)` після неї, поріг коридору й вердикт; `paused` —
  оцінка вимагала паузи `MODEL_UNDERPERFORMS` (лише Demo і Live; причина могла вже стояти). `UNMEASURABLE` (немає `loss_per_unit`, виконаної
  кількості чи PnL) серію не змінює — її поля порожні (CHECK).
- Частковий UNIQUE `(bot_id, model_version, n_trades) WHERE outcome = 'MEASURED'`: другий екземпляр циклу чи повтор
  свічки не роздвоює серію (інваріант 11).
- Бот і позиція — того самого акаунта й режиму (складені FK).
- Індекси під запити коридору: `ix_decision_log_order_id` (рядок RISK/APPROVE вхідного ордера) і `ix_positions_bot_id`
  (закриті угоди бота без оцінки — на кожному вході).
- Append-only (`ctb_forbid_mutation`, міграція 0001): оцінка — факт, на якому стоїть правило зупинки.

Відкат прибирає індекси й таблицю разом із тригерами.

Revision ID: 0016
Revises: 0015
Create Date: 2026-12-04 18:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0016"
down_revision: str | None = "0015"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SERIES = ("r_multiple", "n_trades", "cum_r", "loss_streak", "threshold_cum_r")


def upgrade() -> None:
    op.create_table(
        "bot_trade_results",
        sa.Column("position_id", sa.Uuid(), nullable=False),
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("bot_id", sa.Uuid(), nullable=False),
        sa.Column("account_id", sa.Uuid(), nullable=False),
        sa.Column("mode", sa.Text(), nullable=False),
        sa.Column("model_version", sa.Text(), nullable=False),
        sa.Column("outcome", sa.Text(), nullable=False),
        sa.Column("r_multiple", sa.Numeric(), nullable=True),
        sa.Column("n_trades", sa.BigInteger(), nullable=True),
        sa.Column("cum_r", sa.Numeric(), nullable=True),
        sa.Column("loss_streak", sa.BigInteger(), nullable=True),
        sa.Column("threshold_cum_r", sa.Numeric(), nullable=True),
        sa.Column("max_loss_streak", sa.BigInteger(), nullable=False),
        sa.Column("below_corridor", sa.Boolean(), nullable=False),
        sa.Column("streak_exceeded", sa.Boolean(), nullable=False),
        sa.Column("paused", sa.Boolean(), nullable=False),
        sa.Column("details", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("evaluated_at_ms", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("mode IN ('demo', 'testnet', 'live')", name=op.f("ck_bot_trade_results_mode")),
        sa.CheckConstraint("outcome IN ('MEASURED', 'UNMEASURABLE')", name=op.f("ck_bot_trade_results_outcome")),
        sa.CheckConstraint(
            "(outcome = 'MEASURED') = (" + " AND ".join(f"{column} IS NOT NULL" for column in _SERIES) + ")",
            name=op.f("ck_bot_trade_results_measured_has_series"),
        ),
        sa.CheckConstraint(
            "outcome = 'MEASURED' OR (" + " AND ".join(f"{column} IS NULL" for column in _SERIES) + ")",
            name=op.f("ck_bot_trade_results_unmeasurable_has_no_series"),
        ),
        sa.CheckConstraint("n_trades IS NULL OR n_trades > 0", name=op.f("ck_bot_trade_results_n_trades_positive")),
        sa.CheckConstraint(
            "loss_streak IS NULL OR loss_streak >= 0", name=op.f("ck_bot_trade_results_loss_streak_non_negative")
        ),
        sa.CheckConstraint("max_loss_streak >= 0", name=op.f("ck_bot_trade_results_max_loss_streak_non_negative")),
        sa.CheckConstraint(
            "NOT paused OR mode IN ('demo', 'live')", name=op.f("ck_bot_trade_results_paused_only_demo_live")
        ),
        sa.ForeignKeyConstraint(
            ["bot_id", "account_id", "mode"],
            ["bots.id", "bots.account_id", "bots.mode"],
            name=op.f("fk_bot_trade_results_bot_id_account_id_mode_bots"),
        ),
        sa.ForeignKeyConstraint(
            ["position_id", "account_id", "mode"],
            ["positions.id", "positions.account_id", "positions.mode"],
            name=op.f("fk_bot_trade_results_position_id_account_id_mode_positions"),
        ),
        sa.ForeignKeyConstraint(
            ["model_version"], ["models.model_version"], name=op.f("fk_bot_trade_results_model_version_models")
        ),
        sa.PrimaryKeyConstraint("position_id", name=op.f("pk_bot_trade_results")),
        sa.UniqueConstraint("id", name=op.f("uq_bot_trade_results_id")),
    )
    op.create_index(
        "uq_bot_trade_results_series_step",
        "bot_trade_results",
        ["bot_id", "model_version", "n_trades"],
        unique=True,
        postgresql_where=sa.text("outcome = 'MEASURED'"),
    )
    op.create_index("ix_decision_log_order_id", "decision_log", ["order_id"])
    op.create_index("ix_positions_bot_id", "positions", ["bot_id"])
    op.execute(
        "CREATE TRIGGER trg_bot_trade_results_append_only BEFORE UPDATE OR DELETE ON bot_trade_results"
        " FOR EACH ROW EXECUTE FUNCTION ctb_forbid_mutation()"
    )
    op.execute(
        "CREATE TRIGGER trg_bot_trade_results_no_truncate BEFORE TRUNCATE ON bot_trade_results"
        " FOR EACH STATEMENT EXECUTE FUNCTION ctb_forbid_mutation()"
    )


def downgrade() -> None:
    op.drop_index("ix_positions_bot_id", table_name="positions")
    op.drop_index("ix_decision_log_order_id", table_name="decision_log")
    op.drop_table("bot_trade_results")
