"""Числа входу на сигналі, ознака time-stop-виходу і один рядок slippage на ордер (T5.3, рішення 0046, ТЗ §6.6).

- `signals.max_hold_bars` — `max_hold_bars` входу (min(налаштування бота, `horizon_bars` моделі)); позиція входу
  копіює його в `positions.max_hold_bars` (`protection.positions._create`). `signals.reference_price` — `open[t]`,
  `signals.entry_atr` — ATR(t-1): ті самі числа, що пішли в gate; з них рахується slippage входу. Усі три —
  додатні або порожні (сигнали до цієї міграції й `SKIP` без числа);
- `orders.exit_reason` — ознака виходу за часом (`TIME_STOP`), лише на виході `reduceOnly` з позицією.
  Частковий UNIQUE `uq_orders_time_stop_position_active`: один нетермінальний time-stop-вихід на позицію
  (інваріант 11, рішення власника 2026-11-27, `docs/architecture/b2-bot.md` §6). Виходи PPM і Emergency Stop ознаки
  не мають і індекс не зачіпають. Ознака незмінна (`ctb_orders_exit_reason_guard`): зняти її — випасти з індексу,
  поставити пізніше — обійти UNIQUE на вставці;
- `uq_decision_log_order_id_slippage` — один рядок `decision_log` зі `slippage_atr` на ордер (повтор свічки не
  дублює рядок, b2 §6 «Slippage»).

Відкат прибирає тригер, індекси й колонки.

Revision ID: 0013
Revises: 0012
Create Date: 2026-12-02 12:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0013"
down_revision: str | None = "0012"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Знімок на момент міграції (джерело в коді — `app.trading.models.ORDER_TERMINAL_STATES`, `ORDER_EXIT_REASONS`).
ORDER_TERMINAL_STATES_SQL = "('FILLED', 'CANCELED', 'REJECTED', 'EXPIRED')"
ORDER_EXIT_REASONS_SQL = "('TIME_STOP')"


def upgrade() -> None:
    op.add_column("signals", sa.Column("max_hold_bars", sa.BigInteger(), nullable=True))
    op.add_column("signals", sa.Column("reference_price", sa.Numeric(), nullable=True))
    op.add_column("signals", sa.Column("entry_atr", sa.Numeric(), nullable=True))
    op.create_check_constraint(
        op.f("ck_signals_max_hold_bars_positive"), "signals", "max_hold_bars IS NULL OR max_hold_bars > 0"
    )
    op.create_check_constraint(
        op.f("ck_signals_reference_price_positive"), "signals", "reference_price IS NULL OR reference_price > 0"
    )
    op.create_check_constraint(op.f("ck_signals_entry_atr_positive"), "signals", "entry_atr IS NULL OR entry_atr > 0")

    op.add_column("orders", sa.Column("exit_reason", sa.Text(), nullable=True))
    op.create_check_constraint(
        op.f("ck_orders_exit_reason"),
        "orders",
        f"exit_reason IS NULL OR (exit_reason IN {ORDER_EXIT_REASONS_SQL} AND reduce_only AND position_id IS NOT NULL)",
    )
    op.create_index(
        "uq_orders_time_stop_position_active",
        "orders",
        ["position_id"],
        unique=True,
        postgresql_where=sa.text(f"exit_reason = 'TIME_STOP' AND state NOT IN {ORDER_TERMINAL_STATES_SQL}"),
    )
    op.execute(
        """
        CREATE FUNCTION ctb_orders_exit_reason_guard() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'orders: exit_reason is immutable (id %)', OLD.id USING ERRCODE = 'restrict_violation';
        END
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER trg_orders_exit_reason_guard BEFORE UPDATE OF exit_reason ON orders FOR EACH ROW"
        " WHEN (NEW.exit_reason IS DISTINCT FROM OLD.exit_reason) EXECUTE FUNCTION ctb_orders_exit_reason_guard()"
    )

    op.create_index(
        "uq_decision_log_order_id_slippage",
        "decision_log",
        ["order_id"],
        unique=True,
        postgresql_where=sa.text("slippage_atr IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("uq_decision_log_order_id_slippage", table_name="decision_log")
    op.execute("DROP TRIGGER IF EXISTS trg_orders_exit_reason_guard ON orders")
    op.execute("DROP FUNCTION IF EXISTS ctb_orders_exit_reason_guard()")
    op.drop_index("uq_orders_time_stop_position_active", table_name="orders")
    op.drop_constraint(op.f("ck_orders_exit_reason"), "orders", type_="check")
    op.drop_column("orders", "exit_reason")
    op.drop_constraint(op.f("ck_signals_entry_atr_positive"), "signals", type_="check")
    op.drop_constraint(op.f("ck_signals_reference_price_positive"), "signals", type_="check")
    op.drop_constraint(op.f("ck_signals_max_hold_bars_positive"), "signals", type_="check")
    op.drop_column("signals", "entry_atr")
    op.drop_column("signals", "reference_price")
    op.drop_column("signals", "max_hold_bars")
