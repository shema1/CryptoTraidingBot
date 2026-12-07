"""Підтвердження ручного тестового входу і закриття позиції (T6.2 4/4, рішення 0054).

- `orders.exit_reason` приймає `MANUAL_CLOSE` поряд із `TIME_STOP` (обидва — `reduceOnly` з позицією).
  Індекс time-stop лишається лише на `TIME_STOP`.
- `orders.confirmed_audit_id` — підтверджений запис `audit_log` цього ордера. Частковий UNIQUE: один запис —
  один ордер. Порожнє — ордери бота, повтори виходу і тестові вставки без API.
- Тригер `ctb_order_confirmed_audit`: якщо id заданий, це свіже підтвердження `bot.manual_test` (вхід
  `MANUAL_TEST`, ціль — сторона LONG/SHORT) або `position.close` (вихід `MANUAL_CLOSE`, ціль — id позиції).

Revision ID: 0018
Revises: 0017
Create Date: 2026-12-07 20:30:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0018"
down_revision: str | None = "0017"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Те саме вікно, що `LIVE_START_CONFIRM_MAX_AGE_MS` і `CLOCK_DRIFT_LIMIT_MS`.
_CONFIRM_MAX_AGE_MS = 600_000
_CONFIRM_FUTURE_MS = 1_000

_TRIGGER = """
CREATE FUNCTION ctb_order_confirmed_audit() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    ok boolean;
    want text;
BEGIN
    IF NEW.confirmed_audit_id IS NULL THEN
        RETURN NEW;
    END IF;
    IF NEW.origin = 'MANUAL_TEST' AND NEW.reduce_only = false THEN
        want := 'bot.manual_test';
        SELECT EXISTS (
            SELECT 1 FROM audit_log a
            WHERE a.id = NEW.confirmed_audit_id AND a.action = want AND a.confirmed
                AND a.account_id = NEW.account_id AND a.bot_id = NEW.bot_id
                AND a.target = CASE NEW.side WHEN 'BUY' THEN 'LONG' ELSE 'SHORT' END
                AND a.ts_ms >= ctb_unix_now_ms() - MAX_AGE_MS
                AND a.ts_ms <= ctb_unix_now_ms() + FUTURE_MS
        ) INTO ok;
    ELSIF NEW.exit_reason = 'MANUAL_CLOSE' THEN
        want := 'position.close';
        SELECT EXISTS (
            SELECT 1 FROM audit_log a
            WHERE a.id = NEW.confirmed_audit_id AND a.action = want AND a.confirmed
                AND a.account_id = NEW.account_id AND a.bot_id = NEW.bot_id
                AND a.target = NEW.position_id::text
                AND a.ts_ms >= ctb_unix_now_ms() - MAX_AGE_MS
                AND a.ts_ms <= ctb_unix_now_ms() + FUTURE_MS
        ) INTO ok;
    ELSE
        RAISE EXCEPTION 'orders: confirmed_audit_id is only for a manual test entry or MANUAL_CLOSE (id %)', NEW.id
            USING ERRCODE = 'check_violation';
    END IF;
    IF NOT ok THEN
        RAISE EXCEPTION 'orders: confirmed_audit_id % is not a fresh confirmed % for this order',
            NEW.confirmed_audit_id, want
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$
""".replace("MAX_AGE_MS", str(_CONFIRM_MAX_AGE_MS)).replace("FUTURE_MS", str(_CONFIRM_FUTURE_MS))


def upgrade() -> None:
    op.drop_constraint(op.f("ck_orders_exit_reason"), "orders", type_="check")
    op.create_check_constraint(
        op.f("ck_orders_exit_reason"),
        "orders",
        "exit_reason IS NULL OR (exit_reason IN ('TIME_STOP', 'MANUAL_CLOSE')"
        " AND reduce_only AND position_id IS NOT NULL)",
    )
    op.add_column("orders", sa.Column("confirmed_audit_id", sa.BigInteger(), nullable=True))
    op.create_foreign_key(
        op.f("fk_orders_confirmed_audit_id_audit_log"),
        "orders",
        "audit_log",
        ["confirmed_audit_id"],
        ["id"],
    )
    op.create_index(
        "uq_orders_confirmed_audit_id",
        "orders",
        ["confirmed_audit_id"],
        unique=True,
        postgresql_where=sa.text("confirmed_audit_id IS NOT NULL"),
    )
    op.execute(_TRIGGER)
    op.execute(
        "CREATE TRIGGER trg_orders_confirmed_audit BEFORE INSERT OR UPDATE OF confirmed_audit_id ON orders"
        " FOR EACH ROW EXECUTE FUNCTION ctb_order_confirmed_audit()"
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_orders_confirmed_audit ON orders")
    op.execute("DROP FUNCTION IF EXISTS ctb_order_confirmed_audit()")
    op.drop_index("uq_orders_confirmed_audit_id", table_name="orders")
    op.drop_constraint(op.f("fk_orders_confirmed_audit_id_audit_log"), "orders", type_="foreignkey")
    op.drop_column("orders", "confirmed_audit_id")
    op.drop_constraint(op.f("ck_orders_exit_reason"), "orders", type_="check")
    op.create_check_constraint(
        op.f("ck_orders_exit_reason"),
        "orders",
        "exit_reason IS NULL OR (exit_reason IN ('TIME_STOP') AND reduce_only AND position_id IS NOT NULL)",
    )
