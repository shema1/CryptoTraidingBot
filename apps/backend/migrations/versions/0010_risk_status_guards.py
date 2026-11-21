"""Статус Risk Engine акаунта: рядок `system_state` для кожного акаунта, вихід із `HALTED` лише людиною, ручне
перезакріплення якорів капіталу (T4.2, ТЗ §8.5, §15, рішення 0029, 0031, 0038).

`system_state`:
- `risk_status_changed_at_ms` — час останньої зміни `risk_status` (мс UTC): `RESTRICTED` знімається, коли знімок
  належить пізнішій добі UTC, ніж ця зміна (ТЗ §8.5: «до 00:00 UTC»). Наявним рядкам — час міграції;
- `halt_release_audit_id` — підтвердження людиною виходу з `HALTED` (`audit_log.action = 'risk.halted.release'`);
- рядок створює тригер `AFTER INSERT` на `exchange_accounts` (наявним акаунтам — тут же); TRUNCATE заборонений, DELETE —
  лише каскадом разом з акаунтом (FK `ON DELETE CASCADE`; акаунт з історією не дають видалити інші FK): без рядка
  `RiskGate` відмовляє, а видалений рядок загубив би `HALTED`;
- тригер `ctb_system_state_guard()`: вхід у `HALTED` — лише разом із запуском Emergency Stop (`emergency_run_id`), тож
  `HALTED` без запуску неможливий; вихід із `HALTED` — лише в `NORMAL`, після `RELEASED` Emergency Stop
  (`emergency_run_id IS NULL`, рішення власника 2026-11-21), з новим підтвердженим записом `audit_log` того самого
  акаунта, не старшим за вхід у `HALTED` і з id більшим за попереднє підтвердження (одне підтвердження — один вихід);
  `account_id` незмінний.

`equity_snapshots.confirmed_audit_id` — знімок, перезакріплений людиною (пік і початок дня = equity без звірки з
журналом): вихід із `HALTED` (`risk.halted.release`) або зависання знімків (`risk.anchors.reset`); тригер
`ctb_equity_reanchor_guard()` вимагає підтверджений запис того самого акаунта, один запис — один знімок.

Відкат прибирає тригери, функції, колонки й індекси; рядки `system_state`, створені міграцією чи тригером, лишаються
(їх читає `RiskGate`, і вони валідні для попередньої схеми).

Revision ID: 0010
Revises: 0009
Create Date: 2026-11-21 17:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010"
down_revision: str | None = "0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


_ACCOUNT_FK = "fk_system_state_account_id_exchange_accounts"


def upgrade() -> None:
    # Рядок живе стільки, скільки акаунт: видалення акаунта без історії забирає і його (лише каскадом, тригер нижче).
    op.drop_constraint(_ACCOUNT_FK, "system_state", type_="foreignkey")
    op.create_foreign_key(_ACCOUNT_FK, "system_state", "exchange_accounts", ["account_id"], ["id"], ondelete="CASCADE")
    op.add_column(
        "system_state",
        sa.Column(
            "risk_status_changed_at_ms", sa.BigInteger(), server_default=sa.text("ctb_unix_now_ms()"), nullable=False
        ),
    )
    op.add_column("system_state", sa.Column("halt_release_audit_id", sa.BigInteger(), nullable=True))
    op.create_foreign_key(
        op.f("fk_system_state_halt_release_audit_id_audit_log"),
        "system_state",
        "audit_log",
        ["halt_release_audit_id"],
        ["id"],
    )
    op.create_index(
        "uq_system_state_halt_release_audit_id",
        "system_state",
        ["halt_release_audit_id"],
        unique=True,
        postgresql_where=sa.text("halt_release_audit_id IS NOT NULL"),
    )
    op.add_column("equity_snapshots", sa.Column("confirmed_audit_id", sa.BigInteger(), nullable=True))
    op.create_foreign_key(
        op.f("fk_equity_snapshots_confirmed_audit_id_audit_log"),
        "equity_snapshots",
        "audit_log",
        ["confirmed_audit_id"],
        ["id"],
    )
    op.create_index(
        "uq_equity_snapshots_confirmed_audit_id",
        "equity_snapshots",
        ["confirmed_audit_id"],
        unique=True,
        postgresql_where=sa.text("confirmed_audit_id IS NOT NULL"),
    )

    op.execute(
        """
        CREATE FUNCTION ctb_system_state_guard() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'TRUNCATE' THEN
                RAISE EXCEPTION 'system_state: TRUNCATE is forbidden' USING ERRCODE = 'restrict_violation';
            END IF;
            IF TG_OP = 'DELETE' THEN
                -- Лише каскадом разом з акаунтом (FK ON DELETE CASCADE: рядок акаунта вже видалено). Акаунт з історією
                -- (боти, знімки, запуски Emergency Stop) видалити не дають інші FK.
                IF EXISTS (SELECT 1 FROM exchange_accounts e WHERE e.id = OLD.account_id) THEN
                    RAISE EXCEPTION 'system_state: DELETE is forbidden (account %)', OLD.account_id
                        USING ERRCODE = 'restrict_violation';
                END IF;
                RETURN OLD;
            END IF;
            IF NEW.account_id IS DISTINCT FROM OLD.account_id THEN
                RAISE EXCEPTION 'system_state: account_id is immutable' USING ERRCODE = 'restrict_violation';
            END IF;
            IF NEW.risk_status = 'HALTED' AND OLD.risk_status <> 'HALTED' AND NEW.emergency_run_id IS NULL THEN
                RAISE EXCEPTION 'system_state: HALTED requires an Emergency Stop run (account %)', NEW.account_id
                    USING ERRCODE = 'check_violation';
            END IF;
            IF OLD.risk_status = 'HALTED' AND NEW.risk_status <> 'HALTED' THEN
                IF NEW.risk_status <> 'NORMAL' THEN
                    RAISE EXCEPTION 'system_state: HALTED is released only to NORMAL' USING ERRCODE = 'check_violation';
                END IF;
                IF NEW.emergency_run_id IS NOT NULL THEN
                    RAISE EXCEPTION 'system_state: release the Emergency Stop before HALTED (account %)', NEW.account_id
                        USING ERRCODE = 'check_violation';
                END IF;
                IF NEW.halt_release_audit_id IS NULL
                    OR (OLD.halt_release_audit_id IS NOT NULL AND NEW.halt_release_audit_id <= OLD.halt_release_audit_id)
                    OR NOT EXISTS (
                        SELECT 1 FROM audit_log a
                        WHERE a.id = NEW.halt_release_audit_id AND a.action = 'risk.halted.release' AND a.confirmed
                            AND a.account_id = NEW.account_id AND a.ts_ms >= OLD.risk_status_changed_at_ms
                    ) THEN
                    RAISE EXCEPTION 'system_state: leaving HALTED needs a new confirmed audit_log entry '
                        'risk.halted.release for the same account (account %)', NEW.account_id
                        USING ERRCODE = 'check_violation';
                END IF;
            ELSIF NEW.halt_release_audit_id IS DISTINCT FROM OLD.halt_release_audit_id THEN
                RAISE EXCEPTION 'system_state: halt_release_audit_id changes only when leaving HALTED'
                    USING ERRCODE = 'check_violation';
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER trg_system_state_guard BEFORE UPDATE OR DELETE ON system_state"
        " FOR EACH ROW EXECUTE FUNCTION ctb_system_state_guard()"
    )
    op.execute(
        "CREATE TRIGGER trg_system_state_no_truncate BEFORE TRUNCATE ON system_state"
        " FOR EACH STATEMENT EXECUTE FUNCTION ctb_system_state_guard()"
    )

    op.execute(
        """
        CREATE FUNCTION ctb_account_system_state() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO system_state (account_id, updated_at_ms, risk_status_changed_at_ms)
            VALUES (NEW.id, NEW.created_at_ms, NEW.created_at_ms) ON CONFLICT (account_id) DO NOTHING;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER trg_exchange_accounts_system_state AFTER INSERT ON exchange_accounts"
        " FOR EACH ROW EXECUTE FUNCTION ctb_account_system_state()"
    )
    op.execute(
        "INSERT INTO system_state (account_id, updated_at_ms) SELECT id, ctb_unix_now_ms() FROM exchange_accounts"
        " ON CONFLICT (account_id) DO NOTHING"
    )

    op.execute(
        """
        CREATE FUNCTION ctb_equity_reanchor_guard() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.confirmed_audit_id IS NULL THEN
                RETURN NEW;
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM audit_log a
                WHERE a.id = NEW.confirmed_audit_id AND a.confirmed AND a.account_id = NEW.account_id
                    AND a.action IN ('risk.anchors.reset', 'risk.halted.release')
            ) THEN
                RAISE EXCEPTION 'equity_snapshots: confirmed_audit_id % must be a confirmed audit_log entry '
                    'risk.anchors.reset or risk.halted.release for the same account', NEW.confirmed_audit_id
                    USING ERRCODE = 'check_violation';
            END IF;
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER trg_equity_snapshots_reanchor BEFORE INSERT OR UPDATE OF confirmed_audit_id"
        " ON equity_snapshots FOR EACH ROW EXECUTE FUNCTION ctb_equity_reanchor_guard()"
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER trg_equity_snapshots_reanchor ON equity_snapshots")
    op.execute("DROP FUNCTION ctb_equity_reanchor_guard()")
    op.execute("DROP TRIGGER trg_exchange_accounts_system_state ON exchange_accounts")
    op.execute("DROP FUNCTION ctb_account_system_state()")
    op.execute("DROP TRIGGER trg_system_state_no_truncate ON system_state")
    op.execute("DROP TRIGGER trg_system_state_guard ON system_state")
    op.execute("DROP FUNCTION ctb_system_state_guard()")
    op.drop_index("uq_equity_snapshots_confirmed_audit_id", table_name="equity_snapshots")
    op.drop_constraint(op.f("fk_equity_snapshots_confirmed_audit_id_audit_log"), "equity_snapshots", type_="foreignkey")
    op.drop_column("equity_snapshots", "confirmed_audit_id")
    op.drop_index("uq_system_state_halt_release_audit_id", table_name="system_state")
    op.drop_constraint(op.f("fk_system_state_halt_release_audit_id_audit_log"), "system_state", type_="foreignkey")
    op.drop_column("system_state", "halt_release_audit_id")
    op.drop_column("system_state", "risk_status_changed_at_ms")
    op.drop_constraint(_ACCOUNT_FK, "system_state", type_="foreignkey")
    op.create_foreign_key(_ACCOUNT_FK, "system_state", "exchange_accounts", ["account_id"], ["id"])
