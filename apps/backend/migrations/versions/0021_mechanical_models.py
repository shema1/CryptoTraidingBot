"""Механічний артефакт `rule_only` лише для Demo/Testnet (T5.18, рішення 0065, ТЗ §13).

- `models.status` — нове значення `MECHANICAL`; незмінна позначка `metadata_json.mechanical = true`. CHECK тримає
  склад такого рядка (без експерименту, допуску, коридору й підтвердження, з чистого коміту) і не дає позначеному
  рядку іншого статусу, ніж `MECHANICAL` / `RETIRED`; склад той самий і після `RETIRED`. Тригер
  `ctb_models_mechanical_guard`: з `MECHANICAL` — лише в
  `RETIRED`, у `MECHANICAL` — лише вставкою, позначка після вставки не змінюється.
- `bots` — тригер `ctb_bot_mechanical_guard`: Live-бот не отримує механічної моделі (чинної чи pending) і не стартує
  з нею. Зупинку, паузу, `ERROR` і скасування pending тригер не перевіряє: вони лише зменшують ризик.
- `bot_trade_results` — результат `NO_CORRIDOR`: R і серія є, порогу й паузи немає (коридору механічний артефакт не
  має, ТЗ §5.7), лише Demo/Testnet. Вимоги до `MEASURED` не змінено.

Відкат відмовляє, якщо механічні моделі чи їхні оцінки вже записані: стара схема їх не вміє, а `bot_trade_results`
append-only.

Revision ID: 0021
Revises: 0020
Create Date: 2026-12-22 00:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0021"
down_revision: str | None = "0020"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SERIES = ("r_multiple", "n_trades", "cum_r", "loss_streak", "threshold_cum_r")
_SERIES_EMPTY = " AND ".join(f"{column} IS NULL" for column in _SERIES)

_MODELS_GUARD = """
CREATE FUNCTION ctb_models_mechanical_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.metadata_json -> 'mechanical' IS DISTINCT FROM OLD.metadata_json -> 'mechanical' THEN
        RAISE EXCEPTION 'models: the mechanical mark of % never changes', OLD.model_version
            USING ERRCODE = 'restrict_violation';
    END IF;
    IF OLD.status = 'MECHANICAL' AND NEW.status NOT IN ('MECHANICAL', 'RETIRED') THEN
        RAISE EXCEPTION 'models: mechanical model % may only be retired, not become %', OLD.model_version, NEW.status
            USING ERRCODE = 'restrict_violation';
    END IF;
    IF NEW.status = 'MECHANICAL' AND OLD.status <> 'MECHANICAL' THEN
        RAISE EXCEPTION 'models: % -> MECHANICAL is forbidden (model %)', OLD.status, OLD.model_version
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END
$$
"""

# Перевіряється лише те, що змінює цей запис: інакше тригер міг би заблокувати зупинку чи скасування pending.
_BOTS_GUARD = """
CREATE FUNCTION ctb_bot_mechanical_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    checked text[] := ARRAY[]::text[];
    found text;
BEGIN
    IF NEW.mode <> 'live' THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'INSERT' THEN
        checked := ARRAY[NEW.model_version, NEW.pending_model_version, NEW.previous_model_version];
    ELSE
        IF NEW.model_version IS DISTINCT FROM OLD.model_version
            OR (OLD.status = 'STOPPED' AND NEW.status = 'STARTING') THEN
            checked := checked || NEW.model_version;
        END IF;
        IF NEW.pending_model_version IS DISTINCT FROM OLD.pending_model_version THEN
            checked := checked || NEW.pending_model_version;
        END IF;
    END IF;
    -- Зупинка, пауза, `ERROR`, `EMERGENCY_STOP` і скасування pending таблиці `models` не читають і її не чекають.
    checked := array_remove(checked, NULL);
    IF cardinality(checked) = 0 THEN
        RETURN NEW;
    END IF;
    SELECT m.model_version INTO found FROM models m
    WHERE m.model_version = ANY (checked)
        AND (m.status = 'MECHANICAL' OR m.metadata_json -> 'mechanical' IS NOT NULL)
    LIMIT 1;
    IF found IS NOT NULL THEN
        RAISE EXCEPTION 'bots: live bot % cannot use mechanical model %', NEW.id, found
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END
$$
"""

_NO_DATA_LOSS = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM models WHERE status = 'MECHANICAL' OR metadata_json -> 'mechanical' IS NOT NULL)
        OR EXISTS (
            SELECT 1 FROM bot_trade_results WHERE outcome = 'NO_CORRIDOR' OR max_loss_streak IS NULL
        ) THEN
        RAISE EXCEPTION 'downgrade 0021: mechanical models or their trade results exist, the old schema cannot hold them';
    END IF;
END
$$
"""


def upgrade() -> None:
    op.drop_constraint(op.f("ck_models_status"), "models", type_="check")
    op.create_check_constraint(
        op.f("ck_models_status"),
        "models",
        "status IN ('TRAINED', 'CANDIDATE', 'APPROVED', 'RETIRED', 'MECHANICAL')",
    )
    op.create_check_constraint(
        op.f("ck_models_mechanical_contents"),
        "models",
        "(status <> 'MECHANICAL' AND metadata_json -> 'mechanical' IS NULL)"
        " OR (label_type = 'rule_only' AND NOT git_dirty AND experiment_id IS NULL"
        " AND validated_by IS NULL AND live_corridor IS NULL AND confirmed_audit_id IS NULL"
        " AND metadata_json -> 'mechanical' IS NOT DISTINCT FROM 'true'::jsonb)",
    )
    op.create_check_constraint(
        op.f("ck_models_mechanical_mark"),
        "models",
        "metadata_json -> 'mechanical' IS NULL"
        " OR (metadata_json -> 'mechanical' = 'true'::jsonb AND status IN ('MECHANICAL', 'RETIRED'))",
    )
    op.execute(_MODELS_GUARD)
    op.execute(
        "CREATE TRIGGER trg_models_mechanical_guard BEFORE UPDATE ON models"
        " FOR EACH ROW EXECUTE FUNCTION ctb_models_mechanical_guard()"
    )
    op.execute(_BOTS_GUARD)
    op.execute(
        "CREATE TRIGGER trg_bots_mechanical_guard BEFORE INSERT OR UPDATE ON bots"
        " FOR EACH ROW EXECUTE FUNCTION ctb_bot_mechanical_guard()"
    )

    op.drop_constraint(op.f("ck_bot_trade_results_outcome"), "bot_trade_results", type_="check")
    op.create_check_constraint(
        op.f("ck_bot_trade_results_outcome"),
        "bot_trade_results",
        "outcome IN ('MEASURED', 'UNMEASURABLE', 'NO_CORRIDOR')",
    )
    op.drop_constraint(op.f("ck_bot_trade_results_unmeasurable_has_no_series"), "bot_trade_results", type_="check")
    op.create_check_constraint(
        op.f("ck_bot_trade_results_unmeasurable_has_no_series"),
        "bot_trade_results",
        f"outcome <> 'UNMEASURABLE' OR ({_SERIES_EMPTY})",
    )
    op.create_check_constraint(
        op.f("ck_bot_trade_results_no_corridor_has_no_threshold"),
        "bot_trade_results",
        "outcome <> 'NO_CORRIDOR' OR (r_multiple IS NOT NULL AND n_trades IS NOT NULL AND cum_r IS NOT NULL"
        " AND loss_streak IS NOT NULL AND threshold_cum_r IS NULL AND max_loss_streak IS NULL"
        " AND NOT below_corridor AND NOT streak_exceeded AND NOT paused AND mode IN ('demo', 'testnet'))",
    )
    op.alter_column("bot_trade_results", "max_loss_streak", existing_type=sa.BigInteger(), nullable=True)
    op.create_check_constraint(
        op.f("ck_bot_trade_results_measured_has_max_loss_streak"),
        "bot_trade_results",
        "outcome <> 'MEASURED' OR max_loss_streak IS NOT NULL",
    )
    op.drop_index("uq_bot_trade_results_series_step", table_name="bot_trade_results")
    op.create_index(
        "uq_bot_trade_results_series_step",
        "bot_trade_results",
        ["bot_id", "model_version", "n_trades"],
        unique=True,
        postgresql_where=sa.text("outcome <> 'UNMEASURABLE'"),
    )


def downgrade() -> None:
    op.execute(_NO_DATA_LOSS)
    op.drop_index("uq_bot_trade_results_series_step", table_name="bot_trade_results")
    op.create_index(
        "uq_bot_trade_results_series_step",
        "bot_trade_results",
        ["bot_id", "model_version", "n_trades"],
        unique=True,
        postgresql_where=sa.text("outcome = 'MEASURED'"),
    )
    op.drop_constraint(op.f("ck_bot_trade_results_measured_has_max_loss_streak"), "bot_trade_results", type_="check")
    op.alter_column("bot_trade_results", "max_loss_streak", existing_type=sa.BigInteger(), nullable=False)
    op.drop_constraint(op.f("ck_bot_trade_results_no_corridor_has_no_threshold"), "bot_trade_results", type_="check")
    op.drop_constraint(op.f("ck_bot_trade_results_unmeasurable_has_no_series"), "bot_trade_results", type_="check")
    op.create_check_constraint(
        op.f("ck_bot_trade_results_unmeasurable_has_no_series"),
        "bot_trade_results",
        f"outcome = 'MEASURED' OR ({_SERIES_EMPTY})",
    )
    op.drop_constraint(op.f("ck_bot_trade_results_outcome"), "bot_trade_results", type_="check")
    op.create_check_constraint(
        op.f("ck_bot_trade_results_outcome"), "bot_trade_results", "outcome IN ('MEASURED', 'UNMEASURABLE')"
    )

    op.execute("DROP TRIGGER trg_bots_mechanical_guard ON bots")
    op.execute("DROP FUNCTION ctb_bot_mechanical_guard()")
    op.execute("DROP TRIGGER trg_models_mechanical_guard ON models")
    op.execute("DROP FUNCTION ctb_models_mechanical_guard()")
    op.drop_constraint(op.f("ck_models_mechanical_mark"), "models", type_="check")
    op.drop_constraint(op.f("ck_models_mechanical_contents"), "models", type_="check")
    op.drop_constraint(op.f("ck_models_status"), "models", type_="check")
    op.create_check_constraint(
        op.f("ck_models_status"), "models", "status IN ('TRAINED', 'CANDIDATE', 'APPROVED', 'RETIRED')"
    )
