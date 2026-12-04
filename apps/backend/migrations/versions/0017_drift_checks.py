"""Щоденні перевірки drift ключових фіч моделі (T5.8 2/3, рішення 0049, ТЗ §5.7).

- `drift_checks` — одна перевірка на модель і добу (`UNIQUE (model_version, day_ms)`, `day_ms` — північ UTC): повтор
  задачі `drift_check` не дублює рядок і не рахує добу двічі в серії порушень (інваріант 11).
- `MEASURED` — максимальний PSI ключових фіч, вердикт (`> 0.25`) і серія порушень поспіль (`breach_streak`, CHECK
  узгодженості з вердиктом); `UNMEASURABLE` — лише причина (`reason`), серію не змінює.
- `paused` — перевірка вимагала паузи `DRIFT` активних ботів моделі; можлива лише на порушенні (CHECK).
- Індекс `checked_at_ms` — опитувач сповіщень торгового процесу читає нові рядки.
- Append-only (`ctb_forbid_mutation`, міграція 0001): перевірка — факт, на якому стоїть правило зупинки.

Відкат прибирає таблицю разом із тригерами й індексом.

Revision ID: 0017
Revises: 0016
Create Date: 2026-12-04 21:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0017"
down_revision: str | None = "0016"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Значення на момент міграції (не імпорт із коду: застосована міграція не змінюється разом із кодом).
_REASONS = ("schema_mismatch", "no_gain", "reference_rows", "current_rows", "artifact_error")


def upgrade() -> None:
    reasons = ", ".join(f"'{reason}'" for reason in _REASONS)
    op.create_table(
        "drift_checks",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("model_version", sa.Text(), nullable=False),
        sa.Column("day_ms", sa.BigInteger(), nullable=False),
        sa.Column("outcome", sa.Text(), nullable=False),
        sa.Column("reason", sa.Text(), nullable=True),
        sa.Column("max_psi", sa.Numeric(), nullable=True),
        sa.Column("breach", sa.Boolean(), nullable=True),
        sa.Column("breach_streak", sa.BigInteger(), nullable=True),
        sa.Column("paused", sa.Boolean(), nullable=False),
        sa.Column("details", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("checked_at_ms", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("outcome IN ('MEASURED', 'UNMEASURABLE')", name=op.f("ck_drift_checks_outcome")),
        sa.CheckConstraint(f"reason IS NULL OR reason IN ({reasons})", name=op.f("ck_drift_checks_reason_known")),
        sa.CheckConstraint("day_ms > 0 AND day_ms % 86400000 = 0", name=op.f("ck_drift_checks_day_ms_is_utc_midnight")),
        sa.CheckConstraint(
            "(outcome = 'MEASURED') = (max_psi IS NOT NULL AND breach IS NOT NULL AND breach_streak IS NOT NULL"
            " AND reason IS NULL)",
            name=op.f("ck_drift_checks_measured_has_verdict"),
        ),
        sa.CheckConstraint(
            "outcome = 'MEASURED' OR (max_psi IS NULL AND breach IS NULL AND breach_streak IS NULL"
            " AND reason IS NOT NULL)",
            name=op.f("ck_drift_checks_unmeasurable_has_reason_only"),
        ),
        sa.CheckConstraint("max_psi IS NULL OR max_psi >= 0", name=op.f("ck_drift_checks_max_psi_non_negative")),
        sa.CheckConstraint(
            "breach_streak IS NULL OR breach = (breach_streak > 0)",
            name=op.f("ck_drift_checks_streak_matches_breach"),
        ),
        sa.CheckConstraint("NOT paused OR breach", name=op.f("ck_drift_checks_paused_only_on_breach")),
        sa.ForeignKeyConstraint(
            ["model_version"], ["models.model_version"], name=op.f("fk_drift_checks_model_version_models")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_drift_checks")),
        sa.UniqueConstraint("model_version", "day_ms", name=op.f("uq_drift_checks_model_version_day_ms")),
    )
    op.create_index("ix_drift_checks_checked_at_ms", "drift_checks", ["checked_at_ms"])
    op.execute(
        "CREATE TRIGGER trg_drift_checks_append_only BEFORE UPDATE OR DELETE ON drift_checks"
        " FOR EACH ROW EXECUTE FUNCTION ctb_forbid_mutation()"
    )
    op.execute(
        "CREATE TRIGGER trg_drift_checks_no_truncate BEFORE TRUNCATE ON drift_checks"
        " FOR EACH STATEMENT EXECUTE FUNCTION ctb_forbid_mutation()"
    )


def downgrade() -> None:
    op.drop_table("drift_checks")
