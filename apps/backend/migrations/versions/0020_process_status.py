"""Стан процесів `process_status`: що воркер і колектор записали про себе на старті (T6.18, b3-ui.md Е2).

Один рядок на роль (`worker`, `collector`), новий старт перезаписує. Запис дійсний, лише поки його
`(session_pid, backend_start_ms)` — сесія, що зараз тримає lock ролі (перевіряє `app/jobs/processes.py`).
Відкат видаляє таблицю: запис відновлюється наступним стартом процесу.

Revision ID: 0020
Revises: 0019
Create Date: 2026-12-15 00:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0020"
down_revision: str | None = "0019"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "process_status",
        sa.Column("role", sa.Text(), nullable=False),
        sa.Column("session_pid", sa.BigInteger(), nullable=False),
        sa.Column("backend_start_ms", sa.BigInteger(), nullable=False),
        sa.Column("os_pid", sa.BigInteger(), nullable=False),
        sa.Column("code_commit", sa.Text(), nullable=True),
        sa.Column("code_dirty", sa.Boolean(), nullable=True),
        sa.Column("job_kinds", postgresql.ARRAY(sa.Text()), nullable=True),
        sa.Column("started_at_ms", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("role IN ('worker', 'collector')", name=op.f("ck_process_status_role")),
        sa.CheckConstraint("session_pid > 0 AND os_pid > 0", name=op.f("ck_process_status_pids_positive")),
        sa.CheckConstraint(
            "backend_start_ms >= 0 AND started_at_ms >= 0", name=op.f("ck_process_status_times_non_negative")
        ),
        sa.CheckConstraint(
            "code_commit IS NULL OR code_commit ~ '^[0-9a-f]{40,64}$'",
            name=op.f("ck_process_status_code_commit_format"),
        ),
        sa.CheckConstraint(
            "(code_commit IS NULL) = (code_dirty IS NULL)", name=op.f("ck_process_status_code_version_complete")
        ),
        sa.CheckConstraint(
            "(role = 'worker') = (job_kinds IS NOT NULL)", name=op.f("ck_process_status_job_kinds_worker_only")
        ),
        sa.PrimaryKeyConstraint("role", name=op.f("pk_process_status")),
    )


def downgrade() -> None:
    op.drop_table("process_status")
