"""Інтервал виплат funding у кеші інструментів (T2.31, рішення 0073, ТЗ §15).

- `instruments.funding_interval_min` — хвилини, як віддає біржа (Bybit `fundingInterval`). NULL — невідомий: нові входи
  за таким рядком закриті (`INSTRUMENT_FUNDING_INTERVAL`), захист і закриття від колонки не залежать.
- Наявні рядки лишаються: `tick_size` потрібен закриттю Emergency Stop (limit IOC). Вони лише позначені старими
  (`updated_at_ms = 0`), тож наступний `refresh_if_due` перечитає правила разом з інтервалом. До того входи закриті
  кодом `INSTRUMENT_RULES_STALE`.

Відкат прибирає колонку. `updated_at_ms` не повертається: рядки лишаться старими до наступного знімка.

Revision ID: 0024
Revises: 0023
Create Date: 2026-12-25 00:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0024"
down_revision: str | None = "0023"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("instruments", sa.Column("funding_interval_min", sa.Integer(), nullable=True))
    op.create_check_constraint(
        op.f("ck_instruments_funding_interval_min_positive"), "instruments", "funding_interval_min > 0"
    )
    op.execute("UPDATE instruments SET updated_at_ms = 0")


def downgrade() -> None:
    op.drop_constraint(op.f("ck_instruments_funding_interval_min_positive"), "instruments", type_="check")
    op.drop_column("instruments", "funding_interval_min")
