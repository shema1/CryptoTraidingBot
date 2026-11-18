"""Ліміт «≤ 2 відкриттів» hold-out — на спільний відрізок для всіх ліній (T2.18, рішення 0026, ТЗ §5А.10–11).

Запечатаний відрізок спільний для всіх дослідницьких ліній: новий символ не відкриває нового відрізка, тож і ліміт
відкриттів діє на відрізок для всіх ліній разом. Раніше `UNIQUE` містив `research_line`, і кожна лінія могла відкрити
той самий відрізок двічі. Тепер `UNIQUE (holdout_from_ms, holdout_to_ms, opening_no)`: разом із
`CHECK opening_no IN (1, 2)` третє відкриття відрізка будь-якою лінією відхиляє БД.

На момент міграції жоден hold-out не відкривався (T2.12, T2.21), тож наявні рядки обмеження не порушують. Якщо
локальна БД має два відкриття того самого відрізка з однаковим номером у різних лініях, `upgrade` впаде: такі рядки
розбирає людина, а не міграція.

Відкат повертає обмеження на лінію.

Revision ID: 0008
Revises: 0007
Create Date: 2026-11-18 10:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_constraint("uq_holdout_openings_window_opening_no", "holdout_openings", type_="unique")
    op.create_unique_constraint(
        "uq_holdout_openings_segment_opening_no",
        "holdout_openings",
        ["holdout_from_ms", "holdout_to_ms", "opening_no"],
    )


def downgrade() -> None:
    op.drop_constraint("uq_holdout_openings_segment_opening_no", "holdout_openings", type_="unique")
    op.create_unique_constraint(
        "uq_holdout_openings_window_opening_no",
        "holdout_openings",
        ["research_line", "holdout_from_ms", "holdout_to_ms", "opening_no"],
    )
