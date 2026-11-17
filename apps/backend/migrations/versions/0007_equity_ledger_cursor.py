"""Курсор журналу в знімку капіталу `equity_snapshots.ledger_cursor_id` і `ledger.cash_balance` (T3.4, ТЗ §15,
рішення 0029).

Депозити й виведення з `ledger` коригують `peak_equity` і `day_start_equity`. Знімок запам'ятовує останній
`ledger.id` (будь-якого виду), врахований у ньому; наступний пишеться, лише коли приріст гаманця дорівнює сумі рядків з
більшим id, і застосовує потоки серед них. Так запис журналу, що прийшов від біржі із запізненням чи не по порядку, не
губиться і не рахується двічі.
Складений FK `(ledger_cursor_id, account_id) → ledger (id, account_id)` тримає курсор у межах акаунта; для цього в
`ledger` — `UNIQUE (id, account_id)`. Колонка допускає NULL (потоків ще не було), тож наявні рядки валідні.

`ledger.cash_balance` — гаманець одразу після запису журналу біржі: перший знімок акаунта (приросту ще немає)
пишеться, лише коли гаманець біржі дорівнює `cash_balance` останнього запису (рев'ю T3.4). NULL для рядків, записаних
до міграції.

Відкат прибирає FK, колонки й унікальність.

Revision ID: 0007
Revises: 0006
Create Date: 2026-11-17 17:28:46.034643+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_unique_constraint(op.f("uq_ledger_id_account_id"), "ledger", ["id", "account_id"])
    op.add_column("ledger", sa.Column("cash_balance", sa.Numeric(), nullable=True))
    op.add_column("equity_snapshots", sa.Column("ledger_cursor_id", sa.BigInteger(), nullable=True))
    op.create_foreign_key(
        "fk_equity_snapshots_ledger_cursor",
        "equity_snapshots",
        "ledger",
        ["ledger_cursor_id", "account_id"],
        ["id", "account_id"],
    )


def downgrade() -> None:
    op.drop_constraint("fk_equity_snapshots_ledger_cursor", "equity_snapshots", type_="foreignkey")
    op.drop_column("equity_snapshots", "ledger_cursor_id")
    op.drop_column("ledger", "cash_balance")
    op.drop_constraint(op.f("uq_ledger_id_account_id"), "ledger", type_="unique")
