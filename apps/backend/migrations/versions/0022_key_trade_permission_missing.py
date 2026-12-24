"""Новий результат перевірки ключа: `TRADE_PERMISSION_MISSING` (T3.12, рішення 0032, ТЗ §14–15).

Ключу бракує `ContractTrade: Order`, `ContractTrade: Position` або `Derivatives: DerivativesTrade`: боти режиму не
стартують, ручне підтвердження цього не знімає.

Відкат повертає перелік `0009`; рядки з новим значенням перед ним скидаються в `NULL` (перевірки ще не було, допуску
немає).

Revision ID: 0022
Revises: 0021
Create Date: 2026-12-24 00:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0022"
down_revision: str | None = "0021"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_NAME = "ck_exchange_accounts_key_check_result"
_OLD = (
    "key_check_result IN ('OK', 'WITHDRAW_ENABLED', 'KEY_MISSING', 'UNVERIFIABLE', "
    "'KEY_INVALID', 'READ_ONLY', 'CHECK_FAILED')"
)
_NEW = (
    "key_check_result IN ('OK', 'WITHDRAW_ENABLED', 'KEY_MISSING', 'UNVERIFIABLE', "
    "'KEY_INVALID', 'READ_ONLY', 'CHECK_FAILED', 'TRADE_PERMISSION_MISSING')"
)


def upgrade() -> None:
    op.drop_constraint(op.f(_NAME), "exchange_accounts", type_="check")
    op.create_check_constraint(op.f(_NAME), "exchange_accounts", _NEW)


def downgrade() -> None:
    op.execute(
        "UPDATE exchange_accounts SET key_check_result = NULL, key_check_at_ms = NULL, key_check_details = NULL "
        "WHERE key_check_result = 'TRADE_PERMISSION_MISSING'"
    )
    op.drop_constraint(op.f(_NAME), "exchange_accounts", type_="check")
    op.create_check_constraint(op.f(_NAME), "exchange_accounts", _OLD)
