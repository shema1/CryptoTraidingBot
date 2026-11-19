"""Нові результати перевірки ключа: `KEY_INVALID`, `READ_ONLY`, `CHECK_FAILED` (T3.6, рішення 0029, ТЗ §14–15).

`KEY_INVALID` — біржа не прийняла ключ; `READ_ONLY` — ключ не може торгувати; `CHECK_FAILED` — мережа/сервер,
результат невідомий. Усі блокують ботів режиму, як і решта не-`OK` результатів.

Відкат повертає старий перелік; рядки з новими значеннями перед ним скидаються в `NULL` (перевірки ще не було).

Revision ID: 0009
Revises: 0008
Create Date: 2026-11-19 10:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0009"
down_revision: str | None = "0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_NAME = "ck_exchange_accounts_key_check_result"
_OLD = "key_check_result IN ('OK', 'WITHDRAW_ENABLED', 'KEY_MISSING', 'UNVERIFIABLE')"
_NEW = (
    "key_check_result IN ('OK', 'WITHDRAW_ENABLED', 'KEY_MISSING', 'UNVERIFIABLE', "
    "'KEY_INVALID', 'READ_ONLY', 'CHECK_FAILED')"
)


def upgrade() -> None:
    op.drop_constraint(op.f(_NAME), "exchange_accounts", type_="check")
    op.create_check_constraint(op.f(_NAME), "exchange_accounts", _NEW)


def downgrade() -> None:
    op.execute(
        "UPDATE exchange_accounts SET key_check_result = NULL, key_check_at_ms = NULL, key_check_details = NULL "
        "WHERE key_check_result IN ('KEY_INVALID', 'READ_ONLY', 'CHECK_FAILED')"
    )
    op.drop_constraint(op.f(_NAME), "exchange_accounts", type_="check")
    op.create_check_constraint(op.f(_NAME), "exchange_accounts", _OLD)
