"""У зупиненого бота немає pending-моделі (T5.4 3/3, рішення 0047 — доповнення 2026-12-03, ТЗ §5.4.1).

Pending, призначений боту в `STOPPED`, пережив би новий старт: Live-бот стартує з підтвердженням поточної моделі, а
на першій межі свічки без позиції перемикається за підтвердженням pending, якому можуть бути дні (рев'ю T5.4,
`/safety-check`). Рішення власника (варіант A): `set_pending_model` / `rollback_model` боту в `STOPPED` відмовляють
(`stopped`), перехід у `STOPPED` очищає pending (`bot_status._change`), а БД тримає це як другий рубіж:

- спершу pending уже зупинених ботів очищається (`version + 1`: писач статусу перечитає рядок; `updated_at_ms`;
  NOTICE на кожного бота — слід для оператора). Це лише зменшує ризик: pending без нового підтвердження не виконається; журнал запитів `bot_model_swaps` append-only і лишається;
- CHECK `ck_bots_stopped_has_no_pending`: `status <> 'STOPPED' OR pending_model_version IS NULL`.

Відкат прибирає лише CHECK (очищений pending не відновлюється: його однаково довелося б підтверджувати заново).

Revision ID: 0015
Revises: 0014
Create Date: 2026-12-03 18:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0015"
down_revision: str | None = "0014"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Слід для оператора: NOTICE на кожного бота, чий pending очищено (перемикання вже не чекає).
    op.execute(
        """
        DO $$
        DECLARE r record;
        BEGIN
            FOR r IN
                UPDATE bots SET pending_model_version = NULL, version = version + 1,
                    updated_at_ms = (extract(epoch FROM clock_timestamp()) * 1000)::bigint
                WHERE status = 'STOPPED' AND pending_model_version IS NOT NULL
                RETURNING id, model_version
            LOOP
                RAISE NOTICE '0015: pending model of stopped bot % cleared (model %); assign it again after start',
                    r.id, r.model_version;
            END LOOP;
        END $$
        """
    )
    op.create_check_constraint(
        op.f("ck_bots_stopped_has_no_pending"), "bots", "status <> 'STOPPED' OR pending_model_version IS NULL"
    )


def downgrade() -> None:
    op.drop_constraint(op.f("ck_bots_stopped_has_no_pending"), "bots", type_="check")
