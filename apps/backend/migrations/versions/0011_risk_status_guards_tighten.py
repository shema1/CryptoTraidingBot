"""Посилення тригерів статусу Risk Engine після рев'ю T4.2 (міграція 0010, рішення 0038).

`ctb_system_state_guard()`:
- новий `emergency_run_id` — лише активний (не `RELEASED`) запуск Emergency Stop; вхід у `HALTED` — лише з активним
  запуском, навіть якщо `emergency_run_id` не змінюється (між `RELEASED` і відв'язуванням): `HALTED` не можна «прикрити»
  вже знятим запуском;
- зняти `emergency_run_id` активного запуску не можна (спершу `RELEASED`, з підтвердженням `emergency.release`);
- вихід із `HALTED` — лише коли в акаунта немає жодного не-`RELEASED` запуску (не лише `emergency_run_id IS NULL`):
  інакше один UPDATE відкрив би входи, поки протокол ще закриває позиції;
- поки `HALTED`, `risk_status_changed_at_ms` незмінний: інакше його зменшення послабило б умову «підтвердження не
  старше за вхід у `HALTED`».

`ctb_equity_reanchor_guard()`: перезакріплений знімок — лише з піком = початком дня = equity; підтвердження
`risk.halted.release` — лише поки акаунт у `HALTED` (для `reanchor_equity` — `risk.anchors.reset`).

Відкат повертає функції 0010.

Revision ID: 0011
Revises: 0010
Create Date: 2026-11-21 19:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0011"
down_revision: str | None = "0010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_GUARD = """
        CREATE OR REPLACE FUNCTION ctb_system_state_guard() RETURNS trigger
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
            -- emergency_run_id: новий — лише активний (не RELEASED) запуск; зняти — лише після RELEASED запуску.
            IF NEW.emergency_run_id IS NOT NULL AND NEW.emergency_run_id IS DISTINCT FROM OLD.emergency_run_id
                AND NOT EXISTS (
                    SELECT 1 FROM emergency_runs r WHERE r.id = NEW.emergency_run_id AND r.status <> 'RELEASED'
                ) THEN
                RAISE EXCEPTION 'system_state: emergency_run_id must reference an active Emergency Stop run'
                    USING ERRCODE = 'check_violation';
            END IF;
            IF OLD.emergency_run_id IS NOT NULL AND NEW.emergency_run_id IS DISTINCT FROM OLD.emergency_run_id
                AND EXISTS (
                    SELECT 1 FROM emergency_runs r WHERE r.id = OLD.emergency_run_id AND r.status <> 'RELEASED'
                ) THEN
                RAISE EXCEPTION 'system_state: emergency_run_id of an active run is cleared only after RELEASED'
                    USING ERRCODE = 'check_violation';
            END IF;
            IF NEW.risk_status = 'HALTED' AND OLD.risk_status <> 'HALTED' AND NOT EXISTS (
                SELECT 1 FROM emergency_runs r WHERE r.id = NEW.emergency_run_id AND r.status <> 'RELEASED'
            ) THEN
                RAISE EXCEPTION 'system_state: HALTED requires an active Emergency Stop run (account %)', NEW.account_id
                    USING ERRCODE = 'check_violation';
            END IF;
            IF OLD.risk_status = 'HALTED' AND NEW.risk_status = 'HALTED'
                AND NEW.risk_status_changed_at_ms IS DISTINCT FROM OLD.risk_status_changed_at_ms THEN
                RAISE EXCEPTION 'system_state: risk_status_changed_at_ms is frozen while HALTED'
                    USING ERRCODE = 'check_violation';
            END IF;
            IF OLD.risk_status = 'HALTED' AND NEW.risk_status <> 'HALTED' THEN
                IF NEW.risk_status <> 'NORMAL' THEN
                    RAISE EXCEPTION 'system_state: HALTED is released only to NORMAL' USING ERRCODE = 'check_violation';
                END IF;
                IF NEW.emergency_run_id IS NOT NULL OR EXISTS (
                    SELECT 1 FROM emergency_runs r WHERE r.account_id = NEW.account_id AND r.status <> 'RELEASED'
                ) THEN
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

_REANCHOR = """
        CREATE OR REPLACE FUNCTION ctb_equity_reanchor_guard() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.confirmed_audit_id IS NULL THEN
                RETURN NEW;
            END IF;
            IF NOT (NEW.peak_equity = NEW.equity AND NEW.day_start_equity = NEW.equity) THEN
                RAISE EXCEPTION 'equity_snapshots: a reanchored snapshot has peak_equity = day_start_equity = equity'
                    USING ERRCODE = 'check_violation';
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM audit_log a
                WHERE a.id = NEW.confirmed_audit_id AND a.confirmed AND a.account_id = NEW.account_id
                    AND (
                        a.action = 'risk.anchors.reset'
                        OR (
                            a.action = 'risk.halted.release'
                            AND EXISTS (
                                SELECT 1 FROM system_state s
                                WHERE s.account_id = NEW.account_id AND s.risk_status = 'HALTED'
                            )
                        )
                    )
            ) THEN
                RAISE EXCEPTION 'equity_snapshots: confirmed_audit_id % must be a confirmed audit_log entry '
                    'risk.anchors.reset (or risk.halted.release while HALTED) for the same account', NEW.confirmed_audit_id
                    USING ERRCODE = 'check_violation';
            END IF;
            RETURN NEW;
        END
        $$
        """

# Тексти функцій міграції 0010 (для відкату).
_GUARD_0010 = """
        CREATE OR REPLACE FUNCTION ctb_system_state_guard() RETURNS trigger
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

_REANCHOR_0010 = """
        CREATE OR REPLACE FUNCTION ctb_equity_reanchor_guard() RETURNS trigger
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


def upgrade() -> None:
    op.execute(_GUARD)
    op.execute(_REANCHOR)


def downgrade() -> None:
    op.execute(_GUARD_0010)
    op.execute(_REANCHOR_0010)
