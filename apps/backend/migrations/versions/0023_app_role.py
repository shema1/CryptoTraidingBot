"""Роль застосунку `ctb_app`: не власник, без `DISABLE TRIGGER` і без змін журналів (T0.14, рішення 0069).

- Роль створюється без пароля, якщо її ще немає (пароль ставить `infra/db/init/02-app-role.sh`). Наявна роль із зайвими
  атрибутами чи членством зупиняє міграцію: мовчки забирати права, які хтось видав свідомо, не можна.
- Права рівня БД: `CONNECT` ролі; у `PUBLIC` забирається `CONNECT`, `TEMP` і `CREATE` на схему `public`.
- Таблиці — `SELECT, INSERT, UPDATE`, послідовності — `USAGE, SELECT`; те саме для майбутніх таблиць власника (default
  privileges). `DELETE` не видається ніде: у коді його немає. Журнали (append-only за тригером `ctb_forbid_mutation` і
  факти, які лише додаються) — `SELECT, INSERT`; `holdout_openings` — `UPDATE` лише колонки `result`;
  `alembic_version` — лише `SELECT`. Нова append-only таблиця в наступній міграції сама забирає `UPDATE`.
- Усі тригерні функції `ctb_*` — із закріпленим `search_path`, щоб тимчасова таблиця не підмінила журнал. `CREATE OR
  REPLACE FUNCTION` закріплення скидає: наступна міграція, що перезаписує функцію, має поставити його знову.

Відкат забирає права ролі в цій БД і закріплення, але роль лишає (вона спільна для всіх БД кластера) і не повертає
`PUBLIC` права на БД: наступній версії схеми вони не потрібні.

Revision ID: 0023
Revises: 0022
Create Date: 2026-12-24 00:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0023"
down_revision: str | None = "0022"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

ROLE = "ctb_app"

# Паралельні міграції кількох БД одного кластера (тести) створюють роль одночасно: друга чекає першу й отримує
# `unique_violation`, а не `duplicate_object`.
CREATE_ROLE_SQL = f"""
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') THEN
        CREATE ROLE {ROLE} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
    END IF;
EXCEPTION WHEN duplicate_object OR unique_violation THEN
    NULL;
END
$$
"""  # noqa: RUF100, S608

CHECK_ROLE_SQL = f"""
DO $$
DECLARE
    problem text;
BEGIN
    SELECT concat_ws(', ',
               CASE WHEN r.rolsuper THEN 'SUPERUSER' END,
               CASE WHEN r.rolcreatedb THEN 'CREATEDB' END,
               CASE WHEN r.rolcreaterole THEN 'CREATEROLE' END,
               CASE WHEN r.rolreplication THEN 'REPLICATION' END,
               CASE WHEN r.rolbypassrls THEN 'BYPASSRLS' END,
               CASE WHEN r.rolname = current_user THEN 'the role runs migrations itself' END,
               (SELECT 'member of ' || string_agg(o.rolname, ', ' ORDER BY o.rolname)
                FROM pg_roles o
                WHERE o.oid <> r.oid AND NOT r.rolsuper AND pg_has_role(r.oid, o.oid, 'MEMBER')
                  AND (o.rolsuper OR o.rolname = current_user
                       OR o.rolname IN ('pg_execute_server_program', 'pg_write_server_files', 'pg_read_server_files'))))
    INTO problem
    FROM pg_roles r WHERE r.rolname = '{ROLE}';
    IF problem <> '' THEN
        RAISE EXCEPTION 'role {ROLE} has excess rights: %', problem
            USING HINT = 'docs/runbooks/getting-started.md, розділ про роль застосунку';
    END IF;
END
$$
"""  # noqa: S608 — лише константи модуля

# `ctb_readonly` у БД, створеній заново (відновлення з копії), міг заходити лише через `PUBLIC`: вхід лишається.
DATABASE_RIGHTS_SQL = f"""
DO $$
DECLARE
    db text := current_database();
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'ctb_readonly' AND has_database_privilege(oid, db, 'CONNECT')) THEN
        EXECUTE format('GRANT CONNECT ON DATABASE %I TO ctb_readonly', db);
    END IF;
    EXECUTE format('REVOKE CONNECT, TEMPORARY ON DATABASE %I FROM PUBLIC', db);
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO {ROLE}', db);
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
END
$$
"""  # noqa: S608 — лише константи модуля

TABLE_RIGHTS_SQL = f"""
DO $$
DECLARE
    item record;
BEGIN
    FOR item IN
        SELECT c.relname, EXISTS (
            SELECT FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid
            WHERE t.tgrelid = c.oid AND p.proname = 'ctb_forbid_mutation'
        ) AS append_only
        FROM pg_class c
        WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p')
        ORDER BY c.relname
    LOOP
        IF item.relname = 'alembic_version' THEN
            EXECUTE format('GRANT SELECT ON public.%I TO {ROLE}', item.relname);
        ELSIF item.append_only
            OR item.relname IN ('decision_log', 'equity_snapshots', 'fills', 'risk_events', 'holdout_openings') THEN
            EXECUTE format('GRANT SELECT, INSERT ON public.%I TO {ROLE}', item.relname);
        ELSE
            EXECUTE format('GRANT SELECT, INSERT, UPDATE ON public.%I TO {ROLE}', item.relname);
        END IF;
    END LOOP;
    GRANT UPDATE (result) ON public.holdout_openings TO {ROLE};
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {ROLE};
END
$$
"""  # noqa: S608 — лише константи модуля

# Лише для об'єктів, які створить роль, що виконує міграції, тобто власник.
DEFAULT_RIGHTS_SQL = (
    f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE ON TABLES TO {ROLE}",
    f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO {ROLE}",
)


def _search_path_sql(action: str) -> str:
    return f"""
DO $$
DECLARE
    function regprocedure;
BEGIN
    FOR function IN
        SELECT oid::regprocedure FROM pg_proc
        WHERE pronamespace = 'public'::regnamespace AND prorettype = 'trigger'::regtype AND proname LIKE 'ctb\\_%'
    LOOP
        EXECUTE format('ALTER FUNCTION %s {action}', function);
    END LOOP;
END
$$
"""  # noqa: S608 — лише константи модуля


REVOKE_SQL = f"""
DO $$
DECLARE
    item record;
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') THEN
        RETURN;
    END IF;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM {ROLE};
    ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON SEQUENCES FROM {ROLE};
    FOR item IN
        SELECT relname FROM pg_class
        WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'p') ORDER BY relname
    LOOP
        EXECUTE format('REVOKE ALL ON public.%I FROM {ROLE}', item.relname);
    END LOOP;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM {ROLE};
    EXECUTE format('REVOKE ALL ON DATABASE %I FROM {ROLE}', current_database());
END
$$
"""  # noqa: S608 — лише константи модуля


def upgrade() -> None:
    op.execute(CREATE_ROLE_SQL)
    op.execute(CHECK_ROLE_SQL)
    op.execute(DATABASE_RIGHTS_SQL)
    op.execute(TABLE_RIGHTS_SQL)
    for statement in DEFAULT_RIGHTS_SQL:
        op.execute(statement)
    op.execute(_search_path_sql("SET search_path = pg_catalog, public, pg_temp"))


def downgrade() -> None:
    op.execute(_search_path_sql("RESET search_path"))
    op.execute(REVOKE_SQL)
