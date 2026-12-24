"""Права ролі застосунку `ctb_app` у БД (T0.14, рішення 0069, міграція `0023`).

Застосунок працює не від власника таблиць, тож append-only тригерів не вимкнути, а рядків журналів не змінити й не
видалити навіть помилкою в коді. Торговий процес, воркер і колектор звіряють це на старті (`ensure_app_role`): після
взяття lock і до роботи. Відмова — лише за доведеного порушення (`DbRoleUnsafe`); збій самого запиту — окремий
виняток `DbRoleCheckUnavailable`, для процесу це «БД недоступна». Працюючий процес перевірка не зупиняє.

`role_problems` дивиться лише в каталог і приймає назву ролі, тож `app/jobs/backup.py verify` перевіряє тим самим
запитом (`ROLE_PROBLEMS_SQL`) і відновлену копію від імені власника.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Final

import asyncpg
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.core.config import APP_DB_ROLE
from app.core.logging import get_logger

__all__ = [
    "INSERT_ONLY_TABLES",
    "ROLE_PROBLEMS_SQL",
    "UPDATE_COLUMNS_ONLY",
    "DbRoleCheckUnavailable",
    "DbRoleUnsafe",
    "ensure_app_role",
    "role_problems",
]

# Факти, які код лише додає: `UPDATE` на них немає, хоч append-only тригера вони й не мають. Самі append-only таблиці
# тут не перелічуються — їх видно з каталогу за тригером `ctb_forbid_mutation`.
INSERT_ONLY_TABLES: Final[tuple[str, ...]] = ("decision_log", "equity_snapshots", "fills", "risk_events")
# `UPDATE` лише названих колонок: на рядках `holdout_openings` тримається ліміт двох відкриттів hold-out.
UPDATE_COLUMNS_ONLY: Final[Mapping[str, tuple[str, ...]]] = {"holdout_openings": ("result",)}
# Службова таблиця Alembic: лише читання.
_READ_ONLY_TABLES: Final[tuple[str, ...]] = ("alembic_version",)

CHECK_TIMEOUT_S: Final = 15.0

_LOG = get_logger(__name__)


def _array(values: Sequence[str]) -> str:
    # Лише константи цього модуля, не введення користувача.
    return "ARRAY[" + ", ".join(f"'{value}'" for value in values) + "]::text[]"


_ALLOWED_COLUMN: Final = " OR ".join(
    f"(t.name = '{table}' AND a.attname = ANY ({_array(columns)}))" for table, columns in UPDATE_COLUMNS_ONLY.items()
)

# Рядки `(problem, object)`; порожньо — права рівно такі, як задумано. `$1` — назва ролі.
# Superuser має всі права одразу, тож для нього достатньо одного рядка: решта лише ховала б причину.
# `excess_*` перевіряються на журналах (append-only, insert-only, `holdout_openings`), `missing_*` — на всіх таблицях.
ROLE_PROBLEMS_SQL: Final = f"""
WITH role AS (
    SELECT oid, rolname::text AS name, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls
    FROM pg_roles WHERE rolname = $1::text
), t AS (
    SELECT c.oid, c.relname::text AS name, c.relowner,
           EXISTS (
               SELECT 1 FROM pg_trigger g JOIN pg_proc p ON p.oid = g.tgfoid
               WHERE g.tgrelid = c.oid AND NOT g.tgisinternal AND p.proname = 'ctb_forbid_mutation'
           ) OR c.relname = ANY ({_array(INSERT_ONLY_TABLES)}) AS insert_only,
           c.relname = ANY ({_array(tuple(UPDATE_COLUMNS_ONLY))}) AS some_columns,
           c.relname = ANY ({_array(_READ_ONLY_TABLES)}) AS read_only
    FROM pg_class c
    WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p')
), updatable AS (
    SELECT t.oid, bool_or(NOT ({_ALLOWED_COLUMN})) AS excess, bool_or({_ALLOWED_COLUMN}) AS expected
    FROM role r CROSS JOIN t JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
    WHERE has_column_privilege(r.oid, t.oid, a.attnum, 'UPDATE')
    GROUP BY t.oid
), found (problem, object) AS (
    SELECT 'role_missing', $1::text WHERE NOT EXISTS (SELECT 1 FROM role)
    UNION ALL SELECT 'superuser', name FROM role WHERE rolsuper
    UNION ALL SELECT 'createdb', name FROM role WHERE rolcreatedb
    UNION ALL SELECT 'createrole', name FROM role WHERE rolcreaterole
    UNION ALL SELECT 'replication', name FROM role WHERE rolreplication
    UNION ALL SELECT 'bypassrls', name FROM role WHERE rolbypassrls
    UNION ALL
    SELECT 'member_of', o.rolname::text
    FROM role r JOIN pg_roles o ON o.oid <> r.oid AND pg_has_role(r.oid, o.oid, 'MEMBER')
    WHERE o.rolsuper
       OR o.rolname IN ('pg_execute_server_program', 'pg_write_server_files', 'pg_read_server_files')
       OR o.oid IN (SELECT relowner FROM t)
       OR o.oid = (SELECT datdba FROM pg_database WHERE datname = current_database())
    UNION ALL
    SELECT 'owner', d.datname::text
    FROM role r JOIN pg_database d ON d.datdba = r.oid AND d.datname = current_database()
    UNION ALL SELECT 'owner', t.name FROM role r JOIN t ON t.relowner = r.oid
    UNION ALL
    SELECT 'owner', p.oid::regprocedure::text
    FROM role r JOIN pg_proc p ON p.proowner = r.oid AND p.pronamespace = 'public'::regnamespace
    UNION ALL SELECT 'schema_missing', 'public' FROM role WHERE NOT EXISTS (SELECT 1 FROM t)
    UNION ALL
    SELECT 'excess_' || lower(x.privilege), t.name
    FROM role r CROSS JOIN t CROSS JOIN (VALUES ('DELETE'), ('TRUNCATE'), ('TRIGGER')) AS x (privilege)
    WHERE (t.insert_only OR t.some_columns) AND t.relowner <> r.oid AND has_table_privilege(r.oid, t.oid, x.privilege)
    UNION ALL
    SELECT 'excess_update', t.name
    FROM role r CROSS JOIN t JOIN updatable u ON u.oid = t.oid
    WHERE t.relowner <> r.oid AND (t.insert_only OR (t.some_columns AND u.excess))
    UNION ALL
    SELECT 'missing_' || lower(x.privilege), t.name
    FROM role r CROSS JOIN t CROSS JOIN (VALUES ('SELECT'), ('INSERT'), ('UPDATE')) AS x (privilege)
    WHERE NOT (t.read_only AND x.privilege <> 'SELECT')
      AND NOT (x.privilege = 'UPDATE' AND (t.insert_only OR t.some_columns))
      AND NOT has_table_privilege(r.oid, t.oid, x.privilege)
    UNION ALL
    SELECT 'missing_update', t.name
    FROM role r CROSS JOIN t LEFT JOIN updatable u ON u.oid = t.oid
    WHERE t.some_columns AND u.expected IS NOT TRUE
    UNION ALL
    SELECT 'missing_usage', c.relname::text
    FROM role r JOIN pg_class c ON c.relnamespace = 'public'::regnamespace AND c.relkind = 'S'
    WHERE NOT has_sequence_privilege(r.oid, c.oid, 'USAGE')
)
SELECT problem, object FROM found
WHERE problem IN ('role_missing', 'superuser') OR NOT EXISTS (SELECT 1 FROM role WHERE rolsuper)
ORDER BY problem, object
"""  # noqa: S608 — лише константи модуля


class DbRoleUnsafe(Exception):
    """Роль сесії має зайві права (журнали не захищені) або їй бракує потрібних (захист позицій не запише рядка)."""

    def __init__(self, problems: Sequence[tuple[str, str]]) -> None:
        self.problems = list(problems)
        super().__init__("права ролі БД не ті, що задумано: " + ", ".join(f"{p}:{o}" for p, o in self.problems[:10]))


class DbRoleCheckUnavailable(Exception):
    """Запит прав не виконався: про права нічого не відомо, це збій БД, а не порушення."""

    def __init__(self, error_type: str) -> None:
        self.error_type = error_type
        super().__init__(f"права ролі БД не перевірено: {error_type}")


async def role_problems(conn: AsyncConnection, role: str = APP_DB_ROLE) -> list[tuple[str, str]]:
    """Порушення прав ролі в поточній БД: `(що не так, об'єкт)`. Порожній список — усе як задумано."""
    rows = (await conn.exec_driver_sql(ROLE_PROBLEMS_SQL, (role,))).all()
    return [(str(problem), str(name)) for problem, name in rows]


async def ensure_app_role(engine: AsyncEngine) -> None:
    """Перевірити роль, від якої `engine` справді підключається. Лише читання каталогу."""
    try:
        async with asyncio.timeout(CHECK_TIMEOUT_S), engine.connect() as conn:
            session_role = str((await conn.exec_driver_sql("SELECT session_user::text")).scalar_one())
            problems = await role_problems(conn, session_role)
    except (OSError, TimeoutError, SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        _LOG.error("db_role_check_unavailable", error_type=type(exc).__name__)
        raise DbRoleCheckUnavailable(type(exc).__name__) from exc
    if problems:
        _LOG.critical(
            "db_role_unsafe",
            role=session_role,
            problems=[f"{problem}:{name}" for problem, name in problems],
            hint="застосуйте міграції (alembic upgrade head) і 02-app-role.sh: docs/runbooks/getting-started.md, "
            "«Перехід наявної БД на роль застосунку»",
        )
        raise DbRoleUnsafe(problems)
    _LOG.info("db_role_ok", role=session_role)
