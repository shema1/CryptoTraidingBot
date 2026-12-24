"""Роль застосунку `ctb_app` (T0.14, рішення 0069, міграція 0023): журнали не змінити, не видалити й не підмінити.

Перелік append-only таблиць і тригерних функцій береться з каталогу БД, а не з коду: так тест ловить і майбутню
міграцію, що забула `REVOKE UPDATE` на новому журналі чи `SET search_path` у новій (або перезаписаній) функції.
"""

from __future__ import annotations

import importlib.util
import uuid
from collections.abc import AsyncIterator, Sequence
from types import ModuleType
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import insert, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from app.api.models import AuditLog
from app.core.config import APP_DB_ROLE
from app.core.db import load_models
from app.core.db_role import (
    INSERT_ONLY_TABLES,
    UPDATE_COLUMNS_ONLY,
    DbRoleUnsafe,
    ensure_app_role,
    role_problems,
)
from app.data.models import Candle
from app.ml.models import Experiment, HoldoutOpening
from tests.db.dbutil import BACKEND_DIR, make_engine, run_alembic
from tests.db.factories import HOUR_MS, SYMBOL, T0, make_account, make_audit, make_model, make_order

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

DENIED = "InsufficientPrivilege"

APPEND_ONLY_SQL = """
SELECT DISTINCT c.relname FROM pg_trigger t
JOIN pg_proc p ON p.oid = t.tgfoid
JOIN pg_class c ON c.oid = t.tgrelid
WHERE p.proname = 'ctb_forbid_mutation' AND NOT t.tgisinternal ORDER BY 1
"""


async def denied(conn: AsyncConnection, sql: str, params: dict[str, Any] | None = None) -> None:
    """Команда відхилена саме через брак прав; транзакція тесту живе далі."""
    savepoint = await conn.begin_nested()
    with pytest.raises(DBAPIError) as info:
        await conn.execute(text(sql), params or {})
    await savepoint.rollback()
    assert DENIED in str(info.value.orig), f"{sql}: {info.value.orig}"


async def names(conn: AsyncConnection, sql: str) -> list[str]:
    return [str(name) for name in (await conn.execute(text(sql))).scalars()]


def migration() -> ModuleType:
    path = BACKEND_DIR / "migrations" / "versions" / "0023_app_role.py"
    spec = importlib.util.spec_from_file_location("migration_0023", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ------------------------------------------------------------------------------------------ сама роль


async def test_tests_really_log_in_as_the_app_role(conn: AsyncConnection) -> None:
    row = (await conn.execute(text("SELECT session_user::text, current_user::text"))).one()
    assert tuple(row) == (APP_DB_ROLE, APP_DB_ROLE)


async def test_role_has_no_dangerous_attributes_and_no_memberships(owner_conn: AsyncConnection) -> None:
    row = (
        await owner_conn.execute(
            text(
                "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls,"
                " EXISTS (SELECT 1 FROM pg_auth_members m WHERE m.member = r.oid)"
                " FROM pg_roles r WHERE rolname = :role"
            ),
            {"role": APP_DB_ROLE},
        )
    ).one()
    assert tuple(row) == (True, False, False, False, False, False, False)


# ------------------------------------------------------------------------------------------ журнали


async def test_every_append_only_table_is_closed_for_the_app_role(conn: AsyncConnection) -> None:
    tables = await names(conn, APPEND_ONLY_SQL)
    assert {"audit_log", "order_events", "ledger", "experiment_trials", "bot_trade_results"} <= set(tables)
    for table in tables:
        for sql in (
            f"ALTER TABLE {table} DISABLE TRIGGER ALL",
            f"ALTER TABLE {table} DISABLE TRIGGER USER",
            f"DELETE FROM {table}",  # noqa: S608
            f"TRUNCATE {table} CASCADE",
            f"DROP TABLE {table} CASCADE",
        ):
            if sql.startswith(("ALTER", "DROP")):
                await not_owner(conn, sql)
            else:
                await denied(conn, sql)
        # Жодної колонки: `GRANT UPDATE (колонка)` на журналі — теж дірка.
        writable = await conn.scalar(
            text("SELECT has_any_column_privilege(CAST(:t AS regclass), 'UPDATE')"), {"t": f"public.{table}"}
        )
        assert writable is False, table
        assert await conn.scalar(text(f"SELECT count(*) >= 0 FROM {table}")) is True  # noqa: S608


async def not_owner(conn: AsyncConnection, sql: str) -> None:
    savepoint = await conn.begin_nested()
    with pytest.raises(DBAPIError, match=r"must be owner of|permission denied"):
        await conn.execute(text(sql))
    await savepoint.rollback()


@pytest.mark.parametrize("table", INSERT_ONLY_TABLES)
async def test_money_facts_are_insert_only(conn: AsyncConnection, table: str) -> None:
    column = (
        await conn.execute(
            text(
                "SELECT attname FROM pg_attribute WHERE attrelid = CAST(:t AS regclass) AND attnum > 1"
                " AND NOT attisdropped ORDER BY attnum LIMIT 1"
            ),
            {"t": f"public.{table}"},
        )
    ).scalar_one()
    await denied(conn, f"UPDATE {table} SET {column} = {column}")  # noqa: S608
    await denied(conn, f"DELETE FROM {table}")  # noqa: S608
    await denied(conn, f"TRUNCATE {table} CASCADE")


async def test_triggers_cannot_be_bypassed_by_session_settings_or_new_objects(conn: AsyncConnection) -> None:
    await denied(conn, "SET LOCAL session_replication_role = 'replica'")
    await denied(conn, "CREATE TABLE public.ctb_app_probe (x int)")
    await denied(conn, "CREATE FUNCTION public.ctb_app_probe() RETURNS int LANGUAGE sql AS 'SELECT 1'")
    # Тимчасова таблиця `audit_log` підмінила б журнал для тригера підтвердження.
    await denied(conn, "CREATE TEMP TABLE audit_log (id bigint)")
    await denied(conn, "CREATE SCHEMA ctb_app_probe")
    await not_owner(
        conn,
        "CREATE OR REPLACE FUNCTION ctb_forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
    )
    await not_owner(conn, "DROP TRIGGER trg_audit_log_append_only ON audit_log")


async def test_the_role_cannot_become_the_owner(conn: AsyncConnection, owner_db: URL) -> None:
    await denied(conn, f'SET ROLE "{owner_db.username}"')
    await denied(conn, f"ALTER ROLE {APP_DB_ROLE} CREATEDB")


async def test_migration_history_is_read_only(conn: AsyncConnection) -> None:
    assert await names(conn, "SELECT version_num FROM alembic_version") == ["0023"]
    await denied(conn, "UPDATE alembic_version SET version_num = '0022'")
    await denied(conn, "INSERT INTO alembic_version VALUES ('0024')")


# ------------------------------------------------------------------------------------------ hold-out


async def test_holdout_result_is_written_under_a_row_lock_but_nothing_else(conn: AsyncConnection) -> None:
    """`SELECT … FOR UPDATE` потребує `UPDATE` хоча б на одну колонку: допуск моделі має працювати, як раніше."""
    model = await make_model(conn)
    experiment = {
        "id": "exp-role",
        "research_line": SYMBOL,
        "symbols": [SYMBOL],
        "timeframe": "1h",
        "label_type": "meta",
        "primary_strategy": {},
        "params": {},
        "seed": 1,
        "data_from_ms": T0,
        "data_to_ms": T0 + 2 * HOUR_MS,
    }
    await conn.execute(insert(Experiment).values(experiment))
    opening_id = await conn.scalar(
        insert(HoldoutOpening)
        .values(
            research_line=SYMBOL,
            holdout_from_ms=T0,
            holdout_to_ms=T0 + HOUR_MS,
            opening_no=1,
            experiment_id="exp-role",
            model_version=model,
        )
        .returning(HoldoutOpening.id)
    )
    async with AsyncSession(bind=conn, join_transaction_mode="create_savepoint") as session:
        opening = await session.get(HoldoutOpening, opening_id, with_for_update=True, populate_existing=True)
        assert opening is not None
        opening.result = {"gate": "G1", "passed": False}
        await session.commit()
    stored = await conn.scalar(select(HoldoutOpening.result).where(HoldoutOpening.id == opening_id))
    assert stored == {"gate": "G1", "passed": False}
    # Ліміт двох відкриттів тримається на цих рядках: ні видалити, ні перенумерувати, ні пересунути вікно.
    await denied(conn, "DELETE FROM holdout_openings")
    for column in ("opening_no", "holdout_from_ms", "model_version"):
        await denied(conn, f"UPDATE holdout_openings SET {column} = {column}")  # noqa: S608


# ------------------------------------------------------------------------------------------ каталог


async def test_every_trigger_function_has_a_pinned_search_path(conn: AsyncConnection) -> None:
    rows = (
        await conn.execute(
            text(
                "SELECT proname, proconfig FROM pg_proc WHERE pronamespace = 'public'::regnamespace"
                " AND prorettype = 'trigger'::regtype AND proname LIKE 'ctb\\_%'"
            )
        )
    ).all()
    assert len(rows) >= 12
    loose = {name: config for name, config in rows if config != ["search_path=pg_catalog, public, pg_temp"]}
    assert loose == {}, "після CREATE OR REPLACE FUNCTION закріплення зникає — повторіть ALTER FUNCTION … SET"


async def test_a_temporary_table_does_not_replace_the_journal_for_triggers(owner_conn: AsyncConnection) -> None:
    """Другий рубіж: навіть роль, що може створити `pg_temp.audit_log`, тригера підтвердження не обдурить."""
    account = await make_account(owner_conn)
    # Справжній запис — непідтверджений; тимчасовий з тим самим id каже, що людина підтвердила.
    audit = await make_audit(owner_conn, "risk.config.loosen", confirmed=False, account_id=account)
    await owner_conn.execute(text("CREATE TEMP TABLE audit_log AS SELECT * FROM public.audit_log WHERE false"))
    await owner_conn.execute(
        text("INSERT INTO pg_temp.audit_log SELECT * FROM public.audit_log WHERE id = :id"), {"id": audit}
    )
    await owner_conn.execute(text("UPDATE pg_temp.audit_log SET confirmed = true"))
    loosen = text(
        "INSERT INTO risk_config (account_id, version, params, loosening, confirmed_audit_id, created_at_ms)"
        " VALUES (:account, 1, '{}', true, :audit, 1)"
    )
    values = {"account": account, "audit": audit}
    savepoint = await owner_conn.begin_nested()
    with pytest.raises(DBAPIError, match="must be a confirmed audit_log entry"):
        await owner_conn.execute(loosen, values)
    await savepoint.rollback()
    # Захищає саме закріплений `search_path`: без нього та сама підміна проходить.
    await owner_conn.execute(text("ALTER FUNCTION ctb_require_confirmed_audit() RESET search_path"))
    await owner_conn.execute(loosen, values)


async def test_tables_of_future_migrations_are_usable_without_an_explicit_grant(owner_conn: AsyncConnection) -> None:
    """Забутий `GRANT` не має зламати захист у роботі; `DELETE` не видається ніколи."""
    await owner_conn.execute(text("CREATE TABLE ctb_future (id bigserial PRIMARY KEY, x int)"))
    rights = {
        privilege: await owner_conn.scalar(
            text("SELECT has_table_privilege(:role, 'public.ctb_future', :privilege)"),
            {"role": APP_DB_ROLE, "privilege": privilege},
        )
        for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")
    }
    assert rights == {
        "SELECT": True,
        "INSERT": True,
        "UPDATE": True,
        "DELETE": False,
        "TRUNCATE": False,
        "REFERENCES": False,
        "TRIGGER": False,
    }
    assert await owner_conn.scalar(
        text("SELECT has_sequence_privilege(:role, 'public.ctb_future_id_seq', 'USAGE')"), {"role": APP_DB_ROLE}
    )


async def test_public_has_no_rights_on_the_database(owner_conn: AsyncConnection) -> None:
    rows = await names(
        owner_conn,
        "SELECT a.privilege_type FROM pg_database d, aclexplode(d.datacl) a"
        " WHERE d.datname = current_database() AND a.grantee = 0",
    )
    assert rows == []
    assert not await owner_conn.scalar(
        text("SELECT has_database_privilege(:role, current_database(), 'TEMP')"), {"role": APP_DB_ROLE}
    )


# ------------------------------------------------------------------------------------------ перевірка на старті


async def _problems(conn: AsyncConnection, role: str = APP_DB_ROLE) -> list[tuple[str, str]]:
    return await role_problems(conn, role)


async def test_the_migrated_role_has_no_problems(conn: AsyncConnection, owner_conn: AsyncConnection) -> None:
    """Права міграції й очікування коду збігаються — і очима самої ролі, і очима власника."""
    assert await _problems(conn) == []
    assert await _problems(owner_conn) == []


async def test_the_constants_name_real_tables() -> None:
    tables = set(load_models().tables)
    assert set(INSERT_ONLY_TABLES) <= tables
    assert set(UPDATE_COLUMNS_ONLY) <= tables


async def test_the_owner_is_not_accepted_as_the_app_role(owner_conn: AsyncConnection, owner_db: URL) -> None:
    assert owner_db.username is not None
    assert await _problems(owner_conn, owner_db.username) == [("superuser", owner_db.username)]
    engine = make_engine(owner_db)
    try:
        with pytest.raises(DbRoleUnsafe) as refused:
            await ensure_app_role(engine)
    finally:
        await engine.dispose()
    assert refused.value.problems == [("superuser", owner_db.username)]


async def test_a_missing_role_is_a_problem(owner_conn: AsyncConnection) -> None:
    assert await _problems(owner_conn, "ctb_no_such_role") == [("role_missing", "ctb_no_such_role")]


@pytest.mark.parametrize(
    ("grant", "problem"),
    [
        ("GRANT UPDATE ON audit_log TO ctb_app", ("excess_update", "audit_log")),
        ("GRANT UPDATE (reason) ON audit_log TO ctb_app", ("excess_update", "audit_log")),
        ("GRANT DELETE ON ledger TO ctb_app", ("excess_delete", "ledger")),
        ("GRANT TRUNCATE ON order_events TO ctb_app", ("excess_truncate", "order_events")),
        ("GRANT TRIGGER ON audit_log TO ctb_app", ("excess_trigger", "audit_log")),
        ("GRANT UPDATE ON fills TO ctb_app", ("excess_update", "fills")),
        ("GRANT UPDATE (opening_no) ON holdout_openings TO ctb_app", ("excess_update", "holdout_openings")),
        ("GRANT DELETE ON holdout_openings TO ctb_app", ("excess_delete", "holdout_openings")),
        ("ALTER TABLE jobs OWNER TO ctb_app", ("owner", "jobs")),
        ("ALTER FUNCTION ctb_forbid_mutation() OWNER TO ctb_app", ("owner", "ctb_forbid_mutation()")),
        ("REVOKE UPDATE ON positions FROM ctb_app", ("missing_update", "positions")),
        ("REVOKE INSERT ON orders FROM ctb_app", ("missing_insert", "orders")),
        ("REVOKE SELECT ON bots FROM ctb_app", ("missing_select", "bots")),
        ("REVOKE UPDATE (result) ON holdout_openings FROM ctb_app", ("missing_update", "holdout_openings")),
        ("REVOKE USAGE ON SEQUENCE audit_log_id_seq FROM ctb_app", ("missing_usage", "audit_log_id_seq")),
    ],
)
async def test_a_wrong_right_is_reported(owner_conn: AsyncConnection, grant: str, problem: tuple[str, str]) -> None:
    await owner_conn.execute(text(grant))  # відкочується разом із транзакцією тесту
    assert await _problems(owner_conn) == [problem]


def _on_database(statement: str) -> str:
    return f"DO $$ BEGIN EXECUTE format('{statement}', current_database()); END $$"


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        # Видалення й тригери — не лише на журналах.
        ("GRANT DELETE ON candles TO ctb_app", ("excess_delete", "candles")),
        ("GRANT DELETE ON orders TO PUBLIC", ("excess_delete", "orders")),
        ("GRANT TRUNCATE ON jobs TO ctb_app", ("excess_truncate", "jobs")),
        ("GRANT TRIGGER ON bots TO ctb_app", ("excess_trigger", "bots")),
        # Історія міграцій: підмінена ревізія сховала б потрібну міграцію.
        ("GRANT INSERT ON alembic_version TO ctb_app", ("excess_insert", "alembic_version")),
        ("GRANT INSERT (version_num) ON alembic_version TO ctb_app", ("excess_insert", "alembic_version")),
        ("GRANT UPDATE ON alembic_version TO ctb_app", ("excess_update", "alembic_version")),
        ("GRANT UPDATE (version_num) ON alembic_version TO ctb_app", ("excess_update", "alembic_version")),
        ("GRANT DELETE ON alembic_version TO ctb_app", ("excess_delete", "alembic_version")),
        # Нові об'єкти: тимчасова таблиця чи функція може підмінити журнал. Право через PUBLIC таке саме дієве.
        (_on_database("GRANT TEMPORARY ON DATABASE %I TO ctb_app"), ("excess_database_temp", "<db>")),
        (_on_database("GRANT TEMPORARY ON DATABASE %I TO PUBLIC"), ("excess_database_temp", "<db>")),
        (_on_database("GRANT CREATE ON DATABASE %I TO ctb_app"), ("excess_database_create", "<db>")),
        (_on_database("GRANT CREATE ON DATABASE %I TO PUBLIC"), ("excess_database_create", "<db>")),
        ("GRANT CREATE ON SCHEMA public TO ctb_app", ("excess_schema_create", "public")),
        ("GRANT CREATE ON SCHEMA public TO PUBLIC", ("excess_schema_create", "public")),
        # Параметр вимикає всі тригери сесії.
        (
            "GRANT SET ON PARAMETER session_replication_role TO ctb_app",
            ("excess_parameter", "session_replication_role"),
        ),
        (
            "GRANT ALTER SYSTEM ON PARAMETER session_replication_role TO ctb_app",
            ("excess_parameter", "session_replication_role"),
        ),
        # Права чисті, а захист не діє: тригер вимкнено або його функція шукає таблиці, де скаже сесія.
        (
            "ALTER TABLE audit_log DISABLE TRIGGER trg_audit_log_append_only",
            ("trigger_disabled", "audit_log.trg_audit_log_append_only"),
        ),
        (
            "ALTER TABLE ledger ENABLE REPLICA TRIGGER trg_ledger_no_truncate",
            ("trigger_disabled", "ledger.trg_ledger_no_truncate"),
        ),
        (
            "ALTER TABLE risk_config DISABLE TRIGGER trg_risk_config_confirmed_audit",
            ("trigger_disabled", "risk_config.trg_risk_config_confirmed_audit"),
        ),
        (
            "ALTER FUNCTION ctb_require_confirmed_audit() RESET search_path",
            ("search_path_not_pinned", "ctb_require_confirmed_audit()"),
        ),
        (
            "ALTER FUNCTION ctb_forbid_mutation() SET search_path = pg_temp, public",
            ("search_path_not_pinned", "ctb_forbid_mutation()"),
        ),
    ],
)
async def test_every_way_around_the_protection_is_reported(
    owner_conn: AsyncConnection, change: str, problem: tuple[str, str]
) -> None:
    database = str(await owner_conn.scalar(text("SELECT current_database()")))
    await owner_conn.execute(text(change))  # відкочується разом із транзакцією тесту, зокрема право на параметр
    assert await _problems(owner_conn) == [(problem[0], problem[1].replace("<db>", database))]


@pytest.mark.parametrize("role", ["pg_write_all_data", "pg_signal_backend", "pg_checkpoint", "pg_read_all_data"])
async def test_any_membership_is_reported(owner_conn: AsyncConnection, role: str) -> None:
    """Членство діє на весь кластер, тож лише в транзакції, що відкочується. Роль не має входити в жодну іншу."""
    await owner_conn.execute(text(f"GRANT {role} TO {APP_DB_ROLE}"))
    assert ("member_of", role) in await _problems(owner_conn)


async def test_membership_in_the_owner_role_is_reported_and_stops_the_migration(
    owner_conn: AsyncConnection, owner_db: URL
) -> None:
    """Членство дає `SET ROLE` на власника, тобто й `DISABLE TRIGGER`. Рядок не комітиться."""
    check = text(migration().CHECK_ROLE_SQL)
    await owner_conn.execute(check)  # чиста роль проходить
    await owner_conn.execute(text(f'GRANT "{owner_db.username}" TO {APP_DB_ROLE}'))
    assert ("member_of", str(owner_db.username)) in await _problems(owner_conn)
    with pytest.raises(DBAPIError, match="ctb_app"):
        await owner_conn.execute(check)


# ------------------------------------------------------------------------------------------ стиснуті дані


OLD_CANDLES = 24
OLD_SYMBOL = "ROLEOLD/USDT:USDT"


def _candle(index: int) -> dict[str, Any]:
    return {
        "exchange": "bybit",
        "symbol": OLD_SYMBOL,
        "timeframe": "1h",
        "open_time_ms": T0 + index * HOUR_MS,
        "open": 100,
        "high": 101,
        "low": 99,
        "close": 100,
        "volume": 10,
    }


async def _store_compressed(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.execute(insert(Candle), [_candle(i) for i in range(OLD_CANDLES)])
        chunks: Sequence[str] = [
            str(c)
            for c in (
                await conn.execute(
                    text(
                        "SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('candles',"
                        " older_than => CAST(:to AS bigint), newer_than => CAST(:from AS bigint)) c"
                    ),
                    {"from": T0 - 30 * 24 * HOUR_MS, "to": T0 + 60 * 24 * HOUR_MS},
                )
            ).scalars()
        ]
        assert chunks


@pytest_asyncio.fixture(params=["before-0023", "after-0023"])
async def compressed_candles(owner_db: URL, request: pytest.FixtureRequest) -> AsyncIterator[None]:
    """Свічки в стиснутому чанку: стиснуто до 0023 (як на наявній робочій БД) або після (щоденне стиснення)."""
    engine = make_engine(owner_db)
    try:
        if request.param == "before-0023":
            await run_alembic(owner_db, "downgrade", "0022")
            try:
                await _store_compressed(engine)
            finally:
                await run_alembic(owner_db, "upgrade", "head")
        else:
            await _store_compressed(engine)
        async with engine.connect() as conn:
            assert await _problems(conn) == []  # перехід 0022 → 0023 не дає хибних відмов
        yield
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM candles WHERE symbol = :s"), {"s": OLD_SYMBOL})
    finally:
        await engine.dispose()


async def test_compressed_chunks_stay_readable_and_writable(compressed_candles: None, conn: AsyncConnection) -> None:
    compressed = await conn.scalar(
        text(
            "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'candles' AND is_compressed"
            " AND range_start_integer <= :at AND range_end_integer > :at"
        ),
        {"at": T0},
    )
    assert compressed == 1
    count = select(text("count(*)")).select_from(Candle).where(Candle.symbol == OLD_SYMBOL)
    assert await conn.scalar(count) == OLD_CANDLES
    # Дубль у стиснутому чанку (backfill) і новий рядок у ньому ж.
    await conn.execute(pg_insert(Candle).values(_candle(0)).on_conflict_do_nothing())
    assert await conn.scalar(count) == OLD_CANDLES
    await conn.execute(insert(Candle).values(_candle(OLD_CANDLES)))
    await conn.execute(update(Candle).where(Candle.symbol == OLD_SYMBOL, Candle.open_time_ms == T0).values(volume=11))
    assert await conn.scalar(count) == OLD_CANDLES + 1
    # Новий чанк (далеко від наявних) створюється від імені ролі, що не є власником.
    await conn.execute(insert(Candle).values(_candle(24 * 400)))
    assert await conn.scalar(count) == OLD_CANDLES + 2
    await denied(conn, "DELETE FROM candles")


async def test_the_known_gap_reaches_market_series_but_not_journals(
    compressed_candles: None, conn: AsyncConnection
) -> None:
    """Відома межа (рішення 0069): внутрішня `drop_chunk` TimescaleDB 2.17.2 не перевіряє власника.

    Тож `ctb_app` може стерти чанк ринкового ряду. Журнали й факти про гроші мають лишатися звичайними таблицями:
    hypertable з них цю межу перетнула б.
    """
    chunk = await conn.scalar(
        text(
            "SELECT format('%I.%I', chunk_schema, chunk_name) FROM timescaledb_information.chunks"
            " WHERE hypertable_name = 'candles' AND range_start_integer <= :at AND range_end_integer > :at"
        ),
        {"at": T0},
    )
    await conn.execute(text("SELECT _timescaledb_functions.drop_chunk(CAST(:chunk AS regclass))"), {"chunk": chunk})
    assert await conn.scalar(select(text("count(*)")).select_from(Candle).where(Candle.symbol == OLD_SYMBOL)) == 0
    hypertables = set(await names(conn, "SELECT hypertable_name FROM timescaledb_information.hypertables"))
    protected = {*await names(conn, APPEND_ONLY_SQL), *INSERT_ONLY_TABLES, *UPDATE_COLUMNS_ONLY, "orders"}
    assert hypertables & protected == set()


# ------------------------------------------------------------------------------------------ звичайна робота


async def test_the_role_writes_what_the_app_writes(conn: AsyncConnection) -> None:
    account = await make_account(conn)
    order = await make_order(conn, account, "demo", None, origin="ORPHAN", state="OPEN", exchange_order_id="ex-role")
    await conn.execute(text("UPDATE orders SET version = version + 1 WHERE id = :id"), {"id": order})
    audit = await make_audit(conn, "role.probe", target=str(uuid.uuid4()))
    assert await conn.scalar(select(AuditLog.action).where(AuditLog.id == audit)) == "role.probe"
