"""Міграції: upgrade → downgrade -1 → upgrade, відсутність дрейфу моделей, TimescaleDB, тригери (T0.4)."""

from __future__ import annotations

import uuid
from collections.abc import Sequence

import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Update, select, text, update
from sqlalchemy.engine import URL, Connection
from sqlalchemy.exc import DBAPIError

from app.core.db import load_models
from app.core.db_role import role_problems
from app.exchange.models import ExchangeAccount
from tests.db.dbutil import clear_mechanical_rows, make_engine, run_alembic
from tests.db.factories import make_account, make_mechanical_model

pytestmark = pytest.mark.integration

DAY_MS = 86_400_000
HYPERTABLES = {
    "candles",
    "open_interest",
    "premium_index",
    "mark_index_candles",
    "long_short_ratio",
    "liquidations_hourly",
    "order_flow_hourly",
}
APPEND_ONLY = {
    "order_events",
    "audit_log",
    "ledger",
    "experiment_trials",
    "risk_config",
    "trial_invalidations",
    "bot_starts",
    "bot_model_swaps",
    "bot_trade_results",
    "drift_checks",
}
FUNCTIONS = {
    "ctb_unix_now_ms",
    "ctb_forbid_mutation",
    "ctb_orders_guard",
    "ctb_bots_guard",
    "ctb_require_confirmed_audit",
    "ctb_api_idempotency_guard",
    "ctb_system_state_guard",
    "ctb_account_system_state",
    "ctb_equity_reanchor_guard",
    "ctb_bot_start_guard",
    "ctb_bot_model_guard",
    "ctb_order_confirmed_audit",
    "ctb_models_mechanical_guard",
    "ctb_bot_mechanical_guard",
}
# CHECK-и механічного артефакту й угод без коридору (0021, T5.18).
MECHANICAL_CHECKS_0021_SQL = (
    "SELECT conname FROM pg_constraint WHERE contype = 'c' AND (conname LIKE 'ck_models_mechanical_%'"
    " OR conname IN ('ck_bot_trade_results_no_corridor_has_no_threshold',"
    " 'ck_bot_trade_results_measured_has_max_loss_streak')) ORDER BY conname"
)
MECHANICAL_CHECKS_0021 = [
    "ck_bot_trade_results_measured_has_max_loss_streak",
    "ck_bot_trade_results_no_corridor_has_no_threshold",
    "ck_models_mechanical_contents",
    "ck_models_mechanical_mark",
]
# CHECK `premium_index` про діапазон години. 0001: open теж у [low, high]; 0004 (T1.9): open — close попередньої
# години (так рахує Bybit), обмежені лише high, low і close.
PREMIUM_CHECKS_0001 = {
    "ck_premium_index_high_ge_low": "CHECK ((high >= low))",
    "ck_premium_index_high_ge_open_close": "CHECK (((high >= open) AND (high >= close)))",
    "ck_premium_index_low_le_open_close": "CHECK (((low <= open) AND (low <= close)))",
}
PREMIUM_CHECKS_0004 = {
    "ck_premium_index_high_ge_low": "CHECK ((high >= low))",
    "ck_premium_index_high_ge_close": "CHECK ((high >= close))",
    "ck_premium_index_low_le_close": "CHECK ((low <= close))",
}
# 0005 (T2.6): час входу кожної угоди спроби поруч з `oos_results` — для PBO за часом.
TRIAL_ENTRY_SQL = (
    "SELECT conname FROM pg_constraint WHERE conrelid = 'experiment_trials'::regclass"
    " AND conname LIKE '%oos_entry_ms%' ORDER BY conname"
)
TRIAL_ENTRY_CHECKS = ["ck_experiment_trials_oos_entry_ms_len", "ck_experiment_trials_oos_entry_ms_non_negative"]

# 0024 (T2.31): CHECK колонки `instruments.funding_interval_min`, як його зберіг PostgreSQL.
FUNDING_INTERVAL_0024_SQL = (
    "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck_instruments_funding_interval_min_positive'"
)
FUNDING_INTERVAL_0024 = "CHECK ((funding_interval_min > 0))"

# 0023 (T0.14): чи має `ctb_app` хоч якесь право на таблиці `orders` і чи закріплено `search_path` тригерних функцій.
APP_ROLE_0023_SQL = "SELECT has_table_privilege('ctb_app', 'orders', 'SELECT, INSERT, UPDATE')"
PINNED_0023_SQL = (
    "SELECT bool_or(proconfig IS NOT NULL) FROM pg_proc WHERE pronamespace = 'public'::regnamespace"
    " AND prorettype = 'trigger'::regtype AND proname LIKE 'ctb%'"
)


async def _scalars(url: URL, sql: str) -> list[object]:
    engine = make_engine(url)
    try:
        async with engine.connect() as conn:
            return list((await conn.execute(text(sql))).scalars())
    finally:
        await engine.dispose()


async def _execute(url: URL, sql: str) -> None:
    engine = make_engine(url)
    try:
        async with engine.begin() as conn:
            await conn.execute(text(sql))
    finally:
        await engine.dispose()


async def _premium_range_checks(url: URL) -> dict[str, str]:
    """CHECK `premium_index` про high/low: ім'я → вираз, як його зберіг PostgreSQL."""
    rows = await _rows(
        url,
        "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint"
        " WHERE conrelid = 'premium_index'::regclass AND contype = 'c' AND conname ~ '_(high|low)_'",
    )
    return {str(name): str(definition) for name, definition in rows}


async def _rows(url: URL, sql: str) -> list[tuple[object, ...]]:
    engine = make_engine(url)
    try:
        async with engine.connect() as conn:
            return [tuple(row) for row in (await conn.execute(text(sql))).all()]
    finally:
        await engine.dispose()


HOLDOUT_UNIQUE_SQL = (
    "SELECT conname FROM pg_constraint WHERE conrelid = 'holdout_openings'::regclass AND contype = 'u' ORDER BY conname"
)
LEDGER_CURSOR_SQL = (
    "SELECT conname FROM pg_constraint WHERE conname IN"
    " ('fk_equity_snapshots_ledger_cursor', 'uq_ledger_id_account_id') ORDER BY conname"
)
RISK_STATUS_0010_SQL = (
    "SELECT tgname FROM pg_trigger WHERE tgname IN ('trg_system_state_guard', 'trg_system_state_no_truncate',"
    " 'trg_exchange_accounts_system_state', 'trg_equity_snapshots_reanchor') ORDER BY tgname"
)
RISK_STATUS_0010_TRIGGERS = [
    "trg_equity_snapshots_reanchor",
    "trg_exchange_accounts_system_state",
    "trg_system_state_guard",
    "trg_system_state_no_truncate",
]
# 0012 (T5.1): ціль 'bot_start' у перевірці підтвердження (старт Live-бота).
BOT_START_SCOPE_SQL = (
    "SELECT position('bot_start' in prosrc) > 0 FROM pg_proc WHERE proname = 'ctb_require_confirmed_audit'"
)
# 0013 (T5.3): числа входу на сигналі, ознака time-stop-виходу, один рядок slippage на ордер.
TIME_STOP_0013_SQL = (
    "SELECT table_name || '.' || column_name FROM information_schema.columns"
    " WHERE (table_name, column_name) IN (('signals', 'max_hold_bars'), ('signals', 'reference_price'),"
    " ('signals', 'entry_atr'), ('orders', 'exit_reason')) ORDER BY 1"
)
TIME_STOP_0013_COLUMNS = ["orders.exit_reason", "signals.entry_atr", "signals.max_hold_bars", "signals.reference_price"]
TIME_STOP_0013_INDEXES_SQL = (
    "SELECT indexname FROM pg_indexes WHERE indexname IN"
    " ('uq_orders_time_stop_position_active', 'uq_decision_log_order_id_slippage') ORDER BY 1"
)
# 0014 (T5.4): попередня модель бота, журнал запитів на перемикання, гард моделі бота.
MODEL_SWAP_0014_SQL = (
    "SELECT table_name || '.' || column_name FROM information_schema.columns"
    " WHERE (table_name, column_name) IN (('bots', 'previous_model_version')) ORDER BY 1"
)
# 0017 (T5.8 2/3): журнал щоденних перевірок drift.
DRIFT_CHECKS_0017_SQL = (
    "SELECT tgname FROM pg_trigger WHERE tgrelid = 'drift_checks'::regclass AND NOT tgisinternal ORDER BY tgname"
)
DRIFT_CHECKS_TABLE_SQL = "SELECT to_regclass('public.drift_checks')::text"
DRIFT_CHECKS_0017 = ["trg_drift_checks_append_only", "trg_drift_checks_no_truncate"]
# 0016 (T5.8 1/3): журнал оцінок угод за коридором і індекси під його запити.
TRADE_RESULTS_0016_SQL = (
    "SELECT tgname FROM pg_trigger WHERE tgrelid = 'bot_trade_results'::regclass AND NOT tgisinternal ORDER BY tgname"
)
TRADE_RESULTS_TABLE_SQL = "SELECT to_regclass('public.bot_trade_results')::text"
CORRIDOR_INDEXES_0016_SQL = (
    "SELECT indexname FROM pg_indexes WHERE indexname IN ('ix_decision_log_order_id', 'ix_positions_bot_id') ORDER BY 1"
)
CORRIDOR_INDEXES_0016 = ["ix_decision_log_order_id", "ix_positions_bot_id"]
# 0015 (T5.4 3/3): у зупиненого бота немає pending-моделі.
STOPPED_PENDING_0015_SQL = "SELECT conname FROM pg_constraint WHERE conname = 'ck_bots_stopped_has_no_pending'"
GUARD_0011_SQL = (
    "SELECT position('frozen while HALTED' in prosrc) > 0 FROM pg_proc WHERE proname = 'ctb_system_state_guard'"
)
RISK_STATUS_0010_COLUMNS_SQL = (
    "SELECT table_name || '.' || column_name FROM information_schema.columns"
    " WHERE (table_name, column_name) IN (('system_state', 'risk_status_changed_at_ms'),"
    " ('system_state', 'halt_release_audit_id'), ('equity_snapshots', 'confirmed_audit_id')) ORDER BY 1"
)


async def _gap_source_check(url: URL) -> str:
    rows = await _scalars(
        url,
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck_data_gaps_source'",
    )
    assert len(rows) == 1
    return str(rows[0])


KEY_CHECK_SQL = (
    "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'ck_exchange_accounts_key_check_result'"
)


async def _key_check_definition(url: URL) -> str:
    rows = await _scalars(url, KEY_CHECK_SQL)
    assert len(rows) == 1
    return str(rows[0])


async def _public_tables(url: URL) -> set[str]:
    rows = await _scalars(url, "SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    return {str(r) for r in rows} - {"alembic_version"}


async def _functions(url: URL) -> set[str]:
    rows = await _scalars(url, "SELECT proname FROM pg_proc WHERE pronamespace = 'public'::regnamespace")
    return {str(r) for r in rows}


async def _diff(url: URL) -> Sequence[object]:
    metadata = load_models()
    engine = make_engine(url)
    try:
        async with engine.connect() as conn:

            def _compare(sync_conn: Connection) -> Sequence[object]:
                ctx = MigrationContext.configure(sync_conn, opts={"compare_type": True, "compare_server_default": True})
                return list(compare_metadata(ctx, metadata))

            return await conn.run_sync(_compare)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_upgrade_downgrade_upgrade(owner_db: URL) -> None:
    expected = set(load_models().tables)
    assert await _public_tables(owner_db) == expected
    assert await _functions(owner_db) >= FUNCTIONS
    assert await _premium_range_checks(owner_db) == PREMIUM_CHECKS_0004
    assert await _scalars(owner_db, TRIAL_ENTRY_SQL) == TRIAL_ENTRY_CHECKS

    # 0024 (T2.31): інтервал funding у кеші інструментів. Відкат прибирає колонку разом із CHECK.
    assert await _scalars(owner_db, FUNDING_INTERVAL_0024_SQL) == [FUNDING_INTERVAL_0024]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0023"]
    assert await _scalars(owner_db, FUNDING_INTERVAL_0024_SQL) == []

    # 0023 (T0.14): права ролі застосунку й закріплений `search_path`. Відкат забирає обидва, а роль лишає: вона
    # спільна для всіх БД кластера.
    assert await _scalars(owner_db, APP_ROLE_0023_SQL) == [True]
    assert await _scalars(owner_db, PINNED_0023_SQL) == [True]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0022"]
    assert await _scalars(owner_db, APP_ROLE_0023_SQL) == [False]
    assert await _scalars(owner_db, PINNED_0023_SQL) == [False]
    assert await _scalars(owner_db, "SELECT count(*) FROM pg_roles WHERE rolname = 'ctb_app'") == [1]
    default_acl = "SELECT count(*) FROM pg_default_acl WHERE defaclacl::text LIKE '%ctb_app=%'"
    assert await _scalars(owner_db, default_acl) == [0]

    # 0022 (T3.12): результат `TRADE_PERMISSION_MISSING`. Відкат повертає перелік 0009.
    assert "TRADE_PERMISSION_MISSING" in await _key_check_definition(owner_db)
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0021"]
    definition = await _key_check_definition(owner_db)
    assert "TRADE_PERMISSION_MISSING" not in definition
    for value in ("WITHDRAW_ENABLED", "KEY_INVALID", "READ_ONLY", "CHECK_FAILED"):
        assert value in definition

    # 0021 (T5.18): відкат прибирає статус `MECHANICAL`, його гарди й результат `NO_CORRIDOR`.
    assert await _scalars(owner_db, MECHANICAL_CHECKS_0021_SQL) == MECHANICAL_CHECKS_0021
    await clear_mechanical_rows(owner_db)  # рядки тестів цього воркера; відмову перевіряє окремий тест нижче
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0020"]
    assert await _scalars(owner_db, MECHANICAL_CHECKS_0021_SQL) == []
    assert not {"ctb_models_mechanical_guard", "ctb_bot_mechanical_guard"} & await _functions(owner_db)

    # 0020 (T6.18 2/3): відкат прибирає `process_status`.
    assert "process_status" in await _public_tables(owner_db)
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0019"]
    assert "process_status" not in await _public_tables(owner_db)
    expected -= {"process_status"}

    # 0019 (T2.26): відкат прибирає `order_flow_hourly` і джерело `order_flow` з CHECK `data_gaps.source`.
    assert "order_flow_hourly" in await _public_tables(owner_db)
    assert "'order_flow'" in await _gap_source_check(owner_db)
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0018"]
    assert "order_flow_hourly" not in await _public_tables(owner_db)
    assert "'order_flow'" not in await _gap_source_check(owner_db)
    assert "'liquidations'" in await _gap_source_check(owner_db)
    expected -= {"order_flow_hourly"}

    # 0018 (T6.2 4/4): відкат прибирає підтвердження ручного ордера і повертає CHECK лише на TIME_STOP.
    assert "ctb_order_confirmed_audit" in await _functions(owner_db)
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0017"]
    assert "ctb_order_confirmed_audit" not in await _functions(owner_db)

    # 0017 (T5.8 2/3): відкат прибирає журнал перевірок drift разом із тригерами append-only.
    assert await _scalars(owner_db, DRIFT_CHECKS_0017_SQL) == DRIFT_CHECKS_0017
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0016"]
    assert await _scalars(owner_db, DRIFT_CHECKS_TABLE_SQL) == [None]
    expected -= {"drift_checks"}

    # 0016 (T5.8 1/3): відкат прибирає журнал оцінок угод за коридором разом із тригерами append-only та індекси.
    assert await _scalars(owner_db, TRADE_RESULTS_0016_SQL) == [
        "trg_bot_trade_results_append_only",
        "trg_bot_trade_results_no_truncate",
    ]
    assert await _scalars(owner_db, CORRIDOR_INDEXES_0016_SQL) == CORRIDOR_INDEXES_0016
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0015"]
    assert await _scalars(owner_db, TRADE_RESULTS_TABLE_SQL) == [None]
    assert await _scalars(owner_db, CORRIDOR_INDEXES_0016_SQL) == []
    expected -= {"bot_trade_results"}

    # 0015 (T5.4 3/3): відкат прибирає лише CHECK «у зупиненого бота немає pending».
    assert await _scalars(owner_db, STOPPED_PENDING_0015_SQL) == ["ck_bots_stopped_has_no_pending"]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0014"]
    assert await _scalars(owner_db, STOPPED_PENDING_0015_SQL) == []

    # 0014 (T5.4): відкат прибирає гард моделі бота, журнал запитів і колонку попередньої моделі.
    assert await _scalars(owner_db, MODEL_SWAP_0014_SQL) == ["bots.previous_model_version"]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0013"]
    assert await _scalars(owner_db, MODEL_SWAP_0014_SQL) == []
    assert "ctb_bot_model_guard" not in await _functions(owner_db)
    expected -= {"bot_model_swaps"}
    assert await _public_tables(owner_db) == expected

    # 0013 (T5.3): відкат прибирає колонки, індекси і тригер незмінності ознаки виходу.
    assert await _scalars(owner_db, TIME_STOP_0013_SQL) == TIME_STOP_0013_COLUMNS
    assert await _scalars(owner_db, TIME_STOP_0013_INDEXES_SQL) == [
        "uq_decision_log_order_id_slippage",
        "uq_orders_time_stop_position_active",
    ]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0012"]
    assert await _scalars(owner_db, TIME_STOP_0013_SQL) == []
    assert await _scalars(owner_db, TIME_STOP_0013_INDEXES_SQL) == []
    assert "ctb_orders_exit_reason_guard" not in await _functions(owner_db)

    # 0012 (T5.1): старти ботів. Відкат прибирає таблицю і ціль 'bot_start' у перевірці підтвердження.
    assert await _scalars(owner_db, BOT_START_SCOPE_SQL) == [True]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0011"]
    assert await _scalars(owner_db, BOT_START_SCOPE_SQL) == [False]
    assert "ctb_bot_start_guard" not in await _functions(owner_db)
    expected -= {"bot_starts"}
    assert await _public_tables(owner_db) == expected

    # 0011 (T4.2, рев'ю): посилені тригери статусу Risk Engine. Відкат повертає функції 0010.
    assert await _scalars(owner_db, GUARD_0011_SQL) == [True]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0010"]
    assert await _scalars(owner_db, GUARD_0011_SQL) == [False]

    # 0010 (T4.2): тригери статусу Risk Engine і перезакріплення якорів. Відкат прибирає їх і колонки.
    assert await _scalars(owner_db, RISK_STATUS_0010_SQL) == RISK_STATUS_0010_TRIGGERS
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0009"]
    assert await _scalars(owner_db, RISK_STATUS_0010_SQL) == []
    assert await _scalars(owner_db, RISK_STATUS_0010_COLUMNS_SQL) == []

    # 0009 (T3.6): нові результати перевірки ключа. Відкат повертає старий перелік.
    definition = await _key_check_definition(owner_db)
    for value in ("KEY_INVALID", "READ_ONLY", "CHECK_FAILED"):
        assert value in definition
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0008"]
    definition = await _key_check_definition(owner_db)
    assert "UNVERIFIABLE" in definition
    assert "CHECK_FAILED" not in definition

    # 0008 (T2.18): ліміт відкриттів hold-out — на відрізок для всіх ліній. Відкат повертає `UNIQUE` на лінію.
    assert await _scalars(owner_db, HOLDOUT_UNIQUE_SQL) == ["uq_holdout_openings_segment_opening_no"]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0007"]
    assert await _scalars(owner_db, HOLDOUT_UNIQUE_SQL) == ["uq_holdout_openings_window_opening_no"]
    assert await _public_tables(owner_db) == expected

    # 0007 (T3.4): курсор журналу в знімку капіталу. Відкат прибирає колонку, складений FK і `UNIQUE (id, account_id)`.
    assert await _scalars(owner_db, LEDGER_CURSOR_SQL) == [
        "fk_equity_snapshots_ledger_cursor",
        "uq_ledger_id_account_id",
    ]
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0006"]
    assert await _scalars(owner_db, LEDGER_CURSOR_SQL) == []
    cursor_columns = await _scalars(
        owner_db,
        "SELECT column_name FROM information_schema.columns WHERE (table_name, column_name) IN"
        " (('equity_snapshots', 'ledger_cursor_id'), ('ledger', 'cash_balance'))",
    )
    assert cursor_columns == []
    assert await _public_tables(owner_db) == expected

    # 0006 (T2.6): позначки недійсних спроб. Відкат прибирає таблицю і ціль 'trial' у перевірці підтвердження.
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0005"]
    before_0006 = expected - {"trial_invalidations"}
    assert await _public_tables(owner_db) == before_0006

    # 0005 (T2.6): відкат прибирає `experiment_trials.oos_entry_ms` разом з її CHECK.
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0004"]
    assert await _scalars(owner_db, TRIAL_ENTRY_SQL) == []
    entry_column = await _scalars(
        owner_db,
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_name = 'experiment_trials' AND column_name = 'oos_entry_ms'",
    )
    assert entry_column == []
    # Спроба з угодами до 0005 часу не має: CHECK довжини лишається NOT VALID, рядок — як був.
    await _execute(
        owner_db,
        "INSERT INTO experiments (id, research_line, symbols, timeframe, label_type, primary_strategy, params,"
        " seed, data_from_ms, data_to_ms, created_at_ms) VALUES ('exp-old', 'BTC/USDT:USDT', ARRAY['BTC/USDT:USDT'],"
        " '1h', 'meta', '{}', '{}', 1, 0, 3600000, 0)",
    )
    await _execute(
        owner_db,
        "INSERT INTO experiment_trials (experiment_id, trial_no, state, params, oos_results, metrics, created_at_ms)"
        " VALUES ('exp-old', 1, 'COMPLETE', '{}', '[\"1\"]', '{}', 0)",
    )
    await run_alembic(owner_db, "upgrade", "+1")
    validated = await _scalars(
        owner_db,
        "SELECT convalidated FROM pg_constraint WHERE conname = 'ck_experiment_trials_oos_entry_ms_len'",
    )
    assert validated == [False]
    assert await _scalars(owner_db, "SELECT cardinality(oos_entry_ms) FROM experiment_trials") == [0]
    await run_alembic(owner_db, "downgrade", "-1")

    # 0004 (T1.9): open premium не обмежений [low, high]. Відкат повертає старі CHECK і прибирає рядки,
    # які під ними не могли б існувати; узгоджений рядок лишається.
    await _execute(
        owner_db,
        "INSERT INTO premium_index (exchange, symbol, interval, ts_ms, open, high, low, close) VALUES"
        " ('bybit', 'BTC/USDT:USDT', '1h', 0, 0.0006, 0.0005, 0.0004, 0.0004),"
        " ('bybit', 'BTC/USDT:USDT', '1h', 3600000, 0.00045, 0.0005, 0.0004, 0.0004)",
    )
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0003"]
    assert await _premium_range_checks(owner_db) == PREMIUM_CHECKS_0001
    assert await _scalars(owner_db, "SELECT ts_ms FROM premium_index") == [3600000]

    # 0003 (T1.7): колонка `instruments.launch_time_ms`. Таблиці ті самі, що до 0006.
    await run_alembic(owner_db, "downgrade", "-1")
    assert await _public_tables(owner_db) == before_0006
    assert "ctb_api_idempotency_guard" in await _functions(owner_db)
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0002"]
    launch = await _scalars(
        owner_db,
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_name = 'instruments' AND column_name = 'launch_time_ms'",
    )
    assert launch == []

    await run_alembic(owner_db, "downgrade", "base")
    assert await _public_tables(owner_db) == set()
    assert FUNCTIONS.isdisjoint(await _functions(owner_db))

    await run_alembic(owner_db, "upgrade", "head")
    assert await _public_tables(owner_db) == expected | {
        "bot_starts",
        "bot_model_swaps",
        "bot_trade_results",
        "drift_checks",
        "order_flow_hourly",
        "process_status",
    }
    assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0024"]
    assert await _scalars(owner_db, FUNDING_INTERVAL_0024_SQL) == [FUNDING_INTERVAL_0024]
    assert await _scalars(owner_db, APP_ROLE_0023_SQL) == [True]
    assert await _scalars(owner_db, PINNED_0023_SQL) == [True]
    engine = make_engine(owner_db)
    try:
        async with engine.connect() as conn:
            assert await role_problems(conn) == []  # після відкату й повторного оновлення процеси стартують
    finally:
        await engine.dispose()
    assert "TRADE_PERMISSION_MISSING" in await _key_check_definition(owner_db)
    assert await _scalars(owner_db, MECHANICAL_CHECKS_0021_SQL) == MECHANICAL_CHECKS_0021
    assert {"ctb_models_mechanical_guard", "ctb_bot_mechanical_guard"} <= await _functions(owner_db)
    assert "'order_flow'" in await _gap_source_check(owner_db)
    assert "ctb_order_confirmed_audit" in await _functions(owner_db)
    assert await _scalars(owner_db, DRIFT_CHECKS_0017_SQL) == DRIFT_CHECKS_0017
    assert await _scalars(owner_db, TRADE_RESULTS_0016_SQL) == [
        "trg_bot_trade_results_append_only",
        "trg_bot_trade_results_no_truncate",
    ]
    assert await _scalars(owner_db, CORRIDOR_INDEXES_0016_SQL) == CORRIDOR_INDEXES_0016
    assert await _scalars(owner_db, STOPPED_PENDING_0015_SQL) == ["ck_bots_stopped_has_no_pending"]
    assert await _scalars(owner_db, MODEL_SWAP_0014_SQL) == ["bots.previous_model_version"]
    assert "ctb_bot_model_guard" in await _functions(owner_db)
    assert await _scalars(owner_db, TIME_STOP_0013_SQL) == TIME_STOP_0013_COLUMNS
    assert "ctb_orders_exit_reason_guard" in await _functions(owner_db)
    assert await _scalars(owner_db, BOT_START_SCOPE_SQL) == [True]
    assert await _scalars(owner_db, GUARD_0011_SQL) == [True]
    assert await _scalars(owner_db, RISK_STATUS_0010_SQL) == RISK_STATUS_0010_TRIGGERS
    assert await _scalars(owner_db, RISK_STATUS_0010_COLUMNS_SQL) == [
        "equity_snapshots.confirmed_audit_id",
        "system_state.halt_release_audit_id",
        "system_state.risk_status_changed_at_ms",
    ]
    assert "CHECK_FAILED" in await _key_check_definition(owner_db)
    assert await _scalars(owner_db, HOLDOUT_UNIQUE_SQL) == ["uq_holdout_openings_segment_opening_no"]
    assert await _scalars(owner_db, LEDGER_CURSOR_SQL) == [
        "fk_equity_snapshots_ledger_cursor",
        "uq_ledger_id_account_id",
    ]
    assert await _premium_range_checks(owner_db) == PREMIUM_CHECKS_0004
    assert await _scalars(owner_db, TRIAL_ENTRY_SQL) == TRIAL_ENTRY_CHECKS


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["MECHANICAL", "RETIRED"])
async def test_downgrade_0021_refuses_to_lose_mechanical_rows(owner_db: URL, status: str) -> None:
    """Стара схема не вміщає механічного артефакту: відкат відмовляє й нічого не змінює, а не видаляє рядок."""
    engine = make_engine(owner_db)
    try:
        async with engine.begin() as conn:
            version = await make_mechanical_model(conn)
            await conn.execute(
                text("UPDATE models SET status = :status WHERE model_version = :version"),
                {"status": status, "version": version},
            )
    finally:
        await engine.dispose()
    # Спершу до 0021: `downgrade -1` з head відкотив би 0022 і відмови 0021 не побачив.
    await run_alembic(owner_db, "downgrade", "0021")
    try:
        with pytest.raises(DBAPIError, match="mechanical models or their trade results exist"):
            await run_alembic(owner_db, "downgrade", "-1")
        assert await _scalars(owner_db, "SELECT version_num FROM alembic_version") == ["0021"]
        assert await _scalars(owner_db, MECHANICAL_CHECKS_0021_SQL) == MECHANICAL_CHECKS_0021
        kept = await _rows(owner_db, "SELECT model_version, status FROM models")
        assert (version, status) in kept
    finally:
        await run_alembic(owner_db, "upgrade", "head")  # БД спільна для тестів воркера


@pytest.mark.asyncio
async def test_downgrade_0022_resets_the_new_result_and_keeps_the_others(owner_db: URL) -> None:
    """Стара схема не знає `TRADE_PERMISSION_MISSING`: такий рядок стає «ще не перевірявся» (допуску немає)."""
    engine = make_engine(owner_db)
    try:
        async with engine.begin() as conn:
            ids = {result: await make_account(conn) for result in ("TRADE_PERMISSION_MISSING", "READ_ONLY")}
            for result, account in ids.items():
                await conn.execute(_key_result(account, result))
        await run_alembic(owner_db, "downgrade", "0021")
        try:
            async with engine.connect() as conn:
                rows = await conn.execute(
                    select(
                        ExchangeAccount.id,
                        ExchangeAccount.key_check_result,
                        ExchangeAccount.key_check_at_ms,
                        ExchangeAccount.key_check_details,
                    ).where(ExchangeAccount.id.in_(ids.values()))
                )
                assert {row[0]: tuple(row[1:]) for row in rows} == {
                    ids["TRADE_PERMISSION_MISSING"]: (None, None, None),
                    ids["READ_ONLY"]: ("READ_ONLY", 1, {"reason": "r"}),
                }
            with pytest.raises(DBAPIError, match="ck_exchange_accounts_key_check_result"):
                async with engine.begin() as conn:
                    await conn.execute(_key_result(ids["READ_ONLY"], "TRADE_PERMISSION_MISSING"))
        finally:
            await run_alembic(owner_db, "upgrade", "head")
        async with engine.begin() as conn:
            await conn.execute(_key_result(ids["TRADE_PERMISSION_MISSING"], "TRADE_PERMISSION_MISSING"))
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_upgrade_0024_keeps_every_rule_and_only_marks_rows_as_old(owner_db: URL) -> None:
    """`tick_size` потрібен закриттю Emergency Stop, тож міграція рядків не видаляє: лише `updated_at_ms = 0`
    (наступний `refresh_if_due` перечитає правила) і невідомий інтервал — входи закриті до знімка."""
    columns = (
        "mode, symbol, tick_size, qty_step, min_qty, min_notional, max_qty, max_leverage, launch_time_ms, status,"
        " updated_at_ms"
    )
    symbols = "symbol IN ('MIGA/USDT:USDT', 'MIGB/USDT:USDT')"
    await run_alembic(owner_db, "downgrade", "0023")
    try:
        await _execute(
            owner_db,
            f"INSERT INTO instruments (exchange, {columns}) VALUES"  # noqa: S608 — сталі тесту
            " ('bybit', 'demo', 'MIGA/USDT:USDT', 0.1, 0.001, 0.001, 5, 100, 100, 1585123200000, 'Trading', 1700),"
            " ('bybit', 'live', 'MIGB/USDT:USDT', 0.01, 0.1, 0.1, 5, NULL, 50, 1585123200001, 'Absent', 1800)",
        )
        before = await _rows(owner_db, f"SELECT {columns} FROM instruments WHERE {symbols} ORDER BY symbol")  # noqa: S608
        assert len(before) == 2
    finally:
        await run_alembic(owner_db, "upgrade", "head")  # БД спільна для тестів воркера
    after = await _rows(
        owner_db,
        f"SELECT {columns}, funding_interval_min FROM instruments WHERE {symbols} ORDER BY symbol",  # noqa: S608
    )
    assert after == [(*row[:-1], 0, None) for row in before]
    await _execute(owner_db, f"DELETE FROM instruments WHERE {symbols}")  # noqa: S608


def _key_result(account: uuid.UUID, result: str) -> Update:
    return (
        update(ExchangeAccount)
        .where(ExchangeAccount.id == account)
        .values(key_check_result=result, key_check_at_ms=1, key_check_details={"reason": "r"})
    )


@pytest.mark.asyncio
async def test_models_match_migrations(owner_db: URL) -> None:
    """Моделі й міграції не розходяться (те саме, що `uv run alembic check`)."""
    assert await _diff(owner_db) == []


@pytest.mark.asyncio
async def test_hypertables(owner_db: URL) -> None:
    rows = await _scalars(owner_db, "SELECT hypertable_name FROM timescaledb_information.hypertables")
    assert {str(r) for r in rows} == HYPERTABLES


@pytest.mark.asyncio
async def test_candles_compression_after_7_days_and_no_retention(owner_db: URL) -> None:
    compressed = await _scalars(
        owner_db,
        "SELECT hypertable_name FROM timescaledb_information.hypertables WHERE compression_enabled",
    )
    assert compressed == ["candles"]
    compress_after = await _scalars(
        owner_db,
        "SELECT config->>'compress_after' FROM timescaledb_information.jobs"
        " WHERE proc_name = 'policy_compression' AND hypertable_name = 'candles'",
    )
    assert compress_after == [str(7 * DAY_MS)]
    retention = await _scalars(
        owner_db, "SELECT count(*) FROM timescaledb_information.jobs WHERE proc_name = 'policy_retention'"
    )
    assert retention == [0]


@pytest.mark.asyncio
async def test_integer_now_func_returns_ms(owner_db: URL) -> None:
    [value] = await _scalars(owner_db, "SELECT ctb_unix_now_ms() - (extract(epoch FROM now()) * 1000)::bigint")
    assert value == 0


@pytest.mark.asyncio
async def test_append_only_triggers_installed(owner_db: URL) -> None:
    rows = await _scalars(
        owner_db,
        "SELECT event_object_table || ':' || event_manipulation FROM information_schema.triggers"
        " WHERE trigger_name LIKE 'trg_%_append_only'",
    )
    assert {str(r) for r in rows} == {f"{t}:{op}" for t in APPEND_ONLY for op in ("UPDATE", "DELETE")}
    truncate = await _scalars(
        owner_db,
        "SELECT tgrelid::regclass::text FROM pg_trigger WHERE tgname LIKE 'trg_%_no_truncate'",
    )
    assert {str(r) for r in truncate} == APPEND_ONLY | {"orders", "system_state"}


@pytest.mark.asyncio
async def test_guard_triggers_installed(owner_db: URL) -> None:
    rows = await _scalars(
        owner_db,
        "SELECT tgrelid::regclass::text || ':' || tgname FROM pg_trigger"
        " WHERE NOT tgisinternal AND tgname NOT LIKE 'trg_%_append_only' AND tgname NOT LIKE 'trg_%_no_truncate'"
        " AND tgrelid::regclass::text NOT LIKE '_timescaledb%'",
    )
    assert {str(r) for r in rows} >= {
        "orders:trg_orders_guard",
        "bots:trg_bots_guard",
        "risk_config:trg_risk_config_confirmed_audit",
        "emergency_runs:trg_emergency_runs_confirmed_audit",
        "bot_starts:trg_bot_starts_confirmed_audit",
        "bots:trg_bots_start_guard",
        "bot_model_swaps:trg_bot_model_swaps_confirmed_audit",
        "bots:trg_bots_model_guard",
        "models:trg_models_confirmed_audit",
        "system_state:trg_system_state_guard",
        "exchange_accounts:trg_exchange_accounts_system_state",
        "equity_snapshots:trg_equity_snapshots_reanchor",
    }


@pytest.mark.asyncio
async def test_no_truncated_identifiers(owner_db: URL) -> None:
    """PostgreSQL мовчки обрізає назви до 63 символів — тоді назва в моделі й у БД розходяться."""
    rows = await _scalars(
        owner_db,
        "SELECT conname FROM pg_constraint WHERE connamespace = 'public'::regnamespace AND length(conname) >= 63"
        " UNION ALL SELECT indexname FROM pg_indexes WHERE schemaname = 'public' AND length(indexname) >= 63",
    )
    assert rows == []
