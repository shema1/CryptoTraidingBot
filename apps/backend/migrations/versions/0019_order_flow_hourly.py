"""Потік ордерів: годинні агрегати `order_flow_hourly` і джерело прогалин `order_flow` (T2.26, рішення 0060).

`order_flow_hourly` — угоди години за стороною taker з публічного архіву угод Bybit (`source = archive`; `ws` —
майбутній live-колектор). PK `(exchange, symbol, open_time_ms)`, усі суми — `NUMERIC`, година без угод — рядок з
нулями (CHECK `empty_hour_zero`). Hypertable з chunk 30 діб без compression — як ряди деривативів 0001.

`data_gaps.source` отримує `order_flow`. Autogenerate зміни CHECK існуючої таблиці не бачить, тож обмеження
перестворюється вручну. Відкат видаляє прогалини `order_flow` (до 0019 їх бути не могло) і таблицю.

Revision ID: 0019
Revises: 0018
Create Date: 2026-12-12 00:00:00.000000+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0019"
down_revision: str | None = "0018"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

DAY_MS = 86_400_000
SERIES_CHUNK_MS = 30 * DAY_MS

# Знімки на момент міграції (джерело в коді — app.data.models.GAP_SOURCES).
GAP_SOURCES_0018 = (
    "candles",
    "open_interest",
    "premium_index",
    "mark_candles",
    "index_candles",
    "long_short",
    "liquidations",
)
GAP_SOURCES_0019 = (*GAP_SOURCES_0018, "order_flow")


def _in(values: Sequence[str]) -> str:
    return "source IN (" + ", ".join(f"'{value}'" for value in values) + ")"


def upgrade() -> None:
    op.create_table(
        "order_flow_hourly",
        sa.Column("exchange", sa.Text(), nullable=False),
        sa.Column("symbol", sa.Text(), nullable=False),
        sa.Column("open_time_ms", sa.BigInteger(), nullable=False),
        sa.Column("n_trades", sa.BigInteger(), nullable=False),
        sa.Column("rpi_n_trades", sa.BigInteger(), nullable=False),
        sa.Column("buy_qty", sa.Numeric(), nullable=False),
        sa.Column("sell_qty", sa.Numeric(), nullable=False),
        sa.Column("buy_notional", sa.Numeric(), nullable=False),
        sa.Column("sell_notional", sa.Numeric(), nullable=False),
        sa.Column("max_trade_notional", sa.Numeric(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.CheckConstraint("exchange IN ('bybit')", name=op.f("ck_order_flow_hourly_exchange")),
        sa.CheckConstraint("source IN ('archive', 'ws')", name=op.f("ck_order_flow_hourly_source")),
        sa.CheckConstraint(
            "symbol ~ '^[A-Z0-9]+/[A-Z0-9]+:[A-Z0-9]+$'", name=op.f("ck_order_flow_hourly_symbol_format")
        ),
        sa.CheckConstraint(
            "n_trades > 0 OR (buy_qty = 0 AND sell_qty = 0 AND buy_notional = 0 AND sell_notional = 0"
            " AND max_trade_notional = 0)",
            name=op.f("ck_order_flow_hourly_empty_hour_zero"),
        ),
        sa.CheckConstraint(
            "n_trades >= 0 AND rpi_n_trades >= 0 AND rpi_n_trades <= n_trades AND buy_qty >= 0 AND sell_qty >= 0"
            " AND buy_notional >= 0 AND sell_notional >= 0 AND max_trade_notional >= 0",
            name=op.f("ck_order_flow_hourly_non_negative"),
        ),
        sa.CheckConstraint(
            "open_time_ms >= 0 AND open_time_ms % 3600000 = 0", name=op.f("ck_order_flow_hourly_open_time_ms_hour")
        ),
        sa.PrimaryKeyConstraint("exchange", "symbol", "open_time_ms", name=op.f("pk_order_flow_hourly")),
    )
    op.execute(
        f"SELECT create_hypertable('order_flow_hourly', by_range('open_time_ms', {SERIES_CHUNK_MS}::bigint),"
        " create_default_indexes => false)"
    )
    op.drop_constraint(op.f("ck_data_gaps_source"), "data_gaps", type_="check")
    op.create_check_constraint(op.f("ck_data_gaps_source"), "data_gaps", _in(GAP_SOURCES_0019))


def downgrade() -> None:
    op.execute("DELETE FROM data_gaps WHERE source = 'order_flow'")
    op.drop_constraint(op.f("ck_data_gaps_source"), "data_gaps", type_="check")
    op.create_check_constraint(op.f("ck_data_gaps_source"), "data_gaps", _in(GAP_SOURCES_0018))
    op.drop_table("order_flow_hourly")
