"""Постановка задач воркера з командного рядка (T1.11, рішення `docs/decisions/0023-market-data-bootstrap.md`).

`python -m app.jobs.enqueue market-data` ставить у чергу три задачі, які виконує воркер (`python -m app.jobs.worker`):

- `refresh_instruments` — кеш правил інструментів режиму `demo` (крок лота, тік, мінімальний номінал, лістинг) для
  розміру позиції в дослідженнях; лише поки ботів цього режиму немає (паузи ботів зводить торговий процес, T1.7);
- `backfill_candles` — свічки 1h і funding для торгового символу і всіх `RESEARCH_SYMBOLS`;
- `backfill_derivatives` — open interest, premium, mark/index і long/short для `RESEARCH_SYMBOLS`.

`python -m app.jobs.enqueue order-flow [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--symbol S ...]` ставить
`backfill_order_flow` — годинні агрегати потоку ордерів з публічного архіву угод Bybit (T2.26, рішення 0060) для
`RESEARCH_SYMBOLS` (або лише `--symbol`) від `ORDER_FLOW_START_MS` (або `--from`) до вчора включно (або `--to`
включно); одночасно `ORDER_FLOW_PARALLEL_DAYS` діб. Звірка з `volume` потребує свічок 1h — спершу `market-data`.
Аргументи перевіряє та сама функція, що й `POST /data/order-flow` (`validate_order_flow_request`, T6.18): символи —
лише з налаштувань (`TRADING_SYMBOL`, `RESEARCH_SYMBOLS`), `--from` не раніше `ORDER_FLOW_START_MS`, `--to` не
пізніше вчора.

Backfill — від `BACKFILL_START_MS`. Задачі інкрементальні (курсор — `max(час)` у БД, вставка `ON CONFLICT DO NOTHING`),
тож повторний запуск докачує лише нове й не створює дублів. Поки задача з тим самим `dedup_key` у `QUEUED`/`RUNNING`,
друга не ставиться: повертається id наявної.

Команда працює лише з БД: мережі, ключів біржі й rate limiter у неї немає. До біржі ходить воркер — зі своєю
часткою IP-ліміту (ТЗ §6.5). Свічки за розкладом і далі качатиме торговий процес (T5, `MarketDataSync`); ця команда —
спосіб отримати історію для етапу 2 раніше.

Коди виходу: 0 — задачі в черзі; 1 — необроблений виняток; 2 — аргументи (argparse); 11 — БД недоступна;
15 — конфіг невалідний (немає `POSTGRES_PASSWORD`).
"""

from __future__ import annotations

import argparse
import asyncio
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import now_ms
from app.core.config import Settings
from app.core.db import create_engine, session_factory
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.data.backfill import backfill_symbols, enqueue_backfill_job
from app.data.derivatives import derivative_symbols, enqueue_derivatives_job
from app.data.order_flow import OrderFlowRequest as OrderFlowRequest  # CLI і тести беруть звідси
from app.data.order_flow import (
    enqueue_order_flow_job,
    order_flow_job_params,
    parse_order_flow_job_params,
    validate_order_flow_request,
)
from app.jobs.worker import enqueue_instruments_job

EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_ARGS_INVALID: Final = 2
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_CONFIG_INVALID: Final = 15

COMMAND_MARKET_DATA: Final = "market-data"
COMMAND_ORDER_FLOW: Final = "order-flow"
_DAY_MS: Final = 86_400_000

_LOG = get_logger("app.jobs.enqueue")


@dataclass(frozen=True, slots=True)
class MarketDataJobs:
    """Id задач у черзі (нових або вже активних) і символи, для яких їх просили."""

    instruments_job_id: uuid.UUID
    candles_job_id: uuid.UUID
    candle_symbols: tuple[str, ...]
    derivatives_job_id: uuid.UUID
    derivative_symbols: tuple[str, ...]
    start_ms: int


async def enqueue_market_data(session: AsyncSession, settings: Settings) -> MarketDataJobs:
    """`refresh_instruments`, `backfill_candles` і `backfill_derivatives` у транзакції викликача. Мережі немає."""
    candles = backfill_symbols(trading_symbol=settings.trading_symbol, research_symbols=settings.research_symbols)
    derivatives = derivative_symbols(settings.research_symbols)
    start_ms = settings.backfill_start_ms
    instruments_job = await enqueue_instruments_job(session, symbols=candles)
    candles_job = await enqueue_backfill_job(session, symbols=candles, start_ms=start_ms)
    derivatives_job = await enqueue_derivatives_job(session, symbols=derivatives, start_ms=start_ms)
    return MarketDataJobs(
        instruments_job_id=instruments_job,
        candles_job_id=candles_job,
        candle_symbols=candles,
        derivatives_job_id=derivatives_job,
        derivative_symbols=derivatives,
        start_ms=start_ms,
    )


def order_flow_request(settings: Settings, args: argparse.Namespace) -> OrderFlowRequest:
    """Аргументи `order-flow` поверх конфігу. Помилка (символ, межі) — `ValueError` до БД.

    Перевірка та сама, що в API (`validate_order_flow_request`): `OrderFlowRequestError` — підклас `ValueError`.
    """
    request = validate_order_flow_request(
        settings,
        symbols=args.symbol or None,
        start_ms=None if args.date_from is None else _day_ms(args.date_from),
        end_ms=None if args.date_to is None else _day_ms(args.date_to) + _DAY_MS,
        now=now_ms(),
    )
    parse_order_flow_job_params(
        order_flow_job_params(
            request.symbols, request.start_ms, request.end_ms, parallel_days=settings.order_flow_parallel_days
        )
    )
    return request


def _day_ms(value: str) -> int:
    try:
        day = datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError as exc:
        raise ValueError(f"дата має бути YYYY-MM-DD: {value!r}") from exc
    return int(day.timestamp()) * 1000


async def run(settings: Settings, args: argparse.Namespace | None = None) -> int:
    """Одна транзакція: усі задачі або жодної. `args` без `order-flow` (або `None`) — `market-data`."""
    if args is not None and args.command == COMMAND_ORDER_FLOW:
        return await _run_order_flow(settings, args)
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("enqueue_config_invalid", reason="POSTGRES_PASSWORD")
        return EXIT_CONFIG_INVALID
    engine = create_engine(url)
    try:
        sessions = session_factory(engine)
        async with sessions() as session, session.begin():
            jobs = await enqueue_market_data(session, settings)
    except (OSError, SQLAlchemyError) as exc:
        _LOG.error("enqueue_db_unavailable", error_type=type(exc).__name__)
        return EXIT_DB_UNAVAILABLE
    finally:
        await engine.dispose()
    _LOG.info(
        "market_data_enqueued",
        instruments_job_id=str(jobs.instruments_job_id),
        candles_job_id=str(jobs.candles_job_id),
        candle_symbols=list(jobs.candle_symbols),
        derivatives_job_id=str(jobs.derivatives_job_id),
        derivative_symbols=list(jobs.derivative_symbols),
        start_ms=jobs.start_ms,
        hint="виконає воркер: python -m app.jobs.worker",
    )
    return EXIT_OK


async def _run_order_flow(settings: Settings, args: argparse.Namespace) -> int:
    try:
        request = order_flow_request(settings, args)
    except ValueError as exc:
        _LOG.error("enqueue_args_invalid", command=COMMAND_ORDER_FLOW, error=str(exc))
        return EXIT_ARGS_INVALID
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("enqueue_config_invalid", reason="POSTGRES_PASSWORD")
        return EXIT_CONFIG_INVALID
    engine = create_engine(url)
    try:
        sessions = session_factory(engine)
        async with sessions() as session, session.begin():
            job_id = await enqueue_order_flow_job(
                session,
                symbols=request.symbols,
                start_ms=request.start_ms,
                end_ms=request.end_ms,
                parallel_days=settings.order_flow_parallel_days,
            )
    except (OSError, SQLAlchemyError) as exc:
        _LOG.error("enqueue_db_unavailable", error_type=type(exc).__name__)
        return EXIT_DB_UNAVAILABLE
    finally:
        await engine.dispose()
    _LOG.info(
        "order_flow_enqueued",
        job_id=str(job_id),
        symbols=list(request.symbols),
        start_ms=request.start_ms,
        end_ms=request.end_ms,
        parallel_days=settings.order_flow_parallel_days,
        hint="виконає воркер: python -m app.jobs.worker",
    )
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.jobs.enqueue`."""
    args = _parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        # Текст помилки без значень (`hide_input_in_errors`), але логера ще немає: лише код виходу.
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="enqueue")
    try:
        return asyncio.run(run(settings, args))
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1; текст винятку в stderr без маски не потрапляє
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.jobs.enqueue",
        description="Поставити задачі воркера. Лише БД: мережі й ключів біржі немає.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        COMMAND_MARKET_DATA,
        help="кеш інструментів і історія свічок 1h, funding і деривативів від BACKFILL_START_MS (виконає воркер)",
    )
    flow = commands.add_parser(
        COMMAND_ORDER_FLOW,
        help="годинні агрегати потоку ордерів з архіву угод Bybit від ORDER_FLOW_START_MS до вчора (виконає воркер)",
    )
    flow.add_argument("--from", dest="date_from", metavar="YYYY-MM-DD", help="перша доба (UTC), замість конфігу")
    flow.add_argument("--to", dest="date_to", metavar="YYYY-MM-DD", help="остання доба включно (UTC); без — вчора")
    flow.add_argument(
        "--symbol", action="append", metavar="SYMBOL", help="символ CCXT, напр. LTC/USDT:USDT; можна кілька разів"
    )
    return parser.parse_args(list(argv) if argv is not None else None)


if __name__ == "__main__":
    raise SystemExit(main())
