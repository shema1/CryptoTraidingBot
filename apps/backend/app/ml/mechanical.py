"""Створення механічного артефакту `rule_only` для Demo/Testnet (T5.18, рішення 0065, ТЗ §13).

`python -m app.ml.mechanical create --strategy ema_cross --symbol BTC/USDT:USDT`

Артефакт потрібен, щоб перевірити механіку бота (ордери, SL, звірка, Emergency Stop), коли допущеної моделі ще немає.
Це не модель і не доказ переваги: Live відмовляє йому завжди. Правило — лише з каталогу `PRIMARY_CANDIDATES`,
параметри — значення проєкту за замовчуванням, тож чисел команда не приймає. Журнал спроб не змінюється (N той самий).

Потрібні лише локальна БД і закомічений код: мережі, ключів біржі й воркера немає. Запускати на тому комп'ютері, де
працюватиме бот: каталог `models/` не в git, а БД у кожного комп'ютера своя.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence
from typing import Final

from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import Settings
from app.core.db import create_engine, session_factory
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.data.backfill import backfill_symbols
from app.ml.artifacts import ArtifactError, create_mechanical_model, repo_models_dir
from app.ml.strategy import PRIMARY_CANDIDATES

EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_ARGS_INVALID: Final = 2
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_CONFIG_INVALID: Final = 15
EXIT_REFUSED: Final = 19

COMMAND_CREATE: Final = "create"
_SPECS: Final = {spec.name: spec for spec in PRIMARY_CANDIDATES}

_LOG = get_logger("app.ml.mechanical")


async def run(settings: Settings, *, strategy: str, symbol: str) -> int:
    """Створити артефакт. Символ — лише з налаштувань (`TRADING_SYMBOL`, `RESEARCH_SYMBOLS`): для них є свічки."""
    allowed = backfill_symbols(trading_symbol=settings.trading_symbol, research_symbols=settings.research_symbols)
    if symbol not in allowed:
        _LOG.error("mechanical_symbol_unknown", symbol=symbol, allowed=list(allowed))
        return EXIT_ARGS_INVALID
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("mechanical_config_invalid", reason="POSTGRES_PASSWORD")
        return EXIT_CONFIG_INVALID
    engine = create_engine(url)
    try:
        version = await create_mechanical_model(
            session_factory(engine), spec=_SPECS[strategy], trade_symbol=symbol, root=repo_models_dir()
        )
    except ArtifactError as exc:
        _LOG.error("mechanical_refused", reason=str(exc))
        return EXIT_REFUSED
    except (OSError, SQLAlchemyError) as exc:
        _LOG.error("mechanical_failed", error_type=type(exc).__name__, hint="БД недоступна або models/ не пишеться")
        return EXIT_DB_UNAVAILABLE
    finally:
        await engine.dispose()
    _LOG.info("mechanical_model_created", model_version=version, strategy=strategy, symbol=symbol)
    sys.stdout.write(f"{version}\nЛише Demo/Testnet: перевірка механіки, не модель. Live її не приймає.\n")
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.ml.mechanical`."""
    args = _parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        # Текст помилки без значень (`hide_input_in_errors`), але логера ще немає: лише код виходу.
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="mechanical")
    try:
        return asyncio.run(run(settings, strategy=args.strategy, symbol=args.symbol))
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1; текст винятку в stderr без маски не потрапляє
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.ml.mechanical",
        description="Механічний артефакт rule_only лише для Demo/Testnet. Лише БД: мережі й ключів біржі немає.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser(
        COMMAND_CREATE, help="створити й зареєструвати артефакт з параметрами за замовчуванням", allow_abbrev=False
    )
    create.add_argument("--strategy", required=True, choices=sorted(_SPECS), help="правило з каталогу")
    create.add_argument(
        "--symbol", required=True, metavar="SYMBOL", help="символ CCXT з налаштувань, напр. BTC/USDT:USDT"
    )
    return parser.parse_args(list(argv) if argv is not None else None)


if __name__ == "__main__":
    raise SystemExit(main())
