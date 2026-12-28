"""Вибір двох колонок `PRICE_COLUMNS`, що поступаються потоку ордерів (рішення 0060 розділ 3, T2.27).

`python -m app.ml.order_flow_columns [--experiment exp-0005 --experiment exp-0010] [--json]`

Лише читання БД. Розбивки — з журналу (`experiments.params.validation` ліній BTC `exp-0005` і ETH `exp-0010`, ті
самі фолди, що стадія `order_flow`). Вікно — спільна частина train першого фолду всіх розбивок (`train_coverage_ms`):
один набір колонок для обох ліній (рішення власника 2026-12-22). Рядки — фічі 1h `compute_features()` без деривативів
(`PRICE_COLUMNS` рахуються лише зі свічок) усіх символів експериментів разом, з входом у вікні; свічки читаються лише
до кінця вікна, тож ні тест, ні hold-out не читаються. Вибір — `select_replaced_price_columns`: мітки, угоди й
результати спроб у ньому не беруть участі, і спроби в журнал команда не пише (N не росте).

Результат записується в рішення 0060 (розділ 3) і в `ORDER_FLOW_REPLACED_PRICE_COLUMNS` до першого прогону стадії
`order_flow`. Вибір записано 2026-12-25 з публічних свічок (`choose_from_series`, без журналу); на машині з журналом
команда його звіряє, порядок звірки — у рішенні 0060. `dist_ema_20` і `ema20_slope` пропорційні (кореляція 1), тож
яку з них названо на кроці 1, вирішує похибка float: інша назва лише там вибору не спростовує.

`--coverage` замість вибору рахує рядки, які викинуть прогалини потоку ордерів, за символом і фолдом тих самих
розбивок (`validation.measure_order_flow_coverage`, рішення 0060 розділ 4), і каже, чи пропустить їх стадія. Теж лише
читання БД: свічки, години й прогалини до `holdout_from_ms`, без міток і без hold-out.

Коди виходу: 0 — вибір чи втрати надруковано; 1 — необроблений виняток; 2 — аргументи; 11 — БД недоступна; 13 —
експерименту чи свічок немає або вікно порожнє; 15 — конфіг невалідний; 18 — `--coverage`: стадія відмовить
(`not_covered`), причина надрукована, або година розходиться зі свічкою без відкритої прогалини (`gaps_stale`).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any, Final

import numpy as np
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.db import DB_ERRORS, create_engine, session_factory
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.data.backfill import EXCHANGE
from app.data.gaps import CANDLE_SOURCE
from app.data.models import Candle
from app.ml.features import (
    FEATURE_LOOKBACK_MS,
    HOUR_MS,
    SOURCE_ORDER_FLOW,
    CandleBar,
    FeatureRows,
    OrderFlowGapsStale,
    PriceColumnChoice,
    SymbolData,
    compute_features,
    load_feature_gaps,
    load_order_flow,
    select_replaced_price_columns,
)
from app.ml.models import Experiment
from app.ml.validation import (
    ORDER_FLOW_GAP_HOURS_FROM_MS,
    ORDER_FLOW_MAX_GAP_HOURS,
    ORDER_FLOW_MAX_TRAIN_LOSS,
    OrderFlowCoverage,
    OrderFlowNotCovered,
    ResearchSplit,
    SplitLeakError,
    measure_order_flow_coverage,
    require_order_flow_features,
    split_from_payload,
    train_coverage_ms,
)

_LOG = get_logger("app.ml.order_flow_columns")

# Лінії дослідження потоку ордерів (рішення 0060 розділ 4): BTC — фолди `exp-0005`, ETH — `exp-0010`.
DEFAULT_EXPERIMENTS: Final = ("exp-0005", "exp-0010")

EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_DATA_MISSING: Final = 13
EXIT_CONFIG_INVALID: Final = 15
# Той самий код, яким відмовляє сама стадія (`research.EXIT_ORDER_FLOW_REFUSED`).
EXIT_NOT_COVERED: Final = 18


class ChoiceDataError(ValueError):
    """Даних для вибору немає: експеримент, свічки або спільне вікно."""


@dataclass(frozen=True, slots=True)
class ChoiceReport:
    experiments: tuple[str, ...]
    symbols: tuple[str, ...]
    window_ms: tuple[int, int]
    choice: PriceColumnChoice

    def payload(self) -> dict[str, Any]:
        return {
            "experiments": list(self.experiments),
            "symbols": list(self.symbols),
            "window_ms": list(self.window_ms),
            "window_utc": [_iso(self.window_ms[0]), _iso(self.window_ms[1])],
            "n_rows": self.choice.n_rows,
            "pairs": [
                {"columns": [left, right], "pearson": f"{value:.6f}"} for left, right, value in self.choice.pairs
            ],
            "dropped": list(self.choice.dropped),
            "constant": f"ORDER_FLOW_REPLACED_PRICE_COLUMNS = {tuple(self.choice.dropped)!r}",
        }


@dataclass(frozen=True, slots=True)
class CoverageReport:
    """Втрати рядків на розбивці експерименту. `refusal` — чому стадія `order_flow` відмовить (`None` — пропустить)."""

    experiment: str
    coverage: OrderFlowCoverage
    refusal: str | None

    def payload(self) -> dict[str, Any]:
        return {"experiment": self.experiment, "refusal": self.refusal, **self.coverage.payload()}


def common_train_window(splits: Sequence[ResearchSplit]) -> tuple[int, int]:
    """Спільна частина train першого фолду розбивок. Порожня — `ChoiceDataError`."""
    if not splits:
        raise ChoiceDataError("немає розбивок")
    windows = [train_coverage_ms(split, split.folds[0].index) for split in splits]
    start = max(window[0] for window in windows)
    end = min(window[1] for window in windows)
    if start >= end:
        raise ChoiceDataError("train першого фолду розбивок не перетинається")
    return start, end


def choose_from_series(series: Mapping[str, SymbolData], *, start_ms: int, end_ms: int) -> PriceColumnChoice:
    """Вибір на валідних рядках фіч свічок з входом у `[start_ms, end_ms)`, усі символи разом."""
    rows = compute_features(series, enabled_sources=frozenset())
    inside = (rows.entry_open_time_ms >= start_ms) & (rows.entry_open_time_ms < end_ms) & rows.valid
    return select_replaced_price_columns(_subset(rows, inside))


async def load_splits(
    session: AsyncSession, experiment_ids: Sequence[str]
) -> tuple[tuple[ResearchSplit, ...], tuple[str, ...]]:
    """Розбивки експериментів і їхній спільний набір символів (має збігатися)."""
    splits: list[ResearchSplit] = []
    symbols: tuple[str, ...] | None = None
    for experiment_id in experiment_ids:
        experiment = await session.get(Experiment, experiment_id)
        if experiment is None:
            raise ChoiceDataError(f"експерименту {experiment_id} у журналі немає")
        try:
            splits.append(split_from_payload(experiment.params.get("validation") or {}))
        except SplitLeakError as exc:
            raise ChoiceDataError(f"розбивку {experiment_id} не відновити") from exc
        found = tuple(sorted(experiment.symbols))
        if symbols is not None and found != symbols:
            raise ChoiceDataError("символи експериментів різні: один набір колонок на обидві лінії неможливий")
        symbols = found
    if symbols is None:
        raise ChoiceDataError("немає експериментів")
    return tuple(splits), symbols


async def load_series(
    session: AsyncSession, symbols: Sequence[str], *, start_ms: int, end_ms: int
) -> dict[str, SymbolData]:
    """Свічки 1h `[start_ms - FEATURE_LOOKBACK_MS, end_ms)` і відкриті прогалини свічок. Решти рядів не треба."""
    lo = max(0, start_ms - FEATURE_LOOKBACK_MS)
    series: dict[str, SymbolData] = {}
    for symbol in symbols:
        rows = (
            await session.scalars(
                select(Candle)
                .where(
                    Candle.exchange == EXCHANGE,
                    Candle.symbol == symbol,
                    Candle.timeframe == "1h",
                    Candle.open_time_ms >= lo,
                    Candle.open_time_ms < end_ms,
                )
                .order_by(Candle.open_time_ms)
            )
        ).all()
        if not rows:
            raise ChoiceDataError(f"немає свічок 1h символу {symbol} у вікні")
        gaps = await load_feature_gaps(session, exchange=EXCHANGE, symbol=symbol, start_ms=lo, end_ms=end_ms)
        series[symbol] = SymbolData(
            candles=tuple(
                CandleBar(
                    row.open_time_ms,
                    float(row.open),
                    float(row.high),
                    float(row.low),
                    float(row.close),
                    float(row.volume),
                )
                for row in rows
            ),
            gaps={CANDLE_SOURCE: gaps[CANDLE_SOURCE]},
        )
    return series


async def build_report(session: AsyncSession, experiment_ids: Sequence[str]) -> ChoiceReport:
    splits, symbols = await load_splits(session, experiment_ids)
    start, end = common_train_window(splits)
    if start % HOUR_MS != 0 or end % HOUR_MS != 0:
        raise ChoiceDataError("межі train не вирівняні за 1h")
    series = await load_series(session, symbols, start_ms=start, end_ms=end)
    try:
        choice = await asyncio.to_thread(choose_from_series, series, start_ms=start, end_ms=end)
    except ValueError as exc:
        raise ChoiceDataError(str(exc)) from exc
    return ChoiceReport(experiments=tuple(experiment_ids), symbols=symbols, window_ms=(start, end), choice=choice)


async def build_coverage(session: AsyncSession, experiment_ids: Sequence[str]) -> tuple[CoverageReport, ...]:
    """Втрати рядків через прогалини потоку ордерів на розбивках експериментів. Читає лише до `holdout_from_ms`."""
    splits, symbols = await load_splits(session, experiment_ids)
    loaded: dict[tuple[int, int], dict[str, SymbolData]] = {}
    reports: list[CoverageReport] = []
    for experiment_id, split in zip(experiment_ids, splits, strict=True):
        window = (split.data_from_ms, split.holdout_from_ms)
        if window not in loaded:
            loaded[window] = await _with_order_flow(session, symbols, start_ms=window[0], end_ms=window[1])
        series = loaded[window]
        refusal: str | None = None
        try:
            coverage = await asyncio.to_thread(require_order_flow_features, series, symbols, split)
        except OrderFlowNotCovered as exc:
            refusal = str(exc)
            coverage = await asyncio.to_thread(measure_order_flow_coverage, series, split)
        reports.append(CoverageReport(experiment=experiment_id, coverage=coverage, refusal=refusal))
    return tuple(reports)


async def _with_order_flow(
    session: AsyncSession, symbols: Sequence[str], *, start_ms: int, end_ms: int
) -> dict[str, SymbolData]:
    series = await load_series(session, symbols, start_ms=start_ms, end_ms=end_ms)
    lo = max(0, start_ms - FEATURE_LOOKBACK_MS)
    for symbol, data in series.items():
        flow, gaps = await load_order_flow(session, exchange=EXCHANGE, symbol=symbol, start_ms=lo, end_ms=end_ms)
        series[symbol] = replace(data, order_flow=flow, gaps={**data.gaps, SOURCE_ORDER_FLOW: gaps})
    return series


def coverage_table(coverage: OrderFlowCoverage) -> list[str]:
    """Таблиця втрат і межі — рядки Markdown для звіту стадії й цієї команди."""
    lines = [
        "| Символ | Фолд | Train: рядків | Train: викинуто | OOS: рядків | OOS: викинуто |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in coverage.rows:
        lines.append(
            f"| {row.symbol} | {row.fold_index} | {row.train_rows} | {_lost(row.train_dropped, row.train_rows)} "
            f"| {row.oos_rows} | {_lost(row.oos_dropped, row.oos_rows)} |"
        )
    hours = ", ".join(f"{symbol} — {count}" for symbol, count in coverage.gap_hours.items())
    lines.extend(
        [
            "",
            "Рядок — свічка рішення з повним вікном свічок; викинуто — якщо він читає годину, де обсяг архіву угод не "
            "збігся зі свічкою (або свічки немає), чи годину без угод у знаменнику. Рядок без мітки (на 4h — і без "
            "ATR на початку історії) теж порахований, тож у навчанні рядків може бути менше.",
            "",
            f"Годин прогалин від {_iso(ORDER_FLOW_GAP_HOURS_FROM_MS)} до hold-out: {hours}. Межі, зафіксовані до "
            f"прогону: викинуто не більше {ORDER_FLOW_MAX_TRAIN_LOSS:.0%} рядків train символу у фолді і не більше "
            f"{ORDER_FLOW_MAX_GAP_HOURS} таких годин.",
        ]
    )
    return lines


def _lost(dropped: int, rows: int) -> str:
    return f"{dropped} ({Decimal(dropped) / Decimal(rows):.1%})" if rows else f"{dropped}"


def render_coverage(reports: Sequence[CoverageReport]) -> str:
    lines = ["# Рядки, які викинуть прогалини потоку ордерів (рішення 0060, розділ 4)", ""]
    for report in reports:
        verdict = "у межах" if report.refusal is None else f"**стадія відмовить:** {report.refusal}"
        lines += [f"## Розбивка `{report.experiment}` — {verdict}", "", *coverage_table(report.coverage), ""]
    return "\n".join(lines)


def render_markdown(report: ChoiceReport) -> str:
    payload = report.payload()
    lines = [
        "# Колонки, що поступаються потоку ордерів (рішення 0060, розділ 3)",
        "",
        f"- Експерименти: {', '.join(payload['experiments'])}; символи: {', '.join(payload['symbols'])}.",
        f"- Вікно (train першого фолду, спільне): {payload['window_utc'][0]} — {payload['window_utc'][1]}.",
        f"- Валідних рядків 1h: {payload['n_rows']}.",
        "",
        "| Крок | Пара | Пірсон | Прибрано |",
        "|---|---|---|---|",
    ]
    for step, (pair, dropped) in enumerate(zip(payload["pairs"], payload["dropped"], strict=True), start=1):
        left, right = pair["columns"]
        lines.append(f"| {step} | `{left}` ~ `{right}` | {pair['pearson']} | `{dropped}` |")
    lines += ["", f"`{payload['constant']}`", ""]
    return "\n".join(lines)


async def run(settings: Settings, *, experiment_ids: Sequence[str], as_json: bool, coverage: bool = False) -> int:
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("order_flow_columns_config_invalid", reason="POSTGRES_APP_PASSWORD")
        return EXIT_CONFIG_INVALID
    engine = create_engine(url)
    try:
        async with session_factory(engine)() as session:
            if coverage:
                return _print_coverage(await build_coverage(session, experiment_ids), as_json=as_json)
            report = await build_report(session, experiment_ids)
    except OrderFlowGapsStale as exc:
        _LOG.error(
            "order_flow_columns_gaps_stale",
            reason=str(exc),
            hint="python -m app.jobs.enqueue order-flow звірить прогалини без нового завантаження",
        )
        return EXIT_NOT_COVERED
    except ChoiceDataError as exc:
        _LOG.error("order_flow_columns_data_missing", reason=str(exc)[:200])
        return EXIT_DATA_MISSING
    except DB_ERRORS as exc:
        _LOG.error("order_flow_columns_db_unavailable", error_type=type(exc).__name__)
        return EXIT_DB_UNAVAILABLE
    finally:
        await engine.dispose()
    _LOG.info("order_flow_columns_chosen", dropped=list(report.choice.dropped), n_rows=report.choice.n_rows)
    if as_json:
        sys.stdout.write(json.dumps(report.payload(), ensure_ascii=False, indent=2) + "\n")
    else:
        sys.stdout.write(render_markdown(report))
    return EXIT_OK


def _print_coverage(reports: Sequence[CoverageReport], *, as_json: bool) -> int:
    refused = [report.experiment for report in reports if report.refusal is not None]
    if as_json:
        text = json.dumps([report.payload() for report in reports], ensure_ascii=False, indent=2) + "\n"
    else:
        text = render_coverage(reports)
    sys.stdout.write(text)
    _LOG.info("order_flow_coverage_measured", experiments=[report.experiment for report in reports], refused=refused)
    return EXIT_NOT_COVERED if refused else EXIT_OK


def _subset(rows: FeatureRows, mask: np.ndarray[Any, np.dtype[np.bool_]]) -> FeatureRows:
    picked = np.flatnonzero(mask)
    return FeatureRows(
        columns=rows.columns,
        schema_hash=rows.schema_hash,
        preprocessing_version=rows.preprocessing_version,
        symbol=tuple(rows.symbol[index] for index in picked.tolist()),
        entry_open_time_ms=rows.entry_open_time_ms[picked],
        features_open_time_ms=rows.features_open_time_ms[picked],
        values=rows.values[picked],
        valid=rows.valid[picked],
    )


def _iso(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, tz=dt.UTC).strftime("%Y-%m-%d %H:%M UTC")


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.ml.order_flow_columns",
        description="Які дві колонки PRICE_COLUMNS поступаються потоку ордерів (рішення 0060): кореляція фіч на train "
        "першого фолду ліній з журналу. Лише читання БД; спроб у журнал не пише.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--experiment",
        action="append",
        default=[],
        help="експеримент лінії (можна кілька; без — " + ", ".join(DEFAULT_EXPERIMENTS) + ")",
    )
    parser.add_argument(
        "--coverage",
        action="store_true",
        help="замість вибору колонок — скільки рядків кожного символу й фолду викинуть прогалини потоку ордерів",
    )
    parser.add_argument("--json", action="store_true", help="JSON замість Markdown")
    return parser.parse_args(list(argv) if argv is not None else None)


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.ml.order_flow_columns`."""
    args = _parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="research")
    try:
        return asyncio.run(
            run(
                settings,
                experiment_ids=tuple(args.experiment) or DEFAULT_EXPERIMENTS,
                as_json=args.json,
                coverage=args.coverage,
            )
        )
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


if __name__ == "__main__":
    raise SystemExit(main())
