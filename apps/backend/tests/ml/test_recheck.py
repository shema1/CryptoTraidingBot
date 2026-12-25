"""Перерахунок спроби перед hold-out (рішення 0074, П2): чесна спроба збігається, підмінена — ні, а доказ не підробити.

Ряди лежать у тестовій БД і читаються тим самим завантажувачем, що в дослідженні: спершу спробу пише справжній прогін,
потім `recheck_trial` повторює її з самого лише номера.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import inspect
import re
import threading
import traceback
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from sqlalchemy.orm.attributes import set_committed_value
from structlog.testing import capture_logs

import app
from app.data.models import (
    Candle,
    DataGap,
    FundingRate,
    LiquidationsHourly,
    LongShortRatio,
    MarkIndexCandle,
    OpenInterest,
    PremiumIndex,
)
from app.exchange.models import Instrument
from app.exchange.types import PositionSide
from app.ml import recheck, statistics
from app.ml.backtest import EntrySignal
from app.ml.direct_model import run_direct_experiment
from app.ml.features import CANDLE_SOURCE, HOUR_MS, SymbolData
from app.ml.fingerprint import CAUSE_DATA, CAUSE_UNKNOWN, trial_fingerprint
from app.ml.meta_model import recipe_trial, run_meta_experiment, train_meta
from app.ml.models import Experiment, ExperimentTrial, HoldoutOpening
from app.ml.optuna_search import _assemble, _load_rows, run_optuna_study
from app.ml.recheck import (
    EXIT_CONFIG_INVALID,
    EXIT_DB_UNAVAILABLE,
    EXIT_MISMATCH,
    EXIT_OK,
    EXIT_REFUSED,
    RECHECK_FAILED,
    RECHECK_NOT_FOUND,
    RECHECK_UNSUPPORTED,
    RecheckMismatch,
    RecheckRefused,
    open_holdout_after_recheck,
    recheck_trial,
)
from app.ml.recheck_proof import RecheckProof, issue_recheck_proof, trial_sha256
from app.ml.research_cycle import _rule_only_stress
from app.ml.statistics import (
    HOLDOUT_BLOCK_COSTS,
    HOLDOUT_BLOCK_RECHECK,
    HOLDOUT_BLOCK_REOPEN,
    HOLDOUT_BLOCK_TREES,
    GateRejected,
    GateThresholds,
)
from app.ml.strategy import (
    BREAKOUT,
    COMPARISON_SPECS,
    EMA_CROSS,
    StrategySpec,
    SymbolHistory,
    backtest_fold_signals,
    compare_strategies,
    rule_fold_signals,
)
from app.ml.trade_sim import SimCandle, TargetParams
from app.ml.validation import (
    DERIVATIVES_META_STAGE,
    ORDER_FLOW_META_STAGE,
    FoldRecord,
    ResearchSplit,
    backtest_payload,
    build_split,
    costs_payload,
    create_experiment,
    record_trial,
    target_payload,
    validation_payload,
)
from app.risk.costs import CostModel
from app.risk.limits import RiskLimits
from tests.db.factories import make_model
from tests.ml.test_direct_model import _three_folds as _direct_folds
from tests.ml.test_meta import (
    _EQUITY,
    _MARGIN,
    _SEED,
    BTC,
    _entry_index,
    _flat,
    _paint,
    _wide_limits,
    _zero_costs,
)
from tests.ml.test_optuna_study import _Pinned, _three_folds
from tests.ml.test_research_cycle import _sessions, _three_fold_setup
from tests.risk.conftest import instrument

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

Sessions = async_sessionmaker[AsyncSession]
Inputs = tuple[tuple[SymbolHistory, ...], dict[str, SymbolData]]

_TARGET = TargetParams(horizon_bars=4)
_LIVE = RiskLimits(min_equity_usd=Decimal("100"), max_notional_per_symbol_usd=Decimal("1000000"))
# Журнал тесту — дві спроби короткого ряду, тож DSR і PBO тут не показові: перевіряється порядок відкриття, а не пороги.
_LOOSE = GateThresholds(
    min_trades_per_fold=1, min_oos_trades=1, min_evaluated_folds=1, dsr_min=Decimal("0.01"), pbo_max=Decimal(1)
)


@dataclass(frozen=True)
class _Settings:
    """Умови прогону. `live` — базові витрати й ліміти live: інших hold-out не відкриває (рішення 0067)."""

    limits: RiskLimits
    costs: CostModel
    equity: Decimal = _EQUITY

    def run(self, split: ResearchSplit) -> dict[str, Any]:
        return {
            "split": split,
            "trading_symbol": BTC,
            "limits": self.limits,
            "initial_equity": self.equity,
            "maintenance_margin_rate": _MARGIN,
            "seed": _SEED,
            "costs": self.costs,
            "params": _TARGET,
        }

    def journal(self) -> dict[str, Any]:
        return {
            "target": target_payload(_TARGET),
            "costs": costs_payload(self.costs),
            "backtest": backtest_payload(
                limits=self.limits, initial_equity=self.equity, maintenance_margin_rate=_MARGIN
            ),
        }


# Установки прямого прогнозу, де напрямок здебільшого видно до входу: модель бере угоди, і ряд спроби не порожній.
_CLEAR = [("long", "short", "long", "short", "lure_long")[step % 5] for step in range(500)]
_WIDE = _Settings(limits=_wide_limits(), costs=_zero_costs())
_BASE = _Settings(limits=_LIVE, costs=CostModel())


async def _store(conn: AsyncConnection, candles: Sequence[SimCandle], *, no_interest: range = range(0)) -> None:
    """Ряди символу в БД: інструмент demo, свічки, mark, funding і open interest (крім годин `no_interest`)."""
    rules = instrument(symbol=BTC).model_dump()
    await conn.execute(insert(Instrument).values(exchange="bybit", mode="demo", updated_at_ms=0, **rules))
    bars = [
        {"open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close, "stamp": bar.open_time_ms}
        for bar in candles
    ]
    key = {"exchange": "bybit", "symbol": BTC}
    for bar in bars:
        bar.update(key)
    prices = ("exchange", "symbol", "open", "high", "low", "close")
    await conn.execute(
        insert(Candle),
        [
            {
                **{name: bar[name] for name in prices},
                "timeframe": "1h",
                "open_time_ms": bar["stamp"],
                "volume": Decimal(1),
            }
            for bar in bars
        ],
    )
    await conn.execute(
        insert(MarkIndexCandle),
        [
            {**{name: bar[name] for name in prices}, "price_type": "mark", "interval": "1h", "ts_ms": bar["stamp"]}
            for bar in bars
        ],
    )
    await conn.execute(
        insert(FundingRate),
        [
            {**key, "funding_time_ms": bar.open_time_ms, "rate": Decimal("0.0001")}
            for bar in candles
            if bar.open_time_ms and bar.open_time_ms % (8 * HOUR_MS) == 0
        ],
    )
    await conn.execute(
        insert(OpenInterest),
        [
            {**key, "interval": "1h", "ts_ms": bar.open_time_ms, "open_interest": Decimal(100 + index % 7)}
            for index, bar in enumerate(candles)
            if index not in no_interest
        ],
    )


async def _load(sessions: Sessions, split: ResearchSplit) -> Inputs:
    """Як у дослідженні: уся історія з БД, зріз по hold-out — у пам'яті."""
    async with sessions() as session:
        rows = await _load_rows(session, (BTC,), trading_symbol=BTC)
    return _assemble(rows, split.holdout_from_ms)


def _rule_folds(
    inputs: Inputs,
    split: ResearchSplit,
    settings: _Settings,
    spec: StrategySpec,
    *,
    catalog: Sequence[StrategySpec] = (),
) -> tuple[FoldRecord, ...]:
    comparison = compare_strategies(inputs[0], specs=catalog or (spec,), **settings.run(split))
    return next(item.folds for item in comparison.variants if item.spec == spec)


async def _rule_only(
    sessions: Sessions,
    inputs: Inputs,
    split: ResearchSplit,
    *,
    settings: _Settings,
    spec: StrategySpec = BREAKOUT,
    folds: Sequence[FoldRecord] | None = None,
    fingerprint: bool = True,
) -> tuple[str, int]:
    """Експеримент `rule_only` з однією спробою. `folds` — звіти викликача замість справжніх."""
    records = _rule_folds(inputs, split, settings, spec) if folds is None else folds
    async with sessions() as session, session.begin():
        experiment_id = await create_experiment(
            session,
            split=split,
            research_line=BTC,
            symbols=(BTC,),
            label_type="rule_only",
            primary_strategy=spec.metadata(),
            params={"stage": "rule_only", **settings.journal()},
            seed=_SEED,
        )
        trial = await record_trial(
            session,
            experiment_id=experiment_id,
            split=split,
            state="COMPLETE",
            params={"role": "rule_only", "strategy": spec.metadata()},
            folds=records,
            fingerprint=trial_fingerprint(*inputs, split=split) if fingerprint else None,
        )
    return experiment_id, trial.trial_id


async def _journal(sessions: Sessions) -> tuple[int, int]:
    """Кількість спроб і відкриттів."""
    async with sessions() as session:
        trials = (await session.execute(select(func.count()).select_from(ExperimentTrial))).scalar_one()
        openings = (await session.execute(select(func.count()).select_from(HoldoutOpening))).scalar_one()
    return trials, openings


def _short_market(*, good: Callable[[int], bool] = lambda step: step % 4 != 0) -> tuple[list[SimCandle], ResearchSplit]:
    """Швидкий ряд для `rule_only`: навчання немає, правило пробою здебільшого виграє."""
    count = 6400
    candles = _flat(count)
    _paint(candles, 100, good=good)
    split = build_split(
        data_from_ms=0,
        data_to_ms=count * HOUR_MS,
        horizon_bars=4,
        count_trades=lambda _start, _end: 20,
        min_train_ms=_entry_index(20) * HOUR_MS,
        test_segment_ms=400 * HOUR_MS,
        test_segment_extended_ms=440 * HOUR_MS,
        min_trades_per_fold=1,
    )
    return candles, split


# --- Чесна спроба кожного типу збігається --------------------------------------------------------------------------


async def _record_meta(sessions: Sessions, inputs: Inputs, split: ResearchSplit) -> int:
    async with sessions() as session, session.begin():
        recorded = await run_meta_experiment(
            session, inputs[0], spec=BREAKOUT, feature_data=inputs[1], **_WIDE.run(split)
        )
    return recorded.trial.trial_id


async def _record_stopped(sessions: Sessions, inputs: Inputs, split: ResearchSplit) -> int:
    """Спроба Optuna: рецепт із точки пошуку, рання зупинка, `params.optuna` поверх рецепта."""
    study = await run_optuna_study(
        sessions,
        inputs[0],
        spec=BREAKOUT,
        feature_data=inputs[1],
        n_trials=1,
        trial_bounds=(1, 1),
        sampler=_Pinned(),
        **_WIDE.run(split),
    )
    async with sessions() as session:
        trial = (
            await session.execute(select(ExperimentTrial).where(ExperimentTrial.experiment_id == study.experiment_id))
        ).scalar_one()
    assert "best_iteration" in trial.params
    assert "optuna" in trial.params
    return trial.id


async def _record_direct(sessions: Sessions, inputs: Inputs, split: ResearchSplit) -> int:
    async with sessions() as session, session.begin():
        recorded = await run_direct_experiment(session, inputs[0], feature_data=inputs[1], **_WIDE.run(split))
    return recorded.trial.trial_id


async def _record_rule_only(sessions: Sessions, inputs: Inputs, split: ResearchSplit) -> int:
    # Весь каталог, як у прогоні дослідження: перерахунок рахує лише одне правило і має отримати те саме.
    folds = _rule_folds(inputs, split, _WIDE, BREAKOUT, catalog=COMPARISON_SPECS)
    return (await _rule_only(sessions, inputs, split, settings=_WIDE, folds=folds))[1]


def _books_candles(setup: tuple[tuple[SymbolHistory, ...], ResearchSplit]) -> tuple[list[SimCandle], ResearchSplit]:
    return list(setup[0][0].candles), setup[1]


@pytest.mark.parametrize(
    ("market", "record", "label_type"),
    [
        (lambda: _books_candles(_three_fold_setup()), _record_meta, "meta"),
        (_three_folds, _record_stopped, "meta"),
        (lambda: _books_candles(_direct_folds(_CLEAR)), _record_direct, "direct"),
        (_short_market, _record_rule_only, "rule_only"),
    ],
    ids=["meta", "meta-early-stopping", "direct", "rule_only"],
)
async def test_an_honest_trial_matches_and_leaves_no_trace(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch, market: Any, record: Any, label_type: str
) -> None:
    candles, split = market()
    # Під час запису спроби hold-out у БД немає зовсім; перед перерахунком він з'являється з іншими цінами.
    await _store(conn, [bar for bar in candles if bar.open_time_ms < split.holdout_from_ms])
    sessions = _sessions(conn)
    trial_id = await record(sessions, await _load(sessions, split), split)
    before = await _journal(sessions)
    await conn.execute(
        insert(Candle),
        [
            {
                "exchange": "bybit",
                "symbol": BTC,
                "timeframe": "1h",
                "open_time_ms": split.holdout_from_ms + hour * HOUR_MS,
                "open": Decimal(500),
                "high": Decimal(900),
                "low": Decimal(10),
                "close": Decimal(700),
                "volume": Decimal(9),
            }
            for hour in range(30)
        ],
    )
    read: list[Any] = []

    async def spy(session: AsyncSession, symbols: Sequence[str], **kwargs: Any) -> Any:
        assert (await session.execute(text("SHOW transaction_read_only"))).scalar_one() == "on"
        rows = await _load_rows(session, symbols, **kwargs)
        read.extend(rows)
        return rows

    monkeypatch.setattr(recheck, "_load_rows", spy)
    outcome = await recheck_trial(sessions, trial_id)
    assert outcome.mismatched == ()
    assert outcome.matched
    assert outcome.label_type == label_type
    assert outcome.proof is not None
    async with sessions() as session:
        trial = await session.get(ExperimentTrial, trial_id)
        assert trial is not None
        experiment = await session.get(Experiment, trial.experiment_id)
        assert experiment is not None
        assert trial.oos_results, "порожній ряд збігся б за будь-якого коду"
        assert (outcome.proof.trial_id, outcome.proof.trial_sha256) == (trial_id, trial_sha256(experiment, trial))
    # Стрес у журналі є лише для meta і direct; для `rule_only` його дає перерахунок.
    assert (outcome.proof.stress is not None) is (label_type == "rule_only")
    # Hold-out не читається взагалі, а журнал не росте: перерахунок — не спроба.
    (rows,) = read
    assert max(bar.open_time_ms for bar, _volume in rows.candles) < split.holdout_from_ms
    assert max(bar.open_time_ms for bar in rows.marks) < split.holdout_from_ms
    assert max(point.ts_ms for point in rows.open_interest) < split.holdout_from_ms
    assert max(stamp for stamp, _rate in rows.payments) < split.holdout_from_ms
    assert await _journal(sessions) == before


# Ряд перерахунку → час його точок. Кожен має власний зріз у SQL, тож і перевіряється окремо.
_SERIES: dict[str, Callable[[Any], list[int]]] = {
    "candles": lambda rows: [bar.open_time_ms for bar, _volume in rows.candles],
    "mark": lambda rows: [bar.open_time_ms for bar in rows.marks],
    "funding": lambda rows: [stamp for stamp, _rate in rows.payments],
    "open_interest": lambda rows: [point.ts_ms for point in rows.open_interest],
    "premium": lambda rows: [point.ts_ms for point in rows.premium],
    "long_short": lambda rows: [point.ts_ms for point in rows.long_short],
    "liquidations": lambda rows: [point.ts_ms for point in rows.liquidations],
}


async def _seven_series(conn: AsyncConnection, candles: Sequence[SimCandle], cut: int) -> None:
    """Усі сім рядів по обидва боки межі: остання точка до неї, точка рівно на межі й одна після."""
    await _store(conn, candles)
    key = {"exchange": "bybit", "symbol": BTC}
    stamps = [cut - HOUR_MS, cut, cut + HOUR_MS]
    paid = [stamp for stamp in stamps if stamp % (8 * HOUR_MS)]
    await conn.execute(insert(FundingRate), [{**key, "funding_time_ms": at, "rate": Decimal("0.0001")} for at in paid])
    price = {name: Decimal("0.0001") for name in ("open", "high", "low", "close")}
    await conn.execute(insert(PremiumIndex), [{**key, "interval": "1h", "ts_ms": at, **price} for at in stamps])
    ratio = {"buy_ratio": Decimal("0.5"), "sell_ratio": Decimal("0.5")}
    await conn.execute(insert(LongShortRatio), [{**key, "interval": "1h", "ts_ms": at, **ratio} for at in stamps])
    sums = {f"{side}_{name}": 1 for side in ("long", "short") for name in ("count", "qty", "notional")}
    await conn.execute(insert(LiquidationsHourly), [{**key, "interval": "1h", "ts_ms": at, **sums} for at in stamps])


async def test_no_series_and_no_gap_of_the_recheck_reaches_the_holdout(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    candles, split = _short_market()
    cut = split.holdout_from_ms
    await _seven_series(conn, candles, cut)
    # Прогалина почалась перед межею й триває в hold-out: перерахунок бачить лише її початок.
    gap = {"source": CANDLE_SOURCE, "exchange": "bybit", "symbol": BTC, "timeframe": "1h", "detected_at_ms": 1}
    await conn.execute(insert(DataGap).values(**gap, from_ms=cut - 2 * HOUR_MS, to_ms=cut + 5 * HOUR_MS))
    sessions = _sessions(conn)
    async with sessions() as session:
        (whole,) = await _load_rows(session, (BTC,), trading_symbol=BTC)
        (seen,) = await _load_rows(session, (BTC,), trading_symbol=BTC, before_ms=cut)
    assert all(cut in stamps(whole) for stamps in _SERIES.values()), "точки на межі в БД немає, перевіряти нема чого"
    assert {name: max(stamps(seen)) - cut for name, stamps in _SERIES.items()} == dict.fromkeys(_SERIES, -HOUR_MS)
    assert max(item.to_ms for item in whole.gaps[CANDLE_SOURCE]) > cut
    _experiment, trial_id = await _rule_only(sessions, await _load(sessions, split), split, settings=_WIDE)
    repeat = recheck._repeat
    calls: list[Any] = []

    def spy(task: Any, histories: Any, features: Any) -> Any:
        calls.append(features[BTC])
        return repeat(task, histories, features)

    monkeypatch.setattr(recheck, "_repeat", spy)
    assert (await recheck_trial(sessions, trial_id)).matched
    (data,) = calls
    assert [(item.from_ms, item.to_ms) for item in data.gaps[CANDLE_SOURCE]] == [(cut - 2 * HOUR_MS, cut)]
    assert max(bar.open_time_ms for bar in data.candles) < cut


async def _shuffled_meta(sessions: Sessions, inputs: Inputs, split: ResearchSplit) -> int:
    async with sessions() as session, session.begin():
        recorded = await run_meta_experiment(
            session, inputs[0], spec=BREAKOUT, feature_data=inputs[1], shuffled_labels=True, **_WIDE.run(split)
        )
    return recorded.trial.trial_id


async def _shuffled_direct(sessions: Sessions, inputs: Inputs, split: ResearchSplit) -> int:
    async with sessions() as session, session.begin():
        recorded = await run_direct_experiment(
            session, inputs[0], feature_data=inputs[1], shuffled_labels=True, **_WIDE.run(split)
        )
    return recorded.trial.trial_id


@pytest.mark.parametrize(
    ("market", "record"),
    [
        (lambda: _books_candles(_three_fold_setup()), _shuffled_meta),
        (lambda: _books_candles(_direct_folds(_CLEAR)), _shuffled_direct),
    ],
    ids=["meta", "direct"],
)
async def test_a_trial_with_shuffled_labels_is_repeated_with_shuffled_labels(
    conn: AsyncConnection, market: Any, record: Any
) -> None:
    candles, split = market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    trial_id = await record(sessions, await _load(sessions, split), split)
    assert (await recheck_trial(sessions, trial_id)).mismatched == ()


# --- Змінені дані ----------------------------------------------------------------------------------------------------


async def test_a_changed_candle_before_the_holdout_is_a_mismatch_without_numbers(conn: AsyncConnection) -> None:
    candles, split = _short_market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    inputs = await _load(sessions, split)
    _experiment, stamped = await _rule_only(sessions, inputs, split, settings=_WIDE)
    _experiment, old = await _rule_only(sessions, inputs, split, settings=_WIDE, fingerprint=False)

    async def change(at_ms: int) -> None:
        await conn.execute(
            update(Candle).where(Candle.symbol == BTC, Candle.open_time_ms == at_ms).values(high=Decimal("777.125"))
        )

    await change(split.holdout_from_ms)
    assert (await recheck_trial(sessions, stamped)).matched, "свічка в hold-out не має значення"
    # Свічка виграшного входу в перший тестовий фолд: TP той самий, але правило бачить інший максимум.
    entry = (split.folds[0].test_start_ms // HOUR_MS - _entry_index(0)) // 40 + 1
    await change((_entry_index(entry) - 1) * HOUR_MS)
    before = await _journal(sessions)
    outcome = await recheck_trial(sessions, stamped)
    assert not outcome.matched
    assert outcome.proof is None
    assert outcome.causes == (CAUSE_DATA,)
    # Стара спроба без відбитка: причини не знаємо, але відмова та сама.
    without_stamp = await recheck_trial(sessions, old)
    assert (without_stamp.matched, without_stamp.causes) == (False, (CAUSE_UNKNOWN,))
    assert without_stamp.mismatched == outcome.mismatched
    assert await _journal(sessions) == before
    # Нових чисел не видно ніде: лише назви полів журналу.
    assert outcome.mismatched
    for name in outcome.mismatched:
        assert re.fullmatch(r"(metrics\.(folds|any_[a-z_]+)|oos_results|oos_entry_ms|params)(\.[a-z_]+)*", name), name
    message = str(RecheckMismatch(outcome))
    assert re.findall(r"\d+", message) == [str(stamped)]


# --- Чужі звіти ------------------------------------------------------------------------------------------------------


def _with_extra_signal(
    inputs: Inputs, split: ResearchSplit, settings: _Settings, base: Sequence[FoldRecord]
) -> list[FoldRecord]:
    """Звіти, де до сигналів правила додано ще один: сам `record_trial` цього не бачить."""
    (history,), _features = inputs
    run = settings.run(split)
    del run["split"], run["trading_symbol"]
    forged = []
    for record, fold in zip(base, split.folds, strict=True):
        signals = rule_fold_signals(history, BREAKOUT, split=split, fold=fold, seed=_SEED)
        extra = EntrySignal(entry_index=signals[-1].entry_index + 12, side=PositionSide.LONG)
        report = backtest_fold_signals(history, (*signals, extra), split=split, fold=fold, **run)
        forged.append(record.model_copy(update={"reports": (report,)}))
    return forged


async def test_a_rule_only_trial_with_foreign_reports_is_a_mismatch(conn: AsyncConnection) -> None:
    """Капітал, витрати чи сигнали, інші за записані в журналі: кожна підміна — окремий незбіг."""
    candles, split = _short_market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    inputs = await _load(sessions, split)
    honest = _rule_folds(inputs, split, _BASE, BREAKOUT)
    forged = {
        "капітал": _rule_folds(inputs, split, replace(_BASE, equity=Decimal(20000)), BREAKOUT),
        "витрати": _rule_folds(inputs, split, replace(_BASE, costs=_zero_costs()), BREAKOUT),
        "ліміти": _rule_folds(
            inputs,
            split,
            replace(_BASE, limits=_LIVE.model_copy(update={"risk_per_trade_pct": _LIVE.risk_per_trade_pct / 2})),
            BREAKOUT,
        ),
        "сигнали": _with_extra_signal(inputs, split, _BASE, honest),
        "правило": _rule_folds(inputs, split, _BASE, EMA_CROSS),
    }
    _experiment, trial_id = await _rule_only(sessions, inputs, split, settings=_BASE, folds=honest)
    assert (await recheck_trial(sessions, trial_id)).matched
    for name, folds in forged.items():
        _experiment, trial_id = await _rule_only(sessions, inputs, split, settings=_BASE, folds=folds)
        outcome = await recheck_trial(sessions, trial_id)
        assert not outcome.matched, name
        assert any(field.startswith("metrics.folds") for field in outcome.mismatched), (name, outcome.mismatched)
        # Дані й код ті самі, тож відбиток чесно каже: причина невідома, звіти порахував не цей код.
        assert outcome.causes == (CAUSE_UNKNOWN,), name


async def test_every_part_of_the_row_is_compared(conn: AsyncConnection) -> None:
    """Чужий ряд для DSR/PBO чи рецепт при чесних звітах фолдів: видно саме змінене поле."""
    candles, split = _short_market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    inputs = await _load(sessions, split)
    changes: dict[str, Callable[[ExperimentTrial], dict[str, Any]]] = {
        "oos_results": lambda row: {"oos_results": [*row.oos_results[:-1], "0.5"]},
        "oos_entry_ms": lambda row: {"oos_entry_ms": [*row.oos_entry_ms[:-1], row.oos_entry_ms[-1] + HOUR_MS]},
        "params.note": lambda row: {"params": {**row.params, "note": 1}},
        "metrics.folds": lambda row: {"metrics": {**row.metrics, "folds": row.metrics["folds"][:-1]}},
        "metrics.any_last_stop": lambda row: {
            "metrics": {**row.metrics, "any_last_stop": not row.metrics["any_last_stop"]}
        },
        "metrics.any_both_reached_tp": lambda row: {
            "metrics": {key: item for key, item in row.metrics.items() if key != "any_both_reached_tp"}
        },
    }
    _experiment, honest = await _rule_only(sessions, inputs, split, settings=_WIDE)
    for number, (field, change) in enumerate(changes.items(), start=2):
        async with sessions() as session, session.begin():
            row = await session.get(ExperimentTrial, honest)
            assert row is not None
            columns = {column.name: getattr(row, column.name) for column in ExperimentTrial.__table__.columns}
            del columns["id"]
            copied = ExperimentTrial(**{**columns, "trial_no": number, **change(row)})
            session.add(copied)
            await session.flush()
            trial_id = copied.id
        outcome = await recheck_trial(sessions, trial_id)
        assert outcome.mismatched == (field,)
        assert outcome.proof is None


async def test_a_meta_trial_with_foreign_reports_is_a_mismatch(conn: AsyncConnection) -> None:
    """Звіти правила без фільтра і стресу вирішують G1, тож підміна кожного з них має бути видна."""
    books, split = _three_fold_setup()
    fold = split.folds[-1]
    first = fold.test_start_ms // HOUR_MS
    # Дірка OI в останньому фолді: частину сигналів модель не оцінила, і «оцінені» не дорівнює «всім».
    await _store(conn, books[0].candles, no_interest=range(first, first + 200))
    sessions = _sessions(conn)
    inputs = await _load(sessions, split)
    run = await asyncio.to_thread(train_meta, inputs[0], spec=BREAKOUT, feature_data=inputs[1], **_WIDE.run(split))
    recipe = recipe_trial(run, inputs[0], split=split, costs=_WIDE.costs, params=_TARGET)
    honest = recipe.run.records
    last = honest[-1]
    assert last.meta is not None
    assert last.meta.scored_unfiltered != last.meta.unfiltered
    assert last.reports[0].trades
    settings = _WIDE.run(split)
    del settings["split"], settings["trading_symbol"]
    signals = rule_fold_signals(inputs[0][0], BREAKOUT, split=split, fold=fold, seed=_SEED)
    wider = backtest_fold_signals(
        inputs[0][0],
        (*signals, EntrySignal(entry_index=signals[-1].entry_index + 12, side=PositionSide.LONG)),
        split=split,
        fold=fold,
        **settings,
    )
    forged = {
        "scored_unfiltered": last.meta.model_copy(update={"scored_unfiltered": last.meta.unfiltered}),
        "unfiltered": last.meta.model_copy(update={"unfiltered": wider}),
        # Прогін зі звичайними витратами, підписаний як подвоєні.
        "stress": last.meta.model_copy(
            update={"stress": last.reports[0].model_copy(update={"cost_factor": last.meta.stress.cost_factor})}
        ),
    }
    async with sessions() as session, session.begin():
        recorded = await create_experiment(
            session,
            split=split,
            research_line=BTC,
            symbols=(BTC,),
            label_type="meta",
            primary_strategy=BREAKOUT.metadata(),
            params={"stage": "meta_model", **_WIDE.journal()},
            seed=_SEED,
        )
        ids = {}
        for name, meta in {"": last.meta, **forged}.items():
            trial = await record_trial(
                session,
                experiment_id=recorded,
                split=split,
                state="COMPLETE",
                params=recipe.params,
                folds=(*honest[:-1], last.model_copy(update={"meta": meta})),
            )
            ids[name] = trial.trial_id
    source = ids.pop("")
    assert (await recheck_trial(sessions, source)).matched
    for name, trial_id in ids.items():
        outcome = await recheck_trial(sessions, trial_id)
        assert not outcome.matched, name
        assert all(field.startswith(f"metrics.folds.meta.{name}") for field in outcome.mismatched), outcome.mismatched

    async def with_quality(number: int, change: Callable[[dict[str, Any]], dict[str, Any]]) -> int:
        """Копія чесної спроби з іншою діагностикою ймовірностей у фолдах."""
        async with sessions() as session, session.begin():
            row = await session.get(ExperimentTrial, source)
            assert row is not None
            columns = {column.name: getattr(row, column.name) for column in ExperimentTrial.__table__.columns}
            del columns["id"]
            assert any("model_quality" in block for block in row.metrics["folds"])
            folds = [change(dict(block)) for block in row.metrics["folds"]]
            copied = ExperimentTrial(**{**columns, "trial_no": number, "metrics": {**row.metrics, "folds": folds}})
            session.add(copied)
            await session.flush()
            return copied.id

    # Спроба до рішення 0066 діагностики не має: це не чужий звіт. Записана діагностика звіряється, як решта.
    old = await with_quality(90, lambda block: {key: item for key, item in block.items() if key != "model_quality"})
    assert (await recheck_trial(sessions, old)).matched
    changed = await with_quality(91, lambda block: {**block, "model_quality": {"auc": "0.9"}})
    outcome = await recheck_trial(sessions, changed)
    assert outcome.mismatched
    assert all(field.startswith("metrics.folds.model_quality") for field in outcome.mismatched), outcome.mismatched


# --- Чого не перераховують -------------------------------------------------------------------------------------------


async def test_unsupported_and_broken_trials_are_refused(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    candles, split = _short_market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    inputs = await _load(sessions, split)
    experiment_id, trial_id = await _rule_only(sessions, inputs, split, settings=_WIDE)

    async def copy(
        name: str,
        *,
        state: str = "COMPLETE",
        trial_params: dict[str, Any] | None = None,
        experiment_params: dict[str, Any] | None = None,
    ) -> int:
        """Та сама спроба у власному експерименті з одним зіпсованим місцем."""
        async with sessions() as session, session.begin():
            trial = await session.get(ExperimentTrial, trial_id)
            source = await session.get(Experiment, experiment_id)
            assert trial is not None
            assert source is not None
            fields = {column.name: getattr(source, column.name) for column in Experiment.__table__.columns}
            fields.update(id=f"copy-{name}", params={**source.params, **(experiment_params or {})})
            session.add(Experiment(**fields))
            await session.flush()
            row = {column.name: getattr(trial, column.name) for column in ExperimentTrial.__table__.columns}
            del row["id"]
            row.update(experiment_id=f"copy-{name}", state=state, params=trial_params or trial.params)
            added = ExperimentTrial(**row)
            session.add(added)
            await session.flush()
            return added.id

    four_hour = build_split(
        data_from_ms=0,
        data_to_ms=6400 * HOUR_MS,
        horizon_bars=4,
        count_trades=lambda _start, _end: 20,
        min_train_ms=2000 * HOUR_MS,
        test_segment_ms=400 * HOUR_MS,
        test_segment_extended_ms=440 * HOUR_MS,
        min_trades_per_fold=1,
        bar_ms=4 * HOUR_MS,
    )
    rule = BREAKOUT.metadata()
    broken = [
        await copy("pruned", state="PRUNED"),
        await copy("failed", state="FAILED"),
        await copy("derivatives", experiment_params={"stage": DERIVATIVES_META_STAGE}),
        await copy("order-flow", experiment_params={"stage": ORDER_FLOW_META_STAGE}),
        await copy("4h", experiment_params={"validation": validation_payload(four_hour)}),
        await copy("no-costs", experiment_params={"costs": None}),
        await copy("no-backtest", experiment_params={"backtest": None}),
        await copy("catalog", trial_params={"role": "candidate", "strategy": rule}),
        await copy("other-type", trial_params={"role": "meta", "strategy": rule}),
        await copy("baseline", trial_params={"role": "rule_only", "strategy": {"name": "always_long", "params": {}}}),
        await copy("no-rule", trial_params={"role": "rule_only"}),
    ]
    for bad in broken:
        with pytest.raises(RecheckRefused) as caught:
            await recheck_trial(sessions, bad)
        assert caught.value.code == RECHECK_UNSUPPORTED, bad
    # Копія без псування перераховується: відмовляє саме зіпсоване місце, а не копіювання.
    assert (await recheck_trial(sessions, await copy("intact"))).matched
    for missing in (0, -1, True, 2**40):
        with pytest.raises(RecheckRefused) as caught:
            await recheck_trial(sessions, missing)
        assert caught.value.code == RECHECK_NOT_FOUND

    def broke(*_args: Any, **_kwargs: Any) -> Any:
        raise ValueError("PF 7.31")

    monkeypatch.setattr(recheck, "_repeat", broke)
    with pytest.raises(RecheckRefused) as caught:
        await recheck_trial(sessions, trial_id)
    assert caught.value.code == RECHECK_FAILED
    # Текст винятку навчання може мати число, якого немає в журналі: його немає ні в повідомленні, ні в traceback.
    printed = "".join(traceback.format_exception(caught.value))
    assert "PF" not in printed
    assert "7.31" not in printed
    # Причина названа типом винятку, тож зв'язок із ним для людини не втрачено.
    assert "ValueError" in str(caught.value)


async def test_a_trading_symbol_with_another_funding_interval_is_refused(conn: AsyncConnection) -> None:
    """T2.31, рішення 0073: доказ для hold-out не видається символу, на якому live однаково не ввійде."""
    candles, split = _short_market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    _experiment, trial_id = await _rule_only(sessions, await _load(sessions, split), split, settings=_WIDE)
    for minutes, matches in ((240, False), (None, False), (480, True)):
        await conn.execute(update(Instrument).values(funding_interval_min=minutes))
        if matches:
            assert (await recheck_trial(sessions, trial_id)).matched
            continue
        with pytest.raises(RecheckRefused, match="funding") as caught:
            await recheck_trial(sessions, trial_id)
        assert caught.value.code == RECHECK_FAILED


# --- Доказ -----------------------------------------------------------------------------------------------------------


async def test_the_stored_hash_format_is_fixed() -> None:
    """Хеш лежить у `holdout_openings.result`: інший на тому самому рядку знецінив би вже зроблені відкриття.

    Тест упав — повертай формат, а не міняй очікуване значення.
    """
    experiment = Experiment(
        id="exp-0042",
        research_line=BTC,
        symbols=[BTC, "ETH/USDT:USDT"],
        timeframe="1h",
        label_type="meta",
        primary_strategy={"name": "ema_cross", "params": {"slow": 50, "fast": 20}},
        params={"costs": {"taker_fee_rate": "0.00055"}, "note": "перевірка", "validation": {"folds": [1, 2]}},
        seed=7,
        data_from_ms=1_600_000_000_000,
        data_to_ms=1_700_000_000_000,
    )
    trial = ExperimentTrial(
        id=17,
        experiment_id="exp-0042",
        trial_no=3,
        state="COMPLETE",
        params={"shuffled_labels": False, "min_probability": "0.50", "best_iteration": None},
        oos_results=["1.250", "-0.75"],
        oos_entry_ms=[1_650_000_000_000, 1_650_003_600_000],
        metrics={"folds": [{"total_net_usd": "-12.3400", "опис": "фолд"}], "any_last_stop": True},
        created_at_ms=1_700_000_000_123,
    )
    text = (
        '{"experiment":{"data_from_ms":1600000000000,"data_to_ms":1700000000000,"id":"exp-0042","label_type":"meta",'
        '"params":{"costs":{"taker_fee_rate":"0.00055"},"note":"перевірка","validation":{"folds":[1,2]}},'
        '"primary_strategy":{"name":"ema_cross","params":{"fast":20,"slow":50}},"research_line":"BTC/USDT:USDT",'
        '"seed":7,"symbols":["BTC/USDT:USDT","ETH/USDT:USDT"],"timeframe":"1h"},'
        '"trial":{"created_at_ms":1700000000123,"experiment_id":"exp-0042","id":17,'
        '"metrics":{"any_last_stop":true,"folds":[{"total_net_usd":"-12.3400","опис":"фолд"}]},'
        '"oos_entry_ms":[1650000000000,1650003600000],"oos_results":["1.250","-0.75"],'
        '"params":{"best_iteration":null,"min_probability":"0.50","shuffled_labels":false},'
        '"state":"COMPLETE","trial_no":3}}'
    )
    expected = "c9befa16d10e573753b4c758a8b5490333ec04c2f1ed9a3904e47c24b530d6eb"
    assert hashlib.sha256(text.encode()).hexdigest() == expected
    assert trial_sha256(experiment, trial) == expected


async def test_the_proof_cannot_be_built_by_hand() -> None:
    with pytest.raises(ValueError, match="лише сам перерахунок"):
        RecheckProof(1, "sha", None, 1, _seal=object())
    # Виданий доказ незмінний: чужу спробу, хеш чи стрес у нього не вписати, і копії з іншим полем не зробити.
    proof = issue_recheck_proof(trial_id=1, sha256="sha", stress=None, rechecked_at_ms=1)
    changes: dict[str, Any] = {"trial_id": 2, "trial_sha256": "other", "stress": (), "rechecked_at_ms": 2}
    for name, value in changes.items():
        before = getattr(proof, name)
        with pytest.raises(AttributeError):
            setattr(proof, name, value)
        copy: dict[str, Any] = {name: value}
        with pytest.raises((TypeError, ValueError)):
            replace(proof, **copy)
        assert getattr(proof, name) == before
    with pytest.raises(AttributeError):
        del proof.trial_id


async def test_proof_is_issued_only_by_the_recheck() -> None:
    """У `app/` доказ видає рівно одне місце, а відкриває hold-out рівно одне: обхід був би видний тут."""
    calls: dict[str, set[str]] = {"issue_recheck_proof": set(), "RecheckProof": set(), "open_holdout_after_gate": set()}
    openers: set[str] = set()
    for path in sorted(Path(app.__file__).parent.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            name = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", None)
            if name in calls:
                calls[name].add(path.name)
            if name == "open_holdout_after_recheck":
                openers.add(path.name)
    assert calls == {
        "issue_recheck_proof": {"recheck.py"},
        "RecheckProof": {"recheck_proof.py"},
        "open_holdout_after_gate": {"recheck.py"},
    }
    # Відкриває людина: ні команда, ні API, ні воркер цієї функції не кличуть.
    assert openers == set()
    # Стрес і обхід перерахунку викликач передати не може.
    for opener in (open_holdout_after_recheck, statistics.open_holdout_after_gate):
        assert not {"stress", "skip", "force"} & set(inspect.signature(opener).parameters)


async def _open(sessions: Sessions, experiment_id: str, trial_id: int, model: str, proof: Any) -> None:
    async with sessions() as session, session.begin():
        await statistics.open_holdout_after_gate(
            session,
            experiment_id=experiment_id,
            trial_id=trial_id,
            model_version=model,
            proof=proof,
            thresholds=_LOOSE,
        )


async def _candidates(conn: AsyncConnection) -> tuple[Sessions, Inputs, ResearchSplit, str, int, int, str]:
    """Дві справжні спроби `rule_only` з базовими умовами: кандидат, суперник для PBO і модель кандидата."""
    candles, split = _short_market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    inputs = await _load(sessions, split)
    _other, rival = await _rule_only(sessions, inputs, split, settings=_BASE, spec=EMA_CROSS)
    experiment_id, trial_id = await _rule_only(sessions, inputs, split, settings=_BASE)
    model = await make_model(
        conn, experiment_id=experiment_id, label_type="rule_only", algorithm="rule", artifact_path=None
    )
    return sessions, inputs, split, experiment_id, trial_id, rival, model


async def test_opening_needs_the_proof_of_this_very_row(conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch) -> None:
    sessions, _inputs, _split, experiment_id, trial_id, rival, model = await _candidates(conn)
    proof = (await recheck_trial(sessions, trial_id)).proof
    foreign = (await recheck_trial(sessions, rival)).proof
    assert proof is not None
    assert foreign is not None
    fake = SimpleNamespace(trial_id=trial_id, trial_sha256=proof.trial_sha256, stress=proof.stress, rechecked_at_ms=1)
    for bad in (None, True, fake, foreign):
        with pytest.raises(ValueError, match=HOLDOUT_BLOCK_RECHECK):
            await _open(sessions, experiment_id, trial_id, model, bad)
    # Умови експерименту змінились після перерахунку: доказ про інший рядок.
    async with sessions() as session, session.begin():
        experiment = await session.get(Experiment, experiment_id)
        assert experiment is not None
        original = experiment.params
        experiment.params = {**original, "note": "змінено"}
    with pytest.raises(ValueError, match=f"{HOLDOUT_BLOCK_RECHECK}.*змінився"):
        await _open(sessions, experiment_id, trial_id, model, proof)
    # Сесія прочитала рядок ще до зміни: звіряється свіжий, а не той, що в її пам'яті.
    async with sessions() as session:
        experiment = await session.get(Experiment, experiment_id)
        assert experiment is not None
        set_committed_value(experiment, "params", original)
        with pytest.raises(ValueError, match=f"{HOLDOUT_BLOCK_RECHECK}.*змінився"):
            await statistics.open_holdout_after_gate(
                session,
                experiment_id=experiment_id,
                trial_id=trial_id,
                model_version=model,
                proof=proof,
                thresholds=_LOOSE,
            )
    async with sessions() as session, session.begin():
        experiment = await session.get(Experiment, experiment_id)
        assert experiment is not None
        experiment.params = original
    # Те саме для спроби: доказ збігається зі старим рядком у пам'яті сесії, але не з тим, що лежить у БД.
    async with sessions() as session:
        experiment = await session.get(Experiment, experiment_id)
        trial = await session.get(ExperimentTrial, trial_id)
        assert experiment is not None
        assert trial is not None
        set_committed_value(trial, "metrics", {**trial.metrics, "note": "старий рядок"})
        stale = issue_recheck_proof(
            trial_id=trial_id, sha256=trial_sha256(experiment, trial), stress=proof.stress, rechecked_at_ms=1
        )
        with pytest.raises(ValueError, match=f"{HOLDOUT_BLOCK_RECHECK}.*змінився"):
            await statistics.open_holdout_after_gate(
                session,
                experiment_id=experiment_id,
                trial_id=trial_id,
                model_version=model,
                proof=stale,
                thresholds=_LOOSE,
            )
    assert (await _journal(sessions))[1] == 0
    # Рядок звіряється вже під lock журналу: інакше він міг би змінитись між звіркою й записом відкриття.
    order: list[str] = []
    lock, digest = statistics._lock_journal, statistics.trial_sha256

    async def locked(session: AsyncSession) -> None:
        await lock(session)
        order.append("lock")

    def hashed(*rows: Any) -> str:
        order.append("sha256")
        return digest(*rows)

    monkeypatch.setattr(statistics, "_lock_journal", locked)
    monkeypatch.setattr(statistics, "trial_sha256", hashed)
    await _open(sessions, experiment_id, trial_id, model, proof)
    assert order[:2] == ["lock", "sha256"]
    assert (await _journal(sessions))[1] == 1


async def test_rule_only_stress_comes_from_the_recheck(conn: AsyncConnection) -> None:
    """Для `rule_only` стресу в журналі немає: G1 судить за порахованим, а без нього чи з програшним — відмова."""
    sessions, inputs, split, experiment_id, trial_id, _rival, model = await _candidates(conn)
    proof = (await recheck_trial(sessions, trial_id)).proof
    assert proof is not None
    settings = _BASE.run(split)
    del settings["trading_symbol"]
    assert proof.stress == _rule_only_stress(inputs[0][0], BREAKOUT, **settings)
    assert proof.stress is not None
    assert {item.cost_factor for item in proof.stress} == {Decimal(2)}
    losing = tuple(item.model_copy(update={"total_net_usd": Decimal(-1)}) for item in proof.stress)
    for stress in (None, losing):
        weak = issue_recheck_proof(trial_id=trial_id, sha256=proof.trial_sha256, stress=stress, rechecked_at_ms=1)
        with pytest.raises(GateRejected, match="G1_STRESS"):
            await _open(sessions, experiment_id, trial_id, model, weak)
    assert (await _journal(sessions))[1] == 0


# --- Відкриття людиною: три фази -------------------------------------------------------------------------------------


async def test_opening_after_recheck_counts_trials_recorded_during_the_calculation(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions, inputs, split, _experiment, trial_id, _rival, model = await _candidates(conn)

    async def slow_recheck(factory: Any, requested: int) -> Any:
        outcome = await recheck_trial(factory, requested)
        await _rule_only(sessions, inputs, split, settings=_BASE, spec=EMA_CROSS)
        return outcome

    monkeypatch.setattr(recheck, "recheck_trial", slow_recheck)
    opened = await open_holdout_after_recheck(sessions, trial_id=trial_id, model_version=model, thresholds=_LOOSE)
    async with sessions() as session:
        row = await session.get(HoldoutOpening, opened.opening_id)
        trial = await session.get(ExperimentTrial, trial_id)
        assert trial is not None
        experiment = await session.get(Experiment, trial.experiment_id)
        assert row is not None
        assert experiment is not None
    assert row.result is not None
    assert (row.result["trial_id"], row.result["n_trials_line"]) == (trial_id, 3)
    assert row.result["journal_max_trial_id"] > trial_id
    assert row.result["recheck"]["trial_sha256"] == trial_sha256(experiment, trial)
    assert type(row.result["recheck"]["rechecked_at_ms"]) is int
    assert row.result["stress"]


async def test_a_mismatch_or_a_cancelled_recheck_opens_nothing(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions, inputs, split, _experiment, trial_id, _rival, model = await _candidates(conn)
    started, release = threading.Event(), threading.Event()
    recompute = recheck._recompute

    def held(*args: Any) -> Any:
        started.set()
        release.wait(30)
        return recompute(*args)

    monkeypatch.setattr(recheck, "_recompute", held)
    task = asyncio.create_task(
        open_holdout_after_recheck(sessions, trial_id=trial_id, model_version=model, thresholds=_LOOSE)
    )
    await asyncio.to_thread(started.wait, 30)
    # Розрахунок іде поза транзакцією: журнал вільний для інших спроб.
    _other, late = await _rule_only(sessions, inputs, split, settings=_BASE, spec=EMA_CROSS)
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await _journal(sessions))[1] == 0
    monkeypatch.setattr(recheck, "_recompute", recompute)
    forged = _with_extra_signal(inputs, split, _BASE, _rule_folds(inputs, split, _BASE, BREAKOUT))
    foreign, bad = await _rule_only(sessions, inputs, split, settings=_BASE, folds=forged)
    assert bad > late
    own_model = await make_model(
        conn, experiment_id=foreign, label_type="rule_only", algorithm="rule", artifact_path=None
    )
    with pytest.raises(RecheckMismatch, match="не збігся"):
        await open_holdout_after_recheck(sessions, trial_id=bad, model_version=own_model, thresholds=_LOOSE)
    assert (await _journal(sessions))[1] == 0


async def test_cheap_refusals_come_before_the_calculation(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Чужа модель, рання зупинка, пізня спроба й дешеві витрати відмовляють одразу, а не після хвилин навчання."""
    sessions, inputs, split, _experiment, trial_id, rival, model = await _candidates(conn)

    async def never(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("перерахунок не мав початись")

    async def refused(trial: int, version: str, reason: str) -> None:
        with monkeypatch.context() as patch:
            patch.setattr(recheck, "recheck_trial", never)
            with pytest.raises(ValueError, match=reason):
                await open_holdout_after_recheck(sessions, trial_id=trial, model_version=version, thresholds=_LOOSE)

    await refused(trial_id, "no-such-model", "моделі немає")
    await refused(rival, model, "не належить цьому експерименту")
    cheap_experiment, cheap = await _rule_only(sessions, inputs, split, settings=replace(_BASE, costs=_zero_costs()))
    cheap_model = await make_model(
        conn, experiment_id=cheap_experiment, label_type="rule_only", algorithm="rule", artifact_path=None
    )
    await refused(cheap, cheap_model, HOLDOUT_BLOCK_COSTS)
    async with sessions() as session, session.begin():
        row = await session.get(ExperimentTrial, trial_id)
        assert row is not None
        columns = {column.name: getattr(row, column.name) for column in ExperimentTrial.__table__.columns}
        del columns["id"]
        params = {**row.params, "best_iteration": [1]}
        stopped = ExperimentTrial(**{**columns, "trial_no": 2, "params": params})
        session.add(stopped)
        await session.flush()
        stopped_id = stopped.id
    await refused(stopped_id, model, HOLDOUT_BLOCK_TREES)
    await open_holdout_after_recheck(sessions, trial_id=trial_id, model_version=model, thresholds=_LOOSE)
    await refused(trial_id, model, HOLDOUT_BLOCK_REOPEN)
    # Невідомий номер відхиляє сам перерахунок — своїм кодом.
    with pytest.raises(RecheckRefused) as caught:
        await open_holdout_after_recheck(sessions, trial_id=2**40, model_version=model, thresholds=_LOOSE)
    assert caught.value.code == RECHECK_NOT_FOUND
    assert (await _journal(sessions))[1] == 1


# --- Команда ---------------------------------------------------------------------------------------------------------


async def test_command_exit_codes_and_a_log_without_numbers(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    candles, split = _short_market()
    await _store(conn, candles)
    sessions = _sessions(conn)
    inputs = await _load(sessions, split)
    honest = _rule_folds(inputs, split, _WIDE, BREAKOUT)
    _experiment, good = await _rule_only(sessions, inputs, split, settings=_WIDE, folds=honest)
    _experiment, bad = await _rule_only(
        sessions, inputs, split, settings=_WIDE, folds=_with_extra_signal(inputs, split, _WIDE, honest)
    )
    options: list[dict[str, Any]] = []

    async def dispose() -> None:
        return None

    def engine(_url: object, **kwargs: Any) -> Any:
        options.append(kwargs)
        return SimpleNamespace(dispose=dispose)

    monkeypatch.setattr(recheck, "create_engine", engine)
    monkeypatch.setattr(recheck, "session_factory", lambda _engine: sessions)
    settings: Any = SimpleNamespace(database_url=lambda: "postgresql+asyncpg://")
    before = await _journal(sessions)
    with capture_logs() as logs:
        assert await recheck.run(settings, good) == EXIT_OK
        assert await recheck.run(settings, bad) == EXIT_MISMATCH
        assert await recheck.run(settings, 2**40) == EXIT_REFUSED
    assert await _journal(sessions) == before
    assert all(item["connect_args"]["server_settings"] == {"default_transaction_read_only": "on"} for item in options)
    results = {item["event"]: item for item in logs if item["event"] != "recheck_started"}
    assert set(results) == {"recheck_matched", "recheck_mismatch", "recheck_refused"}
    mismatch = results["recheck_mismatch"]
    assert set(mismatch) == {
        "event",
        "log_level",
        "trial_id",
        "experiment_id",
        "label_type",
        "duration_ms",
        "fields",
        "likely_causes",
    }
    assert not re.search(r"\d", str([mismatch["fields"], mismatch["likely_causes"]]))

    async def offline(*_args: Any) -> Any:
        raise ConnectionRefusedError("host=secret")

    monkeypatch.setattr(recheck, "recheck_trial", offline)
    with capture_logs() as logs:
        assert await recheck.run(settings, good) == EXIT_DB_UNAVAILABLE
    assert "secret" not in str(logs)

    def no_password() -> str:
        raise ValueError("POSTGRES_APP_PASSWORD")

    unset: Any = SimpleNamespace(database_url=no_password)
    assert await recheck.run(unset, good) == EXIT_CONFIG_INVALID


@pytest.mark.parametrize("argv", [[], ["--trial-id", "x"], ["--trial-id", "1", "--seed", "3"], ["--trial", "1"]])
async def test_the_command_takes_only_the_trial_id(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        recheck.main(argv)
    assert caught.value.code == 2
