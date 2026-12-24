"""Стадія `order_flow` на 4h (варіант B рішення 0025), наскрізно: етапи 1 і 2 та look-ahead (рішення 0060, T2.27).

Решта тестів стадії йде на 1h-історіях, а прогін T2.28 — лише на 4h: рішення на відкритті 4h-свічки T, фічі — 1h-рядок
з тим самим часом, потік ордерів — години, що закрились до `T - DERIVATIVE_LAG_MS`.
"""

from __future__ import annotations

import dataclasses
import random
from decimal import Decimal
from typing import Any

import optuna
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncConnection

from app.ml import research_cycle
from app.ml.direct_model import train_direct
from app.ml.features import (
    HOUR_MS,
    SOURCE_ORDER_FLOW,
    OrderFlowBar,
    SymbolData,
    feature_columns,
    feature_schema_hash,
)
from app.ml.meta_model import train_meta
from app.ml.models import Experiment, ExperimentTrial
from app.ml.optuna_search import _trim_history
from app.ml.research_cycle import run_order_flow_research, run_order_flow_search
from app.ml.strategy import BREAKOUT, SymbolHistory
from app.ml.trade_sim import TargetParams
from app.ml.validation import H4_MS, ORDER_FLOW_OPTUNA_STAGE, ResearchSplit, train_coverage_ms
from app.risk.costs import CostModel
from tests.ml.test_four_hour import BTC, _four_hour_setup, _limits
from tests.ml.test_research_cycle import _sessions

_WITH_FLOW = feature_schema_hash(feature_columns({SOURCE_ORDER_FLOW}))


def _flow(hours: int, *, changed: frozenset[int] = frozenset()) -> tuple[OrderFlowBar, ...]:
    """Година за годиною випадковий потік. `changed` — номери годин з іншими угодами (решта ряду та сама)."""
    rng = random.Random(23)  # noqa: S311 — детерміновані тестові дані
    bars: list[OrderFlowBar] = []
    for hour in range(hours):
        n_trades, buy, sell = 5 + rng.randrange(40), 50.0 + rng.random() * 500, 50.0 + rng.random() * 500
        if hour in changed:
            n_trades, buy, sell = n_trades * 9, sell * 40, buy / 40
        bars.append(OrderFlowBar(hour * HOUR_MS, n_trades, buy, sell))
    return tuple(bars)


def _setup(
    *, changed: frozenset[int] = frozenset()
) -> tuple[tuple[SymbolHistory, ...], dict[str, SymbolData], ResearchSplit]:
    books, feature_data, split = _four_hour_setup()
    assert isinstance(split, ResearchSplit)
    plain = feature_data[BTC]
    return books, {BTC: dataclasses.replace(plain, order_flow=_flow(len(plain.candles), changed=changed))}, split


def _options(split: ResearchSplit, feature_data: dict[str, SymbolData]) -> dict[str, Any]:
    return {
        "split": split,
        "trading_symbol": BTC,
        "limits": _limits(),
        "initial_equity": Decimal(10_000),
        "maintenance_margin_rate": Decimal("0.01"),
        "seed": 3,
        "costs": CostModel(),
        "params": TargetParams(horizon_bars=6),
        "feature_data": feature_data,
    }


def test_trimmed_history_keeps_the_timeframe() -> None:
    books, _data, split = _setup()
    trimmed = _trim_history(books[0], split.holdout_from_ms)
    assert trimmed.bar_ms == H4_MS
    assert trimmed.candles[-1].open_time_ms == split.holdout_from_ms - H4_MS


@pytest.mark.slow
@pytest.mark.integration
@pytest.mark.asyncio
async def test_both_stages_run_on_four_hour_histories(conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch) -> None:
    """Пошук етапу 2 на 4h доходить до завершеної точки: обрізана історія лишається на 4h."""
    books, feature_data, split = _setup()
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_META_RULES", {BTC: BREAKOUT})
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_WINDOW_MS", train_coverage_ms(split, 0))
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_CHOICE_SYMBOLS", (BTC,))
    monkeypatch.setattr(research_cycle, "ORDER_FLOW_OPTUNA_LINE_BUDGET", 1)
    # Синтетичний ряд сигналу не обіцяє: умову етапу 2 перевіряють інші тести.
    monkeypatch.setattr(research_cycle, "_signal_passes", lambda role, nets: True)
    sessions = _sessions(conn)
    options = _options(split, feature_data)
    first = await run_order_flow_research(sessions, books, **options)
    assert [signal.state for signal in first.signals] == ["COMPLETE", "COMPLETE"]
    search = await run_order_flow_search(
        sessions,
        books,
        **options,
        sampler=optuna.samplers.RandomSampler(seed=3),
        pruner=optuna.pruners.NopPruner(),
    )
    assert (search.trials_recorded, search.trials_total, search.stopped) == (1, 1, False)
    async with sessions() as session:
        experiment = await session.get(Experiment, search.experiment_id)
        assert experiment is not None
        assert (experiment.timeframe, experiment.params["stage"]) == ("4h", ORDER_FLOW_OPTUNA_STAGE)
        trial = (
            await session.scalars(select(ExperimentTrial).where(ExperimentTrial.experiment_id == experiment.id))
        ).one()
    assert trial.state == "COMPLETE"


def _decisions(role: str, *, changed: frozenset[int] = frozenset()) -> dict[int, tuple[object, ...]]:
    """Рішення моделі ролі на тестах усіх фолдів: час 4h-відкриття → сторона й імовірність."""
    books, feature_data, split = _setup(changed=changed)
    options = _options(split, feature_data)
    if role == "direct":
        direct = train_direct(books, **options)
        assert {fold.model.schema_hash for fold in direct.folds} == {_WITH_FLOW}
        return {row.time_ms: (row.side, row.raw_probability) for fold in direct.folds for row in fold.observations}
    meta = train_meta(books, spec=BREAKOUT, **options)
    assert {fold.model.schema_hash for fold in meta.folds} == {_WITH_FLOW}
    return {row.time_ms: (row.side, row.probability) for fold in meta.folds for row in fold.scored}


@pytest.mark.slow
@pytest.mark.parametrize("role", ["direct", "meta"])
def test_order_flow_closing_at_t_or_later_never_changes_decisions_up_to_t(role: str) -> None:
    """Look-ahead наскрізно: угоди годин, що закриваються в T і пізніше, рішень до T включно не міняють."""
    base = _decisions(role)
    _books, feature_data, split = _setup()
    hours = len(feature_data[BTC].candles)
    in_last_test = sorted(time for time in base if time >= split.folds[-1].test_start_ms)
    assert len(in_last_test) > 4, "рішень в останньому фолді замало — тест порожній"
    entry = in_last_test[len(in_last_test) // 2]
    assert entry % H4_MS == 0
    hour = entry // HOUR_MS
    # Година `hour - 1` закривається рівно в T.
    future = _decisions(role, changed=frozenset(range(hour - 1, hours)))
    assert {time: row for time, row in base.items() if time <= entry} == {
        time: row for time, row in future.items() if time <= entry
    }
    # Тест не порожній: ті самі години — уже минуле для пізніших рішень.
    assert {time: row for time, row in base.items() if time > entry} != {
        time: row for time, row in future.items() if time > entry
    }
    # І минуле модель справді читає: години, що закрились за 1 год до кожного рішення останнього фолду, їх міняють.
    # Усі рішення разом: одному рядку дерево може не використати саме цю фічу (точну межу перевіряє тест фіч).
    past = _decisions(role, changed=frozenset(time // HOUR_MS - 2 for time in in_last_test))
    assert {time: past.get(time) for time in in_last_test} != {time: base[time] for time in in_last_test}
