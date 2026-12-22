"""Наскрізна перевірка конвеєра на синтетиці з відомою відповіддю (рішення 0066).

Свічки → правило `breakout` → meta-модель → правило входу з минулих фолдів → журнал → перегляд Gate G1. Нуль угод
на реальних даних означає «сигналу немає» лише тоді, коли закладений сигнал той самий код знаходить і торгує.
"""

from __future__ import annotations

from decimal import Decimal

import numpy as np
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncConnection

from app.ml import research_cycle
from app.ml.features import HOUR_MS
from app.ml.models import HoldoutOpening
from app.ml.research_cycle import RuleResult
from app.ml.score_quality import FoldQuality
from app.ml.statistics import DSR_MIN, ENTRY_RULE_WARMUP_FOLDS, G1_DSR
from app.ml.strategy import BREAKOUT, PrimarySelection, StrategyComparison
from app.ml.trade_sim import SimCandle
from app.ml.validation import build_split
from tests.ml.test_meta import BTC, _bar, _flat, _history
from tests.ml.test_research_cycle import _cycle, _sessions

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.slow]

_TRAIN_SETUPS = 120
_FOLD_SETUPS = 60
_FOLDS = 7
_FIRST_DECISION = 1320
# Більше за вікно правила (24 свічки): попередній сетап не ховає наступного пробою.
_SPACING = 30
# Закладена сила: пробій вузькою свічкою доходить до TP у 70% випадків, широкою — у 5%. Разом це близько нуля
# після витрат, тож саме правило переваги не має. Сила навмисно велика: перевіряється конвеєр, а не чутливість G1
# до слабкої переваги (для неї — `gate_power`).
_WIN_NARROW = 0.7
_WIN_WIDE = 0.05


def _planted_auc() -> Decimal:
    """AUC єдиної двійкової ознаки з цими частками (форми порівну): стільки має бачити модель, яка її знайшла."""
    hits = _WIN_NARROW / (_WIN_NARROW + _WIN_WIDE)
    false_alarms = (1 - _WIN_NARROW) / (2 - _WIN_NARROW - _WIN_WIDE)
    return Decimal(f"{(1 + hits - false_alarms) / 2:.4f}")


def _mirror(bar: SimCandle) -> SimCandle:
    return SimCandle(
        open_time_ms=bar.open_time_ms,
        open=200 - bar.open,
        high=200 - bar.low,
        low=200 - bar.high,
        close=200 - bar.close,
    )


def _paint_setup(candles: list[SimCandle], step: int, *, narrow: bool, win: bool, up: bool) -> None:
    """Пробій двох форм; форму видно на закритті `t-1`, результат — лише у свічці входу `t`.

    Рух свічки входу доходить лише до бар'єрів угоди за пробоєм: збиток — ледь далі SL, до TP протилежної сторони
    не дістає. Разом із дзеркальними пробоями вниз це не дає переваги жодній сталій позиції: `always_long`, що
    виграє на самих стрибках, підняв би планку DSR.
    """
    decision = _FIRST_DECISION + step * _SPACING
    if narrow:
        candles[decision] = _bar(decision, "100", "102", "99.5", "101.5")
        path = ("106", "99.5") if win else ("100.5", "97")
    else:
        candles[decision] = _bar(decision, "100", "130", "99", "128")
        path = ("112", "99.5") if win else ("100.5", "94")
    candles[decision + 1] = _bar(decision + 1, "100", *path, "100")
    if not up:
        for index in (decision, decision + 1):
            candles[index] = _mirror(candles[index])


async def _run(conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch, *, linked: bool) -> RuleResult:
    """Один прогін ітерації 1. `linked=False` — ті самі результати угод у тому самому порядку, але форма
    свічки розкидана навмання: змінюється лише зв'язок ознаки з результатом."""
    steps = _TRAIN_SETUPS + _FOLD_SETUPS * _FOLDS + 160
    rng = np.random.default_rng(29)
    shapes = [bool(item) for item in rng.random(steps) < 0.5]
    wins = [bool(rng.random() < (_WIN_NARROW if narrow else _WIN_WIDE)) for narrow in shapes]
    ups = [bool(item) for item in rng.random(steps) < 0.5]
    if not linked:
        shapes = [bool(item) for item in np.random.default_rng(31).permutation(shapes)]
    count = _FIRST_DECISION + steps * _SPACING
    candles = _flat(count)
    for step, (narrow, win, up) in enumerate(zip(shapes, wins, ups, strict=True)):
        _paint_setup(candles, step, narrow=narrow, win=win, up=up)
    segment = _FOLD_SETUPS * _SPACING * HOUR_MS
    split = build_split(
        data_from_ms=0,
        data_to_ms=count * HOUR_MS,
        horizon_bars=4,
        count_trades=lambda _start, _end: 20,
        min_train_ms=(_FIRST_DECISION + _TRAIN_SETUPS * _SPACING) * HOUR_MS,
        test_segment_ms=segment,
        test_segment_extended_ms=segment + _SPACING * HOUR_MS,
        min_trades_per_fold=20,
    )
    assert len(split.folds) == _FOLDS

    def only_breakout(_comparison: StrategyComparison) -> PrimarySelection:
        return PrimarySelection(chosen=(BREAKOUT,), beats_flat=(True,))

    monkeypatch.setattr(research_cycle, "select_primary", only_breakout)
    sessions = _sessions(conn)
    report = await _cycle(sessions, (_history(BTC, candles),), split)
    async with sessions() as session:
        openings = (await session.execute(select(func.count()).select_from(HoldoutOpening))).scalar_one()
    assert openings == 0
    (rule,) = report.rules
    assert rule.decision_error is None
    assert rule.preview.n_trials == len(report.comparison_trials) + 1
    return rule


def _mean_auc(quality: tuple[FoldQuality | None, ...]) -> Decimal:
    values = [fold.trading.auc for fold in quality if fold is not None and fold.trading.auc is not None]
    assert len(values) == _FOLDS
    return sum(values, Decimal(0)) / len(values)


async def test_a_planted_signal_is_found_traded_and_passes_the_gate(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    preview = (await _run(conn, monkeypatch, linked=True)).preview
    assert abs(_mean_auc(preview.quality) - _planted_auc()) < Decimal("0.07")
    traded = preview.folds
    assert len(traded) == _FOLDS - ENTRY_RULE_WARMUP_FOLDS
    assert all(fold.n_trades > 0 for fold in traded)
    # Фільтр бере сигнал, а не все підряд: угод менше, ніж сетапів.
    assert preview.decision.n_trades < _FOLD_SETUPS * len(traded)
    assert preview.dsr is not None
    assert preview.dsr >= DSR_MIN
    assert preview.decision.passed, preview.decision.reasons


async def test_the_same_trades_without_the_link_are_refused(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    preview = (await _run(conn, monkeypatch, linked=False)).preview
    assert abs(_mean_auc(preview.quality) - Decimal("0.5")) < Decimal("0.07")
    # Відмова — за результатом угод, а не тому, що правило входу зламане й угод немає.
    assert preview.decision.n_trades > 0
    assert not preview.decision.passed
    assert G1_DSR in preview.decision.reasons
