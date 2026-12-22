"""AUC і різниця ймовірностей по фолдах (рішення 0066): точний рахунок, нічиї, рядки без мітки, журнал."""

from __future__ import annotations

from decimal import ROUND_UP, Decimal, localcontext

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.ml.score_quality import FoldQuality, ScoreQuality, fold_quality, fold_quality_from_metrics, score_quality
from app.ml.validation import _jsonable

_ROWS = st.lists(st.tuples(st.integers(0, 5).map(lambda item: Decimal(item) / 5), st.sampled_from([0, 1])), max_size=30)


def test_perfect_reversed_and_constant_scores() -> None:
    good = score_quality([(Decimal("0.9"), 1), (Decimal("0.8"), 1), (Decimal("0.3"), 0)])
    assert good.auc == Decimal(1)
    assert good.probability_gap == Decimal("0.55")
    assert (good.n_positive, good.n_negative) == (2, 1)
    assert score_quality([(Decimal("0.1"), 1), (Decimal("0.3"), 0)]).auc == Decimal(0)
    flat = score_quality([(Decimal("0.5"), 1), (Decimal("0.5"), 0), (Decimal("0.5"), 0)])
    assert flat.auc == Decimal("0.5")
    assert flat.probability_gap == Decimal(0)


def test_rows_without_a_label_are_not_losses() -> None:
    quality = score_quality([(Decimal("0.9"), 1), (Decimal("0.99"), None), (Decimal("0.3"), 0)])
    assert (quality.n_positive, quality.n_negative, quality.auc) == (1, 1, Decimal(1))


def test_one_class_has_no_auc() -> None:
    for rows in ([], [(Decimal("0.9"), 1)], [(Decimal("0.9"), 0), (Decimal("0.1"), None)]):
        quality = score_quality(rows)
        assert quality.auc is None
        assert quality.probability_gap is None
    with pytest.raises(ValueError, match="обох класів"):
        ScoreQuality(n_positive=0, n_negative=3, auc=Decimal("0.5"), probability_gap=Decimal(0))
    with pytest.raises(ValueError, match="мітка"):
        score_quality([(Decimal("0.5"), 2)])


@settings(max_examples=100, deadline=None)
@given(_ROWS)
def test_auc_is_the_share_of_ordered_pairs(rows: list[tuple[Decimal, int]]) -> None:
    wins = [value for value, label in rows if label == 1]
    losses = [value for value, label in rows if label == 0]
    quality = score_quality(rows)
    if not wins or not losses:
        assert quality.auc is None
        return
    points = sum(2 if win > loss else 1 if win == loss else 0 for win in wins for loss in losses)
    assert quality.auc == Decimal(points) / Decimal(2 * len(wins) * len(losses))
    # Контекст Decimal потоку результату не змінює.
    with localcontext() as context:
        context.prec = 5
        context.rounding = ROUND_UP
        assert score_quality(rows) == quality


def test_fold_quality_separates_the_trading_symbol_and_survives_the_journal() -> None:
    quality = fold_quality(
        [
            ("BTC", Decimal("0.7"), 1),
            ("BTC", Decimal("0.2"), 0),
            ("ETH", Decimal("0.1"), 1),
            ("ETH", Decimal("0.6"), 0),
            ("ETH", Decimal("0.6"), 0),
        ],
        trading_symbol="BTC",
    )
    assert quality.trading.auc == Decimal(1)
    assert quality.all_symbols.auc == Decimal(1) / Decimal(2)
    block = _jsonable(quality.model_dump(), path="quality")
    assert isinstance(block["trading"]["auc"], str)
    # Спроба до рішення 0066 і фолд правила без моделі — `None`, а не помилка.
    metrics = {"folds": [{"model_quality": block}, {"fold_index": 1}]}
    assert fold_quality_from_metrics(metrics) == (quality, None)
    assert fold_quality_from_metrics({}) == ()
    assert isinstance(quality, FoldQuality)
