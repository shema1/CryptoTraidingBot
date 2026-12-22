"""Наскільки ймовірності моделі розділяють мітки out-of-sample: AUC і `probability_gap` по фолдах (рішення 0066).

Лише діагностика для людини: «0 угод» саме по собі не каже, чи сигналу немає, чи фільтр надто жорсткий.
AUC близько 0.5 — модель не розрізняє виграші й програші; помітно вище — розрізняє, але правило входу їх не
бере. Gate G1, вибір правила, Optuna і допуск цих чисел не читають: інакше це був би ще один критерій відбору.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any

from pydantic import model_validator

from app.risk.numbers import FrozenModel, fixed_context, require_decimal


class ScoreQuality(FrozenModel):
    """AUC і різниця середніх імовірностей. `None` — серед розмічених рядків немає одного з класів."""

    n_positive: int
    n_negative: int
    auc: Decimal | None
    probability_gap: Decimal | None

    @model_validator(mode="after")
    def _fields(self) -> ScoreQuality:
        if self.n_positive < 0 or self.n_negative < 0:
            raise ValueError("кількість міток від'ємна")
        defined = self.n_positive > 0 and self.n_negative > 0
        if (self.auc is not None) != defined or (self.probability_gap is not None) != defined:
            raise ValueError("AUC і різниця ймовірностей визначені лише за обох класів")
        if self.auc is not None:
            require_decimal("auc", self.auc, non_negative=True)
            if self.auc > 1:
                raise ValueError("AUC більший за 1")
        if self.probability_gap is not None:
            require_decimal("probability_gap", self.probability_gap)
        return self


class FoldQuality(FrozenModel):
    """Якість оцінок одного фолду: усі символи дослідження і окремо торговий."""

    all_symbols: ScoreQuality
    trading: ScoreQuality


@fixed_context
def score_quality(rows: Iterable[tuple[Decimal, int | None]]) -> ScoreQuality:
    """AUC (частка пар «виграш — програш», де ймовірність виграшу вища; нічия — половина) і різниця середніх.

    Рядок без мітки (пропущений шлях) не рахується і нулем не стає.
    """
    wins: list[Decimal] = []
    losses: list[Decimal] = []
    for probability, label in rows:
        require_decimal("probability", probability)
        if label is None:
            continue
        if label not in (0, 1):
            raise ValueError("мітка має бути 0, 1 або None")
        (wins if label == 1 else losses).append(probability)
    if not wins or not losses:
        return ScoreQuality(n_positive=len(wins), n_negative=len(losses), auc=None, probability_gap=None)
    # Подвоєна сума рангів виграшів: середній ранг групи нічиїх — ціле після подвоєння, тож рахунок точний.
    ordered = sorted([(value, 1) for value in wins] + [(value, 0) for value in losses], key=lambda item: item[0])
    doubled = 0
    start = 0
    while start < len(ordered):
        end = start
        while end < len(ordered) and ordered[end][0] == ordered[start][0]:
            end += 1
        doubled += (start + 1 + end) * sum(label for _value, label in ordered[start:end])
        start = end
    pairs = doubled - len(wins) * (len(wins) + 1)
    auc = Decimal(pairs) / Decimal(2 * len(wins) * len(losses))
    gap = sum(wins, Decimal(0)) / Decimal(len(wins)) - sum(losses, Decimal(0)) / Decimal(len(losses))
    return ScoreQuality(n_positive=len(wins), n_negative=len(losses), auc=auc, probability_gap=gap)


def fold_quality(rows: Iterable[tuple[str, Decimal, int | None]], *, trading_symbol: str) -> FoldQuality:
    """Рядки фолду `(символ, імовірність, мітка)` — усі символи разом і торговий окремо."""
    items = tuple(rows)
    return FoldQuality(
        all_symbols=score_quality((probability, label) for _symbol, probability, label in items),
        trading=score_quality((probability, label) for symbol, probability, label in items if symbol == trading_symbol),
    )


def fold_quality_from_metrics(metrics: Mapping[str, Any]) -> tuple[FoldQuality | None, ...]:
    """Якість кожного фолду з журналу. `None` — фолд без моделі або спроба, записана до рішення 0066."""
    folds = metrics.get("folds")
    if not isinstance(folds, list):
        return ()
    found: list[FoldQuality | None] = []
    for fold in folds:
        block = fold.get("model_quality") if isinstance(fold, Mapping) else None
        found.append(None if not isinstance(block, Mapping) else FoldQuality.model_validate_json(json.dumps(block)))
    return tuple(found)
