"""Відбиток спроби: на яких даних, яким кодом і де її пораховано (рішення 0074, T2.12).

Кожна нова спроба несе його в `metrics.fingerprint`. На рішення G1 він не впливає: коли перерахунок (`recheck.py`)
не збігся, відбиток підказує ймовірну причину — змінились дані, середовище чи невідомо. Етап 2 потоку ордерів
звіряє за ним свої ряди з етапом 1 (`same_recorded_series`, рішення 0060) і на інших відмовляє. У `params` спроби його
немає навмисно: `is_reference_baseline` впізнає бейзлайн за точним складом `params`, і зайвий ключ повернув би його
в PBO.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import platform
from collections.abc import Mapping, Sequence
from typing import Any

from app.exchange.types import Instrument
from app.ml.artifacts import _canonical, current_library_versions, hash_inputs, read_git_state, repo_models_dir
from app.ml.derivative_rules import DerivativeSeries
from app.ml.features import SymbolData
from app.ml.strategy import SymbolHistory
from app.ml.validation import FINGERPRINT_KEY, ResearchSplit

__all__ = [
    "CAUSE_DATA",
    "CAUSE_ENVIRONMENT",
    "CAUSE_UNKNOWN",
    "inputs_before",
    "likely_causes",
    "read_fingerprint",
    "same_recorded_series",
    "trial_fingerprint",
]

CAUSE_DATA = "дані"
CAUSE_ENVIRONMENT = "середовище"
CAUSE_UNKNOWN = "невідомо"
# Ключі відбитка за причиною. `git_dirty` — теж код: незакомічені зміни комітом не названі.
_DATA_KEYS = ("data_hash", "instruments")
_ENVIRONMENT_KEYS = ("git_commit", "git_dirty", "library_versions", "platform")


def inputs_before(
    histories: Sequence[SymbolHistory],
    feature_data: Mapping[str, SymbolData] | None,
    cut_ms: int,
) -> tuple[tuple[SymbolHistory, ...], dict[str, SymbolData] | None]:
    """Ряди, прогалини й деривативи лише до `cut_ms` (початок hold-out).

    Завантажувач дослідження ріже ряди сам, але прогалини лишає цілими; тут ріжеться все, щоб відбиток не залежав
    від того, що сталося в hold-out. Прогалина, яка починається раніше, вкорочується до межі.
    """
    books = tuple(_history_before(item, cut_ms) for item in histories)
    if feature_data is None:
        return books, None
    return books, {symbol: _features_before(item, cut_ms) for symbol, item in feature_data.items()}


def trial_fingerprint(
    histories: Sequence[SymbolHistory],
    feature_data: Mapping[str, SymbolData] | None,
    *,
    split: ResearchSplit,
) -> dict[str, Any]:
    """Відбиток спроби на цих рядах. Рахує секунди на роках історії й кличе git, тож лише в потоці."""
    books, features = inputs_before(histories, feature_data, split.holdout_from_ms)
    git = read_git_state(repo_models_dir().parent)
    return {
        "data_hash": hash_inputs(books, features),
        # Правила інструмента — з поточного кешу біржі, а не з історії: змінюються без зміни рядів.
        "instruments": {book.symbol: _canonical(book.instrument) for book in books},
        "git_commit": git.commit,
        "git_dirty": git.dirty,
        "library_versions": current_library_versions(),
        "platform": platform.platform(),
    }


async def read_fingerprint(
    histories: Sequence[SymbolHistory],
    feature_data: Mapping[str, SymbolData] | None,
    *,
    split: ResearchSplit,
) -> dict[str, Any]:
    """`trial_fingerprint` у потоці. Викликати до навчання чи поруч із ним, а не між записами спроби."""
    return await asyncio.to_thread(trial_fingerprint, histories, feature_data, split=split)


def same_recorded_series(
    metrics: Mapping[str, Any],
    histories: Sequence[SymbolHistory],
    feature_data: Mapping[str, SymbolData] | None,
    *,
    split: ResearchSplit,
) -> bool:
    """Чи пораховано спробу на цих самих рядах і прогалинах до hold-out (усі джерела, не лише потік ордерів).

    Правила інструмента беруться зі спроби: біржа змінює їх (напр. `max_qty`) без зміни рядів, а `data_hash` їх
    містить. Немає відбитка чи його не розібрати — `False`. Рахує секунди, тож лише в потоці.
    """
    stored = metrics.get(FINGERPRINT_KEY)
    if not isinstance(stored, Mapping) or not isinstance(stored.get("instruments"), Mapping):
        return False
    try:
        recorded = tuple(
            book.model_copy(update={"instrument": _recorded_instrument(stored["instruments"][book.symbol])})
            for book in histories
        )
    except (KeyError, TypeError, ValueError):
        return False
    return hash_inputs(*inputs_before(recorded, feature_data, split.holdout_from_ms)) == stored.get("data_hash")


def _recorded_instrument(payload: Mapping[str, Any]) -> Instrument:
    """Інструмент з відбитка. Інтервалу funding там немає, і в `data_hash` він не входить (T2.31)."""
    return Instrument.model_validate_json(json.dumps({**payload, "funding_interval_min": None}))


def likely_causes(metrics: Mapping[str, Any], current: Mapping[str, Any]) -> tuple[str, ...]:
    """Чому перерахунок міг не збігтися: записаний відбиток проти поточного. Числа й хеші не повертає.

    Старої спроби без відбитка чи з неповним — «невідомо». Відбитки однакові, а результат інший — теж «невідомо»:
    дані й середовище ті самі, тож записані звіти порахував не цей код.
    """
    stored = metrics.get(FINGERPRINT_KEY)
    if not isinstance(stored, Mapping) or any(key not in stored for key in (*_DATA_KEYS, *_ENVIRONMENT_KEYS)):
        return (CAUSE_UNKNOWN,)
    causes = []
    if any(stored[key] != current[key] for key in _DATA_KEYS):
        causes.append(CAUSE_DATA)
    if any(stored[key] != current[key] for key in _ENVIRONMENT_KEYS):
        causes.append(CAUSE_ENVIRONMENT)
    return tuple(causes) or (CAUSE_UNKNOWN,)


def _history_before(history: SymbolHistory, cut_ms: int) -> SymbolHistory:
    marks = None if history.mark_candles is None else _opened_before(history.mark_candles, cut_ms)
    return SymbolHistory(
        symbol=history.symbol,
        candles=_opened_before(history.candles, cut_ms),
        instrument=history.instrument,
        # Порожній ряд mark і відсутній — те саме: SL за last.
        mark_candles=marks or None,
        funding=tuple(event for event in history.funding if event.time_ms < cut_ms),
        bar_ms=history.bar_ms,
        derivatives=None if history.derivatives is None else _derivatives_before(history.derivatives, cut_ms),
    )


def _derivatives_before(series: DerivativeSeries, cut_ms: int) -> DerivativeSeries:
    paid = [
        (stamp, rate) for stamp, rate in zip(series.funding_times, series.funding_rates, strict=True) if stamp < cut_ms
    ]
    return DerivativeSeries(
        symbol=series.symbol,
        funding_times=tuple(stamp for stamp, _rate in paid),
        funding_rates=tuple(rate for _stamp, rate in paid),
        open_interest={stamp: value for stamp, value in series.open_interest.items() if stamp < cut_ms},
        oi_gaps=_gaps_before(series.oi_gaps, cut_ms),
    )


def _features_before(data: SymbolData, cut_ms: int) -> SymbolData:
    def timed(points: Sequence[Any]) -> tuple[Any, ...]:
        return tuple(point for point in points if point.ts_ms < cut_ms)

    return SymbolData(
        candles=_opened_before(data.candles, cut_ms),
        open_interest=timed(data.open_interest),
        premium=timed(data.premium),
        long_short=timed(data.long_short),
        liquidations=timed(data.liquidations),
        funding=timed(data.funding),
        order_flow=timed(data.order_flow),
        gaps={source: _gaps_before(gaps, cut_ms) for source, gaps in data.gaps.items()},
    )


def _opened_before(bars: Sequence[Any], cut_ms: int) -> tuple[Any, ...]:
    return tuple(bar for bar in bars if bar.open_time_ms < cut_ms)


def _gaps_before(gaps: Sequence[Any], cut_ms: int) -> tuple[Any, ...]:
    return tuple(dataclasses.replace(gap, to_ms=min(gap.to_ms, cut_ms)) for gap in gaps if gap.from_ms < cut_ms)
