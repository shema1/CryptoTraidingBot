"""Прогалини, що блокують вхід бота (ТЗ §4.2, §8.4 п. 2; T4.9, рішення 0061).

Вхід на свічці `T` блокує відкритий рядок `data_gaps` символу, що перетинає **вікно фіч сигналу**, і лише для рядів,
які читає модель бота:
- свічки (`candles`) — завжди, на повному вікні `[T − FEATURE_LOOKBACK_BARS·1h, T)`;
- дериватив моделі (`model_data_sources`: OI, premium, long/short, ліквідації) — лише у вікні його фічі
  (`derivative_window`, до `T − DERIVATIVE_LAG_MS`). Так само рядок фіч відкидають `compute_features` на навчанні й
  цикл бота (`app/trading/bot_data.py`), тож gate не пускає вхід лише тоді, коли модель справді читала б дірку;
- funding рядків у `data_gaps` не має: свіжість ставки перевіряє цикл бота з самих подій;
- ряди, яких фічі не читають (потік ордерів — лише дослідження, рішення 0060; mark- та index-свічки), вхід не
  блокують.

Невідомий набір джерел моделі (`model_data_sources` → `ValueError`: немає чи зіпсовано `recipe.feature_columns`) —
fail-closed: усі `GAP_SOURCES` на повному вікні, тобто будь-яка відкрита прогалина символу, як до T4.9.

Ці ж функції бере «Потребує уваги» (T6.17), щоб UI показував рівно ті прогалини, що закривають входи.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.data.gaps import CANDLE_SOURCE
from app.data.models import GAP_SOURCES, DataGap
from app.ml.features import FEATURE_GAP_SOURCES, FEATURE_LOOKBACK_MS, derivative_window
from app.trading.bot_data import model_data_sources

__all__ = ["GapWindow", "blocking_entry_gap", "entry_gap_windows"]


@dataclass(frozen=True, slots=True)
class GapWindow:
    """Ряд `data_gaps` і інтервал `[start_ms, end_ms)`, у якому його відкрита прогалина блокує вхід."""

    source: str
    start_ms: int
    end_ms: int


def entry_gap_windows(metadata: Mapping[str, Any], entry_open_time_ms: int) -> tuple[GapWindow, ...]:
    """Вікна прогалин, що блокують вхід моделі з метаданими `metadata` на свічці `T = entry_open_time_ms`.

    Першим завжди йде вікно свічок. `T` — `int` мс, повне вікно фіч не раніше 1970-01-01, а для моделі з деривативами
    ще й вирівняний на годину (`derivative_window`); інакше `ValueError` (gate тоді відмовляє `RISK_ERROR`).
    """
    entry = _require_entry(entry_open_time_ms)
    full_start = entry - FEATURE_LOOKBACK_MS
    try:
        sources = model_data_sources(metadata)
    except ValueError:
        # Не знаємо, що читає модель, — блокує все (fail-closed).
        return tuple(GapWindow(source, full_start, entry) for source in GAP_SOURCES)
    windows = [GapWindow(CANDLE_SOURCE, full_start, entry)]
    for source in FEATURE_GAP_SOURCES:
        if source != CANDLE_SOURCE and source in sources:
            start, end = derivative_window(source, entry)
            windows.append(GapWindow(source, start, end))
    return tuple(windows)


async def blocking_entry_gap(
    session: AsyncSession,
    *,
    exchange: str,
    symbol: str,
    windows: Sequence[GapWindow],
) -> tuple[int, str] | None:
    """Найстаріша (за `id`) відкрита прогалина символу, що перетинає одне з `windows`: `(id, source)` або `None`.

    Інтервали напіввідкриті: прогалина `[from, to)` перетинає вікно `[start, end)`, коли `from < end` і `to > start`.
    Порожній `windows` — помилка викликача (вікно свічок є завжди), а не «прогалин немає».
    """
    if not windows:
        raise ValueError("немає вікон прогалин: вікно свічок обов'язкове")
    overlaps = [
        and_(DataGap.source == window.source, DataGap.from_ms < window.end_ms, DataGap.to_ms > window.start_ms)
        for window in windows
    ]
    row = (
        await session.execute(
            select(DataGap.id, DataGap.source)
            .where(
                DataGap.exchange == exchange,
                DataGap.symbol == symbol,
                DataGap.resolved_at_ms.is_(None),
                or_(*overlaps),
            )
            .order_by(DataGap.id)
            .limit(1)
        )
    ).first()
    if row is None:
        return None
    return int(row[0]), str(row[1])


def _require_entry(value: int) -> int:
    # Вирівнювання на годину вимагає `derivative_window` (лише коли модель читає дериватив): вікно свічок, як і до
    # T4.9, рахується від будь-якого `T`.
    if type(value) is not int:
        raise ValueError("entry_open_time_ms має бути int мс")
    if value < FEATURE_LOOKBACK_MS:
        raise ValueError("entry_open_time_ms: вікно фіч починається до 1970-01-01")
    return value
