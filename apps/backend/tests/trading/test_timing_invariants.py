"""Інваріанти часу циклу бота (T5.2, `docs/architecture/b2-bot.md` §5 «Звідки свічка» і крок 4).

Числа живуть у різних модулях (адаптер, детектор прогалин, фічі, колектор, gate). Тут — лише їхнє взаємне
відношення: якщо хтось змінить одне з них, цикл не має тихо стати сліпим або торгувати stale-сигналами.
"""

from __future__ import annotations

from app.core.config import DEFAULT_BACKFILL_INTERVAL_S, Settings
from app.data.gaps import CANDLE_SETTLE_MS
from app.data.liquidations import SEAL_MARGIN_MS
from app.exchange.bybit import KLINE_FINALITY_MARGIN_MS
from app.ml.features import DERIVATIVE_LAG_MS
from app.risk.costs import DEFAULT_MAX_SIGNAL_AGE_MS


def test_signal_age_leaves_room_after_kline_finality() -> None:
    """T1.3: закриту свічку REST віддає не раніше `close + KLINE_FINALITY_MARGIN_MS`, детектор прогалин чекає
    `CANDLE_SETTLE_MS`. Сигнал, що чекає хоча б один із цих запасів, ще не має бути stale."""
    assert KLINE_FINALITY_MARGIN_MS < CANDLE_SETTLE_MS < DEFAULT_MAX_SIGNAL_AGE_MS
    assert (KLINE_FINALITY_MARGIN_MS, CANDLE_SETTLE_MS, DEFAULT_MAX_SIGNAL_AGE_MS) == (500, 1_500, 5_000)


def test_default_backfill_interval_is_shorter_than_derivative_lag() -> None:
    """T2.1: фіча читає години до `T - DERIVATIVE_LAG_MS`; година `[T-2h, T-1h)` закривається в `T-1h` і має бути в
    БД до рішення в `T`. Колектор докачує OI / premium / long-short раз на `BACKFILL_INTERVAL_S`: за замовчуванням
    він встигає з запасом. Конфіг дозволяє до доби — тоді цикл не сліпне, а відмовляє (`DATA_GAP`, b2 §5 крок 4)."""
    assert Settings.model_fields["backfill_interval_s"].default == DEFAULT_BACKFILL_INTERVAL_S
    assert DEFAULT_BACKFILL_INTERVAL_S * 1_000 < DERIVATIVE_LAG_MS
    # Запас: навіть пропущений один прохід колектора (два інтервали) ще вкладається в лаг.
    assert 2 * DEFAULT_BACKFILL_INTERVAL_S * 1_000 < DERIVATIVE_LAG_MS


def test_liquidation_seal_margin_is_shorter_than_derivative_lag() -> None:
    """Ліквідації запечатуються через `SEAL_MARGIN_MS` після кінця години: година `[T-2h, T-1h)` має бути запечатана
    до `T`, інакше live бачить її відсутньою, а бектест — торгує."""
    assert SEAL_MARGIN_MS < DERIVATIVE_LAG_MS
    assert SEAL_MARGIN_MS + DEFAULT_MAX_SIGNAL_AGE_MS < DERIVATIVE_LAG_MS
