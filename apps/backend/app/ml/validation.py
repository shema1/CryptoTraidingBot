"""Walk-forward, embargo, hold-out і журнал спроб (ТЗ §5.2.4, §5А.6, §5А.10).

Навчальне вікно розширюється. Між ним і тестом — embargo не коротший за `horizon_bars`,
один і той самий за часом для всіх символів: рядок, чия мітка перетинає тест, у train не входить.
Hold-out — останні 15–20% історії. Його рядки не потрапляють у train, Optuna, калібрування,
вибір порогів і параметрів первинної стратегії.

Тестовий відрізок — 90 діб, і 180, якщо угод торгового символу менше `min_trades_per_fold`.
Це не календарні місяці: межа фолду не залежить від того, на який день місяця припаде старт.
Перед hold-out лишається запас `horizon_bars` барів: шлях угоди дочитується там, а не в hold-out.

Журнал пише кожну спробу, включно з невдалими. Лічильник лінії — число рядків `experiment_trials`
цієї лінії; він не скидається. На лінії один запечатаний hold-out: інший експеримент не бере
його у walk-forward і не оголошує вже бачений відрізок чистим. Зсув — новий експеримент, чий
hold-out починається не раніше за кінець запечатаного; старе вікно тоді стає walk-forward.
Публічного відкриття hold-out тут немає: `_open_holdout` викликає лише
`statistics.open_holdout_after_gate` після Gate G1. Зсув новим експериментом G1 не потребує.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from decimal import ROUND_CEILING, Decimal, InvalidOperation
from typing import Any

import numpy as np
from numpy.typing import NDArray
from pydantic import ValidationError, model_validator
from sqlalchemy import and_, func, insert, or_, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.models import AUDIT_ACTION_TRIAL_INVALIDATE, AuditLog
from app.core.clock import now_ms
from app.core.db import SYMBOL_RE
from app.exchange.types import PositionSide
from app.ml.backtest import BACKTEST_SEMANTICS, BacktestMetrics, BacktestReport, BacktestTrade
from app.ml.features import (
    HOUR_MS,
    SOURCE_ORDER_FLOW,
    SymbolData,
    feature_columns,
    order_flow_gap_hours,
    order_flow_row_loss,
    sources_covering,
)
from app.ml.models import LABEL_TYPES, TRIAL_STATES, Experiment, ExperimentTrial, HoldoutOpening, TrialInvalidation
from app.ml.score_quality import FoldQuality
from app.ml.trade_sim import DirectSample, ExitReason, MetaSample, StopPriceSource, TargetParams
from app.risk.costs import CostModel
from app.risk.limits import RiskLimits
from app.risk.numbers import FrozenModel, fixed_context, require_decimal

# 90 і 180 діб — наближення «3 і 6 місяців» без прив'язки до календаря.
DAY_MS: int = 24 * HOUR_MS
TEST_SEGMENT_MS: int = 90 * DAY_MS
TEST_SEGMENT_EXTENDED_MS: int = 180 * DAY_MS
MIN_TRAIN_MS: int = 365 * DAY_MS
MIN_TRADES_PER_FOLD: int = 20
HOLDOUT_FRACTION_MIN: Decimal = Decimal("0.15")
HOLDOUT_FRACTION_MAX: Decimal = Decimal("0.20")
DEFAULT_HOLDOUT_FRACTION: Decimal = Decimal("0.20")
# Таймфрейми розбивки (рішення 0025): 1h — основний, 4h — дослідження (каталог і meta; T2.19).
H4_MS: int = 4 * HOUR_MS
SUPPORTED_BAR_MS: frozenset[int] = frozenset({HOUR_MS, H4_MS})
# Ознака спроби прямого прогнозування (T2.13) в `params`. Для G1 відрізняє її від meta-спроби.
DIRECT_STAGE: str = "direct_model"
# `experiments.params.stage` дослідження правил з даних деривативів (рішення 0057, T2.24): каталог, meta на обраному
# правилі й `rule_only`. Окремі від стадій ітерації 1 (`primary_strategy`, `meta_model`), тож звіт ітерації 1 з журналу
# (`iteration_one_from_journal`) їх не бачить, а hold-out експериментами цих стадій не відкривається.
DERIVATIVES_CATALOG_STAGE: str = "derivatives_catalog"
DERIVATIVES_META_STAGE: str = "derivatives_meta"
DERIVATIVES_RULE_ONLY_STAGE: str = "derivatives_rule_only"
DERIVATIVES_STAGES: frozenset[str] = frozenset(
    {DERIVATIVES_CATALOG_STAGE, DERIVATIVES_META_STAGE, DERIVATIVES_RULE_ONLY_STAGE}
)

# `experiments.params.stage` дослідження потоку ордерів (рішення 0060, T2.27): `direct` і meta етапу 1, Optuna етапу 2.
# Окремі від стадій ітерацій 1/2 і деривативів; hold-out цими експериментами не відкривається (live-шляху немає).
ORDER_FLOW_DIRECT_STAGE: str = "order_flow_direct"
ORDER_FLOW_META_STAGE: str = "order_flow_meta"
ORDER_FLOW_OPTUNA_STAGE: str = "order_flow_optuna"
ORDER_FLOW_STAGES: frozenset[str] = frozenset({ORDER_FLOW_DIRECT_STAGE, ORDER_FLOW_META_STAGE, ORDER_FLOW_OPTUNA_STAGE})
# Межі втрат через прогалини потоку ордерів (рішення 0060, розділ 4), зафіксовані до першого прогону стадії: частка
# рядків train символу в кожному фолді і години прогалин символу від 2022-01-01 00:00 UTC до hold-out (обидві включно).
# Рядки викидаються в 2021, де обсяг архіву часто не збігається зі свічкою; пізніше це поодинокі години.
ORDER_FLOW_MAX_TRAIN_LOSS: Decimal = Decimal("0.25")
ORDER_FLOW_GAP_HOURS_FROM_MS: int = 1_640_995_200_000
ORDER_FLOW_MAX_GAP_HOURS: int = 24
# Ключ меж і втрат у `experiments.params` стадій `ORDER_FLOW_STAGES`.
ORDER_FLOW_COVERAGE_KEY: str = "order_flow_coverage"

# Ліміт просадки допуску — значення за замовчуванням Risk Engine (ТЗ §5.3 п. 3), не аргумент викликача.
HOLDOUT_MAX_DRAWDOWN_PCT: Decimal = RiskLimits.model_fields["max_drawdown_pct"].default

# Назва таймфрейму в журналі (`experiments.timeframe`) — з `bar_ms` розбивки, не константа (рішення 0025).
TIMEFRAME_NAMES: dict[int, str] = {HOUR_MS: "1h", H4_MS: "4h"}
_SYMBOL = re.compile(SYMBOL_RE)
_EXPERIMENT_ID = re.compile(r"^exp-(\d+)$")
_OPENING_LIMIT = ("opening_no_max_2", "uq_holdout_openings_segment_opening_no")

TradeCount = Callable[[int, int], int]

# Скільки мс команда людини (позначка спроби, approve моделі) чекає lock лінії. Дослідження тримає його весь час
# навчання, тож без межі запит упирався б у `command_timeout` пулу API (10 с) — збій 500 замість зрозумілої відмови.
LINE_LOCK_TIMEOUT_MS: int = 5_000
_LOCK_NOT_AVAILABLE = "55P03"

# Ключ відбитка даних і середовища в `experiment_trials.metrics` (рішення 0074).
FINGERPRINT_KEY = "fingerprint"


class SplitLeakError(ValueError):
    """Рядок тесту, embargo або hold-out потрапив туди, де його не має бути."""


class HoldoutLimitError(ValueError):
    """Третє відкриття того самого відрізка. Такий самий сенс має IntegrityError БД."""


class HoldoutNotNewerError(ValueError):
    """Hold-out експерименту вже відпущений зсувом: на лінії запечатано новіше вікно."""


class ResearchLineBusy(RuntimeError):
    """Lock лінії зайнятий довше за `LINE_LOCK_TIMEOUT_MS`: на лінії йде дослідження. Нічого не записано."""

    def __init__(self, research_line: str) -> None:
        super().__init__(f"лінія {research_line} зайнята дослідженням, повторіть пізніше")
        self.research_line = research_line


class SplitPurpose:
    """Призначення вибірки. Hold-out виключений з кожного."""

    TRAIN = "train"
    TEST = "test"
    OPTUNA = "optuna"
    CALIBRATION = "calibration"
    THRESHOLDS = "thresholds"
    PRIMARY_STRATEGY = "primary_strategy"


_FOLD_PURPOSES = frozenset({SplitPurpose.TRAIN, SplitPurpose.TEST})
_OOS_PURPOSES = frozenset(
    {
        SplitPurpose.OPTUNA,
        SplitPurpose.CALIBRATION,
        SplitPurpose.THRESHOLDS,
        SplitPurpose.PRIMARY_STRATEGY,
    }
)
_PURPOSES = _FOLD_PURPOSES | _OOS_PURPOSES


class SampleRow(FrozenModel):
    """Рядок рішення. `time_ms` — open свічки входу, `index` — позиція в ряді свого символу."""

    symbol: str
    time_ms: int
    index: int

    @model_validator(mode="after")
    def _row(self) -> SampleRow:
        if not _SYMBOL.fullmatch(self.symbol):
            raise ValueError("символ не канонічний")
        if self.time_ms < 0 or self.index < 0:
            raise ValueError("час і індекс рядка невід'ємні")
        return self


class Fold(FrozenModel):
    """Один крок walk-forward. Train — `[train_start, embargo_start)`, тест — `[test_start, test_end)`."""

    index: int
    train_start_ms: int
    embargo_start_ms: int
    test_start_ms: int
    test_end_ms: int
    extended: bool
    n_trading_trades: int
    below_min_trades: bool


class ResearchSplit(FrozenModel):
    """Розбивка однієї історії. Фолди не заходять у hold-out і не дочитують його цінами виходу."""

    data_from_ms: int
    data_to_ms: int
    holdout_from_ms: int
    holdout_to_ms: int
    holdout_fraction: Decimal
    horizon_bars: int
    embargo_bars: int
    bar_ms: int
    min_train_ms: int
    test_segment_ms: int
    test_segment_extended_ms: int
    min_trades_per_fold: int
    decision_end_ms: int
    unused_from_ms: int
    folds: tuple[Fold, ...]

    @model_validator(mode="after")
    def _geometry(self) -> ResearchSplit:
        problem = _split_problem(self)
        if problem is not None:
            raise ValueError(problem)
        return self


class LabelStats(FrozenModel):
    """Частка fallback SL і рядків, де обидва боки дійшли до TP. Нулі теж записуються."""

    n_labels: int
    n_last_stop: int
    n_both_reached_tp: int

    @model_validator(mode="after")
    def _counts(self) -> LabelStats:
        if self.n_labels < 0 or self.n_last_stop < 0 or self.n_both_reached_tp < 0:
            raise ValueError("лічильник міток від'ємний")
        if self.n_last_stop > self.n_labels or self.n_both_reached_tp > self.n_labels:
            raise ValueError("частка міток більша за кількість")
        return self

    @property
    def last_stop_share(self) -> Decimal | None:
        if self.n_labels == 0:
            return None
        return Decimal(self.n_last_stop) / Decimal(self.n_labels)

    @property
    def both_reached_tp_share(self) -> Decimal | None:
        if self.n_labels == 0:
            return None
        return Decimal(self.n_both_reached_tp) / Decimal(self.n_labels)


class MetaFoldRuns(FrozenModel):
    """Прогони торгового символу, з якими G1 порівнює фільтр `meta` (рішення 0017).

    `unfiltered` — усі сигнали правила у вікні тесту; `scored_unfiltered` — лише ті, які модель оцінила,
    без порогу; `stress` — сигнали фільтра з подвоєними витратами. Усе — звіти `run_backtest` з угодами:
    G1 рахує суми з них, а не з чисел, які хтось поклав у `params`.
    """

    unfiltered: BacktestReport
    scored_unfiltered: BacktestReport
    stress: BacktestReport


class DirectFoldRuns(FrozenModel):
    """Стрес прямого прогнозу торгового символу (T2.13): ті самі сигнали з подвоєними витратами.

    G1 бере його з журналу, а не від викликача, — так само, як стрес `meta` (рішення 0017).
    """

    stress: BacktestReport


class FoldRecord(FrozenModel):
    """Прогони одного фолду. Кожен символ експерименту — рівно один `run_backtest`.

    `meta` — лише для експерименту `label_type=meta`: правило без фільтра і стрес того самого фолду.
    `direct` — лише для експерименту `label_type=direct`: стрес сигналів того самого фолду.
    `quality` — AUC і різниця ймовірностей моделі фолду на OOS (рішення 0066); `None` — правило без моделі.
    Лише для людини: G1 і вибір спроб його не читають.
    """

    reports: tuple[BacktestReport, ...]
    train_labels: LabelStats
    test_labels: LabelStats
    meta: MetaFoldRuns | None = None
    direct: DirectFoldRuns | None = None
    quality: FoldQuality | None = None


class RecordedTrial(FrozenModel):
    """Спроба, вже дописана в журнал. `line_trial_no` рахує всю лінію, не лише цей експеримент."""

    experiment_id: str
    trial_id: int
    trial_no: int
    line_trial_no: int


class RecordedOpening(FrozenModel):
    """Одне відкриття hold-out. `opening_no` — 1 або 2."""

    opening_id: int
    opening_no: int


def holdout_bounds(
    data_from_ms: int,
    data_to_ms: int,
    *,
    fraction: Decimal = DEFAULT_HOLDOUT_FRACTION,
    bar_ms: int = HOUR_MS,
) -> tuple[int, int]:
    """Останні `fraction` історії, вирівняні вниз за свічкою ТФ, тож відрізок не коротший за частку.

    Частка — лише `Decimal` з діапазону 15–20%. Межі — `[from, to)`, кратні `bar_ms` (1h або 4h).
    """
    _bar_ms(bar_ms)
    start = _millis("data_from_ms", data_from_ms)
    end = _millis("data_to_ms", data_to_ms)
    if end <= start:
        raise ValueError("історія порожня")
    if start % bar_ms != 0 or end % bar_ms != 0:
        raise ValueError("межі історії не вирівняні за свічкою таймфрейму")
    _fraction(fraction)
    span = end - start
    length = int((Decimal(span) * fraction).to_integral_value(rounding=ROUND_CEILING))
    holdout_from = end - length
    holdout_from -= (holdout_from - start) % bar_ms
    if holdout_from <= start:
        raise ValueError("hold-out поглинув усю історію")
    return holdout_from, end


def build_split(
    *,
    data_from_ms: int,
    data_to_ms: int,
    horizon_bars: int,
    count_trades: TradeCount,
    embargo_bars: int | None = None,
    holdout_fraction: Decimal = DEFAULT_HOLDOUT_FRACTION,
    min_train_ms: int = MIN_TRAIN_MS,
    test_segment_ms: int = TEST_SEGMENT_MS,
    test_segment_extended_ms: int = TEST_SEGMENT_EXTENDED_MS,
    min_trades_per_fold: int = MIN_TRADES_PER_FOLD,
    bar_ms: int = HOUR_MS,
) -> ResearchSplit:
    """Розбивка з розширюваним вікном. `count_trades(start, end)` — угоди торгового символу на `[start, end)`.

    Рахунок має бути з бектесту, що стартує на `start` з порожнім рахунком: зріз довшого прогону
    бачить ліміти, нараховані до вікна. Сигнали — лише всередині вікна; свічки після `end` — шлях,
    і цей шлях не заходить у hold-out (запас `horizon_bars` вже відрізаний).
    `bar_ms` — свічка таймфрейму рішень (1h або 4h, рішення 0025): горизонт і embargo — у свічках цього ТФ.
    """
    _bar_ms(bar_ms)
    embargo = horizon_bars if embargo_bars is None else embargo_bars
    _bars("horizon_bars", horizon_bars)
    _bars("embargo_bars", embargo)
    if embargo < horizon_bars:
        raise ValueError("embargo коротший за horizon_bars")
    _duration("min_train_ms", min_train_ms)
    _duration("test_segment_ms", test_segment_ms)
    _duration("test_segment_extended_ms", test_segment_extended_ms)
    if test_segment_extended_ms <= test_segment_ms:
        raise ValueError("подовжений відрізок не довший за базовий")
    if type(min_trades_per_fold) is not int or min_trades_per_fold < 1:
        raise ValueError("min_trades_per_fold має бути ціле ≥ 1")
    if min_train_ms % bar_ms or test_segment_ms % bar_ms or test_segment_extended_ms % bar_ms:
        raise ValueError("тривалості розбивки мають бути кратні свічці таймфрейму")
    if min_train_ms <= embargo * bar_ms:
        raise ValueError("мінімальне навчання має бути довше за embargo")
    holdout_from, holdout_to = holdout_bounds(data_from_ms, data_to_ms, fraction=holdout_fraction, bar_ms=bar_ms)
    decision_end = holdout_from - horizon_bars * bar_ms
    first = data_from_ms + min_train_ms
    if first + test_segment_ms > decision_end:
        raise ValueError("історія не вміщує навчання, тестовий відрізок, запас шляху і hold-out")
    folds = _folds(
        data_from=data_from_ms,
        first=first,
        decision_end=decision_end,
        embargo_bars=embargo,
        test_segment_ms=test_segment_ms,
        test_segment_extended_ms=test_segment_extended_ms,
        min_trades_per_fold=min_trades_per_fold,
        count_trades=count_trades,
        bar_ms=bar_ms,
    )
    return ResearchSplit(
        data_from_ms=data_from_ms,
        data_to_ms=holdout_to,
        holdout_from_ms=holdout_from,
        holdout_to_ms=holdout_to,
        holdout_fraction=holdout_fraction,
        horizon_bars=horizon_bars,
        embargo_bars=embargo,
        bar_ms=bar_ms,
        min_train_ms=min_train_ms,
        test_segment_ms=test_segment_ms,
        test_segment_extended_ms=test_segment_extended_ms,
        min_trades_per_fold=min_trades_per_fold,
        decision_end_ms=decision_end,
        unused_from_ms=folds[-1].test_end_ms,
        folds=tuple(folds),
    )


def train_coverage_ms(split: ResearchSplit, fold_index: int) -> tuple[int, int]:
    """Межі `compute_features(coverage_*)`: лише train, без embargo, тесту і hold-out."""
    fold = _fold(split, fold_index)
    return fold.train_start_ms, fold.embargo_start_ms


def require_train_coverage(split: ResearchSplit, fold_index: int, start_ms: int, end_ms: int) -> None:
    """Відмовити, якщо вікно покриття захоплює embargo, тест або hold-out.

    Інакше дірка в майбутньому прибирає колонку, і склад фіч залежить від даних після train.
    """
    lo, hi = train_coverage_ms(split, fold_index)
    if type(start_ms) is not int or type(end_ms) is not int or start_ms >= end_ms:
        raise ValueError("межі покриття мають бути int і start < end")
    if start_ms < lo or end_ms > hi:
        raise SplitLeakError("покриття фіч виходить за train фолду")


class OrderFlowNotCovered(ValueError):
    """Потік ордерів не покриває train якогось фолду або викидає забагато рядків (рішення 0060, розділ 4)."""


@dataclass(frozen=True, slots=True)
class OrderFlowFoldRows:
    """Рядки рішень символу у фолді (кожна свічка ТФ), які дають свічки, і скільки з них викидає потік ордерів.

    OOS — тестове вікно фолду. Міток підрахунок не бачить: у навчання піде не більше рядків (ще потрібні мітка й ATR).
    """

    symbol: str
    fold_index: int
    train_rows: int
    train_dropped: int
    oos_rows: int
    oos_dropped: int


@dataclass(frozen=True, slots=True)
class OrderFlowCoverage:
    """Скільки рядків стадія `order_flow` втрачає через прогалини. `gap_hours` — години прогалин символу від
    `ORDER_FLOW_GAP_HOURS_FROM_MS` до hold-out. `row_mask_sha256` — які саме рядки сітки рішень символу дають свічки
    і які викидає потік ордерів: ті самі кількості на інших годинах — інша маска (етапи 1 і 2, T2.28)."""

    rows: tuple[OrderFlowFoldRows, ...]
    gap_hours: Mapping[str, int]
    row_mask_sha256: Mapping[str, str]

    def payload(self) -> dict[str, Any]:
        """Для `experiments.params[ORDER_FLOW_COVERAGE_KEY]`: межі прогону, самі втрати й маска рядків."""
        return {
            "max_train_loss": str(ORDER_FLOW_MAX_TRAIN_LOSS),
            "max_gap_hours": ORDER_FLOW_MAX_GAP_HOURS,
            "gap_hours_from_ms": ORDER_FLOW_GAP_HOURS_FROM_MS,
            "gap_hours": dict(self.gap_hours),
            "rows": [asdict(row) for row in self.rows],
            "row_mask_sha256": dict(self.row_mask_sha256),
        }


def order_flow_coverage_changes(recorded: object, current: OrderFlowCoverage) -> tuple[str, ...]:
    """Чим запис покриття в журналі відрізняється від цього прогону (порожньо — нічим). Запису немає — теж відмінність.

    Етап 2 і продовження пошуку мають рахуватись на тих самих рядках, що етап 1 (рішення 0060, розділ 4): прогалини чи
    свічки, змінені між прогонами, міняють набір рядків, хоч фолди й ті самі.
    """
    if not isinstance(recorded, Mapping):
        return ("запису про рядки немає",)
    payload = current.payload()
    changed = sorted(key for key in payload.keys() | recorded.keys() if recorded.get(key) != payload.get(key))
    masks = recorded.get("row_mask_sha256")
    if isinstance(masks, Mapping):
        symbols = sorted(
            symbol
            for symbol in masks.keys() | current.row_mask_sha256.keys()
            if masks.get(symbol) != current.row_mask_sha256.get(symbol)
        )
        if symbols:
            changed.append("символи " + ", ".join(symbols))
    return tuple(changed)


def measure_order_flow_coverage(series: Mapping[str, SymbolData], split: ResearchSplit) -> OrderFlowCoverage:
    """Порахувати втрати за символом і фолдом. Hold-out не читається: години й рядки — лише до `holdout_from_ms`."""
    gaps_from = min(max(ORDER_FLOW_GAP_HOURS_FROM_MS, split.data_from_ms), split.holdout_from_ms)
    rows: list[OrderFlowFoldRows] = []
    gap_hours: dict[str, int] = {}
    masks: dict[str, str] = {}
    for symbol, data in series.items():
        times = np.arange(split.folds[0].train_start_ms, split.folds[-1].test_end_ms, split.bar_ms, dtype=np.int64)
        by_candles, dropped = order_flow_row_loss(data, times.tolist())
        masks[symbol] = _row_mask_sha256(times, by_candles, dropped)
        for fold in split.folds:
            start, end = train_coverage_ms(split, fold.index)
            train = (times >= start) & (times < end)
            oos = (times >= fold.test_start_ms) & (times < fold.test_end_ms)
            rows.append(
                OrderFlowFoldRows(
                    symbol=symbol,
                    fold_index=fold.index,
                    train_rows=int(np.count_nonzero(by_candles & train)),
                    train_dropped=int(np.count_nonzero(dropped & train)),
                    oos_rows=int(np.count_nonzero(by_candles & oos)),
                    oos_dropped=int(np.count_nonzero(dropped & oos)),
                )
            )
        gap_hours[symbol] = order_flow_gap_hours(data, start_ms=gaps_from, end_ms=split.holdout_from_ms)
    return OrderFlowCoverage(rows=tuple(rows), gap_hours=gap_hours, row_mask_sha256=masks)


def _row_mask_sha256(times: NDArray[np.int64], by_candles: NDArray[np.bool_], dropped: NDArray[np.bool_]) -> str:
    """Час кожного рядка сітки, чи дають його свічки і чи викидає потік ордерів. Порядок байтів сталий."""
    digest = hashlib.sha256(times.astype("<i8").tobytes())
    digest.update(by_candles.astype(np.uint8).tobytes())
    digest.update(dropped.astype(np.uint8).tobytes())
    return digest.hexdigest()


def order_flow_coverage_problems(coverage: OrderFlowCoverage) -> tuple[str, ...]:
    """Які межі втрат перевищено (порожньо — жодної). Рівно на межі — ще прогін. Для символу — перший такий фолд."""
    problems: list[str] = []
    named: set[str] = set()
    for row in coverage.rows:
        if row.symbol in named:
            continue
        where = f"{row.symbol}, фолд {row.fold_index}"
        if row.train_rows == 0:
            problems.append(f"{where}: у train немає жодного рядка з повним вікном свічок")
        elif Decimal(row.train_dropped) > ORDER_FLOW_MAX_TRAIN_LOSS * row.train_rows:
            problems.append(
                f"{where}: прогалини викидають {row.train_dropped} з {row.train_rows} рядків train, "
                f"а межа {ORDER_FLOW_MAX_TRAIN_LOSS:.0%}"
            )
        else:
            continue
        named.add(row.symbol)
    for symbol, hours in coverage.gap_hours.items():
        if hours > ORDER_FLOW_MAX_GAP_HOURS:
            problems.append(f"{symbol}: {hours} год прогалин з 2022 року, а межа {ORDER_FLOW_MAX_GAP_HOURS}")
    return tuple(problems)


def require_order_flow_features(
    feature_data: Mapping[str, SymbolData] | None,
    symbols: Sequence[str],
    split: ResearchSplit,
) -> OrderFlowCoverage:
    """Стадія `order_flow` мусить вчити кожен фолд з фічами потоку ордерів. Інакше — відмова до запису.

    Колонки, що поступаються потоку ордерів, мають бути обрані (`OrderFlowColumnsNotChosen`), а ряд `order_flow` —
    покривати train кожного фолду в кожному символі (`OrderFlowNotCovered`) тим самим правилом, яким навчання вмикає
    джерело (`sources_covering` на `train_coverage_ms`). Години без рядка в train вимикають джерело на весь фолд:
    без цієї перевірки спроба стадії `order_flow` тихо повторила б спробу без нових фіч і лише збільшила б N.

    Відкриті прогалини, рядок години яких є, викидають рядки (`order_flow_row_loss`), і втрати обмежено:
    `ORDER_FLOW_MAX_TRAIN_LOSS` рядків train символу у фолді і `ORDER_FLOW_MAX_GAP_HOURS` годин з 2022 року. Повертає
    підрахунок: він іде в `experiments.params` і звіт.
    """
    feature_columns(frozenset({SOURCE_ORDER_FLOW}))
    if feature_data is None or not symbols or any(symbol not in feature_data for symbol in symbols):
        raise OrderFlowNotCovered("стадія order_flow потребує рядів фіч кожного символу (feature_data)")
    series = {symbol: feature_data[symbol] for symbol in symbols}
    for fold in split.folds:
        start, end = train_coverage_ms(split, fold.index)
        if SOURCE_ORDER_FLOW not in sources_covering(series, start_ms=start, end_ms=end):
            raise OrderFlowNotCovered(
                f"потік ордерів не покриває train фолду {fold.index} у всіх символах (немає рядків годин або в них "
                "RPI-угоди): фічі потоку ордерів у цьому фолді не ввімкнулись би"
            )
    coverage = measure_order_flow_coverage(series, split)
    problems = order_flow_coverage_problems(coverage)
    if problems:
        raise OrderFlowNotCovered("прогалини потоку ордерів понад межі рішення 0060: " + "; ".join(problems))
    return coverage


def label_overlaps_test(row: SampleRow, split: ResearchSplit, fold_index: int) -> bool:
    """Мітка дивиться на `[time, time + horizon]` включно з open виходу і перетинає тест."""
    _aligned(row, split)
    fold = _fold(split, fold_index)
    label_end = row.time_ms + split.horizon_bars * split.bar_ms
    return row.time_ms < fold.test_end_ms and label_end >= fold.test_start_ms


def is_holdout_row(row: SampleRow, split: ResearchSplit) -> bool:
    """Рядок лежить у `[holdout_from, holdout_to)`."""
    _aligned(row, split)
    return split.holdout_from_ms <= row.time_ms < split.holdout_to_ms


def is_train_row(row: SampleRow, split: ResearchSplit, fold_index: int) -> bool:
    """Train цього фолду: до embargo, мітка не перетинає тест, не hold-out."""
    _aligned(row, split)
    fold = _fold(split, fold_index)
    if is_holdout_row(row, split):
        return False
    if row.time_ms < fold.train_start_ms or row.time_ms >= fold.embargo_start_ms:
        return False
    if label_overlaps_test(row, split, fold_index):
        raise SplitLeakError("embargo не покриває горизонт мітки")
    return True


def is_test_row(row: SampleRow, split: ResearchSplit, fold_index: int) -> bool:
    """Рішення всередині тесту фолду. Hold-out сюди не входить."""
    _aligned(row, split)
    fold = _fold(split, fold_index)
    if is_holdout_row(row, split):
        return False
    return fold.test_start_ms <= row.time_ms < fold.test_end_ms


def rows_for(
    rows: Sequence[SampleRow],
    split: ResearchSplit,
    purpose: str,
    *,
    fold_index: int | None = None,
) -> tuple[SampleRow, ...]:
    """Рядки, які це призначення має право бачити. Hold-out у результаті — помилка інваріанта.

    `train` і `test` — один фолд. Optuna, калібрування, пороги і первинна стратегія — out-of-sample
    рядки всіх фолдів walk-forward, без train і без hold-out. Навчання всередині Optuna бере `train`.
    """
    if purpose not in _PURPOSES:
        raise ValueError("невідоме призначення вибірки")
    if purpose in _FOLD_PURPOSES:
        if type(fold_index) is not int:
            raise ValueError("фолд потрібен для train і test")
        keep = is_train_row if purpose == SplitPurpose.TRAIN else is_test_row
        chosen = [row for row in rows if keep(row, split, fold_index)]
    else:
        if fold_index is not None:
            raise ValueError("оцінка всіх фолдів не приймає fold_index")
        chosen = [row for row in rows if _in_any_test(row, split)]
    if any(_touches_holdout(row, split) for row in chosen):
        raise SplitLeakError("hold-out потрапив у вибірку")
    return tuple(chosen)


def reject_holdout(rows: Sequence[SampleRow], split: ResearchSplit, *, purpose: str) -> None:
    """Зупинитись, якщо набір містить hold-out або мітку, яка читає його ціни.

    Сюди входить запас шляху перед hold-out і будь-який рядок після його початку.
    Optuna, калібрування, вибір порогів і параметрів правила викликають це на кожному наборі,
    навіть якщо індекси прийшли не з `rows_for`.
    """
    if purpose not in _PURPOSES:
        raise ValueError("невідоме призначення вибірки")
    for row in rows:
        if _touches_holdout(row, split):
            raise SplitLeakError(f"{purpose}: індекс {row.index} символу {row.symbol} заходить у hold-out")


def guard_sample_weights(rows: Sequence[SampleRow], split: ResearchSplit, fold_index: int) -> tuple[SampleRow, ...]:
    """Ваги унікальності лише на train. Тест або hold-out у наборі — помилка, не тихе відсікання.

    Викликати після з'єднання з фічами: рядки, що відпали через дірку, інакше занижують вагу сусідів.
    """
    for row in rows:
        if not is_train_row(row, split, fold_index):
            raise SplitLeakError("sample_weights лише на train фолду")
    return tuple(rows)


def label_diagnostics(samples: Sequence[MetaSample | DirectSample]) -> LabelStats:
    """Скільки міток пішло зі SL за last і скільки мали обидва TP.

    Для прямої мітки `LAST` рахується, якщо хоч одна нога взяла last: журнал має бачити fallback.
    Meta-мітка `both_reached_tp` не має — це властивість пари.
    """
    last = 0
    both = 0
    for sample in samples:
        if _stop_source(sample) is StopPriceSource.LAST:
            last += 1
        if _both_reached(sample):
            both += 1
    return LabelStats(n_labels=len(samples), n_last_stop=last, n_both_reached_tp=both)


def target_payload(target: TargetParams) -> dict[str, Any]:
    """Таргет у журналі експерименту: множники рядками Decimal, горизонт — int. Той самий формат у `model_metadata`."""
    if type(target) is not TargetParams:
        raise ValueError("params має бути TargetParams")
    return {
        "tp_atr_mult": format(target.tp_atr_mult, "f"),
        "sl_atr_mult": format(target.sl_atr_mult, "f"),
        "horizon_bars": target.horizon_bars,
    }


def costs_payload(costs: CostModel) -> dict[str, Any]:
    """Модель витрат у журналі: кожне поле `CostModel` рядком Decimal або `null`.

    Той самий формат у `model_metadata.cost_model`.
    """
    if type(costs) is not CostModel:
        raise ValueError("costs має бути CostModel")
    payload: dict[str, Any] = {}
    for key, value in costs.model_dump().items():
        if value is None:
            payload[key] = None
        elif type(value) is Decimal:
            payload[key] = format(value, "f")
        else:
            raise ValueError("модель витрат містить не Decimal")
    return payload


def costs_from_payload(payload: object) -> CostModel:
    """Розібрати `params.costs`, записані `costs_payload`. Бракує ключа, зайвий ключ чи не рядок Decimal — `ValueError`.

    `null` допустимий лише там, де його приймає `CostModel` (SL — 2× входу).
    """
    if not isinstance(payload, Mapping) or set(payload) != set(CostModel.model_fields):
        raise ValueError("витрат у журналі немає, або вони неповні чи із зайвими ключами")
    values = {key: None if value is None else _stored_decimal(key, value) for key, value in payload.items()}
    try:
        return CostModel.model_validate(values)
    except ValidationError as exc:
        fields = ", ".join(sorted({str(item["loc"][0]) for item in exc.errors() if item["loc"]}))
        raise ValueError(f"витрати в журналі не проходять перевірку: {fields}") from exc


def cheaper_costs(costs: CostModel) -> tuple[str, ...]:
    """Ставки, нижчі за базову модель `CostModel()` (рівна — не дешевша). Порожньо — витрати придатні для допуску.

    SL порівнюється за ефективним значенням: `null` означає 2× входу. Одна перевірка для відкриття hold-out
    (`statistics.open_holdout_after_gate`, рішення 0067) і для допуску (`artifacts.record_holdout_admission`).
    """
    base = CostModel()
    floors = (
        ("taker_fee_rate", costs.taker_fee_rate, base.taker_fee_rate),
        ("maker_fee_rate", costs.maker_fee_rate, base.maker_fee_rate),
        ("slippage_entry_bps", costs.slippage_entry_bps, base.slippage_entry_bps),
        ("slippage_entry_atr", costs.slippage_entry_atr, base.slippage_entry_atr),
        ("slippage_sl_bps", costs.stop_slippage_bps, base.stop_slippage_bps),
        ("slippage_sl_atr", costs.stop_slippage_atr, base.stop_slippage_atr),
        ("slippage_tp_bps", costs.slippage_tp_bps, base.slippage_tp_bps),
        ("slippage_tp_atr", costs.slippage_tp_atr, base.slippage_tp_atr),
    )
    return tuple(name for name, value, floor in floors if value < floor)


@dataclass(frozen=True, slots=True)
class BacktestSettings:
    """Налаштування бектесту експерименту: ліміти Risk Engine, стартовий капітал і ставка маржі (T2.18)."""

    limits: RiskLimits
    initial_equity: Decimal
    maintenance_margin_rate: Decimal


_BACKTEST_KEYS = frozenset({"semantics", "limits", "initial_equity", "maintenance_margin_rate"})


def backtest_payload(
    *, limits: RiskLimits, initial_equity: Decimal, maintenance_margin_rate: Decimal
) -> dict[str, Any]:
    """Налаштування бектесту в журналі експерименту (`params.backtest`, T2.18).

    Кожне поле `RiskLimits` — рядком Decimal, int або `null`; капітал і маржа — рядками Decimal. Допуск hold-out
    читає їх звідси (`backtest_from_payload`) і проганяє бектест запечатаного вікна рівно з ними, а не з
    налаштувань викликача.

    `semantics` — версія семантики бектесту, що порахував спроби експерименту (`BACKTEST_SEMANTICS`, рішення 0056):
    G1, допуск, продовження Optuna й ітерація 2 не змішують спроб двох семантик.
    """
    if type(limits) is not RiskLimits:
        raise ValueError("limits має бути RiskLimits")
    require_decimal("initial_equity", initial_equity, positive=True)
    require_decimal("maintenance_margin_rate", maintenance_margin_rate, positive=True)
    stored: dict[str, Any] = {}
    for key, value in limits.model_dump().items():
        if value is None or (type(value) is int):
            stored[key] = value
        elif type(value) is Decimal:
            stored[key] = format(value, "f")
        else:
            raise ValueError("ліміти містять не Decimal і не int")
    return {
        "semantics": BACKTEST_SEMANTICS,
        "limits": stored,
        "initial_equity": format(initial_equity, "f"),
        "maintenance_margin_rate": format(maintenance_margin_rate, "f"),
    }


def is_current_backtest(payload: object) -> bool:
    """`params.backtest` експерименту записаний поточною семантикою бектесту (`BACKTEST_SEMANTICS`).

    Журнал до T2.23 ключа `semantics` не має: його бектест входив на свічці виходу за `open` (рішення 0056).
    """
    if not isinstance(payload, Mapping):
        return False
    semantics = payload.get("semantics")
    return type(semantics) is int and semantics == BACKTEST_SEMANTICS


def backtest_from_payload(payload: object) -> BacktestSettings:
    """Розібрати `params.backtest`. Бракує ключа, зайвий ключ, float чи інший тип поля — `ValueError`.

    Інша семантика бектесту (зокрема журнал до T2.23 без `semantics`) — теж `ValueError`: такий експеримент
    порахований бектестом, що входив на свічці виходу за `open` (рішення 0056).
    """
    if isinstance(payload, Mapping) and not is_current_backtest(payload):
        raise ValueError(
            f"бектест у журналі іншої семантики ({payload.get('semantics')!r}, потрібна {BACKTEST_SEMANTICS};"
            " рішення 0056)"
        )
    if not isinstance(payload, Mapping) or set(payload) != _BACKTEST_KEYS:
        raise ValueError("налаштування бектесту в журналі неповні або з зайвими ключами")
    stored = payload["limits"]
    fields = RiskLimits.model_fields
    if not isinstance(stored, Mapping) or set(stored) != set(fields):
        raise ValueError("ліміти бектесту в журналі неповні або з зайвими ключами")
    values: dict[str, Any] = {}
    for key, value in stored.items():
        if value is None:
            values[key] = None
        elif type(value) is int:
            values[key] = value
        elif type(value) is str:
            values[key] = _stored_decimal(key, value)
        else:
            raise ValueError(f"ліміт {key} у журналі — не рядок Decimal, не int і не null")
    try:
        limits = RiskLimits.model_validate(values)
    except ValidationError as exc:
        raise ValueError(f"ліміти бектесту в журналі не проходять перевірку: {exc}") from exc
    equity = _stored_decimal("initial_equity", payload["initial_equity"])
    margin = _stored_decimal("maintenance_margin_rate", payload["maintenance_margin_rate"])
    if equity <= 0 or margin <= 0:
        raise ValueError("капітал і ставка маржі в журналі мають бути > 0")
    return BacktestSettings(limits=limits, initial_equity=equity, maintenance_margin_rate=margin)


def live_limit_problem(settings: BacktestSettings) -> str | None:
    """Чому з цими налаштуваннями бектесту допуск hold-out відмовить; `None` — ліміти live за замовчуванням.

    Суворіші ліміти теж відмова: менший ризик на угоду чи раніший HALT штучно зменшують просадку hold-out. Два поля,
    які ТЗ лишає задавати (`min_equity_usd`, `max_notional_per_symbol_usd`), не мають обмежувати торгівлю раніше за
    ліміт просадки й розмір угоди. Одна перевірка для відкриття hold-out і для допуску (рішення 0067).
    """
    limits = settings.limits
    defaults = RiskLimits(
        min_equity_usd=limits.min_equity_usd, max_notional_per_symbol_usd=limits.max_notional_per_symbol_usd
    )
    changed = sorted(key for key in RiskLimits.model_fields if getattr(limits, key) != getattr(defaults, key))
    if changed:
        return f"ліміти бектесту допуску не ті, що в live за замовчуванням: {', '.join(changed)}"
    if limits.max_notional_per_symbol_usd < settings.initial_equity * limits.max_leverage:
        return "max_notional_per_symbol_usd обмежує розмір угод допуску (менший за капітал × плече)"
    if limits.min_equity_usd > settings.initial_equity * (1 - HOLDOUT_MAX_DRAWDOWN_PCT):
        return "min_equity_usd зупиняє торгівлю допуску раніше за ліміт просадки"
    return None


def early_stopping_problem(params: Mapping[str, Any]) -> str | None:
    """Чому рецепт спроби не можна перенавчити на всіх даних через ранню зупинку; `None` — можна (рішення 0074).

    Спроба без `best_iteration` вчилась журнальним рецептом: число дерев одне. Із ним кожен фолд має взяти рівно
    `lgbm.n_estimators` дерев: інакше число дерев моделі допуску не бачив жоден фолд G1. Порожній список, інший тип
    чи рецепт без `n_estimators` — зіпсований запис і теж відмова. Одна перевірка для відкриття hold-out
    (`statistics.open_holdout_after_gate`) і для допуску (`artifacts._recipe_matches_trial`).
    """
    best = params.get("best_iteration")
    if best is None:
        return None
    lgbm = params.get("lgbm")
    trees = lgbm.get("n_estimators") if isinstance(lgbm, Mapping) else None
    if type(trees) is not int:
        return "рецепт з ранньою зупинкою без n_estimators: запис спроби зіпсований"
    if not isinstance(best, list) or not best or any(type(item) is not int for item in best):
        return "рецепт з ранньою зупинкою: best_iteration спроби зіпсований"
    if any(item != trees for item in best):
        return "рецепт з ранньою зупинкою: фолди вчились різним числом дерев, не n_estimators (рішення 0074)"
    return None


def _stored_decimal(name: str, value: object) -> Decimal:
    if type(value) is not str:
        raise ValueError(f"{name} у журналі має бути рядком Decimal")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"{name} у журналі — не Decimal") from exc
    if not parsed.is_finite():
        raise ValueError(f"{name} у журналі — не скінченне число")
    return parsed


def validation_payload(split: ResearchSplit) -> dict[str, Any]:
    """Геометрія розбивки, яку експеримент зберігає і з якою звіряється кожна спроба."""
    return {
        "data_from_ms": split.data_from_ms,
        "data_to_ms": split.data_to_ms,
        "holdout_from_ms": split.holdout_from_ms,
        "holdout_to_ms": split.holdout_to_ms,
        "holdout_fraction": format(split.holdout_fraction, "f"),
        "horizon_bars": split.horizon_bars,
        "embargo_bars": split.embargo_bars,
        "bar_ms": split.bar_ms,
        "min_train_ms": split.min_train_ms,
        "test_segment_ms": split.test_segment_ms,
        "test_segment_extended_ms": split.test_segment_extended_ms,
        "min_trades_per_fold": split.min_trades_per_fold,
        "decision_end_ms": split.decision_end_ms,
        "unused_from_ms": split.unused_from_ms,
        "folds": [
            {
                "index": fold.index,
                "train_start_ms": fold.train_start_ms,
                "embargo_start_ms": fold.embargo_start_ms,
                "test_start_ms": fold.test_start_ms,
                "test_end_ms": fold.test_end_ms,
                "extended": fold.extended,
                "n_trading_trades": fold.n_trading_trades,
                "below_min_trades": fold.below_min_trades,
            }
            for fold in split.folds
        ],
    }


def split_from_payload(payload: Mapping[str, Any]) -> ResearchSplit:
    """Відновити ту саму розбивку зі збереженого `params.validation`.

    Повторний `build_split` після догрузки свічок дав би інше вікно, і `record_trial` відхилив би
    спробу як витік. Відновлена розбивка має збігтися зі збереженою.
    """
    if not isinstance(payload, Mapping):
        raise SplitLeakError("розбивка експерименту не об'єкт")
    try:
        raw_folds = payload["folds"]
        if type(raw_folds) is not list:
            raise TypeError
        split = ResearchSplit(
            data_from_ms=_payload_int(payload["data_from_ms"]),
            data_to_ms=_payload_int(payload["data_to_ms"]),
            holdout_from_ms=_payload_int(payload["holdout_from_ms"]),
            holdout_to_ms=_payload_int(payload["holdout_to_ms"]),
            holdout_fraction=_payload_fraction(payload["holdout_fraction"]),
            horizon_bars=_payload_int(payload["horizon_bars"]),
            embargo_bars=_payload_int(payload["embargo_bars"]),
            bar_ms=_payload_int(payload["bar_ms"]),
            min_train_ms=_payload_int(payload["min_train_ms"]),
            test_segment_ms=_payload_int(payload["test_segment_ms"]),
            test_segment_extended_ms=_payload_int(payload["test_segment_extended_ms"]),
            min_trades_per_fold=_payload_int(payload["min_trades_per_fold"]),
            decision_end_ms=_payload_int(payload["decision_end_ms"]),
            unused_from_ms=_payload_int(payload["unused_from_ms"]),
            folds=tuple(_fold_from_payload(item) for item in raw_folds),
        )
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise SplitLeakError("розбивка експерименту не читається") from exc
    if validation_payload(split) != dict(payload):
        raise SplitLeakError("розбивка експерименту не збігається зі збереженою")
    return split


def _payload_int(value: object) -> int:
    if type(value) is not int or isinstance(value, bool):
        raise TypeError
    return value


def _payload_fraction(value: object) -> Decimal:
    if type(value) is not str:
        raise TypeError
    number = Decimal(value)
    require_decimal("holdout_fraction", number)
    return number


def _fold_from_payload(value: object) -> Fold:
    if not isinstance(value, Mapping):
        raise TypeError
    extended = value["extended"]
    below = value["below_min_trades"]
    if type(extended) is not bool or type(below) is not bool:
        raise TypeError
    return Fold(
        index=_payload_int(value["index"]),
        train_start_ms=_payload_int(value["train_start_ms"]),
        embargo_start_ms=_payload_int(value["embargo_start_ms"]),
        test_start_ms=_payload_int(value["test_start_ms"]),
        test_end_ms=_payload_int(value["test_end_ms"]),
        extended=extended,
        n_trading_trades=_payload_int(value["n_trading_trades"]),
        below_min_trades=below,
    )


async def create_experiment(
    session: AsyncSession,
    *,
    split: ResearchSplit,
    research_line: str,
    symbols: Sequence[str],
    label_type: str,
    primary_strategy: Mapping[str, Any],
    params: Mapping[str, Any],
    seed: int,
) -> str:
    """Новий експеримент лінії. `seed` лише зберігається: розбивка від нього не залежить.

    Hold-out — запечатаний на лінії або новіший: початок не раніше за кінець запечатаного.
    Новіший відпускає старий у walk-forward (зсув, ТЗ §5А.10) і нічого не відкриває. Відрізок спільний для всіх ліній
    (`program_sealed_holdout`, рішення 0026): нова лінія бере той самий, а зсув можливий, лише поки в журналі одна
    лінія — інакше walk-forward однієї лінії покрив би запечатаний рік іншої.
    `n_trials_line`, DSR і PBO лишаються порожніми, доки `statistics.open_holdout_after_gate` не відкриє hold-out.
    """
    line = _symbols(research_line, symbols)
    if label_type not in LABEL_TYPES:
        raise ValueError("невідомий label_type")
    if type(seed) is not int or seed < 0:
        raise ValueError("seed має бути невід'ємний int")
    if "validation" in params:
        raise ValueError("params.validation займає розбивка")
    await _lock_journal(session)
    await _lock_line(session, line)
    sealed = _sealed_holdout(await _line_windows(session, line), await _openings(session, line))
    window = (split.holdout_from_ms, split.holdout_to_ms)
    if sealed is not None and window != sealed and split.holdout_from_ms < sealed[1]:
        raise SplitLeakError("hold-out лінії вже зафіксований: новий має починатися не раніше за його кінець")
    # Рішення 0026: запечатаний відрізок спільний для всіх ліній — нова лінія не бачить запечатаного року іншої.
    # Інше вікно (і зсув) — лише коли в журналі немає інших ліній; зсув усієї програми — рішення людини.
    program = await program_sealed_holdout(session)
    if program is not None and window != program:
        others = await _other_lines(session, line)
        if others or split.holdout_from_ms < program[1]:
            raise SplitLeakError(
                "запечатаний відрізок спільний для всіх ліній: нова лінія бере той самий hold-out, а зсув при кількох "
                "лініях — лише рішенням людини (рішення 0026)"
            )
    stored = _jsonable(
        {**dict(params), "validation": validation_payload(split)},
        path="params",
    )
    strategy = _jsonable(dict(primary_strategy), path="primary_strategy")
    for _attempt in range(3):
        experiment_id = await _next_experiment_id(session)
        try:
            async with session.begin_nested():
                await session.execute(
                    _experiment_insert(
                        experiment_id=experiment_id,
                        research_line=line,
                        symbols=list(symbols),
                        label_type=label_type,
                        primary_strategy=strategy,
                        params=stored,
                        seed=seed,
                        split=split,
                    )
                )
        except IntegrityError as exc:
            if "pk_experiments" not in str(exc.orig or exc).lower():
                raise
            continue
        else:
            return experiment_id
    raise RuntimeError("не вдалося виділити id експерименту")


async def invalidate_trial(
    session: AsyncSession,
    *,
    trial_id: int,
    audit_id: int,
    reason: str,
) -> int:
    """Позначити спробу недійсною (рішення 0015). Лише людина і назавжди; повертає id позначки.

    Потрібен підтверджений запис `audit_log` з дією `trial.invalidate` і `target` = id спроби (його ж вимагає
    тригер БД). Спроба лишається в журналі і в N для DSR, але не входить у PBO; відкриття
    hold-out називає її в `result.invalidated_trials`. Друга позначка тієї самої спроби — відмова.

    Позначка діє й після відкриття (рішення 0077): модель цієї спроби не отримує допуску, `CANDIDATE` і `APPROVED`, а
    вже допущена не проходить `require_model_for_start`. Lock лінії впорядковує позначку з цими записами. Чекає його
    не довше за `LINE_LOCK_TIMEOUT_MS`; зайнятий — `ResearchLineBusy`, позначки немає.
    """
    if type(trial_id) is not int or type(audit_id) is not int:
        raise ValueError("trial_id і audit_id мають бути int")
    if type(reason) is not str or not reason.strip():
        raise ValueError("потрібна причина позначки")
    trial = await session.get(ExperimentTrial, trial_id)
    if trial is None:
        raise ValueError("спроби немає в журналі")
    experiment = await _experiment(session, trial.experiment_id)
    await _lock_line_bounded(session, experiment.research_line)
    audit = await session.get(AuditLog, audit_id)
    if (
        audit is None
        or not audit.confirmed
        or audit.action != AUDIT_ACTION_TRIAL_INVALIDATE
        or audit.target != str(trial_id)
    ):
        raise ValueError("потрібен підтверджений запис audit_log trial.invalidate для цієї спроби")
    existing = await session.execute(select(TrialInvalidation.id).where(TrialInvalidation.trial_id == trial_id))
    if existing.scalar_one_or_none() is not None:
        raise ValueError("спробу вже позначено недійсною")
    async with session.begin_nested():
        inserted = await session.execute(
            insert(TrialInvalidation)
            .values(trial_id=trial_id, confirmed_audit_id=audit_id, reason=reason, created_at_ms=now_ms())
            .returning(TrialInvalidation.id)
        )
        return int(inserted.scalar_one())


async def sealed_holdout(session: AsyncSession, research_line: str) -> tuple[int, int] | None:
    """Запечатаний hold-out лінії `[from, to)` або `None`, якщо лінія ще не має експериментів.

    Нові експерименти лінії (інший таргет чи таймфрейм, рішення 0025) мають той самий hold-out: інакше
    `create_experiment` відмовить. Тож дослідницький раннер ріже дані по кінцю цього вікна.
    """
    if not _SYMBOL.fullmatch(research_line):
        raise ValueError("символ лінії не канонічний")
    return _sealed_holdout(await _line_windows(session, research_line), await _openings(session, research_line))


async def program_sealed_holdout(session: AsyncSession) -> tuple[int, int] | None:
    """Запечатаний відрізок програми досліджень — спільний для всіх ліній журналу (рішення 0026), або `None`.

    Лінії з різними запечатаними відрізками — `SplitLeakError`: дані однієї лінії зачепили б запечатаний рік іншої
    (фічі рахуються з усіх символів дослідження). Розбирає людина.
    """
    lines = (await session.execute(select(Experiment.research_line).distinct())).scalars().all()
    sealed: set[tuple[int, int]] = set()
    for line in lines:
        window = _sealed_holdout(await _line_windows(session, line), await _openings(session, line))
        if window is not None:
            sealed.add(window)
    if len(sealed) > 1:
        raise SplitLeakError("лінії журналу мають різні запечатані відрізки: розбирає людина (рішення 0026)")
    return next(iter(sealed), None)


async def _other_lines(session: AsyncSession, research_line: str) -> list[str]:
    stmt = select(Experiment.research_line).where(Experiment.research_line != research_line).distinct()
    return list((await session.execute(stmt)).scalars())


async def journal_trial_count(session: AsyncSession) -> int:
    """N для DSR: усі спроби журналу, усіх ліній (рішення 0026). Нічим не зменшується."""
    return int((await session.execute(select(func.count()).select_from(ExperimentTrial))).scalar_one())


async def line_trial_count(session: AsyncSession, research_line: str) -> int:
    """Скільки спроб уже є в лінії (нумерація `line_trial_no`). Жоден зсув hold-out і жоден підхід його не зменшують.

    N для DSR — не це число, а `journal_trial_count` (усі лінії, рішення 0026).
    """
    if not _SYMBOL.fullmatch(research_line):
        raise ValueError("символ лінії не канонічний")
    stmt = (
        select(func.count())
        .select_from(ExperimentTrial)
        .join(Experiment, Experiment.id == ExperimentTrial.experiment_id)
        .where(Experiment.research_line == research_line)
    )
    return int((await session.execute(stmt)).scalar_one())


async def holdout_was_opened(session: AsyncSession, experiment_id: str) -> bool:
    """Чи був уже будь-який перегляд hold-out на лінії — або вікна, що перетинає її, будь-якою лінією — до цієї спроби.

    Зсув сам нічого не відкриває. Але кожна наступна спроба лінії йде після вже зробленого
    перегляду, тож прапорець не обмежений вікном, збереженим у самому експерименті.
    """
    experiment = await _experiment(session, experiment_id)
    condition = HoldoutOpening.research_line == experiment.research_line
    stored = experiment.params.get("validation") if isinstance(experiment.params, dict) else None
    if isinstance(stored, dict):
        # Відрізок спільний для всіх ліній (рішення 0026): перегляд того самого вікна іншою лінією — теж перегляд.
        condition = or_(
            condition,
            and_(
                HoldoutOpening.holdout_from_ms < int(stored["holdout_to_ms"]),
                HoldoutOpening.holdout_to_ms > int(stored["holdout_from_ms"]),
            ),
        )
    stmt = select(func.count()).select_from(HoldoutOpening).where(condition)
    return int((await session.execute(stmt)).scalar_one()) > 0


@dataclass(frozen=True, slots=True)
class TrialResults:
    """Результати фолдів спроби у вигляді, в якому вони лежать у журналі. Спільне для запису й перерахунку (0074)."""

    folds: list[dict[str, Any]]
    oos_results: list[str]
    oos_entry_ms: list[int]
    any_last_stop: bool
    any_both_reached_tp: bool


def trial_results(
    folds: Sequence[FoldRecord],
    *,
    split: ResearchSplit,
    symbols: Sequence[str],
    seed: int,
    research_line: str,
    label_type: str,
) -> TrialResults:
    """Перевірити звіти фолдів і скласти з них JSON журналу. Нічого не пише."""
    if len(folds) > len(split.folds):
        raise ValueError("фолдів більше, ніж у розбивці")
    checked: list[dict[str, Any]] = []
    series: list[str] = []
    entries: list[int] = []
    any_last = False
    any_both = False
    for index, record in enumerate(folds):
        block, fold_r, fold_entries, last, both = _fold_block(
            record,
            split=split,
            fold_index=index,
            symbols=list(symbols),
            seed=seed,
            research_line=research_line,
            label_type=label_type,
        )
        checked.append(_jsonable(block, path=f"metrics.folds[{index}]"))
        series.extend(fold_r)
        entries.extend(fold_entries)
        any_last = any_last or last
        any_both = any_both or both
    return TrialResults(
        folds=checked,
        oos_results=series,
        oos_entry_ms=entries,
        any_last_stop=any_last,
        any_both_reached_tp=any_both,
    )


def trial_params_json(params: Mapping[str, Any]) -> dict[str, Any]:
    """`params` спроби у вигляді журналу: Decimal — рядком, float заборонений."""
    stored: dict[str, Any] = _jsonable(dict(params), path="params")
    return stored


async def record_trial(
    session: AsyncSession,
    *,
    experiment_id: str,
    split: ResearchSplit,
    state: str,
    params: Mapping[str, Any],
    folds: Sequence[FoldRecord] = (),
    fingerprint: Mapping[str, Any] | None = None,
) -> RecordedTrial:
    """Дописати спробу. Невдала і обрізана теж збільшують лічильник лінії.

    `COMPLETE` містить кожен фолд. Інший стан — лише префікс фолдів, без пропусків:
    не можна залишити в журналі тільки вдалі відрізки. `oos_results` — R торгового символу
    в порядку фолдів і часу входу, рядком Decimal; `oos_entry_ms` — час входу кожного з них.
    Hold-out у ряді немає. `fingerprint` — відбиток даних і середовища (`fingerprint.trial_fingerprint`, рішення
    0074); кожен запис спроби в застосунку його передає, без нього причина незбігу перерахунку — «невідомо».
    """
    if state not in TRIAL_STATES:
        raise ValueError("невідомий стан спроби")
    experiment = await _experiment(session, experiment_id)
    await _lock_journal(session)
    await _lock_line(session, experiment.research_line)
    if experiment.params.get("validation") != validation_payload(split):
        raise SplitLeakError("розбивка спроби не збігається з експериментом")
    if state == "COMPLETE" and len(folds) != len(split.folds):
        raise ValueError("COMPLETE записує кожен фолд")
    results = trial_results(
        folds,
        split=split,
        symbols=experiment.symbols,
        seed=experiment.seed,
        research_line=experiment.research_line,
        label_type=experiment.label_type,
    )
    line_no = await line_trial_count(session, experiment.research_line) + 1
    trial_no = await _next_trial_no(session, experiment_id)
    opened = await holdout_was_opened(session, experiment_id)
    stamp = {} if fingerprint is None else {FINGERPRINT_KEY: dict(fingerprint)}
    metrics = _jsonable(
        {
            **stamp,
            "line_trial_no": line_no,
            "holdout_opened": opened,
            "any_last_stop": results.any_last_stop,
            "any_both_reached_tp": results.any_both_reached_tp,
            "folds": results.folds,
        },
        path="metrics",
    )
    trial_params = trial_params_json(params)
    async with session.begin_nested():
        inserted = await session.execute(
            insert(ExperimentTrial)
            .values(
                experiment_id=experiment_id,
                trial_no=trial_no,
                state=state,
                params=trial_params,
                oos_results=results.oos_results,
                oos_entry_ms=results.oos_entry_ms,
                metrics=metrics,
                created_at_ms=now_ms(),
            )
            .returning(ExperimentTrial.id)
        )
        trial_id = int(inserted.scalar_one())
    return RecordedTrial(
        experiment_id=experiment_id,
        trial_id=trial_id,
        trial_no=trial_no,
        line_trial_no=line_no,
    )


async def _open_holdout(
    session: AsyncSession,
    *,
    research_line: str,
    holdout_from_ms: int,
    holdout_to_ms: int,
    experiment_id: str,
    model_version: str,
    result: Mapping[str, Any] | None = None,
) -> RecordedOpening:
    """Записати відкриття hold-out цього експерименту. Друге ще дозволене, третє — `HoldoutLimitError`.

    Вікно має збігатися з hold-out експерименту: інше — `SplitLeakError`, і лінію воно не
    запечатує. Якщо новіший експеримент уже зсунув hold-out, старе вікно — walk-forward,
    і відкрити його не можна (`HoldoutNotNewerError`). Gate G1 тут не перевіряється, тому
    функція приватна: викликає її лише `statistics.open_holdout_after_gate`.
    """
    if not _SYMBOL.fullmatch(research_line):
        raise ValueError("символ лінії не канонічний")
    start = _millis("holdout_from_ms", holdout_from_ms)
    end = _millis("holdout_to_ms", holdout_to_ms)
    if start % HOUR_MS != 0 or end % HOUR_MS != 0 or end <= start:
        raise ValueError("вікно hold-out не вирівняне або порожнє")
    await _lock_journal(session)
    await _lock_line(session, research_line)
    experiment = await _experiment(session, experiment_id)
    if experiment.research_line != research_line:
        raise ValueError("лінія відкриття не збігається з експериментом")
    stored = experiment.params.get("validation")
    if not isinstance(stored, dict):
        raise SplitLeakError("в експерименту немає розбивки")
    if (start, end) != (stored["holdout_from_ms"], stored["holdout_to_ms"]):
        raise SplitLeakError("відкривається лише hold-out цього експерименту")
    existing = await _openings(session, research_line)
    if _sealed_holdout(await _line_windows(session, research_line), existing) != (start, end):
        raise HoldoutNotNewerError("hold-out експерименту вже відпущено зсувом")
    program = await program_sealed_holdout(session)
    if program is not None and (start, end) != program:
        # Рішення 0026: відкривається лише спільний запечатаний відрізок; розбіжні вікна ліній — розбирає людина.
        raise SplitLeakError("відкривається лише запечатаний відрізок програми (рішення 0026)")
    # Ліміт «≤ 2 відкриттів» — на спільний відрізок для всіх ліній разом (рішення 0026, T2.18): відкриття того
    # самого вікна іншими лініями рахуються в номер. Перевірка «не старіше за останнє вікно» — за лінією.
    shared = await _segment_openings(session, start, end, other_than=research_line)
    opening_no = _opening_no([*existing, *shared], start, end)
    payload = None if result is None else _jsonable(dict(result), path="result")
    try:
        async with session.begin_nested():
            inserted = await session.execute(
                insert(HoldoutOpening)
                .values(
                    research_line=research_line,
                    holdout_from_ms=start,
                    holdout_to_ms=end,
                    opening_no=opening_no,
                    experiment_id=experiment_id,
                    model_version=model_version,
                    result=payload,
                    opened_at_ms=now_ms(),
                )
                .returning(HoldoutOpening.id)
            )
            opening_id = int(inserted.scalar_one())
    except IntegrityError as exc:
        if _is_opening_limit(exc):
            raise HoldoutLimitError("ліміт відкриттів цього hold-out вичерпано") from exc
        raise
    return RecordedOpening(opening_id=opening_id, opening_no=opening_no)


def _folds(
    *,
    data_from: int,
    first: int,
    decision_end: int,
    embargo_bars: int,
    test_segment_ms: int,
    test_segment_extended_ms: int,
    min_trades_per_fold: int,
    count_trades: TradeCount,
    bar_ms: int = HOUR_MS,
) -> list[Fold]:
    folds: list[Fold] = []
    cursor = first
    while cursor + test_segment_ms <= decision_end:
        end = cursor + test_segment_ms
        extended = False
        n_trades = _count(count_trades, cursor, end, decision_end)
        if n_trades < min_trades_per_fold:
            longer = min(cursor + test_segment_extended_ms, decision_end)
            if longer > end:
                end = longer
                extended = True
                n_trades = _count(count_trades, cursor, end, decision_end)
        folds.append(
            Fold(
                index=len(folds),
                train_start_ms=data_from,
                embargo_start_ms=cursor - embargo_bars * bar_ms,
                test_start_ms=cursor,
                test_end_ms=end,
                extended=extended,
                n_trading_trades=n_trades,
                below_min_trades=n_trades < min_trades_per_fold,
            )
        )
        cursor = end
    if not folds:
        raise ValueError("історія не вміщує жодного фолду")
    return folds


def _count(count_trades: TradeCount, start: int, end: int, decision_end: int) -> int:
    if start >= end or end > decision_end:
        raise ValueError("вікно угод порожнє або заходить у запас шляху чи hold-out")
    n_trades = count_trades(start, end)
    if type(n_trades) is not int or n_trades < 0:
        raise ValueError("кількість угод має бути невід'ємний int")
    return n_trades


def _split_problem(split: ResearchSplit) -> str | None:
    if split.bar_ms not in SUPPORTED_BAR_MS:
        return "розбивка лише на свічках 1h або 4h"
    if split.horizon_bars < 1 or split.embargo_bars < split.horizon_bars:
        return "embargo коротший за horizon_bars"
    if split.min_trades_per_fold < 1:
        return "min_trades_per_fold має бути ціле ≥ 1"
    if split.min_train_ms <= split.embargo_bars * split.bar_ms:
        return "мінімальне навчання має бути довше за embargo"
    if split.test_segment_extended_ms <= split.test_segment_ms:
        return "подовжений відрізок не довший за базовий"
    if split.holdout_fraction < HOLDOUT_FRACTION_MIN or split.holdout_fraction > HOLDOUT_FRACTION_MAX:
        return "частка hold-out поза 15–20%"
    if split.data_from_ms < 0 or split.data_to_ms <= split.data_from_ms:
        return "межі історії"
    if split.holdout_to_ms != split.data_to_ms or split.holdout_from_ms <= split.data_from_ms:
        return "hold-out не в кінці історії"
    if split.decision_end_ms != split.holdout_from_ms - split.horizon_bars * split.bar_ms:
        return "запас шляху перед hold-out не дорівнює горизонту"
    span = split.data_to_ms - split.data_from_ms
    minimum = int((Decimal(span) * split.holdout_fraction).to_integral_value(rounding=ROUND_CEILING))
    if split.data_to_ms - split.holdout_from_ms < minimum:
        return "hold-out коротший за задану частку"
    if not split.folds:
        return "немає фолдів"
    if split.folds[0].test_start_ms != split.data_from_ms + split.min_train_ms:
        return "перший тест починається не після мінімального навчання"
    if split.unused_from_ms != split.folds[-1].test_end_ms:
        return "хвіст історії не збігається з кінцем останнього тесту"
    previous_end = split.folds[0].test_start_ms
    for fold in split.folds:
        if fold.test_start_ms != previous_end:
            return "між тестами є дірка або накладання"
        previous_end = fold.test_end_ms
        length = fold.test_end_ms - fold.test_start_ms
        if fold.extended:
            cap = min(fold.test_start_ms + split.test_segment_extended_ms, split.decision_end_ms)
            if fold.test_end_ms != cap or length <= split.test_segment_ms:
                return "подовжений фолд не впирається в 6 місяців або в запас шляху"
        elif length != split.test_segment_ms:
            return "базовий фолд не дорівнює 3 місяцям"
        if fold.test_end_ms > split.decision_end_ms:
            return "тест заходить у запас шляху або hold-out"
        if fold.train_start_ms != split.data_from_ms:
            return "навчання не розширюється від початку історії"
        if fold.embargo_start_ms != fold.test_start_ms - split.embargo_bars * split.bar_ms:
            return "embargo не дорівнює заданій кількості барів"
        if fold.below_min_trades != (fold.n_trading_trades < split.min_trades_per_fold):
            return "позначка нестачі угод не збігається з лічильником"
        if fold.index != split.folds.index(fold):
            return "індекси фолдів не послідовні"
    return None


def _fold(split: ResearchSplit, fold_index: int) -> Fold:
    if type(fold_index) is not int or fold_index < 0 or fold_index >= len(split.folds):
        raise ValueError("немає такого фолду")
    return split.folds[fold_index]


def _aligned(row: SampleRow, split: ResearchSplit) -> None:
    if row.time_ms % split.bar_ms != 0:
        raise ValueError("час рядка не вирівняний за свічкою таймфрейму розбивки")


def _in_any_test(row: SampleRow, split: ResearchSplit) -> bool:
    return any(is_test_row(row, split, fold.index) for fold in split.folds)


def _touches_holdout(row: SampleRow, split: ResearchSplit) -> bool:
    """Рядок у hold-out, після нього, або його мітка дочитує open першого бару hold-out."""
    _aligned(row, split)
    if row.time_ms >= split.holdout_from_ms:
        return True
    label_end = row.time_ms + split.horizon_bars * split.bar_ms
    return label_end >= split.holdout_from_ms


def _stop_source(sample: MetaSample | DirectSample) -> StopPriceSource:
    if isinstance(sample, MetaSample):
        return sample.trade.stop_price_source
    if isinstance(sample, DirectSample):
        sources = (sample.long_trade.stop_price_source, sample.short_trade.stop_price_source)
        if StopPriceSource.LAST in sources:
            return StopPriceSource.LAST
        return StopPriceSource.MARK
    raise TypeError("очікувалась meta- або пряма мітка")


def _both_reached(sample: MetaSample | DirectSample) -> bool:
    if isinstance(sample, MetaSample):
        return False
    if isinstance(sample, DirectSample):
        return sample.both_reached_tp
    raise TypeError("очікувалась meta- або пряма мітка")


def _sealed_holdout(
    windows: Sequence[tuple[int, int]],
    openings: Sequence[tuple[int, int, int]],
) -> tuple[int, int] | None:
    """Єдиний hold-out лінії, який ще не відпущений зсувом.

    Вікно відпущене, коли інше вікно лінії — експерименту чи відкриття — починається не раніше
    за його кінець. Кілька різних незакритих вікон — лінія вже зламана, новий експеримент її не поглиблює.
    """
    known = {*windows, *((row[0], row[1]) for row in openings)}

    def released(end: int) -> bool:
        return any(other_from >= end for other_from, _other_to in known)

    sealed = {(start, end) for start, end in known if not released(end)}
    if not sealed:
        return None
    if len(sealed) != 1:
        raise SplitLeakError("у лінії кілька різних незакритих hold-out")
    return next(iter(sealed))


def _opening_no(existing: Sequence[tuple[int, int, int]], from_ms: int, to_ms: int) -> int:
    """`existing` — `(from, to, opening_no)` лінії і відкриття того самого відрізка іншими лініями (рішення 0026).

    Старе вікно після зсуву знову не відкривається; номер і ліміт — на відрізок для всіх ліній разом.
    """
    if not existing:
        return 1
    latest_to = max(row[1] for row in existing)
    latest = [row for row in existing if row[1] == latest_to]
    latest_from = latest[0][0]
    if any(row[0] != latest_from for row in latest):
        raise HoldoutNotNewerError("у лінії два різні вікна з одним кінцем")
    if (from_ms, to_ms) == (latest_from, latest_to):
        nxt = max(row[2] for row in latest) + 1
        if nxt > 2:
            raise HoldoutLimitError("ліміт відкриттів цього hold-out вичерпано")
        return nxt
    if from_ms < latest_to:
        raise HoldoutNotNewerError("новий hold-out має починатися не раніше за кінець попереднього")
    return 1


def _is_opening_limit(exc: IntegrityError) -> bool:
    text = str(exc.orig or exc).lower()
    return any(name in text for name in _OPENING_LIMIT)


def _fold_block(
    record: FoldRecord,
    *,
    split: ResearchSplit,
    fold_index: int,
    symbols: Sequence[str],
    seed: int,
    research_line: str,
    label_type: str,
) -> tuple[dict[str, Any], list[str], list[int], bool, bool]:
    got = [report.symbol for report in record.reports]
    if len(got) != len(set(got)) or set(got) != set(symbols):
        raise ValueError("прогін фолду має бути рівно по символах експерименту")
    if len({report.cost_factor for report in record.reports}) != 1:
        raise ValueError("cost_factor має збігатися між символами фолду")
    trading: BacktestReport | None = None
    for report in record.reports:
        if report.seed != seed:
            raise ValueError("seed прогону не збігається з експериментом")
        _report_matches_trades(report)
        for trade in report.trades:
            _trade_inside(trade, split, fold_index)
        if report.symbol == research_line:
            trading = report
    if trading is None:
        raise ValueError("немає прогону торгового символу")
    ordered = sorted(trading.trades, key=lambda trade: (trade.entry_open_time_ms, trade.entry_index))
    series = [_decimal(trade.r_multiple) for trade in ordered]
    entries = [trade.entry_open_time_ms for trade in ordered]
    last_trade = any(
        trade.stop_price_source is StopPriceSource.LAST for report in record.reports for trade in report.trades
    )
    any_last = last_trade or record.train_labels.n_last_stop > 0 or record.test_labels.n_last_stop > 0
    any_both = record.train_labels.n_both_reached_tp > 0 or record.test_labels.n_both_reached_tp > 0
    fold = split.folds[fold_index]
    block = {
        "fold_index": fold.index,
        "test_start_ms": fold.test_start_ms,
        "test_end_ms": fold.test_end_ms,
        "extended": fold.extended,
        "below_min_trades": fold.below_min_trades,
        "cost_factor": trading.cost_factor,
        "trading": _report_json(trading),
        "all_symbols": _pool(record.reports),
        "labels": {"train": _label_json(record.train_labels), "test": _label_json(record.test_labels)},
    }
    if record.meta is not None:
        if label_type != "meta":
            raise ValueError("прогони правила і стресу пишуться лише в експеримент meta")
        block["meta"] = _meta_block(
            record.meta,
            trading,
            split=split,
            fold_index=fold_index,
            seed=seed,
            research_line=research_line,
        )
    if record.quality is not None:
        block["model_quality"] = record.quality.model_dump()
    if record.direct is not None:
        if label_type != "direct":
            raise ValueError("стрес прямого прогнозу пишеться лише в експеримент direct")
        block["direct"] = _direct_block(
            record.direct,
            trading,
            split=split,
            fold_index=fold_index,
            seed=seed,
            research_line=research_line,
        )
    return block, series, entries, any_last, any_both


def _meta_block(
    runs: MetaFoldRuns,
    trading: BacktestReport,
    *,
    split: ResearchSplit,
    fold_index: int,
    seed: int,
    research_line: str,
) -> dict[str, Any]:
    """Звіти правила і стресу перевіряються так само, як прогін фолду, і мають ті самі сигнали (рішення 0017)."""
    for report in (runs.unfiltered, runs.scored_unfiltered, runs.stress):
        if report.symbol != research_line:
            raise ValueError("прогони правила і стресу — лише торгового символу")
        if report.seed != seed:
            raise ValueError("seed прогону не збігається з експериментом")
        _report_matches_trades(report)
        for trade in report.trades:
            _trade_inside(trade, split, fold_index)
    if runs.unfiltered.cost_factor != trading.cost_factor or runs.scored_unfiltered.cost_factor != trading.cost_factor:
        raise ValueError("правило без фільтра рахується з витратами фолду")
    if runs.stress.cost_factor <= trading.cost_factor:
        raise ValueError("стрес має бути дорожчим за прогін фолду")
    for report in (trading, runs.unfiltered, runs.scored_unfiltered, runs.stress):
        if len(_signal_keys(report)) != report.n_signals:
            raise ValueError("сигнал повторюється в прогоні: `run_backtest` дає одне рішення на свічку")
    filtered = _signal_keys(trading)
    # Шлях підмножини сигналів не довший, тож сигнал фільтра є і в ширшому прогоні.
    if not filtered <= _signal_keys(runs.scored_unfiltered) <= _signal_keys(runs.unfiltered):
        raise ValueError("сигнали фільтра, оцінені й усі сигнали правила мають бути вкладені")
    if _signal_keys(runs.stress) != filtered or runs.stress.n_signals != trading.n_signals:
        raise ValueError("стрес — ті самі сигнали, що фільтр")
    return {
        "unfiltered": _report_json(runs.unfiltered),
        "scored_unfiltered": _report_json(runs.scored_unfiltered),
        "stress": {**_report_json(runs.stress), "cost_factor": runs.stress.cost_factor},
    }


def _direct_block(
    runs: DirectFoldRuns,
    trading: BacktestReport,
    *,
    split: ResearchSplit,
    fold_index: int,
    seed: int,
    research_line: str,
) -> dict[str, Any]:
    """Стрес прямого прогнозу — той самий прогін торгового символу з дорожчими витратами і тими самими сигналами."""
    stress = runs.stress
    if stress.symbol != research_line:
        raise ValueError("стрес прямого прогнозу — лише торгового символу")
    if stress.seed != seed:
        raise ValueError("seed прогону не збігається з експериментом")
    _report_matches_trades(stress)
    for trade in stress.trades:
        _trade_inside(trade, split, fold_index)
    if stress.cost_factor <= trading.cost_factor:
        raise ValueError("стрес має бути дорожчим за прогін фолду")
    for report in (trading, stress):
        if len(_signal_keys(report)) != report.n_signals:
            raise ValueError("сигнал повторюється в прогоні: `run_backtest` дає одне рішення на свічку")
    if _signal_keys(stress) != _signal_keys(trading) or stress.n_signals != trading.n_signals:
        raise ValueError("стрес — ті самі сигнали, що прогін фолду")
    return {"stress": {**_report_json(stress), "cost_factor": stress.cost_factor}}


def _signal_keys(report: BacktestReport) -> set[tuple[int, PositionSide]]:
    """Сигнали прогону: час свічки входу і сторона кожного рішення ENTER чи SKIP."""
    return {(decision.ts_ms, decision.side) for decision in report.decisions if decision.decision != "CLOSE"}


@fixed_context
def _report_matches_trades(report: BacktestReport) -> None:
    # Той самий контекст Decimal, що в `run_backtest`: CCXT лишає потоку HALF_UP, і чесний звіт не зійшовся б.
    trades = report.trades
    metrics = report.metrics
    if metrics.n_trades != len(trades):
        raise ValueError("n_trades не збігається з журналом угод")
    # Кожна угода — один ENTER: без рішень журнал не знав би, скільки сигналів отримав фолд.
    if sum(1 for decision in report.decisions if decision.decision == "ENTER") != len(trades):
        raise ValueError("рішень ENTER не стільки, скільки угод")
    incomplete = sum(1 for trade in trades if trade.exit_reason is ExitReason.DATA_GAP)
    gaps = sum(1 for trade in trades if trade.funding_gap)
    if metrics.n_incomplete != incomplete:
        raise ValueError("n_incomplete не збігається з угодами")
    if metrics.n_funding_gaps != gaps:
        raise ValueError("n_funding_gaps не збігається з угодами")
    total_r = sum((trade.r_multiple for trade in trades), Decimal(0))
    total_net = sum((trade.net_usd for trade in trades), Decimal(0))
    if metrics.total_r != total_r or metrics.total_net_usd != total_net:
        raise ValueError("суми R або PnL не збігаються з угодами")
    profit = sum((trade.net_usd for trade in trades if trade.net_usd > 0), Decimal(0))
    loss = sum((-trade.net_usd for trade in trades if trade.net_usd < 0), Decimal(0))
    wins = sum(1 for trade in trades if trade.net_usd > 0)
    profit_factor = None if loss == 0 else profit / loss
    hit_rate = None if not trades else Decimal(wins) / Decimal(len(trades))
    if metrics.profit_factor != profit_factor or metrics.hit_rate != hit_rate:
        raise ValueError("profit factor або hit rate не збігається з угодами")
    stopped = any(trade.exit_reason is ExitReason.EMERGENCY_STOP for trade in trades)
    if stopped and not metrics.halted:
        raise ValueError("EMERGENCY_STOP без halted")


def _trade_inside(trade: BacktestTrade, split: ResearchSplit, fold_index: int) -> None:
    fold = split.folds[fold_index]
    entry = trade.entry_open_time_ms
    if entry >= split.holdout_from_ms or trade.exit_open_time_ms >= split.holdout_from_ms:
        raise SplitLeakError("угода заходить у hold-out")
    span = trade.exit_open_time_ms - entry
    if span < 0 or span > split.horizon_bars * split.bar_ms:
        raise SplitLeakError("угода довша за горизонт розбивки")
    if entry < fold.test_start_ms or entry >= fold.test_end_ms:
        raise SplitLeakError("вхід угоди поза тестом фолду")


@fixed_context
def _pool(reports: Sequence[BacktestReport]) -> dict[str, Any]:
    """Суми вже порахованих угод. Просадка і Sharpe лишаються в прогоні кожного символу."""
    trades = [trade for report in reports for trade in report.trades]
    total_net = sum((trade.net_usd for trade in trades), Decimal(0))
    total_r = sum((trade.r_multiple for trade in trades), Decimal(0))
    gross_profit = sum((trade.net_usd for trade in trades if trade.net_usd > 0), Decimal(0))
    gross_loss = sum((-trade.net_usd for trade in trades if trade.net_usd < 0), Decimal(0))
    wins = sum(1 for trade in trades if trade.net_usd > 0)
    n_trades = len(trades)
    return {
        "n_trades": n_trades,
        "total_r": total_r,
        "total_net_usd": total_net,
        "profit_factor": None if gross_loss == 0 else gross_profit / gross_loss,
        "hit_rate": None if n_trades == 0 else Decimal(wins) / Decimal(n_trades),
        "n_incomplete": sum(report.metrics.n_incomplete for report in reports),
        "n_unusable": sum(report.metrics.n_unusable for report in reports),
        "n_funding_gaps": sum(report.metrics.n_funding_gaps for report in reports),
        "per_symbol": [_report_json(report) for report in sorted(reports, key=lambda report: report.symbol)],
    }


def _report_json(report: BacktestReport) -> dict[str, Any]:
    return {"symbol": report.symbol, "n_signals": report.n_signals, "metrics": _metrics_json(report.metrics)}


def _metrics_json(metrics: BacktestMetrics) -> dict[str, Any]:
    return {
        "n_trades": metrics.n_trades,
        "total_r": metrics.total_r,
        "total_net_usd": metrics.total_net_usd,
        "profit_factor": metrics.profit_factor,
        "max_drawdown_pct": metrics.max_drawdown_pct,
        "hit_rate": metrics.hit_rate,
        "sharpe": metrics.sharpe,
        "max_consecutive_losses": metrics.max_consecutive_losses,
        "n_incomplete": metrics.n_incomplete,
        "n_unusable": metrics.n_unusable,
        "n_funding_gaps": metrics.n_funding_gaps,
        "ending_equity": metrics.ending_equity,
        "peak_equity": metrics.peak_equity,
        "halted": metrics.halted,
    }


def _label_json(stats: LabelStats) -> dict[str, Any]:
    return {
        "n_labels": stats.n_labels,
        "n_last_stop": stats.n_last_stop,
        "n_both_reached_tp": stats.n_both_reached_tp,
        "last_stop_share": stats.last_stop_share,
        "both_reached_tp_share": stats.both_reached_tp_share,
    }


def _experiment_insert(
    *,
    experiment_id: str,
    research_line: str,
    symbols: list[str],
    label_type: str,
    primary_strategy: Any,
    params: Any,
    seed: int,
    split: ResearchSplit,
) -> Any:
    """INSERT експерименту. Окремо, щоб `create_experiment` лишався коротким."""
    return insert(Experiment).values(
        id=experiment_id,
        research_line=research_line,
        symbols=symbols,
        timeframe=TIMEFRAME_NAMES[split.bar_ms],
        label_type=label_type,
        primary_strategy=primary_strategy,
        params=params,
        seed=seed,
        data_from_ms=split.data_from_ms,
        data_to_ms=split.data_to_ms,
        created_at_ms=now_ms(),
    )


async def _next_experiment_id(session: AsyncSession) -> str:
    ids = (await session.execute(select(Experiment.id))).scalars().all()
    numbers = [int(match.group(1)) for item in ids if (match := _EXPERIMENT_ID.fullmatch(item))]
    return f"exp-{max(numbers, default=0) + 1:04d}"


async def _next_trial_no(session: AsyncSession, experiment_id: str) -> int:
    stmt = select(func.max(ExperimentTrial.trial_no)).where(ExperimentTrial.experiment_id == experiment_id)
    current = (await session.execute(stmt)).scalar_one()
    return int(current or 0) + 1


async def _experiment(session: AsyncSession, experiment_id: str) -> Experiment:
    stmt = select(Experiment).where(Experiment.id == experiment_id)
    return (await session.execute(stmt)).scalar_one()


def _line_key(research_line: str) -> int:
    digest = hashlib.sha256(f"holdout:{research_line}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


_JOURNAL_LOCK_KEY = int.from_bytes(hashlib.sha256(b"journal:experiments").digest()[:8], "big", signed=True)


async def _lock_journal(session: AsyncSession) -> None:
    """Advisory-lock журналу до кінця транзакції (рішення 0026): N і запечатаний відрізок — спільні для всіх ліній.

    Береться завжди перед `_lock_line` (один порядок — без взаємоблокувань). Повторне взяття в тій самій сесії
    дозволене (`pg_advisory_xact_lock` реентерабельний).
    """
    await session.execute(select(func.pg_advisory_xact_lock(_JOURNAL_LOCK_KEY)))


async def _lock_line(session: AsyncSession, research_line: str) -> None:
    """Один запис розбивки або відкриття на лінію. Інакше два експерименти пройдуть перевірку разом."""
    await session.execute(select(func.pg_advisory_xact_lock(_line_key(research_line))))


async def _lock_line_bounded(session: AsyncSession, research_line: str) -> None:
    """Lock лінії для команди людини: чекання не довше за `LINE_LOCK_TIMEOUT_MS`, далі — `ResearchLineBusy`.

    `lock_timeout` ставиться в savepoint і повертається до попереднього значення: решта транзакції викликача й сама
    транзакція після відмови лишаються як були. Взятий lock тримається до кінця транзакції.
    """
    try:
        async with session.begin_nested():
            previous = (await session.execute(text("SELECT current_setting('lock_timeout')"))).scalar_one()
            await session.execute(text(f"SET LOCAL lock_timeout = {LINE_LOCK_TIMEOUT_MS}"))
            await _lock_line(session, research_line)
            await session.execute(text("SELECT set_config('lock_timeout', :value, true)"), {"value": previous})
    except DBAPIError as exc:
        if getattr(exc.orig, "sqlstate", None) != _LOCK_NOT_AVAILABLE:
            raise
        raise ResearchLineBusy(research_line) from None


async def _line_windows(session: AsyncSession, research_line: str) -> list[tuple[int, int]]:
    stmt = select(Experiment.params).where(Experiment.research_line == research_line)
    windows: list[tuple[int, int]] = []
    for params in (await session.execute(stmt)).scalars():
        validation = params.get("validation") if isinstance(params, dict) else None
        if not isinstance(validation, dict):
            raise SplitLeakError("в експерименту лінії немає розбивки")
        windows.append((int(validation["holdout_from_ms"]), int(validation["holdout_to_ms"])))
    return windows


async def _openings(session: AsyncSession, research_line: str) -> list[tuple[int, int, int]]:
    stmt = select(HoldoutOpening.holdout_from_ms, HoldoutOpening.holdout_to_ms, HoldoutOpening.opening_no).where(
        HoldoutOpening.research_line == research_line
    )
    return [(int(row[0]), int(row[1]), int(row[2])) for row in (await session.execute(stmt)).all()]


async def _segment_openings(
    session: AsyncSession, holdout_from_ms: int, holdout_to_ms: int, *, other_than: str
) -> list[tuple[int, int, int]]:
    """Відкриття того самого відрізка іншими лініями (`(from, to, opening_no)`, рішення 0026)."""
    stmt = select(HoldoutOpening.holdout_from_ms, HoldoutOpening.holdout_to_ms, HoldoutOpening.opening_no).where(
        HoldoutOpening.holdout_from_ms == holdout_from_ms,
        HoldoutOpening.holdout_to_ms == holdout_to_ms,
        HoldoutOpening.research_line != other_than,
    )
    return [(int(row[0]), int(row[1]), int(row[2])) for row in (await session.execute(stmt)).all()]


def _symbols(research_line: str, symbols: Sequence[str]) -> str:
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("список символів порожній або має дубль")
    for symbol in symbols:
        if not _SYMBOL.fullmatch(symbol):
            raise ValueError("символ не канонічний")
    if not _SYMBOL.fullmatch(research_line) or research_line not in symbols:
        raise ValueError("лінія має бути одним із символів експерименту")
    return research_line


def _jsonable(value: Any, *, path: str) -> Any:
    if value is None or type(value) is bool or type(value) is int or type(value) is str:
        return value
    if type(value) is Decimal:
        return _decimal(value)
    if type(value) is float:
        raise TypeError(f"{path}: float заборонений")
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item, path=f"{path}.{key}") for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item, path=f"{path}[{index}]") for index, item in enumerate(value)]
    raise TypeError(f"{path}: несеріалізований тип {type(value).__name__}")


def _decimal(value: Decimal) -> str:
    return format(value, "f")


def _fraction(fraction: Decimal) -> None:
    if type(fraction) is not Decimal or not fraction.is_finite():
        raise TypeError("частка hold-out має бути Decimal")
    if fraction < HOLDOUT_FRACTION_MIN or fraction > HOLDOUT_FRACTION_MAX:
        raise ValueError("частка hold-out поза 15–20%")


def _millis(name: str, value: object) -> int:
    if type(value) is not int or value < 0:
        raise TypeError(f"{name} має бути невід'ємний int мс")
    return value


def _bars(name: str, value: object) -> int:
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} має бути ціле ≥ 1")
    return value


def _bar_ms(value: object) -> int:
    if type(value) is not int or value not in SUPPORTED_BAR_MS:
        raise ValueError("таймфрейм розбивки — 1h або 4h (рішення 0025)")
    return value


def _duration(name: str, value: object) -> int:
    if type(value) is not int or value <= 0 or value % HOUR_MS != 0:
        raise ValueError(f"{name} має бути додатна ціла кількість годин")
    return value
