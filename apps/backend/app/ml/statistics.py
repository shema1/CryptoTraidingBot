"""Блочний bootstrap, DSR, PBO, коридор і Gate G1 (ТЗ §5.2.5, §5.3, §5.7, §5А.10).

DSR (Bailey & López de Prado, 2014) у G1 рахується з добового ряду торгового символу: сума R угод за добу
входу, доба без угод — 0 (`daily_returns`, рішення 0066), не з річного Sharpe барів бектесту. Кількість спроб —
увесь журнал, усі лінії (рішення 0026), включно з `FAILED` і `PRUNED`; решта спроб впливає
лише через N: розкид Sharpe — похибка оцінки кандидата з поправкою на серії збитків (рішення 0066). PBO — CSCV
на 16 блоках за часом (Bailey, Borwein, López de Prado & Zhu, 2015) з пропусками: рядок матриці —
доба walk-forward кандидата; кожна спроба журналу змагається на добах, які покрила (рішення 0014, 0026),
крім опорних бейзлайнів T2.7: вони в N, але не в матриці (рішення 0016). Частка розбиттів, де
стратегія, найкраща на одній половині блоків, на іншій не вища за медіану.

Блочний bootstrap групує угоди за тижнем входу (7 діб від епохи UTC) і з цих блоків набирає
шлях тієї самої довжини. Останній блок шляху може бути обрізаний. PF і коридор беруть уже
порахований `r_multiple`, включно з `DATA_GAP`, `EMERGENCY_STOP` і `funding_gap`.

Hold-out відкривається лише через `open_holdout_after_gate`: публічного відкриття без G1 немає.
Знімок DSR, PBO і `n_trials_line` на експерименті пишеться лише разом із відкриттям.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Context, Decimal, DivisionByZero, InvalidOperation, Overflow, localcontext
from itertools import combinations
from typing import Any

import numpy as np
from pydantic import model_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.ml.backtest import BacktestReport, BacktestTrade
from app.ml.decision import ENTRY_EVALUATION_PAST_FOLDS, ENTRY_RULE_WARMUP_FOLDS
from app.ml.features import HOUR_MS
from app.ml.models import LABEL_TYPES, Experiment, ExperimentTrial, HoldoutOpening, ModelArtifact, TrialInvalidation
from app.ml.recheck_proof import RecheckProof, trial_sha256
from app.ml.score_quality import FoldQuality, fold_quality_from_metrics
from app.ml.strategy import DERIVATIVE_CANDIDATES, is_reference_baseline
from app.ml.validation import (
    DERIVATIVES_STAGES,
    DIRECT_STAGE,
    MIN_TRADES_PER_FOLD,
    ORDER_FLOW_STAGES,
    RecordedOpening,
    SplitLeakError,
    _lock_journal,
    _lock_line,
    _open_holdout,
    backtest_from_payload,
    cheaper_costs,
    costs_from_payload,
    early_stopping_problem,
    is_current_backtest,
    live_limit_problem,
)
from app.risk.limits import next_consecutive_losses
from app.risk.numbers import FrozenModel, require_decimal

DAY_MS: int = 24 * HOUR_MS
WEEK_MS: int = 7 * DAY_MS
CSCV_BLOCKS: int = 16
DSR_MIN: Decimal = Decimal("0.95")
PBO_MAX: Decimal = Decimal("0.5")
MEDIAN_PF_MIN: Decimal = Decimal("1.15")
PROFITABLE_FOLD_SHARE: Decimal = Decimal("0.70")
MIN_OOS_TRADES: int = 100
# Скільки фолдів walk-forward G1 має оцінити після прогріву правила входу (рішення 0024): рік тестових
# відрізків по 3 міс. Результат на 1–3 фолдах — везіння, а не закономірність (ТЗ §5А.9). Суворіша умова, не послаблення.
MIN_EVALUATED_FOLDS: int = 4
# Як порахований DSR у записі відкриття. Записи без цього ключа — Sharpe на угоду з розкидом усіх спроб.
DSR_METHOD: str = "daily_sharpe_error_spread"
# Скільки сусідніх діб враховує похибка Sharpe (Newey–West). Тижня замало: за 80 угод на рік угода буває раз на
# 4–5 діб, і серія збитків виходить за його межі (рішення 0066).
DSR_ERROR_LAGS: int = 28
STRESS_MEDIAN_PF_MIN: Decimal = Decimal("1")
STRESS_COST_FACTOR: Decimal = Decimal("2")
BASE_COST_FACTOR: Decimal = Decimal("1")
CORRIDOR_QUANTILE: Decimal = Decimal("0.05")
DEFAULT_BOOTSTRAP_REPLICATES: int = 1000
MIN_BOOTSTRAP_REPLICATES: int = 20
DEFAULT_CONFIDENCE: Decimal = Decimal("0.90")
# Скільки чисел float64 займає одна порція розбиттів CSCV (≈ 8 МБ), хоч би скільки було спроб.
_CSCV_CELLS: int = 1 << 20
# Euler–Mascheroni, множник очікуваного максимуму Sharpe (Bailey & López de Prado, 2014).
_EULER: float = 0.5772156649015329
_CONTEXT = Context(
    prec=28,
    rounding=ROUND_HALF_EVEN,
    traps=[InvalidOperation, DivisionByZero, Overflow],
)

G1_MIN_TRADES_FOLD = "G1_MIN_TRADES_FOLD"
G1_MIN_TRADES_TOTAL = "G1_MIN_TRADES_TOTAL"
G1_MEDIAN_PF = "G1_MEDIAN_PF"
G1_FOLD_SHARE = "G1_FOLD_SHARE"
G1_COST_FACTOR = "G1_COST_FACTOR"
G1_STRESS = "G1_STRESS"
G1_FILTER = "G1_FILTER"
# Угоди спроби meta/direct відібрані не правилом входу рецепта, оціненим лише минулими фолдами, або журнал не
# доводить прогрів (рішення 0020, 0024).
G1_ENTRY_RULE = "G1_ENTRY_RULE"
# Оцінених фолдів (без прогріву) менше за `min_evaluated_folds` (рішення 0024).
G1_EVALUATED_FOLDS = "G1_EVALUATED_FOLDS"
G1_DSR = "G1_DSR"
G1_PBO = "G1_PBO"

# Acklam (2003): раціональне наближення квантиля стандартної нормалі, похибка < 1.2e-9.
_PPF_A = (
    -3.969683028665376e01,
    2.209460984245205e02,
    -2.759285104469687e02,
    1.383577518672690e02,
    -3.066479806614716e01,
    2.506628277459239e00,
)
_PPF_B = (
    -5.447609879822406e01,
    1.615858368580409e02,
    -1.556989798598866e02,
    6.680131188771972e01,
    -1.328068155288572e01,
)
_PPF_C = (
    -7.784894002430293e-03,
    -3.223964580411385e-01,
    -2.400758277161838e00,
    -2.549732539343734e00,
    4.374664141464968e00,
    2.938163982698783e00,
)
_PPF_D = (
    7.784695709041462e-03,
    3.224671290700398e-01,
    2.445134137142996e00,
    3.754408661907416e00,
)
_PPF_LOW = 0.02425


class GateRejected(Exception):
    """Hold-out не відкривається: walk-forward не пройшов Gate G1."""

    def __init__(self, decision: GateDecision) -> None:
        self.decision = decision
        super().__init__("Gate G1 не пройдено: " + ", ".join(decision.reasons))


class ReturnMoments(FrozenModel):
    """Sharpe на одне спостереження ряду (угоду чи добу), асиметрія і сирий ексцес (у нормального розподілу 3, не 0)."""

    sharpe: Decimal
    skewness: Decimal
    kurtosis: Decimal
    n_obs: int


class BlockBootstrapPf(FrozenModel):
    """90% інтервал PF за блоками тижня. `*_no_losses` — у цій точці збиткових угод не було."""

    observed: Decimal | None
    observed_no_losses: bool
    lower: Decimal | None
    upper: Decimal | None
    lower_no_losses: bool
    upper_no_losses: bool
    n_replicates: int
    n_blocks: int
    n_trades: int
    confidence: Decimal

    def lower_above(self, threshold: Decimal) -> bool:
        """Нижня межа строго вища за поріг. Відсутність збитків у хвості це виконує."""
        require_decimal("threshold", threshold)
        if self.lower_no_losses:
            return True
        if self.lower is None:
            return False
        return self.lower > threshold

    @model_validator(mode="after")
    def _bounds(self) -> BlockBootstrapPf:
        require_decimal("confidence", self.confidence)
        if self.observed is not None:
            require_decimal("observed", self.observed, non_negative=True)
        if self.lower is not None:
            require_decimal("lower", self.lower, non_negative=True)
        if self.upper is not None:
            require_decimal("upper", self.upper, non_negative=True)
        if self.lower_no_losses != (self.lower is None) or self.upper_no_losses != (self.upper is None):
            raise ValueError("межа PF не збігається з позначкою відсутності збитків")
        if self.observed_no_losses and self.observed is not None:
            raise ValueError("PF без збитків не має скінченного значення")
        if self.n_replicates < MIN_BOOTSTRAP_REPLICATES or self.n_blocks < 1 or self.n_trades < 1:
            raise ValueError("розмір bootstrap")
        if self.confidence <= 0 or self.confidence >= 1:
            raise ValueError("confidence поза (0, 1)")
        return self


class LiveCorridor(FrozenModel):
    """5-й перцентиль сумарного R після кожних N угод і найдовша серія збитків зразка."""

    n_trades: tuple[int, ...]
    p5_cum_r: tuple[Decimal, ...]
    max_loss_streak: int

    @model_validator(mode="after")
    def _shape(self) -> LiveCorridor:
        if not self.n_trades or len(self.n_trades) != len(self.p5_cum_r):
            raise ValueError("коридор порожній або різної довжини")
        if self.n_trades != tuple(range(1, len(self.n_trades) + 1)):
            raise ValueError("N у коридорі має йти від 1")
        if self.max_loss_streak < 0:
            raise ValueError("серія збитків від'ємна")
        for value in self.p5_cum_r:
            require_decimal("p5_cum_r", value)
        return self


class FoldOutcome(FrozenModel):
    """Метрики торгового символу одного фолду. PF — з уже порахованого чистого результату.

    `n_signals` — скільки сигналів отримав прогін (ENTER і SKIP); угод не більше.
    """

    n_trades: int
    n_signals: int
    total_net_usd: Decimal
    profit_factor: Decimal | None
    below_min_trades: bool
    cost_factor: Decimal

    @model_validator(mode="after")
    def _fields(self) -> FoldOutcome:
        if self.n_trades < 0:
            raise ValueError("n_trades від'ємне")
        if self.n_signals < self.n_trades:
            raise ValueError("n_signals менше за n_trades: кожна угода — це сигнал")
        require_decimal("total_net_usd", self.total_net_usd)
        require_decimal("cost_factor", self.cost_factor, positive=True)
        if self.profit_factor is not None:
            require_decimal("profit_factor", self.profit_factor, non_negative=True)
        return self


class GateThresholds(FrozenModel):
    """Пороги ТЗ §5А.10. Мінімум угод фолду ще піднімається до значення розбивки, якщо воно вище.

    Пороги можна послабити (ТЗ: «пороги конфігуруються»), але вони потрапляють у запис відкриття
    разом зі списком `loosened_thresholds`. Стрес слабший за подвоєння витрат — не стрес: відмова.
    Базові фолди завжди з `cost_factor` 1, тож окремого порога для них немає.
    """

    median_pf_min: Decimal = MEDIAN_PF_MIN
    profitable_fold_share: Decimal = PROFITABLE_FOLD_SHARE
    min_trades_per_fold: int = MIN_TRADES_PER_FOLD
    min_oos_trades: int = MIN_OOS_TRADES
    min_evaluated_folds: int = MIN_EVALUATED_FOLDS
    stress_median_pf_min: Decimal = STRESS_MEDIAN_PF_MIN
    stress_cost_factor: Decimal = STRESS_COST_FACTOR
    dsr_min: Decimal = DSR_MIN
    pbo_max: Decimal = PBO_MAX

    @model_validator(mode="after")
    def _ranges(self) -> GateThresholds:
        require_decimal("median_pf_min", self.median_pf_min, positive=True)
        require_decimal("profitable_fold_share", self.profitable_fold_share, positive=True)
        if self.profitable_fold_share > 1:
            raise ValueError("частка прибуткових фолдів більша за 1")
        if self.min_trades_per_fold < 1 or self.min_oos_trades < 1:
            raise ValueError("мінімум угод має бути ціле ≥ 1")
        if self.min_evaluated_folds < 1:
            raise ValueError("мінімум оцінених фолдів має бути ціле ≥ 1")
        require_decimal("stress_median_pf_min", self.stress_median_pf_min, positive=True)
        require_decimal("stress_cost_factor", self.stress_cost_factor, positive=True)
        if self.stress_cost_factor < STRESS_COST_FACTOR:
            raise ValueError("стрес слабший за подвоєння витрат")
        require_decimal("dsr_min", self.dsr_min, positive=True)
        require_decimal("pbo_max", self.pbo_max, positive=True)
        if self.dsr_min > 1 or self.pbo_max > 1:
            raise ValueError("поріг DSR або PBO більший за 1")
        return self


class GateDecision(FrozenModel):
    """Усі причини одразу. `passed` лише коли список порожній."""

    passed: bool
    reasons: tuple[str, ...]
    dsr: Decimal | None
    pbo: Decimal | None
    n_trials: int
    n_trades: int
    median_pf: Decimal | None
    median_pf_unbounded: bool
    profitable_fold_share: Decimal | None
    # Скільки перших фолдів G1 пропустив як прогрів правила входу (рішення 0024). Умови фолдів — без них.
    warmup_folds: int = 0

    @model_validator(mode="after")
    def _match(self) -> GateDecision:
        if self.passed != (not self.reasons):
            raise ValueError("passed не збігається з reasons")
        if self.n_trials < 1 or self.n_trades < 0 or self.warmup_folds < 0:
            raise ValueError("лічильник Gate G1")
        for name, value in (("dsr", self.dsr), ("pbo", self.pbo)):
            if value is not None:
                require_decimal(name, value, non_negative=True)
                if value > 1:
                    raise ValueError(f"{name} більший за 1")
        if self.median_pf is not None:
            require_decimal("median_pf", self.median_pf, non_negative=True)
        if self.profitable_fold_share is not None:
            require_decimal("profitable_fold_share", self.profitable_fold_share, non_negative=True)
            if self.profitable_fold_share > 1:
                raise ValueError("частка фолдів більша за 1")
        return self


class DsrEstimate(FrozenModel):
    """DSR і з чого він порахований.

    `n_obs` — довжина ряду кандидата (T; у G1 — доби); `benchmark_sharpe` — SR*, очікуваний максимум з N спроб без
    переваги. `error_inflation` — у скільки разів дисперсія оцінки Sharpe більша, ніж за незалежних діб (≥ 1).
    Sharpe і SR* — на одне спостереження ряду, не річні.
    """

    dsr: Decimal | None
    n_trials: int
    n_obs: int
    benchmark_sharpe: Decimal | None
    error_inflation: Decimal | None

    @model_validator(mode="after")
    def _counts(self) -> DsrEstimate:
        if self.n_trials < 1 or self.n_obs < 0:
            raise ValueError("лічильники DSR")
        return self


class PboEstimate(FrozenModel):
    """PBO і з чого він порахований.

    `span_*` — walk-forward кандидата, обрізаний до кратної блокам кількості діб; коротший за 2 доби
    на блок — відрізка немає і PBO не рахується. `n_strategies` — спроб, що змагались хоч в одному
    розбитті; `n_splits` — розбиттів, де змагались щонайменше дві.
    """

    pbo: Decimal | None
    n_strategies: int
    n_splits: int
    span_from_ms: int | None
    span_to_ms: int | None

    @model_validator(mode="after")
    def _span(self) -> PboEstimate:
        if self.n_strategies < 0 or self.n_splits < 0:
            raise ValueError("лічильники PBO від'ємні")
        if (self.span_from_ms is None) != (self.span_to_ms is None):
            raise ValueError("відрізок PBO має обидві межі або жодної")
        if self.pbo is not None and (self.n_strategies < 2 or self.n_splits < 1):
            raise ValueError("PBO без суперника")
        return self


class TrialSeries(FrozenModel):
    """Ряд спроби для DSR і PBO: R, час входу кожної угоди і відрізок walk-forward, який спроба покрила.

    Відрізок — від початку першого тесту до кінця останнього записаного фолду. Спроба без фолдів
    (`FAILED`/`PRUNED` з порожнім префіксом) відрізка не має: у PBO не змагається, у N для DSR — так.
    """

    returns: tuple[Decimal, ...]
    entry_ms: tuple[int, ...]
    covered_from_ms: int | None
    covered_to_ms: int | None

    @model_validator(mode="after")
    def _shape(self) -> TrialSeries:
        if len(self.returns) != len(self.entry_ms):
            raise ValueError("довжини R і часу входу різні")
        for value in self.returns:
            require_decimal("r", value)
        if (self.covered_from_ms is None) != (self.covered_to_ms is None):
            raise ValueError("відрізок спроби має обидві межі або жодної")
        if self.covered_from_ms is None or self.covered_to_ms is None:
            if self.returns:
                raise ValueError("угоди без відрізка walk-forward")
            return self
        if self.covered_from_ms < 0 or self.covered_to_ms <= self.covered_from_ms:
            raise ValueError("відрізок спроби порожній або від'ємний")
        previous = self.covered_from_ms
        for entry in self.entry_ms:
            if entry < self.covered_from_ms or entry >= self.covered_to_ms:
                raise ValueError("час входу поза відрізком спроби")
            if entry < previous:
                raise ValueError("час входу не в порядку фолдів")
            previous = entry
        return self


# Ряд без угод і відрізка: так у PBO виглядає позначена недійсною спроба і опорний бейзлайн.
_NO_SERIES = TrialSeries(returns=(), entry_ms=(), covered_from_ms=None, covered_to_ms=None)


def pbo_competitor(series: TrialSeries, *, compete: bool) -> TrialSeries:
    """Ряд для матриці PBO. `compete=False` лишає спробу в списку (і в N), але без відрізка.

    Так само з PBO випадає позначена недійсною спроба. Опорний бейзлайн випадає з тієї ж
    причини: він покриває відрізок і завжди нижче обраного правила, тож занижує PBO (рішення 0016).
    На DSR це не впливає: там важить лише кількість спроб.
    """
    if type(series) is not TrialSeries:
        raise TypeError("очікувався TrialSeries")
    if type(compete) is not bool:
        raise TypeError("compete має бути bool")
    return series if compete else _NO_SERIES


@dataclass(frozen=True, slots=True)
class _PathPf:
    value: Decimal | None
    infinite: bool


def parse_oos_results(raw: Sequence[object]) -> tuple[Decimal, ...]:
    """Ряд R із журналу. Лише рядки `Decimal`: float у JSON втратив би хвіст."""
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise TypeError("oos_results має бути послідовністю")
    parsed: list[Decimal] = []
    for item in raw:
        parsed.append(_decimal_text(item))
    return tuple(parsed)


def _past_only_rule(rule: Mapping[str, Any], fold: Mapping[str, Any], index: int) -> bool:
    """Правило фолду `index` підігнане лише на минулих фолдах і з мітками, що закінчились до його тесту."""
    if not isinstance(rule.get("method"), str):
        return False
    fitted_on = rule.get("fit_on_folds")
    if not isinstance(fitted_on, list) or not fitted_on:
        return False
    if any(type(item) is not int or not 0 <= item < index for item in fitted_on):
        return False
    if fitted_on != sorted(set(fitted_on)):
        return False
    label_end = rule.get("label_end_ms")
    test_start = fold.get("test_start_ms")
    return type(label_end) is int and type(test_start) is int and label_end < test_start


def trial_series_from_journal(
    oos_results: Sequence[object],
    oos_entry_ms: Sequence[object],
    metrics: Mapping[str, Any],
    *,
    warmup: int = 0,
) -> TrialSeries:
    """Ряд спроби з журналу. Рядок без часу кожної угоди (до міграції 0005) — відмова, а не пропуск.

    `warmup` — скільки перших фолдів прогріву правила входу (`warmup_folds`): відрізок спроби в PBO
    починається з першого оціненого фолду, а доби прогріву — пропуски, а не нулі (рішення 0024).
    """
    if type(warmup) is not int or isinstance(warmup, bool) or warmup < 0:
        raise ValueError("warmup має бути невід'ємний int")
    returns = parse_oos_results(oos_results)
    if not isinstance(oos_entry_ms, Sequence) or isinstance(oos_entry_ms, (str, bytes)):
        raise TypeError("oos_entry_ms має бути послідовністю")
    entries: list[int] = []
    for item in oos_entry_ms:
        if type(item) is not int:
            raise ValueError("час входу має бути int мс")
        entries.append(item)
    if len(entries) != len(returns):
        raise ValueError("у спроби немає часу входу кожної угоди (рядок до міграції 0005)")
    folds = metrics.get("folds")
    if not isinstance(folds, list):
        raise ValueError("у спроби немає списку фолдів")
    if not folds:
        return TrialSeries(
            returns=returns,
            entry_ms=tuple(entries),
            covered_from_ms=None,
            covered_to_ms=None,
        )
    if warmup >= len(folds):
        raise ValueError("прогрів поглинув усі фолди спроби")
    first, last = folds[warmup], folds[-1]
    if not isinstance(first, Mapping) or not isinstance(last, Mapping):
        raise ValueError("фолд журналу не об'єкт")
    start = first.get("test_start_ms")
    end = last.get("test_end_ms")
    if type(start) is not int or type(end) is not int:
        raise ValueError("межі тесту фолду мають бути int мс")
    return TrialSeries(
        returns=returns,
        entry_ms=tuple(entries),
        covered_from_ms=start,
        covered_to_ms=end,
    )


def r_profit_factor(returns: Sequence[Decimal]) -> Decimal | None:
    """PF за R. None, якщо від'ємних R немає: ділити на нуль не можна."""
    with localcontext(_CONTEXT):
        checked = _decimal_returns(returns)
        if not any(value < 0 for value in checked):
            return None
        return _classify(checked).value


def loss_streak(returns: Sequence[Decimal]) -> int:
    """Найдовша серія збитків. Нуль її не подовжує і не скидає — як `next_consecutive_losses`."""
    streak = 0
    longest = 0
    for value in _decimal_returns(returns):
        streak = next_consecutive_losses(streak, value)
        if streak > longest:
            longest = streak
    return longest


def block_bootstrap_pf(
    trades: Sequence[BacktestTrade],
    *,
    n_replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    seed: int,
    confidence: Decimal = DEFAULT_CONFIDENCE,
) -> BlockBootstrapPf:
    """Довірчий інтервал PF. Той самий перебір тижнів, що й коридор."""
    require_decimal("confidence", confidence)
    if confidence <= 0 or confidence >= 1:
        raise ValueError("confidence поза (0, 1)")
    with localcontext(_CONTEXT):
        blocks = _week_blocks(trades)
        observed_returns = tuple(value for block in blocks for value in block)
        paths = _resample(blocks, n_replicates=n_replicates, seed=seed)
        samples = [_classify(path) for path in paths]
        low_q = (Decimal(1) - confidence) / 2
        high_q = Decimal(1) - low_q
        lower = _pf_percentile(samples, low_q, lower=True)
        upper = _pf_percentile(samples, high_q, lower=False)
        observed = _classify(observed_returns)
        has_loss = any(value < 0 for value in observed_returns)
        return BlockBootstrapPf(
            observed=None if observed.infinite or not has_loss else observed.value,
            observed_no_losses=observed.infinite,
            lower=None if lower.infinite else lower.value,
            upper=None if upper.infinite else upper.value,
            lower_no_losses=lower.infinite,
            upper_no_losses=upper.infinite,
            n_replicates=n_replicates,
            n_blocks=len(blocks),
            n_trades=len(observed_returns),
            confidence=confidence,
        )


def live_corridor(
    trades: Sequence[BacktestTrade],
    *,
    n_replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    seed: int,
) -> LiveCorridor:
    """Для кожного N — 5-й перцентиль сумарного R після N угод. Серія збитків — зі зразка, не з перебору."""
    with localcontext(_CONTEXT):
        blocks = _week_blocks(trades)
        observed = tuple(value for block in blocks for value in block)
        paths = _resample(blocks, n_replicates=n_replicates, seed=seed)
        totals = [_cumulative(path) for path in paths]
        p5 = tuple(_percentile([row[index] for row in totals], CORRIDOR_QUANTILE) for index in range(len(observed)))
        return LiveCorridor(
            n_trades=tuple(range(1, len(observed) + 1)),
            p5_cum_r=p5,
            max_loss_streak=loss_streak(observed),
        )


def corridor_payload(corridor: LiveCorridor) -> dict[str, Any]:
    """`live_corridor` для метаданих: R рядком Decimal, без float."""
    if type(corridor) is not LiveCorridor:
        raise TypeError("коридор має бути LiveCorridor")
    return {
        "n_trades": list(corridor.n_trades),
        "p5_cum_r": [format(value, "f") for value in corridor.p5_cum_r],
        "max_loss_streak": corridor.max_loss_streak,
    }


def return_moments(returns: Sequence[Decimal]) -> ReturnMoments | None:
    """Моменти ряду R. None, якщо спостережень менше 4 або всі однакові."""
    values = _float_returns(returns)
    # Порівнюються самі Decimal: середнє однакових float відрізняється від них на останній знак, і дисперсія
    # вийшла б ~1e-32 замість нуля, а Sharpe — величезним.
    moments = None if len(set(returns)) < 2 else _moments(values)
    if moments is None:
        return None
    sharpe, skew, kurt = moments
    return ReturnMoments(
        sharpe=_moment_decimal(sharpe),
        skewness=_moment_decimal(skew),
        kurtosis=_moment_decimal(kurt),
        n_obs=len(returns),
    )


def daily_returns(series: TrialSeries) -> tuple[Decimal, ...]:
    """Сума R угод за добою входу на відрізку спроби; доба без угод — 0 (рішення 0066).

    Сітка — від початку відрізка, як у матриці PBO. Остання неповна доба теж рахується: жодна угода не
    губиться. Без відрізка (спроба без фолдів, недійсна) ряд порожній.
    """
    if type(series) is not TrialSeries:
        raise TypeError("очікувався TrialSeries")
    if series.covered_from_ms is None or series.covered_to_ms is None:
        return ()
    start = series.covered_from_ms
    sums = [Decimal(0)] * -(-(series.covered_to_ms - start) // DAY_MS)
    with localcontext(_CONTEXT):
        for value, entry in zip(series.returns, series.entry_ms, strict=True):
            sums[(entry - start) // DAY_MS] += value
    return tuple(sums)


def deflated_sharpe(returns: Sequence[Decimal], *, n_trials: int) -> DsrEstimate:
    """Імовірність, що Sharpe спроби вищий за очікуваний максимум з `n_trials` спроб без переваги, і з чого вона.

    Формули — Bailey & López de Prado (2014). Розкид Sharpe між спробами — не вибірковий, а похибка однієї оцінки
    за нульового справжнього Sharpe: `λ/(T−1)`, де T — довжина ряду, λ ≥ 1 — поправка на залежність сусідніх діб
    (`_error_inflation`). Та сама λ — у знаменнику PSR (рішення 0066). Результати інших спроб планку не змінюють,
    лише їхня кількість. `n_trials` — усі спроби журналу (рішення 0026), включно з `FAILED`,
    `PRUNED`, бейзлайнами й позначеними недійсними. G1 передає добовий ряд (`daily_returns`).
    """
    if type(n_trials) is not int or isinstance(n_trials, bool) or n_trials < 1:
        raise ValueError("n_trials має бути ціле ≥ 1")
    candidate = _float_returns(returns)
    moments = None if len(set(returns)) < 2 else _moments(candidate)
    if moments is None:
        return DsrEstimate(
            dsr=None, n_trials=n_trials, n_obs=len(candidate), benchmark_sharpe=None, error_inflation=None
        )
    sharpe, skew, kurt = moments
    inflation = _error_inflation(candidate)
    # Одна спроба — вибору немає: SR* = 0.
    benchmark = _selection_benchmark(n_trials, inflation / (len(candidate) - 1))
    probability = _psr(sharpe, benchmark, len(candidate), skew, kurt, error_inflation=inflation)
    return DsrEstimate(
        dsr=None if probability is None else _probability(probability),
        n_trials=n_trials,
        n_obs=len(candidate),
        benchmark_sharpe=_moment_decimal(benchmark),
        error_inflation=_moment_decimal(inflation),
    )


def deflated_sharpe_ratio(returns: Sequence[Decimal], *, n_trials: int) -> Decimal | None:
    """Лише DSR з `deflated_sharpe`."""
    return deflated_sharpe(returns, n_trials=n_trials).dsr


def pbo_estimate(
    trials: Sequence[TrialSeries],
    *,
    candidate_index: int,
    n_blocks: int = CSCV_BLOCKS,
    bin_ms: int = DAY_MS,
) -> PboEstimate:
    """PBO методом CSCV за часом з пропусками і з чого він (рішення 0014).

    Відрізок — walk-forward кандидата, повні доби, кратні `n_blocks`, не менше двох на блок. Рядок
    матриці — доба (`bin_ms`), значення — сума R угод з входом у неї. Змагається кожна спроба лінії,
    будь-якого стану і геометрії, на добах, які повністю покрила; решта діб у неї — пропуски, а не
    нулі. У розбитті спроба змагається, лише якщо має щонайменше дві доби в кожній половині. Тож
    жодна спроба не звужує вікно і не виключає суперників. `pbo` — None, якщо відрізка немає або
    ні в одному розбитті не змагались двоє.
    """
    blocks_ok = type(n_blocks) is int and not isinstance(n_blocks, bool)
    if not blocks_ok or not 2 <= n_blocks <= CSCV_BLOCKS or n_blocks % 2 != 0:
        raise ValueError("число блоків CSCV парне від 2 до 16")
    if type(bin_ms) is not int or isinstance(bin_ms, bool) or bin_ms < 1:
        raise ValueError("bin_ms має бути int ≥ 1")
    if not isinstance(trials, Sequence) or isinstance(trials, (str, bytes)) or not trials:
        raise ValueError("немає рядів для PBO")
    _sequence("trials", trials, TrialSeries)
    if type(candidate_index) is not int or isinstance(candidate_index, bool):
        raise ValueError("candidate_index має бути int")
    if candidate_index < 0 or candidate_index >= len(trials):
        raise ValueError("candidate_index поза рядами")
    candidate = trials[candidate_index]
    empty = PboEstimate(pbo=None, n_strategies=0, n_splits=0, span_from_ms=None, span_to_ms=None)
    if candidate.covered_from_ms is None or candidate.covered_to_ms is None:
        return empty
    start = candidate.covered_from_ms
    usable = ((candidate.covered_to_ms - start) // bin_ms // n_blocks) * n_blocks
    if usable < 2 * n_blocks:
        return empty
    span_to = start + usable * bin_ms
    with localcontext(_CONTEXT):
        binned = [_binned(series, start, bin_ms, usable) for series in trials]
    kept = [(values, present) for values, present in binned if present.any()]
    fraction, n_strategies, n_splits = _cscv_fraction(
        np.column_stack([values for values, _present in kept]),
        np.column_stack([present for _values, present in kept]),
        n_blocks,
    )
    return PboEstimate(
        pbo=None if fraction is None else _probability(fraction),
        n_strategies=n_strategies,
        n_splits=n_splits,
        span_from_ms=start,
        span_to_ms=span_to,
    )


def probability_of_backtest_overfitting(
    trials: Sequence[TrialSeries],
    *,
    candidate_index: int,
    n_blocks: int = CSCV_BLOCKS,
    bin_ms: int = DAY_MS,
) -> Decimal | None:
    """Лише PBO з `pbo_estimate`."""
    return pbo_estimate(trials, candidate_index=candidate_index, n_blocks=n_blocks, bin_ms=bin_ms).pbo


def fold_outcome_from_report(report: BacktestReport, *, below_min_trades: bool) -> FoldOutcome:
    """Фолд стресу (чи будь-якого прогону) з `run_backtest`: сигнали — з журналу рішень прогону."""
    if type(report) is not BacktestReport:
        raise TypeError("очікувався BacktestReport")
    if type(below_min_trades) is not bool:
        raise TypeError("below_min_trades має бути bool")
    return FoldOutcome(
        n_trades=report.metrics.n_trades,
        n_signals=report.n_signals,
        total_net_usd=report.metrics.total_net_usd,
        profit_factor=report.metrics.profit_factor,
        below_min_trades=below_min_trades,
        cost_factor=report.cost_factor,
    )


def total_net(values: Iterable[Decimal]) -> Decimal:
    """Сума чистих результатів у `_CONTEXT`, а не в контексті потоку.

    Прогін (`MetaRun`) і G1 мають рахувати однаково: CCXT перемикає округлення потоку на HALF_UP,
    і тоді рівний правилу фільтр «вигравав» би на останньому знаку (рішення 0017).
    """
    with localcontext(_CONTEXT):
        return sum(values, Decimal(0))


def fold_outcomes_from_metrics(metrics: Mapping[str, Any]) -> tuple[FoldOutcome, ...]:
    """Фолди спроби з журналу: торговий символ, не пул усіх символів."""
    folds = metrics.get("folds")
    if not isinstance(folds, list):
        raise ValueError("у спроби немає списку фолдів")
    return tuple(_fold_outcome(fold) for fold in folds)


def loosened_thresholds(thresholds: GateThresholds) -> tuple[str, ...]:
    """Назви порогів, слабших за ТЗ §5А.10. Сильніші й рівні сюди не потрапляють."""
    default = GateThresholds()
    names = [
        name
        for name in (
            "median_pf_min",
            "profitable_fold_share",
            "min_trades_per_fold",
            "min_oos_trades",
            "min_evaluated_folds",
            "stress_median_pf_min",
            "dsr_min",
        )
        if getattr(thresholds, name) < getattr(default, name)
    ]
    if thresholds.pbo_max > default.pbo_max:
        names.append("pbo_max")
    return tuple(names)


def evaluate_gate(
    *,
    label_type: str,
    folds: Sequence[FoldOutcome],
    stress: Sequence[FoldOutcome],
    dsr: Decimal | None,
    pbo: Decimal | None,
    n_trials: int,
    unfiltered_total_net: Decimal | None = None,
    scored_unfiltered_total_net: Decimal | None = None,
    thresholds: GateThresholds | None = None,
) -> GateDecision:
    """Gate G1 на walk-forward торгового символу. Hold-out у ці фолди не входить.

    «Не руйнується при подвоєнні витрат» — стрес із `cost_factor` 2 на тих самих сигналах (`n_signals`),
    медіана PF ≥ 1 і сумарний чистий результат > 0. Для `meta` фільтр має бути строго кращим за сумою
    `total_net_usd` за обидва правила без фільтра: усе правило (`unfiltered_total_net`) і правило лише на
    сигналах, які модель оцінила (`scored_unfiltered_total_net`, рішення 0017). Немає хоча б одного —
    відмова. Для `direct` і `rule_only` це порівняння не діє.
    """
    if label_type not in LABEL_TYPES:
        raise ValueError("невідомий label_type")
    if type(n_trials) is not int or isinstance(n_trials, bool) or n_trials < 1:
        raise ValueError("n_trials має бути ціле ≥ 1")
    limits = thresholds if thresholds is not None else GateThresholds()
    _sequence("folds", folds, FoldOutcome)
    _sequence("stress", stress, FoldOutcome)
    if dsr is not None:
        require_decimal("dsr", dsr)
    if pbo is not None:
        require_decimal("pbo", pbo)
    if unfiltered_total_net is not None:
        require_decimal("unfiltered_total_net", unfiltered_total_net)
    if scored_unfiltered_total_net is not None:
        require_decimal("scored_unfiltered_total_net", scored_unfiltered_total_net)
    with localcontext(_CONTEXT):
        return _decide(
            label_type=label_type,
            folds=tuple(folds),
            stress=tuple(stress),
            dsr=dsr,
            pbo=pbo,
            n_trials=n_trials,
            unfiltered_total_net=unfiltered_total_net,
            scored_unfiltered_total_net=scored_unfiltered_total_net,
            thresholds=limits,
        )


def entry_rule_evaluated(params: Any) -> bool:
    """Спроба оцінена правилом входу рецепта лише минулими фолдами і несе саме правило (рішення 0024).

    Однаково для `meta` і `direct`. Стара перехресна позначка `decision_cross_fold` (рішення 0020: калібрування
    і на пізніших фолдах) не приймається: її оцінку завищували канали з майбутнього.
    """
    if not isinstance(params, Mapping) or not isinstance(params.get("decision"), Mapping):
        return False
    return params.get("entry_evaluation") == ENTRY_EVALUATION_PAST_FOLDS


def warmup_folds(params: Any, metrics: Any) -> int | None:
    """Скільки перших фолдів спроби — прогрів правила входу, якщо журнал це доводить (рішення 0024). Інакше `None`.

    Доведено, коли: позначка `past_folds`; `entry_rules` — по запису на кожен фолд журналу, по порядку;
    фолди `< ENTRY_RULE_WARMUP_FOLDS` без правила (`method` = `None`, `fit_on_folds` = `[]`) і без жодного
    сигналу й угоди торгового символу; правило кожного наступного фолду k підігнане лише на фолдах `< k`
    (`fit_on_folds` — фолди самого пулу, непорожньо) і з кінцем міток пулу (`label_end_ms`) строго до початку тесту
    фолду k у журналі; оцінених фолдів хоча б один. Так спроба не може оголосити прогрівом незручні фолди чи фолд з
    угодами, а правило — бачити тест, який оцінює.
    """
    if not isinstance(params, Mapping) or params.get("entry_evaluation") != ENTRY_EVALUATION_PAST_FOLDS:
        return None
    rules = params.get("entry_rules")
    folds = metrics.get("folds") if isinstance(metrics, Mapping) else None
    if not isinstance(rules, list) or not isinstance(folds, list) or len(rules) != len(folds):
        return None
    if len(folds) <= ENTRY_RULE_WARMUP_FOLDS:
        return None
    for index, (rule, fold) in enumerate(zip(rules, folds, strict=True)):
        if not isinstance(rule, Mapping) or not isinstance(fold, Mapping):
            return None
        position = rule.get("fold_index")
        if type(position) is not int or position != index:
            return None
        fitted_on = rule.get("fit_on_folds")
        if index < ENTRY_RULE_WARMUP_FOLDS:
            if rule.get("method") is not None or fitted_on != []:
                return None
            trading = fold.get("trading")
            numbers = trading.get("metrics") if isinstance(trading, Mapping) else None
            if not isinstance(trading, Mapping) or not isinstance(numbers, Mapping):
                return None
            if trading.get("n_signals") != 0 or numbers.get("n_trades") != 0:
                return None
        elif not _past_only_rule(rule, fold, index):
            return None
    return ENTRY_RULE_WARMUP_FOLDS


@dataclass(frozen=True, slots=True)
class _ScopedEstimates:
    """DSR і PBO кандидата за лінією і за журналом; у G1 іде гірша з двох (рішення 0026, рев'ю T2.21).

    DSR залежить від решти спроб лише через N, тож гірша оцінка — завжди журнал (рішення 0066); лінія — для запису.
    PBO за журналом може бути м'якшим: систематично збиткові суперники тягнуть донизу медіану OOS (як бейзлайни в
    рішенні 0016). Тому береться максимум PBO; оцінка, якої немає (`None`), не обирається, поки є інша.
    """

    pbo_detail: PboEstimate
    pbo_scope: str
    line_dsr: DsrEstimate
    journal_dsr: DsrEstimate
    line_pbo: PboEstimate
    journal_pbo: PboEstimate

    @property
    def dsr_detail(self) -> DsrEstimate:
        """Оцінка DSR, що йде в G1."""
        return self.journal_dsr

    def payload(self) -> dict[str, Any]:
        return {
            "line": {
                "n_trials": self.line_dsr.n_trials,
                "dsr": self.line_dsr.dsr,
                "pbo": self.line_pbo.pbo,
                "pbo_strategies": self.line_pbo.n_strategies,
            },
            "journal": {
                "n_trials": self.journal_dsr.n_trials,
                "dsr": self.journal_dsr.dsr,
                "pbo": self.journal_pbo.pbo,
                "pbo_strategies": self.journal_pbo.n_strategies,
            },
        }


def _worse_scope(
    competing: Sequence[TrialSeries],
    *,
    candidate_index: int,
    in_line: Sequence[bool],
) -> _ScopedEstimates:
    """Оцінки DSR і PBO: лише спроби лінії кандидата і всі спроби журналу (рішення 0026).

    `competing` — ряди всіх спроб журналу для PBO; їхня кількість — N. DSR кандидата — за добу (рішення 0066).
    """
    if len(in_line) != len(competing) or not in_line[candidate_index]:
        raise ValueError("лінії спроб не узгоджені з кандидатом")
    candidate = competing[candidate_index]
    # Доби без угод роблять добовий ряд довгим і непостійним, але менше чотирьох угод або однакові R оцінки не
    # дають, як і на угоду: DSR — `None`, G1 відмовляє.
    daily = () if return_moments(candidate.returns) is None else daily_returns(candidate)
    indexes = [index for index, flag in enumerate(in_line) if flag]
    journal_pbo = pbo_estimate(competing, candidate_index=candidate_index)
    line_pbo = pbo_estimate([competing[index] for index in indexes], candidate_index=indexes.index(candidate_index))
    # Нічия — журнал (той самий результат, повніший опис).
    pbo_scope = "journal"
    if line_pbo.pbo is not None and (journal_pbo.pbo is None or line_pbo.pbo > journal_pbo.pbo):
        pbo_scope = "line"
    return _ScopedEstimates(
        pbo_detail=line_pbo if pbo_scope == "line" else journal_pbo,
        pbo_scope=pbo_scope,
        line_dsr=deflated_sharpe(daily, n_trials=len(indexes)),
        journal_dsr=deflated_sharpe(daily, n_trials=len(competing)),
        line_pbo=line_pbo,
        journal_pbo=journal_pbo,
    )


@dataclass(frozen=True, slots=True)
class _G1:
    """Результат перевірки G1 однієї спроби. Нічого не пише; `open_holdout_after_gate` бере з нього все."""

    experiment: Experiment
    trial: ExperimentTrial
    stored: dict[str, Any]
    series: list[TrialSeries]
    invalid: dict[int, TrialInvalidation]
    baseline: set[int]
    effective: GateThresholds
    dsr_detail: DsrEstimate
    pbo_detail: PboEstimate
    dsr: Decimal | None
    pbo: Decimal | None
    scoped: _ScopedEstimates
    checked_stress: tuple[FoldOutcome, ...]
    unfiltered_total_net: Decimal | None
    scored_unfiltered_total_net: Decimal | None
    decision: GateDecision
    journal_max_trial_id: int


async def _evaluate_g1(
    session: AsyncSession,
    *,
    experiment_id: str,
    trial_id: int,
    model_version: str | None,
    stress: Sequence[FoldOutcome] | None,
    thresholds: GateThresholds | None,
) -> _G1:
    """Gate G1 для спроби без запису в БД. `model_version=None` — перегляд без перевірки моделі допуску."""
    if type(trial_id) is not int or isinstance(trial_id, bool):
        raise ValueError("trial_id має бути int")
    limits = thresholds if thresholds is not None else GateThresholds()
    experiment, trial, rows, lines = await _load_candidate(session, experiment_id, trial_id)
    if model_version is not None:
        await _check_model(session, model_version, experiment)
    invalid = await _invalidations(session, [row.id for row in rows])
    if trial.id in invalid:
        raise ValueError("спроба позначена недійсною і не буває кандидатом")
    if is_reference_baseline(trial.params):
        raise ValueError("опорний бейзлайн не буває кандидатом Gate G1")
    if experiment.label_type != "meta" and _is_meta_trial(trial.params):
        # Інакше спроба meta, записана в `direct` / `rule_only`, обійшла б порівняння з правилом (рішення 0017).
        raise ValueError("спроба meta-моделі в експерименті іншого label_type не буває кандидатом")
    if experiment.label_type == "direct" and not _is_direct_trial(trial.params):
        raise ValueError("спроба не прямого прогнозу в експерименті direct не буває кандидатом")
    if experiment.label_type != "direct" and _is_direct_trial(trial.params):
        # Симетрично до meta: спроба direct у meta- чи rule_only-експерименті не буває кандидатом (рішення 0022).
        raise ValueError("спроба direct в експерименті іншого label_type не буває кандидатом")
    stored = experiment.params.get("validation")
    if not isinstance(stored, dict):
        raise SplitLeakError("в експерименту немає розбивки")
    split_min = stored.get("min_trades_per_fold")
    if type(split_min) is not int or isinstance(split_min, bool) or split_min < 1:
        raise SplitLeakError("у розбивці немає min_trades_per_fold")
    effective = limits.model_copy(update={"min_trades_per_fold": max(limits.min_trades_per_fold, split_min)})
    # Прогрів правила входу (рішення 0024): доведений журналом — доби прогріву в PBO пропуски, а фолди не входять
    # в умови G1. Не доведений — для meta/direct відмова `G1_ENTRY_RULE` нижче, а відрізок — від першого фолду.
    warmups = {row.id: warmup_folds(row.params, row.metrics) for row in rows}
    series = [
        trial_series_from_journal(row.oos_results, row.oos_entry_ms, row.metrics, warmup=warmups[row.id] or 0)
        for row in rows
    ]
    proven = warmups[trial.id] if experiment.label_type in ("meta", "direct") else 0
    skip = proven or 0
    # Недійсна спроба і бейзлайн лишаються в N, але без відрізка PBO: бейзлайн завжди програє і занижує оцінку.
    baseline = {row.id for row in rows if is_reference_baseline(row.params)}
    competing = [
        pbo_competitor(item, compete=row.id not in invalid and row.id not in baseline)
        for row, item in zip(rows, series, strict=True)
    ]
    candidate_index = next(index for index, row in enumerate(rows) if row.id == trial.id)
    # Кандидат не буває недійсним чи бейзлайном (відмови вище), тож його ряд у `competing` повний.
    scoped = _worse_scope(
        competing,
        candidate_index=candidate_index,
        in_line=[lines.get(row.experiment_id) == experiment.research_line for row in rows],
    )
    dsr_detail, pbo_detail = scoped.dsr_detail, scoped.pbo_detail
    dsr = dsr_detail.dsr
    pbo = pbo_detail.pbo
    folds = fold_outcomes_from_metrics(trial.metrics)[skip:]
    checked_stress: tuple[FoldOutcome, ...] = () if stress is None else tuple(stress)
    unfiltered_total_net: Decimal | None = None
    scored_unfiltered_total_net: Decimal | None = None
    if experiment.label_type == "meta":
        # Числа викликача не годяться: однакові «обидва правила» або стрес іншого прогону з тими самими
        # n_signals обійшли б G1. Звіти в журналі перевірені угодами при записі (рішення 0017).
        unfiltered_total_net, scored_unfiltered_total_net, recorded = _journal_meta_runs(trial.metrics, skip=skip)
        # Стрес викликача звіряється з усім журналом (разом із прогрівом), у G1 іде лише оцінена частина.
        if stress is not None and checked_stress != recorded:
            recorded = None
        checked_stress = () if recorded is None else recorded[skip:]
    elif experiment.label_type == "direct":
        # Стрес прямого прогнозу — з журналу (T2.13); переданий викликачем має збігатися з ним.
        recorded_direct = _journal_direct_stress(trial.metrics)
        if stress is not None and checked_stress != recorded_direct:
            recorded_direct = None
        checked_stress = () if recorded_direct is None else recorded_direct[skip:]
    decision = evaluate_gate(
        label_type=experiment.label_type,
        folds=folds,
        stress=checked_stress,
        dsr=dsr,
        pbo=pbo,
        n_trials=len(series),
        unfiltered_total_net=unfiltered_total_net,
        scored_unfiltered_total_net=scored_unfiltered_total_net,
        thresholds=effective,
    )
    decision = decision.model_copy(update={"warmup_folds": skip})
    if experiment.label_type in ("meta", "direct") and (not entry_rule_evaluated(trial.params) or proven is None):
        # Угоди відібрані `keep(0.5)`, правила входу немає, воно оцінене не лише минулими фолдами, або журнал не
        # доводить прогрів: G1 оцінив би не те правило, що піде в модель допуску і live (рішення 0020, 0024).
        # Відмова, а не тихий пропуск.
        decision = decision.model_copy(update={"passed": False, "reasons": (*decision.reasons, G1_ENTRY_RULE)})
    return _G1(
        experiment=experiment,
        trial=trial,
        stored=stored,
        series=series,
        invalid=invalid,
        baseline=baseline,
        effective=effective,
        dsr_detail=dsr_detail,
        pbo_detail=pbo_detail,
        dsr=dsr,
        pbo=pbo,
        scoped=scoped,
        checked_stress=checked_stress,
        unfiltered_total_net=unfiltered_total_net,
        scored_unfiltered_total_net=scored_unfiltered_total_net,
        decision=decision,
        journal_max_trial_id=max(row.id for row in rows),
    )


@dataclass(frozen=True, slots=True)
class G1Preview:
    """Перегляд G1: рішення і числа, без відкриття hold-out і без запису. `passed` не відкриває hold-out.

    `loosened` — пороги, слабші за ТЗ (`loosened_thresholds`), як їх запише відкриття. З ними G1 може
    пройти, але `CANDIDATE` — ні: людина має бачити це до відкриття.

    `thresholds`, `folds`, `stress` і обидва правила без фільтра — ті самі об'єкти, з яких `evaluate_gate` склав
    рішення (оцінені фолди без прогріву, мінімум угод фолду піднятий до розбивки). Їх показує ML Studio (T6.13),
    щоб числа поруч із порогом не рахувались удруге іншим кодом.

    `quality` — AUC і різниця ймовірностей кожного фолду, і прогрівного (рішення 0066): для звіту людині, у
    рішення G1 не входить.
    """

    trial_id: int
    decision: GateDecision
    dsr: Decimal | None
    pbo: Decimal | None
    n_trials: int
    loosened: tuple[str, ...] = ()
    thresholds: GateThresholds | None = None
    folds: tuple[FoldOutcome, ...] = ()
    stress: tuple[FoldOutcome, ...] = ()
    unfiltered_total_net: Decimal | None = None
    scored_unfiltered_total_net: Decimal | None = None
    quality: tuple[FoldQuality | None, ...] = ()


async def preview_gate_g1(
    session: AsyncSession,
    *,
    experiment_id: str,
    trial_id: int,
    stress: Sequence[FoldOutcome] | None = None,
    thresholds: GateThresholds | None = None,
) -> G1Preview:
    """Перевірити G1 так само, як `open_holdout_after_gate`, але нічого не записати.

    Цикл T2.12 кличе це, щоб показати людині DSR, PBO, N і причини. Відкриття — лише окремим викликом
    `open_holdout_after_gate`, яке ставить людина.
    """
    ev = await _evaluate_g1(
        session,
        experiment_id=experiment_id,
        trial_id=trial_id,
        model_version=None,
        stress=stress,
        thresholds=thresholds,
    )
    return G1Preview(
        trial_id=ev.trial.id,
        decision=ev.decision,
        dsr=ev.dsr,
        pbo=ev.pbo,
        n_trials=len(ev.series),
        loosened=loosened_thresholds(ev.effective),
        thresholds=ev.effective,
        folds=fold_outcomes_from_metrics(ev.trial.metrics)[ev.decision.warmup_folds :],
        stress=ev.checked_stress,
        unfiltered_total_net=ev.unfiltered_total_net,
        scored_unfiltered_total_net=ev.scored_unfiltered_total_net,
        quality=fold_quality_from_metrics(ev.trial.metrics),
    )


# Чому hold-out експерименту не відкриється навіть після G1: ті самі перевірки, що на початку
# `open_holdout_after_gate` (рішення 0025, 0056, 0057, 0060, 0067). Коди — для перегляду в ML Studio (T6.13).
HOLDOUT_BLOCK_DERIVATIVES = "HOLDOUT_BLOCK_DERIVATIVES"
HOLDOUT_BLOCK_ORDER_FLOW = "HOLDOUT_BLOCK_ORDER_FLOW"
HOLDOUT_BLOCK_TIMEFRAME = "HOLDOUT_BLOCK_TIMEFRAME"
HOLDOUT_BLOCK_BACKTEST = "HOLDOUT_BLOCK_BACKTEST"
HOLDOUT_BLOCK_LIMITS = "HOLDOUT_BLOCK_LIMITS"
HOLDOUT_BLOCK_COSTS = "HOLDOUT_BLOCK_COSTS"
# Перевірки самої спроби (рішення 0074): рання зупинка; кандидат, записаний після першого відкриття цього вікна.
HOLDOUT_BLOCK_TREES = "HOLDOUT_BLOCK_TREES"
HOLDOUT_BLOCK_REOPEN = "HOLDOUT_BLOCK_REOPEN"
# Доказ перерахунку (рішення 0074). У `holdout_blockers` його немає: перерахунок робить людина перед самим відкриттям.
HOLDOUT_BLOCK_RECHECK = "HOLDOUT_BLOCK_RECHECK"


async def holdout_blockers(
    session: AsyncSession, experiment_id: str, *, trial_id: int | None = None
) -> tuple[str, ...]:
    """Коди перевірок, з якими `open_holdout_after_gate` відмовить, хоч G1 і пройдено. Нічого не пише й не блокує.

    Порожньо — ці перевірки відкриття не зупинять (G1, ліміт відкриттів і модель допуску перевіряються окремо).
    Із `trial_id` — ще й перевірки самої спроби: рання зупинка й порядок другого відкриття (рішення 0074).
    """
    blockers: list[str] = []
    for code, check in (
        (HOLDOUT_BLOCK_DERIVATIVES, _require_not_derivatives_research),
        (HOLDOUT_BLOCK_ORDER_FLOW, _require_not_order_flow_research),
        (HOLDOUT_BLOCK_TIMEFRAME, _require_one_hour_line_experiment),
        (HOLDOUT_BLOCK_BACKTEST, _require_current_backtest),
        (HOLDOUT_BLOCK_LIMITS, _require_live_limits),
        (HOLDOUT_BLOCK_COSTS, _require_base_costs),
    ):
        try:
            await check(session, experiment_id)
        except ValueError:
            blockers.append(code)
    if trial_id is not None:
        for code, trial_check in (
            (HOLDOUT_BLOCK_TREES, _require_recipe_trees),
            (HOLDOUT_BLOCK_REOPEN, _require_known_before_first_opening),
        ):
            try:
                await trial_check(session, experiment_id, trial_id)
            except ValueError:
                blockers.append(code)
    return tuple(blockers)


async def _require_openable(session: AsyncSession, experiment_id: str, trial_id: int) -> None:
    """Умови експерименту й спроби, з якими допуск відмовить гарантовано: `ValueError` до будь-якого розрахунку."""
    await _require_not_derivatives_research(session, experiment_id)
    await _require_not_order_flow_research(session, experiment_id)
    await _require_one_hour_line_experiment(session, experiment_id)
    await _require_current_backtest(session, experiment_id)
    await _require_live_limits(session, experiment_id)
    await _require_base_costs(session, experiment_id)
    await _require_recipe_trees(session, experiment_id, trial_id)


async def require_before_recheck(
    session: AsyncSession, *, experiment_id: str, trial_id: int, model_version: str
) -> None:
    """Дешеві відмови відкриття до перерахунку, що триває хвилини (рішення 0074). Лише читання, без lock.

    Гарантії не дає: ті самі перевірки `open_holdout_after_gate` повторює під lock журналу.
    """
    await _require_openable(session, experiment_id, trial_id)
    await _require_known_before_first_opening(session, experiment_id, trial_id, model_version=model_version)
    experiment = (await session.execute(select(Experiment).where(Experiment.id == experiment_id))).scalar_one()
    await _check_model(session, model_version, experiment)


async def open_holdout_after_gate(
    session: AsyncSession,
    *,
    experiment_id: str,
    trial_id: int,
    model_version: str,
    proof: RecheckProof,
    thresholds: GateThresholds | None = None,
) -> RecordedOpening:
    """Відкрити hold-out експерименту, лише якщо ця COMPLETE-спроба пройшла Gate G1.

    `proof` — доказ, що перерахунок спроби з даних БД збігся з журналом (`recheck.recheck_trial`, рішення 0074). Строку
    дії він не має: рядок спроби звіряється під lock, а ряди даних після перерахунку вдруге не читаються.
    Чужий доказ або рядок, що відтоді змінився, — `ValueError` з кодом `HOLDOUT_BLOCK_RECHECK` без запису. Обходу
    немає. Людина відкриває через `recheck.open_holdout_after_recheck`.

    DSR і PBO перераховуються з поточного журналу. DSR — з добового ряду кандидата, N — усі спроби (рішення 0066).
    PBO — за часом на walk-forward кандидата, з пропусками; рядок журналу без часу угод — відмова. Запис відкриття
    показує, з чого вони: N, доби, SR*, стратегій, розбиттів і відрізок PBO.
    Позначені недійсними спроби (рішення 0015) і опорні бейзлайни (рішення 0016) лишаються в N, але в PBO не
    змагаються і кандидатом не бувають; запис відкриття їх називає. Модель відкриття має належати цьому
    експерименту (`experiment_id`, `label_type`, символ, таймфрейм): інакше тип експерименту вирішував
    би, чи порівнювати ML-фільтр з правилом. З тієї ж причини спроба з ознаками meta (`stage`, `role`,
    `comparison`) в експерименті іншого `label_type` кандидатом не буває (`ValueError`, рішення 0017).
    Відмова — `GateRejected` з рішенням
    (DSR, PBO, N усередині), без жодного запису в БД. Успіх пише відкриття з повним рішенням
    G1 (пороги, послаблені пороги, стрес, обидва правила без фільтра) і лише тоді — знімок
    `n_trials_line`, `dsr`, `pbo` на експерименті: він завжди збігається з останнім відкриттям
    цього експерименту, а спроба — `result.trial_id` того відкриття.
    Зсув hold-out сюди не входить: його робить `create_experiment` з новішим вікном.
    Для `meta` обидва правила без фільтра і стрес G1 рахує зі звітів бектесту, які `record_trial` перевірив
    і поклав у `metrics` фолду (`meta`, рішення 0017). Звітів немає або стрес доказу інший — `G1_FILTER` /
    `G1_STRESS`, без запису.
    Для `direct` стрес рахується зі звітів `metrics.folds[].direct` (T2.13), як для `meta` (рішення 0022: допуск і
    статуси direct — T2.11-розширення).
    Для `rule_only` стресу в журналі немає: його бере з доказу, де він порахований перерахунком, а не викликачем.
    `model_version` обов'язкова: `None` у `_evaluate_g1` означає перегляд без перевірки моделі, тож
    відкриття без неї відмовляє (`ValueError`) до будь-якого розрахунку.
    Експеримент без поточної семантики бектесту (`params.backtest.semantics`, рішення 0056) теж відмовляє
    (`ValueError`) до розрахунку: його спроби пораховані бектестом, що входив на свічці виходу за `open`, допуск
    їх відхилить, а відкриття hold-out незворотне.
    Експеримент дослідження правил з даних деривативів (рішення 0057: стадія `DERIVATIVES_STAGES` або правило з
    `DERIVATIVE_CANDIDATES`) відмовляє (`ValueError`) до розрахунку: допуск, артефакт і live для цих правил не
    підтримуються, і до hold-out потрібна окрема задача.
    Так само — експеримент дослідження потоку ордерів (рішення 0060: стадія `ORDER_FLOW_STAGES`).
    Ліміти бектесту (`params.backtest`) чи витрати (`params.costs`), з якими допуск гарантовано відмовить, — теж
    `ValueError` до розрахунку, з кодом `HOLDOUT_BLOCK_LIMITS` / `HOLDOUT_BLOCK_COSTS` у тексті (рішення 0067):
    ставка нижча за `CostModel()`, ліміти не live за замовчуванням, запису немає або він зіпсований.
    Спроба з ранньою зупинкою (рішення 0074) — `ValueError` з кодом `HOLDOUT_BLOCK_TREES` до розрахунку.
    Вікно, що перетинається з уже відкритим будь-якою лінією, — лише для спроби, записаної в журнал до першого
    такого відкриття, і не тією самою спробою чи моделлю: інакше `ValueError` з кодом `HOLDOUT_BLOCK_REOPEN` без
    запису. Порядок — за `id` спроб: перше відкриття пише найбільший із них (`result.journal_max_trial_id`).
    """
    if type(model_version) is not str or not model_version:
        raise ValueError("відкриття hold-out потребує model_version моделі допуску")
    if type(proof) is not RecheckProof:
        raise ValueError(f"{HOLDOUT_BLOCK_RECHECK}: hold-out не відкривається без перерахунку спроби")
    await _require_openable(session, experiment_id, trial_id)
    await _require_recheck_proof(session, experiment_id, trial_id, proof)
    ev = await _evaluate_g1(
        session,
        experiment_id=experiment_id,
        trial_id=trial_id,
        model_version=model_version,
        stress=proof.stress,
        thresholds=thresholds,
    )
    experiment, trial, stored, series = ev.experiment, ev.trial, ev.stored, ev.series
    invalid, baseline, effective = ev.invalid, ev.baseline, ev.effective
    dsr_detail, pbo_detail = ev.dsr_detail, ev.pbo_detail
    dsr, pbo, decision = ev.dsr, ev.pbo, ev.decision
    checked_stress = ev.checked_stress
    unfiltered_total_net = ev.unfiltered_total_net
    scored_unfiltered_total_net = ev.scored_unfiltered_total_net
    if not decision.passed or dsr is None or pbo is None:
        raise GateRejected(decision)
    # Lock журналу першим узяв `_require_recheck_proof` і тримає до кінця транзакції (`_evaluate_g1` і `_open_holdout`
    # беруть його повторно): від звірки доказу до запису відкриття ні журнал, ні відкриття не зміняться.
    await _require_known_before_first_opening(session, experiment.id, trial.id, model_version=model_version)
    opened = await _open_holdout(
        session,
        research_line=experiment.research_line,
        holdout_from_ms=int(stored["holdout_from_ms"]),
        holdout_to_ms=int(stored["holdout_to_ms"]),
        experiment_id=experiment.id,
        model_version=model_version,
        result={
            "gate": "G1",
            "passed": True,
            "trial_id": trial.id,
            "trial_no": trial.trial_no,
            # Порядок другого відкриття (рішення 0074): пізніші спроби вже бачили результат цього вікна.
            "journal_max_trial_id": ev.journal_max_trial_id,
            # Перерахунок, на підставі якого відкрито: коли він збігся і з яким саме рядком спроби.
            "recheck": {"trial_sha256": proof.trial_sha256, "rechecked_at_ms": proof.rechecked_at_ms},
            "n_trials_line": len(series),
            "dsr": dsr,
            # Рішення 0066: Sharpe і SR* — за добу, розкид — похибка оцінки `λ/(T−1)`, λ — `dsr_error_inflation`.
            "dsr_method": DSR_METHOD,
            "dsr_days": dsr_detail.n_obs,
            "dsr_benchmark_sharpe": dsr_detail.benchmark_sharpe,
            "dsr_error_inflation": dsr_detail.error_inflation,
            "pbo": pbo,
            "pbo_strategies": pbo_detail.n_strategies,
            "pbo_splits": pbo_detail.n_splits,
            "pbo_span_from_ms": pbo_detail.span_from_ms,
            "pbo_span_to_ms": pbo_detail.span_to_ms,
            # Рішення 0026: гірша з оцінок за лінією і за журналом; для DSR це завжди журнал (більший N).
            "dsr_scope": "journal",
            "pbo_scope": ev.scoped.pbo_scope,
            "scopes": ev.scoped.payload(),
            "n_trades": decision.n_trades,
            "median_pf": decision.median_pf,
            "median_pf_unbounded": decision.median_pf_unbounded,
            "profitable_fold_share": decision.profitable_fold_share,
            "warmup_folds": decision.warmup_folds,
            "unfiltered_total_net": unfiltered_total_net,
            "scored_unfiltered_total_net": scored_unfiltered_total_net,
            "stress": [item.model_dump() for item in checked_stress],
            "thresholds": effective.model_dump(),
            "loosened": list(loosened_thresholds(effective)),
            "invalidated_trials": [
                {"trial_id": trial_id, "audit_id": mark.confirmed_audit_id, "reason": mark.reason}
                for trial_id, mark in sorted(invalid.items())
            ],
            "baseline_trials": sorted(baseline),
        },
    )
    # Після відкриття: відмова `_open_holdout` (ліміт, зсув) не лишає знімка без рядка відкриття.
    experiment.n_trials_line = len(series)
    experiment.dsr = dsr
    experiment.pbo = pbo
    await session.flush()
    return opened


def _decide(
    *,
    label_type: str,
    folds: tuple[FoldOutcome, ...],
    stress: tuple[FoldOutcome, ...],
    dsr: Decimal | None,
    pbo: Decimal | None,
    n_trials: int,
    unfiltered_total_net: Decimal | None,
    scored_unfiltered_total_net: Decimal | None,
    thresholds: GateThresholds,
) -> GateDecision:
    reasons: list[str] = []
    n_trades = sum(fold.n_trades for fold in folds)
    median, unbounded = _median_pf(folds)
    share = None if not folds else Decimal(sum(1 for fold in folds if fold.total_net_usd > 0)) / Decimal(len(folds))
    if not folds or any(fold.below_min_trades or fold.n_trades < thresholds.min_trades_per_fold for fold in folds):
        reasons.append(G1_MIN_TRADES_FOLD)
    if n_trades < thresholds.min_oos_trades:
        reasons.append(G1_MIN_TRADES_TOTAL)
    if len(folds) < thresholds.min_evaluated_folds:
        reasons.append(G1_EVALUATED_FOLDS)
    if unbounded:
        median_ok = True
    elif median is None:
        median_ok = False
    else:
        median_ok = median >= thresholds.median_pf_min
    if not median_ok:
        reasons.append(G1_MEDIAN_PF)
    if share is None or share < thresholds.profitable_fold_share:
        reasons.append(G1_FOLD_SHARE)
    if not folds or any(fold.cost_factor != BASE_COST_FACTOR for fold in folds):
        reasons.append(G1_COST_FACTOR)
    if not _stress_holds(folds, stress, thresholds):
        reasons.append(G1_STRESS)
    if label_type == "meta" and not _filter_better(folds, unfiltered_total_net, scored_unfiltered_total_net):
        reasons.append(G1_FILTER)
    if dsr is None or dsr < thresholds.dsr_min:
        reasons.append(G1_DSR)
    if pbo is None or pbo >= thresholds.pbo_max:
        reasons.append(G1_PBO)
    return GateDecision(
        passed=not reasons,
        reasons=tuple(reasons),
        dsr=dsr,
        pbo=pbo,
        n_trials=n_trials,
        n_trades=n_trades,
        median_pf=median,
        median_pf_unbounded=unbounded,
        profitable_fold_share=share,
    )


def _stress_holds(
    folds: tuple[FoldOutcome, ...],
    stress: tuple[FoldOutcome, ...],
    thresholds: GateThresholds,
) -> bool:
    if len(stress) != len(folds) or not folds:
        return False
    if any(item.cost_factor != thresholds.stress_cost_factor for item in stress):
        return False
    # Ті самі входи, дорожче виконання: сигнали ті самі, а угод ліміти (cooldown) можуть пропустити.
    if any(item.n_signals != base.n_signals for item, base in zip(stress, folds, strict=True)):
        return False
    median, unbounded = _median_pf(stress)
    if not unbounded and (median is None or median < thresholds.stress_median_pf_min):
        return False
    return sum((item.total_net_usd for item in stress), Decimal(0)) > 0


def _filter_better(
    folds: tuple[FoldOutcome, ...],
    unfiltered_total_net: Decimal | None,
    scored_unfiltered_total_net: Decimal | None,
) -> bool:
    # Сигнали без валідних фіч правило торгує, а модель не бачить: перемога лише над усім правилом
    # міряла б дірки в даних, а не фільтр (рішення 0017).
    if unfiltered_total_net is None or scored_unfiltered_total_net is None:
        return False
    total = total_net(fold.total_net_usd for fold in folds)
    return total > unfiltered_total_net and total > scored_unfiltered_total_net


def _median_pf(folds: Sequence[FoldOutcome]) -> tuple[Decimal | None, bool]:
    """Медіана PF. Фольд без збитків і з додатним результатом стоїть вище за будь-який скінченний PF.

    Для парної кількості, якщо верхній із двох центральних беззбитковий, порівнюється нижній:
    усереднювати зі знаком «нескінченність» немає сенсу, а нижній не дає одному ідеальному фолду
    сховати сусіда нижче за поріг.
    """
    if not folds:
        return None, False
    ranked = [_pf_rank(fold) for fold in folds]
    ranked.sort(key=lambda item: (1, Decimal(0)) if item is None else (0, item))
    count = len(ranked)
    if count % 2 == 1:
        middle = ranked[count // 2]
        if middle is None:
            return None, True
        return middle, False
    low = ranked[count // 2 - 1]
    high = ranked[count // 2]
    if low is None:
        return None, True
    if high is None:
        return low, False
    return (low + high) / 2, False


def _pf_rank(fold: FoldOutcome) -> Decimal | None:
    if fold.profit_factor is None:
        if fold.total_net_usd > 0:
            return None
        return Decimal(0)
    return fold.profit_factor


def _journal_meta_runs(
    metrics: Mapping[str, Any],
    *,
    skip: int = 0,
) -> tuple[Decimal | None, Decimal | None, tuple[FoldOutcome, ...] | None]:
    """Обидва правила без фільтра і стрес зі звітів фолдів `meta`. Хоч одного фолду без них — `None`.

    Суми правил без фільтра — лише по оцінених фолдах (`skip` перших — прогрів, рішення 0024): фільтр на прогріві
    не торгує, тож порівняння з правилом, що там торгувало, міряло б прогрів, а не фільтр. Стрес — усі фолди.
    """
    folds = metrics.get("folds")
    if not isinstance(folds, list) or not folds:
        return None, None, None
    unfiltered: list[Decimal] = []
    scored: list[Decimal] = []
    stress: list[FoldOutcome] = []
    try:
        for fold in folds:
            runs = fold.get("meta") if isinstance(fold, Mapping) else None
            if not isinstance(runs, Mapping):
                return None, None, None
            unfiltered.append(_journal_net(runs.get("unfiltered")))
            scored.append(_journal_net(runs.get("scored_unfiltered")))
            block = runs.get("stress")
            cost = block.get("cost_factor") if isinstance(block, Mapping) else None
            below = fold.get("below_min_trades")
            stress.append(_fold_outcome({"trading": block, "below_min_trades": below, "cost_factor": cost}))
    except ValueError:
        return None, None, None
    return total_net(unfiltered[skip:]), total_net(scored[skip:]), tuple(stress)


def _journal_net(block: object) -> Decimal:
    if not isinstance(block, Mapping):
        raise ValueError("звіту правила немає")
    metrics = block.get("metrics")
    if not isinstance(metrics, Mapping):
        raise ValueError("у звіту правила немає метрик")
    return _decimal_text(metrics.get("total_net_usd"))


def _is_meta_trial(params: Mapping[str, Any]) -> bool:
    """Ознаки спроби meta-моделі в параметрах — те, що пише `MetaRun.trial_params()`."""
    return params.get("stage") == "meta_model" or params.get("role") == "meta" or "comparison" in params


def _is_direct_trial(params: Mapping[str, Any]) -> bool:
    """Ознака спроби прямого прогнозу (`direct_trial_params`, T2.13)."""
    return params.get("stage") == DIRECT_STAGE


def _journal_direct_stress(metrics: Mapping[str, Any]) -> tuple[FoldOutcome, ...] | None:
    """Стрес сигналів кожного фолду з `metrics.folds[].direct`. Хоч одного фолду без нього — `None`."""
    folds = metrics.get("folds")
    if not isinstance(folds, list) or not folds:
        return None
    stress: list[FoldOutcome] = []
    try:
        for fold in folds:
            runs = fold.get("direct") if isinstance(fold, Mapping) else None
            if not isinstance(runs, Mapping):
                return None
            block = runs.get("stress")
            cost = block.get("cost_factor") if isinstance(block, Mapping) else None
            below = fold.get("below_min_trades")
            stress.append(_fold_outcome({"trading": block, "below_min_trades": below, "cost_factor": cost}))
    except ValueError:
        return None
    return tuple(stress)


def _fold_outcome(fold: object) -> FoldOutcome:
    if not isinstance(fold, Mapping):
        raise ValueError("фолд журналу не об'єкт")
    trading = fold.get("trading")
    if not isinstance(trading, Mapping):
        raise ValueError("у фолду немає торгового прогону")
    metrics = trading.get("metrics")
    if not isinstance(metrics, Mapping):
        raise ValueError("у фолду немає метрик")
    profit_factor = metrics.get("profit_factor")
    n_trades = metrics.get("n_trades")
    n_signals = trading.get("n_signals")
    below = fold.get("below_min_trades")
    if type(n_trades) is not int or isinstance(n_trades, bool) or n_trades < 0:
        raise ValueError("n_trades фолду має бути невід'ємний int")
    if type(n_signals) is not int or isinstance(n_signals, bool) or n_signals < 0:
        raise ValueError("n_signals фолду має бути невід'ємний int")
    if type(below) is not bool:
        raise ValueError("below_min_trades має бути bool")
    return FoldOutcome(
        n_trades=n_trades,
        n_signals=n_signals,
        total_net_usd=_decimal_text(metrics.get("total_net_usd")),
        profit_factor=None if profit_factor is None else _decimal_text(profit_factor),
        below_min_trades=below,
        cost_factor=_decimal_text(fold.get("cost_factor")),
    )


async def _load_candidate(
    session: AsyncSession,
    experiment_id: str,
    trial_id: int,
) -> tuple[Experiment, ExperimentTrial, list[ExperimentTrial], dict[str, str]]:
    """Кандидат, усі спроби журналу і лінія кожного експерименту (рішення 0026).

    Lock журналу, потім лінії: спроба іншої лінії не допишеться між читанням N і записом відкриття.
    """
    experiment = (await session.execute(select(Experiment).where(Experiment.id == experiment_id))).scalar_one()
    await _lock_journal(session)
    await _lock_line(session, experiment.research_line)
    await session.refresh(experiment)
    # Рішення 0026: N і суперники PBO — усі спроби журналу, усіх ліній (вибір символу — теж вибір).
    stmt = select(ExperimentTrial).order_by(ExperimentTrial.created_at_ms, ExperimentTrial.id)
    rows = list((await session.execute(stmt)).scalars())
    trial = next((row for row in rows if row.id == trial_id), None)
    if trial is None or trial.experiment_id != experiment_id:
        raise ValueError("спроба не належить експерименту")
    if trial.state != "COMPLETE":
        raise ValueError("Gate G1 оцінює лише COMPLETE")
    known = (await session.execute(select(Experiment.id, Experiment.research_line))).all()
    lines = {str(row[0]): str(row[1]) for row in known}
    return experiment, trial, rows, lines


def _binned(series: TrialSeries, start: int, bin_ms: int, n_bins: int) -> tuple[np.ndarray, np.ndarray]:
    """Сума R за добу входу і чи доба цілком у відрізку спроби. Сума — у Decimal, у float — лише результат."""
    present = np.zeros(n_bins, dtype=bool)
    if series.covered_from_ms is not None and series.covered_to_ms is not None:
        first = max(0, -(-(series.covered_from_ms - start) // bin_ms))
        last = min(n_bins, (series.covered_to_ms - start) // bin_ms)
        if last > first:
            present[first:last] = True
    sums = [Decimal(0)] * n_bins
    for value, entry in zip(series.returns, series.entry_ms, strict=True):
        index = (entry - start) // bin_ms
        if 0 <= index < n_bins and present[index]:
            sums[index] += value
    return np.asarray([float(value) for value in sums], dtype=np.float64), present


async def _invalidations(session: AsyncSession, trial_ids: Sequence[int]) -> dict[int, TrialInvalidation]:
    if not trial_ids:
        return {}
    stmt = select(TrialInvalidation).where(TrialInvalidation.trial_id.in_(trial_ids))
    return {mark.trial_id: mark for mark in (await session.execute(stmt)).scalars()}


async def _require_one_hour_line_experiment(session: AsyncSession, experiment_id: str) -> None:
    """Hold-out відкривають лише експерименти 1h: допуск, артефакт і live для 4h не підтримуються (рішення 0025).

    Інакше спроба 4h (зокрема `rule_only`, якому `fit_frozen_meta` не потрібен) витратила б одне з двох відкриттів
    запечатаного hold-out лінії, а модель з параметрами 4h пішла б у торгівлю на 1h. Відмова — до будь-якого запису.
    """
    experiment = await session.get(Experiment, experiment_id)
    validation = None if experiment is None else experiment.params.get("validation")
    if isinstance(validation, Mapping) and validation.get("bar_ms") != HOUR_MS:
        raise ValueError("hold-out не відкривається експериментом 4h: допуск 4h не підтримується (рішення 0025)")


async def _require_not_derivatives_research(session: AsyncSession, experiment_id: str) -> None:
    """Hold-out не відкривається експериментом правил з даних деривативів (рішення 0057, розділ 4; T2.24).

    Допуск, артефакт і live для них відмовляють (`artifacts.strategy_from_metadata`, `build_metadata`,
    `fit_frozen_meta`), тож відкриття лише витратило б одне з двох відкриттів запечатаного відрізка. Якщо спроба пройде
    G1, до hold-out відкривається окрема задача (live-дані деривативів, торговий шлях, 4h у live). Ознака — стадія
    журналу або правило експерименту (окреме чи серед обраних), щоб відмова не залежала від одного поля.
    """
    experiment = await session.get(Experiment, experiment_id)
    if experiment is None:
        return  # Відсутній експеримент відхиляє `_evaluate_g1` своєю помилкою.
    names = {spec.name for spec in DERIVATIVE_CANDIDATES}
    primary = experiment.primary_strategy if isinstance(experiment.primary_strategy, Mapping) else {}
    chosen = [primary, *(item for item in primary.get("selected") or () if isinstance(item, Mapping))]
    if experiment.params.get("stage") in DERIVATIVES_STAGES or any(item.get("name") in names for item in chosen):
        raise ValueError(
            "hold-out не відкривається експериментом правил з даних деривативів: лише дослідження (рішення 0057)"
        )


async def _require_not_order_flow_research(session: AsyncSession, experiment_id: str) -> None:
    """Hold-out не відкривається експериментом дослідження потоку ордерів (рішення 0060, розділ 5; T2.27).

    Допуск, артефакт і live для моделей з цими фічами відмовляють (`require_tradable_columns`), а до hold-out
    потрібна окрема задача live (колектор `publicTrade`, звірка годин з архівом за ≥ 7 діб, 4h у live). Відкриття
    лише витратило б одне з двох відкриттів запечатаного відрізка. Ознака — стадія журналу.
    """
    experiment = await session.get(Experiment, experiment_id)
    if experiment is None:
        return  # Відсутній експеримент відхиляє `_evaluate_g1` своєю помилкою.
    if experiment.params.get("stage") in ORDER_FLOW_STAGES:
        raise ValueError(
            "hold-out не відкривається експериментом дослідження потоку ордерів: лише дослідження (рішення 0060)"
        )


async def _require_current_backtest(session: AsyncSession, experiment_id: str) -> None:
    """Hold-out відкриває лише експеримент поточної семантики бектесту (рішення 0056, T2.23).

    Без `params.backtest` (до T2.18) або з іншою `semantics` (до T2.23) допуск відмовить гарантовано, а відкриття
    вже витратило б одне з двох відкриттів запечатаного hold-out. Відмова — до будь-якого розрахунку й запису.
    """
    experiment = await session.get(Experiment, experiment_id)
    if experiment is None:
        return  # Відсутній експеримент відхиляє `_evaluate_g1` своєю помилкою.
    if not is_current_backtest(experiment.params.get("backtest")):
        raise ValueError(
            "hold-out не відкривається: бектест експерименту іншої семантики або не записаний (рішення 0056)"
        )


async def _require_live_limits(session: AsyncSession, experiment_id: str) -> None:
    """Hold-out не відкривається з лімітами бектесту, які допуск відхилить (рішення 0067; `live_limit_problem`).

    Бектест іншої семантики сюди не доходить: його відхиляє `_require_current_backtest`, що стоїть раніше, а перегляд
    (`holdout_blockers`) не має показувати поруч хибної причини про ліміти.
    """
    experiment = await session.get(Experiment, experiment_id)
    if experiment is None:
        return  # Відсутній експеримент відхиляє `_evaluate_g1` своєю помилкою.
    payload = experiment.params.get("backtest")
    if not is_current_backtest(payload):
        return
    try:
        problem = live_limit_problem(backtest_from_payload(payload))
    except ValueError as exc:
        problem = str(exc)
    if problem is not None:
        raise ValueError(f"{HOLDOUT_BLOCK_LIMITS}: hold-out не відкривається, допуск відмовить: {problem}")


async def _require_base_costs(session: AsyncSession, experiment_id: str) -> None:
    """Hold-out не відкривається з витратами, дешевшими за `CostModel()` (рішення 0067; `cheaper_costs`).

    Допуск їх відхилить гарантовано, а відкриття вже витратило б одне з двох відкриттів запечатаного відрізка. Витрат
    у журналі немає або запис зіпсований — теж відмова: невідомо, з чим пораховані спроби.
    """
    experiment = await session.get(Experiment, experiment_id)
    if experiment is None:
        return  # Відсутній експеримент відхиляє `_evaluate_g1` своєю помилкою.
    try:
        cheaper = cheaper_costs(costs_from_payload(experiment.params.get("costs")))
    except ValueError as exc:
        raise ValueError(f"{HOLDOUT_BLOCK_COSTS}: hold-out не відкривається: {exc}") from exc
    if cheaper:
        raise ValueError(
            f"{HOLDOUT_BLOCK_COSTS}: hold-out не відкривається, витрати експерименту дешевші за базову модель: "
            f"{', '.join(cheaper)}"
        )


async def _require_recipe_trees(session: AsyncSession, experiment_id: str, trial_id: int) -> None:
    """Hold-out не відкривається спробою з ранньою зупинкою (рішення 0074; `early_stopping_problem`).

    Допуск її відхилить гарантовано, а відкриття вже витратило б одне з двох. Шлях до допуску — підтверджувальна
    спроба з одним числом дерев у всіх фолдах, що проходить G1 сама.
    """
    trial = await _candidate_trial(session, experiment_id, trial_id)
    if trial is None:
        return  # Чужу чи відсутню спробу відхиляє `_load_candidate` своєю помилкою.
    problem = early_stopping_problem(trial.params)
    if problem is not None:
        raise ValueError(f"{HOLDOUT_BLOCK_TREES}: hold-out не відкривається: {problem}")


async def _require_recheck_proof(session: AsyncSession, experiment_id: str, trial_id: int, proof: RecheckProof) -> None:
    """Доказ — саме цієї спроби, і її рядок відтоді не змінився (рішення 0074).

    Спершу lock журналу, потім свіже читання рядків: G1 нижче рахується з тих самих об'єктів, що звірені тут.
    """
    await _lock_journal(session)
    trial = await _candidate_trial(session, experiment_id, trial_id)
    experiment = await session.get(Experiment, experiment_id)
    if trial is None or experiment is None:
        return  # Чужу чи відсутню спробу відхиляє `_load_candidate` своєю помилкою.
    await session.refresh(trial)
    await session.refresh(experiment)
    if proof.trial_id != trial.id:
        raise ValueError(f"{HOLDOUT_BLOCK_RECHECK}: доказ перерахунку іншої спроби")
    if proof.trial_sha256 != trial_sha256(experiment, trial):
        raise ValueError(f"{HOLDOUT_BLOCK_RECHECK}: рядок спроби змінився після перерахунку")


async def _require_known_before_first_opening(
    session: AsyncSession, experiment_id: str, trial_id: int, *, model_version: str | None = None
) -> None:
    """Повторне відкриття вікна — лише для спроби, записаної до першого його відкриття (рішення 0074).

    Вікна порівнюються за перетином і для всіх ліній: частину тих самих свічок уже видно. Прапорець спроби
    `holdout_opened` не годиться: він діє на всю лінію й заборонив би нове вікно після зсуву. Порядок — за `id`
    спроб, а не за часом: годинник може піти назад. Відкриття без `journal_max_trial_id` — відмова. `model_version`
    — модель нового відкриття; у перегляді її ще немає.
    """
    trial = await _candidate_trial(session, experiment_id, trial_id)
    experiment = await session.get(Experiment, experiment_id)
    stored = None if experiment is None else experiment.params.get("validation")
    if trial is None or not isinstance(stored, Mapping):
        return  # Відмовляють `_load_candidate` і `_evaluate_g1` своїми помилками.
    stmt = (
        select(HoldoutOpening)
        .where(
            HoldoutOpening.holdout_from_ms < int(stored["holdout_to_ms"]),
            HoldoutOpening.holdout_to_ms > int(stored["holdout_from_ms"]),
        )
        .order_by(HoldoutOpening.id)
    )
    openings = list((await session.execute(stmt)).scalars())
    if not openings:
        return
    if any((row.result or {}).get("trial_id") == trial.id for row in openings):
        raise ValueError(f"{HOLDOUT_BLOCK_REOPEN}: цією спробою hold-out уже відкривали")
    if model_version is not None and any(row.model_version == model_version for row in openings):
        raise ValueError(f"{HOLDOUT_BLOCK_REOPEN}: цією моделлю hold-out уже відкривали")
    last_known = (openings[0].result or {}).get("journal_max_trial_id")
    if type(last_known) is not int:
        raise ValueError(f"{HOLDOUT_BLOCK_REOPEN}: перше відкриття не записало, які спроби вже були в журналі")
    if trial.id > last_known:
        raise ValueError(
            f"{HOLDOUT_BLOCK_REOPEN}: спробу записано після першого відкриття цього hold-out, потрібен новіший відрізок"
        )


async def _candidate_trial(session: AsyncSession, experiment_id: str, trial_id: int) -> ExperimentTrial | None:
    if type(trial_id) is not int:
        return None
    trial = await session.get(ExperimentTrial, trial_id)
    return trial if trial is not None and trial.experiment_id == experiment_id else None


async def _check_model(session: AsyncSession, model_version: str, experiment: Experiment) -> None:
    """Модель відкриття — рецепт цього експерименту. Інакше відмова до будь-якого запису."""
    model = await session.get(ModelArtifact, model_version)
    if model is None:
        raise ValueError("моделі немає в журналі моделей")
    if model.experiment_id != experiment.id:
        raise ValueError("модель не належить цьому експерименту")
    if model.label_type != experiment.label_type:
        raise ValueError("label_type моделі не збігається з експериментом")
    if model.trade_symbol != experiment.research_line:
        raise ValueError("торговий символ моделі не збігається з лінією")
    if model.timeframe != experiment.timeframe:
        raise ValueError("таймфрейм моделі не збігається з експериментом")


def _week_blocks(trades: Sequence[BacktestTrade]) -> tuple[tuple[Decimal, ...], ...]:
    if not isinstance(trades, Sequence) or isinstance(trades, (str, bytes)) or not trades:
        raise ValueError("немає угод для bootstrap")
    ordered = sorted(trades, key=lambda trade: (_entry_time(trade), trade.entry_index))
    blocks: list[list[Decimal]] = []
    current: int | None = None
    for trade in ordered:
        week = trade.entry_open_time_ms // WEEK_MS
        if week != current:
            blocks.append([])
            current = week
        blocks[-1].append(trade.r_multiple)
    return tuple(tuple(block) for block in blocks)


def _entry_time(trade: BacktestTrade) -> int:
    if type(trade) is not BacktestTrade:
        raise TypeError("угода має бути BacktestTrade")
    if type(trade.entry_open_time_ms) is not int or isinstance(trade.entry_open_time_ms, bool):
        raise ValueError("час входу має бути int")
    if trade.entry_open_time_ms < 0:
        raise ValueError("час входу від'ємний")
    return trade.entry_open_time_ms


def _resample(
    blocks: Sequence[Sequence[Decimal]],
    *,
    n_replicates: int,
    seed: int,
) -> list[tuple[Decimal, ...]]:
    _bootstrap_args(n_replicates, seed)
    n_trades = sum(len(block) for block in blocks)
    generator = np.random.Generator(np.random.PCG64(seed))
    n_blocks = len(blocks)
    paths: list[tuple[Decimal, ...]] = []
    for _ in range(n_replicates):
        drawn: list[Decimal] = []
        while len(drawn) < n_trades:
            block = blocks[int(generator.integers(0, n_blocks))]
            drawn.extend(block[: n_trades - len(drawn)])
        paths.append(tuple(drawn))
    return paths


def _bootstrap_args(n_replicates: int, seed: int) -> None:
    if type(n_replicates) is not int or isinstance(n_replicates, bool) or n_replicates < MIN_BOOTSTRAP_REPLICATES:
        raise ValueError(f"n_replicates має бути ціле ≥ {MIN_BOOTSTRAP_REPLICATES}")
    if type(seed) is not int or isinstance(seed, bool) or seed < 0:
        raise ValueError("seed bootstrap має бути невід'ємний int")


def _cumulative(path: Sequence[Decimal]) -> list[Decimal]:
    total = Decimal(0)
    out: list[Decimal] = []
    for value in path:
        total += value
        out.append(total)
    return out


def _classify(returns: Sequence[Decimal]) -> _PathPf:
    profit = Decimal(0)
    loss = Decimal(0)
    for value in returns:
        if value > 0:
            profit += value
        elif value < 0:
            loss -= value
    if loss == 0:
        if profit > 0:
            return _PathPf(None, True)
        return _PathPf(Decimal(0), False)
    return _PathPf(profit / loss, False)


def _pf_percentile(samples: Sequence[_PathPf], quantile: Decimal, *, lower: bool) -> _PathPf:
    """Перцентиль PF з нескінченністю. Між скінченним і нескінченним сусідом нижня межа бере скінченного."""
    ordered = sorted(samples, key=lambda item: (1, Decimal(0)) if item.infinite else (0, item.value or Decimal(0)))
    position = quantile * Decimal(len(ordered) - 1)
    low = int(position)
    high = min(low + 1, len(ordered) - 1)
    weight = position - Decimal(low)
    left = ordered[low]
    right = ordered[high]
    if weight == 0:
        return left
    if left.infinite or right.infinite:
        # Нескінченність стоїть праворуч: якщо нескінченний лише один сусід, то правий.
        return left if lower else right
    if left.value is None or right.value is None:
        raise ValueError("скінченний PF без значення")
    blended = left.value * (Decimal(1) - weight) + right.value * weight
    return _PathPf(blended, False)


def _percentile(values: Sequence[Decimal], quantile: Decimal) -> Decimal:
    ordered = sorted(values)
    position = quantile * Decimal(len(ordered) - 1)
    low = int(position)
    high = min(low + 1, len(ordered) - 1)
    weight = position - Decimal(low)
    if weight == 0:
        return ordered[low]
    return ordered[low] * (Decimal(1) - weight) + ordered[high] * weight


def _decimal_returns(returns: Sequence[Decimal]) -> tuple[Decimal, ...]:
    if not isinstance(returns, Sequence) or isinstance(returns, (str, bytes)):
        raise TypeError("ряд R має бути послідовністю")
    return tuple(require_decimal("r", value) for value in returns)


def _decimal_text(value: object) -> Decimal:
    if type(value) is not str:
        raise ValueError("очікувався рядок Decimal")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("рядок не є Decimal") from exc
    if not parsed.is_finite():
        raise ValueError("Decimal не скінченний")
    return parsed


def _float_returns(returns: Sequence[Decimal]) -> np.ndarray:
    checked = _decimal_returns(returns)
    return np.asarray([float(value) for value in checked], dtype=np.float64)


def _moments(values: np.ndarray) -> tuple[float, float, float] | None:
    """Вибірковий Sharpe (дільник T−1), скоригована асиметрія і сирий ексцес."""
    count = int(values.size)
    if count < 4:
        return None
    mean = float(values.mean())
    centered = values - mean
    second = centered * centered
    m2 = float(np.sum(second) / count)
    if m2 <= 0.0:
        return None
    sample_var = float(np.sum(second) / (count - 1))
    if sample_var <= 0.0:
        return None
    sharpe = mean / math.sqrt(sample_var)
    m3 = float(np.sum(second * centered) / count)
    m4 = float(np.sum(second * second) / count)
    g1 = m3 / (m2**1.5)
    g2 = m4 / (m2 * m2) - 3.0
    skew = math.sqrt(count * (count - 1)) / (count - 2) * g1
    excess = ((count - 1) / ((count - 2) * (count - 3))) * ((count + 1) * g2 + 6.0)
    return sharpe, skew, excess + 3.0


def _selection_benchmark(n_trials: int, variance: float) -> float:
    if n_trials <= 1 or variance <= 0.0:
        return 0.0
    independence = 1.0 - 1.0 / n_trials
    tail = 1.0 - 1.0 / (n_trials * math.e)
    return math.sqrt(variance) * ((1.0 - _EULER) * _norm_ppf(independence) + _EULER * _norm_ppf(tail))


def _error_inflation(values: np.ndarray) -> float:
    """У скільки разів дисперсія середнього більша, ніж за незалежних спостережень; не менше 1.

    Newey–West з вагами Бартлетта на `DSR_ERROR_LAGS` лагів (короткий ряд — до половини довжини). Дільник
    `1 − лаги/T` прибирає зсув униз від віднятого середнього. Від'ємна залежність планки не знижує: оцінка шумна.
    """
    count = int(values.size)
    lags = min(DSR_ERROR_LAGS, count // 2)
    centered = values - values.mean()
    total = variance = float(np.dot(centered, centered))
    for lag in range(1, lags + 1):
        total += 2.0 * (1.0 - lag / (lags + 1)) * float(np.dot(centered[lag:], centered[:-lag]))
    return max(1.0, total / variance / (1.0 - lags / count))


def _psr(
    sharpe: float, benchmark: float, n_obs: int, skew: float, kurtosis: float, *, error_inflation: float = 1.0
) -> float | None:
    if n_obs < 2:
        return None
    denominator = 1.0 - skew * sharpe + (kurtosis - 1.0) / 4.0 * sharpe * sharpe
    if denominator <= 0.0:
        return None
    z_score = (sharpe - benchmark) * math.sqrt(n_obs - 1) / math.sqrt(denominator * error_inflation)
    if not math.isfinite(z_score):
        return None
    return _norm_cdf(z_score)


def _cscv_fraction(matrix: np.ndarray, present: np.ndarray, n_blocks: int) -> tuple[float | None, int, int]:
    """Частка розбиттів, де найкращий in-sample на out-of-sample не вищий за медіану, з пропусками.

    У розбитті змагаються спроби, що мають щонайменше дві доби в кожній половині; ранг і ω — серед
    них. Розбиття, де змагається менше двох, не рахується. Повертає частку (None — жодного розбиття),
    скільки спроб змагались хоч раз і скільки розбиттів пораховано. Без пропусків — звичайний CSCV.
    Розбиття йдуть порціями по `_CSCV_CELLS` чисел: масив «розбиття × половина блоків × спроби»
    цілком займав би гігабайти на сотнях спроб лінії.
    """
    row_count, n_strategies = matrix.shape
    block_size = row_count // n_blocks
    rows = block_size * n_blocks
    values = np.where(present[:rows], matrix[:rows], 0.0).reshape(n_blocks, block_size, n_strategies)
    block_sum = values.sum(axis=1)
    block_sq = np.square(values).sum(axis=1)
    block_count = present[:rows].reshape(n_blocks, block_size, n_strategies).sum(axis=1).astype(np.float64)
    total_sum = block_sum.sum(axis=0)
    total_sq = block_sq.sum(axis=0)
    total_count = block_count.sum(axis=0)
    half = n_blocks // 2
    chosen = np.asarray(list(combinations(range(n_blocks), half)), dtype=np.int64)
    step = max(1, _CSCV_CELLS // (half * n_strategies))
    bad = 0
    evaluated = 0
    competed = np.zeros(n_strategies, dtype=bool)
    for start in range(0, int(chosen.shape[0]), step):
        part = chosen[start : start + step]
        in_sum = block_sum[part].sum(axis=1)
        in_sq = block_sq[part].sum(axis=1)
        in_count = block_count[part].sum(axis=1)
        out_count = total_count - in_count
        valid = (in_count >= 2) & (out_count >= 2)
        rivals = valid.sum(axis=1)
        counted = rivals >= 2
        if not counted.any():
            continue
        valid = valid[counted]
        in_sample = _sharpe_rows(in_sum[counted], in_sq[counted], in_count[counted])
        out_of_sample = _sharpe_rows(
            (total_sum - in_sum)[counted],
            (total_sq - in_sq)[counted],
            out_count[counted],
        )
        best = np.nanargmax(np.where(valid, in_sample, np.nan), axis=1)
        picked = out_of_sample[np.arange(best.size), best][:, None]
        # Середній ранг обраної серед суперників розбиття (1 — найгірша; нічия ділить місця порівну).
        below = np.count_nonzero(valid & (out_of_sample < picked), axis=1)
        tied = np.count_nonzero(valid & (out_of_sample == picked), axis=1)
        ranks = below + (tied + 1) / 2
        bad += int(np.count_nonzero(ranks / (rivals[counted] + 1) <= 0.5))
        evaluated += int(best.size)
        competed |= valid.any(axis=0)
    if evaluated == 0:
        return None, int(competed.sum()), 0
    return bad / evaluated, int(competed.sum()), evaluated


def _sharpe_rows(sum_: np.ndarray, sum_sq: np.ndarray, count: np.ndarray) -> np.ndarray:
    """Sharpe за сумами. Де діб менше двох, значення не має сенсу — викликач його маскує."""
    count = np.maximum(count, 2.0)
    mean = sum_ / count
    variance = (sum_sq - (sum_ * sum_) / count) / (count - 1)
    variance = np.maximum(variance, 0.0)
    std = np.sqrt(variance)
    sharpe = np.zeros(mean.shape, dtype=np.float64)
    positive = std > 0.0
    np.divide(mean, std, out=sharpe, where=positive)
    sharpe = np.where(~positive & (mean > 0.0), np.inf, sharpe)
    return np.where(~positive & (mean < 0.0), -np.inf, sharpe)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_ppf(probability: float) -> float:
    if probability <= 0.0 or probability >= 1.0:
        raise ValueError("квантиль нормального розподілу визначений на (0, 1)")
    if probability < _PPF_LOW:
        return _ppf_tail(math.sqrt(-2.0 * math.log(probability)))
    if probability > 1.0 - _PPF_LOW:
        return -_ppf_tail(math.sqrt(-2.0 * math.log(1.0 - probability)))
    center = probability - 0.5
    radius = center * center
    numerator = _PPF_A[0]
    for coefficient in _PPF_A[1:]:
        numerator = numerator * radius + coefficient
    numerator *= center
    denominator = _PPF_B[0]
    for coefficient in _PPF_B[1:]:
        denominator = denominator * radius + coefficient
    denominator = denominator * radius + 1.0
    return numerator / denominator


def _ppf_tail(q: float) -> float:
    numerator = _PPF_C[0]
    for coefficient in _PPF_C[1:]:
        numerator = numerator * q + coefficient
    denominator = _PPF_D[0]
    for coefficient in _PPF_D[1:]:
        denominator = denominator * q + coefficient
    return numerator / (denominator * q + 1.0)


def _probability(value: float) -> Decimal:
    if not math.isfinite(value) or value < -1e-9 or value > 1.0 + 1e-9:
        raise ValueError("ймовірність поза [0, 1]")
    clipped = min(1.0, max(0.0, value))
    return Decimal(f"{clipped:.12f}")


def _moment_decimal(value: float) -> Decimal:
    if not math.isfinite(value):
        raise ValueError("момент не скінченний")
    return Decimal(f"{value:.8f}")


def _sequence(name: str, values: Sequence[object], kind: type[object]) -> None:
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)):
        raise TypeError(f"{name} має бути послідовністю")
    if any(type(item) is not kind for item in values):
        raise TypeError(f"{name} містить не {kind.__name__}")
