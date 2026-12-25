"""Перерахунок спроби журналу з даних БД перед відкриттям hold-out (рішення 0074, T2.12).

`python -m app.ml.recheck --trial-id N` — лише читання: повторює спробу тим самим кодом, що її записав, і порівнює з
рядком журналу точно. Вхід — тільки номер спроби: seed, витрати, ліміти, таргет і розбивка беруться з журналу. Свічки
й решта рядів читаються лише до початку hold-out. Нічого не пишеться, кількість спроб (N) не росте.

Незбіг називає лише поля, що розійшлись, і ймовірну причину. Нових чисел (PF, R, DSR) немає навмисно: побачений
результат, якого немає в журналі, був би незаписаною спробою.

`recheck_trial` після збігу видає `RecheckProof`, без якого `open_holdout_after_gate` відмовляє. Відкриває hold-out
людина через `open_holdout_after_recheck`: читання → розрахунок у потоці поза транзакцією і lock → під lock звірка
доказу, G1 наново на поточному журналі й запис (три фази рішення 0030). Команда hold-out не відкриває.

Межа методу: той самий код не знайде власної помилки чи look-ahead. Це захист від чужих звітів і зміни даних. Бітова
рівність LightGBM на різних платформах не перевірена, тож перераховувати слід там, де спробу записано.

Коди виходу: 0 — збіг; 1 — необроблений виняток; 2 — аргументи; 11 — БД недоступна; 15 — конфіг невалідний;
20 — незбіг; 21 — перерахунок неможливий (спроби немає, тип не підтримується, розрахунок упав).
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final

from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import monotonic_ms, now_ms
from app.core.config import Settings
from app.core.db import DB_ERRORS, create_engine, session_factory
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.ml.artifacts import ArtifactError, strategy_from_metadata
from app.ml.direct_model import direct_trial_params, evaluate_direct, train_direct
from app.ml.features import HOUR_MS, SymbolData
from app.ml.fingerprint import inputs_before, likely_causes, trial_fingerprint
from app.ml.lgbm_space import search_point
from app.ml.meta_model import recipe_trial, train_meta
from app.ml.models import Experiment, ExperimentTrial
from app.ml.optuna_search import OptunaDataError, _assemble, _load_rows
from app.ml.recheck_proof import RecheckProof, issue_recheck_proof, trial_sha256
from app.ml.research_cycle import _rule_only_stress
from app.ml.statistics import FoldOutcome, GateThresholds, open_holdout_after_gate, require_before_recheck
from app.ml.strategy import StrategySpec, SymbolHistory, compare_strategies
from app.ml.trade_sim import TargetParams
from app.ml.validation import (
    DERIVATIVES_STAGES,
    ORDER_FLOW_STAGES,
    BacktestSettings,
    FoldRecord,
    RecordedOpening,
    ResearchSplit,
    backtest_from_payload,
    costs_from_payload,
    split_from_payload,
    trial_params_json,
    trial_results,
)
from app.risk.costs import CostModel

__all__ = [
    "RECHECK_FAILED",
    "RECHECK_NOT_FOUND",
    "RECHECK_UNSUPPORTED",
    "RecheckMismatch",
    "RecheckOutcome",
    "RecheckRefused",
    "main",
    "open_holdout_after_recheck",
    "recheck_trial",
]

_LOG = get_logger(__name__)

SessionFactory = Callable[[], AsyncSession]

RECHECK_NOT_FOUND: Final = "RECHECK_NOT_FOUND"
RECHECK_UNSUPPORTED: Final = "RECHECK_UNSUPPORTED"
RECHECK_FAILED: Final = "RECHECK_FAILED"

EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_CONFIG_INVALID: Final = 15
EXIT_MISMATCH: Final = 20
EXIT_REFUSED: Final = 21

# `params.optuna` описує хід пошуку (номер, метрика, кроки), а не спробу: одиночний перерахунок його не має.
_SKIPPED_PARAMS = frozenset({"optuna"})
# Діагностика рішення 0066: спроби, записані раніше, її не мають. Записана — звіряється, як решта фолду.
_OPTIONAL_FOLD_BLOCK = "model_quality"


class RecheckRefused(ValueError):
    """Спробу не можна перерахувати. `code` — одна зі сталих `RECHECK_*`. Відкриття hold-out неможливе."""

    def __init__(self, code: str, reason: str) -> None:
        self.code = code
        super().__init__(f"{code}: {reason}")


class RecheckMismatch(ValueError):
    """Перерахунок не збігся з журналом: hold-out не відкривається. Лише назви полів і причина, без чисел."""

    def __init__(self, outcome: RecheckOutcome) -> None:
        self.outcome = outcome
        super().__init__(
            f"перерахунок спроби {outcome.trial_id} не збігся з журналом; "
            f"поля: {', '.join(outcome.mismatched)}; ймовірна причина: {', '.join(outcome.causes)}"
        )


@dataclass(frozen=True, slots=True)
class RecheckOutcome:
    """Підсумок. Збіг — `mismatched` порожній і є `proof`; незбіг — назви полів, причини й жодного доказу."""

    trial_id: int
    experiment_id: str
    label_type: str
    mismatched: tuple[str, ...]
    causes: tuple[str, ...]
    duration_ms: int
    proof: RecheckProof | None

    @property
    def matched(self) -> bool:
        return self.proof is not None


@dataclass(frozen=True, slots=True)
class _Task:
    """Усе, що потрібно розрахунку, поза сесією: після читання транзакція закрита."""

    trial_id: int
    experiment_id: str
    label_type: str
    sha256: str
    split: ResearchSplit
    trading_symbol: str
    symbols: tuple[str, ...]
    spec: StrategySpec | None
    seed: int
    target: TargetParams
    costs: CostModel
    backtest: BacktestSettings
    params: Mapping[str, Any]
    metrics: Mapping[str, Any]
    oos_results: Sequence[Any]
    oos_entry_ms: Sequence[int]


async def recheck_trial(sessions: SessionFactory, trial_id: int) -> RecheckOutcome:
    """Перерахувати спробу й порівняти з журналом. Збіг — з доказом, незбіг — без нього.

    Читає одну коротку транзакцію `READ ONLY`, рахує в потоці (навчання триває хвилини) без транзакції й lock.
    Скасування під час розрахунку доказу не лишає. `RecheckRefused` — перерахувати не можна.
    """
    if type(trial_id) is not int or trial_id < 1:
        raise RecheckRefused(RECHECK_NOT_FOUND, "номер спроби має бути додатним цілим")
    started = monotonic_ms()
    session = sessions()
    try:
        await session.execute(text("SET TRANSACTION READ ONLY"))
        task = await _load_task(session, trial_id)
        rows = await _load_rows(
            session, task.symbols, trading_symbol=task.trading_symbol, before_ms=task.split.holdout_from_ms
        )
    except OptunaDataError as exc:
        # Сюди ж — інтервал funding торгового символу не 8 год або невідомий (рішення 0073): live за ним не ввійде.
        raise RecheckRefused(RECHECK_FAILED, f"дані БД для перерахунку непридатні: {exc}") from exc
    finally:
        await session.rollback()
        await session.close()
    try:
        mismatched, causes, stress = await asyncio.to_thread(_recompute, task, rows)
    except Exception as exc:  # noqa: BLE001 — будь-який збій розрахунку є відмовою, а його текст назовні не йде
        # Текст винятку навчання може мати числа, яких немає в журналі: видно лише його тип. `from None` — щоб їх не
        # надрукував traceback на шляху `open_holdout_after_recheck`.
        _LOG.error("recheck_failed", trial_id=trial_id, error=type(exc).__name__)
        raise RecheckRefused(RECHECK_FAILED, f"розрахунок упав ({type(exc).__name__})") from None
    proof = None
    if not mismatched:
        proof = issue_recheck_proof(trial_id=task.trial_id, sha256=task.sha256, stress=stress, rechecked_at_ms=now_ms())
    return RecheckOutcome(
        trial_id=task.trial_id,
        experiment_id=task.experiment_id,
        label_type=task.label_type,
        mismatched=mismatched,
        causes=causes,
        duration_ms=monotonic_ms() - started,
        proof=proof,
    )


async def open_holdout_after_recheck(
    sessions: SessionFactory,
    *,
    trial_id: int,
    model_version: str,
    thresholds: GateThresholds | None = None,
) -> RecordedOpening:
    """Перерахувати спробу й відкрити hold-out. Кличе лише людина: відкриття незворотне (ТЗ §5А.10).

    Дешеві відмови (умови експерименту, рання зупинка, порядок відкриттів, модель) — ще до розрахунку. Незбіг —
    `RecheckMismatch` без запису. Після збігу `open_holdout_after_gate` під lock журналу повторює ті самі перевірки,
    звіряє доказ із поточним рядком і рахує G1 наново, тож спроба, дописана під час розрахунку, входить у N.
    """
    async with sessions() as session, session.begin():
        await session.execute(text("SET TRANSACTION READ ONLY"))
        trial = await session.get(ExperimentTrial, trial_id) if type(trial_id) is int else None
        if trial is not None:  # Невідомий номер відхиляє `recheck_trial` своїм кодом.
            await require_before_recheck(
                session, experiment_id=trial.experiment_id, trial_id=trial.id, model_version=model_version
            )
    outcome = await recheck_trial(sessions, trial_id)
    if outcome.proof is None:
        raise RecheckMismatch(outcome)
    async with sessions() as session, session.begin():
        return await open_holdout_after_gate(
            session,
            experiment_id=outcome.experiment_id,
            trial_id=trial_id,
            model_version=model_version,
            proof=outcome.proof,
            thresholds=thresholds,
        )


async def _load_task(session: AsyncSession, trial_id: int) -> _Task:
    trial = await session.get(ExperimentTrial, trial_id)
    if trial is None:
        raise RecheckRefused(RECHECK_NOT_FOUND, "спроби немає в журналі")
    experiment = await session.get(Experiment, trial.experiment_id)
    if experiment is None:
        raise RecheckRefused(RECHECK_NOT_FOUND, "експерименту спроби немає в журналі")
    if trial.state != "COMPLETE":
        raise RecheckRefused(RECHECK_UNSUPPORTED, "перераховується лише COMPLETE")
    stage = experiment.params.get("stage")
    if stage in DERIVATIVES_STAGES or stage in ORDER_FLOW_STAGES:
        raise RecheckRefused(RECHECK_UNSUPPORTED, "стадія лише дослідницька, hold-out для неї заборонено")
    if trial.params.get("role") != experiment.label_type:
        # Каталог правил пише бейзлайни в експеримент meta: G1 їх кандидатами не бере.
        raise RecheckRefused(RECHECK_UNSUPPORTED, "роль спроби не відповідає типу експерименту")
    try:
        split = split_from_payload(experiment.params["validation"])
        target = experiment.params["target"]
        task = _Task(
            trial_id=trial.id,
            experiment_id=experiment.id,
            label_type=experiment.label_type,
            sha256=trial_sha256(experiment, trial),
            split=split,
            trading_symbol=experiment.research_line,
            symbols=tuple(experiment.symbols),
            spec=None if experiment.label_type == "direct" else strategy_from_metadata(trial.params["strategy"]),
            seed=experiment.seed,
            target=TargetParams(
                tp_atr_mult=Decimal(target["tp_atr_mult"]),
                sl_atr_mult=Decimal(target["sl_atr_mult"]),
                horizon_bars=target["horizon_bars"],
            ),
            costs=costs_from_payload(experiment.params.get("costs")),
            backtest=backtest_from_payload(experiment.params.get("backtest")),
            params=dict(trial.params),
            metrics=dict(trial.metrics),
            oos_results=list(trial.oos_results),
            oos_entry_ms=list(trial.oos_entry_ms),
        )
    except (ArithmeticError, KeyError, TypeError, ValueError, ArtifactError) as exc:
        raise RecheckRefused(
            RECHECK_UNSUPPORTED, f"рецепт спроби в журналі неповний, старий або не для допуску ({type(exc).__name__})"
        ) from exc
    if split.bar_ms != HOUR_MS:
        raise RecheckRefused(RECHECK_UNSUPPORTED, "таймфрейм 4h лише дослідницький, hold-out для нього заборонено")
    return task


def _recompute(task: _Task, rows: Any) -> tuple[tuple[str, ...], tuple[str, ...], tuple[FoldOutcome, ...] | None]:
    """Повторити спробу. Повертає поля, що розійшлись, причини незбігу і стрес для `rule_only`."""
    cut = task.split.holdout_from_ms
    histories, features = inputs_before(*_assemble(rows, cut), cut)
    records, params, stress = _repeat(task, histories, features)
    results = trial_results(
        records,
        split=task.split,
        symbols=task.symbols,
        seed=task.seed,
        research_line=task.trading_symbol,
        label_type=task.label_type,
    )
    stored_folds = task.metrics.get("folds")
    fresh_folds = [dict(block) for block in results.folds]
    if isinstance(stored_folds, list) and len(stored_folds) == len(fresh_folds):
        for stored, fresh in zip(stored_folds, fresh_folds, strict=True):
            if isinstance(stored, Mapping) and _OPTIONAL_FOLD_BLOCK not in stored:
                fresh.pop(_OPTIONAL_FOLD_BLOCK, None)
    different = set(_differences(stored_folds, fresh_folds, "metrics.folds"))
    # Прапорці умов підсумку спроби: у журналі від першої версії (T2.5), тож відсутній — теж незбіг.
    different.update(_differences(task.metrics.get("any_last_stop"), results.any_last_stop, "metrics.any_last_stop"))
    different.update(
        _differences(
            task.metrics.get("any_both_reached_tp"), results.any_both_reached_tp, "metrics.any_both_reached_tp"
        )
    )
    different.update(_differences(list(task.oos_results), list(results.oos_results), "oos_results"))
    different.update(_differences(list(task.oos_entry_ms), list(results.oos_entry_ms), "oos_entry_ms"))
    stored_params = {key: value for key, value in task.params.items() if key not in _SKIPPED_PARAMS}
    different.update(_differences(stored_params, trial_params_json(params), "params"))
    if not different:
        return (), (), stress
    current = trial_fingerprint(histories, features, split=task.split)
    return tuple(sorted(different)), likely_causes(task.metrics, current), None


def _repeat(
    task: _Task, histories: tuple[SymbolHistory, ...], features: Mapping[str, SymbolData] | None
) -> tuple[Sequence[FoldRecord], Mapping[str, Any], tuple[FoldOutcome, ...] | None]:
    """Ті самі функції, що записали спробу: другої реалізації звітів немає."""
    limits = task.backtest.limits
    equity = task.backtest.initial_equity
    margin = task.backtest.maintenance_margin_rate
    if task.label_type == "direct":
        direct = train_direct(
            histories,
            split=task.split,
            trading_symbol=task.trading_symbol,
            limits=limits,
            initial_equity=equity,
            maintenance_margin_rate=margin,
            seed=task.seed,
            costs=task.costs,
            params=task.target,
            feature_data=features,
            shuffled_labels=task.params["shuffled_labels"],
        )
        evaluation = evaluate_direct(direct, histories)
        return evaluation.records, direct_trial_params(direct, evaluation), None
    if task.spec is None:
        raise ValueError("у спроби немає правила")
    if task.label_type == "rule_only":
        comparison = compare_strategies(
            histories,
            split=task.split,
            trading_symbol=task.trading_symbol,
            limits=limits,
            initial_equity=equity,
            maintenance_margin_rate=margin,
            seed=task.seed,
            costs=task.costs,
            params=task.target,
            specs=(task.spec,),
        )
        stress = _rule_only_stress(
            next(item for item in histories if item.symbol == task.trading_symbol),
            task.spec,
            split=task.split,
            limits=limits,
            initial_equity=equity,
            maintenance_margin_rate=margin,
            seed=task.seed,
            costs=task.costs,
            params=task.target,
        )
        return comparison.variants[0].folds, {"role": "rule_only", "strategy": task.spec.metadata()}, stress
    run = train_meta(
        histories,
        spec=task.spec,
        split=task.split,
        trading_symbol=task.trading_symbol,
        limits=limits,
        initial_equity=equity,
        maintenance_margin_rate=margin,
        seed=task.seed,
        costs=task.costs,
        params=task.target,
        feature_data=features,
        min_probability=Decimal(task.params["min_probability"]),
        shuffled_labels=task.params["shuffled_labels"],
        lgbm=_search_lgbm(task.params),
    )
    recipe = recipe_trial(run, histories, split=task.split, costs=task.costs, params=task.target)
    return recipe.run.records, recipe.params, None


def _search_lgbm(params: Mapping[str, Any]) -> dict[str, Any] | None:
    """Точка пошуку Optuna з рядків журналу; `None` — журнальний рецепт без ранньої зупинки (немає `best_iteration`)."""
    if "best_iteration" not in params:
        return None
    return {
        name: Decimal(value) if type(value) is str else value for name, value in search_point(params["lgbm"]).items()
    }


def _differences(stored: Any, fresh: Any, path: str) -> list[str]:
    """Назви полів, де два JSON різні: без значень і номерів фолдів. Порівняння точне, `1` і `true` — різні."""
    if isinstance(stored, Mapping) and isinstance(fresh, Mapping):
        found: list[str] = []
        for key in sorted({*stored, *fresh}):
            if key not in stored or key not in fresh:
                found.append(f"{path}.{key}")
            else:
                found.extend(_differences(stored[key], fresh[key], f"{path}.{key}"))
        return found
    if isinstance(stored, list) and isinstance(fresh, list):
        if len(stored) != len(fresh):
            return [path]
        return [name for old, new in zip(stored, fresh, strict=True) for name in _differences(old, new, path)]
    return [] if type(stored) is type(fresh) and stored == fresh else [path]


async def run(settings: Settings, trial_id: int) -> int:
    """Один перерахунок з лише читальним з'єднанням. Повертає код виходу."""
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("recheck_config_invalid", reason="POSTGRES_APP_PASSWORD")
        return EXIT_CONFIG_INVALID
    engine = create_engine(url, connect_args={"server_settings": {"default_transaction_read_only": "on"}})
    _LOG.info("recheck_started", trial_id=trial_id)
    try:
        outcome = await recheck_trial(session_factory(engine), trial_id)
    except RecheckRefused as exc:
        _LOG.error("recheck_refused", trial_id=trial_id, code=exc.code, error=str(exc))
        return EXIT_REFUSED
    except DB_ERRORS as exc:
        _LOG.error("recheck_db_unavailable", error_type=type(exc).__name__)
        return EXIT_DB_UNAVAILABLE
    finally:
        await engine.dispose()
    common = {
        "trial_id": outcome.trial_id,
        "experiment_id": outcome.experiment_id,
        "label_type": outcome.label_type,
        "duration_ms": outcome.duration_ms,
    }
    if outcome.matched:
        _LOG.info("recheck_matched", **common)
        return EXIT_OK
    _LOG.error("recheck_mismatch", **common, fields=list(outcome.mismatched), likely_causes=list(outcome.causes))
    return EXIT_MISMATCH


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.ml.recheck`."""
    parser = argparse.ArgumentParser(
        prog="python -m app.ml.recheck",
        description="Перерахувати спробу журналу з даних БД і порівняти точно. Лише читання; hold-out не відкриває.",
        allow_abbrev=False,
    )
    parser.add_argument("--trial-id", type=int, required=True, help="id спроби в журналі (`experiment_trials.id`)")
    args = parser.parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="recheck")
    try:
        return asyncio.run(run(settings, args.trial_id))
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1; текст винятку в stderr без маски не потрапляє
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


if __name__ == "__main__":
    raise SystemExit(main())
