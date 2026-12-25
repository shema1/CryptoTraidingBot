"""Допуск hold-out рахує звіти сам: з даних, зафіксованих моделлю допуску, і з самої моделі (T2.18, ТЗ §5.3).

Синтетичний ринок `test_meta`: пробої каналу через кожні `_SPACING` свічок, через один «добрий» (TP) і «поганий»
(свічка рішення з широким діапазоном, далі SL). Правило без фільтра торгує обидва; фільтр, навчений лише до hold-out,
відсіює погані за фічами свічки рішення. Тож на hold-out фільтр бере рівно добрі пробої, і це перевіряється
незалежно від коду допуску — з того, як ринок намальовано.
"""

from __future__ import annotations

import dataclasses
import inspect
import re
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import insert, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from app.ml import artifacts as artifacts_module
from app.ml.artifacts import (
    REASON_FOLD_SHARE,
    AdmissionDecision,
    ArtifactError,
    GitState,
    _lgbm_payload,
    booster_of,
    build_metadata,
    current_library_versions,
    decision_payload,
    hash_inputs,
    promote_to_candidate,
    record_holdout_admission,
    register_model,
    retrain_registered_recipe,
    write_artifact,
)
from app.ml.decision import DecisionRule
from app.ml.direct_model import direct_recipe, fit_frozen_direct
from app.ml.features import HOUR_MS
from app.ml.meta_model import _grant_holdout, fit_frozen_meta
from app.ml.models import ExperimentTrial, HoldoutOpening, ModelArtifact
from app.ml.statistics import DEFAULT_BOOTSTRAP_REPLICATES
from app.ml.strategy import BREAKOUT, SymbolHistory
from app.ml.trade_sim import SimCandle, TargetParams
from app.ml.validation import (
    ResearchSplit,
    _open_holdout,
    backtest_payload,
    build_split,
    costs_payload,
    create_experiment,
    target_payload,
)
from app.risk.costs import CostModel
from app.risk.limits import RiskLimits
from tests.ml.holdout_proofs import recheck_record
from tests.ml.test_artifacts import isotonic_calibrator, random_booster, trade, walk_forward_trades
from tests.ml.test_direct_admission import TARGET as DIRECT_TARGET
from tests.ml.test_direct_admission import _direct_trial
from tests.ml.test_direct_model import _three_folds
from tests.ml.test_meta import (
    _EQUITY,
    _FIRST_ENTRY,
    _MARGIN,
    _SPACING,
    _bar,
    _flat,
    _history,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

BTC = "BTC/USDT:USDT"
HOUR = HOUR_MS
SEED = 7
TARGET = TargetParams(horizon_bars=4)
# Бектест допуску — з лімітами live за замовчуванням і базовими витратами (рішення 0030): два поля, які ТЗ лишає
# задавати, не обмежують торгівлю (≥ капітал × плече, ≤ капітал × (1 − ліміт просадки)).
LIVE_LIMITS = RiskLimits(min_equity_usd=Decimal("1000"), max_notional_per_symbol_usd=Decimal("50000"))
# Hold-out — останні 20%: 3000 свічок, 75 пробоїв, з них ≥ 30 добрих (ТЗ §5.3 п. 2).
COUNT = 15_000
_APP = Path(artifacts_module.__file__).resolve().parents[1]
_G1: dict[str, Any] = {
    "gate": "G1",
    "passed": True,
    "n_trials_line": 7,
    "dsr": "0.97",
    "pbo": "0.31",
    "profitable_fold_share": "0.80",
    "loosened": [],
}


def _good(step: int) -> bool:
    return step % 2 == 0


def _setups(count: int = COUNT) -> int:
    return (count - _FIRST_ENTRY - _SPACING) // _SPACING


def _paint_live(candles: list[SimCandle], setups: int) -> None:
    """Пробої, які бектест з лімітами live торгує: slippage входу (0,05 ATR) не перевищує `max_slippage_bps`.

    Добрий — як у `test_meta._paint` (TP). Поганий — свічка рішення ширша (фільтр бачить це у фічах), але не
    настільки, щоб ATR зробив вхід дорожчим за ліміт slippage; свічка входу проходить і TP, і SL — отже SL.
    """
    for step in range(setups):
        decision = _FIRST_ENTRY - 1 + step * _SPACING
        if _good(step):
            candles[decision] = _bar(decision, "100", "102", "99.5", "101.5")
            candles[decision + 1] = _bar(decision + 1, "100", "110", "99.5", "100")
        else:
            candles[decision] = _bar(decision, "100", "106", "99", "105.5")
            candles[decision + 1] = _bar(decision + 1, "100", "105", "90", "100")


def _market(count: int = COUNT) -> tuple[tuple[SymbolHistory, ...], ResearchSplit, list[SimCandle]]:
    candles = _flat(count)
    _paint_live(candles, _setups(count))
    split = build_split(
        data_from_ms=0,
        data_to_ms=count * HOUR,
        horizon_bars=TARGET.horizon_bars,
        count_trades=lambda _start, _end: 20,
        min_train_ms=count // 4 * HOUR,
        test_segment_ms=count // 8 * HOUR,
        test_segment_extended_ms=count // 8 * 3 // 2 * HOUR,
        min_trades_per_fold=1,
    )
    return (_history(BTC, candles),), split, candles


def _setup_entries(split: ResearchSplit, *, good_only: bool, count: int = COUNT) -> list[int]:
    """Час входу кожного пробою на hold-out з того, як намальовано ринок (не з коду допуску)."""
    entries: list[int] = []
    for step in range(_setups(count)):
        entry = (_FIRST_ENTRY + step * _SPACING) * HOUR
        # Угода має закритися до кінця даних (горизонт), інакше сигнал відкидається, як у фолді.
        if entry + TARGET.horizon_bars * HOUR >= split.holdout_to_ms:
            break
        if entry >= split.holdout_from_ms and (_good(step) or not good_only):
            entries.append(entry)
    return entries


def admission_sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    """Фабрика сесій допуску: кожна — savepoint тестового з'єднання, `commit` фіксує її (як окрема транзакція)."""
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


async def _record(conn: AsyncConnection, opening_id: int, histories: tuple[SymbolHistory, ...]) -> AdmissionDecision:
    """Справжній допуск: власні сесії з фабрики, запис комітиться до повернення результату."""
    return await record_holdout_admission(admission_sessions(conn), opening_id=opening_id, histories=histories)


@dataclasses.dataclass(frozen=True, slots=True)
class World:
    books: tuple[SymbolHistory, ...]
    split: ResearchSplit
    experiment_id: str
    trial_id: int
    version: str
    opening_id: int


async def _meta_world(
    session: AsyncSession,
    root: Path,
    *,
    version: str,
    label_type: str = "meta",
    books: tuple[SymbolHistory, ...] | None = None,
    split: ResearchSplit | None = None,
    booster: Callable[[Any, tuple[SymbolHistory, ...], ResearchSplit], Any] | None = None,
    backtest: bool = True,
    old_backtest: bool = False,
    data_hash: str | None = None,
    g1: dict[str, Any] | None = None,
    count: int = COUNT,
    limits: RiskLimits = LIVE_LIMITS,
    costs: CostModel | None = None,
) -> World:
    """Експеримент, спроба G1 з рецептом, модель допуску на даних до hold-out, її `data_hash` і відкриття."""
    recipe_costs = CostModel() if costs is None else costs
    if books is None or split is None:
        books, split, _candles = _market(count)
    params: dict[str, Any] = {
        "stage": "meta_model" if label_type == "meta" else "rule",
        "target": target_payload(TARGET),
        "costs": costs_payload(recipe_costs),
    }
    if backtest:
        params["backtest"] = backtest_payload(limits=limits, initial_equity=_EQUITY, maintenance_margin_rate=_MARGIN)
        if old_backtest:
            # Журнал до T2.23: семантики бектесту немає (рішення 0056).
            del params["backtest"]["semantics"]
    experiment_id = await create_experiment(
        session,
        split=split,
        research_line=BTC,
        symbols=(BTC,),
        label_type=label_type,
        primary_strategy=BREAKOUT.metadata(),
        params=params,
        seed=SEED,
    )
    fit = fit_frozen_meta(
        books, spec=BREAKOUT, split=split, trading_symbol=BTC, seed=SEED, costs=recipe_costs, params=TARGET
    )
    meta_only = label_type == "meta"
    trial_params: dict[str, Any] = {"strategy": BREAKOUT.metadata()}
    if meta_only:
        trial_params.update(
            {
                "lgbm": _lgbm_payload(fit.lgbm),
                "shuffled_labels": False,
                "decision": decision_payload(DecisionRule(), isotonic_calibrator()),
                "feature_schema_hash": fit.model.schema_hash,
            }
        )
    # 80 угод walk-forward спроби G1 — до hold-out; разом з hold-out ≥ 100 (ТЗ §5.3 п. 2).
    forward = [(_FIRST_ENTRY + step * _SPACING) * HOUR for step in range(80)]
    assert forward[-1] < split.holdout_from_ms
    inserted = await session.execute(
        insert(ExperimentTrial)
        .values(
            experiment_id=experiment_id,
            trial_no=1,
            state="COMPLETE",
            params=trial_params,
            oos_results=["1"] * len(forward),
            oos_entry_ms=forward,
            metrics={},
            created_at_ms=1,
        )
        .returning(ExperimentTrial.id)
    )
    trial_id = int(inserted.scalar_one())
    meta = build_metadata(
        model_version=version,
        label_type=label_type,
        spec=BREAKOUT,
        trade_symbol=BTC,
        train_symbols=(BTC,),
        feature_columns=fit.model.feature_columns,
        target=TARGET,
        costs=recipe_costs,
        rule=DecisionRule(),
        experiment_id=experiment_id,
        seed=SEED,
        # Дані допуску фіксуються хешем усіх рядів розбивки, включно із запечатаним вікном (рішення 0030).
        data_hash=hash_inputs(books, None) if data_hash is None else data_hash,
        git=GitState(commit="abc123", dirty=False),
        library_versions=current_library_versions(),
        train_range_ms=(split.data_from_ms, split.holdout_from_ms),
        recipe_lgbm=fit.lgbm if meta_only else None,
        coverage_ms=fit.coverage_ms,
        train_rows=fit.n_rows,
        include_holdout=False,
        calibrator_method="isotonic" if meta_only else None,
    )
    model = None
    if meta_only:
        model = booster_of(fit.model) if booster is None else booster(fit, books, split)
    write_artifact(root / version, meta, booster=model, calibrator=isotonic_calibrator() if meta_only else None)
    evidence = await register_model(session, root / version)
    opened = await _open_holdout(
        session,
        research_line=BTC,
        holdout_from_ms=split.holdout_from_ms,
        holdout_to_ms=split.holdout_to_ms,
        experiment_id=experiment_id,
        model_version=evidence,
        result={**_G1, "recheck": await recheck_record(session, trial_id), **(g1 or {}), "trial_id": trial_id},
    )
    return World(
        books=books,
        split=split,
        experiment_id=experiment_id,
        trial_id=trial_id,
        version=evidence,
        opening_id=opened.opening_id,
    )


async def _stored_result(session: AsyncSession, opening_id: int) -> dict[str, Any]:
    opening = await session.get(HoldoutOpening, opening_id, populate_existing=True)
    assert opening is not None
    return dict(opening.result or {})


async def test_admission_takes_no_reports_from_the_caller() -> None:
    """Підмінений звіт не дає допуску: допуск не приймає ні звітів, ні угод від викликача (знахідка A.9)."""
    names = set(inspect.signature(record_holdout_admission).parameters)
    assert names == {"sessions", "opening_id", "histories", "feature_data"}
    assert not names & {"report", "unfiltered", "scored_unfiltered", "walk_forward"}


@pytest.mark.slow
async def test_meta_admission_recomputes_the_holdout_from_data_and_model(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-001")
        decision = await record_holdout_admission(
            admission_sessions(conn), opening_id=world.opening_id, histories=world.books
        )
        stored = (await _stored_result(session, world.opening_id))["admission"]
    good = _setup_entries(world.split, good_only=True)
    every = _setup_entries(world.split, good_only=False)
    assert len(good) >= 30
    # Фільтр узяв рівно добрі пробої hold-out; правило без фільтра — усі пробої; фічі валідні на кожному.
    assert list(decision.holdout_entry_ms) == good
    assert decision.passed, decision.reasons
    assert decision.unfiltered_net is not None
    assert decision.scored_unfiltered_net is not None
    assert decision.filtered_net > decision.scored_unfiltered_net
    assert decision.scored_unfiltered_net == decision.unfiltered_net
    assert decision.oos_trades == 80 + len(good)
    assert stored["n_signals"] == {"filtered": len(good), "scored": len(every), "unfiltered": len(every)}
    assert stored["data_hash"] == hash_inputs(world.books, None)
    assert stored["backtest"] == backtest_payload(
        limits=LIVE_LIMITS, initial_equity=_EQUITY, maintenance_margin_rate=_MARGIN
    )
    assert stored["trial_id"] == world.trial_id
    assert stored["holdout_entry_ms"] == good


@pytest.mark.slow
async def test_meta_admission_is_reproduced_by_an_independent_model_of_the_same_recipe(
    conn: AsyncConnection, tmp_path: Path
) -> None:
    """Той самий рецепт на тих самих даних — той самий допуск: від викликача не залежить нічого."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        books, split, _candles = _market()
        first = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-011", books=books, split=split)
        second = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-012", books=books, split=split)
        await _record(conn, first.opening_id, books)
        await _record(conn, second.opening_id, books)
        one = (await _stored_result(session, first.opening_id))["admission"]
        two = (await _stored_result(session, second.opening_id))["admission"]
    for payload in (one, two):
        payload.pop("trial_id")
        payload.pop("evaluated_at_ms")
    assert one == two


async def test_forged_holdout_candles_are_refused_and_nothing_is_written(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-021")
        # Поганий пробій hold-out перемальовано на добрий: модель і звіти цього не бачать, хеш даних — бачить.
        bad = next(
            entry
            for entry in _setup_entries(world.split, good_only=False)
            if entry not in _setup_entries(world.split, good_only=True)
        )
        decision_index = bad // HOUR - 1
        candles = list(world.books[0].candles)
        candles[decision_index] = _bar(decision_index, "100", "102", "99.5", "101.5")
        candles[decision_index + 1] = _bar(decision_index + 1, "100", "110", "99.5", "100")
        forged = (world.books[0].model_copy(update={"candles": tuple(candles)}),)
        with pytest.raises(ArtifactError, match="data_hash"):
            await _record(conn, world.opening_id, forged)
        assert "admission" not in await _stored_result(session, world.opening_id)
        # Інший набір символів — теж не ті дані.
        with pytest.raises(ArtifactError, match="символ"):
            await _record(conn, world.opening_id, ())
        assert "admission" not in await _stored_result(session, world.opening_id)


@pytest.mark.slow
async def test_a_model_the_recipe_does_not_reproduce_is_refused(conn: AsyncConnection, tmp_path: Path) -> None:
    """Модель допуску, що бачила hold-out або не з рецепта, не оцінює hold-out: відтворення рецептом раніше за звіти."""

    def seen_holdout(_fit: Any, books: tuple[SymbolHistory, ...], split: ResearchSplit) -> Any:
        grant = _grant_holdout(1, split.holdout_from_ms, split.holdout_to_ms)
        granted = fit_frozen_meta(
            books,
            spec=BREAKOUT,
            split=split,
            trading_symbol=BTC,
            seed=SEED,
            costs=CostModel(),
            params=TARGET,
            holdout_grant=grant,
        )
        return booster_of(granted.model)

    def foreign(fit: Any, _books: tuple[SymbolHistory, ...], _split: ResearchSplit) -> Any:
        return random_booster(len(fit.model.columns))

    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        books, split, _candles = _market()
        for index, booster in enumerate((seen_holdout, foreign)):
            world = await _meta_world(
                session,
                tmp_path,
                version=f"lgbm-meta-2026-11-18-03{index}",
                books=books,
                split=split,
                booster=booster,
            )
            with pytest.raises(ArtifactError, match="не відтворюється"):
                await _record(conn, world.opening_id, books)
            assert "admission" not in await _stored_result(session, world.opening_id)


async def test_an_experiment_without_backtest_settings_is_refused(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-041", backtest=False)
        with pytest.raises(ArtifactError, match="бектест"):
            await _record(conn, world.opening_id, world.books)
        assert "admission" not in await _stored_result(session, world.opening_id)


async def test_an_experiment_of_the_old_backtest_semantics_is_refused(conn: AsyncConnection, tmp_path: Path) -> None:
    # Рішення 0056 (T2.23): спроби, пораховані бектестом, що входив на свічці виходу за open, допуску не мають.
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-041", old_backtest=True)
        with pytest.raises(ArtifactError, match="семантики"):
            await _record(conn, world.opening_id, world.books)
        assert "admission" not in await _stored_result(session, world.opening_id)


async def test_a_model_with_a_data_hash_of_other_data_is_refused(conn: AsyncConnection, tmp_path: Path) -> None:
    """Модель допуску, зареєстрована без хешу даних розбивки (напр. ряди, обрізані до hold-out), — відмова."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        books, split, _candles = _market()
        cut = (
            books[0].model_copy(
                update={"candles": tuple(bar for bar in books[0].candles if bar.open_time_ms < split.holdout_from_ms)}
            ),
        )
        world = await _meta_world(
            session,
            tmp_path,
            version="lgbm-meta-2026-11-18-051",
            books=books,
            split=split,
            data_hash=hash_inputs(cut, None),
        )
        with pytest.raises(ArtifactError, match="data_hash"):
            await _record(conn, world.opening_id, books)
        # Ряди, на які вказує хеш моделі, обрізані до hold-out: оцінювати нічого, і відкриття не згорає.
        with pytest.raises(ArtifactError, match="не покривають запечатаний hold-out"):
            await _record(conn, world.opening_id, cut)
        assert "admission" not in await _stored_result(session, world.opening_id)


async def test_rule_only_admission_trades_every_rule_signal_of_the_holdout(
    conn: AsyncConnection, tmp_path: Path
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="rule-only-2026-11-18-001", label_type="rule_only")
        decision = await record_holdout_admission(
            admission_sessions(conn), opening_id=world.opening_id, histories=world.books
        )
        stored = (await _stored_result(session, world.opening_id))["admission"]
    every = _setup_entries(world.split, good_only=False)
    # Без фільтра торгуються всі пробої hold-out, і погані теж — зі збитком.
    assert list(decision.holdout_entry_ms) == every
    assert any(value < 0 for value in decision.holdout_r)
    assert any(value > 0 for value in decision.holdout_r)
    assert decision.unfiltered_net is None
    assert decision.scored_unfiltered_net is None
    assert stored["n_signals"] == {"filtered": len(every), "scored": None, "unfiltered": None}


@pytest.mark.slow
async def test_a_concurrent_admission_during_the_computation_wins_and_this_one_writes_nothing(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Звіти рахуються поза lock; запис — під lock з повторною перевіркою відкриття."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-061")
        original = artifacts_module._holdout_reports

        async def racing(*args: Any, **kwargs: Any) -> Any:
            computed = await original(*args, **kwargs)
            async with AsyncSession(bind=conn) as other:
                opening = await other.get(HoldoutOpening, world.opening_id)
                assert opening is not None
                await other.execute(
                    update(HoldoutOpening)
                    .where(HoldoutOpening.id == world.opening_id)
                    .values(result={**dict(opening.result or {}), "admission": {"passed": False}})
                )
            return computed

        monkeypatch.setattr(artifacts_module, "_holdout_reports", racing)
        with pytest.raises(ArtifactError, match="уже записаний"):
            await _record(conn, world.opening_id, world.books)
        assert (await _stored_result(session, world.opening_id))["admission"] == {"passed": False}


@pytest.mark.slow
async def test_retrain_refuses_histories_other_than_the_admission_data(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Перенавчання вчиться на тих самих даних, на яких допуск перевірив hold-out (дані hold-out звірені)."""
    monkeypatch.setattr("app.ml.artifacts.read_git_state", lambda _root: GitState(commit="def456", dirty=False))
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-071")
        assert (await _record(conn, world.opening_id, world.books)).passed
        candles = list(world.books[0].candles)
        last = candles[-1]
        candles[-1] = _bar(last.open_time_ms // HOUR, "100", "101", "99", "100.5")
        changed = (world.books[0].model_copy(update={"candles": tuple(candles)}),)
        with pytest.raises(ArtifactError, match="data_hash"):
            await retrain_registered_recipe(
                session, changed, validation_version=world.version, root=tmp_path, at_ms=world.split.data_to_ms
            )
        retrained = await retrain_registered_recipe(
            session, world.books, validation_version=world.version, root=tmp_path, at_ms=world.split.data_to_ms
        )
        assert retrained.startswith("lgbm-meta-")


async def test_holdout_signals_and_backtest_are_computed_only_by_the_admission() -> None:
    """Сигнали й бектест запечатаного вікна — лише в `record_holdout_admission` (hold-out — лише за відкриттям)."""
    # Голий ідентифікатор, не лише виклик: імпорт під іншим ім'ям чи `getattr` за рядком теж його містять.
    defined_in = {
        "_holdout_signals": "ml/direct_model.py",
        "_holdout_meta_signals": "ml/meta_model.py",
        "_holdout_rule_signals": "ml/meta_model.py",
        "_backtest_holdout_signals": "ml/strategy.py",
    }
    for name, home in defined_in.items():
        pattern = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(name)}(?![A-Za-z0-9_])")
        users = sorted(
            str(path.relative_to(_APP))
            for path in _APP.rglob("*.py")
            if pattern.search(path.read_text(encoding="utf-8"))
        )
        assert users == sorted({home, "ml/artifacts.py"}), name


# ---------------------------------------------------------------- один допуск на відкриття, без другого шансу

# Менший ринок для перевірок запису: допуск рахується так само, лише угод менше.
SMALL = 6000


async def _second_opening(session: AsyncSession, world: World, *, version: str | None = None) -> int:
    opened = await _open_holdout(
        session,
        research_line=BTC,
        holdout_from_ms=world.split.holdout_from_ms,
        holdout_to_ms=world.split.holdout_to_ms,
        experiment_id=world.experiment_id,
        model_version=world.version if version is None else version,
        result={**_G1, "trial_id": world.trial_id, "recheck": await recheck_record(session, world.trial_id)},
    )
    return opened.opening_id


async def test_admission_is_written_once_and_only_on_a_g1_opening(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-101", count=SMALL)
        await _record(conn, world.opening_id, world.books)
        admission = (await _stored_result(session, world.opening_id))["admission"]
        # Seed bootstrap — артефакту, реплік — модуля, ліміт просадки — Risk Engine, частка фолдів — з G1.
        assert admission["seed"] == SEED
        assert admission["n_replicates"] == DEFAULT_BOOTSTRAP_REPLICATES
        assert admission["max_drawdown_limit_pct"] == "0.10"
        assert admission["profitable_fold_share"] == "0.80"
        assert admission["trial_id"] == world.trial_id
        assert (admission["window_from_ms"], admission["window_to_ms"]) == (
            world.split.holdout_from_ms,
            world.split.holdout_to_ms,
        )
        with pytest.raises(ArtifactError, match="уже записаний"):
            await _record(conn, world.opening_id, world.books)
        not_g1 = await _open_holdout(
            session,
            research_line=BTC,
            holdout_from_ms=world.split.holdout_from_ms,
            holdout_to_ms=world.split.holdout_to_ms,
            experiment_id=world.experiment_id,
            model_version=world.version,
            result={**_G1, "passed": False, "trial_id": world.trial_id},
        )
        with pytest.raises(ArtifactError, match="Gate G1"):
            await record_holdout_admission(
                admission_sessions(conn), opening_id=not_g1.opening_id, histories=world.books
            )


async def test_admission_takes_fold_share_from_g1_and_gives_no_second_chance(
    conn: AsyncConnection, tmp_path: Path
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(
            session,
            tmp_path,
            version="lgbm-meta-2026-11-18-111",
            count=SMALL,
            g1={"profitable_fold_share": "0.60"},
        )
        failed = await record_holdout_admission(
            admission_sessions(conn), opening_id=world.opening_id, histories=world.books
        )
        assert failed.passed is False
        assert REASON_FOLD_SHARE in failed.reasons
        # Друге відкриття тієї самої моделі й спроби з чесним G1 не дає ще одного допуску.
        second = await _second_opening(session, world)
        with pytest.raises(ArtifactError, match="уже перевірявся"):
            await _record(conn, second, world.books)
        with pytest.raises(ArtifactError, match="невдалий допуск"):
            await retrain_registered_recipe(session, world.books, validation_version=world.version, root=tmp_path)


async def test_the_same_g1_trial_gets_no_second_admission_through_another_model(
    conn: AsyncConnection, tmp_path: Path
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(
            session,
            tmp_path,
            version="lgbm-meta-2026-11-18-121",
            count=SMALL,
            g1={"profitable_fold_share": "0.60"},
        )
        assert (await _record(conn, world.opening_id, world.books)).passed is False
        # Інша модель того самого рецепта й тієї самої спроби G1 — друге відкриття, але не другий допуск.
        other_version = "lgbm-meta-2026-11-18-122"
        source = await session.get(ModelArtifact, world.version)
        assert source is not None
        meta = {**dict(source.metadata_json), "model_version": other_version}
        fit = fit_frozen_meta(
            world.books,
            spec=BREAKOUT,
            split=world.split,
            trading_symbol=BTC,
            seed=SEED,
            costs=CostModel(),
            params=TARGET,
        )
        write_artifact(tmp_path / other_version, meta, booster=booster_of(fit.model), calibrator=isotonic_calibrator())
        other = await register_model(session, tmp_path / other_version)
        second = await _second_opening(session, world, version=other)
        with pytest.raises(ArtifactError, match="уже перевірявся"):
            await _record(conn, second, world.books)


async def test_failed_admission_from_another_session_blocks_the_second_opening(
    conn: AsyncConnection, tmp_path: Path
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as researcher:
        world = await _meta_world(
            researcher,
            tmp_path,
            version="lgbm-meta-2026-11-18-131",
            count=SMALL,
            g1={"profitable_fold_share": "0.60"},
        )
        second = await _second_opening(researcher, world)
        cached = await researcher.get(HoldoutOpening, world.opening_id)
        assert cached is not None
        assert "admission" not in dict(cached.result or {})
        failed = await record_holdout_admission(
            admission_sessions(conn), opening_id=world.opening_id, histories=world.books
        )
        assert failed.passed is False
        with pytest.raises(ArtifactError, match="уже перевірявся"):
            await _record(conn, second, world.books)
        with pytest.raises(ArtifactError, match="невдалий допуск"):
            await retrain_registered_recipe(researcher, world.books, validation_version=world.version, root=tmp_path)


# ---------------------------------------------------------------- direct


async def _direct_world(
    session: AsyncSession,
    root: Path,
    *,
    version: str,
    books: tuple[SymbolHistory, ...],
    split: ResearchSplit,
) -> World:
    """Експеримент `direct` з `params.backtest`, спроба G1, модель допуску на даних до hold-out і відкриття."""
    params = {
        **direct_recipe(shuffled_labels=False),
        "target": target_payload(DIRECT_TARGET),
        "costs": costs_payload(CostModel()),
        "backtest": backtest_payload(limits=LIVE_LIMITS, initial_equity=_EQUITY, maintenance_margin_rate=_MARGIN),
    }
    experiment_id = await create_experiment(
        session,
        split=split,
        research_line=BTC,
        symbols=(BTC,),
        label_type="direct",
        primary_strategy={},
        params=params,
        seed=SEED,
    )
    fit = fit_frozen_direct(books, split=split, trading_symbol=BTC, seed=SEED, costs=CostModel(), params=DIRECT_TARGET)
    trial_id = await _direct_trial(session, experiment_id, schema=fit.model.schema_hash)
    meta = build_metadata(
        model_version=version,
        label_type="direct",
        spec=None,
        trade_symbol=BTC,
        train_symbols=(BTC,),
        feature_columns=fit.model.feature_columns,
        target=DIRECT_TARGET,
        costs=CostModel(),
        rule=DecisionRule(),
        experiment_id=experiment_id,
        seed=SEED,
        data_hash=hash_inputs(books, None),
        git=GitState(commit="abc123", dirty=False),
        library_versions=current_library_versions(),
        train_range_ms=(split.data_from_ms, split.holdout_from_ms),
        recipe_lgbm=fit.lgbm,
        coverage_ms=fit.coverage_ms,
        train_rows=fit.n_rows,
        include_holdout=False,
        calibrator_method="isotonic",
    )
    write_artifact(root / version, meta, booster=booster_of(fit.model), calibrator=isotonic_calibrator())
    evidence = await register_model(session, root / version)
    opened = await _open_holdout(
        session,
        research_line=BTC,
        holdout_from_ms=split.holdout_from_ms,
        holdout_to_ms=split.holdout_to_ms,
        experiment_id=experiment_id,
        model_version=evidence,
        result={**_G1, "trial_id": trial_id, "recheck": await recheck_record(session, trial_id)},
    )
    return World(
        books=books,
        split=split,
        experiment_id=experiment_id,
        trial_id=trial_id,
        version=evidence,
        opening_id=opened.opening_id,
    )


@pytest.mark.slow
async def test_direct_admission_is_recomputed_from_data_and_model_and_reproduced(
    conn: AsyncConnection, tmp_path: Path
) -> None:
    books, split = _three_folds()
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        first = await _direct_world(session, tmp_path, version="lgbm-direct-2026-11-18-001", books=books, split=split)
        second = await _direct_world(session, tmp_path, version="lgbm-direct-2026-11-18-002", books=books, split=split)
        decision = await record_holdout_admission(
            admission_sessions(conn), opening_id=first.opening_id, histories=books
        )
        await _record(conn, second.opening_id, books)
        one = (await _stored_result(session, first.opening_id))["admission"]
        two = (await _stored_result(session, second.opening_id))["admission"]
    assert decision.unfiltered_net is None
    assert decision.scored_unfiltered_net is None
    assert one["n_signals"]["scored"] is None
    assert one["n_signals"]["unfiltered"] is None
    assert one["n_signals"]["filtered"] >= decision.holdout_trades
    assert one["data_hash"] == hash_inputs(books, None)
    assert all(split.holdout_from_ms <= entry < split.holdout_to_ms for entry in decision.holdout_entry_ms)
    assert decision.oos_trades == len(walk_forward_trades()) + decision.holdout_trades
    for payload in (one, two):
        payload.pop("trial_id")
        payload.pop("evaluated_at_ms")
    assert one == two


async def test_direct_admission_refuses_forged_holdout_candles(conn: AsyncConnection, tmp_path: Path) -> None:
    books, split = _three_folds()
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _direct_world(session, tmp_path, version="lgbm-direct-2026-11-18-011", books=books, split=split)
        candles = list(books[0].candles)
        index = next(i for i, bar in enumerate(candles) if bar.open_time_ms >= split.holdout_from_ms) + 3
        bar = candles[index]
        candles[index] = bar.model_copy(update={"high": bar.high + Decimal("5"), "close": bar.close + Decimal("1")})
        forged = (books[0].model_copy(update={"candles": tuple(candles)}),)
        with pytest.raises(ArtifactError, match="data_hash"):
            await _record(conn, world.opening_id, forged)
        assert "admission" not in await _stored_result(session, world.opening_id)


# ---------------------------------------------------------------- бектест допуску — з лімітами live (рішення 0030)


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"limits": LIVE_LIMITS.model_copy(update={"risk_per_trade_pct": Decimal("0.0005")})}, "risk_per_trade_pct"),
        ({"limits": LIVE_LIMITS.model_copy(update={"max_drawdown_pct": Decimal("0.05")})}, "max_drawdown_pct"),
        ({"limits": LIVE_LIMITS.model_copy(update={"daily_loss_limit_pct": Decimal("0.5")})}, "daily_loss_limit_pct"),
        ({"limits": LIVE_LIMITS.model_copy(update={"max_notional_per_symbol_usd": Decimal("1000")})}, "розмір угод"),
        ({"limits": LIVE_LIMITS.model_copy(update={"min_equity_usd": Decimal("9500")})}, "min_equity_usd"),
        ({"costs": CostModel(slippage_entry_atr=Decimal(0))}, "slippage_entry_atr"),
        ({"costs": CostModel(slippage_sl_atr=Decimal("0.05"))}, "slippage_sl_atr"),
        ({"costs": CostModel(taker_fee_rate=Decimal("0.0002"))}, "taker_fee_rate"),
        # Колишній default (до T2.22): `exp-0001…0012` допуску не отримають (рішення 0056).
        (
            {"costs": CostModel(taker_fee_rate=Decimal("0.00055"), maker_fee_rate=Decimal("0.00055"))},
            "taker_fee_rate, maker_fee_rate",
        ),
    ],
)
async def test_admission_backtest_runs_only_with_live_limits_and_base_costs(
    conn: AsyncConnection, tmp_path: Path, changes: dict[str, Any], reason: str
) -> None:
    """Менший ризик на угоду, раніший HALT чи дешевші витрати штучно покращують hold-out (ТЗ §5.3 п. 3)."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-201", count=SMALL, **changes)
        with pytest.raises(ArtifactError, match=reason):
            await _record(conn, world.opening_id, world.books)
        assert "admission" not in await _stored_result(session, world.opening_id)


async def test_more_pessimistic_costs_are_accepted(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        costs = CostModel(slippage_entry_atr=Decimal("0.10"), taker_fee_rate=Decimal("0.0007"))
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-211", count=SMALL, costs=costs)
        await _record(conn, world.opening_id, world.books)
        assert "admission" in await _stored_result(session, world.opening_id)


# ---------------------------------------------------------------- повна сітка свічок hold-out


@pytest.mark.parametrize("where", ["holdout", "lookback"])
async def test_a_missing_candle_of_the_trading_symbol_is_refused_even_with_its_own_hash(
    conn: AsyncConnection, tmp_path: Path, where: str
) -> None:
    """Вирізана свічка перед збитковим сигналом прибрала б його з оцінки: хеш таких рядів її не помічає."""
    books, split, candles = _market(SMALL)
    bad = next(
        entry
        for entry in _setup_entries(split, good_only=False, count=SMALL)
        if entry not in _setup_entries(split, good_only=True, count=SMALL)
    )
    cut_time = bad - 2 * HOUR if where == "holdout" else split.holdout_from_ms - 100 * HOUR
    holed = (books[0].model_copy(update={"candles": tuple(bar for bar in candles if bar.open_time_ms != cut_time)}),)
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(
            session,
            tmp_path,
            version=f"lgbm-meta-2026-11-18-22{where[0]}",
            books=holed,
            split=split,
        )
        with pytest.raises(ArtifactError, match="повною сіткою"):
            await _record(conn, world.opening_id, holed)
        assert "admission" not in await _stored_result(session, world.opening_id)


# ---------------------------------------------------------------- look-ahead саме в шляху допуску


@pytest.mark.slow
async def test_the_holdout_decision_at_t_does_not_see_candles_from_t(conn: AsyncConnection, tmp_path: Path) -> None:
    """Результат доброго пробою перемальовано на SL зі свічки входу `t`: рішення фільтра на `t` те саме, угода — збиток.

    Фільтр, що підглядав би мітку чи свічки від `t`, відкинув би цей вхід. Модель допуску не змінюється (hold-out
    вона не бачить), змінюються лише ряди hold-out і їхній хеш.
    """
    books, split, candles = _market()
    good = _setup_entries(split, good_only=True)
    target = good[len(good) // 2]
    index = target // HOUR
    changed = list(candles)
    changed[index] = _bar(index, "100", "100.5", "90", "95")
    repainted = (books[0].model_copy(update={"candles": tuple(changed)}),)
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        honest = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-231", books=books, split=split)
        peeked = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-232", books=repainted, split=split)
        before = await _record(conn, honest.opening_id, books)
        after = await _record(conn, peeked.opening_id, repainted)
    assert list(before.holdout_entry_ms) == good
    # До `t` включно рішення ті самі: свічки від `t` у них не входять. Пізніші входи бачать змінену свічку в
    # минулому — це законно, тож вони тут не порівнюються.
    position = good.index(target)
    assert list(after.holdout_entry_ms[: position + 1]) == good[: position + 1]
    assert before.holdout_r[position] > 0
    assert after.holdout_r[position] < 0


# ---------------------------------------------------------------- повний ланцюг: допуск → перенавчання → CANDIDATE


@pytest.mark.slow
async def test_a_computed_admission_leads_to_a_candidate_only_with_its_own_trades(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("app.ml.artifacts.read_git_state", lambda _root: GitState(commit="def456", dirty=False))
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _meta_world(session, tmp_path, version="lgbm-meta-2026-11-18-241")
        decision = await _record(conn, world.opening_id, world.books)
        assert decision.passed, decision.reasons
        retrained = await retrain_registered_recipe(
            session, world.books, validation_version=world.version, root=tmp_path, at_ms=world.split.data_to_ms
        )
        forward = tuple(trade((_FIRST_ENTRY + step * _SPACING) * HOUR, Decimal("1")) for step in range(80))
        holdout = tuple(
            trade(entry, value) for entry, value in zip(decision.holdout_entry_ms, decision.holdout_r, strict=True)
        )
        # Угоди коридора — рівно walk-forward журналу і hold-out допуску; інші — відмова.
        with pytest.raises(ArtifactError, match="коридор"):
            await promote_to_candidate(session, model_version=retrained, oos_trades=forward + holdout[:-1])
        meta = await promote_to_candidate(session, model_version=retrained, oos_trades=forward + holdout)
        assert meta["status"] == "CANDIDATE"
        assert meta["metrics"]["trades"] == decision.holdout_trades
        row = await session.get(ModelArtifact, retrained)
        assert row is not None
        assert row.status == "CANDIDATE"
