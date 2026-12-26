"""Зведення досліджень для ML Studio: етапи воронки, вердикт, причини й пороги (T6.13).

Етапи після G1 (hold-out, допуск, `CANDIDATE`, `APPROVED`) перевіряються з підмінним переглядом G1: зібрати журнал,
що чесно проходить G1, — окрема задача тестів `test_gate_g1.py`. Сам G1 тут проганяється справжнім
`preview_gate_g1` на журналі, що його не проходить, і перевіряється, що зведення нічого не пише.
"""

from __future__ import annotations

from collections.abc import Sequence
from decimal import Decimal
from typing import Any, cast

import pytest
from sqlalchemy import Table, func, insert, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from app.api.models import AUDIT_ACTION_MODEL_APPROVE
from app.ml import research_summary as rs
from app.ml.artifacts import HOLDOUT_MIN_NET_PF, HOLDOUT_MIN_TRADES, REASON_NET_PF
from app.ml.models import (
    HOLDOUT_OPENING_LIMIT,
    Experiment,
    ExperimentTrial,
    HoldoutOpening,
    ModelArtifact,
    TrialInvalidation,
)
from app.ml.statistics import (
    DSR_MIN,
    G1_DSR,
    G1_FILTER,
    G1_MEDIAN_PF,
    G1_MIN_TRADES_TOTAL,
    G1_PBO,
    G1_STRESS,
    HOLDOUT_BLOCK_COSTS,
    HOLDOUT_BLOCK_DERIVATIVES,
    HOLDOUT_BLOCK_LIMITS,
    HOLDOUT_BLOCK_ORDER_FLOW,
    HOLDOUT_BLOCK_REOPEN,
    HOLDOUT_BLOCK_TIMEFRAME,
    HOLDOUT_BLOCK_TREES,
    MEDIAN_PF_MIN,
    MIN_OOS_TRADES,
    PBO_MAX,
    PROFITABLE_FOLD_SHARE,
    FoldOutcome,
    G1Preview,
    GateDecision,
    GateThresholds,
    preview_gate_g1,
)
from app.ml.validation import HOUR_MS, backtest_payload, costs_payload
from app.risk.costs import CostModel
from app.risk.limits import RiskLimits
from tests.db.factories import invalidate, make_audit, model_values
from tests.ml.test_gate_g1 import _split, _strong_and_junk

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

BTC = "BTC/USDT:USDT"
HOLDOUT = (5_000 * HOUR_MS, 6_000 * HOUR_MS)
_BACKTEST = backtest_payload(
    limits=RiskLimits(min_equity_usd=Decimal("100"), max_notional_per_symbol_usd=Decimal("1000000")),
    initial_equity=Decimal("10000"),
    maintenance_margin_rate=Decimal("0.005"),
)


def _sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


def _params(*, bar_ms: int = HOUR_MS, stage: str = "meta_model", **extra: Any) -> dict[str, Any]:
    return {
        "stage": stage,
        "validation": {"bar_ms": bar_ms, "holdout_from_ms": HOLDOUT[0], "holdout_to_ms": HOLDOUT[1]},
        "backtest": _BACKTEST,
        "costs": costs_payload(CostModel()),
        "target": {"tp_atr_mult": "2", "sl_atr_mult": "1", "horizon_bars": 24},
        **extra,
    }


async def _experiment(
    conn: AsyncConnection,
    experiment_id: str,
    *,
    label_type: str = "meta",
    timeframe: str = "1h",
    primary: dict[str, Any] | None = None,
    params: dict[str, Any] | None = None,
) -> str:
    await conn.execute(
        insert(Experiment).values(
            id=experiment_id,
            research_line=BTC,
            symbols=[BTC],
            timeframe=timeframe,
            label_type=label_type,
            primary_strategy=primary if primary is not None else {"name": "ema_cross", "params": {"fast": 20}},
            params=params if params is not None else _params(),
            seed=1,
            data_from_ms=0,
            data_to_ms=HOLDOUT[1],
        )
    )
    return experiment_id


async def _trial(
    conn: AsyncConnection,
    experiment_id: str,
    trial_no: int,
    *,
    state: str = "COMPLETE",
    params: dict[str, Any] | None = None,
    metrics: dict[str, Any] | None = None,
    results: Sequence[str] = (),
) -> int:
    row = await conn.execute(
        insert(ExperimentTrial)
        .values(
            experiment_id=experiment_id,
            trial_no=trial_no,
            state=state,
            params=params if params is not None else {"name": f"t{trial_no}"},
            oos_results=list(results),
            oos_entry_ms=[HOUR_MS * (index + 1) for index in range(len(results))],
            metrics=metrics if metrics is not None else {},
        )
        .returning(ExperimentTrial.id)
    )
    return int(row.scalar_one())


def _fold_metrics(index: int, net: str) -> dict[str, Any]:
    """Фолд журналу в тому вигляді, що пише `record_trial`: торговий символ і його метрики."""
    return {
        "fold_index": index,
        "test_start_ms": index * 24 * HOUR_MS,
        "test_end_ms": (index + 1) * 24 * HOUR_MS,
        "below_min_trades": False,
        "cost_factor": "1",
        "trading": {"n_signals": 2, "metrics": {"n_trades": 2, "total_net_usd": net, "profit_factor": None}},
    }


def _preview(trial_id: int, reasons: tuple[str, ...] = (), **kw: Any) -> G1Preview:
    decision = GateDecision(
        passed=not reasons,
        reasons=reasons,
        dsr=kw.get("dsr", Decimal("0.97")),
        pbo=kw.get("pbo", Decimal("0.2")),
        n_trials=kw.get("n_trials", 40),
        n_trades=kw.get("n_trades", 150),
        median_pf=kw.get("median_pf", Decimal("1.3")),
        median_pf_unbounded=False,
        profitable_fold_share=kw.get("share", Decimal("0.8")),
    )
    fold = FoldOutcome(
        n_trades=25,
        n_signals=30,
        total_net_usd=Decimal("10"),
        profit_factor=Decimal("1.3"),
        below_min_trades=False,
        cost_factor=Decimal("1"),
    )
    return G1Preview(
        trial_id=trial_id,
        decision=decision,
        dsr=decision.dsr,
        pbo=decision.pbo,
        n_trials=decision.n_trials,
        thresholds=GateThresholds(),
        folds=(fold,) * 6,
        unfiltered_total_net=Decimal("-5"),
        scored_unfiltered_total_net=Decimal("-3"),
    )


def _gate(reasons: tuple[str, ...] = (), **kw: Any) -> Any:
    calls: list[int] = []

    async def gate(_session: AsyncSession, *, experiment_id: str, trial_id: int) -> G1Preview:
        calls.append(trial_id)
        return _preview(trial_id, reasons, **kw)

    gate.calls = calls  # type: ignore[attr-defined]
    return gate


async def _summary(conn: AsyncConnection, experiment_id: str, gate: Any) -> rs.ResearchSummary:
    detail = await rs.research_detail(_sessions(conn), experiment_id, gate=gate)
    assert detail is not None
    return detail.summary


def _states(summary: rs.ResearchSummary) -> dict[str, str]:
    return {item.stage: item.status for item in summary.stages}


async def _opening(conn: AsyncConnection, experiment_id: str, trial_id: int, *, result: dict[str, Any]) -> str:
    version = f"m-{experiment_id}"
    await conn.execute(insert(ModelArtifact).values(model_values(version, experiment_id=experiment_id)))
    await conn.execute(
        insert(HoldoutOpening).values(
            research_line=BTC,
            holdout_from_ms=HOLDOUT[0],
            holdout_to_ms=HOLDOUT[1],
            opening_no=1,
            experiment_id=experiment_id,
            model_version=version,
            result={"gate": "G1", "passed": True, "trial_id": trial_id, "dsr": "0.97", "pbo": "0.2", **result},
        )
    )
    return version


def _admission(passed: bool, reasons: list[str]) -> dict[str, Any]:
    return {
        "passed": passed,
        "reasons": reasons,
        "holdout_trades": 31,
        "holdout_net_pf": "1.1" if REASON_NET_PF in reasons else "1.4",
        "holdout_pf_unbounded": False,
        "oos_trades": 130,
        "max_drawdown_pct": "4",
        "max_drawdown_limit_pct": "15",
        "lower_pf_above_one": True,
        "profitable_fold_share": "0.8",
    }


# ---------------------------------------------------------------- вибір спроби


async def test_representative_trial_prefers_opening_then_only_then_optuna_best(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9101")
    optuna = {"optuna": {"number": 0, "state": "COMPLETE", "value": "1.5", "steps": []}}
    low = await _trial(conn, exp, 1, params={**optuna, "optuna": {**optuna["optuna"], "value": "1.5"}})
    high = await _trial(conn, exp, 2, params={**optuna, "optuna": {**optuna["optuna"], "value": "2.5"}})
    failed = await _trial(conn, exp, 3, state="FAILED")
    baseline = await _trial(conn, exp, 4, params={"name": "always_flat", "params": {}})
    async with _sessions(conn)() as session:
        rows = list((await session.scalars(select(ExperimentTrial).where(ExperimentTrial.experiment_id == exp))).all())
    pick = rs.representative_trial(rows, invalidated=set(), opened_trial_id=None)
    assert (pick[0].id if pick[0] else None, pick[1]) == (high, rs.SELECTION_OPTUNA_BEST)
    pick = rs.representative_trial(rows, invalidated={high}, opened_trial_id=None)
    assert (pick[0].id if pick[0] else None, pick[1]) == (low, rs.SELECTION_ONLY)
    pick = rs.representative_trial(rows, invalidated=set(), opened_trial_id=low)
    assert (pick[0].id if pick[0] else None, pick[1]) == (low, rs.SELECTION_OPENING)
    # FAILED, недійсна і бейзлайн за дослідження не судять.
    pick = rs.representative_trial(rows, invalidated={low, high}, opened_trial_id=None)
    assert pick == (None, None)
    assert failed
    assert baseline


async def test_no_trials_and_only_failed_trials_stop_at_training(conn: AsyncConnection) -> None:
    empty = await _experiment(conn, "exp-9102")
    failed = await _experiment(conn, "exp-9103")
    await _trial(conn, failed, 1, state="FAILED")
    gate = _gate()
    first = await _summary(conn, empty, gate)
    second = await _summary(conn, failed, gate)
    assert (first.verdict, first.stopped_at, [r.code for r in first.reasons]) == (
        rs.VERDICT_REJECTED,
        rs.STAGE_TRAINING,
        [rs.REASON_NO_TRIALS],
    )
    assert [r.code for r in second.reasons] == [rs.REASON_NO_COMPLETE_TRIAL]
    assert _states(second)[rs.STAGE_TRAINING] == rs.STATUS_FAILED
    assert _states(second)[rs.STAGE_G1] == rs.STATUS_NOT_REACHED
    assert gate.calls == []


# ---------------------------------------------------------------- фолди і G1


async def test_fold_reasons_stop_at_walk_forward_before_g1(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9104")
    trial = await _trial(conn, exp, 1)
    summary = await _summary(conn, exp, _gate((G1_MIN_TRADES_TOTAL, G1_MEDIAN_PF)))
    states = _states(summary)
    assert (summary.verdict, summary.stopped_at) == (rs.VERDICT_REJECTED, rs.STAGE_WALK_FORWARD)
    assert (states[rs.STAGE_TRAINING], states[rs.STAGE_WALK_FORWARD], states[rs.STAGE_G1]) == (
        rs.STATUS_PASSED,
        rs.STATUS_FAILED,
        rs.STATUS_NOT_REACHED,
    )
    assert [r.code for r in summary.reasons] == [G1_MIN_TRADES_TOTAL, G1_MEDIAN_PF]
    assert summary.trial_id == trial


async def test_dsr_and_pbo_stop_at_g1_with_thresholds_from_statistics(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9105")
    await _trial(conn, exp, 1)
    detail = await rs.research_detail(
        _sessions(conn), exp, gate=_gate((G1_DSR, G1_PBO), dsr=Decimal("0.4"), pbo=Decimal("0.6"))
    )
    assert detail is not None
    assert detail.gate is not None
    assert (detail.summary.stopped_at, [r.code for r in detail.summary.reasons]) == (rs.STAGE_G1, [G1_DSR, G1_PBO])
    assert _states(detail.summary)[rs.STAGE_WALK_FORWARD] == rs.STATUS_PASSED
    metrics = {item.key: item for item in detail.gate.metrics}
    assert (metrics["dsr"].value, metrics["dsr"].threshold, metrics["dsr"].passed) == (Decimal("0.4"), DSR_MIN, False)
    assert (metrics["pbo"].threshold, metrics["pbo"].compare, metrics["pbo"].passed) == (PBO_MAX, rs.COMPARE_LT, False)
    assert (metrics["median_pf"].threshold, metrics["median_pf"].passed) == (MEDIAN_PF_MIN, True)
    assert metrics["profitable_fold_share"].threshold == PROFITABLE_FOLD_SHARE
    assert (metrics["oos_trades"].value, metrics["oos_trades"].threshold) == (150, MIN_OOS_TRADES)
    assert (metrics["min_fold_trades"].value, metrics["evaluated_folds"].value) == (25, 6)
    comparison = detail.gate.comparison
    assert comparison is not None
    assert (comparison.model_net_usd, comparison.unfiltered_net_usd, comparison.flat_net_usd) == (
        Decimal("60"),
        Decimal("-5"),
        Decimal("0"),
    )


async def test_rule_only_missing_stress_is_named_not_recorded(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9106", label_type="rule_only", params=_params(stage="derivatives_rule_only"))
    await _trial(conn, exp, 1, params={"role": "rule_only", "strategy": {"name": "ema_cross", "params": {}}})
    detail = await rs.research_detail(_sessions(conn), exp, gate=_gate((G1_STRESS, G1_DSR)))
    assert detail is not None
    assert detail.gate is not None
    assert [r.code for r in detail.summary.reasons] == [rs.REASON_G1_STRESS_NOT_RECORDED, G1_DSR]
    metrics = {item.key: item for item in detail.gate.metrics}
    # Не застосовується або невідомо — `None`, а не «пройдено».
    assert (metrics["stress"].passed, metrics["filter"].passed, metrics["entry_rule"].passed) == (None, None, None)


async def test_meta_filter_and_entry_rule_are_judged(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9107")
    await _trial(conn, exp, 1)
    detail = await rs.research_detail(_sessions(conn), exp, gate=_gate((G1_FILTER,)))
    assert detail is not None
    assert detail.gate is not None
    metrics = {item.key: item for item in detail.gate.metrics}
    assert (metrics["filter"].passed, metrics["entry_rule"].passed, metrics["stress"].passed) == (False, True, True)


async def test_preview_error_is_g1_not_evaluable(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9108")
    await _trial(conn, exp, 1)

    async def broken(_session: AsyncSession, *, experiment_id: str, trial_id: int) -> G1Preview:
        raise ValueError("у спроби немає списку фолдів")

    summary = await _summary(conn, exp, broken)
    assert (summary.stopped_at, summary.reasons[0].code, summary.reasons[0].detail) == (
        rs.STAGE_WALK_FORWARD,
        rs.REASON_G1_NOT_EVALUABLE,
        "у спроби немає списку фолдів",
    )


# ---------------------------------------------------------------- після G1


async def test_passed_g1_waits_for_a_human_to_open_the_holdout(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9109")
    await _trial(conn, exp, 1)
    summary = await _summary(conn, exp, _gate())
    states = _states(summary)
    assert (summary.verdict, summary.stopped_at, [r.code for r in summary.reasons]) == (
        rs.VERDICT_WAITING,
        rs.STAGE_HOLDOUT,
        [rs.REASON_HOLDOUT_HUMAN],
    )
    assert (states[rs.STAGE_G1], states[rs.STAGE_HOLDOUT], states[rs.STAGE_ADMISSION]) == (
        rs.STATUS_PASSED,
        rs.STATUS_WAITING,
        rs.STATUS_NOT_REACHED,
    )


async def test_holdout_is_blocked_for_4h_and_derivatives_research(conn: AsyncConnection) -> None:
    four = await _experiment(conn, "exp-9110", timeframe="4h", params=_params(bar_ms=4 * HOUR_MS))
    deriv = await _experiment(conn, "exp-9111", params=_params(stage="derivatives_meta"))
    for exp in (four, deriv):
        await _trial(conn, exp, 1)
    first = await _summary(conn, four, _gate())
    second = await _summary(conn, deriv, _gate())
    assert (first.verdict, [r.code for r in first.reasons]) == (rs.VERDICT_BLOCKED, [HOLDOUT_BLOCK_TIMEFRAME])
    assert (second.verdict, [r.code for r in second.reasons]) == (rs.VERDICT_BLOCKED, [HOLDOUT_BLOCK_DERIVATIVES])
    assert _states(first)[rs.STAGE_HOLDOUT] == rs.STATUS_BLOCKED


async def test_holdout_is_blocked_for_order_flow_research(conn: AsyncConnection) -> None:
    # Рішення 0060: справжня стадія — на 4h, тож причин дві; на 1h лишається власна причина стадії.
    for exp_id, bar_ms, codes in (
        ("exp-9132", 4 * HOUR_MS, [HOLDOUT_BLOCK_ORDER_FLOW, HOLDOUT_BLOCK_TIMEFRAME]),
        ("exp-9133", HOUR_MS, [HOLDOUT_BLOCK_ORDER_FLOW]),
    ):
        exp = await _experiment(
            conn,
            exp_id,
            timeframe="4h" if bar_ms != HOUR_MS else "1h",
            params=_params(bar_ms=bar_ms, stage="order_flow_meta"),
        )
        await _trial(conn, exp, 1)
        summary = await _summary(conn, exp, _gate())
        assert (summary.verdict, [r.code for r in summary.reasons]) == (rs.VERDICT_BLOCKED, codes)
        assert _states(summary)[rs.STAGE_HOLDOUT] == rs.STATUS_BLOCKED


async def test_holdout_is_blocked_by_settings_the_admission_would_refuse(conn: AsyncConnection) -> None:
    # Рішення 0067: G1 пройдено, але допуск відмовив би вже після незворотного відкриття.
    cheap = costs_payload(CostModel(taker_fee_rate=Decimal("0.00055"), maker_fee_rate=Decimal("0.00055")))
    small = backtest_payload(
        limits=RiskLimits(min_equity_usd=Decimal("100"), max_notional_per_symbol_usd=Decimal("1000")),
        initial_equity=Decimal("10000"),
        maintenance_margin_rate=Decimal("0.005"),
    )
    for exp_id, changes, code in (
        ("exp-9130", {"costs": cheap}, HOLDOUT_BLOCK_COSTS),
        ("exp-9131", {"backtest": small}, HOLDOUT_BLOCK_LIMITS),
    ):
        exp = await _experiment(conn, exp_id, params={**_params(), **changes})
        await _trial(conn, exp, 1)
        summary = await _summary(conn, exp, _gate())
        assert (summary.verdict, [r.code for r in summary.reasons]) == (rs.VERDICT_BLOCKED, [code])
        assert _states(summary)[rs.STAGE_HOLDOUT] == rs.STATUS_BLOCKED


async def test_the_studio_shows_blockers_of_the_trial_itself(conn: AsyncConnection) -> None:
    # Рішення 0074: рання зупинка й спроба, записана після першого відкриття вікна. Обидві видно лише з номером спроби.
    stopped = await _experiment(conn, "exp-9140")
    await _trial(conn, stopped, 1, params={"lgbm": {"n_estimators": 400}, "best_iteration": [400, 40]})
    summary = await _summary(conn, stopped, _gate())
    assert (summary.verdict, [r.code for r in summary.reasons]) == (rs.VERDICT_BLOCKED, [HOLDOUT_BLOCK_TREES])
    assert _states(summary)[rs.STAGE_HOLDOUT] == rs.STATUS_BLOCKED

    opened = await _experiment(conn, "exp-9141")
    first = await _trial(conn, opened, 1)
    await _opening(conn, opened, first, result={"journal_max_trial_id": first})
    late = await _experiment(conn, "exp-9142")
    await _trial(conn, late, 1)
    summary = await _summary(conn, late, _gate())
    assert (summary.verdict, [r.code for r in summary.reasons]) == (rs.VERDICT_BLOCKED, [HOLDOUT_BLOCK_REOPEN])


async def test_exhausted_segment_blocks_the_holdout(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9112")
    await _trial(conn, exp, 1)
    for index in range(HOLDOUT_OPENING_LIMIT):
        other = await _experiment(conn, f"exp-912{index}")
        trial = await _trial(conn, other, 1)
        version = f"m-other-{index}"
        await conn.execute(insert(ModelArtifact).values(model_values(version, experiment_id=other)))
        await conn.execute(
            insert(HoldoutOpening).values(
                research_line=BTC,
                holdout_from_ms=HOLDOUT[0],
                holdout_to_ms=HOLDOUT[1],
                opening_no=index + 1,
                experiment_id=other,
                model_version=version,
                # Спроба `exp` записана раніше за обидва відкриття: порядок (рішення 0074) тут ні до чого.
                result={"trial_id": trial, "journal_max_trial_id": trial},
            )
        )
    summary = await _summary(conn, exp, _gate())
    assert (summary.verdict, [r.code for r in summary.reasons]) == (rs.VERDICT_BLOCKED, [rs.REASON_HOLDOUT_EXHAUSTED])


async def test_opened_holdout_uses_the_opening_snapshot_and_waits_for_admission(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9113")
    other = await _trial(conn, exp, 1)
    opened = await _trial(conn, exp, 2)
    await _opening(conn, exp, opened, result={"n_trials_line": 41, "n_trades": 140})
    gate = _gate((G1_DSR,))
    detail = await rs.research_detail(_sessions(conn), exp, gate=gate)
    assert detail is not None
    assert detail.gate is not None
    # Спроба відкриття, G1 — зі знімка: поточний журнал (і підмінний перегляд з G1_DSR) його не перераховує.
    assert (detail.summary.trial_id, detail.summary.trial_selection) == (opened, rs.SELECTION_OPENING)
    assert gate.calls == []
    assert (detail.gate.from_opening, detail.gate.passed, detail.gate.n_trials) == (True, True, 41)
    assert (detail.summary.verdict, detail.summary.stopped_at, [r.code for r in detail.summary.reasons]) == (
        rs.VERDICT_WAITING,
        rs.STAGE_ADMISSION,
        [rs.REASON_ADMISSION_PENDING],
    )
    assert detail.segment_openings == 1
    assert other != opened


async def test_opening_on_loosened_thresholds_is_not_shown_as_g1_passed(conn: AsyncConnection) -> None:
    # Відкриття з послабленими порогами — штатний шлях, але `CANDIDATE` з нього недосяжний: вердикт не веде далі.
    exp = await _experiment(conn, "exp-9120")
    trial = await _trial(conn, exp, 1)
    used = GateThresholds(min_oos_trades=1).model_dump(mode="json")
    await _opening(
        conn,
        exp,
        trial,
        result={"thresholds": used, "loosened": ["min_oos_trades"], "n_trades": 40, "admission": _admission(True, [])},
    )
    detail = await rs.research_detail(_sessions(conn), exp, gate=_gate())
    assert detail is not None
    assert detail.gate is not None
    assert (detail.gate.from_opening, detail.gate.passed) == (True, False)
    assert [(r.code, r.detail) for r in detail.gate.reasons] == [(rs.REASON_G1_LOOSENED, "min_oos_trades")]
    assert (detail.summary.verdict, detail.summary.stopped_at) == (rs.VERDICT_REJECTED, rs.STAGE_G1)
    metrics = {item.key: item for item in detail.gate.metrics}
    # Поруч — поріг ТЗ, а не послаблений; проти нього число наново не порівнюється.
    assert (metrics["oos_trades"].threshold, metrics["oos_trades"].passed) == (MIN_OOS_TRADES, None)
    assert (metrics["dsr"].threshold, metrics["dsr"].passed) == (DSR_MIN, True)


async def test_rule_only_with_only_unrecorded_stress_is_blocked_not_rejected(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9121", label_type="rule_only", params=_params(stage="derivatives_rule_only"))
    await _trial(conn, exp, 1, params={"role": "rule_only", "strategy": {"name": "ema_cross", "params": {}}})
    summary = await _summary(conn, exp, _gate((G1_STRESS,)))
    assert (summary.verdict, summary.stopped_at) == (rs.VERDICT_BLOCKED, rs.STAGE_G1)
    assert [r.code for r in summary.reasons] == [rs.REASON_G1_STRESS_NOT_RECORDED]
    assert _states(summary)[rs.STAGE_G1] == rs.STATUS_BLOCKED


async def test_second_opening_after_failed_admission_is_named(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9122")
    trial = await _trial(conn, exp, 1)
    await _opening(conn, exp, trial, result={"admission": _admission(False, [REASON_NET_PF])})
    first = int((await conn.execute(select(func.max(HoldoutOpening.id)))).scalar_one())
    second_model = f"m-{exp}-2"
    await conn.execute(insert(ModelArtifact).values(model_values(second_model, experiment_id=exp)))
    await conn.execute(
        insert(HoldoutOpening).values(
            research_line=BTC,
            holdout_from_ms=HOLDOUT[0],
            holdout_to_ms=HOLDOUT[1],
            opening_no=2,
            experiment_id=exp,
            model_version=second_model,
            result={"gate": "G1", "passed": True, "trial_id": trial, "dsr": "0.97", "pbo": "0.2"},
        )
    )
    summary = await _summary(conn, exp, _gate())
    assert summary.verdict == rs.VERDICT_WAITING
    assert [(r.code, r.detail) for r in summary.reasons] == [
        (rs.REASON_ADMISSION_PENDING, None),
        (rs.REASON_HOLDOUT_REOPENED, f"невдалі відкриття: {first}"),
    ]


async def test_retired_model_ends_the_research(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9123")
    trial = await _trial(conn, exp, 1)
    admission_model = await _opening(conn, exp, trial, result={"admission": _admission(True, [])})
    await conn.execute(
        insert(ModelArtifact).values(
            model_values(
                "m-9123-retired",
                experiment_id=exp,
                status="RETIRED",
                live_corridor={"n_trades": [10]},
                validated_by=admission_model,
            )
        )
    )
    summary = await _summary(conn, exp, _gate())
    assert (summary.verdict, summary.stopped_at, [r.code for r in summary.reasons]) == (
        rs.VERDICT_RETIRED,
        None,
        [rs.REASON_MODEL_RETIRED],
    )


async def test_failed_admission_stops_with_holdout_reasons(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9114")
    trial = await _trial(conn, exp, 1)
    await _opening(conn, exp, trial, result={"admission": _admission(False, [REASON_NET_PF])})
    detail = await rs.research_detail(_sessions(conn), exp, gate=_gate())
    assert detail is not None
    assert (detail.summary.verdict, detail.summary.stopped_at, [r.code for r in detail.summary.reasons]) == (
        rs.VERDICT_REJECTED,
        rs.STAGE_ADMISSION,
        [REASON_NET_PF],
    )
    metrics = {item.key: item for item in detail.admission}
    assert (metrics["holdout_net_pf"].threshold, metrics["holdout_net_pf"].passed) == (HOLDOUT_MIN_NET_PF, False)
    assert (metrics["holdout_trades"].threshold, metrics["holdout_trades"].passed) == (HOLDOUT_MIN_TRADES, True)
    assert detail.admission_reasons == (REASON_NET_PF,)


async def test_admission_then_candidate_then_approved(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9115")
    trial = await _trial(conn, exp, 1)
    admission_model = await _opening(conn, exp, trial, result={"admission": _admission(True, [])})
    waiting = await _summary(conn, exp, _gate())
    assert (waiting.verdict, waiting.stopped_at, [r.code for r in waiting.reasons]) == (
        rs.VERDICT_WAITING,
        rs.STAGE_CANDIDATE,
        [rs.REASON_CANDIDATE_PENDING],
    )
    candidate = "m-9115-retrained"
    await conn.execute(
        insert(ModelArtifact).values(
            model_values(
                candidate,
                experiment_id=exp,
                status="CANDIDATE",
                live_corridor={"n_trades": [10]},
                validated_by=admission_model,
            )
        )
    )
    promoted = await _summary(conn, exp, _gate())
    assert (promoted.verdict, promoted.stopped_at, [r.code for r in promoted.reasons]) == (
        rs.VERDICT_CANDIDATE,
        rs.STAGE_APPROVED,
        [rs.REASON_APPROVAL_PENDING],
    )
    approved_version = "m-9115-approved"
    audit = await make_audit(conn, AUDIT_ACTION_MODEL_APPROVE, target=approved_version)
    await conn.execute(
        insert(ModelArtifact).values(
            model_values(
                approved_version,
                experiment_id=exp,
                status="APPROVED",
                live_corridor={"n_trades": [10]},
                confirmed_audit_id=audit,
                validated_by=admission_model,
            )
        )
    )
    approved = await _summary(conn, exp, _gate())
    assert (approved.verdict, approved.stopped_at, approved.reasons) == (rs.VERDICT_APPROVED, None, ())
    assert all(item.status == rs.STATUS_PASSED for item in approved.stages)


async def _research_model(conn: AsyncConnection, exp: str, version: str, status: str, validated_by: str) -> None:
    confirmed = (
        {"confirmed_audit_id": await make_audit(conn, AUDIT_ACTION_MODEL_APPROVE, target=version)}
        if status == "APPROVED"
        else {}
    )
    await conn.execute(
        insert(ModelArtifact).values(
            model_values(
                version,
                experiment_id=exp,
                status=status,
                live_corridor={"n_trades": [10]},
                validated_by=validated_by,
                **confirmed,
            )
        )
    )


@pytest.mark.parametrize("status", [None, "CANDIDATE", "APPROVED"])
@pytest.mark.parametrize("admitted", [False, True], ids=["before-admission", "admitted"])
async def test_a_trial_marked_after_the_opening_ends_the_research(
    conn: AsyncConnection, status: str | None, admitted: bool
) -> None:
    """T2.32, рішення 0077: статус у БД лишився `CANDIDATE` / `APPROVED`, але модель нових входів не відкриває."""
    exp = await _experiment(conn, "exp-9124")
    trial = await _trial(conn, exp, 1)
    await _trial(conn, exp, 2)
    result = {"admission": _admission(True, [])} if admitted else {}
    evidence = await _opening(conn, exp, trial, result=result)
    if status is not None:
        await _research_model(conn, exp, "m-9124-model", status, evidence)
    before = await rs.journal_header(_sessions(conn))
    await invalidate(conn, trial)

    detail = await rs.research_detail(_sessions(conn), exp, gate=_gate())
    assert detail is not None
    summary = detail.summary
    # Дослідження судять за спробою, якою витратили hold-out: інша спроба його не «рятує».
    assert (summary.trial_id, summary.trial_selection) == (trial, rs.SELECTION_OPENING)
    assert (summary.verdict, summary.stopped_at, [r.code for r in summary.reasons]) == (
        rs.VERDICT_REJECTED,
        rs.STAGE_ADMISSION,
        [rs.REASON_TRIAL_INVALIDATED],
    )
    states = _states(summary)
    assert (states[rs.STAGE_HOLDOUT], states[rs.STAGE_ADMISSION]) == (rs.STATUS_PASSED, rs.STATUS_FAILED)
    assert (states[rs.STAGE_CANDIDATE], states[rs.STAGE_APPROVED]) == (rs.STATUS_NOT_REACHED, rs.STATUS_NOT_REACHED)
    flags = {row.model_version: row.trial_invalidated for row in detail.models}
    assert flags == {evidence: True} | ({} if status is None else {"m-9124-model": True})
    after = await rs.journal_header(_sessions(conn))
    assert before.tradable_models - after.tradable_models == (0 if status is None else 1)
    assert before.approved_models - after.approved_models == (1 if status == "APPROVED" else 0)
    assert (after.trial_count, after.holdout_openings) == (before.trial_count, before.holdout_openings)


async def test_a_model_of_an_earlier_marked_trial_does_not_approve_the_next_one(conn: AsyncConnection) -> None:
    """Два відкриття одного експерименту: `APPROVED` стоїть на позначеній першій спробі, друга ще без моделі."""
    exp = await _experiment(conn, "exp-9125")
    first, second = await _trial(conn, exp, 1), await _trial(conn, exp, 2)
    evidence = await _opening(conn, exp, first, result={"admission": _admission(True, [])})
    await _research_model(conn, exp, "m-9125-approved", "APPROVED", evidence)
    next_evidence = f"m-{exp}-2"
    await conn.execute(insert(ModelArtifact).values(model_values(next_evidence, experiment_id=exp)))
    await conn.execute(
        insert(HoldoutOpening).values(
            research_line=BTC,
            holdout_from_ms=HOLDOUT[0],
            holdout_to_ms=HOLDOUT[1],
            opening_no=2,
            experiment_id=exp,
            model_version=next_evidence,
            result={"gate": "G1", "passed": True, "trial_id": second, "admission": _admission(True, [])},
        )
    )
    await invalidate(conn, first)
    detail = await rs.research_detail(_sessions(conn), exp, gate=_gate())
    assert detail is not None
    assert (detail.summary.trial_id, detail.summary.verdict, detail.summary.stopped_at) == (
        second,
        rs.VERDICT_WAITING,
        rs.STAGE_CANDIDATE,
    )
    assert {row.model_version: row.trial_invalidated for row in detail.models} == {
        evidence: True,
        "m-9125-approved": True,
        next_evidence: False,
    }


async def test_header_still_counts_tradable_models_without_an_admission(conn: AsyncConnection) -> None:
    """Модель без `validated_by` у Demo й Testnet торгує (рішення 0077, В2): лічильник її не губить."""
    before = await rs.journal_header(_sessions(conn))
    await conn.execute(
        insert(ModelArtifact).values(
            model_values("m-9126-free", status="CANDIDATE", live_corridor={"n_trades": [10]}, validated_by=None)
        )
    )
    after = await rs.journal_header(_sessions(conn))
    assert after.tradable_models == before.tradable_models + 1


# ---------------------------------------------------------------- каталог


async def test_catalog_verdict_follows_beats_flat(conn: AsyncConnection) -> None:
    rule = {"name": "ema_cross", "params": {"fast": 20, "slow": 50}}
    good = await _experiment(
        conn,
        "exp-9116",
        primary={"selected": [rule], "beats_flat": [True], "criterion": "median_fold_net_usd"},
        params=_params(stage="primary_strategy"),
    )
    bad = await _experiment(
        conn,
        "exp-9117",
        primary={"selected": [rule], "beats_flat": [False], "criterion": "median_fold_net_usd"},
        params=_params(stage="primary_strategy"),
    )
    folds = [_fold_metrics(index, net) for index, net in enumerate(("-2", "1", "3"))]
    for exp in (good, bad):
        await _trial(conn, exp, 1, params={"role": "baseline", "strategy": {"name": "always_flat", "params": {}}})
        await _trial(conn, exp, 2, params={"role": "candidate", "strategy": rule}, metrics={"folds": folds})
    gate = _gate()
    yes = await rs.research_detail(_sessions(conn), good, gate=gate)
    no = await rs.research_detail(_sessions(conn), bad, gate=gate)
    assert yes is not None
    assert no is not None
    assert (yes.summary.kind, yes.summary.verdict, yes.summary.stopped_at) == (
        rs.KIND_CATALOG,
        rs.VERDICT_RULE_BEATS_FLAT,
        None,
    )
    assert (no.summary.verdict, [r.code for r in no.summary.reasons]) == (
        rs.VERDICT_NO_RULE_BEATS_FLAT,
        [rs.REASON_CATALOG_NO_RULE],
    )
    # G1 каталогу не рахується.
    assert gate.calls == []
    assert yes.gate is None
    chosen = [row for row in yes.rules if row.selected]
    assert [(row.name, row.beats_flat, row.median_fold_net_usd) for row in chosen] == [
        ("ema_cross", True, Decimal("1"))
    ]


# ---------------------------------------------------------------- справжній G1, лише читання


async def _counts(conn: AsyncConnection) -> tuple[int, ...]:
    tables = (Experiment, ExperimentTrial, HoldoutOpening, ModelArtifact, TrialInvalidation)
    return tuple([int((await conn.execute(select(func.count()).select_from(table))).scalar_one()) for table in tables])


async def test_real_gate_summary_writes_nothing(conn: AsyncConnection) -> None:
    async with _sessions(conn)() as session:
        experiment_id, strong, _junk = await _strong_and_junk(session, _split())
        await session.commit()
    before = await _counts(conn)
    items = await rs.summarize_research(_sessions(conn))
    detail = await rs.research_detail(_sessions(conn), experiment_id)
    view = await rs.gate_for_trial(_sessions(conn), experiment_id, strong)
    assert await _counts(conn) == before
    item = next(row for row in items if row.experiment_id == experiment_id)
    assert detail is not None
    assert view is not None
    assert detail.gate is not None
    assert item.verdict == detail.summary.verdict
    assert view.trial_id == strong
    assert view.n_trials == before[1]
    # Зведення каже те саме, що G1 напряму: ті самі коди причин і числа.
    async with _sessions(conn)() as session:
        direct = await preview_gate_g1(session, experiment_id=experiment_id, trial_id=detail.gate.trial_id)
    assert [r.code for r in detail.gate.reasons if r.code in direct.decision.reasons] == list(direct.decision.reasons)
    assert {r.code for r in detail.gate.reasons} <= {*direct.decision.reasons, rs.REASON_G1_LOOSENED}
    assert detail.gate.passed == direct.decision.passed
    numbers = {item.key: item.value for item in detail.gate.metrics}
    assert (numbers["dsr"], numbers["pbo"], numbers["oos_trades"]) == (direct.dsr, direct.pbo, direct.decision.n_trades)
    assert detail.gate.n_trials == direct.n_trials
    assert len(detail.folds) == len(_split().folds)
    assert len(detail.equity) == len(_split().folds) * 2 - 4


async def test_unknown_experiment_and_foreign_trial(conn: AsyncConnection) -> None:
    exp = await _experiment(conn, "exp-9118")
    other = await _experiment(conn, "exp-9119")
    foreign = await _trial(conn, other, 1)
    assert await rs.research_detail(_sessions(conn), "exp-9999") is None
    assert await rs.gate_for_trial(_sessions(conn), exp, foreign) is None
    assert await rs.experiment_exists(_sessions(conn), exp) is True


async def test_opening_limit_matches_the_database_check() -> None:
    check = next(
        constraint
        for constraint in cast(Table, HoldoutOpening.__table__).constraints
        if getattr(constraint, "name", "") and "opening_no_max_2" in str(constraint.name)
    )
    assert str(check.sqltext) == "opening_no IN (1, 2)"  # type: ignore[attr-defined]
    assert HOLDOUT_OPENING_LIMIT == 2
