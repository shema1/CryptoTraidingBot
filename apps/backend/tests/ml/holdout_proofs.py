"""Відкриття hold-out у тестах на вигаданих журналах: доказ перерахунку видає тест, а не `recheck.py` (рішення 0074).

Звіти таких журналів складені вручну, тож перерахувати їх нема з чого. Помічник бере рядок спроби з БД, видає на нього
доказ і кличе справжній `open_holdout_after_gate`: решта перевірок та сама. З `app/` він недоступний, а те, що в
`app/` доказ видає лише перерахунок, перевіряє `tests/ml/test_recheck.py`.
"""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy.ext.asyncio import AsyncSession

from app.ml import statistics
from app.ml.models import Experiment, ExperimentTrial
from app.ml.recheck_proof import RecheckProof, issue_recheck_proof, trial_sha256
from app.ml.statistics import FoldOutcome, GateThresholds
from app.ml.validation import RecordedOpening


async def proof_for(
    session: AsyncSession, trial_id: int, *, stress: Sequence[FoldOutcome] | None = None
) -> RecheckProof:
    """Доказ на поточний рядок спроби. Спроби немає — доказ без хеша: відмовить уже `open_holdout_after_gate`."""
    trial = await session.get(ExperimentTrial, trial_id)
    experiment = None if trial is None else await session.get(Experiment, trial.experiment_id)
    sha256 = "" if trial is None or experiment is None else trial_sha256(experiment, trial)
    return issue_recheck_proof(
        trial_id=trial_id, sha256=sha256, stress=None if stress is None else tuple(stress), rechecked_at_ms=1
    )


async def recheck_record(session: AsyncSession, trial_id: int) -> dict[str, object]:
    """`result.recheck`, як його пише справжнє відкриття: для тестів, що пишуть відкриття в обхід G1."""
    proof = await proof_for(session, trial_id)
    return {"trial_sha256": proof.trial_sha256, "rechecked_at_ms": proof.rechecked_at_ms}


async def open_holdout_after_gate(
    session: AsyncSession,
    *,
    experiment_id: str,
    trial_id: int,
    model_version: str,
    stress: Sequence[FoldOutcome] | None = None,
    thresholds: GateThresholds | None = None,
) -> RecordedOpening:
    """Справжнє відкриття з тестовим доказом. `stress` іде в доказ, як від перерахунку `rule_only`."""
    return await statistics.open_holdout_after_gate(
        session,
        experiment_id=experiment_id,
        trial_id=trial_id,
        model_version=model_version,
        proof=await proof_for(session, trial_id, stress=stress),
        thresholds=thresholds,
    )
