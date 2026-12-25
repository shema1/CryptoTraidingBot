"""Доказ перерахунку спроби: без нього hold-out не відкривається (рішення 0074, T2.12).

Окремий модуль, бо доказ видає `recheck.py`, а вимагає `statistics.open_holdout_after_gate`, який той сам імпортує.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import InitVar, dataclass
from typing import TYPE_CHECKING, Any

from app.ml.models import Experiment, ExperimentTrial

if TYPE_CHECKING:
    from app.ml.statistics import FoldOutcome

__all__ = ["RecheckProof", "issue_recheck_proof", "trial_sha256"]

_PROOF_SEAL = object()
# Формат постійний: `trial_sha256` зберігається в `holdout_openings.result.recheck`, і з ним звіряються допуск і
# `CANDIDATE`. Зміна цих полів чи серіалізації в `trial_sha256` робить чесні відкриття недійсними, а відкрити
# hold-out наново не можна (тест `test_the_stored_hash_format_is_fixed`).
# Знімок останнього відкриття (`n_trials_line`, `dsr`, `pbo`) сюди не входить: спроби він не змінює.
_EXPERIMENT_FIELDS = (
    "id",
    "research_line",
    "symbols",
    "timeframe",
    "label_type",
    "primary_strategy",
    "params",
    "seed",
    "data_from_ms",
    "data_to_ms",
)
_TRIAL_FIELDS = (
    "id",
    "experiment_id",
    "trial_no",
    "state",
    "params",
    "oos_results",
    "oos_entry_ms",
    "metrics",
    "created_at_ms",
)


@dataclass(frozen=True, slots=True, repr=False)
class RecheckProof:
    """Перерахунок спроби `trial_id` збігся з її рядком журналу `trial_sha256`.

    Конструктор приймає лише приватну печатку, тож доказ видає `issue_recheck_proof`; виданий — незмінний, і копії
    з іншим полем `dataclasses.replace` не зробить. Це домовленість модуля, а не криптографія (як `HoldoutGrant`): у
    `app/` її кличе лише `recheck.recheck_trial` після збігу (тест `test_proof_is_issued_only_by_the_recheck`). У БД
    доказ не зберігається й між процесами не передається. Строку дії він не має: рядок спроби звіряється під lock.

    `stress` — стрес витрат по фолдах для `rule_only`: у журналі його немає, G1 бере його звідси. Для meta і direct —
    `None`: їхній стрес лежить у `metrics.folds` і звірений разом із ними.
    """

    trial_id: int
    trial_sha256: str
    stress: tuple[FoldOutcome, ...] | None
    rechecked_at_ms: int
    _seal: InitVar[object]

    def __post_init__(self, _seal: object) -> None:
        if _seal is not _PROOF_SEAL:
            raise ValueError("доказ перерахунку видає лише сам перерахунок")


def issue_recheck_proof(
    *, trial_id: int, sha256: str, stress: tuple[FoldOutcome, ...] | None, rechecked_at_ms: int
) -> RecheckProof:
    """Лише після точного збігу. У `app/` кличе `recheck.recheck_trial`."""
    return RecheckProof(trial_id, sha256, stress, rechecked_at_ms, _seal=_PROOF_SEAL)


def trial_sha256(experiment: Experiment, trial: ExperimentTrial) -> str:
    """Хеш рядка спроби разом із незмінною частиною експерименту: з неї беруться розбивка, витрати, ліміти й seed."""
    payload: dict[str, Any] = {
        "experiment": {name: getattr(experiment, name) for name in _EXPERIMENT_FIELDS},
        "trial": {name: getattr(trial, name) for name in _TRIAL_FIELDS},
    }
    text = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()
