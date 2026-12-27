"""Метадані моделей і журнал досліджень (ТЗ §5.2.5, §5.3, §5.4, §5А.10, §15, T0.4).

Інваріанти на рівні БД:
- модель з `git_dirty = true` не може бути `CANDIDATE`/`APPROVED` (ТЗ §5.3);
- `CANDIDATE`/`APPROVED` мають `live_corridor` (рахується при `CANDIDATE`, ТЗ §5.7);
- `APPROVED` ставить лише людина: потрібен підтверджений запис `audit_log` з дією `model.approve`
  (`confirmed_audit_id`, перевіряє тригер `ctb_require_confirmed_audit()` у міграції);
- механічний артефакт (`MECHANICAL`, позначка `metadata_json.mechanical`) — лише `rule_only` без експерименту, допуску й
  коридору; далі — тільки `RETIRED`, позначка не змінюється (тригер `ctb_models_mechanical_guard`), Live-бот його не
  отримує (тригер `ctb_bot_mechanical_guard`; міграція 0021, рішення 0065);
- символ торгівлі та дослідницька лінія — у канонічному форматі (`SYMBOL_RE`);
- `experiment_trials` — append-only (тригер у міграції): спроби не видаляються й не перезаписуються (DSR/PBO);
- не більше двох відкриттів одного hold-out (`holdout_openings.opening_no ∈ {1, 2}` + `UNIQUE` на відрізок для всіх
  ліній разом, ТЗ §5А.10, рішення 0026).
"""

from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal
from typing import Any, Final

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    ForeignKey,
    Identity,
    Index,
    SmallInteger,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from app.core.db import SYMBOL_RE, Base, CreatedMs, TimeMs, enum_check, sql_list, symbol_check

_SYMBOL_BODY = SYMBOL_RE.removeprefix("^").removesuffix("$")
_SYMBOLS_LIST_RE = f"^{_SYMBOL_BODY}(,{_SYMBOL_BODY})*$"

# `MECHANICAL` — механічний артефакт `rule_only` лише для Demo/Testnet (T5.18, рішення 0065, ТЗ §13).
MODEL_MECHANICAL: Final = "MECHANICAL"
MODEL_STATUSES: tuple[str, ...] = ("TRAINED", "CANDIDATE", "APPROVED", "RETIRED", MODEL_MECHANICAL)
# Незмінна позначка механічного артефакту в `model_metadata.json` / `metadata_json`. Лишається й після `RETIRED`.
MECHANICAL_KEY: Final = "mechanical"
LABEL_TYPES: tuple[str, ...] = ("meta", "direct", "rule_only")
# Файли каталогу `models/<model_version>/` (пише `artifacts.py`). Тут, а не там: копії БД (`app/jobs/model_backup.py`)
# потребують імен без імпорту LightGBM.
METADATA_FILE: Final = "model_metadata.json"
MODEL_FILE: Final = "model.txt"
CALIBRATOR_FILE: Final = "calibrator.json"
# Стан спроби Optuna/ітерації. Невдалі й обрізані спроби теж рахуються в загальну кількість (DSR).
TRIAL_STATES: tuple[str, ...] = ("COMPLETE", "PRUNED", "FAILED")
# Стеля відкриттів одного відрізка hold-out усіма лініями разом: CHECK `opening_no_max_2` (ТЗ §5А.10, рішення 0026).
HOLDOUT_OPENING_LIMIT: Final = 2


def is_mechanical(metadata: Mapping[str, Any]) -> bool:
    """Чи несе артефакт позначку механічного. Будь-яке значення ключа — позначка: зіпсована теж не дає торгувати."""
    return MECHANICAL_KEY in metadata


# Поля, які змінює перехід статусу. Решта метаданих після реєстрації не змінюється.
_MUTABLE_KEYS: Final = frozenset({"status", "live_corridor", "n_trials_total", "metrics", "approval_audit_after_id"})


def immutable_metadata(metadata: Mapping[str, Any]) -> dict[str, Any]:
    """Частина метаданих, яка в `model_metadata.json` і в рядку `models` має збігатися завжди."""
    fixed = {key: value for key, value in metadata.items() if key not in _MUTABLE_KEYS}
    reproducibility = fixed.get("reproducibility")
    if isinstance(reproducibility, Mapping):
        fixed["reproducibility"] = {
            key: value for key, value in reproducibility.items() if key != "corridor_replicates"
        }
    return fixed


class ModelArtifact(Base):
    """Запис про артефакт `models/<model_version>/` (ТЗ §5.4). `metadata_json` — повний `model_metadata.json`."""

    __tablename__ = "models"
    __table_args__ = (
        enum_check("status", MODEL_STATUSES),
        enum_check("label_type", LABEL_TYPES),
        CheckConstraint("char_length(model_version) > 0", name="model_version_not_empty"),
        CheckConstraint("NOT (git_dirty AND status IN ('CANDIDATE', 'APPROVED'))", name="dirty_not_promoted"),
        CheckConstraint(
            "status NOT IN ('CANDIDATE', 'APPROVED') OR live_corridor IS NOT NULL", name="promoted_has_corridor"
        ),
        CheckConstraint("status <> 'APPROVED' OR confirmed_audit_id IS NOT NULL", name="approved_by_human"),
        CheckConstraint(
            "(status <> 'MECHANICAL' AND metadata_json -> 'mechanical' IS NULL)"
            " OR (label_type = 'rule_only' AND NOT git_dirty AND experiment_id IS NULL"
            " AND validated_by IS NULL AND live_corridor IS NULL AND confirmed_audit_id IS NULL"
            " AND metadata_json -> 'mechanical' IS NOT DISTINCT FROM 'true'::jsonb)",
            name="mechanical_contents",
        ),
        CheckConstraint(
            "metadata_json -> 'mechanical' IS NULL"
            " OR (metadata_json -> 'mechanical' = 'true'::jsonb AND status IN ('MECHANICAL', 'RETIRED'))",
            name="mechanical_mark",
        ),
        # Одне підтвердження — одна дія (запис audit_log не можна використати повторно).
        Index(
            "uq_models_confirmed_audit_id",
            "confirmed_audit_id",
            unique=True,
            postgresql_where=text("confirmed_audit_id IS NOT NULL"),
        ),
        symbol_check("trade_symbol"),
        # У `rule_only` файлу моделі немає (ТЗ §5.4); в інших — обов'язковий.
        CheckConstraint("(label_type = 'rule_only') = (artifact_path IS NULL)", name="artifact_path_by_label_type"),
        CheckConstraint("validated_by IS NULL OR validated_by <> model_version", name="validated_by_other"),
    )

    model_version: Mapped[str] = mapped_column(Text, primary_key=True)
    algorithm: Mapped[str] = mapped_column(Text)
    label_type: Mapped[str] = mapped_column(Text)
    trade_symbol: Mapped[str] = mapped_column(Text)
    timeframe: Mapped[str] = mapped_column(Text)
    feature_schema_hash: Mapped[str] = mapped_column(Text)
    preprocessing_version: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, default="TRAINED")
    git_commit: Mapped[str] = mapped_column(Text)
    git_dirty: Mapped[bool]
    library_versions: Mapped[dict[str, Any]]
    live_corridor: Mapped[dict[str, Any] | None]
    # Модель, що пройшла hold-out за тим самим рецептом (ТЗ §5.4.1).
    validated_by: Mapped[str | None] = mapped_column(Text, ForeignKey("models.model_version"))
    experiment_id: Mapped[str | None] = mapped_column(Text, ForeignKey("experiments.id"))
    artifact_path: Mapped[str | None] = mapped_column(Text)
    artifact_sha256: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict[str, Any]]
    # Підтвердження людиною (`audit_log.action = 'model.approve'`, `confirmed`) — обов'язкове для `APPROVED`.
    confirmed_audit_id: Mapped[int | None] = mapped_column(ForeignKey("audit_log.id"))
    created_at_ms: Mapped[CreatedMs]
    status_changed_at_ms: Mapped[CreatedMs]


class Experiment(Base):
    """Експеримент дослідницької лінії (ТЗ §5.2.5). Лінія = торговий символ; лічильник спроб лінії не скидається.

    Кількість спроб рахується з `experiment_trials`. `n_trials_line`, `dsr`, `pbo` — знімок останнього відкриття
    hold-out (`statistics.open_holdout_after_gate`); `n_trials_line` — N для DSR, тобто усі спроби журналу, усіх ліній
    (рішення 0026; назву колонки збережено без міграції).
    """

    __tablename__ = "experiments"
    __table_args__ = (
        enum_check("label_type", LABEL_TYPES),
        symbol_check("research_line"),
        CheckConstraint("char_length(id) > 0", name="id_not_empty"),
        CheckConstraint("cardinality(symbols) > 0", name="symbols_not_empty"),
        # Кожен елемент масиву — канонічний символ (`SYMBOL_RE` без якорів, через кому).
        CheckConstraint(f"array_to_string(symbols, ',') ~ '{_SYMBOLS_LIST_RE}'", name="symbols_format"),
        CheckConstraint("data_to_ms > data_from_ms", name="data_range_valid"),
        CheckConstraint("n_trials_line IS NULL OR n_trials_line > 0", name="n_trials_line_positive"),
        CheckConstraint("dsr IS NULL OR (dsr >= 0 AND dsr <= 1)", name="dsr_range"),
        CheckConstraint("pbo IS NULL OR (pbo >= 0 AND pbo <= 1)", name="pbo_range"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    research_line: Mapped[str] = mapped_column(Text)
    symbols: Mapped[list[str]] = mapped_column(ARRAY(Text))
    timeframe: Mapped[str] = mapped_column(Text)
    label_type: Mapped[str] = mapped_column(Text)
    primary_strategy: Mapped[dict[str, Any]]
    params: Mapped[dict[str, Any]]
    seed: Mapped[int]
    data_from_ms: Mapped[TimeMs]
    data_to_ms: Mapped[TimeMs]
    n_trials_line: Mapped[int | None]
    dsr: Mapped[Decimal | None]
    pbo: Mapped[Decimal | None]
    created_at_ms: Mapped[CreatedMs]


class ExperimentTrial(Base):
    """Одна спроба (append-only). `oos_results` — ряд out-of-sample результатів (для DSR і PBO).

    `oos_entry_ms` — час входу кожної угоди того самого ряду: PBO ділить відрізок walk-forward
    на блоки за часом, а не за номером угоди (T2.6, міграція 0005).
    """

    __tablename__ = "experiment_trials"
    __table_args__ = (
        enum_check("state", TRIAL_STATES),
        CheckConstraint("trial_no >= 1", name="trial_no_positive"),
        UniqueConstraint("experiment_id", "trial_no"),
        CheckConstraint(
            "CASE WHEN jsonb_typeof(oos_results) = 'array'"
            " THEN cardinality(oos_entry_ms) = jsonb_array_length(oos_results) ELSE false END",
            name="oos_entry_ms_len",
        ),
        CheckConstraint(
            "0 <= ALL (oos_entry_ms) AND array_position(oos_entry_ms, NULL) IS NULL",
            name="oos_entry_ms_non_negative",
        ),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    experiment_id: Mapped[str] = mapped_column(Text, ForeignKey("experiments.id"))
    trial_no: Mapped[int]
    state: Mapped[str] = mapped_column(Text)
    params: Mapped[dict[str, Any]]
    oos_results: Mapped[list[Any]]
    oos_entry_ms: Mapped[list[int]] = mapped_column(ARRAY(BigInteger))
    metrics: Mapped[dict[str, Any]]
    created_at_ms: Mapped[CreatedMs]


class HoldoutOpening(Base):
    """Відкриття hold-out після Gate G1 (ТЗ §5А.10).

    Третє відкриття того самого відрізка будь-якою лінією → `IntegrityError` (рішення 0026, T2.18).
    """

    __tablename__ = "holdout_openings"
    __table_args__ = (
        CheckConstraint("opening_no IN (1, 2)", name="opening_no_max_2"),
        symbol_check("research_line"),
        CheckConstraint("holdout_to_ms > holdout_from_ms", name="holdout_range_valid"),
        # Відрізок спільний для всіх ліній (рішення 0026): номер відкриття унікальний на відрізок, а не на лінію
        # (міграція 0008, T2.18).
        UniqueConstraint(
            "holdout_from_ms",
            "holdout_to_ms",
            "opening_no",
            name="uq_holdout_openings_segment_opening_no",
        ),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    research_line: Mapped[str] = mapped_column(Text)
    holdout_from_ms: Mapped[TimeMs]
    holdout_to_ms: Mapped[TimeMs]
    opening_no: Mapped[int] = mapped_column(SmallInteger)
    experiment_id: Mapped[str] = mapped_column(Text, ForeignKey("experiments.id"))
    model_version: Mapped[str] = mapped_column(Text, ForeignKey("models.model_version"))
    result: Mapped[dict[str, Any] | None]
    opened_at_ms: Mapped[CreatedMs]


class TrialInvalidation(Base):
    """Позначка спроби недійсною (T2.6, рішення 0015). Append-only; одна на спробу.

    Лише людина: `confirmed_audit_id` — підтверджений запис `audit_log` з дією `trial.invalidate` і `target` = id
    спроби (тригер `ctb_require_confirmed_audit`, міграція 0006). Спроба лишається в журналі і в N для DSR, але не
    входить у PBO; відкриття hold-out пише позначки лінії в `result.invalidated_trials`. Позначка після відкриття
    зупиняє модель цієї спроби: ні допуску, ні переходів, ні нових входів (рішення 0077).
    """

    __tablename__ = "trial_invalidations"
    __table_args__ = (
        UniqueConstraint("trial_id"),
        UniqueConstraint("confirmed_audit_id"),
        CheckConstraint("char_length(btrim(reason)) > 0", name="reason_not_empty"),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    trial_id: Mapped[int] = mapped_column(ForeignKey("experiment_trials.id"))
    confirmed_audit_id: Mapped[int] = mapped_column(ForeignKey("audit_log.id"))
    reason: Mapped[str] = mapped_column(Text)
    created_at_ms: Mapped[CreatedMs]


# Результат щоденної перевірки drift (`app/ml/drift.py`, T5.8 2/3, рішення 0049).
DRIFT_MEASURED = "MEASURED"
DRIFT_UNMEASURABLE = "UNMEASURABLE"
DRIFT_CHECK_OUTCOMES: tuple[str, ...] = (DRIFT_MEASURED, DRIFT_UNMEASURABLE)
# Причини `UNMEASURABLE`: схема фіч розійшлась, у моделі немає gain, замало рядків еталона чи поточного вікна,
# артефакт не читається.
DRIFT_CHECK_REASONS: tuple[str, ...] = (
    "schema_mismatch",
    "no_gain",
    "reference_rows",
    "current_rows",
    "artifact_error",
)


class DriftCheck(Base):
    """Щоденна перевірка drift ключових фіч моделі (ТЗ §5.7). Append-only (тригер міграції 0017).

    Одна перевірка на модель і добу (`UNIQUE (model_version, day_ms)`): повтор задачі не дублює рядок і не рахує ту
    саму добу двічі в серії (інваріант 11). `day_ms` — північ UTC; поточна вибірка — 30 діб до неї.
    `MEASURED` — максимальний PSI ключових фіч, вердикт (PSI хоч однієї фічі вище її порогу `max(0.25, p95 нуля)`,
    T5.8 4/4) і серія порушень поспіль після цієї перевірки;
    `UNMEASURABLE` — причина, серію не змінює (поля серії порожні; лік `UNMEASURABLE` поспіль —
    `details.unmeasurable_streak`). `paused` — перевірка вимагала паузи `DRIFT` активних ботів моделі
    (`details.paused_bots`): серія порушень або `UNMEASURABLE` поспіль дійшла 3 (T5.8 4/4); причина могла вже стояти.
    CHECK `paused_only_on_breach` пропускає `UNMEASURABLE` з `paused`: `breach` там NULL, а CHECK з NULL виконано.
    """

    __tablename__ = "drift_checks"
    __table_args__ = (
        UniqueConstraint("model_version", "day_ms"),
        enum_check("outcome", DRIFT_CHECK_OUTCOMES),
        CheckConstraint(
            f"reason IS NULL OR reason IN {sql_list(DRIFT_CHECK_REASONS)}",
            name="reason_known",
        ),
        CheckConstraint("day_ms > 0 AND day_ms % 86400000 = 0", name="day_ms_is_utc_midnight"),
        CheckConstraint(
            "(outcome = 'MEASURED') = (max_psi IS NOT NULL AND breach IS NOT NULL AND breach_streak IS NOT NULL"
            " AND reason IS NULL)",
            name="measured_has_verdict",
        ),
        CheckConstraint(
            "outcome = 'MEASURED' OR (max_psi IS NULL AND breach IS NULL AND breach_streak IS NULL"
            " AND reason IS NOT NULL)",
            name="unmeasurable_has_reason_only",
        ),
        CheckConstraint("max_psi IS NULL OR max_psi >= 0", name="max_psi_non_negative"),
        CheckConstraint("breach_streak IS NULL OR breach = (breach_streak > 0)", name="streak_matches_breach"),
        CheckConstraint("NOT paused OR breach", name="paused_only_on_breach"),
        Index("ix_drift_checks_checked_at_ms", "checked_at_ms"),
    )

    id: Mapped[int] = mapped_column(Identity(always=True), primary_key=True)
    model_version: Mapped[str] = mapped_column(Text, ForeignKey("models.model_version"))
    day_ms: Mapped[TimeMs]
    outcome: Mapped[str] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    max_psi: Mapped[Decimal | None]
    breach: Mapped[bool | None]
    # Порушень поспіль серед виміряних перевірок моделі, включно з цією (`UNMEASURABLE` пропускаються).
    breach_streak: Mapped[int | None] = mapped_column(BigInteger)
    paused: Mapped[bool]
    details: Mapped[dict[str, Any]]
    checked_at_ms: Mapped[TimeMs]
