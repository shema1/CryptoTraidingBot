"""Щоденна задача воркера `drift_check` (ТЗ §5.7, T5.8 2/3, рішення 0049).

**Розклад.** Воркер сам ставить одну задачу на добу UTC (`schedule_drift_job`, раз на `SCHEDULE_INTERVAL_MS`
між задачами черги): доба `day_ms` — після `day_ms + DRIFT_SETTLE_MS`, коли останні свічки й деривативи попередньої
доби вже в БД. Задача доби ставиться один раз (`dedup_key = drift_check:<day_ms>` за будь-якого статусу): невдала
задача (`FAILED`) того самого дня не повторюється — наступна перевірка буде наступної доби, а про збій торговий процес
попереджає в Telegram (`drift_check_failed`, `app/notify/drift.py`).

**Що перевіряється.** Моделі активних (не `STOPPED`) ботів, крім `rule_only` (ML-фіч немає), і моделі (не
`RETIRED`), чия серія триває — останній рядок `drift_checks` має `paused`, навіть якщо всі їхні боти зупинені: інакше
серію, що забороняє старт і перемикання на модель (`app/trading/drift_guard.py`), нічому було б розірвати (T6.2).
Кожна модель — окремо:
вимір (`app/ml/drift.py`) — поза транзакцією, у потоці; запис — короткою транзакцією.

**Запис і пауза однією транзакцією** (`record_drift_check`): рядок `drift_checks` (`UNIQUE (model_version, day_ms)`:
повтор задачі нічого не пише вдруге) і, якщо серія порушень поспіль досягла `DRIFT_PAUSE_STREAK`, причина `DRIFT`
усім активним ботам моделі (OCC `add_pause_reason`). Збій паузи відкочує і рядок: перевірки доби без паузи, якої вона
вимагала, не буває. Серія — за виміряними перевірками моделі в порядку доби; `UNMEASURABLE` її не обриває й не
продовжує. Поки порушення тривають, кожна наступна перевірка знову ставить `DRIFT` (fail-closed): людина, що зняла
причину (T6.2), отримає її знову наступної доби, якщо розподіл не повернувся.

**Стійкий `UNMEASURABLE`** (рішення власника 0049, T5.8 4/4): бот, чию модель не виміряти, торгує без
drift-моніторингу. Тому `DRIFT_UNMEASURABLE_PAUSE_STREAK` (3) перевірок `UNMEASURABLE` поспіль — без `MEASURED` між
ними, пропущені доби лік не обривають — теж ставлять `DRIFT` активним ботам моделі, і так щодня, поки виміру немає.
Лік — `details.unmeasurable_streak`; серію порушень (`breach_streak`) він не змінює. Так само (рев'ю T5.8 4/4)
`UNMEASURABLE` одразу після активної серії порушень (остання виміряна перевірка мала `breach_streak ≥ 3`) знову
ставить `DRIFT`: останній відомий стан — drift, а виміру, що його спростовує, немає. Чому пауза — `details.pause_cause`
(`PAUSE_CAUSE_*`).

Воркер у Telegram не пише (`app/notify/README.md`): про порушення, паузу, `UNMEASURABLE` і збій задачі сповіщає
торговий процес, читаючи `drift_checks` і `jobs`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any, Final

from sqlalchemy import and_, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.jobs.models import Job
from app.ml.artifacts import ArtifactError, InferenceBlocked, load_registered_model
from app.ml.drift import (
    DAY_MS,
    DRIFT_PAUSE_STREAK,
    REASON_ARTIFACT,
    REASON_SCHEMA_MISMATCH,
    DriftMeasurement,
    current_window,
    feature_gains,
    load_drift_data,
    measure_drift,
    preprocessing_matches,
    recipe_columns,
    recipe_window,
    unmeasurable,
)
from app.ml.features import HOUR_MS, sources_from_columns
from app.ml.models import DRIFT_MEASURED, DRIFT_UNMEASURABLE, DriftCheck, ModelArtifact
from app.trading.bot_status import add_pause_reason
from app.trading.drift_guard import lock_model_drift
from app.trading.models import Bot

JOB_KIND_DRIFT: Final = "drift_check"
# Після backfill (200/210), раніше за Optuna (300): перевірка доби не чекає годинного пошуку.
DRIFT_JOB_PRIORITY: Final = 260
# Доба `D` перевіряється не раніше `D + 1 год`: остання свічка доби закривається о `D`, деривативи — з лагом години.
DRIFT_SETTLE_MS: Final = HOUR_MS
DRIFT: Final = "DRIFT"
# Стільки `UNMEASURABLE` поспіль (без `MEASURED` між ними) — пауза `DRIFT` (fail-closed, інваріант 6).
DRIFT_UNMEASURABLE_PAUSE_STREAK: Final = 3
# `details.pause_cause` рядка з `paused`.
PAUSE_CAUSE_BREACH: Final = "breach_streak"
PAUSE_CAUSE_UNMEASURABLE: Final = "unmeasurable_streak"
PAUSE_CAUSE_UNMEASURABLE_AFTER_BREACH: Final = "unmeasurable_after_breach"
_DEDUP_PREFIX: Final = "drift_check:"
_RULE_ONLY: Final = "rule_only"

SessionFactory = async_sessionmaker[AsyncSession]
Measure = Callable[[SessionFactory, str, int], Awaitable[DriftMeasurement]]

_LOG = get_logger("app.jobs.drift")


@dataclass(frozen=True, slots=True)
class DriftCheckResult:
    """Записана перевірка (або `recorded=False`, якщо рядок доби вже був)."""

    model_version: str
    day_ms: int
    recorded: bool
    measurement: DriftMeasurement
    breach_streak: int | None
    paused: bool
    paused_bots: tuple[uuid.UUID, ...]
    # `UNMEASURABLE` поспіль, включно з цією перевіркою; для `MEASURED` — `None`.
    unmeasurable_streak: int | None = None


def drift_day(now_ms_value: int) -> int:
    """Доба UTC (північ у мс), чию перевірку вже можна ставити: до `D + DRIFT_SETTLE_MS` — ще попередня доба."""
    return (now_ms_value - DRIFT_SETTLE_MS) // DAY_MS * DAY_MS


def drift_job_params(day_ms: int) -> dict[str, Any]:
    current_window(day_ms)
    return {"day_ms": day_ms}


def parse_drift_job_params(params: Any) -> int:
    """`day_ms` задачі; інше — `ValueError` (задача `FAILED`, нічого не записано)."""
    day = params.get("day_ms") if isinstance(params, dict) else None
    if type(day) is not int:
        raise ValueError("drift_check: day_ms має бути цілим (мс)")
    current_window(day)
    return day


async def schedule_drift_job(session: AsyncSession, *, now_ms_value: int | None = None) -> uuid.UUID | None:
    """Поставити `drift_check` доби `drift_day(now)`, якщо задачі цієї доби ще не було (за будь-якого статусу).

    Повертає id нової задачі або `None`. Транзакція — викликача.
    """
    day = drift_day(now_ms() if now_ms_value is None else now_ms_value)
    key = f"{_DEDUP_PREFIX}{day}"
    if await session.scalar(select(Job.id).where(Job.dedup_key == key).limit(1)) is not None:
        return None
    job = Job(
        kind=JOB_KIND_DRIFT,
        priority=DRIFT_JOB_PRIORITY,
        params=drift_job_params(day),
        dedup_key=key,
        progress_message=None,
        result=None,
        error=None,
    )
    try:
        async with session.begin_nested():
            session.add(job)
            await session.flush()
    except IntegrityError:
        return None  # активну таку саму щойно поставив інший сеанс
    _LOG.info("drift_check_scheduled", job_id=str(job.id), day_ms=day)
    return uuid.UUID(int=job.id.int)


async def schedule_daily_jobs(sessions: SessionFactory) -> None:
    """Хук розкладу воркера (`run_worker(schedule=)`): задача drift поточної доби. Коміт — тут."""
    async with sessions() as session, session.begin():
        await schedule_drift_job(session)


async def models_to_check(session: AsyncSession) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """`(перевіряються, rule_only)` — моделі активних ботів і моделі, чия серія drift триває, у порядку версії.

    Серія триває, поки останній рядок `drift_checks` моделі має `paused`: старт, зняття `DRIFT`, pending і
    `MODEL_SWAP` на таку модель заборонені (`app/trading/drift_guard.py`). Якби перевірялися лише моделі активних
    ботів, модель, усі боти якої зупинені, лишалася б на паузі назавжди — розірвати серію може лише наступна
    перевірка (рев'ю T6.2). `RETIRED` не перевіряється: на неї не стартують і не перемикаються."""
    latest = (
        select(DriftCheck.model_version, DriftCheck.paused)
        .distinct(DriftCheck.model_version)
        .order_by(DriftCheck.model_version, DriftCheck.day_ms.desc())
        .subquery()
    )
    active = select(Bot.model_version).where(Bot.status != "STOPPED", Bot.model_version.is_not(None))
    paused = select(latest.c.model_version).where(latest.c.paused.is_(True))
    rows = (
        await session.execute(
            select(ModelArtifact.model_version, ModelArtifact.label_type)
            .where(
                or_(
                    ModelArtifact.model_version.in_(active),
                    and_(ModelArtifact.model_version.in_(paused), ModelArtifact.status != "RETIRED"),
                )
            )
            .order_by(ModelArtifact.model_version)
        )
    ).all()
    checked = tuple(row.model_version for row in rows if row.label_type != _RULE_ONLY)
    skipped = tuple(row.model_version for row in rows if row.label_type == _RULE_ONLY)
    return checked, skipped


async def measure_registered(sessions: SessionFactory, model_version: str, day_ms: int) -> DriftMeasurement:
    """Вимір зареєстрованої моделі: бустер і рецепт — `load_registered_model` (звірка з БД і хешами), ряди — з БД.

    Артефакт, що не читається чи не звіряється, — `UNMEASURABLE` (`artifact_error`): такий бот і так не торгує
    (інференс блокується), а перевірка інших моделей іде далі.
    """
    window = current_window(day_ms)
    async with sessions() as session:
        try:
            loaded = await load_registered_model(session, model_version)
            columns = recipe_columns(loaded.metadata)
            reference = recipe_window(loaded.metadata)
            gains = feature_gains(loaded)
        except (ArtifactError, InferenceBlocked):
            return unmeasurable(REASON_ARTIFACT, reference_ms=(0, 0), current_ms=window)
        if not preprocessing_matches(loaded.metadata):
            return unmeasurable(REASON_SCHEMA_MISMATCH, reference_ms=reference, current_ms=window)
        symbol = loaded.metadata["trade_symbol"]
        try:
            sources = sources_from_columns(columns)
        except ValueError:
            # Колонки, яких поточний `compute_features()` не відтворює: та сама розбіжність схеми.
            return unmeasurable(REASON_SCHEMA_MISMATCH, reference_ms=reference, current_ms=window)
        reference_data = await load_drift_data(session, symbol=symbol, window=reference, sources=sources)
        current_data = await load_drift_data(session, symbol=symbol, window=window, sources=sources)
    return await asyncio.to_thread(
        lambda: measure_drift(
            columns=columns,
            gains=gains,
            reference=reference_data,
            current=current_data,
            reference_ms=reference,
            current_ms=window,
        )
    )


async def run_drift_checks(
    sessions: SessionFactory,
    *,
    day_ms: int,
    measure: Measure = measure_registered,
    now_ms_value: int | None = None,
) -> tuple[DriftCheckResult, ...]:
    """Перевірка доби `day_ms` для кожної моделі активних ботів. Уже записана доба моделі не вимірюється вдруге.

    Збій однієї моделі не зупиняє перевірку решти: її пропускають (`drift_check_model_failed`), а після всіх моделей
    задача падає `DriftChecksIncomplete` — `FAILED` видно в сповіщенні `drift_check_failed`.
    """
    current_window(day_ms)
    async with sessions() as session:
        checked, skipped = await models_to_check(session)
        done = set(
            (
                await session.scalars(
                    select(DriftCheck.model_version).where(
                        DriftCheck.day_ms == day_ms, DriftCheck.model_version.in_(checked)
                    )
                )
            ).all()
        )
    if skipped:
        _LOG.info("drift_check_rule_only_skipped", day_ms=day_ms, models=list(skipped))
    results: list[DriftCheckResult] = []
    failed: list[str] = []
    first_error: Exception | None = None
    for model_version in checked:
        if model_version in done:
            continue
        try:
            measurement = await measure(sessions, model_version, day_ms)
            result = await record_drift_check(
                sessions,
                model_version=model_version,
                day_ms=day_ms,
                measurement=measurement,
                now_ms_value=now_ms() if now_ms_value is None else now_ms_value,
            )
        except Exception as exc:  # noqa: BLE001 — решта моделей перевіряється; задача все одно стане FAILED
            failed.append(model_version)
            first_error = first_error or exc
            _LOG.error(
                "drift_check_model_failed", model_version=model_version, day_ms=day_ms, error_type=type(exc).__name__
            )
            continue
        _log_result(result)
        results.append(result)
    if failed:
        raise DriftChecksIncomplete(day_ms, tuple(failed)) from first_error
    return tuple(results)


class DriftChecksIncomplete(RuntimeError):
    """Перевірку доби не записано для частини моделей; записані лишаються."""

    def __init__(self, day_ms: int, model_versions: tuple[str, ...]) -> None:
        super().__init__(f"drift доби {day_ms} не перевірено для моделей: {', '.join(model_versions)}")
        self.day_ms = day_ms
        self.model_versions = model_versions


async def record_drift_check(
    sessions: SessionFactory,
    *,
    model_version: str,
    day_ms: int,
    measurement: DriftMeasurement,
    now_ms_value: int,
) -> DriftCheckResult:
    """Рядок `drift_checks` і, якщо серія порушень дійшла `DRIFT_PAUSE_STREAK` або `UNMEASURABLE` поспіль —
    `DRIFT_UNMEASURABLE_PAUSE_STREAK`, `DRIFT` активним ботам — однією транзакцією.

    Спершу рядок (`ON CONFLICT DO NOTHING`): доба, вже записана іншим проходом, нічого не змінює. Потім пауза; її
    збій (`BotStatusConflict`, БД) відкочує й рядок — перевірка повториться лише наступної доби, а задача стане
    `FAILED` (сповіщення `drift_check_failed`).
    """
    async with sessions() as session, session.begin():
        # Першим блокуванням: старт бота й ручне зняття `DRIFT` беруть той самий лок і після нього перечитують останній
        # рядок — пауза, записана посеред їхньої транзакції, не губиться (`app/trading/drift_guard.py`, T6.2).
        await lock_model_drift(session, model_version)
        previous = await _previous_streak(session, model_version, day_ms)
        breach = measurement.breach
        streak = None if breach is None else (previous + 1 if breach else 0)
        unmeasured: int | None = None
        cause: str | None = None
        if breach is None:
            unmeasured = await _previous_unmeasurable_run(session, model_version, day_ms) + 1
            if unmeasured >= DRIFT_UNMEASURABLE_PAUSE_STREAK:
                cause = PAUSE_CAUSE_UNMEASURABLE
            elif previous >= DRIFT_PAUSE_STREAK:
                cause = PAUSE_CAUSE_UNMEASURABLE_AFTER_BREACH
        elif streak is not None and streak >= DRIFT_PAUSE_STREAK:
            cause = PAUSE_CAUSE_BREACH
        pause = cause is not None
        bots = tuple(await _active_bots(session, model_version)) if pause else ()
        details = measurement.details()
        if unmeasured is not None:
            details["unmeasurable_streak"] = unmeasured
        if pause:
            details["pause_cause"] = cause
            details["last_breach_streak"] = previous
            details["paused_bots"] = [str(bot_id) for bot_id in bots]
        inserted = (
            await session.execute(
                insert(DriftCheck)
                .values(
                    model_version=model_version,
                    day_ms=day_ms,
                    outcome=measurement.outcome,
                    reason=measurement.reason,
                    max_psi=measurement.max_psi,
                    breach=breach,
                    breach_streak=streak,
                    paused=pause,
                    details=details,
                    checked_at_ms=now_ms_value,
                )
                .on_conflict_do_nothing(index_elements=[DriftCheck.model_version, DriftCheck.day_ms])
                .returning(DriftCheck.id)
            )
        ).scalar_one_or_none()
        if inserted is None:
            return DriftCheckResult(model_version, day_ms, False, measurement, None, False, ())
        for bot_id in bots:
            await add_pause_reason(session, bot_id, DRIFT, now_ms_value=now_ms_value)
    return DriftCheckResult(model_version, day_ms, True, measurement, streak, pause, bots, unmeasured)


async def _previous_streak(session: AsyncSession, model_version: str, day_ms: int) -> int:
    """Серія порушень останньої виміряної перевірки моделі до цієї доби (0 — немає)."""
    streak = await session.scalar(
        select(DriftCheck.breach_streak)
        .where(
            DriftCheck.model_version == model_version,
            DriftCheck.outcome == DRIFT_MEASURED,
            DriftCheck.day_ms < day_ms,
        )
        .order_by(DriftCheck.day_ms.desc())
        .limit(1)
    )
    return 0 if streak is None else int(streak)


async def _previous_unmeasurable_run(session: AsyncSession, model_version: str, day_ms: int) -> int:
    """`UNMEASURABLE` моделі до цієї доби після її останньої виміряної перевірки (0 — немає)."""
    last_measured = await session.scalar(
        select(func.max(DriftCheck.day_ms)).where(
            DriftCheck.model_version == model_version,
            DriftCheck.outcome == DRIFT_MEASURED,
            DriftCheck.day_ms < day_ms,
        )
    )
    count = await session.scalar(
        select(func.count()).where(
            DriftCheck.model_version == model_version,
            DriftCheck.outcome == DRIFT_UNMEASURABLE,
            DriftCheck.day_ms < day_ms,
            DriftCheck.day_ms > (-1 if last_measured is None else last_measured),
        )
    )
    return int(count or 0)


async def _active_bots(session: AsyncSession, model_version: str) -> Sequence[uuid.UUID]:
    return (
        await session.scalars(
            select(Bot.id).where(Bot.model_version == model_version, Bot.status != "STOPPED").order_by(Bot.id)
        )
    ).all()


def _log_result(result: DriftCheckResult) -> None:
    measurement = result.measurement
    fields: dict[str, Any] = {
        "model_version": result.model_version,
        "day_ms": result.day_ms,
        "outcome": measurement.outcome,
        "reason": measurement.reason,
        "max_psi": None if measurement.max_psi is None else format(measurement.max_psi, "f"),
        "breach_streak": result.breach_streak,
        "unmeasurable_streak": result.unmeasurable_streak,
        "features": {item.name: format(item.psi, "f") for item in measurement.features},
        "thresholds": {item.name: format(item.threshold, "f") for item in measurement.features},
        "reference_rows": measurement.reference_rows,
        "current_rows": measurement.current_rows,
    }
    if not result.recorded:
        _LOG.info("drift_check_already_recorded", **fields)
        return
    _LOG.info("drift_check_recorded", **fields, paused=result.paused)
    if result.paused and measurement.breach is None:
        _LOG.critical(
            "drift_check_unmeasurable_paused",
            **fields,
            bots=[str(bot_id) for bot_id in result.paused_bots],
            hint="drift моделі не виміряно (причина — reason) 3 перевірки поспіль або одразу після серії порушень: "
            "активні боти моделі на паузі DRIFT, зняти — лише вручну після усунення причини (докачати історію "
            "еталона, перенавчити чи вивести модель)",
        )
    elif result.paused:
        _LOG.critical(
            "drift_check_paused",
            **fields,
            bots=[str(bot_id) for bot_id in result.paused_bots],
            hint="PSI ключової фічі вище її порогу (max(0.25, p95 нуля еталона)) у 3 перевірках поспіль: активні боти "
            "моделі на паузі DRIFT, зняти — лише вручну після розбору (перенавчання чи виведення моделі)",
        )
    elif measurement.breach:
        _LOG.warning("drift_check_breach", **fields)
    elif measurement.reason is not None:
        _LOG.warning("drift_check_unmeasurable", **fields)
    saturated = [item.name for item in measurement.features if item.near_ceiling]
    if saturated:
        _LOG.warning(
            "drift_threshold_near_ceiling",
            **fields,
            saturated=saturated,
            ceilings={item.name: format(item.psi_ceiling, "f") for item in measurement.features},
            hint="поріг фічі близький до найбільшого досяжного PSI: еталон уже містив такі режими, і drift цієї фічі "
            "майже не може дати порушення",
        )
