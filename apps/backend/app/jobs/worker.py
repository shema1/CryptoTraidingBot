"""Воркер задач: `python -m app.jobs.worker` (ТЗ §5.6, §6.4, T1.8).

Окремий процес без торгових ключів. На одній БД працює лише один воркер: частка rate limit воркера (ТЗ §6.5)
розрахована на один процес (`docs/decisions/0008-single-worker.md`). Тому при старті береться single-instance lock
`WORKER_LOCK_ID` (`app/core/instance_lock.py`), і цикл працює під його watchdog-ом (`run_exclusive`): другий
екземпляр чекає `LOCK_WAIT_S` і завершується, втрата lock зупиняє процес.

Бере задачі з `jobs` запитом `SELECT … FOR UPDATE SKIP LOCKED`, виконує їх по одній (тож GPU-задачі не
паралеляться) і оновлює `progress` та `heartbeat_at_ms`.

Зависла `RUNNING` (heartbeat старіший за `STALE_AFTER_MS`) на старті і перед кожною спробою взяти задачу
стає `FAILED` (`STALE_HEARTBEAT`). Так рядок звільняє `dedup_key`, і наступний прохід backfill ставить
нову задачу. `SIGTERM` повертає поточну задачу в `QUEUED` (backfill ідемпотентний; Optuna продовжує той самий
рядок, бо `experiment_id` лишається в параметрах). `kill -9` і втрата lock цього не роблять:
рядок лишається `RUNNING`, доки heartbeat не прострочиться. Скасування людиною ставить `CANCELED`
(`cancel_job`): фініш `DONE`/`FAILED` такий рядок уже не переписує.

Одразу після взяття lock воркер записує себе в `process_status` (`app/jobs/processes.py`, T6.18): версію коду й
види задач, які бере. Задачу виду, якого воркер не знає, `claim_next` не бере: вона лишається `QUEUED`.

Публічні свічки воркер читає з mainnet (режим `demo`: той самий публічний хост, що й live, без ключів).
Testnet для історії навчання не використовується.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import ctypes
import os
import signal
import sys
import uuid
from collections.abc import Awaitable, Callable, Collection, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final, Literal, cast

import asyncpg
from sqlalchemy import Text, bindparam, func, select, text, update
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import monotonic_ms, now_ms
from app.core.code_version import CodeVersion, detect_code_version
from app.core.config import Settings
from app.core.db import create_engine, session_factory
from app.core.db_role import DbRoleCheckUnavailable, DbRoleUnsafe, ensure_app_role
from app.core.instance_lock import (
    WORKER_APPLICATION_NAME_PREFIX,
    WORKER_LOCK_ID,
    InstanceLock,
    InstanceLockHeld,
    InstanceLockLost,
    InstanceLockUnavailable,
    run_exclusive,
)
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.data.backfill import (
    EXCHANGE,
    JOB_KIND_BACKFILL,
    BackfillIncomplete,
    MarketDataSource,
    SessionFactory,
    run_backfill_job,
)
from app.data.derivatives import (
    JOB_KIND_DERIVATIVES,
    DerivativesBackfillIncomplete,
    DerivativesSource,
    run_derivatives_job,
)
from app.data.order_flow import (
    JOB_KIND_ORDER_FLOW,
    OrderFlowBackfillIncomplete,
    TradeArchiveSource,
    run_order_flow_job,
)
from app.exchange.bybit import PUBLIC_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.instruments import RESEARCH_INSTRUMENTS_MODE, InstrumentCache, InstrumentSource
from app.exchange.rate_limit import ProcessRole, RateLimiter
from app.jobs.models import Job
from app.jobs.processes import record_process_start
from app.trading.models import Bot

_LOG = get_logger("app.jobs.worker")

# Інтервал запису heartbeat. Прострочення — кілька пропущених ударів, один запізнілий запис задачу не валить.
HEARTBEAT_INTERVAL_MS: Final = 5_000
STALE_AFTER_MS: Final = 30_000
# Пауза, коли черга порожня. Є робота — береться одразу, без цієї паузи.
POLL_INTERVAL_MS: Final = 1_000
# Як часто цикл кличе хук розкладу (щоденний `drift_check`, `app/jobs/drift.py`).
SCHEDULE_INTERVAL_MS: Final = 60_000
# На скільки підняти niceness (POSIX). Більше — нижчий пріоритет відносно торгового процесу.
NICE_INCREMENT: Final = 10
# Windows: нижче звичайного, але не IDLE (IDLE голодує під навантаженням ОС).
BELOW_NORMAL_PRIORITY_CLASS: Final = 0x00004000

ERROR_STALE_HEARTBEAT: Final = "STALE_HEARTBEAT"
ERROR_UNKNOWN_KIND: Final = "UNKNOWN_KIND"
ERROR_BACKFILL_INCOMPLETE: Final = "BACKFILL_INCOMPLETE"
ERROR_HANDLER: Final = "HANDLER_ERROR"
ERROR_BAD_PARAMS: Final = "BAD_PARAMS"
ERROR_CANCELED: Final = "CANCELED"
PROGRESS_MESSAGE_MAX_LEN: Final = 500

# Коди виходу — ті самі числа, що в торгового процесу (`app/__main__.py`).
EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_LOCK_HELD: Final = 10
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_LOCK_LOST: Final = 12
EXIT_STOP_TIMEOUT: Final = 14
EXIT_CONFIG_INVALID: Final = 15

_CLAIM_SQL: Final = """
UPDATE jobs
SET status = 'RUNNING',
    started_at_ms = :now,
    heartbeat_at_ms = :now
WHERE id = (
    SELECT id
    FROM jobs
    WHERE status = 'QUEUED' AND kind = ANY(:kinds)
    ORDER BY priority, created_at_ms, id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING id, kind, params, attempt
"""

_DB_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    TimeoutError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    SQLAlchemyError,
)

Sleep = Callable[[float], Coroutine[Any, Any, None]]
# Хук розкладу: ставить періодичні задачі (у власній транзакції). Його збій чергу не зупиняє.
Schedule = Callable[[SessionFactory], Awaitable[None]]


class WorkerDbUnavailable(Exception):
    """БД недоступна на першому проході черги. Текст — лише тип помилки, без DSN."""


class JobLost(RuntimeError):
    """Рядок уже не `RUNNING`: писати прогрес або heartbeat нікуди."""


def lower_os_priority() -> None:
    """Знизити пріоритет процесу. Не вийшло (немає прав) — воркер усе одно працює, у лог пишеться попередження."""
    if sys.platform == "win32":
        _lower_windows_priority()
        return
    try:
        new_nice = os.nice(NICE_INCREMENT)
    except OSError as exc:
        _LOG.warning("worker_priority_unchanged", error_type=type(exc).__name__)
        return
    _LOG.info("worker_priority_lowered", nice=new_nice, increment=NICE_INCREMENT)


def _lower_windows_priority() -> None:
    # WinDLL є лише в типах Windows; на інших ОС функцію не викликають (і тест її підміняє).
    windll: Any = getattr(ctypes, "WinDLL", None)
    last_error: Any = getattr(ctypes, "get_last_error", None)
    if windll is None or last_error is None:
        _LOG.warning("worker_priority_unchanged", error_type="OSError")
        return
    kernel: Any = windll("kernel32", use_last_error=True)
    if not kernel.SetPriorityClass(kernel.GetCurrentProcess(), BELOW_NORMAL_PRIORITY_CLASS):
        _LOG.warning("worker_priority_unchanged", error_type="OSError", winerror=last_error())
        return
    _LOG.info("worker_priority_lowered", priority_class="BELOW_NORMAL")


@dataclass(frozen=True, slots=True)
class ClaimedJob:
    """Задача, вже записана як `RUNNING` у поточній транзакції викликача."""

    id: uuid.UUID
    kind: str
    params: dict[str, Any]
    # Captured at claim time. A restart increments `attempt`, so this handler must not finish the new run.
    attempt: int


@dataclass
class JobContext:
    """Те, що бачить обробник. `report` комітить прогрес одразу, поза транзакцією біржових запитів."""

    job_id: uuid.UUID
    kind: str
    params: Mapping[str, Any]
    attempt: int
    sessions: SessionFactory
    source: MarketDataSource

    async def report(self, progress: Decimal, message: str | None = None) -> None:
        await report_progress(self.sessions, self.job_id, progress, message, attempt=self.attempt)


# `Awaitable[Any]`: результат корутини в mypy інваріантний, тож `None` і `dict` інакше не збігаються.
JobHandler = Callable[[JobContext], Awaitable[Any]]


@dataclass(frozen=True, slots=True)
class WorkerMarket:
    """Публічний адаптер воркера. Ключів немає: частка IP — роль `WORKER`, хост — mainnet (`demo`)."""

    limiter: RateLimiter
    adapter: BybitAdapter

    async def aclose(self) -> None:
        await self.adapter.aclose()
        await self.limiter.aclose()


def open_worker_market(settings: Settings) -> WorkerMarket:
    """Адаптер backfill. `ExchangeMode.DEMO` — публічний mainnet; секретів у конструктор не передається."""
    limiter = RateLimiter.from_settings(settings, role=ProcessRole.WORKER)
    adapter = BybitAdapter(mode=ExchangeMode.DEMO, limiter=limiter.for_public(PUBLIC_HOSTS[ExchangeMode.DEMO]))
    return WorkerMarket(limiter=limiter, adapter=adapter)


# Кеш `instruments` для досліджень (T1.11, рішення 0023). Режим — той самий, що читає завантажувач ML
# (`optuna_search._INSTRUMENT_MODE`): публічний mainnet. Пріоритет — раніше за свічки (200), тож сітка прогалин
# свічок наступного проходу вже починається від лістингу.
JOB_KIND_INSTRUMENTS: Final = "refresh_instruments"
INSTRUMENTS_DEDUP_KEY: Final = "refresh_instruments"
INSTRUMENTS_JOB_PRIORITY: Final = 190
INSTRUMENTS_MODE: Final = RESEARCH_INSTRUMENTS_MODE


def instruments_job_params(symbols: Sequence[str]) -> dict[str, Any]:
    """Параметри `refresh_instruments`: символи, свіжість яких стежить кеш (знімок — уся категорія)."""
    return {"symbols": list(symbols)}


def parse_instruments_job_params(params: Mapping[str, Any]) -> tuple[str, ...]:
    symbols = params.get("symbols")
    if not isinstance(symbols, list) or not symbols or any(type(item) is not str for item in symbols):
        raise ValueError("refresh_instruments: symbols має бути непорожнім списком рядків")
    return tuple(symbols)


async def enqueue_instruments_job(session: AsyncSession, *, symbols: Sequence[str]) -> uuid.UUID:
    """Поставити `refresh_instruments`, якщо активної такої ще немає. Повертає id наявної або нової."""
    parse_instruments_job_params(instruments_job_params(symbols))
    active = await session.scalar(
        select(Job.id).where(Job.dedup_key == INSTRUMENTS_DEDUP_KEY, Job.status.in_(("QUEUED", "RUNNING")))
    )
    if active is not None:
        return uuid.UUID(int=active.int)
    job = Job(
        kind=JOB_KIND_INSTRUMENTS,
        priority=INSTRUMENTS_JOB_PRIORITY,
        params=instruments_job_params(symbols),
        dedup_key=INSTRUMENTS_DEDUP_KEY,
        progress_message=None,
        result=None,
        error=None,
    )
    try:
        async with session.begin_nested():
            session.add(job)
            await session.flush()
    except IntegrityError:
        found = await session.scalar(
            select(Job.id).where(Job.dedup_key == INSTRUMENTS_DEDUP_KEY, Job.status.in_(("QUEUED", "RUNNING")))
        )
        if found is None:
            raise
        return uuid.UUID(int=found.int)
    return uuid.UUID(int=job.id.int)


async def handle_instruments(ctx: JobContext) -> dict[str, Any]:
    """`refresh_instruments`: повний знімок правил інструментів режиму `demo` для досліджень (рішення 0023).

    Паузи ботів воркер не зводить ніколи: `refresh(reason="research", apply_pauses=False)` пише лише правила, тож
    зняти `INSTRUMENT_NOT_TRADING` і повернути бота в `RUNNING` до звірки (ТЗ §11.1) він не може за жодної гонки.
    Окремо, поки боти режиму є, задача кеш не чіпає взагалі (`skipped`): тоді кеш і паузи разом оновлює торговий
    процес (T5), і свіжий знімок воркера не відкладав би його власний `refresh_if_due`.
    """
    symbols = parse_instruments_job_params(ctx.params)
    async with ctx.sessions() as session:
        bots = await session.scalar(select(func.count()).select_from(Bot).where(Bot.mode == INSTRUMENTS_MODE))
    if bots:
        _LOG.warning("instruments_refresh_skipped", reason="bots_exist", mode=INSTRUMENTS_MODE, bots=bots)
        return {"skipped": "bots_exist", "bots": int(bots)}
    cache = InstrumentCache(
        ctx.sessions,
        _as_instruments(ctx.source),
        exchange=EXCHANGE,
        mode=INSTRUMENTS_MODE,
        symbols=symbols,
    )
    result = await cache.refresh(reason="research", apply_pauses=False)
    return {"upserted": result.upserted, "absent": sorted(result.absent)}


async def handle_backfill(ctx: JobContext) -> dict[str, int]:
    """`backfill_candles`. `BackfillIncomplete` навмисно летить далі: цикл запише `FAILED`."""
    stats = await run_backfill_job(ctx.sessions, ctx.source, ctx.params)
    return {"candles_inserted": stats.candles_inserted, "funding_inserted": stats.funding_inserted}


async def handle_derivatives(ctx: JobContext) -> dict[str, int]:
    """`backfill_derivatives`. `DerivativesBackfillIncomplete` летить далі: цикл запише `FAILED`."""
    stats = await run_derivatives_job(ctx.sessions, _as_derivatives(ctx.source), ctx.params)
    return stats.as_dict()


async def handle_order_flow(ctx: JobContext) -> dict[str, Any]:
    """`backfill_order_flow` (T2.26, рішення 0060). `OrderFlowBackfillIncomplete` летить далі: цикл запише `FAILED`.

    Прогрес — частка вже оброблених діб (`ctx.report` після кожної). `CANCELED` знімає обробник через heartbeat;
    записані доби лишаються, недочитана — ні (доба пишеться однією транзакцією).
    """

    async def on_progress(done: int, total: int) -> None:
        try:
            await ctx.report(Decimal(done) / Decimal(total), f"{done}/{total} діб")
        except JobLost:
            return

    stats = await run_order_flow_job(ctx.sessions, _as_order_flow(ctx.source), ctx.params, on_progress=on_progress)
    return stats.as_dict()


async def handle_optuna(ctx: JobContext) -> dict[str, Any]:
    """`optuna_meta`. Довгий пошук іде по одній спробі; `CANCELED` знімає обробник, перервана спроба не пишеться.

    Дані читає `load_optuna_inputs` короткою транзакцією; розбивка рахується в потоці.
    Імпорт навмисно тут: модуль пошуку не тягне LightGBM, а саме навчання підвантажується лише
    коли задача справді пішла. Помилка параметрів — `OptunaParamsError` (`BAD_PARAMS`).
    """
    from app.ml.optuna_search import load_optuna_inputs, parse_optuna_job, remember_experiment, run_optuna_study
    from app.risk.limits import RiskLimits

    request = parse_optuna_job(ctx.params)
    prepared = await load_optuna_inputs(ctx.sessions, request)

    async def remember(session: AsyncSession, experiment_id: str) -> None:
        await remember_experiment(session, ctx.job_id, experiment_id)

    async def should_stop() -> bool:
        async with ctx.sessions() as session, session.begin():
            job = await session.get(Job, ctx.job_id)
            return job is None or job.status != "RUNNING"

    async def on_progress(done: int, total: int) -> None:
        try:
            await ctx.report(Decimal(done) / Decimal(total), f"{done}/{total}")
        except JobLost:
            return

    result = await run_optuna_study(
        ctx.sessions,
        prepared.histories,
        spec=request.strategy,
        split=prepared.split,
        trading_symbol=request.trading_symbol,
        limits=RiskLimits(
            min_equity_usd=request.min_equity_usd,
            max_notional_per_symbol_usd=request.max_notional_per_symbol_usd,
        ),
        initial_equity=request.initial_equity,
        maintenance_margin_rate=request.maintenance_margin_rate,
        seed=request.seed,
        n_trials=request.n_trials,
        feature_data=prepared.feature_data,
        experiment_id=request.experiment_id,
        on_created=remember,
        should_stop=should_stop,
        on_progress=on_progress,
    )
    return result.as_dict()


async def handle_drift(ctx: JobContext) -> dict[str, Any]:
    """`drift_check` (T5.8 2/3, ТЗ §5.7): PSI ключових фіч моделей активних ботів за добу `day_ms`.

    Імпорт тут: модуль drift тягне LightGBM лише коли задача справді пішла. Біржа не потрібна.
    """
    from app.jobs.drift import parse_drift_job_params, run_drift_checks

    day = parse_drift_job_params(ctx.params)
    results = await run_drift_checks(ctx.sessions, day_ms=day)
    return {
        "day_ms": day,
        "checked": [result.model_version for result in results if result.recorded],
        "breach": [result.model_version for result in results if result.recorded and result.measurement.breach],
        "paused": [result.model_version for result in results if result.paused],
        "unmeasurable": [result.model_version for result in results if result.measurement.reason is not None],
    }


def default_handlers() -> dict[str, JobHandler]:
    from app.jobs.drift import JOB_KIND_DRIFT
    from app.ml.optuna_search import JOB_KIND_OPTUNA

    return {
        JOB_KIND_INSTRUMENTS: handle_instruments,
        JOB_KIND_BACKFILL: handle_backfill,
        JOB_KIND_DERIVATIVES: handle_derivatives,
        JOB_KIND_ORDER_FLOW: handle_order_flow,
        JOB_KIND_OPTUNA: handle_optuna,
        JOB_KIND_DRIFT: handle_drift,
    }


def default_schedule() -> Schedule:
    """Хук розкладу `serve`: задача `drift_check` поточної доби (`app/jobs/drift.py`)."""
    from app.jobs.drift import schedule_daily_jobs

    return schedule_daily_jobs


async def cancel_job(session: AsyncSession, job_id: uuid.UUID) -> bool:
    """`QUEUED` або `RUNNING` → `CANCELED`. Термінальний рядок не чіпає. Викликати в транзакції.

    Heartbeat бачить зміну за ≤ `HEARTBEAT_INTERVAL_MS` і знімає обробник. Перервана спроба Optuna в журнал
    не пишеться (її результату ніхто не бачив), потік навчання довчає лише поточний фолд. Наступна
    не починається: фініш воркера змінює лише рядок у `RUNNING`.
    """
    result = await session.execute(
        update(Job)
        .where(Job.id == job_id, Job.status.in_(("QUEUED", "RUNNING")))
        .values(status="CANCELED", error=ERROR_CANCELED, finished_at_ms=now_ms())
        .returning(Job.id)
    )
    return result.scalar_one_or_none() is not None


# Види, які вручну не перезапускаються: backfill ставить новий рядок наступний прохід (`enqueue_*_job`, розклад чи
# `POST /data/backfill`), а старий `FAILED` лишається історією (T1.8).
RESTART_REFUSED_KINDS: Final = (JOB_KIND_BACKFILL, JOB_KIND_DERIVATIVES, JOB_KIND_ORDER_FLOW)
# Той самий рядок, що `app.jobs.drift.JOB_KIND_DRIFT` (тест): модуль drift тягне ML, тут він не імпортується.
DRIFT_CHECK_KIND: Final = "drift_check"
# Види, що НЕ пишуть у журнал спроб (N для DSR, ТЗ §5А.10). Будь-який інший вид, зокрема невідомий цьому коду,
# вважається таким, що пише (fail-closed, b3-ui.md розділ 5): ручний перезапуск додав би спроби в журнал.
JOURNAL_FREE_KINDS: Final = frozenset(
    {JOB_KIND_INSTRUMENTS, JOB_KIND_BACKFILL, JOB_KIND_DERIVATIVES, JOB_KIND_ORDER_FLOW, DRIFT_CHECK_KIND}
)
JobAction = Literal["cancel", "restart"]


def writes_journal(kind: str) -> bool:
    """Чи пише задача цього виду в журнал спроб. Невідомий вид — так (fail-closed)."""
    return kind not in JOURNAL_FREE_KINDS


def job_actions(kind: str, status: str) -> tuple[JobAction, ...]:
    """Дії, які API дозволить над задачею зараз (для UI; перевіряє однаково сама команда).

    `cancel` — `QUEUED`/`RUNNING`, крім `drift_check`. `restart` — лише `FAILED`, не backfill і не вид, що пише
    в журнал (Optuna продовжує ML Studio через `resume`).
    """
    actions: list[JobAction] = []
    if status in ("QUEUED", "RUNNING") and kind != DRIFT_CHECK_KIND:
        actions.append("cancel")
    if status == "FAILED" and kind not in RESTART_REFUSED_KINDS and not writes_journal(kind):
        actions.append("restart")
    return tuple(actions)


class JobRestartRefused(Exception):
    """Ручний перезапуск відхилено; задачу не змінено. `reason` — машинний код, `details` — для відповіді API."""

    def __init__(self, reason: str, details: Mapping[str, Any] | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.details: dict[str, Any] = dict(details or {})


async def restart_failed_job(session: AsyncSession, job_id: uuid.UUID) -> None:
    """`FAILED` → `QUEUED` того самого рядка (ручний перезапуск, T6.1). Викликати в транзакції.

    Рядок зберігає `params` (зокрема `experiment_id` Optuna: задача продовжує дослідження), `dedup_key` і
    `created_at_ms`; `attempt` росте, результат, помилка, прогрес і часи виконання скидаються. Відмова
    (`JobRestartRefused`): `job_not_found`, `job_not_failed` (`status`), `job_kind_not_restartable` (`kind`),
    `job_writes_journal` (`kind`: Optuna і будь-який невідомий вид, T6.18), `job_dedup_active` (`active_job_id`:
    тим часом поставлено таку саму активну задачу — частковий UNIQUE).
    Рядок блокується (`FOR UPDATE`), тож паралельні скасування й перезапуск не перетинаються.
    """
    job = await session.scalar(select(Job).where(Job.id == job_id).with_for_update())
    if job is None:
        raise JobRestartRefused("job_not_found")
    if job.status != "FAILED":
        raise JobRestartRefused("job_not_failed", {"status": job.status})
    if job.kind in RESTART_REFUSED_KINDS:
        raise JobRestartRefused("job_kind_not_restartable", {"kind": job.kind})
    if writes_journal(job.kind):
        raise JobRestartRefused("job_writes_journal", {"kind": job.kind})
    try:
        async with session.begin_nested():
            await session.execute(
                update(Job)
                .where(Job.id == job_id, Job.status == "FAILED")
                .values(
                    status="QUEUED",
                    attempt=Job.attempt + 1,
                    progress=Decimal(0),
                    progress_message=None,
                    result=None,
                    error=None,
                    started_at_ms=None,
                    heartbeat_at_ms=None,
                    finished_at_ms=None,
                )
            )
    except IntegrityError as exc:
        active = None
        if job.dedup_key is not None:
            active = await session.scalar(
                select(Job.id).where(Job.dedup_key == job.dedup_key, Job.status.in_(("QUEUED", "RUNNING"))).limit(1)
            )
        if active is None:
            raise
        raise JobRestartRefused("job_dedup_active", {"active_job_id": str(active)}) from exc
    await session.refresh(job)
    _LOG.info("job_restarted", job_id=str(job_id), kind=job.kind, attempt=job.attempt)


_DERIVATIVE_METHODS: Final = (
    "fetch_open_interest",
    "fetch_premium_index",
    "fetch_mark_price_candles",
    "fetch_index_price_candles",
    "fetch_long_short_ratio",
)


def _as_order_flow(source: object) -> TradeArchiveSource:
    """`BybitAdapter` вміє і архів угод. Джерело без нього — помилка обробника, не тихий пропуск."""
    if not callable(getattr(source, "open_trade_archive_day", None)):
        raise TypeError("джерело воркера не вміє читати архів угод")
    return cast(TradeArchiveSource, source)


def _as_instruments(source: object) -> InstrumentSource:
    """Джерело воркера, що вміє `fetch_instruments` (`BybitAdapter`). Інше — помилка обробника, не тихий пропуск."""
    if not callable(getattr(source, "fetch_instruments", None)):
        raise TypeError("джерело воркера не вміє читати інструменти")
    return cast(InstrumentSource, source)


def _as_derivatives(source: object) -> DerivativesSource:
    """`BybitAdapter` вміє і свічки, і деривативи. Джерело лише зі свічками — помилка обробника, не тихий пропуск."""
    if any(not callable(getattr(source, name, None)) for name in _DERIVATIVE_METHODS):
        raise TypeError("джерело воркера не вміє читати деривативи")
    return cast(DerivativesSource, source)


def _require_ms(name: str, value: int, *, minimum: int) -> None:
    if type(value) is not int or isinstance(value, bool) or value < minimum:
        raise ValueError(f"{name} має бути int ≥ {minimum}")


def _check_intervals(heartbeat_ms: int, stale_after_ms: int, poll_ms: int) -> None:
    _require_ms("heartbeat_ms", heartbeat_ms, minimum=1)
    _require_ms("stale_after_ms", stale_after_ms, minimum=heartbeat_ms * 3)
    _require_ms("poll_ms", poll_ms, minimum=1)


def _as_uuid(value: object) -> uuid.UUID:
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, str):
        return uuid.UUID(value)
    raise TypeError(f"jobs.id: очікувався UUID, отримано {type(value).__name__}")


def _as_params(value: object) -> dict[str, Any] | None:
    """Об'єкт JSON. Список, число або рядок — не параметри задачі (`None`, цикл поставить `FAILED`)."""
    if isinstance(value, dict):
        return dict(value)
    return None


async def fail_stale_jobs(session: AsyncSession, *, stale_after_ms: int = STALE_AFTER_MS) -> list[uuid.UUID]:
    """`RUNNING`, чий heartbeat старіший за вікно, → `FAILED`. Свіжий heartbeat не чіпає.

    Викликати всередині транзакції викликача. Поріг — суворий: вік рівно `stale_after_ms` ще живий.
    """
    _require_ms("stale_after_ms", stale_after_ms, minimum=1)
    now = now_ms()
    rows = (
        await session.execute(
            update(Job)
            .where(Job.status == "RUNNING", Job.heartbeat_at_ms < now - stale_after_ms)
            .values(status="FAILED", error=ERROR_STALE_HEARTBEAT, finished_at_ms=now)
            .returning(Job.id, Job.heartbeat_at_ms)
        )
    ).all()
    failed: list[uuid.UUID] = []
    for job_id, heartbeat_at_ms in rows:
        _LOG.warning("job_stale", job_id=str(job_id), heartbeat_at_ms=heartbeat_at_ms)
        failed.append(job_id)
    return failed


async def claim_next(session: AsyncSession, *, kinds: Collection[str]) -> tuple[ClaimedJob | None, bool]:
    """Взяти одну `QUEUED` задачу з видів `kinds` (`FOR UPDATE SKIP LOCKED`) і позначити `RUNNING`.

    Задачу виду, якого воркер не знає, він не бере: вона лишається `QUEUED` і чекає воркера на новому коді
    (рішення власника T6.18, 2026-12-15; раніше — `FAILED` `UNKNOWN_KIND`). UI попереджає за переліком видів
    воркера (`GET /system/processes`).

    Повертає `(задача, False)`, `(None, False)` коли черга порожня, або `(None, True)` коли рядок
    був непридатний і вже записаний як `FAILED` — викликач бере наступний без паузи.
    Викликати всередині транзакції.
    """
    if isinstance(kinds, str):
        raise TypeError("kinds — набір видів, а не рядок")
    claim = text(_CLAIM_SQL).bindparams(bindparam("kinds", type_=ARRAY(Text)))
    row = (await session.execute(claim, {"now": now_ms(), "kinds": sorted(set(kinds))})).mappings().one_or_none()
    if row is None:
        return None, False
    job_id = _as_uuid(row["id"])
    kind = row["kind"]
    if type(kind) is not str:
        raise TypeError(f"jobs.kind: очікувався str, отримано {type(kind).__name__}")
    params = _as_params(row["params"])
    attempt = row["attempt"]
    if type(attempt) is not int or isinstance(attempt, bool) or attempt < 1:
        raise TypeError(f"jobs.attempt: очікувався int ≥ 1, отримано {type(attempt).__name__}")
    if params is None:
        await _fail_open(
            session,
            job_id,
            error=ERROR_BAD_PARAMS,
            result={"error_type": type(row["params"]).__name__},
        )
        _LOG.error("job_failed", job_id=str(job_id), kind=kind, error=ERROR_BAD_PARAMS)
        return None, True
    return ClaimedJob(id=job_id, kind=kind, params=params, attempt=attempt), False


async def report_progress(
    sessions: SessionFactory,
    job_id: uuid.UUID,
    progress: Decimal,
    message: str | None = None,
    *,
    attempt: int,
) -> None:
    """Записати прогрес і освіжити heartbeat. Рядок уже не `RUNNING` — `JobLost`."""
    if type(progress) is not Decimal or isinstance(progress, bool) or not progress.is_finite():
        raise ValueError("progress має бути скінченний Decimal")
    if progress < 0 or progress > 1:
        raise ValueError("progress має бути в межах [0, 1]")
    if message is not None and type(message) is not str:
        raise ValueError("progress_message має бути str")
    stored = None if message is None else message[:PROGRESS_MESSAGE_MAX_LEN]
    if not await _update_running(
        sessions,
        job_id,
        attempt=attempt,
        progress=progress,
        progress_message=stored,
        heartbeat_at_ms=now_ms(),
    ):
        raise JobLost(str(job_id))


async def touch_heartbeat(sessions: SessionFactory, job_id: uuid.UUID, *, attempt: int) -> bool:
    """Освіжити heartbeat цієї спроби. `False` — рядка в `RUNNING` з тим самим `attempt` уже немає."""
    return await _update_running(sessions, job_id, attempt=attempt, heartbeat_at_ms=now_ms())


async def run_worker(
    sessions: SessionFactory,
    source: MarketDataSource,
    *,
    handlers: Mapping[str, JobHandler] | None = None,
    stop: asyncio.Event | None = None,
    sleep: Sleep = asyncio.sleep,
    heartbeat_ms: int = HEARTBEAT_INTERVAL_MS,
    stale_after_ms: int = STALE_AFTER_MS,
    poll_ms: int = POLL_INTERVAL_MS,
    schedule: Schedule | None = None,
    schedule_interval_ms: int = SCHEDULE_INTERVAL_MS,
) -> None:
    """Цикл черги. Перший прохід знімає прострочені `RUNNING` навіть якщо зупинка вже запитана.

    Порожня черга — пауза `poll_ms`. Помилка БД на першому проході — `WorkerDbUnavailable`; далі — пауза і повтор,
    а коли зупинку вже запитано — вихід без повтору (інакше `_wait` не чекає і цикл крутився б без паузи).
    `schedule` — хук розкладу (`drift_check` доби): перед взяттям задачі, не частіше `schedule_interval_ms`
    за монотонним годинником; його збій — error у лог, черга йде далі.
    """
    _check_intervals(heartbeat_ms, stale_after_ms, poll_ms)
    registry = dict(default_handlers() if handlers is None else handlers)
    known_kinds = tuple(registry)
    stopping = asyncio.Event() if stop is None else stop
    first = True
    scheduled_mono: int | None = None
    while True:
        try:
            stale_ids = await _sweep(sessions, stale_after_ms)
        except _DB_ERRORS as exc:
            _db_down(exc, first=first)
            if stopping.is_set():
                return
            await _wait(stopping, poll_ms, sleep)
            continue
        if first:
            _LOG.info("worker_ready", stale_failed=len(stale_ids))
            first = False
        if stopping.is_set():
            return
        if schedule is not None and (scheduled_mono is None or monotonic_ms() - scheduled_mono >= schedule_interval_ms):
            scheduled_mono = monotonic_ms()
            await _run_schedule(schedule, sessions)
        try:
            claimed, discarded = await _claim_one(sessions, kinds=known_kinds)
        except _DB_ERRORS as exc:
            _db_down(exc, first=False)
            if stopping.is_set():
                return
            await _wait(stopping, poll_ms, sleep)
            continue
        if claimed is None:
            if not discarded:
                await _wait(stopping, poll_ms, sleep)
            continue
        try:
            await _dispatch(
                sessions,
                source,
                claimed,
                registry,
                stop=stopping,
                sleep=sleep,
                heartbeat_ms=heartbeat_ms,
            )
        except _DB_ERRORS as exc:
            _LOG.error("job_execution_db_error", job_id=str(claimed.id), error_type=type(exc).__name__)


async def serve(
    settings: Settings,
    *,
    handlers: Mapping[str, JobHandler] | None = None,
    source: MarketDataSource | None = None,
    schedule: Schedule | None = None,
) -> int:
    """Взяти lock воркера, підняти адаптер і крутити чергу під watchdog-ом lock до SIGTERM/SIGINT.

    `schedule` — хук розкладу; `main` передає `default_schedule()` (щоденний `drift_check`).

    Повертає код виходу. Втрата lock скасовує цикл (задача лишається `RUNNING`) і дає `EXIT_LOCK_LOST`.
    """
    lower_os_priority()
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("worker_db_not_configured", reason="POSTGRES_APP_PASSWORD")
        return EXIT_CONFIG_INVALID
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _on_signal, sig, stop)
        except NotImplementedError:
            _LOG.warning("shutdown_signal_unsupported", signal=sig.name)
        else:
            installed.append(sig)
    lock = InstanceLock(url, lock_id=WORKER_LOCK_ID, application_name_prefix=WORKER_APPLICATION_NAME_PREFIX)
    registry = dict(default_handlers() if handlers is None else handlers)
    engine = create_engine(url)
    sessions = session_factory(engine)
    market: WorkerMarket | None = None
    try:
        _LOG.info(
            "worker_starting",
            lock_wait_s=settings.lock_wait_s,
            heartbeat_ms=HEARTBEAT_INTERVAL_MS,
            stale_after_ms=STALE_AFTER_MS,
        )
        version = await detect_code_version()
        if not await _acquire_unless_stopped(lock, settings.lock_wait_s * 1000, stop):
            return EXIT_OK
        if source is None:
            market = open_worker_market(settings)
            source = market.adapter
        jobs_source = source

        async def body() -> None:
            await ensure_app_role(engine)
            await _record_start(lock, sessions, version, registry)
            await run_worker(sessions, jobs_source, handlers=registry, stop=stop, schedule=schedule)

        await run_exclusive(lock, body, on_stuck=_exit_stuck)
        return EXIT_OK
    except InstanceLockHeld:
        return EXIT_LOCK_HELD
    except DbRoleUnsafe:
        return EXIT_CONFIG_INVALID
    except (InstanceLockUnavailable, WorkerDbUnavailable, DbRoleCheckUnavailable):
        return EXIT_DB_UNAVAILABLE
    except InstanceLockLost:
        return EXIT_LOCK_LOST
    finally:
        await lock.release()
        if market is not None:
            await market.aclose()
        await engine.dispose()
        for sig in installed:
            loop.remove_signal_handler(sig)


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.jobs.worker`."""
    _parse_args(argv)
    settings = Settings()
    configure_logging(settings, process="worker")
    try:
        code = asyncio.run(serve(settings, schedule=default_schedule()))
        _LOG.info("worker_exit", exit_code=code)
        return code
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1; текст винятку в stderr без маски не потрапляє
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.jobs.worker",
        description="Воркер задач Crypto Trading Bot (Optuna, навчання, backfill). Не торгує.",
        allow_abbrev=False,
    )
    return parser.parse_args(list(argv) if argv is not None else None)


def _on_signal(sig: signal.Signals, stop: asyncio.Event) -> None:
    if not stop.is_set():
        _LOG.info("shutdown_signal", signal=sig.name)
        stop.set()


async def _acquire_unless_stopped(lock: InstanceLock, wait_ms: int, stop: asyncio.Event) -> bool:
    """Взяти lock воркера. `False` — SIGTERM/SIGINT прийшов раніше: спробу скасовано, з'єднання lock закрито."""
    acquiring = asyncio.create_task(lock.acquire(wait_ms=wait_ms), name="worker-lock-acquire")
    stopper = asyncio.create_task(stop.wait(), name="worker-lock-stop")
    try:
        await asyncio.wait({acquiring, stopper}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        await _cancel_tasks(stopper, acquiring)
    if acquiring.cancelled():
        return False
    acquiring.result()
    return True


async def _record_start(
    lock: InstanceLock, sessions: SessionFactory, version: CodeVersion, registry: Mapping[str, JobHandler]
) -> None:
    """Запис `process_status` воркера (b3-ui.md Е2): версія коду й види задач. Збій чергу не зупиняє."""
    session_pid = lock.session_pid
    if session_pid is None:
        return
    await record_process_start(
        sessions, role="worker", session_pid=session_pid, os_pid=os.getpid(), version=version, job_kinds=registry
    )


def _exit_stuck(reason: str) -> None:
    """Робота не зупинилась після скасування: аварійний вихід (ОС закриє сокет, сервер звільнить lock)."""
    code = EXIT_LOCK_LOST if reason == "lock_lost" else EXIT_STOP_TIMEOUT
    _LOG.critical("worker_stop_timeout", reason=reason, exit_code=code)
    shutdown_logging()
    os._exit(code)


def _db_down(exc: BaseException, *, first: bool) -> None:
    _LOG.error("worker_db_unavailable", error_type=type(exc).__name__)
    if first:
        raise WorkerDbUnavailable(type(exc).__name__) from None


async def _run_schedule(schedule: Schedule, sessions: SessionFactory) -> None:
    try:
        await schedule(sessions)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — розклад не зупиняє черги; наступна спроба — через інтервал
        _LOG.error("worker_schedule_failed", error_type=type(exc).__name__)


async def _sweep(sessions: SessionFactory, stale_after_ms: int) -> list[uuid.UUID]:
    async with sessions() as session, session.begin():
        return await fail_stale_jobs(session, stale_after_ms=stale_after_ms)


async def _claim_one(sessions: SessionFactory, *, kinds: Collection[str]) -> tuple[ClaimedJob | None, bool]:
    async with sessions() as session, session.begin():
        return await claim_next(session, kinds=kinds)


async def _dispatch(
    sessions: SessionFactory,
    source: MarketDataSource,
    claimed: ClaimedJob,
    handlers: Mapping[str, JobHandler],
    *,
    stop: asyncio.Event,
    sleep: Sleep,
    heartbeat_ms: int,
) -> None:
    handler = handlers.get(claimed.kind)
    if handler is None:
        _LOG.error("job_failed", job_id=str(claimed.id), kind=claimed.kind, error=ERROR_UNKNOWN_KIND)
        await _finish_failed(
            sessions, claimed.id, attempt=claimed.attempt, error=ERROR_UNKNOWN_KIND, result={"kind": claimed.kind}
        )
        return
    _LOG.info("job_started", job_id=str(claimed.id), kind=claimed.kind)
    await _execute(sessions, source, claimed, handler, stop=stop, sleep=sleep, heartbeat_ms=heartbeat_ms)


async def _execute(
    sessions: SessionFactory,
    source: MarketDataSource,
    claimed: ClaimedJob,
    handler: JobHandler,
    *,
    stop: asyncio.Event,
    sleep: Sleep,
    heartbeat_ms: int,
) -> None:
    ctx = JobContext(
        job_id=claimed.id,
        kind=claimed.kind,
        params=claimed.params,
        attempt=claimed.attempt,
        sessions=sessions,
        source=source,
    )
    lost = asyncio.Event()

    async def beat() -> None:
        try:
            while not stop.is_set() and not lost.is_set():
                await sleep(heartbeat_ms / 1000)
                if stop.is_set() or lost.is_set():
                    return
                if not await touch_heartbeat(sessions, claimed.id, attempt=claimed.attempt):
                    _LOG.warning("job_heartbeat_lost", job_id=str(claimed.id), kind=claimed.kind)
                    lost.set()
                    return
        except _DB_ERRORS as exc:
            _LOG.error("job_heartbeat_failed", job_id=str(claimed.id), error_type=type(exc).__name__)
            lost.set()
        except Exception as exc:  # noqa: BLE001 — без heartbeat задачу має підхопити прострочення, а не живий цикл
            _LOG.error(
                "job_heartbeat_failed",
                job_id=str(claimed.id),
                error_type=type(exc).__name__,
                exc_info=(type(exc), exc, exc.__traceback__),
            )
            lost.set()

    beat_task = asyncio.create_task(beat(), name=f"job-heartbeat-{claimed.id}")
    work_task = asyncio.create_task(_call_handler(handler, ctx), name=f"job-{claimed.kind}-{claimed.id}")
    stop_task = asyncio.create_task(stop.wait(), name=f"job-stop-{claimed.id}")
    lost_task = asyncio.create_task(lost.wait(), name=f"job-lost-{claimed.id}")
    try:
        await asyncio.wait({work_task, stop_task, lost_task}, return_when=asyncio.FIRST_COMPLETED)
        if work_task.done() and not work_task.cancelled():
            exc = work_task.exception()
            if exc is None:
                try:
                    stored = _as_result(work_task.result())
                except TypeError as bad:
                    await _finish_exc(sessions, claimed, bad)
                    return
                await _finish_ok(sessions, claimed, stored)
            else:
                await _finish_exc(sessions, claimed, exc)
            return
        work_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await work_task
        if stop.is_set():
            await _requeue(sessions, claimed)
    finally:
        # Уже завершену роботу не await-имо вдруге: інакше її виняток вилетів би ще раз після FAILED/DONE.
        await _cancel_tasks(beat_task, stop_task, lost_task, work_task)


async def _call_handler(handler: JobHandler, ctx: JobContext) -> Any:
    return await handler(ctx)


def _as_result(raw: object) -> Mapping[str, Any] | None:
    """JSON-об'єкт або `None`. Список і чужі ключі — `TypeError`, задача стане `FAILED`."""
    if raw is None:
        return None
    if not isinstance(raw, Mapping) or any(type(key) is not str for key in raw):
        raise TypeError("результат обробника має бути JSON-об'єктом або None")
    return cast(Mapping[str, Any], raw)


async def _finish_ok(sessions: SessionFactory, claimed: ClaimedJob, result: Mapping[str, Any] | None) -> None:
    stored = None if result is None else dict(result)
    wrote = await _update_running(
        sessions,
        claimed.id,
        attempt=claimed.attempt,
        status="DONE",
        progress=Decimal(1),
        result=stored,
        error=None,
        finished_at_ms=now_ms(),
    )
    if wrote:
        _LOG.info("job_done", job_id=str(claimed.id), kind=claimed.kind)
        return
    _LOG.warning("job_finish_skipped", job_id=str(claimed.id), kind=claimed.kind, status="DONE")


async def _finish_exc(sessions: SessionFactory, claimed: ClaimedJob, exc: BaseException) -> None:
    if isinstance(exc, OrderFlowBackfillIncomplete):
        _LOG.error(
            "job_failed",
            job_id=str(claimed.id),
            kind=claimed.kind,
            error=ERROR_BACKFILL_INCOMPLETE,
            failed_symbols=list(exc.failed_symbols),
            failed_days=len(exc.stats.failed_days),
        )
        await _finish_failed(
            sessions,
            claimed.id,
            attempt=claimed.attempt,
            error=ERROR_BACKFILL_INCOMPLETE,
            result={**exc.stats.as_dict(), "failed_symbols": list(exc.failed_symbols)},
        )
        return
    if isinstance(exc, DerivativesBackfillIncomplete):
        _LOG.error(
            "job_failed",
            job_id=str(claimed.id),
            kind=claimed.kind,
            error=ERROR_BACKFILL_INCOMPLETE,
            failed_symbols=list(exc.failed_symbols),
        )
        await _finish_failed(
            sessions,
            claimed.id,
            attempt=claimed.attempt,
            error=ERROR_BACKFILL_INCOMPLETE,
            result={**exc.stats.as_dict(), "failed_symbols": list(exc.failed_symbols)},
        )
        return
    if isinstance(exc, BackfillIncomplete):
        _LOG.error(
            "job_failed",
            job_id=str(claimed.id),
            kind=claimed.kind,
            error=ERROR_BACKFILL_INCOMPLETE,
            failed_symbols=list(exc.failed_symbols),
        )
        await _finish_failed(
            sessions,
            claimed.id,
            attempt=claimed.attempt,
            error=ERROR_BACKFILL_INCOMPLETE,
            result={
                "candles_inserted": exc.stats.candles_inserted,
                "funding_inserted": exc.stats.funding_inserted,
                "failed_symbols": list(exc.failed_symbols),
            },
        )
        return
    if isinstance(exc, JobLost):
        _LOG.warning("job_finish_skipped", job_id=str(claimed.id), kind=claimed.kind, status="RUNNING")
        return
    from app.ml.optuna_search import OptunaParamsError

    if isinstance(exc, OptunaParamsError):
        _LOG.error(
            "job_failed",
            job_id=str(claimed.id),
            kind=claimed.kind,
            error=ERROR_BAD_PARAMS,
            error_type="OptunaParamsError",
        )
        await _finish_failed(
            sessions,
            claimed.id,
            attempt=claimed.attempt,
            error=ERROR_BAD_PARAMS,
            result={"error_type": "OptunaParamsError"},
        )
        return
    if not isinstance(exc, Exception):
        raise exc
    _LOG.error(
        "job_failed",
        job_id=str(claimed.id),
        kind=claimed.kind,
        error=ERROR_HANDLER,
        error_type=type(exc).__name__,
        exc_info=(type(exc), exc, exc.__traceback__),
    )
    await _finish_failed(
        sessions, claimed.id, attempt=claimed.attempt, error=ERROR_HANDLER, result={"error_type": type(exc).__name__}
    )


async def _finish_failed(
    sessions: SessionFactory,
    job_id: uuid.UUID,
    *,
    attempt: int,
    error: str,
    result: dict[str, Any] | None,
) -> None:
    wrote = await _update_running(
        sessions,
        job_id,
        attempt=attempt,
        status="FAILED",
        error=error,
        result=result,
        finished_at_ms=now_ms(),
    )
    if not wrote:
        _LOG.warning("job_finish_skipped", job_id=str(job_id), status="FAILED")


async def _requeue(sessions: SessionFactory, claimed: ClaimedJob) -> None:
    wrote = await _update_running(
        sessions,
        claimed.id,
        attempt=claimed.attempt,
        status="QUEUED",
        started_at_ms=None,
        heartbeat_at_ms=None,
    )
    if wrote:
        _LOG.info("job_requeued", job_id=str(claimed.id), kind=claimed.kind)
        return
    _LOG.warning("job_finish_skipped", job_id=str(claimed.id), kind=claimed.kind, status="QUEUED")


async def _fail_open(session: AsyncSession, job_id: uuid.UUID, *, error: str, result: dict[str, Any]) -> None:
    await session.execute(
        update(Job)
        .where(Job.id == job_id, Job.status == "RUNNING")
        .values(status="FAILED", error=error, result=result, finished_at_ms=now_ms())
    )


async def _update_running(sessions: SessionFactory, job_id: uuid.UUID, *, attempt: int, **values: Any) -> bool:
    # `attempt` is the value from claim time. A manual restart bumps it, so the old handler's write matches nothing.
    async with sessions() as session, session.begin():
        found = await session.execute(
            update(Job)
            .where(Job.id == job_id, Job.status == "RUNNING", Job.attempt == attempt)
            .values(**values)
            .returning(Job.id)
        )
        return found.scalar_one_or_none() is not None


async def _cancel_tasks(*tasks: asyncio.Task[Any]) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    for task in tasks:
        if task.done() and not task.cancelled():
            task.exception()
            continue
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def _wait(stop: asyncio.Event, poll_ms: int, sleep: Sleep) -> None:
    sleeper = asyncio.create_task(sleep(poll_ms / 1000))
    stopper = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({sleeper, stopper}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in (sleeper, stopper):
            task.cancel()
        for task in (sleeper, stopper):
            with contextlib.suppress(asyncio.CancelledError):
                await task


if __name__ == "__main__":
    raise SystemExit(main())
