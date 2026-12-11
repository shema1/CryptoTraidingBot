"""Кеш зведення досліджень ML Studio (T6.13) і запуск розрахунку поза циклом подій торгового процесу.

API працює в торговому процесі (`app/api/README.md`), а перегляд G1 рахує DSR і PBO на всьому журналі. Тому
розрахунок іде в окремому потоці з власним циклом подій і власним пулом з'єднань (`NullPool`), а з'єднання — лише
читання (`default_transaction_read_only`), з `lock_timeout` і `statement_timeout`: перегляд бере advisory-lock
журналу (як `open_holdout_after_gate`) і не має чекати воркер довше за кілька секунд.

Журнал лише доповнюється (спроби, позначки, відкриття, допуски, статуси моделей), тож зведення списку дійсне, доки не
змінився відбиток (`journal_fingerprint`). Кеш — один на процес (`ApiContext.research_cache`), лише в пам'яті.

Розрахунок у торговому процесі — рішення `docs/decisions/0059-ml-studio-g1-in-api-process.md` (межа переносу у
воркер — `RESEARCH_SLOW_MS`). Розрахунки (список, сторінка, G1 на вимогу) ідуть по одному (`ResearchCache.run`):
потік ділить GIL з циклом подій торгівлі, тож кілька паралельних переглядів G1 множили б затримку циклу. Скасований
запит потік не зупиняє: той дорахує (лише читання) і закриє своє з'єднання сам.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, Final, TypeVar

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool

from app.core.clock import monotonic_ms
from app.core.db import create_engine, session_factory
from app.core.logging import get_logger
from app.ml.models import (
    MODEL_STATUSES,
    Experiment,
    ExperimentTrial,
    HoldoutOpening,
    ModelArtifact,
    TrialInvalidation,
)

T = TypeVar("T")
SessionFactory = async_sessionmaker[AsyncSession]

# Скільки мс перегляд чекає advisory-lock журналу (воркер пише спробу) і скільки триває один запит.
RESEARCH_LOCK_TIMEOUT_MS: Final = 5000
RESEARCH_STATEMENT_TIMEOUT_MS: Final = 30000
# Підключення окремого пулу — як у пулу API (`server.DB_CONNECT_TIMEOUT_S`): лежача БД — 503 за секунди.
RESEARCH_CONNECT_TIMEOUT_S: Final = 5
# Межа рішення 0059: розрахунок довший за це — сигнал переносити його у воркер (лог `research_compute_slow`).
RESEARCH_SLOW_MS: Final = 3000

_LOG = get_logger("app.api.research_cache")


async def journal_fingerprint(sessions: SessionFactory) -> tuple[int, ...]:
    """Відбиток усього, від чого залежить зведення. Дешевий: лише агрегати."""
    async with sessions() as session:
        trials = (await session.execute(select(func.count(), func.coalesce(func.max(ExperimentTrial.id), 0)))).one()
        experiments = int(await session.scalar(select(func.count()).select_from(Experiment)) or 0)
        marks = (await session.execute(select(func.count(), func.coalesce(func.max(TrialInvalidation.id), 0)))).one()
        openings = (
            await session.execute(
                select(
                    func.count(),
                    func.coalesce(func.max(HoldoutOpening.id), 0),
                    func.count().filter(HoldoutOpening.result.has_key("admission")),
                )
            )
        ).one()
        # Кількість за кожним статусом, а не лише остання мітка часу: перехід міняє лічильники, навіть якщо годинник
        # крокнув назад.
        models = (
            await session.execute(
                select(
                    func.count(),
                    func.coalesce(func.max(ModelArtifact.status_changed_at_ms), 0),
                    *(func.count().filter(ModelArtifact.status == status) for status in MODEL_STATUSES),
                )
            )
        ).one()
    return (
        int(trials[0]),
        int(trials[1]),
        experiments,
        int(marks[0]),
        int(marks[1]),
        int(openings[0]),
        int(openings[1]),
        int(openings[2]),
        *(int(value) for value in models),
    )


async def run_isolated(sessions: SessionFactory, work: Callable[[SessionFactory], Awaitable[T]]) -> T:
    """Виконати `work` в окремому потоці з власним циклом і пулом на ту саму БД, лише читання."""
    bind = sessions.kw.get("bind")
    if not isinstance(bind, AsyncEngine):
        raise TypeError("фабрика сесій API не прив'язана до AsyncEngine")
    url = bind.url

    def run() -> T:
        async def main() -> T:
            engine = create_engine(
                url,
                poolclass=NullPool,
                connect_args={
                    "timeout": RESEARCH_CONNECT_TIMEOUT_S,
                    "server_settings": {
                        "default_transaction_read_only": "on",
                        "lock_timeout": str(RESEARCH_LOCK_TIMEOUT_MS),
                        "statement_timeout": str(RESEARCH_STATEMENT_TIMEOUT_MS),
                    },
                },
            )
            try:
                return await work(session_factory(engine))
            finally:
                await engine.dispose()

        return asyncio.run(main())

    return await asyncio.to_thread(run)


class ResearchCache:
    """Останнє зведення списку за відбитком журналу і черга розрахунків: одночасно — лише один."""

    def __init__(self) -> None:
        self._key: tuple[int, ...] | None = None
        self._value: Any = None
        self._lock = asyncio.Lock()
        self._slot = asyncio.Semaphore(1)

    async def run(self, sessions: SessionFactory, work: Callable[[SessionFactory], Awaitable[T]]) -> T:
        """`run_isolated` у черзі: наступний розрахунок починається, коли попередній закінчився."""
        async with self._slot:
            started = monotonic_ms()
            try:
                return await run_isolated(sessions, work)
            finally:
                took = monotonic_ms() - started
                if took > RESEARCH_SLOW_MS:
                    _LOG.warning("research_compute_slow", duration_ms=took, limit_ms=RESEARCH_SLOW_MS)
                else:
                    _LOG.info("research_compute", duration_ms=took)

    async def get(
        self,
        sessions: SessionFactory,
        compute: Callable[[SessionFactory], Awaitable[T]],
    ) -> T:
        async with self._lock:
            key = await journal_fingerprint(sessions)
            if self._key != key:
                value = await self.run(sessions, compute)
                # Відбиток до розрахунку: якщо журнал змінився під час нього, наступний запит порахує ще раз.
                self._key, self._value = key, value
            result: T = self._value
            return result
