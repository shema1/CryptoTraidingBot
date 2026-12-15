"""Dead-man's switch (ТЗ §12, T5.7): раз на `HEARTBEAT_INTERVAL_MS` ping зовнішньому сервісу, лише поки торговий
цикл живий (`app/trading/liveness.py`).

Тривогу піднімає **сервіс**, коли ping-и припиняються: вимкнений ПК, зниклий інтернет, мертвий чи завислий процес,
зупинений цикл. Тому тут немає ні «прощального» запиту при зупинці, ні `/fail`. Задача не стоїть на шляху ордерів і
захисту: її збій торгівлю не зупиняє. Не залежить від Telegram.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Final, Protocol

from app.core.clock import monotonic_ms, now_ms
from app.core.healthchecks import HeartbeatError
from app.core.logging import get_logger

HEARTBEAT_INTERVAL_MS: Final = 60_000
# Серія пропущених чи невдалих ping-ів, довша за це, — CRITICAL раз на серію. Коротші (старт, перезапуск задачі) —
# лише warning.
HEARTBEAT_ESCALATION_MS: Final = 300_000
# Скільки при зупинці процесу чекати закриття HTTP-сесії.
HEARTBEAT_CLOSE_TIMEOUT_S: Final = 0.5
# Причини, через які ping не йде, але CRITICAL не потрібен: у БД цього комп'ютера немає жодного акаунта, тож нема чого
# торгувати й захищати (рішення власника 2026-12-12). Акаунти є, але жоден не цього `HOST_ID` (`no_own_accounts`), чи
# свій акаунт не зібраний — звичайні причини, що ескалюють (T5.16). Лише коли це єдина причина; тиша при цьому
# рахується далі (fail-closed): наступна причина, якщо тиша вже довша за `HEARTBEAT_ESCALATION_MS`, ескалює одразу.
# Знімок акаунтів торговий процес робить при збиранні, тож у живому процесі після `no_accounts` це насамперед
# `liveness_check_failed:*` (виняток проби).
QUIET_PROBLEMS: Final = frozenset({"no_accounts"})

_log = get_logger("app.heartbeat")


class Pinger(Protocol):
    async def ping(self) -> None: ...

    async def aclose(self) -> None: ...


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


class _Silence:
    """Тиша від останнього доставленого ping: warning, коли змінюється причина, і CRITICAL раз, коли тиша триває
    `HEARTBEAT_ESCALATION_MS` (подія — за причиною, чинною на цей момент). `escalate=False` — тиша рахується, але
    CRITICAL не піднімається (`QUIET_PROBLEMS`)."""

    def __init__(self) -> None:
        self._since_mono: int | None = None
        self._logged: tuple[str, object] | None = None
        self.escalated = False

    def missed(
        self, event: str, critical_event: str, hint: str, field: str, value: object, *, escalate: bool = True
    ) -> None:
        now = monotonic_ms()
        if self._since_mono is None:
            self._since_mono = now
        if self._logged != (event, value):
            self._logged = (event, value)
            _log.warning(event, **{field: value})
        if escalate and not self.escalated and now - self._since_mono >= HEARTBEAT_ESCALATION_MS:
            self.escalated = True
            _log.critical(critical_event, hint=hint, **{field: value})

    def reset(self) -> None:
        self._since_mono = None
        self._logged = None
        self.escalated = False


class Heartbeat:
    """`probe` — причини, чому торговий цикл не живий (порожньо — живий)."""

    def __init__(
        self,
        client: Pinger,
        probe: Callable[[], Sequence[str]],
        *,
        sleep: Callable[[int], Awaitable[None]] = _sleep_ms,
    ) -> None:
        self._client = client
        self._probe = probe
        self._sleep = sleep
        self._started = False
        self._silence = _Silence()
        self._last_delivered_at_ms: int | None = None

    @property
    def last_delivered_at_ms(self) -> int | None:
        """UTC ms of the last ping the external service accepted. Unchanged when a ping is skipped or fails."""
        return self._last_delivered_at_ms

    async def run(self) -> None:
        """Ping одразу й далі кожні `HEARTBEAT_INTERVAL_MS`, до скасування."""
        try:
            while True:
                await self.step()
                await self._sleep(HEARTBEAT_INTERVAL_MS)
        finally:
            await self._close()

    async def step(self) -> None:
        try:
            problems = list(self._probe())
        except Exception as exc:  # noqa: BLE001 — не можемо перевірити живість = не живий (fail-closed)
            problems = [f"liveness_check_failed:{type(exc).__name__}"]
        if problems:
            self._silence.missed(
                "heartbeat_withheld",
                "heartbeat_not_sent",
                "heartbeat не надсилається понад 5 хв, бо торговий цикл не живий: зовнішній сервіс підніме тривогу",
                "problems",
                problems,
                escalate=not set(problems) <= QUIET_PROBLEMS,
            )
            return
        try:
            await self._client.ping()
        except HeartbeatError as exc:
            self._silence.missed(
                "heartbeat_send_failed",
                "heartbeat_unreachable",
                "heartbeat не доходить понад 5 хв: перевірте HEARTBEAT_URL і мережу — dead-man's switch не працює",
                "error",
                str(exc),
            )
            return
        if self._silence.escalated:
            _log.info("heartbeat_restored")
        elif not self._started:
            _log.info("heartbeat_started")
        self._started = True
        self._silence.reset()
        self._last_delivered_at_ms = now_ms()

    async def _close(self) -> None:
        try:
            async with asyncio.timeout(HEARTBEAT_CLOSE_TIMEOUT_S):
                await self._client.aclose()
        except Exception as exc:  # noqa: BLE001 — зупинка процесу не залежить від зовнішнього сервісу
            _log.warning("heartbeat_close_failed", error_type=type(exc).__name__)
