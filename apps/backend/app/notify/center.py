"""Центр сповіщень (ТЗ §12, T5.6): що, коли й скільки разів надсилати в Telegram.

- `publish()` — синхронний і миттєвий: лише записує намір у пам'яті. Торговий код ніколи не чекає Telegram.
  Викликати з потоку циклу подій.
- CRITICAL за одним `key` — одне сповіщення, яке повторюється кожні `repeat_s`, доки не `resolve(key)` (стан минув) і
  не `acknowledge()` (людина). Недоставлене не відкидається ніколи.
- INFO / WARNING — одне повідомлення; той самий `key` протягом `repeat_s` приглушується. Черга обмежена, найстаріші
  відкидаються (лічильник — у наступному повідомленні), прострочені (`NONCRITICAL_TTL_MS`) теж.
- Підтвердження зупиняє лише повтори: центр нічого не робить із торгівлею чи захистом.

Стан — у пам'яті процесу (рішення власника, T5.6): після рестарту стан, що триває, сповіщається знову.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import uuid
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, Protocol

from app.core.clock import monotonic_ms
from app.core.logging import get_logger
from app.core.telegram import Button, TelegramRejected, TelegramRetryAfter, truncate_text

# Пауза між повідомленнями: Telegram обмежує один чат приблизно 1 повідомленням за секунду.
SEND_INTERVAL_MS: Final = 1000
# Backoff після збою доставки: 1, 2, 4 … 60 с, плюс до 20 % jitter.
BACKOFF_BASE_MS: Final = 1000
BACKOFF_MAX_MS: Final = 60_000
BACKOFF_JITTER: Final = 0.2
# CRITICAL, який Telegram відхилив (4xx), — повтор не раніше ніж за стільки; інші повідомлення не чекають.
REJECTED_RETRY_MS: Final = 60_000
# Черга INFO / WARNING і вік, після якого недоставлене вже не новина.
MAX_PENDING_NOTICES: Final = 100
NONCRITICAL_TTL_MS: Final = 3_600_000
# Підтверджене сповіщення забувається, коли подія мовчить стільки інтервалів повтору: наступна поява — новий випадок.
QUIET_INTERVALS: Final = 2
# Місце під рядки «Повтор №», «Подій», «Відкинуто» поза обрізанням основного тексту.
_BODY_LIMIT: Final = 3800
_HIDDEN_TEXT: Final = "(текст приховано: збій маскування, деталі в логах)"
# `callback_data` кнопки «Підтвердити»: префікс і `alert_id` (обробляє `commands.py`).
ACK_PREFIX: Final = "ack:"
_ACK_LABEL: Final = "Підтвердити"

_log = get_logger()


class Severity(StrEnum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


_PREFIX: Final = {Severity.INFO: "ℹ️ INFO", Severity.WARNING: "🟠 WARNING", Severity.CRITICAL: "🔴 CRITICAL"}


@dataclass(frozen=True, slots=True)
class Alert:
    """`key` — тотожність події (напр. `submission_unknown_escalated:<order_id>`): за нею дедуплікація і `resolve`."""

    severity: Severity
    key: str
    text: str

    def __post_init__(self) -> None:
        if not self.key:
            raise ValueError("Alert.key не може бути порожнім")
        if not self.text:
            raise ValueError("Alert.text не може бути порожнім")


@dataclass(frozen=True, slots=True)
class ActiveAlert:
    """CRITICAL, що ще не минув (для UI і кнопки «Підтвердити»)."""

    alert_id: str
    key: str
    text: str
    acknowledged: bool
    deliveries: int
    occurrences: int


class AlertSender(Protocol):
    async def send_message(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> int: ...


@dataclass(slots=True, eq=False)
class _Critical:
    alert_id: str
    key: str
    text: str
    due_mono: int
    last_seen_mono: int
    occurrences: int = 1
    deliveries: int = 0
    acknowledged: bool = False
    resolved: bool = False  # стан минув до першої доставки: доставити раз і забути


@dataclass(slots=True, eq=False)
class _Notice:
    severity: Severity
    text: str
    queued_mono: int


class AlertCenter:
    def __init__(
        self,
        sender: AlertSender,
        *,
        repeat_s: int,
        scrub: Callable[[str], str] = str,
        origin: str = "",
        max_pending: int = MAX_PENDING_NOTICES,
        send_interval_ms: int = SEND_INTERVAL_MS,
        jitter: Callable[[], float] = random.random,
    ) -> None:
        if repeat_s <= 0:
            raise ValueError("repeat_s має бути додатним")
        self._sender = sender
        self._repeat_ms = repeat_s * 1000
        self._scrub = scrub
        self._head = {severity: f"{prefix} — 💻 {origin}" if origin else prefix for severity, prefix in _PREFIX.items()}
        self._max_pending = max_pending
        self._send_interval_ms = send_interval_ms
        self._jitter = jitter
        self._critical: dict[str, _Critical] = {}
        self._queue: deque[_Notice] = deque()
        self._recent: dict[str, int] = {}  # key INFO / WARNING → коли поставлено в чергу
        self._blocked_until_mono = 0
        self._failures = 0
        self._dropped = 0
        self._dropped_unreported = 0
        self._wake = asyncio.Event()

    # ------------------------------------------------------------------ вхід

    def publish(self, alert: Alert) -> str | None:
        """Прийняти подію. Для CRITICAL повертає id сповіщення (для `acknowledge`), інакше `None`."""
        now = monotonic_ms()
        self._forget_stale(now)
        if alert.severity is Severity.CRITICAL:
            entry = self._critical.get(alert.key)
            if entry is None:
                entry = _Critical(uuid.uuid4().hex[:16], alert.key, alert.text, due_mono=now, last_seen_mono=now)
                self._critical[alert.key] = entry
            else:
                entry.text = alert.text
                entry.occurrences += 1
                entry.last_seen_mono = now
                entry.resolved = False
            self._wake.set()
            return entry.alert_id
        if alert.key in self._recent:
            return None
        self._recent[alert.key] = now
        if len(self._queue) >= self._max_pending:
            self._queue.popleft()
            self._drop("queue_full")
        self._queue.append(_Notice(alert.severity, alert.text, queued_mono=now))
        self._wake.set()
        return None

    def resolve(self, key: str) -> None:
        """Стан минув: повтори припиняються, наступна подія з цим `key` — нове сповіщення."""
        self._recent.pop(key, None)
        entry = self._critical.get(key)
        if entry is None:
            return
        if entry.deliveries == 0 and not entry.acknowledged:
            entry.resolved = True
        else:
            del self._critical[key]

    def acknowledge(self, alert_id: str) -> bool:
        """«Підтвердити»: зупинити повтори. `False` — такого сповіщення немає (минуло чи було до рестарту)."""
        for key, entry in self._critical.items():
            if entry.alert_id == alert_id:
                entry.acknowledged = True
                if entry.resolved:
                    del self._critical[key]
                return True
        return False

    def active_critical(self) -> tuple[ActiveAlert, ...]:
        """CRITICAL, що ще тривають. Підтверджений запис, який мовчить довше за `QUIET_INTERVALS` повторів, не
        повертається, навіть якщо його ще не прибрано: прибирає `publish` чи `step`, а після підтвердження черга порожня
        і їх може довго не бути (T6.17)."""
        now = monotonic_ms()
        return tuple(
            ActiveAlert(e.alert_id, e.key, self._safe_text(e.text), e.acknowledged, e.deliveries, e.occurrences)
            for e in self._critical.values()
            if not self._stale(e, now)
        )

    @property
    def dropped(self) -> int:
        """Скільки INFO / WARNING відкинуто з початку процесу."""
        return self._dropped

    @property
    def failing(self) -> bool:
        """Остання спроба доставки не вдалася (і ще не було успішної)."""
        return self._failures > 0

    # ------------------------------------------------------------------ доставка

    async def run(self) -> None:
        """Надсилати, доки не скасують. Збій доставки не завершує цикл."""
        while True:
            self._wake.clear()
            try:
                delay_ms = await self.step()
            except Exception as exc:  # noqa: BLE001 — задача сповіщень не повинна тихо вмерти
                _log.error("telegram_loop_failed", error_type=type(exc).__name__)
                delay_ms = BACKOFF_MAX_MS
            if delay_ms == 0:
                await asyncio.sleep(0)
                continue
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(None if delay_ms is None else delay_ms / 1000):
                    await self._wake.wait()

    async def step(self) -> int | None:
        """Надіслати не більше одного повідомлення. Повертає, за скільки мс є наступна робота (`None` — немає)."""
        now = monotonic_ms()
        self._forget_stale(now)
        while self._queue and now - self._queue[0].queued_mono >= NONCRITICAL_TTL_MS:
            self._queue.popleft()
            self._drop("expired")
        if now >= self._blocked_until_mono:
            due = [e for e in self._critical.values() if not e.acknowledged and e.due_mono <= now]
            if due:
                # Ще жодного разу не доставлене — раніше за повтори: нова тривога не стоїть за старими.
                await self._deliver_critical(min(due, key=lambda e: (e.deliveries > 0, e.due_mono)))
            elif self._queue:
                await self._deliver_notice(self._queue[0])
        return self._next_delay(monotonic_ms())

    async def _deliver_critical(self, entry: _Critical) -> None:
        footer = []
        if entry.deliveries:
            footer.append(f"Повтор №{entry.deliveries}")
        if entry.occurrences > 1:
            footer.append(f"Подій: {entry.occurrences}")
        # Кнопка — лише там, де будуть повтори: стан, що вже минув (чи разовий факт), доставляється раз.
        buttons = () if entry.resolved else ((Button(_ACK_LABEL, f"{ACK_PREFIX}{entry.alert_id}"),),)
        try:
            await self._send(Severity.CRITICAL, entry.text, footer, buttons)
        except TelegramRejected as exc:
            now = monotonic_ms()
            entry.due_mono = now + REJECTED_RETRY_MS
            self._blocked_until_mono = now + self._send_interval_ms
            self._note_failure(exc)
        except Exception as exc:  # noqa: BLE001 — будь-який збій: CRITICAL лишається в черзі
            self._back_off(exc)
        else:
            entry.deliveries += 1
            entry.due_mono = monotonic_ms() + self._repeat_ms
            # Поки йшла відправка, стан міг минути (і той самий key — з'явитися знову окремим записом).
            if entry.resolved and self._critical.get(entry.key) is entry:
                del self._critical[entry.key]

    async def _deliver_notice(self, notice: _Notice) -> None:
        try:
            await self._send(notice.severity, notice.text, [])
        except TelegramRejected as exc:
            self._blocked_until_mono = monotonic_ms() + self._send_interval_ms
            self._note_failure(exc)
            self._remove_notice(notice)
            self._drop("rejected")
        except Exception as exc:  # noqa: BLE001 — повтор, доки не прострочиться
            self._back_off(exc)
        else:
            self._remove_notice(notice)

    async def _send(
        self, severity: Severity, text: str, footer: list[str], buttons: Sequence[Sequence[Button]] = ()
    ) -> None:
        reported = self._dropped_unreported
        lines = [self._head[severity], truncate_text(self._safe_text(text), _BODY_LIMIT), *footer]
        if reported:
            lines.append(f"Відкинуто INFO/WARNING: {reported}")
        await self._sender.send_message("\n".join(lines), buttons=buttons)
        self._dropped_unreported -= reported
        self._blocked_until_mono = monotonic_ms() + self._send_interval_ms
        if self._failures:
            _log.info("telegram_send_recovered", failures=self._failures)
            self._failures = 0

    def _safe_text(self, text: str) -> str:
        try:
            return self._scrub(text)
        except Exception as exc:  # noqa: BLE001 — не маскований текст не надсилається
            _log.error("telegram_scrub_failed", error_type=type(exc).__name__)
            return _HIDDEN_TEXT

    def _note_failure(self, exc: Exception) -> None:
        # Один рядок на серію збоїв; рівень не CRITICAL — інакше збій Telegram сам став би сповіщенням.
        if not self._failures:
            _log.error(
                "telegram_send_failed",
                error_type=type(exc).__name__,
                status=getattr(exc, "status", None),
                description=getattr(exc, "description", None),
            )
        self._failures += 1

    def _back_off(self, exc: Exception) -> None:
        self._note_failure(exc)
        if isinstance(exc, TelegramRetryAfter):
            delay = exc.retry_after_s * 1000
        else:
            delay = min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2 ** min(self._failures - 1, 16))
            delay += int(delay * BACKOFF_JITTER * self._jitter())
        self._blocked_until_mono = monotonic_ms() + delay

    def _next_delay(self, now: int) -> int | None:
        times = [e.due_mono for e in self._critical.values() if not e.acknowledged]
        if self._queue:
            times.append(now)
        if not times:
            return None
        return max(0, max(min(times), self._blocked_until_mono) - now)

    def _stale(self, entry: _Critical, now: int) -> bool:
        """Підтверджено, і нових подій із цим ключем немає `QUIET_INTERVALS` повторів."""
        return entry.acknowledged and now - entry.last_seen_mono >= QUIET_INTERVALS * self._repeat_ms

    def _forget_stale(self, now: int) -> None:
        for key in [k for k, e in self._critical.items() if self._stale(e, now)]:
            del self._critical[key]
        for key in [k for k, at in self._recent.items() if now - at >= self._repeat_ms]:
            del self._recent[key]

    def _remove_notice(self, notice: _Notice) -> None:
        # Поки йшла відправка, переповнення чи прострочення могли вже прибрати запис.
        with contextlib.suppress(ValueError):
            self._queue.remove(notice)

    def _drop(self, reason: str) -> None:
        if not self._dropped_unreported:
            _log.warning("telegram_alert_dropped", reason=reason)
        self._dropped += 1
        self._dropped_unreported += 1
