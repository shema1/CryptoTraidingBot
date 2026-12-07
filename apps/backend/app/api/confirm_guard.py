"""Захист `CONFIRM_TOKEN` від перебору (рев'ю T6.2, рішення `docs/decisions/0054-dangerous-action-confirmation.md`).

Bearer `API_TOKEN` пускає до API, але небезпечну дію Live підтверджує лише людина, що знає `CONFIRM_TOKEN`. Той, хто
має `API_TOKEN` (напр. шкідливий код на машині), міг би перебирати токен підтвердження без меж. Тому:

- `CONFIRM_MAX_FAILURES` невдалих токенів **поспіль** (будь-яких дій; фраза не рахується — це помилка набору людини,
  коли токен правильний) — підтвердження блокуються на `CONFIRM_LOCKOUT_MS` за монотонним годинником процесу;
- блокування вмикається один раз на серію: CRITICAL `api_confirmation_bruteforce_suspected` (Telegram з повторами,
  доки людина не підтвердить, каталог `app/notify/catalog.py`); поки воно діє, запит з заголовками підтвердження —
  429 `CONFIRMATION_LOCKED` з `Retry-After`, токен навіть не звіряється (і правильний теж: людина чекає);
- вдале підтвердження обнуляє лік, а кінець блокування дає ще одну серію з `CONFIRM_MAX_FAILURES` спроб.

Це fail-closed: блокуються лише дії, що потребують підтвердження (вони збільшують ризик); зупинка, захист і
Emergency Stop підтвердження не потребують і не блокуються ніколи.

Стан — лише в пам'яті процесу (об'єкт `ApiContext.confirm_guard`, не глобальна змінна): рестарт його обнуляє. Це
свідомо: рестарт процесу — дія людини, а не запиту з `API_TOKEN`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from app.core.clock import monotonic_ms

__all__ = ["CONFIRM_LOCKOUT_MS", "CONFIRM_MAX_FAILURES", "ConfirmationGuard", "GuardVerdict"]

CONFIRM_MAX_FAILURES: Final = 5
CONFIRM_LOCKOUT_MS: Final = 15 * 60_000


@dataclass(frozen=True, slots=True)
class GuardVerdict:
    """Наслідок невдалої спроби: `locked` — ця спроба ввімкнула блокування (до `locked_until_ms`)."""

    failures: int
    locked: bool
    locked_until_ms: int | None


class ConfirmationGuard:
    """Лік невдалих токенів підтвердження поспіль і блокування після `max_failures`. Без `await` усередині методів:
    в одному event loop перевірка й запис не перемежовуються з іншими запитами."""

    __slots__ = ("_failures", "_locked_until_ms", "lockout_ms", "max_failures")

    def __init__(self, *, max_failures: int = CONFIRM_MAX_FAILURES, lockout_ms: int = CONFIRM_LOCKOUT_MS) -> None:
        if type(max_failures) is not int or max_failures < 1:
            raise ValueError("max_failures має бути додатний int")
        if type(lockout_ms) is not int or lockout_ms < 1:
            raise ValueError("lockout_ms має бути додатний int (мс)")
        self.max_failures = max_failures
        self.lockout_ms = lockout_ms
        self._failures = 0
        self._locked_until_ms: int | None = None

    def locked_for_ms(self) -> int | None:
        """Скільки мс ще діє блокування; `None` — не діє (минуле блокування знімається тут же, лік — з нуля)."""
        if self._locked_until_ms is None:
            return None
        left = self._locked_until_ms - monotonic_ms()
        if left > 0:
            return left
        self._locked_until_ms = None
        self._failures = 0
        return None

    def record_failure(self) -> GuardVerdict:
        """Невдалий токен. `max_failures`-та поспіль вмикає блокування на `lockout_ms`."""
        self._failures += 1
        if self._failures >= self.max_failures and self._locked_until_ms is None:
            self._locked_until_ms = monotonic_ms() + self.lockout_ms
            return GuardVerdict(self._failures, True, self._locked_until_ms)
        return GuardVerdict(self._failures, False, self._locked_until_ms)

    def record_success(self) -> None:
        """Токен збігся: серію невдач обірвано."""
        self._failures = 0
