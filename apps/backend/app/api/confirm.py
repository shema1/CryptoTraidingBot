"""Підтвердження небезпечних дій людиною (ТЗ §14, T6.2, рішення `docs/decisions/0054-dangerous-action-confirmation.md`).

Bearer `API_TOKEN` доводить лише, що запит прийшов з UI. Небезпечна дія (запуск Live, зміна моделі Live-бота,
ручне зняття причини паузи Live-бота, послаблення ризику, вихід з Emergency Stop …) потребує ще й **людини**:
вона вводить у діалозі підтвердження

- `CONFIRM_TOKEN` (окремий секрет з `.env`, ≠ `API_TOKEN`; UI його не зберігає) — заголовок `X-Confirm-Token`;
- фразу дії, напр. `START LIVE BTC/USDT:USDT m-2026-01` — заголовок `X-Confirm-Phrase` (percent-кодування UTF-8,
  як `encodeURIComponent`: версія моделі — довільний текст, а значення заголовка — лише latin-1).

Підтвердження й дія — **один запит**. Обробник викликає `confirm_action()`: вона перевіряє токен (SHA-256 обох
значень і `hmac.compare_digest` — сталий час, незалежно від довжини) і фразу, пише `audit_log` з `confirmed = true`
**окремою закомміченою транзакцією** і повертає його `id`; доменна операція звіряє цей запис сама (дія, бот/акаунт,
ціль, свіжість, одноразовість — тригер БД або `bot_control`). Запис підтвердження, чия дія потім відмовила, лишається
невикористаним: інший запит його не отримає (id видає лише цей обробник).

Відповіді: немає заголовків — 403 `CONFIRMATION_REQUIRED` з `details = {action, phrase}` (UI показує фразу людині);
токен чи фраза не збіглися — 403 `CONFIRMATION_INVALID` (без підказки, що саме); `CONFIRM_TOKEN` не задано —
503 `CONFIRMATION_UNAVAILABLE`. Ці відповіді, як і будь-які інші, зберігає middleware ідемпотентності: підтверджений
повтор — це нова дія людини з **новим** `Idempotency-Key`.

Токен не потрапляє ні в лог, ні в `audit_log`, ні у відповідь: у журнал пишеться лише фраза, яку побачила людина.
"""

from __future__ import annotations

import hashlib
import hmac
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated, Any, Final
from urllib.parse import unquote

from fastapi import Header, Request
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.common import idempotency_key
from app.api.context import context
from app.api.errors import ApiError, ErrorCode
from app.core.config import CONFIRM_TOKEN_MAX_LEN
from app.core.logging import get_logger

_log = get_logger("app.api")

CONFIRM_TOKEN_HEADER: Final = "X-Confirm-Token"  # noqa: S105 — назва заголовка, не секрет
CONFIRM_PHRASE_HEADER: Final = "X-Confirm-Phrase"
# Межі значень заголовків: довше — 422 без значення у відповіді (`install_error_handlers`), а не підтвердження.
MAX_CONFIRM_TOKEN_LEN: Final = CONFIRM_TOKEN_MAX_LEN  # конфіг довшого токена не приймає
MAX_CONFIRM_PHRASE_LEN: Final = 1024


@dataclass(frozen=True, repr=False)
class Confirmation:
    """Те, що людина ввела в діалозі підтвердження. `repr` не показує токен."""

    token: str | None
    phrase: str | None

    def __repr__(self) -> str:
        return f"Confirmation(token={'***' if self.token else None}, phrase={self.phrase!r})"


def confirmation_headers(
    x_confirm_token: Annotated[
        str | None,
        Header(
            alias=CONFIRM_TOKEN_HEADER,
            max_length=MAX_CONFIRM_TOKEN_LEN,
            description="`CONFIRM_TOKEN` з `.env`, який людина вводить у діалозі підтвердження (лише для Live)",
        ),
    ] = None,
    x_confirm_phrase: Annotated[
        str | None,
        Header(
            alias=CONFIRM_PHRASE_HEADER,
            max_length=MAX_CONFIRM_PHRASE_LEN,
            description=(
                "Фраза дії з `details.phrase` відповіді 403 `CONFIRMATION_REQUIRED`, набрана людиною; "
                "percent-кодування UTF-8 (`encodeURIComponent`)"
            ),
        ),
    ] = None,
) -> Confirmation:
    """Залежність FastAPI: заголовки підтвердження. Перевіряє їх `confirm_action()`, а не ця функція."""
    return Confirmation(token=x_confirm_token, phrase=x_confirm_phrase)


# --- фрази дій (людина набирає їх дослівно; пробіли всередині нормалізуються) ---


def start_live_phrase(symbol: str, model_version: str) -> str:
    return f"START LIVE {symbol} {model_version}"


def swap_live_phrase(symbol: str, model_version: str) -> str:
    return f"SWAP LIVE {symbol} {model_version}"


def rollback_live_phrase(symbol: str, model_version: str) -> str:
    return f"ROLLBACK LIVE {symbol} {model_version}"


def resume_live_phrase(symbol: str, reason: str) -> str:
    return f"RESUME LIVE {symbol} {reason}"


def loosen_risk_phrase(account_name: str) -> str:
    """Послаблення лімітів будь-якого режиму: `LOOSEN RISK <назва акаунта>`."""
    return _normalized(f"LOOSEN RISK {account_name}")


def approve_model_phrase(model_version: str) -> str:
    """Затвердження моделі (`CANDIDATE → APPROVED`): `APPROVE MODEL <model_version>`."""
    return _normalized(f"APPROVE MODEL {model_version}")


def invalidate_trial_phrase(trial_id: int, reason: str) -> str:
    """Позначка спроби недійсною: `INVALIDATE TRIAL <id> <причина>`."""
    return _normalized(f"INVALIDATE TRIAL {trial_id} {reason}")


def release_emergency_phrase(account_name: str) -> str:
    """Вихід акаунта з Emergency Stop: `RELEASE EMERGENCY <назва акаунта>`."""
    return _normalized(f"RELEASE EMERGENCY {account_name}")


def release_emergency_all_phrase() -> str:
    """Вихід усіх акаунтів цього комп'ютера з Emergency Stop: `RELEASE EMERGENCY ALL`."""
    return "RELEASE EMERGENCY ALL"


def release_halt_phrase(account_name: str) -> str:
    """Вихід акаунта з `HALTED`: `RELEASE HALT <назва акаунта>`."""
    return _normalized(f"RELEASE HALT {account_name}")


def reset_anchors_phrase(account_name: str) -> str:
    """Перезакріплення якорів капіталу: `RESET ANCHORS <назва акаунта>`."""
    return _normalized(f"RESET ANCHORS {account_name}")


def manual_test_phrase(side: str, symbol: str) -> str:
    """Ручний тестовий вхід: `TEST LONG <символ>` або `TEST SHORT <символ>`."""
    if side not in ("LONG", "SHORT"):
        raise ValueError("side має бути LONG або SHORT")
    return _normalized(f"TEST {side} {symbol}")


def close_position_phrase(symbol: str) -> str:
    """Закриття позиції: `CLOSE <символ>`."""
    return _normalized(f"CLOSE {symbol}")


def _normalized(phrase: str) -> str:
    return " ".join(phrase.split())


def _digest(value: str) -> bytes:
    return hashlib.sha256(value.encode("utf-8", errors="surrogateescape")).digest()


def _decoded_phrase(raw: str) -> str | None:
    if len(raw) > MAX_CONFIRM_PHRASE_LEN:
        return None
    try:
        return _normalized(unquote(raw, encoding="utf-8", errors="strict"))
    except UnicodeDecodeError:
        return None


def _token_matches(given: str, expected: str) -> bool:
    if len(given) > MAX_CONFIRM_TOKEN_LEN:
        return False
    return hmac.compare_digest(_digest(given), _digest(expected))


async def confirm_action(
    request: Request,
    sessions: async_sessionmaker[AsyncSession],
    confirmation: Confirmation,
    *,
    action: str,
    phrase: str,
    account_id: uuid.UUID | None,
    bot_id: uuid.UUID | None = None,
    target: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> int:
    """Перевірити підтвердження людини і записати його в `audit_log` (`confirmed = true`, закомічено).

    Повертає `id` запису — його бере доменна операція (`confirm_audit_id`). Відмова — `ApiError` 403/503, нічого
    не записано. `phrase` — очікувана фраза цієї дії (`*_phrase()` вище). `account_id is None` — дія без акаунта
    (approve моделі, позначка спроби).
    """
    ctx = context(request)
    expected_phrase = _normalized(phrase)
    expected_token = ctx.settings.confirm_token
    log = _log.bind(
        action=action,
        account_id=None if account_id is None else str(account_id),
        bot_id=None if bot_id is None else str(bot_id),
    )
    if expected_token is None:
        log.warning("api_confirmation_unavailable")
        raise ApiError(
            503,
            ErrorCode.CONFIRMATION_UNAVAILABLE,
            "Підтвердження небезпечних дій вимкнене: задайте CONFIRM_TOKEN у .env і перезапустіть процес",
            details={"action": action},
        )
    details = {"action": action, "phrase": expected_phrase}
    if not confirmation.token or not confirmation.phrase:
        raise ApiError(
            403,
            ErrorCode.CONFIRMATION_REQUIRED,
            "Дія потребує підтвердження людини: токен підтвердження і фраза дії",
            details=details,
        )
    guard = ctx.confirm_guard
    locked_for_ms = guard.locked_for_ms()
    if locked_for_ms is not None:
        # Під блокуванням токен не звіряється зовсім (і правильний теж): перебір не просувається.
        log.warning("api_confirmation_locked", retry_after_ms=locked_for_ms)
        raise ApiError(
            429,
            ErrorCode.CONFIRMATION_LOCKED,
            "Підтвердження тимчасово заблоковані після кількох невдалих токенів поспіль",
            details={"action": action, "retry_after_ms": locked_for_ms},
            headers={"Retry-After": str(-(-locked_for_ms // 1000))},
        )
    # Обидві перевірки виконуються завжди: час відповіді не каже, яка з них не пройшла.
    token_matches = _token_matches(confirmation.token, expected_token.get_secret_value())
    phrase_matches = _decoded_phrase(confirmation.phrase) == expected_phrase
    if token_matches:
        guard.record_success()
    else:
        verdict = guard.record_failure()
        if verdict.locked:
            log.critical(
                "api_confirmation_bruteforce_suspected",
                failures=verdict.failures,
                lockout_ms=guard.lockout_ms,
                hint=(
                    "Кілька невдалих токенів підтвердження поспіль: підтвердження небезпечних дій заблоковано. "
                    "Якщо це не ви — API_TOKEN міг потрапити до чужого коду: змініть API_TOKEN і CONFIRM_TOKEN "
                    "і перезапустіть процес"
                ),
            )
    if not (token_matches and phrase_matches):
        # Назва поля — не `token_*`: процесор логера маскує ключі зі словом token (`SecretMasker`).
        mismatch = "both" if not (token_matches or phrase_matches) else ("phrase" if token_matches else "token")
        log.warning("api_confirmation_rejected", mismatch=mismatch)
        raise ApiError(
            403, ErrorCode.CONFIRMATION_INVALID, "Підтвердження не збіглося: токен чи фраза", details=details
        )
    async with sessions() as session, session.begin():
        audit_id = await ctx.audit.write(
            session,
            action=action,
            account_id=account_id,
            bot_id=bot_id,
            target=target,
            confirmed=True,
            idempotency_key=idempotency_key(request),
            request={**(payload or {}), "phrase": expected_phrase},
        )
    log.info("api_action_confirmed", audit_id=audit_id, target=target)
    return audit_id
