"""Підтвердження небезпечних дій людиною (`app/api/confirm.py`, T6.2, рішення 0054) — без БД.

Повний шлях із записом `audit_log` і доменною операцією — `tests/api/test_bots_confirm_db.py`.
"""

from __future__ import annotations

import uuid
from typing import Any, get_args
from urllib.parse import quote

import httpx
import pytest
from starlette.requests import Request
from structlog.testing import capture_logs

from app.api.app import CORS_HEADERS
from app.api.bots import ReleasableReason
from app.api.confirm import (
    CONFIRM_PHRASE_HEADER,
    CONFIRM_TOKEN_HEADER,
    MAX_CONFIRM_PHRASE_LEN,
    MAX_CONFIRM_TOKEN_LEN,
    Confirmation,
    _decoded_phrase,
    _token_matches,
    approve_model_phrase,
    confirm_action,
    invalidate_trial_phrase,
    loosen_risk_phrase,
    resume_live_phrase,
    rollback_live_phrase,
    start_live_phrase,
    swap_live_phrase,
)
from app.api.confirm_guard import CONFIRM_LOCKOUT_MS, CONFIRM_MAX_FAILURES, ConfirmationGuard
from app.api.context import context
from app.api.errors import ApiError, ErrorCode
from app.core.clock import FakeClock
from app.core.logging import SecretMasker
from app.trading.bot_status import MANUAL_RELEASE_REASONS
from tests.api.fakes import API_TOKEN, AUTH, BASE_URL, CONFIRM_TOKEN, make_app, make_settings

SYMBOL = "BTC/USDT:USDT"
PHRASE = start_live_phrase(SYMBOL, "m-2026-01")


class _NoSessions:
    """Сесії, яких не можна торкатися: відмова підтвердження нічого не пише."""

    def __call__(self) -> Any:
        raise AssertionError("відмова підтвердження не має відкривати сесію БД")


def _request(**settings: Any) -> Request:
    app = make_app(settings=make_settings(**settings))
    return Request({"type": "http", "app": app, "headers": [], "state": {}})


async def _confirm(request: Request, confirmation: Confirmation) -> int:
    return await confirm_action(
        request,
        _NoSessions(),  # type: ignore[arg-type]
        confirmation,
        action="bot.start.live",
        phrase=PHRASE,
        account_id=uuid.uuid4(),
        bot_id=uuid.uuid4(),
        target="m-2026-01",
    )


def test_phrases_name_the_action_symbol_and_target() -> None:
    assert PHRASE == "START LIVE BTC/USDT:USDT m-2026-01"
    assert swap_live_phrase(SYMBOL, "m-2") == "SWAP LIVE BTC/USDT:USDT m-2"
    assert rollback_live_phrase(SYMBOL, "m-1") == "ROLLBACK LIVE BTC/USDT:USDT m-1"
    assert resume_live_phrase(SYMBOL, "DRIFT") == "RESUME LIVE BTC/USDT:USDT DRIFT"
    assert loosen_risk_phrase("  main   live ") == "LOOSEN RISK main live"
    assert approve_model_phrase("m-2026-01") == "APPROVE MODEL m-2026-01"
    assert invalidate_trial_phrase(7, " витік   у фічах ") == "INVALIDATE TRIAL 7 витік у фічах"


@pytest.mark.parametrize(
    "raw",
    [PHRASE, quote(PHRASE, safe=""), f"  START  LIVE {SYMBOL}\tm-2026-01 ", quote(f" {PHRASE}  ", safe="")],
    ids=["raw", "percent", "spaces", "percent-spaces"],
)
def test_phrase_is_percent_decoded_and_whitespace_normalized(raw: str) -> None:
    assert _decoded_phrase(raw) == PHRASE


def test_phrase_with_non_ascii_model_version_travels_percent_encoded() -> None:
    phrase = start_live_phrase(SYMBOL, "модель-1")
    assert _decoded_phrase(quote(phrase, safe="")) == phrase


@pytest.mark.parametrize("raw", ["%ff%fe", "x" * (MAX_CONFIRM_PHRASE_LEN + 1)], ids=["not-utf8", "too-long"])
def test_bad_phrase_never_matches(raw: str) -> None:
    assert _decoded_phrase(raw) is None


def test_phrase_is_case_sensitive() -> None:
    assert _decoded_phrase(PHRASE.lower()) != PHRASE


def test_token_comparison() -> None:
    assert _token_matches(CONFIRM_TOKEN, CONFIRM_TOKEN)
    assert not _token_matches(CONFIRM_TOKEN[:-1], CONFIRM_TOKEN)
    assert not _token_matches(CONFIRM_TOKEN + "x", CONFIRM_TOKEN)
    assert not _token_matches(API_TOKEN, CONFIRM_TOKEN)
    assert not _token_matches("x" * (MAX_CONFIRM_TOKEN_LEN + 1), "x" * (MAX_CONFIRM_TOKEN_LEN + 1))


def test_confirmation_repr_hides_the_token() -> None:
    text = repr(Confirmation(token=CONFIRM_TOKEN, phrase=PHRASE))
    assert CONFIRM_TOKEN not in text
    assert PHRASE in text


def test_confirmation_headers_pass_cors() -> None:
    assert CONFIRM_TOKEN_HEADER in CORS_HEADERS
    assert CONFIRM_PHRASE_HEADER in CORS_HEADERS


def test_releasable_reasons_match_the_domain() -> None:
    assert set(get_args(ReleasableReason)) == MANUAL_RELEASE_REASONS


@pytest.mark.asyncio
async def test_without_confirm_token_configured_dangerous_actions_are_503() -> None:
    with pytest.raises(ApiError) as exc:
        await _confirm(_request(confirm_token=None), Confirmation(token=CONFIRM_TOKEN, phrase=PHRASE))
    assert (exc.value.status, exc.value.code) == (503, ErrorCode.CONFIRMATION_UNAVAILABLE)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("token", "phrase"),
    [(None, None), (CONFIRM_TOKEN, None), (None, PHRASE), ("", PHRASE), (CONFIRM_TOKEN, "")],
    ids=["none", "no-phrase", "no-token", "empty-token", "empty-phrase"],
)
async def test_missing_confirmation_is_403_with_the_phrase_to_type(token: str | None, phrase: str | None) -> None:
    with pytest.raises(ApiError) as exc:
        await _confirm(_request(), Confirmation(token=token, phrase=phrase))
    assert (exc.value.status, exc.value.code) == (403, ErrorCode.CONFIRMATION_REQUIRED)
    assert exc.value.details == {"action": "bot.start.live", "phrase": PHRASE}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("token", "phrase", "mismatch"),
    [
        (API_TOKEN, PHRASE, "token"),
        (CONFIRM_TOKEN + "x", PHRASE, "token"),
        (CONFIRM_TOKEN, start_live_phrase(SYMBOL, "m-other"), "phrase"),
        (CONFIRM_TOKEN, PHRASE.lower(), "phrase"),
        ("wrong", "wrong", "both"),
    ],
    ids=["api-token", "longer-token", "other-model", "lowercase", "both"],
)
async def test_wrong_confirmation_is_403_and_logged_without_the_token(token: str, phrase: str, mismatch: str) -> None:
    with capture_logs() as logs, pytest.raises(ApiError) as exc:
        await _confirm(_request(), Confirmation(token=token, phrase=phrase))
    assert (exc.value.status, exc.value.code) == (403, ErrorCode.CONFIRMATION_INVALID)
    assert exc.value.details == {"action": "bot.start.live", "phrase": PHRASE}
    rejected = [log for log in logs if log["event"] == "api_confirmation_rejected"]
    assert [log["mismatch"] for log in rejected] == [mismatch]
    assert CONFIRM_TOKEN not in repr(logs)
    assert token not in repr(logs)


@pytest.mark.parametrize("event", ["api_confirmation_rejected", "api_confirmation_bruteforce_suspected"])
def test_confirmation_log_fields_survive_the_real_secret_masker(event: str) -> None:
    """Рев'ю T6.2: поле `token_ok` маскувалося процесором логера (ключ зі словом token) — у справжньому лозі було б
    `***`. Поля подій підтвердження проходять маскування без змін, а токенів у них немає."""
    masker = SecretMasker([CONFIRM_TOKEN, API_TOKEN])
    cases: dict[str, dict[str, Any]] = {
        "api_confirmation_rejected": {"mismatch": "token"},
        "api_confirmation_bruteforce_suspected": {"failures": 5, "lockout_ms": CONFIRM_LOCKOUT_MS},
    }
    fields = cases[event]
    entry = {"event": event, "action": "bot.start.live", **fields}
    assert masker(None, "warning", dict(entry)) == entry


# --- перебір токена (`app/api/confirm_guard.py`) ---


def _guarded_request(**guard: int) -> Request:
    app = make_app(settings=make_settings(), confirm_guard=ConfirmationGuard(**guard))
    return Request({"type": "http", "app": app, "headers": [], "state": {}})


async def _fail(request: Request, *, token: str = API_TOKEN, phrase: str = PHRASE) -> ApiError:
    with pytest.raises(ApiError) as exc:
        await _confirm(request, Confirmation(token=token, phrase=phrase))
    return exc.value


@pytest.mark.asyncio
async def test_repeated_wrong_tokens_lock_confirmations_and_alert_once(fake_clock: FakeClock) -> None:
    request = _guarded_request(max_failures=3, lockout_ms=60_000)
    with capture_logs() as logs:
        for _ in range(3):
            assert (await _fail(request)).code is ErrorCode.CONFIRMATION_INVALID
        locked = await _fail(request, token=CONFIRM_TOKEN)  # під блокуванням і правильний токен не звіряється
        again = await _fail(request)
    assert (locked.status, locked.code) == (429, ErrorCode.CONFIRMATION_LOCKED)
    assert locked.details == {"action": "bot.start.live", "retry_after_ms": 60_000}
    assert locked.headers == {"Retry-After": "60"}
    assert again.code is ErrorCode.CONFIRMATION_LOCKED
    critical = [log for log in logs if log["log_level"] == "critical"]
    assert [log["event"] for log in critical] == ["api_confirmation_bruteforce_suspected"]
    assert (critical[0]["failures"], critical[0]["lockout_ms"]) == (3, 60_000)
    assert [log["event"] for log in logs].count("api_confirmation_locked") == 2
    assert CONFIRM_TOKEN not in repr(logs)


@pytest.mark.asyncio
async def test_lockout_expires_and_gives_a_new_series(fake_clock: FakeClock) -> None:
    request = _guarded_request(max_failures=2, lockout_ms=60_000)
    for _ in range(2):
        await _fail(request)
    fake_clock.advance(59_999)
    assert (await _fail(request, token=CONFIRM_TOKEN)).code is ErrorCode.CONFIRMATION_LOCKED
    fake_clock.advance(1)
    # Блокування минуло: правильний токен знову звіряється (тут — і фраза не та, тож 403, але не 429).
    assert (await _fail(request, token=CONFIRM_TOKEN, phrase="WRONG")).code is ErrorCode.CONFIRMATION_INVALID
    assert (await _fail(request)).code is ErrorCode.CONFIRMATION_INVALID
    assert (await _fail(request)).code is ErrorCode.CONFIRMATION_INVALID
    assert (await _fail(request, token=CONFIRM_TOKEN)).code is ErrorCode.CONFIRMATION_LOCKED


@pytest.mark.asyncio
async def test_right_token_breaks_the_series_and_wrong_phrase_does_not_count() -> None:
    """Невдала фраза з правильним токеном — помилка набору людини, а не перебір: лік не росте, а обривається."""
    request = _guarded_request(max_failures=2, lockout_ms=60_000)
    for _ in range(5):
        await _fail(request)  # 1 невдалий токен …
        await _fail(request, token=CONFIRM_TOKEN, phrase="WRONG")  # … і правильний обриває серію
    assert context(request).confirm_guard.locked_for_ms() is None


@pytest.mark.asyncio
async def test_missing_headers_are_not_failures() -> None:
    request = _guarded_request(max_failures=1, lockout_ms=60_000)
    for _ in range(3):
        assert (await _fail(request, token="", phrase="")).code is ErrorCode.CONFIRMATION_REQUIRED
    assert context(request).confirm_guard.locked_for_ms() is None


def test_guard_rejects_nonsense_limits() -> None:
    for kw in ({"max_failures": 0}, {"lockout_ms": 0}, {"max_failures": True}):
        with pytest.raises(ValueError, match="має бути"):
            ConfirmationGuard(**kw)


def test_default_guard_limits() -> None:
    assert (CONFIRM_MAX_FAILURES, CONFIRM_LOCKOUT_MS) == (5, 15 * 60_000)


@pytest.mark.asyncio
async def test_oversized_confirmation_header_is_422_without_echo() -> None:
    long_token = CONFIRM_TOKEN * (MAX_CONFIRM_TOKEN_LEN // len(CONFIRM_TOKEN) + 1)
    app = make_app()
    headers = {
        **AUTH,
        "Idempotency-Key": f"oversized-{uuid.uuid4()}",
        CONFIRM_TOKEN_HEADER: long_token,
        CONFIRM_PHRASE_HEADER: PHRASE,
    }
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL) as client:
        response = await client.post(f"/bots/{uuid.uuid4()}/start", headers=headers)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"
    assert CONFIRM_TOKEN not in response.text
