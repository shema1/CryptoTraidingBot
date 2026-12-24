"""Ручне підтвердження ключа, який біржа не дала перевірити: `python -m app.keys confirm` (ТЗ §14, рішення 0032, T3.6).

Коли `GET /v5/user/query-api` не дозволяє вирішити, чи є в ключа право виводу (`UNVERIFIABLE`: невідомий дозвіл,
незрозуміла відповідь, ендпоінт недоступний), боти акаунта не стартують (`UNVERIFIABLE_NOT_CONFIRMED`). Людина
перевіряє ключ у кабінеті Bybit і підтверджує це тут:

    uv run python -m app.keys confirm --account <назва акаунта> --reason "<що саме перевірено>"

Підтвердження — запис `audit_log` (`keys.unverifiable_confirmed`, `actor = cli`, `confirmed = true`,
`target` = `confirmation_target`: відбиток ключа + відбиток причини й непорожніх дозволів, які бачила людина). Воно
стосується **лише цього ключа й цього набору дозволів**: новий ключ, новий дозвіл чи інша причина потребують нового
підтвердження. Якщо біржа не повернула переліку дозволів, підтвердження одноразове — лише для цієї перевірки (до
перезапуску). Підтвердження не знімає жодного іншого результату (`WITHDRAW_ENABLED`, `TRADE_PERMISSION_MISSING`,
`READ_ONLY`, `KEY_INVALID` …), не відкликається (замінити ключ) і діє одразу — `account_trading_block` читає
`audit_log` при кожному допуску.

Відмова (жодного запису) — якщо: немає TTY; немає `HOST_ID`; акаунт чужого комп'ютера; останній результат не
`UNVERIFIABLE`; ключ у `.env` не той, що перевірявся; людина не ввела назву акаунта за `CONFIRM_TIMEOUT_S`; стан
акаунта змінився, поки людина відповідала (рядок перечитується під `FOR UPDATE` в одній транзакції із записом).
Процесу торгівлі й мережі не потребує — лише БД. Ключ, секрет і відбиток у лог не пишуться.

Коди виходу — `EXIT_*` нижче (1 — необроблений виняток, 2 — помилка аргументів argparse).
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final, TextIO

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.audit import AuditWriter
from app.core.config import Settings
from app.core.db import create_engine, session_factory
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.core.tty import interactive_terminal, read_stdin_line
from app.exchange.accounts import (
    UNVERIFIABLE_CONFIRM_ACTION,
    UNVERIFIABLE_CONFIRM_ACTOR,
    confirmation_target,
    current_key_fingerprint,
    unverifiable_confirmed,
)
from app.exchange.key_check import KeyCheckResult
from app.exchange.models import ExchangeAccount

EXIT_OK: Final = 0  # підтверджено (або вже було підтверджено для цього ключа)
EXIT_UNCAUGHT: Final = 1  # необроблений виняток (маскований лог `uncaught_exception`)
EXIT_CONFIG_INVALID: Final = 15  # `Settings` не читаються або немає `HOST_ID` чи `POSTGRES_APP_PASSWORD`
EXIT_REFUSED: Final = 20  # стан акаунта не дозволяє підтвердження (див. `ConfirmOutcome`)
EXIT_NOT_CONFIRMED: Final = 21  # людина не ввела назву акаунта (інша відповідь, EOF, тайм-аут)
EXIT_NO_TTY: Final = 22  # не інтерактивний термінал: підтверджує лише людина

COMMAND_CONFIRM: Final = "confirm"
CLI_ACTOR: Final = UNVERIFIABLE_CONFIRM_ACTOR
# Скільки чекати відповіді людини; мовчання = відмова.
CONFIRM_TIMEOUT_S: Final = 120.0
# Причина — що саме людина перевірила (не порожня відписка).
REASON_MIN_LEN: Final = 10
REASON_MAX_LEN: Final = 500

_log = get_logger("app.keys")


class ConfirmOutcome(StrEnum):
    CONFIRMED = "CONFIRMED"
    ALREADY_CONFIRMED = "ALREADY_CONFIRMED"
    ACCOUNT_NOT_FOUND = "ACCOUNT_NOT_FOUND"
    FOREIGN_HOST = "FOREIGN_HOST"  # `allowed_host_id` ≠ `HOST_ID`: підтверджують на комп'ютері, що торгує акаунтом
    NOT_UNVERIFIABLE = "NOT_UNVERIFIABLE"  # останній результат не `UNVERIFIABLE` (або перевірки ще не було)
    NO_FINGERPRINT = "NO_FINGERPRINT"  # у результаті немає відбитка ключа
    KEY_CHANGED = "KEY_CHANGED"  # ключ у `.env` інший (або відсутній), ніж той, що перевірявся
    NOT_CONFIRMED = "NOT_CONFIRMED"  # людина не підтвердила
    CHANGED_DURING_CONFIRM = "CHANGED_DURING_CONFIRM"  # поки людина відповідала, з'явився новий результат


_EXIT_CODES: Final = {
    ConfirmOutcome.CONFIRMED: EXIT_OK,
    ConfirmOutcome.ALREADY_CONFIRMED: EXIT_OK,
    ConfirmOutcome.NOT_CONFIRMED: EXIT_NOT_CONFIRMED,
}

_MESSAGES: Final = {
    ConfirmOutcome.CONFIRMED: "Підтверджено: боти акаунта можуть стартувати з цим ключем (запис в audit_log).",
    ConfirmOutcome.ALREADY_CONFIRMED: "Цей ключ уже підтверджено раніше — новий запис не потрібен.",
    ConfirmOutcome.ACCOUNT_NOT_FOUND: "Акаунта з такою назвою немає в exchange_accounts.",
    ConfirmOutcome.FOREIGN_HOST: "Акаунт дозволений іншому комп'ютеру (allowed_host_id ≠ HOST_ID): підтверджуйте там.",
    ConfirmOutcome.NOT_UNVERIFIABLE: (
        "Останній результат перевірки ключа не UNVERIFIABLE: підтверджувати нічого (див. GET /system/keys). "
        "Інші результати (WITHDRAW_ENABLED, READ_ONLY, KEY_INVALID…) знімає лише інший ключ і перезапуск. "
        "TRADE_PERMISSION_MISSING: додайте ключу «Контракт: Ордери» і «Позиції» в кабінеті й перезапустіть бекенд."
    ),
    ConfirmOutcome.NO_FINGERPRINT: "У результаті перевірки немає відбитка ключа: перезапустіть бекенд і повторіть.",
    ConfirmOutcome.KEY_CHANGED: (
        "Ключ у .env не той, що перевірявся (або його немає): перезапустіть бекенд, щоб перевірити поточний ключ."
    ),
    ConfirmOutcome.NOT_CONFIRMED: "Не підтверджено: запис не створено.",
    ConfirmOutcome.CHANGED_DURING_CONFIRM: "Поки ви відповідали, ключ перевірено заново: запустіть команду ще раз.",
}


@dataclass(frozen=True, slots=True)
class ConfirmPrompt:
    """Що бачить людина перед підтвердженням (без ключа)."""

    account_name: str
    mode: str
    host_id: str
    checked_at_ms: int
    reason: str
    # Лише непорожні категорії дозволів з відповіді біржі.
    permissions: dict[str, list[str]]
    # Біржа не повернула переліку дозволів: підтвердження діє лише для цієї перевірки (до перезапуску, рішення 0032).
    one_time: bool
    # Назва ключа, яку власник задав у кабінеті Bybit (поле `note` відповіді), — щоб упізнати ключ.
    key_note: str | None
    fingerprint: str
    # `audit_log.target` підтвердження: відбиток ключа + того, що показано людині (`confirmation_target`).
    target: str


Ask = Callable[[ConfirmPrompt], Awaitable[bool]]


async def confirm_unverifiable(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    account_name: str,
    reason: str,
    ask: Ask,
    audit: AuditWriter,
) -> ConfirmOutcome:
    """Перевірити передумови, спитати людину, записати підтвердження. Людину питають поза транзакцією.

    Підтвердження стосується саме того, що людина бачила: перед записом рядок перечитується під `FOR UPDATE`, і
    будь-яка зміна часу перевірки, результату, ключа чи набору дозволів — відмова (`CHANGED_DURING_CONFIRM`).
    """
    host_id = settings.host_id
    if host_id is None:
        raise ValueError("HOST_ID не задано")
    async with sessions() as session:
        account = await _account(session, account_name, lock=False)
        if account is None:
            return ConfirmOutcome.ACCOUNT_NOT_FOUND
        refusal, prompt = _precheck(account, settings, host_id)
        if refusal is not None or prompt is None:
            return refusal or ConfirmOutcome.NO_FINGERPRINT
        if await unverifiable_confirmed(session, account.id, account.key_check_details, account.key_check_at_ms):
            return ConfirmOutcome.ALREADY_CONFIRMED
    if not await ask(prompt):
        _log.warning("key_unverifiable_confirm_declined", account_id=str(account.id))
        return ConfirmOutcome.NOT_CONFIRMED
    async with sessions() as session, session.begin():
        fresh = await _account(session, account_name, lock=True)
        if fresh is None or fresh.id != account.id:
            return ConfirmOutcome.CHANGED_DURING_CONFIRM
        refusal, fresh_prompt = _precheck(fresh, settings, host_id)
        if refusal is not None or fresh_prompt != prompt:
            return ConfirmOutcome.CHANGED_DURING_CONFIRM
        audit_id = await audit.write(
            session,
            action=UNVERIFIABLE_CONFIRM_ACTION,
            actor=CLI_ACTOR,
            account_id=fresh.id,
            target=prompt.target,
            reason=reason,
            confirmed=True,
            request={"account": fresh.name, "mode": fresh.mode, "host_id": host_id},
            result={
                "key_check_at_ms": prompt.checked_at_ms,
                "check_reason": prompt.reason,
                "permissions": prompt.permissions,
            },
        )
    _log.warning("key_unverifiable_confirmed_by_human", account_id=str(account.id), audit_id=audit_id)
    return ConfirmOutcome.CONFIRMED


async def _account(session: AsyncSession, name: str, *, lock: bool) -> ExchangeAccount | None:
    query = select(ExchangeAccount).where(ExchangeAccount.name == name)
    if lock:
        query = query.with_for_update()
    return (await session.execute(query)).scalar_one_or_none()


def _precheck(
    account: ExchangeAccount, settings: Settings, host_id: str
) -> tuple[ConfirmOutcome | None, ConfirmPrompt | None]:
    """`(відмова, None)` або `(None, запит)`: акаунт цього комп'ютера, `UNVERIFIABLE`, ключ у `.env` той самий."""
    if account.allowed_host_id != host_id:
        return ConfirmOutcome.FOREIGN_HOST, None
    if account.key_check_result != KeyCheckResult.UNVERIFIABLE or account.key_check_at_ms is None:
        return ConfirmOutcome.NOT_UNVERIFIABLE, None
    details = account.key_check_details or {}
    stored = details.get("key_fingerprint")
    target = confirmation_target(details, account.key_check_at_ms)
    if not isinstance(stored, str) or target is None:
        return ConfirmOutcome.NO_FINGERPRINT, None
    if current_key_fingerprint(settings, account.mode) != stored:
        return ConfirmOutcome.KEY_CHANGED, None
    raw = details.get("permissions")
    permissions: dict[str, list[str]] = (
        {str(c): [str(i) for i in items] for c, items in raw.items() if isinstance(items, list) and items}
        if isinstance(raw, dict)
        else {}
    )
    note = details.get("note")
    return None, ConfirmPrompt(
        account_name=account.name,
        mode=account.mode,
        host_id=host_id,
        checked_at_ms=account.key_check_at_ms,
        reason=str(details.get("reason", "")),
        permissions=permissions,
        one_time=not isinstance(raw, dict),
        key_note=note if isinstance(note, str) and note else None,
        fingerprint=stored,
        target=target,
    )


async def ask_on_tty(
    prompt: ConfirmPrompt,
    *,
    read_line: Callable[[], Awaitable[str]] = read_stdin_line,
    out: TextIO | None = None,
    timeout_s: float = CONFIRM_TIMEOUT_S,
) -> bool:
    """Показати стан ключа і підтвердити лише точним введенням назви акаунта; інше, EOF чи мовчання — відмова."""
    stream = sys.stderr if out is None else out
    stream.write(describe(prompt, timeout_s))
    stream.flush()
    try:
        async with asyncio.timeout(timeout_s):
            answer = await read_line()
    except (EOFError, OSError, ValueError, TimeoutError) as exc:
        _log.warning("key_unverifiable_confirm_no_answer", error_type=type(exc).__name__)
        return False
    return answer.strip() == prompt.account_name


def _printable(text: str) -> str:
    """Текст з відповіді біржі — без керівних символів (вони могли б переписати рядки запиту в терміналі)."""
    return "".join(ch if ch.isprintable() else "?" for ch in text)


def describe(prompt: ConfirmPrompt, timeout_s: float) -> str:
    checked = datetime.fromtimestamp(prompt.checked_at_ms / 1000, tz=UTC).isoformat(timespec="seconds")
    permissions = ", ".join(
        f"{_printable(category)}: {'/'.join(_printable(item) for item in items)}"
        for category, items in prompt.permissions.items()
    )
    note = "не задано" if prompt.key_note is None else repr(_printable(prompt.key_note))
    lines = [
        "",
        f"Акаунт {prompt.account_name!r} (режим {prompt.mode}, комп'ютер {prompt.host_id}):",
        f"  біржа не дала перевірити право виводу ключа — причина {_printable(prompt.reason)!r}, перевірка {checked}",
        f"  назва ключа в кабінеті Bybit (note): {note}",
        (
            "  біржа НЕ повернула переліку дозволів — підтвердження одноразове: діє лише для цієї перевірки, після"
            " перезапуску бекенду його треба дати знову"
            if prompt.one_time
            else f"  дозволи з відповіді біржі: {permissions or 'жодного непорожнього'}"
        ),
        f"  відбиток ключа: {prompt.fingerprint} (підтвердження діє лише для цього ключа й цього набору дозволів)",
        "Підтверджуйте, лише якщо в кабінеті Bybit (API Management) у цього ключа ВИМКНЕНО Withdraw і немає",
        (
            # Переліку немає — брак торгових дозволів перевірка не побачила б (`TRADE_PERMISSION_MISSING`, T3.12).
            "інших дозволів, що виводять кошти, а «Контракт: Ордери» і «Позиції» УВІМКНЕНО (без «Позицій» бот\n"
            "не поставить SL)."
            if prompt.one_time
            else "інших дозволів, що виводять кошти."
        ),
        "Ключ із правом виводу дає змогу викрасти весь баланс акаунта.",
        "Підтвердження не відкликається: щоб скасувати його, замініть ключ.",
        f"Введіть назву акаунта {prompt.account_name!r}, щоб підтвердити "
        f"(інше або мовчання {timeout_s:.0f} с — відмова): ",
    ]
    return "\n".join(lines)


async def run(settings: Settings, *, account_name: str, reason: str, ask: Ask = ask_on_tty) -> int:
    engine = create_engine(settings.database_url())
    try:
        outcome = await confirm_unverifiable(
            session_factory(engine),
            settings,
            account_name=account_name,
            reason=reason,
            ask=ask,
            audit=AuditWriter.from_settings(settings),
        )
    finally:
        await engine.dispose()
    sys.stderr.write(_MESSAGES[outcome] + "\n")
    code = _EXIT_CODES.get(outcome, EXIT_REFUSED)
    _log.info("keys_confirm_exit", outcome=outcome.value, exit_code=code)
    return code


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.keys`."""
    args = _parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        # Текст помилки без значень (`hide_input_in_errors`), але логера ще немає: лише код виходу.
        sys.stderr.write("Не вдалося прочитати конфіг (.env): перевірте змінні за .env.example.\n")
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="keys")
    try:
        if settings.host_id is None:
            sys.stderr.write("HOST_ID не задано: підтвердження прив'язане до комп'ютера (див. .env.example).\n")
            return EXIT_CONFIG_INVALID
        if settings.postgres_app_password is None:
            _log.error("keys_config_invalid", reason="POSTGRES_APP_PASSWORD")
            sys.stderr.write("POSTGRES_APP_PASSWORD не задано: пароль ролі БД ctb_app (див. .env.example).\n")
            return EXIT_CONFIG_INVALID
        if not interactive_terminal():
            _log.error("keys_confirm_requires_tty")
            sys.stderr.write("Підтвердження — лише людиною з інтерактивного терміналу.\n")
            return EXIT_NO_TTY
        return asyncio.run(run(settings, account_name=args.account, reason=args.reason))
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1; текст винятку в stderr без маски не потрапляє
        _log.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


def _reason(value: str) -> str:
    text = value.strip()
    if not REASON_MIN_LEN <= len(text) <= REASON_MAX_LEN:
        raise argparse.ArgumentTypeError(f"причина — від {REASON_MIN_LEN} до {REASON_MAX_LEN} символів")
    return text


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.keys",
        description="Ручні дії з ключами біржі (ТЗ §14). Лише БД: мережі немає, ключі не виводяться.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    confirm = commands.add_parser(
        COMMAND_CONFIRM,
        help="підтвердити, що в ключа зі статусом UNVERIFIABLE немає права виводу (лише з терміналу)",
        allow_abbrev=False,
    )
    confirm.add_argument("--account", required=True, help="назва акаунта (exchange_accounts.name)")
    confirm.add_argument(
        "--reason", required=True, type=_reason, help="що саме перевірено в кабінеті Bybit (пишеться в audit_log)"
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    sys.exit(main())
