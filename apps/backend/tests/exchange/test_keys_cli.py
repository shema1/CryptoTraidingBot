"""`python -m app.keys confirm` — ручне підтвердження ключа `UNVERIFIABLE` (ТЗ §14, рішення 0032, T3.6).

БД — транзакція тесту (`conn`); людина — підставна функція `ask`; термінал — підставний `read_line`.
Кожен тест бере свій `HOST_ID`, щоб не чіпати акаунти інших тестів.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from pydantic import SecretStr
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

import app.keys as keys_cli
from app.api.audit import AuditWriter
from app.api.models import AuditLog
from app.core.config import Settings
from app.exchange.accounts import UNVERIFIABLE_CONFIRM_ACTION, account_trading_block, confirmation_target
from app.exchange.key_check import key_fingerprint
from app.exchange.models import ExchangeAccount
from app.keys import ConfirmOutcome, ConfirmPrompt, confirm_unverifiable

KEY = "AAkeyForKeysCliTest1"
SECRET = "AAsecretForKeysCliTest0123456789"  # noqa: S105 — вигаданий рядок
REASON = "перевірено в кабінеті Bybit: Withdraw вимкнено"
CHECKED_AT = 1_767_225_600_000

pytestmark = pytest.mark.integration


def _settings(host: str, key: str | None = KEY) -> Settings:
    values: dict[str, Any] = {"host_id": host}
    if key is not None:
        values.update(bybit_demo_api_key=SecretStr(key), bybit_demo_api_secret=SecretStr(SECRET))
    return Settings(_env_file=None, **values)


def _sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


async def _account(
    conn: AsyncConnection,
    *,
    host: str,
    result: str | None = "UNVERIFIABLE",
    fingerprint: str | None = None,
) -> tuple[uuid.UUID, str]:
    name = f"acc-{uuid.uuid4().hex[:8]}"
    details: dict[str, Any] | None = None
    if result is not None:
        details = {
            "reason": "unknown_permission:FiatP2P.FiatP2POrder",
            # Як пише справжня перевірка: з переліком дозволів завжди є й ознака (T3.13, без неї — відмова).
            "read_only": False,
            "permissions": {"FiatP2P": ["FiatP2POrder"]},
            "warnings": [],
            "key_fingerprint": fingerprint or key_fingerprint(SecretStr(KEY)),
            "note": "ctb-bot",
        }
    account_id = (
        await conn.execute(
            insert(ExchangeAccount)
            .values(
                name=name,
                exchange="bybit",
                mode="demo",
                env_key_set="BYBIT_DEMO",
                allowed_host_id=host,
                key_check_result=result,
                key_check_at_ms=None if result is None else CHECKED_AT,
                key_check_details=details,
            )
            .returning(ExchangeAccount.id)
        )
    ).scalar_one()
    return account_id, name


async def _row(conn: AsyncConnection, account_id: uuid.UUID) -> ExchangeAccount:
    async with AsyncSession(bind=conn) as session:
        return (await session.execute(select(ExchangeAccount).where(ExchangeAccount.id == account_id))).scalar_one()


async def _audit_rows(conn: AsyncConnection, account_id: uuid.UUID) -> list[Any]:
    rows = await conn.execute(select(AuditLog).where(AuditLog.account_id == account_id))
    return list(rows.all())


class _Human:
    def __init__(self, answer: bool) -> None:
        self.answer = answer
        self.prompts: list[ConfirmPrompt] = []

    async def __call__(self, prompt: ConfirmPrompt) -> bool:
        self.prompts.append(prompt)
        return self.answer


async def _confirm(conn: AsyncConnection, settings: Settings, name: str, ask: keys_cli.Ask) -> ConfirmOutcome:
    return await confirm_unverifiable(
        _sessions(conn),
        settings,
        account_name=name,
        reason=REASON,
        ask=ask,
        audit=AuditWriter.from_settings(settings),
    )


@pytest.mark.asyncio
async def test_confirmation_writes_audit_for_this_key_and_unblocks(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="k1")
    settings = _settings("k1")
    human = _Human(True)
    with capture_logs() as logs:
        outcome = await _confirm(conn, settings, name, human)
    assert outcome is ConfirmOutcome.CONFIRMED
    assert len(human.prompts) == 1
    prompt = human.prompts[0]
    assert prompt.account_name == name
    assert prompt.fingerprint == key_fingerprint(SecretStr(KEY))
    assert prompt.permissions == {"FiatP2P": ["FiatP2POrder"]}
    assert prompt.key_note == "ctb-bot"
    assert prompt.reason == "unknown_permission:FiatP2P.FiatP2POrder"
    rows = await _audit_rows(conn, account_id)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == UNVERIFIABLE_CONFIRM_ACTION
    assert row.actor == "cli"
    assert row.confirmed is True
    # Підтверджено саме те, що бачила людина: ключ і набір дозволів.
    assert row.target == prompt.target
    assert row.target == confirmation_target((await _row(conn, account_id)).key_check_details, CHECKED_AT)
    assert row.result["permissions"] == {"FiatP2P": ["FiatP2POrder"]}
    assert row.reason == REASON
    async with _sessions(conn)() as session:
        assert await account_trading_block(session, account_id, settings=settings, checked_since_ms=CHECKED_AT) is None
    text = repr(logs) + repr(row.request) + repr(row.result)
    assert KEY not in text
    assert SECRET not in text


@pytest.mark.asyncio
async def test_already_confirmed_key_needs_no_new_record_or_question(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="k2")
    settings = _settings("k2")
    assert await _confirm(conn, settings, name, _Human(True)) is ConfirmOutcome.CONFIRMED
    human = _Human(True)
    assert await _confirm(conn, settings, name, human) is ConfirmOutcome.ALREADY_CONFIRMED
    assert human.prompts == []
    assert len(await _audit_rows(conn, account_id)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ("OK", ConfirmOutcome.NOT_UNVERIFIABLE),
        ("WITHDRAW_ENABLED", ConfirmOutcome.NOT_UNVERIFIABLE),
        ("READ_ONLY", ConfirmOutcome.NOT_UNVERIFIABLE),
        ("TRADE_PERMISSION_MISSING", ConfirmOutcome.NOT_UNVERIFIABLE),
        ("KEY_INVALID", ConfirmOutcome.NOT_UNVERIFIABLE),
        ("CHECK_FAILED", ConfirmOutcome.NOT_UNVERIFIABLE),
        (None, ConfirmOutcome.NOT_UNVERIFIABLE),
    ],
    ids=["ok", "withdraw", "read-only", "no-trade-permission", "invalid", "check-failed", "never-checked"],
)
async def test_only_unverifiable_can_be_confirmed(
    conn: AsyncConnection, result: str | None, expected: ConfirmOutcome
) -> None:
    account_id, name = await _account(conn, host="k3", result=result)
    human = _Human(True)
    assert await _confirm(conn, _settings("k3"), name, human) is expected
    assert human.prompts == []
    assert await _audit_rows(conn, account_id) == []


@pytest.mark.asyncio
async def test_refusals_write_nothing_and_never_ask(conn: AsyncConnection) -> None:
    foreign_id, foreign = await _account(conn, host="k4")
    human = _Human(True)
    assert await _confirm(conn, _settings("k5"), foreign, human) is ConfirmOutcome.FOREIGN_HOST
    assert await _confirm(conn, _settings("k4"), "no-such-account", human) is ConfirmOutcome.ACCOUNT_NOT_FOUND
    # Ключ у `.env` змінили після перевірки — підтвердження стосувалося б не того ключа.
    assert await _confirm(conn, _settings("k4", key="AAanotherKeyForCli1"), foreign, human) is (
        ConfirmOutcome.KEY_CHANGED
    )
    assert await _confirm(conn, _settings("k4", key=None), foreign, human) is ConfirmOutcome.KEY_CHANGED
    assert human.prompts == []
    assert await _audit_rows(conn, foreign_id) == []


@pytest.mark.asyncio
async def test_missing_fingerprint_is_refused(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="k6")
    await conn.execute(
        update(ExchangeAccount)
        .where(ExchangeAccount.id == account_id)
        .values(key_check_details={"reason": "malformed_response", "warnings": []})
    )
    assert await _confirm(conn, _settings("k6"), name, _Human(True)) is ConfirmOutcome.NO_FINGERPRINT
    assert await _audit_rows(conn, account_id) == []


@pytest.mark.asyncio
async def test_unverifiable_row_of_a_read_only_key_is_refused(conn: AsyncConnection) -> None:
    """T3.13: рядок, записаний до зміни класифікації. Ключ лише на читання не підтверджується: ні запиту, ні запису."""
    account_id, name = await _account(conn, host="kd")
    details = dict((await _row(conn, account_id)).key_check_details or {})
    await conn.execute(
        update(ExchangeAccount)
        .where(ExchangeAccount.id == account_id)
        .values(key_check_details={**details, "read_only": True})
    )
    human = _Human(True)
    # `confirmation_target` = `None`; порада та сама, що й без відбитка: перезапустити бекенд (стане `READ_ONLY`).
    assert await _confirm(conn, _settings("kd"), name, human) is ConfirmOutcome.NO_FINGERPRINT
    assert human.prompts == []
    assert await _audit_rows(conn, account_id) == []
    # Той самий ключ на запис — підтверджується, як і раніше.
    await conn.execute(
        update(ExchangeAccount)
        .where(ExchangeAccount.id == account_id)
        .values(key_check_details={**details, "read_only": False})
    )
    assert await _confirm(conn, _settings("kd"), name, human) is ConfirmOutcome.CONFIRMED


@pytest.mark.asyncio
async def test_human_decline_writes_nothing(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="k7")
    assert await _confirm(conn, _settings("k7"), name, _Human(False)) is ConfirmOutcome.NOT_CONFIRMED
    assert await _audit_rows(conn, account_id) == []


@pytest.mark.asyncio
async def test_new_check_while_human_answers_is_not_confirmed(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="k8")

    async def recheck_meanwhile(prompt: ConfirmPrompt) -> bool:
        # Торговий процес перезапустився і перевірив ключ ще раз, поки людина читала запит.
        await conn.execute(
            update(ExchangeAccount).where(ExchangeAccount.id == account_id).values(key_check_at_ms=CHECKED_AT + 1)
        )
        return True

    assert await _confirm(conn, _settings("k8"), name, recheck_meanwhile) is ConfirmOutcome.CHANGED_DURING_CONFIRM
    assert await _audit_rows(conn, account_id) == []


@pytest.mark.asyncio
async def test_result_changed_to_withdraw_while_human_answers_is_not_confirmed(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="k9")

    async def withdraw_meanwhile(prompt: ConfirmPrompt) -> bool:
        await conn.execute(
            update(ExchangeAccount).where(ExchangeAccount.id == account_id).values(key_check_result="WITHDRAW_ENABLED")
        )
        return True

    assert await _confirm(conn, _settings("k9"), name, withdraw_meanwhile) is ConfirmOutcome.CHANGED_DURING_CONFIRM
    count = await conn.execute(select(func.count()).select_from(AuditLog).where(AuditLog.account_id == account_id))
    assert count.scalar_one() == 0


@pytest.mark.asyncio
async def test_permissions_changed_while_human_answers_is_not_confirmed(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="ka")

    async def new_permission_meanwhile(prompt: ConfirmPrompt) -> bool:
        row = await _row(conn, account_id)
        details = dict(row.key_check_details or {})
        details["permissions"] = {"FiatP2P": ["FiatP2POrder"], "BitCard": ["BitCardTrade"]}
        await conn.execute(
            update(ExchangeAccount).where(ExchangeAccount.id == account_id).values(key_check_details=details)
        )
        return True

    assert await _confirm(conn, _settings("ka"), name, new_permission_meanwhile) is (
        ConfirmOutcome.CHANGED_DURING_CONFIRM
    )
    assert await _audit_rows(conn, account_id) == []


@pytest.mark.asyncio
async def test_confirmation_by_another_actor_does_not_count_as_already_confirmed(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="kb")
    target = confirmation_target((await _row(conn, account_id)).key_check_details, CHECKED_AT)
    await conn.execute(
        insert(AuditLog).values(
            actor="api",
            action=UNVERIFIABLE_CONFIRM_ACTION,
            account_id=account_id,
            target=target,
            reason="не з терміналу",
            confirmed=True,
        )
    )
    human = _Human(True)
    assert await _confirm(conn, _settings("kb"), name, human) is ConfirmOutcome.CONFIRMED
    assert len(human.prompts) == 1


@pytest.mark.asyncio
async def test_confirmation_without_permission_list_is_one_time(conn: AsyncConnection) -> None:
    account_id, name = await _account(conn, host="kc")
    await conn.execute(
        update(ExchangeAccount)
        .where(ExchangeAccount.id == account_id)
        .values(
            key_check_details={
                "reason": "malformed_response",
                "warnings": [],
                "key_fingerprint": key_fingerprint(SecretStr(KEY)),
            }
        )
    )
    human = _Human(True)
    settings = _settings("kc")
    assert await _confirm(conn, settings, name, human) is ConfirmOutcome.CONFIRMED
    assert human.prompts[0].one_time is True
    # Нова перевірка (перезапуск) з тим самим результатом — підтвердження знову потрібне.
    await conn.execute(
        update(ExchangeAccount).where(ExchangeAccount.id == account_id).values(key_check_at_ms=CHECKED_AT + 1)
    )
    again = _Human(True)
    assert await _confirm(conn, settings, name, again) is ConfirmOutcome.CONFIRMED
    assert len(again.prompts) == 1
    assert len(await _audit_rows(conn, account_id)) == 2
