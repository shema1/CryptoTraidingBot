"""Журнал транзакцій біржі → таблиця `ledger` (ТЗ §15; T3.4).

Джерело — `ExchangeAdapter.fetch_transactions` (Bybit `/v5/account/transaction-log`): комісії й реалізований PnL
виконань, funding, перекази, бонуси. `ledger` — append-only (тригер), дедуплікація — БД: `UNIQUE (account_id,
event_id, kind)` + `ON CONFLICT DO NOTHING`; той самий ключ з іншою сумою — `LedgerMismatch` (CRITICAL): ключ біржі
виявився не унікальним, і облік капіталу зупиняється, а не вгадує.

Мапінг запису (`ledger_rows`, явний; суми — зі знаком руху гаманця):
- `TRADE` і `FUNDING` → `FEE` (−`fee`: витрата «−», rebate «+»), `REALIZED_PNL` (`cash_flow`) і `FUNDING` (`funding`,
  «+» отримано) — кожен ненульовий компонент, щоб жоден рух не зник мовчки; сума компонентів має дорівнювати `change`
  запису (інакше `LedgerMismatch`: запис біржі неузгоджений, облік стоїть);
- `TRANSFER` → `DEPOSIT` (`change` > 0) або `WITHDRAWAL` (`change` < 0): зовнішній потік, що коригує пік і початок
  дня (`app/risk/equity.py`);
- `FEE_REFUND` → `FEE` (`change`, «+»).
Нульова сума рядка не дає. `event_id` — `transaction_id` адаптера; `cash_balance` — гаманець після запису (за ним
знімок капіталу перевіряє, що журнал наздогнав баланс). Запис у `ledger` — під тим самим advisory-блокуванням акаунта,
що й знімок (`account_lock`): знімок не прочитає більший id, поки менший ще не закомічений.

Записи журналу біржа може віддавати із затримкою: `sync_ledger` читає від найбільшого `ts_ms` акаунта мінус
`LEDGER_OVERLAP_MS` і дедуплікує. Порожній журнал — від останнього знімка капіталу (або «зараз») мінус перекриття:
потоки до першого знімка вже в його equity.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.exchange.adapter import ExchangeAdapter
from app.exchange.rate_limit import RequestPriority
from app.exchange.types import AccountTransaction, TransactionKind
from app.risk.models import EquitySnapshot, LedgerEntry

_LOG = get_logger("app.risk.ledger")

# Перекриття дозавантаження журналу: запис може з'явитися в журналі біржі пізніше за свій `ts_ms`.
# Спостережена затримка (T3.7, 2026-11-19): Testnet < 1 с, Demo до ~10 с; документація — «може запізнюватися» у
# волатильність, тож перекриття — з великим запасом.
LEDGER_OVERLAP_MS: Final = 3_600_000
# Види `ledger`, що є зовнішнім грошовим потоком (коригують пік і початок дня, ТЗ §15).
CASHFLOW_KINDS: Final = ("DEPOSIT", "WITHDRAWAL")


# Ключ advisory-блокування обліку капіталу акаунта (простір імен + акаунт): запис журналу й знімок — по черзі.
_LOCK_NAMESPACE: Final = "ctb:account_ledger:"


async def account_lock(session: AsyncSession, account_id: uuid.UUID) -> None:
    """Advisory-блокування обліку капіталу акаунта до кінця транзакції викликача."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": f"{_LOCK_NAMESPACE}{account_id}"}
    )


class LedgerMismatch(Exception):
    """Журнал біржі неузгоджений: запис з тим самим ключем `(event_id, kind)` уже є з іншою сумою (ключ біржі не
    унікальний) або компоненти запису не дають його `change`. Облік капіталу стоїть (CRITICAL), а не вгадує."""


@dataclass(frozen=True, slots=True)
class LedgerRow:
    """Рядок `ledger` до вставки. `amount` — зі знаком руху гаманця."""

    event_id: str
    kind: str
    symbol: str | None
    amount: Decimal
    currency: str
    cash_balance: Decimal
    ts_ms: int
    details: dict[str, Any]


@dataclass(frozen=True, slots=True)
class LedgerSyncResult:
    """Підсумок `sync_ledger`: скільки рядків нових, скільки дублів; `start_ms` — звідки читали."""

    inserted: int
    duplicates: int
    start_ms: int


def ledger_rows(transaction: AccountTransaction) -> list[LedgerRow]:
    """Запис журналу біржі → рядки `ledger` (див. docstring модуля). Нульові суми пропускаються."""
    if type(transaction) is not AccountTransaction:
        raise ValueError("transaction має бути AccountTransaction")
    details: dict[str, Any] = {"exchange_type": transaction.exchange_type}
    if transaction.exec_id is not None:
        details["exec_id"] = transaction.exec_id
    kind = transaction.kind
    if kind in (TransactionKind.TRADE, TransactionKind.FUNDING):
        amounts = [
            ("FEE", -transaction.fee),
            ("REALIZED_PNL", transaction.cash_flow),
            ("FUNDING", transaction.funding),
        ]
        if sum((amount for _, amount in amounts), Decimal(0)) != transaction.change:
            _LOG.critical(
                "ledger_change_mismatch",
                event_id=transaction.transaction_id,
                change=str(transaction.change),
                cash_flow=str(transaction.cash_flow),
                funding=str(transaction.funding),
                fee=str(transaction.fee),
            )
            raise LedgerMismatch(f"запис журналу {transaction.transaction_id}: change ≠ cash_flow + funding − fee")
    elif kind is TransactionKind.TRANSFER:
        amounts = [("DEPOSIT" if transaction.change > 0 else "WITHDRAWAL", transaction.change)]
    elif kind is TransactionKind.FEE_REFUND:
        amounts = [("FEE", transaction.change)]
    else:  # pragma: no cover — новий вид без мапінгу: помилка, а не мовчазний пропуск
        raise ValueError(f"вид журналу {kind!r} без мапінгу в ledger")
    return [
        LedgerRow(
            event_id=transaction.transaction_id,
            kind=ledger_kind,
            symbol=transaction.symbol,
            amount=amount,
            currency=transaction.currency,
            cash_balance=transaction.cash_balance,
            ts_ms=transaction.ts_ms,
            details=details,
        )
        for ledger_kind, amount in amounts
        if amount != 0
    ]


async def record_transactions(
    session: AsyncSession, *, account_id: uuid.UUID, transactions: Sequence[AccountTransaction]
) -> tuple[int, int]:
    """Записати журнал у `ledger` у транзакції викликача: `(нових, дублів)`. Дубль з іншою сумою — `LedgerMismatch`.

    Бере advisory-блокування акаунта до кінця транзакції (`account_lock`), як і знімок капіталу."""
    await account_lock(session, account_id)
    inserted = 0
    duplicates = 0
    for transaction in transactions:
        for row in ledger_rows(transaction):
            new_id = (
                await session.execute(
                    pg_insert(LedgerEntry)
                    .values(
                        account_id=account_id,
                        event_id=row.event_id,
                        kind=row.kind,
                        symbol=row.symbol,
                        amount=row.amount,
                        currency=row.currency,
                        cash_balance=row.cash_balance,
                        details=row.details,
                        ts_ms=row.ts_ms,
                    )
                    .on_conflict_do_nothing(index_elements=["account_id", "event_id", "kind"])
                    .returning(LedgerEntry.id)
                )
            ).scalar_one_or_none()
            if new_id is not None:
                inserted += 1
                continue
            stored = (
                await session.execute(
                    select(LedgerEntry.amount, LedgerEntry.currency, LedgerEntry.ts_ms, LedgerEntry.symbol).where(
                        LedgerEntry.account_id == account_id,
                        LedgerEntry.event_id == row.event_id,
                        LedgerEntry.kind == row.kind,
                    )
                )
            ).one()
            if tuple(stored) != (row.amount, row.currency, row.ts_ms, row.symbol):
                _LOG.critical(
                    "ledger_mismatch",
                    account_id=str(account_id),
                    event_id=row.event_id,
                    kind=row.kind,
                    stored_amount=str(stored.amount),
                    amount=str(row.amount),
                )
                raise LedgerMismatch(f"запис журналу {row.event_id} ({row.kind}) уже є з іншим змістом")
            duplicates += 1
    return inserted, duplicates


async def ledger_start_ms(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Звідки дозавантажувати журнал: найбільший `ts_ms` акаунта (або останнього знімка капіталу, або «зараз») мінус
    `LEDGER_OVERLAP_MS`, не менше 0."""
    latest = (
        await session.execute(select(func.max(LedgerEntry.ts_ms)).where(LedgerEntry.account_id == account_id))
    ).scalar_one_or_none()
    if latest is None:
        latest = (
            await session.execute(select(func.max(EquitySnapshot.ts_ms)).where(EquitySnapshot.account_id == account_id))
        ).scalar_one_or_none()
    anchor = now_ms() if latest is None else int(latest)
    return max(0, anchor - LEDGER_OVERLAP_MS)


async def sync_ledger(
    sessions: async_sessionmaker[AsyncSession],
    adapter: ExchangeAdapter,
    *,
    account_id: uuid.UUID,
    priority: RequestPriority = RequestPriority.RECONCILE,
) -> LedgerSyncResult:
    """Дозавантажити журнал транзакцій біржі в `ledger` (одна транзакція БД на виклик, мережа — поза нею).

    Збій біржі чи невідомий тип запису (`MalformedResponse`) — виняток: нічого не записано, знімок капіталу після
    нього робити не можна (потік міг загубитися). `LedgerMismatch` — CRITICAL.
    """
    async with sessions() as session:
        start = await ledger_start_ms(session, account_id=account_id)
    transactions = await adapter.fetch_transactions(priority=priority, start_ms=start)
    async with sessions() as session, session.begin():
        inserted, duplicates = await record_transactions(session, account_id=account_id, transactions=transactions)
    if inserted:
        _LOG.info("ledger_synced", account_id=str(account_id), inserted=inserted, duplicates=duplicates, start_ms=start)
    return LedgerSyncResult(inserted=inserted, duplicates=duplicates, start_ms=start)
