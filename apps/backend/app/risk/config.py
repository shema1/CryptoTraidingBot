"""Версії лімітів ризику акаунта — `risk_config` (ТЗ §8.1, §8.2; T4.1).

Чинна версія — з найбільшим `version` акаунта. Таблиця append-only (тригер БД): зміна лімітів — нова версія.
`params` — схема `RiskLimits` (T2.2): пишеться `model_dump_json()`, читається `model_validate_json()` (strict, Decimal
рядками; `model_validate` на dict з JSONB відхилив би рядки, а float втратив би точність).

**Послаблення** (ТЗ §8.1: лише з явним підтвердженням людини й записом у журнал) — хоча б одне поле нової версії
ризиковіше за попередню; для першої версії акаунта — за дефолт `RiskLimits` (поля без дефолта першою версією не
послаблюються, їх «задають»). Напрям кожного поля — `LOOSER_WHEN`; тест вимагає, щоб у ньому були всі поля
`RiskLimits`, тож нове поле не пройде повз перевірку. Послаблення без `confirmed_audit_id` відхиляється тут, до БД.
БД перевіряє лише те, що бачить: CHECK `loosening_confirmed` — за прапорцем `loosening`, який рахує цей модуль (прямий
INSERT з `loosening = false` його обходить), а тригер `ctb_require_confirmed_audit('risk.config.loosen', 'account')` —
що переданий `confirmed_audit_id` підтверджений, того самого акаунта й використаний один раз. Тому писати
`risk_config` — лише через `save_risk_limits`.

Запис не комітить: транзакцією керує викликач (API T6.2). Дві одночасні версії одного акаунта — `IntegrityError` на
`UNIQUE (account_id, version)`; викликач перечитує й повторює.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Final

from pydantic_core import PydanticUndefined
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import get_logger
from app.risk.limits import RiskLimits
from app.risk.models import RiskConfig

_LOG = get_logger("app.risk.config")


class Looser(StrEnum):
    """У який бік зміна поля збільшує ризик."""

    HIGHER = "HIGHER"
    LOWER = "LOWER"


# `max_funding_rate_abs = None` — перевірку вимкнено: це найслабше значення (вмикання — посилення).
LOOSER_WHEN: Final[dict[str, Looser]] = {
    "risk_per_trade_pct": Looser.HIGHER,
    "max_leverage": Looser.HIGHER,
    "max_open_positions": Looser.HIGHER,
    "max_total_exposure_pct": Looser.HIGHER,
    "max_notional_per_symbol_usd": Looser.HIGHER,
    "daily_loss_limit_pct": Looser.HIGHER,
    "max_drawdown_pct": Looser.HIGHER,
    "max_consecutive_losses": Looser.HIGHER,
    "cooldown_bars": Looser.LOWER,
    "max_trades_per_day": Looser.HIGHER,
    "min_liq_distance_sl_multiple": Looser.LOWER,
    "max_slippage_bps": Looser.HIGHER,
    "min_equity_usd": Looser.LOWER,
    "max_funding_rate_abs": Looser.HIGHER,
}


class RiskConfigMissing(LookupError):
    """В акаунта немає жодної версії `risk_config`: нових входів немає (fail-closed)."""


class RiskConfigLooseningUnconfirmed(ValueError):
    """Версія послаблює ліміти, а підтвердження людини (`confirmed_audit_id`) немає.

    `fields` — поля, ризиковіші за чинну версію (або за дефолт, якщо версії ще не було).
    """

    def __init__(self, fields: tuple[str, ...]) -> None:
        self.fields = fields
        super().__init__("послаблення без підтвердження: " + ", ".join(fields))


@dataclass(frozen=True, slots=True)
class RiskConfigVersion:
    """Чинні ліміти акаунта: `version` пишеться в рішення RiskGate, щоб було видно, за якою версією прийнято."""

    account_id: uuid.UUID
    version: int
    limits: RiskLimits


def loosened_fields(previous: RiskLimits | None, new: RiskLimits) -> tuple[str, ...]:
    """Поля, які `new` робить ризиковішими за `previous` (або за дефолт `RiskLimits`, коли версії ще не було)."""
    if type(new) is not RiskLimits or (previous is not None and type(previous) is not RiskLimits):
        raise ValueError("ліміти мають бути RiskLimits")
    loosened: list[str] = []
    for name, direction in LOOSER_WHEN.items():
        after = getattr(new, name)
        if previous is not None:
            before = getattr(previous, name)
        else:
            default = RiskLimits.model_fields[name].default
            if default is PydanticUndefined:
                continue
            before = default
        if _looser(before, after, direction):
            loosened.append(name)
    return tuple(loosened)


def _looser(before: Decimal | int | None, after: Decimal | int | None, direction: Looser) -> bool:
    if before == after:
        return False
    # Лише `max_funding_rate_abs` буває None: None — перевірки немає, найслабше значення.
    if after is None:
        return True
    if before is None:
        return False
    if direction is Looser.HIGHER:
        return after > before
    return after < before


async def load_risk_limits(session: AsyncSession, account_id: uuid.UUID) -> RiskConfigVersion:
    """Чинна версія лімітів акаунта. Немає — `RiskConfigMissing`; зіпсований `params` — `ValidationError`."""
    if not isinstance(account_id, uuid.UUID):
        raise TypeError("account_id має бути UUID")
    row = (
        await session.execute(
            select(RiskConfig.version, RiskConfig.params)
            .where(RiskConfig.account_id == account_id)
            .order_by(RiskConfig.version.desc())
            .limit(1)
        )
    ).one_or_none()
    if row is None:
        raise RiskConfigMissing(f"акаунт {account_id} не має risk_config")
    limits = RiskLimits.model_validate_json(json.dumps(row.params))
    return RiskConfigVersion(account_id=account_id, version=row.version, limits=limits)


async def save_risk_limits(
    session: AsyncSession,
    account_id: uuid.UUID,
    limits: RiskLimits,
    *,
    confirmed_audit_id: int | None = None,
) -> RiskConfigVersion:
    """Нова версія лімітів акаунта в сесії викликача (без коміту). Послаблення — лише з `confirmed_audit_id`."""
    if not isinstance(account_id, uuid.UUID):
        raise TypeError("account_id має бути UUID")
    if type(limits) is not RiskLimits:
        raise ValueError("limits має бути RiskLimits")
    if confirmed_audit_id is not None and (type(confirmed_audit_id) is not int or confirmed_audit_id < 1):
        raise ValueError("confirmed_audit_id має бути id запису audit_log")
    try:
        previous: RiskConfigVersion | None = await load_risk_limits(session, account_id)
    except RiskConfigMissing:
        previous = None
    loosened = loosened_fields(None if previous is None else previous.limits, limits)
    if loosened and confirmed_audit_id is None:
        _LOG.warning("risk_config_loosening_unconfirmed", account_id=str(account_id), fields=list(loosened))
        raise RiskConfigLooseningUnconfirmed(loosened)
    last = await session.scalar(select(func.max(RiskConfig.version)).where(RiskConfig.account_id == account_id))
    version = 1 if last is None else int(last) + 1
    await session.execute(
        insert(RiskConfig).values(
            account_id=account_id,
            version=version,
            params=json.loads(limits.model_dump_json()),
            loosening=bool(loosened),
            confirmed_audit_id=confirmed_audit_id,
        )
    )
    _LOG.info(
        "risk_config_saved",
        account_id=str(account_id),
        version=version,
        loosening=bool(loosened),
        loosened_fields=list(loosened),
        confirmed_audit_id=confirmed_audit_id,
    )
    return RiskConfigVersion(account_id=account_id, version=version, limits=limits)
