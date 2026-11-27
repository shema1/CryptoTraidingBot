"""Пауза бота, коли інструмент не торгується (ТЗ §6.1, §15, T1.7).

`INSTRUMENT_NOT_TRADING` додається до `pause_reasons`. `RUNNING` стає `PAUSED`. Інші статуси не змінюються:
входи там і так заборонені, а `EMERGENCY_STOP` / `ERROR` / `STOPPED` цей модуль не знімає. Причина лишається
в масиві, тож вихід у `RUNNING` (T5.1) неможливий, поки її не знято — CHECK `running_has_no_reason`.

Коли інструмент знову `Trading`, причину знімають. `PAUSED` без жодної причини, що лишилась, повертається в
`RUNNING` (вихід автоматичний, ТЗ §6.1). Інші причини й інші статуси не чіпаються. SL цей модуль не знімає.
Тому при старті процесу знімок викликається лише після переведення ботів у `STARTING` (T5.1): інакше `PAUSED`
лише з цією причиною став би `RUNNING` до стартової звірки (ТЗ §11.1).
Лог пише `log_instrument_pauses` після коміту знімка: відкат не лишає запису про паузу, якої в БД немає.

Telegram для `instrument_not_trading` — T5.6. Зараз попередження пишеться в лог.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import now_ms
from app.core.logging import get_logger
from app.trading.bot_status import (
    BotState,
    BotStatusConflict,
    add_pause_reason,
    remove_pause_reason,
    with_pause_reason,
    without_pause_reason,
)
from app.trading.models import Bot

_LOG = get_logger("app.trading")

INSTRUMENT_NOT_TRADING = "INSTRUMENT_NOT_TRADING"
_PAUSE_ATTEMPTS = 2


class InstrumentPauseConflict(BotStatusConflict):
    """`bots.version` змінився під час запису паузи. Транзакцію треба відкотити й повторити знімок."""


@dataclass(frozen=True)
class PauseChange:
    """Один бот, чий статус або причини змінила синхронізація інструмента."""

    bot_id: uuid.UUID
    symbol: str
    status_before: str
    status_after: str
    reasons_before: tuple[str, ...]
    reasons_after: tuple[str, ...]


def instrument_pause_transition(
    *, status: str, pause_reasons: Sequence[str], tradable: bool
) -> tuple[str, tuple[str, ...]]:
    """Наступні `status` і `pause_reasons`. Без запису в БД; правила — модуль статусів (`bot_status`).

    Неторгованість: додати `INSTRUMENT_NOT_TRADING`; з `RUNNING` перейти в `PAUSED`.
    Торгованість: прибрати цю причину; `PAUSED` без причин, що лишились, — знову `RUNNING`.
    """
    if type(tradable) is not bool:
        raise TypeError("tradable має бути bool")
    state = BotState(status=status, pause_reasons=tuple(pause_reasons))
    after = (
        without_pause_reason(state, INSTRUMENT_NOT_TRADING)
        if tradable
        else with_pause_reason(state, INSTRUMENT_NOT_TRADING)
    )
    return after.status, after.pause_reasons


async def apply_instrument_pauses(
    session: AsyncSession,
    *,
    mode: str,
    tradable_by_symbol: Mapping[str, bool],
    now_ms_value: int | None = None,
    account_ids: Collection[uuid.UUID] | None = None,
) -> tuple[PauseChange, ...]:
    """Записати паузу інструмента ботам цього `mode` і символів зі мапи. Ідемпотентно.

    `account_ids` — лише боти цих акаунтів (торговий процес передає акаунти свого `HOST_ID`: ботів чужого акаунта
    процес не чіпає, b2 §4). `None` — усі боти режиму. Порожня множина — нікого.

    Бот, чий перехід нічого не міняє, не отримує новий `version`. Конфлікт версії повторюється один раз;
    другий — `InstrumentPauseConflict` (відкат транзакції знімка).
    """
    if not tradable_by_symbol:
        return ()
    if any(type(flag) is not bool for flag in tradable_by_symbol.values()):
        raise TypeError("tradable_by_symbol: значення мають бути bool")
    current = now_ms() if now_ms_value is None else now_ms_value
    if type(current) is not int or isinstance(current, bool) or current < 0:
        raise ValueError("now_ms має бути int мс ≥ 0")
    symbols = tuple(tradable_by_symbol)
    query = select(Bot.id, Bot.symbol).where(Bot.mode == mode, Bot.symbol.in_(symbols))
    if account_ids is not None:
        accounts = tuple(account_ids)
        if any(not isinstance(account, uuid.UUID) for account in accounts):
            raise TypeError("account_ids: значення мають бути UUID")
        if not accounts:
            return ()
        query = query.where(Bot.account_id.in_(accounts))
    bots = sorted((await session.execute(query)).all())
    changes: list[PauseChange] = []
    for bot_id, symbol in bots:
        write = remove_pause_reason if tradable_by_symbol[symbol] else add_pause_reason
        try:
            change = await write(
                session, bot_id, INSTRUMENT_NOT_TRADING, attempts=_PAUSE_ATTEMPTS, now_ms_value=current
            )
        except BotStatusConflict as exc:
            raise InstrumentPauseConflict(exc.bot_id) from exc
        if change is not None:
            changes.append(
                PauseChange(
                    bot_id=change.bot_id,
                    symbol=change.symbol,
                    status_before=change.status_before,
                    status_after=change.status_after,
                    reasons_before=change.reasons_before,
                    reasons_after=change.reasons_after,
                )
            )
    return tuple(changes)


def log_instrument_pauses(changes: Sequence[PauseChange], *, mode: str, tradable_by_symbol: Mapping[str, bool]) -> None:
    """Лог після коміту знімка: відкат транзакції не лишає запису про паузу, якої в БД немає."""
    for change in changes:
        _log_change(change, mode=mode, tradable=tradable_by_symbol[change.symbol])


def _log_change(change: PauseChange, *, mode: str, tradable: bool) -> None:
    payload = {
        "bot_id": str(change.bot_id),
        "symbol": change.symbol,
        "mode": mode,
        "status": change.status_after,
        "pause_reasons": list(change.reasons_after),
    }
    if tradable:
        _LOG.info("instrument_trading_resumed", **payload)
    else:
        _LOG.warning("instrument_not_trading", **payload)
