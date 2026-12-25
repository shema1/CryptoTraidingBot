"""`GET /system/attention` — «Потребує уваги» (b3-ui.md Е6; T6.17, рішення 0075): що не так, чому і що зробити.

Збирає джерела з `attention_sources.py` і **стан кожного джерела**. Відповідь завжди 200: джерело, що впало, не
відповіло вчасно чи якого немає, — `failed` з кодом причини, решта відповідає (М5). `all_clear` — лише коли всі
джерела перевірено, пунктів немає і в БД є хоч один акаунт. Рахується на кожен запит, лише читання: ні мережі, ні
записів, ні блокувань (М8). Рішень торгівлі на цій відповіді немає — це показ.

Спершу пам'ять процесу, потім БД послідовно (одне з'єднання пулу API за раз). Зависла БД коштує не більше
`ATTENTION_DB_TIMEOUT_MS` і не ховає того, що відомо з пам'яті. Спільного знімка між джерелами немає: стан, що виник під
час читання, видно на наступному опитуванні.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import Final, TypeVar

from fastapi import APIRouter, Request
from sqlalchemy.exc import SQLAlchemyError

from app.api.attention_catalog import (
    SEVERITIES,
    SOURCES,
    ActionKind,
    FailReason,
    Screen,
    Severity,
    SourceId,
    spec_for,
)
from app.api.attention_sources import (
    DB_READERS,
    MEMORY_READERS,
    NO_ACCOUNTS,
    Found,
    Reader,
    Scope,
    SourceFailed,
    load_accounts,
)
from app.api.base import ApiModel
from app.api.context import ApiContext, context
from app.api.errors import ErrorResponse
from app.api.system import HEALTH_DB_TIMEOUT_MS, PROCESSES_DB_TIMEOUT_MS
from app.core.clock import now_ms
from app.core.logging import get_logger

_log = get_logger("app.api")

# Скільки чекати одне джерело БД і всі джерела БД разом (ті самі межі, що в `/system/health` і `/system/processes`).
SOURCE_DB_TIMEOUT_MS: Final = HEALTH_DB_TIMEOUT_MS
ATTENTION_DB_TIMEOUT_MS: Final = PROCESSES_DB_TIMEOUT_MS

router = APIRouter(prefix="/system", tags=["system"])

_T = TypeVar("_T")


class AttentionSource(ApiModel):
    source: SourceId
    """Код джерела; назва — довідка `status.attention.source.<код>`."""
    checked: bool
    """`true` — джерело перевірено повністю. `false` — ні: чи є в ньому проблеми, невідомо."""
    reason: FailReason | None
    """Чому не перевірено (довідка `status.attention.reason.<код>`); `null` — перевірено. Без тексту винятку."""


class AttentionObject(ApiModel):
    kind: str
    """Що це: `account`, `bot`, `position`, `order`, `alert`, `job`, `process`, `series`, `system`."""
    id: str
    """Ідентифікатор у межах виду."""
    name: str | None
    """Власна назва об'єкта: вид задачі, роль процесу, таймфрейм ряду; `null` — немає."""
    account_id: uuid.UUID | None
    """Акаунт, якого стосується пункт; `null` — не одного акаунта."""
    account_name: str | None
    """Назва акаунта; `null` — акаунта немає або його не вдалося прочитати."""
    mode: str | None
    """Режим акаунта: `demo` / `testnet` / `live`; `null` — невідомий."""
    symbol: str | None
    """Символ; `null` — пункт не про символ."""


class AttentionAction(ApiModel):
    kind: ActionKind
    """`open_screen` — перейти на екран; `release_pause` — зняти причину паузи бота; `ack_alert` — підтвердити
    сповіщення; `reconcile` — звірка акаунта (лише зібраного цим процесом)."""
    screen: Screen | None
    """Екран для `open_screen`, інакше `null`."""
    target: str | None
    """Для `release_pause` — причина паузи, для `ack_alert` — `alert_id`, для `reconcile` — `account_id`."""


class AttentionItem(ApiModel):
    source: SourceId
    """Джерело пункту."""
    code: str
    """Код стану, події чи причини — той самий, що в БД, логах і інших ендпоінтах."""
    severity: Severity
    """`CRITICAL` — терміново; `WARNING` — увага; `INFO` — для відома."""
    help_id: str
    """Запис довідки: `label` — що сталося, `short` — чому, `action` — що зробити."""
    object: AttentionObject
    """Чого стосується пункт."""
    since_ms: int | None
    """Відколи триває, мс UTC; `null` — невідомо."""
    count: int
    """Скільки однакових випадків зібрано в цей пункт."""
    acknowledged: bool | None
    """Лише для сповіщень: чи людина вже натиснула «Підтвердити»."""
    text: str | None
    """Текст критичного сповіщення (секрети замасковано), як у `GET /system/alerts`; інакше `null`."""
    actions: list[AttentionAction]
    """Що можна зробити звідси; перша — головна. Порожньо — дія описана лише в довідці."""


class AttentionResponse(ApiModel):
    as_of_ms: int
    """Початок перевірки, мс UTC."""
    all_clear: bool
    """`true` — усі джерела перевірено, пунктів немає, акаунти є. UI ще перевіряє свіжість самої відповіді."""
    no_accounts: bool
    """`true` — у БД зараз немає жодного акаунта: перевіряти ще нічого."""
    sources: list[AttentionSource]
    """Стан кожного джерела: що саме перевірено."""
    items: list[AttentionItem]
    """Пункти: спершу важливіші, непідтверджені й давніші."""


@router.get(
    "/attention",
    response_model=AttentionResponse,
    summary="Що потребує уваги",
    responses={401: {"model": ErrorResponse, "description": "Немає або неправильний токен"}},
    description=(
        "Проблеми з усіх джерел одним списком: захист, позиції, ордери, ризик, боти, блоки й прогалини входу, ключі, "
        "живість, годинник, процеси, затримка даних, задачі, критичні сповіщення — і стан кожного джерела. Лише свої "
        "акаунти (`HOST_ID`). Джерело, яке не вдалося перевірити, — `checked: false`, а не помилка всієї відповіді "
        "(b3-ui.md Е6). Лише читання."
    ),
)
async def attention(request: Request) -> AttentionResponse:
    return await collect(context(request))


async def collect(ctx: ApiContext) -> AttentionResponse:
    scope = Scope(ctx=ctx, now_ms=now_ms())
    found: dict[SourceId, list[Found]] = {}
    failed: dict[SourceId, FailReason] = {}

    async def read(source: SourceId, reader: Reader, timeout_ms: int | None) -> None:
        result = await _guarded(source, lambda: reader(scope), timeout_ms)
        if isinstance(result, list):
            found[source] = result
        else:
            failed[source] = result

    for source, reader in MEMORY_READERS.items():
        await read(source, reader, None)

    loop = asyncio.get_running_loop()
    deadline = loop.time() + ATTENTION_DB_TIMEOUT_MS / 1000

    def budget() -> int:
        return max(0, min(SOURCE_DB_TIMEOUT_MS, int((deadline - loop.time()) * 1000)))

    accounts = await _guarded("accounts", lambda: load_accounts(scope), budget())
    if isinstance(accounts, str):
        scope.accounts_failure = accounts
    else:
        scope.accounts = accounts
    for source, reader in DB_READERS.items():
        await read(source, reader, budget())

    no_accounts = scope.accounts is not None and not scope.accounts.known
    if no_accounts and "liveness" in found:
        # Порожня БД — не проблема процесу; акаунт, доданий після старту, пункт лишає.
        found["liveness"] = [item for item in found["liveness"] if item.code != NO_ACCOUNTS]
    items = [_item(scope, source, item) for source, group in found.items() for item in group]
    items.sort(key=_order)
    return AttentionResponse(
        as_of_ms=scope.now_ms,
        all_clear=not failed and not items and not no_accounts,
        no_accounts=no_accounts,
        sources=[AttentionSource(source=s, checked=s in found, reason=failed.get(s)) for s in SOURCES],
        items=items,
    )


async def _guarded(name: str, read: Callable[[], Awaitable[_T]], timeout_ms: int | None) -> _T | FailReason:
    """Результат джерела або причина, чому його не перевірено. Скасування запиту прокидається."""
    if timeout_ms is not None and timeout_ms <= 0:
        return "timeout"  # спільний час вичерпано: з'єднання навіть не відкриваємо; причину вже записали попередні
    try:
        async with asyncio.timeout(None if timeout_ms is None else timeout_ms / 1000):
            return await read()
    except SourceFailed as exc:
        # Відомий стан (немає центру сповіщень, процес ще збирається): повторюється щоопитування, у лог не пишемо.
        return exc.reason
    except TimeoutError as exc:
        reason: FailReason = "timeout"
        error: Exception = exc
    except (SQLAlchemyError, OSError) as exc:
        reason, error = "db_error", exc
    except Exception as exc:  # noqa: BLE001 — збій одного джерела не ховає інших; назовні лише код
        reason, error = "unexpected", exc
    _log.warning("api_attention_source_failed", source=name, reason=reason, error_type=type(error).__name__)
    return reason


def _item(scope: Scope, source: SourceId, found: Found) -> AttentionItem:
    spec = spec_for(source, found.code)
    accounts = scope.accounts
    account_id, symbol = found.account_id, found.symbol
    if accounts is not None and found.bot_id is not None and (bot := accounts.bots.get(found.bot_id)) is not None:
        account_id, symbol = account_id or bot[0], symbol or bot[1]
    account = None if accounts is None or account_id is None else accounts.known.get(account_id)
    assembled = scope.ctx.trading is not None and account_id in scope.ctx.trading.assembled
    actions: list[AttentionAction] = []
    for action in spec.actions:
        target: str | None = None
        if action.kind == "release_pause":
            target = found.code
        elif action.kind == "ack_alert":
            if found.acknowledged:
                continue
            target = found.id
        elif action.kind == "reconcile":
            if not assembled:
                continue
            target = str(account_id)
        actions.append(AttentionAction(kind=action.kind, screen=action.screen, target=target))
    return AttentionItem(
        source=source,
        code=found.code,
        severity=found.severity or spec.severity,
        help_id=spec.help_id,
        object=AttentionObject(
            kind=found.kind,
            id=found.id,
            name=found.name,
            account_id=account_id,
            account_name=None if account is None else account.name,
            mode=None if account is None else account.mode,
            symbol=symbol,
        ),
        since_ms=found.since_ms,
        count=found.count,
        acknowledged=found.acknowledged,
        text=found.text,
        actions=actions,
    )


def _order(item: AttentionItem) -> tuple[int, bool, int, bool, int, str, str]:
    """Детермінований порядок: між опитуваннями пункти не стрибають."""
    return (
        SEVERITIES.index(item.severity),
        bool(item.acknowledged),
        SOURCES.index(item.source),
        item.since_ms is None,
        item.since_ms or 0,
        item.object.id,
        item.code,
    )
