"""Каталог «Потребує уваги» (b3-ui.md Е6, М4; T6.17, рішення 0075): код стану → важливість, запис довідки, дії.

Одна таблиця `SPECS` будується **з наявних наборів** (`PAUSE_REASONS`, `RULES`, `TradingBlock`, …), а не з переписаних
рядків: новий член набору сам отримує рядок, а тест `tests/api/test_attention_help.py` падає, доки в довідці немає
його `label`, `short` і `action`. Код поза таблицею не зникає: `UNKNOWN_SPEC` — `CRITICAL` зі спільним записом довідки
«невідома проблема», а сам код іде у відповідь.

Важливість: `CRITICAL` — позиція може бути без захисту, доля ордера невідома, процес не наглядає за акаунтом або код
невідомий; `WARNING` — зупинено лише нові входи чи фонову роботу; `INFO` — стан, який людина поставила сама або який
мине сам.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Final, Literal, get_args

from app.data.models import GAP_SOURCES
from app.data.time_sync import ClockBlockReason
from app.exchange.accounts import TradingBlock
from app.exchange.instruments import InstrumentEntryBlock
from app.exchange.key_check import KeyCheckResult
from app.jobs.processes import UnknownReason
from app.jobs.worker import (
    ERROR_BACKFILL_INCOMPLETE,
    ERROR_BAD_PARAMS,
    ERROR_HANDLER,
    ERROR_STALE_HEARTBEAT,
    ERROR_UNKNOWN_KIND,
)
from app.notify.catalog import RULES
from app.risk.gate import UNRESOLVED_STATES
from app.risk.models import RISK_STATUSES
from app.trading.bot_status import MANUAL_RELEASE_REASONS
from app.trading.corridor import CORRIDOR_PENDING
from app.trading.liveness import LIVENESS_CODES
from app.trading.models import PAUSE_REASONS, PROTECTION_STATUSES

Severity = Literal["CRITICAL", "WARNING", "INFO"]
SourceId = Literal[
    "protection",
    "positions",
    "orders",
    "risk",
    "bots",
    "entry_blocks",
    "entry_gaps",
    "keys",
    "liveness",
    "clock",
    "processes",
    "data_delay",
    "jobs",
    "alerts",
]
# Усі джерела агрегату — у порядку показу (спершу гроші). Нове джерело додається сюди (розклад — T6.20).
SOURCES: Final[tuple[SourceId, ...]] = get_args(SourceId)
SEVERITIES: Final[tuple[Severity, ...]] = get_args(Severity)

# Чому джерело не перевірено. Текст винятку назовні не йде.
FailReason = Literal[
    "timeout",
    "db_error",
    "unavailable",
    "not_ready",
    "host_id_missing",
    "gap_check_failed",
    "unexpected",
]
FAIL_REASONS: Final[tuple[FailReason, ...]] = get_args(FailReason)

ActionKind = Literal["open_screen", "release_pause", "ack_alert", "reconcile"]
Screen = Literal["alerts", "bots", "jobs", "orders", "positions", "risk", "stop"]


@dataclass(frozen=True, slots=True)
class Action:
    kind: ActionKind
    screen: Screen | None = None


@dataclass(frozen=True, slots=True)
class Spec:
    severity: Severity
    help_id: str
    actions: tuple[Action, ...] = ()


def _open(screen: Screen) -> Action:
    return Action("open_screen", screen)


_RECONCILE: Final = Action("reconcile")
_RELEASE: Final = Action("release_pause")
_ACK: Final = Action("ack_alert")

UNKNOWN_HELP_ID: Final = "status.attention.unknown"
UNKNOWN_SPEC: Final = Spec("CRITICAL", UNKNOWN_HELP_ID)

# Коди, яких немає в жодному наявному наборі.
PROTECTION_DEGRADED: Final = "PROTECTION_DEGRADED"
ENTRY_WITHOUT_POSITION: Final = "ENTRY_WITHOUT_POSITION"
TIME_STOP_OVERDUE: Final = "TIME_STOP_OVERDUE"
TIME_STOP_UNKNOWN: Final = "TIME_STOP_UNKNOWN"
ENTRY_NOT_CANCELLED: Final = "ENTRY_NOT_CANCELLED"
EMERGENCY_STOP: Final = "EMERGENCY_STOP"
MODEL_SWAP_OVERDUE: Final = "MODEL_SWAP_OVERDUE"
RISK_CONFIG: Final = "RISK_CONFIG"
RISK_CONFIG_INVALID: Final = "RISK_CONFIG_INVALID"
SYSTEM_STATE_MISSING: Final = "SYSTEM_STATE_MISSING"
RECONCILE_NOT_CONFIRMED: Final = "RECONCILE_NOT_CONFIRMED"
RECONCILE_STALE: Final = "RECONCILE_STALE"
EQUITY_SNAPSHOT_STALE: Final = "EQUITY_SNAPSHOT_STALE"
LIVE_WITHOUT_HEARTBEAT: Final = "LIVE_WITHOUT_HEARTBEAT"
LIVENESS_CHECK_FAILED: Final = "liveness_check_failed"
HEARTBEAT_NOT_SENT: Final = "heartbeat_not_sent"
HEARTBEAT_UNREACHABLE: Final = "heartbeat_unreachable"
HEARTBEAT_NOT_STARTED: Final = "HEARTBEAT_NOT_STARTED"
LOCK_NOT_HELD: Final = "lock_not_held"
WORKER_NOT_RUNNING: Final = "WORKER_NOT_RUNNING"
COLLECTOR_NOT_RUNNING: Final = "COLLECTOR_NOT_RUNNING"
QUEUED_UNKNOWN_KIND: Final = "QUEUED_UNKNOWN_KIND"
DATA_DELAY: Final = "DATA_DELAY"
DATA_MISSING: Final = "DATA_MISSING"

# Паузи, де на акаунті може бути чужа позиція чи ордер: спершу подивитися, а вже потім знімати.
_CRITICAL_PAUSES: Final[Mapping[str, Screen]] = {"UNKNOWN_POSITION": "positions", "FOREIGN_HOST_ORDERS": "orders"}
# Паузи, які людина поставила сама або які минають самі за правилом стратегії.
_INFO_PAUSES: Final = frozenset({"MANUAL", "COOLDOWN", "MODEL_SWAP"})
# Причини паузи, які показуються й у зупиненого бота: решта в нього вічні, а ця позиція чи ордер — справжні.
STOPPED_BOT_REASONS: Final = frozenset(_CRITICAL_PAUSES)

JOB_ERRORS: Final[tuple[str, ...]] = (
    ERROR_STALE_HEARTBEAT,
    ERROR_UNKNOWN_KIND,
    ERROR_BACKFILL_INCOMPLETE,
    ERROR_HANDLER,
    ERROR_BAD_PARAMS,
)

SpecKey = tuple[SourceId, str]


def _pause(reason: str) -> Spec:
    help_id = f"status.pause.{reason}"
    screen = _CRITICAL_PAUSES.get(reason)
    if screen is not None:
        return Spec("CRITICAL", help_id, (_open(screen), _RELEASE))
    actions = (_RELEASE, _open("bots")) if reason in MANUAL_RELEASE_REASONS else (_open("bots"),)
    return Spec("INFO" if reason in _INFO_PAUSES else "WARNING", help_id, actions)


def _liveness(code: str) -> Spec:
    actions: tuple[Action, ...] = ()
    if code == "reconcile_stalled":
        actions = (_RECONCILE,)
    elif code == "bot_stalled":
        actions = (_open("bots"),)
    # `no_accounts` — тиха причина heartbeat (`QUIET_PROBLEMS`): акаунтів при старті не було, захищати нічого.
    return Spec("WARNING" if code == "no_accounts" else "CRITICAL", f"status.liveness.{code}", actions)


def _risk(status: str) -> Spec:
    if status == "RESTRICTED":
        return Spec("WARNING", f"status.risk.{status}", (_open("risk"),))
    # Вихід із `HALTED` — на «Ризики»; активна аварійна зупинка — окремий пункт зі своїм екраном.
    return Spec("CRITICAL", f"status.risk.{status}", (_open("risk"),))


def _order(state: str) -> Spec:
    if state == "SUBMITTING":
        # Без «Звірити»: звірка живого процесу такий ордер не чіпає (`periodic_submitting_stuck`), лише стартова.
        return Spec("CRITICAL", "status.attention.SUBMITTING_STUCK", (_open("orders"),))
    return Spec("CRITICAL", f"status.{state}", (_RECONCILE, _open("orders")))


def _rows(
    source: SourceId, codes: Iterable[str], help_prefix: str, severity: Severity, *actions: Action
) -> dict[SpecKey, Spec]:
    return {(source, str(code)): Spec(severity, f"{help_prefix}.{code}", actions) for code in codes}


_OWN: Final = "status.attention"

SPECS: Final[Mapping[SpecKey, Spec]] = {
    **_rows("protection", (PROTECTION_DEGRADED,), _OWN, "CRITICAL", _open("positions"), _RECONCILE),
    **{
        ("positions", code): Spec("CRITICAL", f"status.{code}", (_open("positions"),))
        for code in PROTECTION_STATUSES
        if code != "PROTECTED"
    },
    **_rows("positions", (ENTRY_WITHOUT_POSITION,), _OWN, "CRITICAL", _RECONCILE, _open("orders")),
    **_rows("positions", (TIME_STOP_OVERDUE, TIME_STOP_UNKNOWN), _OWN, "CRITICAL", _open("positions")),
    **{("orders", state): _order(state) for state in UNRESOLVED_STATES},
    **_rows("orders", (ENTRY_NOT_CANCELLED,), _OWN, "CRITICAL", _open("orders"), _RECONCILE),
    **_rows("risk", (EMERGENCY_STOP,), _OWN, "CRITICAL", _open("stop")),
    **{("risk", status): _risk(status) for status in RISK_STATUSES if status != "NORMAL"},
    **_rows("risk", (RISK_CONFIG,), _OWN, "WARNING", _open("risk")),
    # Без кнопки: читання й збереження лімітів на екрані «Ризики» з таким рядком самі падають (`app/api/risk.py`).
    **_rows("risk", (RISK_CONFIG_INVALID,), _OWN, "WARNING"),
    # Без рядка стану не видно й активної аварійної зупинки.
    **_rows("risk", (SYSTEM_STATE_MISSING,), _OWN, "CRITICAL"),
    ("bots", "ERROR"): Spec("CRITICAL", "status.ERROR", (_open("bots"),)),
    # Акаунт уже вийшов із зупинки, бот угод не відкриває: терміновості немає, а порада закриває всі позиції.
    ("bots", "EMERGENCY_STOP"): Spec("WARNING", f"{_OWN}.EMERGENCY_STOP_LEFT", (_open("stop"), _open("bots"))),
    ("bots", "STARTING"): Spec("WARNING", f"{_OWN}.STARTING_SLOW", (_open("bots"),)),
    ("bots", "RECONCILING"): Spec("WARNING", f"{_OWN}.RECONCILING_SLOW", (_RECONCILE, _open("bots"))),
    **{("bots", reason): _pause(reason) for reason in PAUSE_REASONS},
    **_rows("bots", (MODEL_SWAP_OVERDUE,), _OWN, "WARNING", _open("bots")),
    **_rows("entry_blocks", (RECONCILE_NOT_CONFIRMED, RECONCILE_STALE), _OWN, "WARNING", _RECONCILE),
    **_rows("entry_blocks", (EQUITY_SNAPSHOT_STALE,), _OWN, "WARNING", _open("risk")),
    **_rows("entry_blocks", (CORRIDOR_PENDING,), _OWN, "WARNING", _open("bots")),
    **_rows("entry_blocks", InstrumentEntryBlock, "status.instrument", "WARNING", _open("bots")),
    **_rows("entry_gaps", GAP_SOURCES, "status.gap", "WARNING", _open("jobs")),
    **{
        ("keys", str(block)): Spec(
            "WARNING" if block in (TradingBlock.KEY_NOT_CHECKED, TradingBlock.HOST_ID_MISMATCH) else "CRITICAL",
            f"status.key_block.{block}",
        )
        for block in TradingBlock
    },
    **_rows("keys", (r for r in KeyCheckResult if r is not KeyCheckResult.OK), "keys.result", "CRITICAL"),
    **_rows("keys", (LIVE_WITHOUT_HEARTBEAT,), _OWN, "WARNING"),
    **{("liveness", code): _liveness(code) for code in (*LIVENESS_CODES, LIVENESS_CHECK_FAILED)},
    # Важливість — як у сповіщень тих самих подій (`app/core/heartbeat.py`).
    **_rows("liveness", (HEARTBEAT_NOT_SENT, HEARTBEAT_UNREACHABLE), "status.event", "CRITICAL"),
    **_rows("liveness", (HEARTBEAT_NOT_STARTED,), _OWN, "CRITICAL"),
    **_rows("liveness", (LOCK_NOT_HELD,), "status.process.reason", "CRITICAL"),
    **_rows("clock", ClockBlockReason, "status.clock", "WARNING"),
    ("clock", str(ClockBlockReason.JUMP_UNRECONCILED)): Spec(
        "WARNING", f"status.clock.{ClockBlockReason.JUMP_UNRECONCILED}", (_RECONCILE,)
    ),
    **_rows("processes", (WORKER_NOT_RUNNING,), _OWN, "WARNING", _open("jobs")),
    **_rows("processes", (COLLECTOR_NOT_RUNNING,), _OWN, "INFO"),
    **_rows("processes", get_args(UnknownReason), "status.process.reason", "WARNING"),
    **_rows("processes", (QUEUED_UNKNOWN_KIND,), _OWN, "WARNING", _open("jobs")),
    **_rows("data_delay", (DATA_DELAY, DATA_MISSING), _OWN, "WARNING", _open("jobs")),
    **_rows("jobs", JOB_ERRORS, "status.job.error", "WARNING", _open("jobs")),
    **_rows("alerts", RULES, "status.event", "CRITICAL", _ACK, _open("alerts")),
}

# Подія CRITICAL без правила в `RULES`: текст сповіщення є, спільне пояснення — одне.
_UNKNOWN_ALERT: Final = Spec("CRITICAL", UNKNOWN_HELP_ID, (_ACK, _open("alerts")))


def spec_for(source: SourceId, code: str) -> Spec:
    found = SPECS.get((source, code))
    if found is not None:
        return found
    return _UNKNOWN_ALERT if source == "alerts" else UNKNOWN_SPEC
