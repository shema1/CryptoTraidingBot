"""Коди причин відмови входу і примусового виходу (ТЗ §5.2.3, §8.1).

Рядок коду збігається зі значенням enum і проходить CHECK `risk_events.reason_code`
(`^[A-Z][A-Z0-9_]*$`). Запис у `risk_events` і `decision_log` робить RiskGate (`app/risk/gate.py`, T4.1);
тут лише стабільні коди.
"""

from __future__ import annotations

from enum import StrEnum


class RiskReason(StrEnum):
    """Чому вхід не береться або позицію треба закрити."""

    RISK_MIN_EQUITY = "RISK_MIN_EQUITY"
    RISK_MAX_DRAWDOWN = "RISK_MAX_DRAWDOWN"
    RISK_DAILY_LOSS = "RISK_DAILY_LOSS"
    RISK_MAX_POSITIONS = "RISK_MAX_POSITIONS"
    RISK_MAX_TRADES_PER_DAY = "RISK_MAX_TRADES_PER_DAY"
    RISK_COOLDOWN = "RISK_COOLDOWN"
    RISK_FUNDING = "RISK_FUNDING"
    RISK_MAX_SLIPPAGE = "RISK_MAX_SLIPPAGE"
    RISK_EXPOSURE = "RISK_EXPOSURE"
    RISK_LIQ_DISTANCE = "RISK_LIQ_DISTANCE"
    RISK_QTY_ZERO = "RISK_QTY_ZERO"
    RISK_BELOW_MIN_QTY = "RISK_BELOW_MIN_QTY"
    RISK_BELOW_MIN_NOTIONAL = "RISK_BELOW_MIN_NOTIONAL"
    RISK_PRICE_INVALID = "RISK_PRICE_INVALID"
    RISK_STOP_INVALID = "RISK_STOP_INVALID"
    RISK_TARGET_INVALID = "RISK_TARGET_INVALID"
    # Pre-trade перевірки RiskGate (ТЗ §8.4, документ блоку Б1 розділ 5; T4.1). Бектест їх не повертає.
    RISK_LOCK = "RISK_LOCK"
    RISK_BOT_NOT_RUNNING = "RISK_BOT_NOT_RUNNING"
    RISK_EMERGENCY_STOP = "RISK_EMERGENCY_STOP"
    RISK_HALTED = "RISK_HALTED"
    RISK_RESTRICTED = "RISK_RESTRICTED"
    RISK_HOST_MISMATCH = "RISK_HOST_MISMATCH"
    RISK_RECONCILE_PENDING = "RISK_RECONCILE_PENDING"
    RISK_SIGNAL_STALE = "RISK_SIGNAL_STALE"
    RISK_SIGNAL_INVALID = "RISK_SIGNAL_INVALID"
    RISK_MODEL_STATUS = "RISK_MODEL_STATUS"
    RISK_DATA_GAP = "RISK_DATA_GAP"
    RISK_CLOCK = "RISK_CLOCK"
    RISK_INSTRUMENT = "RISK_INSTRUMENT"
    RISK_UNPROTECTED = "RISK_UNPROTECTED"
    RISK_RISK_LIMIT_TIER = "RISK_RISK_LIMIT_TIER"
    RISK_UNRESOLVED_ORDER = "RISK_UNRESOLVED_ORDER"
    RISK_RECONCILE_STALE = "RISK_RECONCILE_STALE"
    RISK_EQUITY_STALE = "RISK_EQUITY_STALE"
    RISK_CONFIG = "RISK_CONFIG"
    # Будь-який непередбачений виняток під час рішення: входу немає (fail-closed).
    RISK_ERROR = "RISK_ERROR"
    # Не відмова входу: позицію треба закрити (ТЗ §6.6).
    TIME_STOP = "TIME_STOP"
