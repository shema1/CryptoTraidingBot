"""Фабрики рядків для integration-тестів схеми (T0.4). Значення — мінімально валідні; перекриваються kwargs."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import Executable, func, insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from app.api.models import AUDIT_ACTION_TRIAL_INVALIDATE, AuditLog
from app.exchange.models import ExchangeAccount
from app.ml.models import (
    MECHANICAL_KEY,
    MODEL_MECHANICAL,
    Experiment,
    ExperimentTrial,
    HoldoutOpening,
    ModelArtifact,
    TrialInvalidation,
)
from app.risk.models import RiskConfig
from app.trading.models import Bot, BotStart, Order, Signal

HOUR_MS = 3_600_000
T0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z
SYMBOL = "BTC/USDT:USDT"


async def expect_violation(conn: AsyncConnection, stmt: Executable, constraint: str) -> None:
    with pytest.raises(IntegrityError) as excinfo:
        async with conn.begin_nested():
            await conn.execute(stmt)
    assert constraint in str(excinfo.value.orig), str(excinfo.value.orig)


async def ok(conn: AsyncConnection, stmt: Executable) -> Any:
    return (await conn.execute(stmt)).scalar_one_or_none()


def coid(host: str = "aa") -> str:
    return "tb" + host + uuid.uuid4().hex


async def make_account(conn: AsyncConnection, mode: str = "demo", *, host_id: str = "aa") -> uuid.UUID:
    suffix = uuid.uuid4().hex[:8].upper()
    return await ok(  # type: ignore[no-any-return]
        conn,
        insert(ExchangeAccount)
        .values(
            name=f"acc-{suffix}", exchange="bybit", mode=mode, env_key_set=f"BYBIT_{suffix}", allowed_host_id=host_id
        )
        .returning(ExchangeAccount.id),
    )


async def make_audit(
    conn: AsyncConnection,
    action: str = "test.action",
    *,
    confirmed: bool = True,
    account_id: uuid.UUID | None = None,
    target: str | None = None,
) -> int:
    values = {"actor": "user", "action": action, "confirmed": confirmed, "account_id": account_id, "target": target}
    return await ok(conn, insert(AuditLog).values(values).returning(AuditLog.id))  # type: ignore[no-any-return]


async def add_risk_config_row(conn: AsyncConnection, account_id: uuid.UUID, params: Any) -> int:
    """Наступна версія `risk_config` напряму, в обхід `save_risk_limits`: ручний запис у БД (таблиця append-only,
    зіпсувати наявний рядок застосунок не може). Повертає номер версії."""
    last = await conn.scalar(select(func.max(RiskConfig.version)).where(RiskConfig.account_id == account_id))
    version = 1 if last is None else int(last) + 1
    await conn.execute(
        insert(RiskConfig).values(account_id=account_id, version=version, params=params, loosening=False)
    )
    return version


def model_values(version: str, **overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "model_version": version,
        "algorithm": "lightgbm",
        "label_type": "meta",
        "trade_symbol": SYMBOL,
        "timeframe": "1h",
        "feature_schema_hash": "sha256:x",
        "preprocessing_version": "1.0.0",
        "git_commit": "a1b2c3d",
        "git_dirty": False,
        "library_versions": {"lightgbm": "4.5.0"},
        "artifact_path": f"models/{version}/model.txt",
        "metadata_json": {},
    }
    values.update(overrides)
    return values


async def make_model(conn: AsyncConnection, **overrides: Any) -> str:
    version = f"m-{uuid.uuid4().hex[:8]}"
    await conn.execute(insert(ModelArtifact).values(model_values(version, **overrides)))
    return version


@dataclass(frozen=True, slots=True)
class Admission:
    """Допуск hold-out перенавченої моделі: те, з чого `require_model_for_start` знаходить її спробу (рішення 0077)."""

    experiment_id: str
    trial_id: int
    opening_id: int
    evidence: str

    @property
    def columns(self) -> dict[str, Any]:
        """Стовпці `models` перенавченої моделі."""
        return {"experiment_id": self.experiment_id, "validated_by": self.evidence}

    @property
    def metadata(self) -> dict[str, Any]:
        """Поля її `metadata_json`, які пишуть перенавчання й перехід у `CANDIDATE`."""
        return {
            "validated_by": self.evidence,
            "validated_opening_id": self.opening_id,
            "metrics": {"g1_trial_id": self.trial_id},
        }


async def make_admission(conn: AsyncConnection, *, symbol: str = SYMBOL, label_type: str = "meta") -> Admission:
    """Експеримент, спроба G1, модель допуску й відкриття hold-out у власному вікні (на відрізок — не більше двох)."""
    number = uuid.uuid4().int % 100_000_000 + 1
    experiment_id = f"exp-{number}"
    start = number * HOUR_MS
    end = start + HOUR_MS
    await conn.execute(
        insert(Experiment).values(
            id=experiment_id,
            research_line=symbol,
            symbols=[symbol],
            timeframe="1h",
            label_type=label_type,
            primary_strategy={},
            params={"validation": {"holdout_from_ms": start, "holdout_to_ms": end}},
            seed=1,
            data_from_ms=0,
            data_to_ms=end,
        )
    )
    trial_id: int = await ok(
        conn,
        insert(ExperimentTrial)
        .values(
            experiment_id=experiment_id,
            trial_no=1,
            state="COMPLETE",
            params={},
            oos_results=[],
            oos_entry_ms=[],
            metrics={},
        )
        .returning(ExperimentTrial.id),
    )
    evidence_path = {"artifact_path": None} if label_type == "rule_only" else {}
    evidence = await make_model(
        conn, label_type=label_type, trade_symbol=symbol, experiment_id=experiment_id, **evidence_path
    )
    opening_id: int = await ok(
        conn,
        insert(HoldoutOpening)
        .values(
            research_line=symbol,
            holdout_from_ms=start,
            holdout_to_ms=end,
            opening_no=1,
            experiment_id=experiment_id,
            model_version=evidence,
            result={"gate": "G1", "passed": True, "trial_id": trial_id, "admission": {"passed": True}},
        )
        .returning(HoldoutOpening.id),
    )
    return Admission(experiment_id=experiment_id, trial_id=trial_id, opening_id=opening_id, evidence=evidence)


async def invalidate(conn: AsyncConnection, trial_id: int) -> None:
    """Позначка спроби недійсною з підтвердженням людини, як її лишає `POST /models/trials/{id}/invalidate`."""
    audit = await make_audit(conn, AUDIT_ACTION_TRIAL_INVALIDATE, target=str(trial_id))
    await conn.execute(
        insert(TrialInvalidation).values(trial_id=trial_id, confirmed_audit_id=audit, reason="витік після відкриття")
    )


async def make_mechanical_model(conn: AsyncConnection, **overrides: Any) -> str:
    """Рядок механічного артефакту (T5.18): `rule_only`, позначка, без експерименту й коридору."""
    values: dict[str, Any] = {
        "status": MODEL_MECHANICAL,
        "label_type": "rule_only",
        "algorithm": "rule",
        "artifact_path": None,
        "metadata_json": {MECHANICAL_KEY: True},
    }
    return await make_model(conn, **{**values, **overrides})


async def make_bot(
    conn: AsyncConnection, account_id: uuid.UUID, mode: str = "demo", status: str = "RUNNING", **kw: Any
) -> uuid.UUID:
    """Бот у статусі `status`. Live-бот поза `STOPPED` стає активним лише через старт (тригер
    `ctb_bot_start_guard`, міграція 0012): вставка `STOPPED`, підтверджений `bot.start.live` (час БД), рядок
    `bot_starts`, `STOPPED → STARTING` і далі потрібний статус — у транзакції `conn` (не в savepoint)."""
    if mode != "live" or status == "STOPPED":
        return await ok(  # type: ignore[no-any-return]
            conn,
            insert(Bot)
            .values(
                account_id=account_id, mode=mode, symbol=kw.pop("symbol", SYMBOL), timeframe="1h", status=status, **kw
            )
            .returning(Bot.id),
        )
    reasons = kw.pop("pause_reasons", [])
    model = kw.pop("model_version", None) or await make_model(conn)
    bot: uuid.UUID = await ok(
        conn,
        insert(Bot)
        .values(
            account_id=account_id,
            mode=mode,
            symbol=kw.pop("symbol", SYMBOL),
            timeframe="1h",
            status="STOPPED",
            model_version=model,
            **kw,
        )
        .returning(Bot.id),
    )
    audit = await ok(
        conn,
        insert(AuditLog)
        .values(
            actor="api",
            action="bot.start.live",
            confirmed=True,
            account_id=account_id,
            bot_id=bot,
            target=model,
            ts_ms=func.ctb_unix_now_ms(),
        )
        .returning(AuditLog.id),
    )
    await conn.execute(
        insert(BotStart).values(
            bot_id=bot,
            account_id=account_id,
            mode=mode,
            model_version=model,
            confirmed_audit_id=audit,
            started_at_ms=func.ctb_unix_now_ms(),
        )
    )
    # Зі `STOPPED` — лише в `STARTING` (гард), далі — потрібний статус.
    await conn.execute(update(Bot).where(Bot.id == bot).values(status="STARTING"))
    if status != "STARTING" or reasons:
        await conn.execute(update(Bot).where(Bot.id == bot).values(status=status, pause_reasons=reasons))
    return bot


def signal_values(bot_id: uuid.UUID, model_version: str, entry_ms: int = T0, **overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "bot_id": bot_id,
        "entry_candle_open_time_ms": entry_ms,
        "features_candle_open_time_ms": entry_ms - HOUR_MS,
        "computed_at_ms": entry_ms + 420,
        "feature_schema_hash": "sha256:x",
        "model_version": model_version,
        "primary_signal": "LONG",
        "prediction": "LONG",
        "probability": Decimal("0.47"),
        "expected_edge_atr": Decimal("0.14"),
        "decision": "ENTER",
    }
    values.update(overrides)
    return values


async def make_signal(conn: AsyncConnection, bot_id: uuid.UUID, model_version: str, entry_ms: int = T0) -> uuid.UUID:
    return await ok(  # type: ignore[no-any-return]
        conn, insert(Signal).values(signal_values(bot_id, model_version, entry_ms)).returning(Signal.id)
    )


def order_values(account_id: uuid.UUID, mode: str, bot_id: uuid.UUID | None, **overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "account_id": account_id,
        "mode": mode,
        "bot_id": bot_id,
        "client_order_id": coid(),
        # За замовчуванням: з сигналом — ордер бота, без сигналу — ручний тестовий вхід у Demo (ТЗ §16).
        "origin": "BOT" if overrides.get("signal_id") else "MANUAL_TEST",
        "symbol": SYMBOL,
        "side": "BUY",
        "order_type": "MARKET",
        "reduce_only": False,
        "qty": Decimal("0.010"),
    }
    values.update(overrides)
    return values


async def make_order(
    conn: AsyncConnection, account_id: uuid.UUID, mode: str, bot_id: uuid.UUID | None, **overrides: Any
) -> uuid.UUID:
    return await ok(  # type: ignore[no-any-return]
        conn, insert(Order).values(order_values(account_id, mode, bot_id, **overrides)).returning(Order.id)
    )


def fill_values(order_id: uuid.UUID, account_id: uuid.UUID, mode: str, exec_id: str) -> dict[str, Any]:
    return {
        "exec_id": exec_id,
        "order_id": order_id,
        "account_id": account_id,
        "mode": mode,
        "symbol": SYMBOL,
        "side": "BUY",
        "price": Decimal("65000.5"),
        "qty": Decimal("0.010"),
        "fee": Decimal("0.357"),
        "fee_currency": "USDT",
        "ts_ms": T0,
    }


def position_values(bot: uuid.UUID, account: uuid.UUID, **overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "bot_id": bot,
        "account_id": account,
        "mode": "demo",
        "symbol": SYMBOL,
        "side": "LONG",
        "qty": Decimal("0.010"),
        "protection_status": "PROTECTED",
        "opened_at_ms": T0,
    }
    values.update(overrides)
    return values
