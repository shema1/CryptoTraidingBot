"""Світ для тестів `RiskGate` (T4.1): тестова БД, `FakeExchangeAdapter` і підмінені межі (lock, потік, годинник, PPM).

Усе, крім меж процесу, — справжнє: рядки БД, адаптер-фейк, `assess_entry`. Стан за замовчуванням дозволяє вхід
(лонг BTC за котируванням 60 000, ATR 600, капітал 10 000), тож кожен тест ламає рівно одну умову.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pytest_asyncio
from sqlalchemy import insert, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from app.api.models import (
    AUDIT_ACTION_EMERGENCY_RELEASE,
    AUDIT_ACTION_MODEL_APPROVE,
    AUDIT_ACTION_RISK_HALTED_RELEASE,
)
from app.exchange.fake import FakeExchangeAdapter
from app.exchange.models import Instrument as InstrumentRow
from app.exchange.types import Instrument
from app.ml.artifacts import current_library_versions
from app.ml.features import PREPROCESSING_VERSION, feature_schema_hash
from app.ml.models import MECHANICAL_KEY, MODEL_MECHANICAL, ModelArtifact
from app.risk.config import save_risk_limits
from app.risk.costs import CostModel
from app.risk.gate import EntryRequest, RiskGate
from app.risk.limits import RiskLimits
from app.risk.models import EmergencyRun, EquitySnapshot, SystemState
from app.trading.models import Bot, Signal
from tests.db.dbutil import make_engine, owner_begin
from tests.db.factories import (
    invalidate,
    make_account,
    make_admission,
    make_audit,
    make_bot,
    model_values,
    signal_values,
)
from tests.exchange.factories import FAKE_NOW_MS, INSTRUMENT, OTHER_INSTRUMENT, SYMBOL, make_fake

D = Decimal
HOUR = 3_600_000
HOST = "aa"
COLUMNS = ["ret_1", "ret_4"]
ATR = D("600")
PRICE = D("60000")
INSTRUMENTS: dict[str, Instrument] = {INSTRUMENT.symbol: INSTRUMENT, OTHER_INSTRUMENT.symbol: OTHER_INSTRUMENT}


def model_metadata(
    *,
    status: str = "CANDIDATE",
    label_type: str = "meta",
    columns: Sequence[str] = COLUMNS,
    **overrides: Any,
) -> dict[str, Any]:
    """Метадані моделі. `COLUMNS` за замовчуванням не відтворюються кодом фіч (`model_data_sources` — `ValueError`),
    тож для прогалин gate бере всі джерела (fail-closed, T4.9); справжній набір — `feature_columns(джерела)`."""
    metadata: dict[str, Any] = {
        "status": status,
        "label_type": label_type,
        "feature_schema_hash": feature_schema_hash(columns),
        "preprocessing_version": PREPROCESSING_VERSION,
        "recipe": {"feature_columns": list(columns)},
        "reproducibility": {"library_versions": current_library_versions()},
        "target_params": {"tp_atr_mult": "2", "sl_atr_mult": "1", "horizon_bars": 24},
        "cost_model": {key: None if value is None else str(value) for key, value in CostModel().model_dump().items()},
    }
    if status == MODEL_MECHANICAL:
        metadata[MECHANICAL_KEY] = True
    metadata.update(overrides)
    return metadata


def risk_limits(**overrides: Any) -> RiskLimits:
    values: dict[str, Any] = {"min_equity_usd": D("100"), "max_notional_per_symbol_usd": D("1000000")}
    values.update(overrides)
    return RiskLimits(**values)


def instrument_upsert(
    mode: str, *, status: str, updated_at_ms: int, symbol: str = SYMBOL, funding_interval_min: int | None = 480
) -> Any:
    """Рядок кешу інструмента (спільний для тестів одного воркера: upsert, а не вставка)."""
    rules = INSTRUMENTS[symbol]
    values = {
        "exchange": "bybit",
        "mode": mode,
        "symbol": symbol,
        "tick_size": rules.tick_size,
        "qty_step": rules.qty_step,
        "min_qty": rules.min_qty,
        "min_notional": rules.min_notional,
        "max_qty": rules.max_qty,
        "max_leverage": rules.max_leverage,
        "launch_time_ms": rules.launch_time_ms,
        "status": status,
        "funding_interval_min": funding_interval_min,
        "updated_at_ms": updated_at_ms,
    }
    changing = {key: values[key] for key in ("status", "funding_interval_min", "updated_at_ms")}
    return (
        pg_insert(InstrumentRow)
        .values(values)
        .on_conflict_do_update(index_elements=["exchange", "mode", "symbol"], set_=changing)
    )


# Коридор, який угоди тестів не перетинають (T5.8): оцінка закритих угод не паузить бота й не блокує входи.
WIDE_CORRIDOR: dict[str, Any] = {"n_trades": [1], "p5_cum_r": ["-1000000"], "max_loss_streak": 1_000_000}


async def insert_model(
    conn: AsyncConnection,
    *,
    symbol: str = SYMBOL,
    timeframe: str = "1h",
    status: str = "CANDIDATE",
    label_type: str = "meta",
    columns: Sequence[str] = COLUMNS,
    linked: bool | None = None,
) -> str:
    """Рядок моделі. `MECHANICAL` — механічний артефакт (T5.18): завжди `rule_only`, з позначкою, без коридору.

    `linked` — модель зі справжнім допуском (`make_admission`): без нього Live не торгує (рішення 0077). За
    замовчуванням його має лише `APPROVED`, як у роботі; решті він тут не потрібен.
    """
    version = f"m-{uuid.uuid4().hex[:8]}"
    if status == MODEL_MECHANICAL:
        label_type = "rule_only"
    metadata = model_metadata(status=status, label_type=label_type, columns=columns)
    overrides: dict[str, Any] = {
        "status": status,
        "label_type": label_type,
        "trade_symbol": symbol,
        "timeframe": timeframe,
        "feature_schema_hash": feature_schema_hash(columns),
        "metadata_json": metadata,
        "live_corridor": WIDE_CORRIDOR,
    }
    if status == "APPROVED" if linked is None else linked:
        admission = await make_admission(conn, symbol=symbol, label_type=label_type)
        metadata.update(admission.metadata)
        overrides.update(admission.columns)
    if status == MODEL_MECHANICAL:
        del overrides["live_corridor"]
    if label_type == "rule_only":
        overrides["artifact_path"] = None
    if status == "APPROVED":
        overrides["confirmed_audit_id"] = await make_audit(conn, AUDIT_ACTION_MODEL_APPROVE, target=version)
    await conn.execute(insert(ModelArtifact).values(model_values(version, **overrides)))
    return version


async def trial_of(conn: AsyncConnection, model_version: str) -> int:
    """Спроба G1, на якій стоїть модель (`insert_model(linked=True)`)."""
    metadata = (
        await conn.execute(select(ModelArtifact.metadata_json).where(ModelArtifact.model_version == model_version))
    ).scalar_one()
    return int(metadata["metrics"]["g1_trial_id"])


async def invalidate_model_trial(engine: AsyncEngine, model_version: str) -> int:
    """Позначити спробу моделі недійсною — уже після допуску; повертає id спроби."""
    async with engine.begin() as conn:
        trial_id = await trial_of(conn, model_version)
        await invalidate(conn, trial_id)
    return trial_id


async def force_bot(engine: AsyncEngine, bot: uuid.UUID, **values: Any) -> None:
    """Записати бота повз тригери БД: стан, якого гарди не допускають, — щоб перевірити рубежі коду окремо."""
    async with owner_begin(engine) as conn:
        await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))
        await conn.execute(update(Bot).where(Bot.id == bot).values(**values))


class StubStream:
    def __init__(self, account_id: uuid.UUID) -> None:
        self._account_id = account_id
        self.confirmed = True
        self._entry_lock = asyncio.Lock()

    @property
    def entry_lock(self) -> asyncio.Lock:
        return self._entry_lock

    @property
    def account_id(self) -> uuid.UUID:
        return self._account_id

    @property
    def entries_confirmed(self) -> bool:
        return self.confirmed


@dataclass
class ClockView:
    entries_allowed: bool


class StubClock:
    def __init__(self) -> None:
        self.allowed = True
        self.scopes: list[str | None] = []

    def state(self, scope: str | None = None) -> ClockView:
        self.scopes.append(scope)
        return ClockView(entries_allowed=self.allowed)


class StubLock:
    def __init__(self) -> None:
        self.held = True

    def ensure_held(self) -> None:
        if not self.held:
            raise RuntimeError("lock lost")


class StubProtection:
    def __init__(self) -> None:
        self.degraded_accounts: set[uuid.UUID] = set()

    def degraded(self, account_id: uuid.UUID) -> bool:
        return account_id in self.degraded_accounts


@dataclass
class World:
    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    fake: FakeExchangeAdapter
    account: uuid.UUID
    bot: uuid.UUID
    model: str
    stream: StubStream
    clock: StubClock
    lock: StubLock
    protection: StubProtection
    mode: str = "demo"
    host_id: str | None = HOST
    models: dict[uuid.UUID, str] = field(default_factory=dict)
    # Колонки фіч моделі бота: схема сигналу має збігатися з моделлю.
    columns: tuple[str, ...] = tuple(COLUMNS)

    def gate(self, **overrides: Any) -> RiskGate:
        values: dict[str, Any] = {
            "sessions": self.sessions,
            "adapter": self.fake,
            "account_id": self.account,
            "stream": self.stream,
            "clock": self.clock,
            "instance_lock": self.lock,
            "protection": self.protection,
            "host_id": self.host_id,
            "max_reconcile_age_s": 60,
            "equity_snapshot_max_age_s": 180,
        }
        values.update(overrides)
        return RiskGate(**values)

    async def add_bot(self, symbol: str) -> uuid.UUID:
        """Ще один бот акаунта на іншому символі зі своєю моделлю."""
        async with self.engine.begin() as conn:
            model = await insert_model(conn, symbol=symbol)
            bot = await make_bot(conn, self.account, self.mode, symbol=symbol, model_version=model)
            await conn.execute(instrument_upsert(self.mode, status="Trading", updated_at_ms=FAKE_NOW_MS, symbol=symbol))
        self.models[bot] = model
        return bot

    async def signal(self, *, bot: uuid.UUID | None = None, entry_ms: int = FAKE_NOW_MS, **overrides: Any) -> uuid.UUID:
        bot_id = bot or self.bot
        # Інші боти світу (`add_bot`) мають модель з `COLUMNS` (`insert_model` за замовчуванням).
        columns = self.columns if bot_id == self.bot else COLUMNS
        fields: dict[str, Any] = {"computed_at_ms": entry_ms, "feature_schema_hash": feature_schema_hash(columns)}
        fields.update(overrides)
        values = signal_values(bot_id, self.models.get(bot_id, self.model), entry_ms, **fields)
        async with self.engine.begin() as conn:
            signal_id: uuid.UUID = (await conn.execute(insert(Signal).values(values).returning(Signal.id))).scalar_one()
        return signal_id

    def request(self, signal_id: uuid.UUID, *, bot: uuid.UUID | None = None, **overrides: Any) -> EntryRequest:
        values: dict[str, Any] = {
            "bot_id": bot or self.bot,
            "signal_id": signal_id,
            "atr": ATR,
            "reference_price": PRICE,
        }
        values.update(overrides)
        return EntryRequest(**values)

    async def set_state(self, **values: Any) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(update(SystemState).where(SystemState.account_id == self.account).values(**values))

    async def halt(self) -> None:
        """`HALTED` після вже знятого Emergency Stop (вхід у `HALTED` — лише з запуском, міграція 0010): стан, у якому
        gate відмовляє саме `RISK_HALTED`, а не `RISK_EMERGENCY_STOP`."""
        async with self.engine.begin() as conn:
            run = (
                await conn.execute(
                    insert(EmergencyRun)
                    .values(account_id=self.account, trigger="RISK_HALTED")
                    .returning(EmergencyRun.id)
                )
            ).scalar_one()
            await conn.execute(
                update(SystemState)
                .where(SystemState.account_id == self.account)
                .values(risk_status="HALTED", emergency_run_id=run, risk_status_changed_at_ms=FAKE_NOW_MS)
            )
            audit = await make_audit(conn, AUDIT_ACTION_EMERGENCY_RELEASE, account_id=self.account)
            await conn.execute(
                update(EmergencyRun)
                .where(EmergencyRun.id == run)
                .values(
                    status="RELEASED",
                    completed_at_ms=FAKE_NOW_MS,
                    released_at_ms=FAKE_NOW_MS,
                    confirmed_audit_id=audit,
                )
            )
            await conn.execute(
                update(SystemState).where(SystemState.account_id == self.account).values(emergency_run_id=None)
            )

    async def release_halt(self) -> None:
        """Вихід із `HALTED` з підтвердженням людини (`risk.halted.release`)."""
        async with self.engine.begin() as conn:
            audit = await make_audit(conn, AUDIT_ACTION_RISK_HALTED_RELEASE, account_id=self.account)
            await conn.execute(
                update(SystemState)
                .where(SystemState.account_id == self.account)
                .values(risk_status="NORMAL", halt_release_audit_id=audit)
            )

    async def snapshot(self, *, ts: int = FAKE_NOW_MS, **values: Any) -> None:
        """Знімок капіталу; гаманець — поточний гаманець Fake (gate відмовляє, коли вони розходяться)."""
        row: dict[str, Any] = {
            "account_id": self.account,
            "ts_ms": ts,
            "equity": D("10000"),
            "wallet_balance": self.fake.wallet_balance,
            "unrealized_pnl": D(0),
            "peak_equity": D("10000"),
            "day_start_equity": D("10000"),
        }
        row.update(values)
        async with self.engine.begin() as conn:
            await conn.execute(insert(EquitySnapshot).values(row))

    async def snapshot_after_wallet_move(self) -> None:
        """Гаманець Fake змінився (ручна угода, комісія): останній знімок бере новий гаманець — як наступний
        узгоджений знімок `EquityRecorder`, без якого gate не пустить вхід (`wallet_moved_since_snapshot`).

        Рядок переписує власник: застосунок знімки лише додає, `UPDATE` на них у `ctb_app` немає."""
        async with owner_begin(self.engine) as conn:
            latest = (
                await conn.execute(
                    select(EquitySnapshot.id)
                    .where(EquitySnapshot.account_id == self.account)
                    .order_by(EquitySnapshot.ts_ms.desc())
                    .limit(1)
                )
            ).scalar_one()
            await conn.execute(
                update(EquitySnapshot)
                .where(EquitySnapshot.id == latest)
                .values(wallet_balance=self.fake.wallet_balance)
            )

    async def limits(self, limits: RiskLimits, *, audit: int | None = None) -> None:
        async with self.sessions() as session, session.begin():
            await save_risk_limits(session, self.account, limits, confirmed_audit_id=audit)


async def build_world(
    engine: AsyncEngine,
    *,
    mode: str = "demo",
    model_status: str = "CANDIDATE",
    label_type: str = "meta",
    wallet: str = "10000",
    config: bool = True,
    snapshot: bool = True,
    columns: Sequence[str] = COLUMNS,
    linked: bool | None = None,
) -> World:
    fake = make_fake(wallet_balance=wallet)
    async with engine.begin() as conn:
        account = await make_account(conn, mode, host_id=HOST)
        model = await insert_model(conn, status=model_status, label_type=label_type, columns=columns, linked=linked)
        bot = await make_bot(conn, account, mode, model_version=model)
        # Рядок `system_state` створює тригер при вставці акаунта (міграція 0010).
        await conn.execute(
            update(SystemState).where(SystemState.account_id == account).values(last_reconcile_at_ms=FAKE_NOW_MS)
        )
        await conn.execute(instrument_upsert(mode, status="Trading", updated_at_ms=FAKE_NOW_MS))
    world = World(
        engine=engine,
        sessions=async_sessionmaker(engine, expire_on_commit=False),
        fake=fake,
        account=account,
        bot=bot,
        model=model,
        stream=StubStream(account),
        clock=StubClock(),
        lock=StubLock(),
        protection=StubProtection(),
        mode=mode,
        columns=tuple(columns),
    )
    if config:
        await world.limits(risk_limits())
    if snapshot:
        await world.snapshot()
    return world


@pytest_asyncio.fixture
async def gate_engine(migrated_db: URL) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(migrated_db)
    try:
        yield engine
    finally:
        await engine.dispose()
