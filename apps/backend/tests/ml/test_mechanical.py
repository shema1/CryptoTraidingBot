"""Механічний артефакт `rule_only` лише для Demo/Testnet (T5.18, рішення 0065, ТЗ §13).

Demo і Testnet його приймають, Live — ні за жодного статусу. Він не стає `CANDIDATE`/`APPROVED`, не пише в журнал
спроб. Обмеження БД перевіряються окремо від коду: кожен рубіж тримається сам.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.engine import URL
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

import app.ml.artifacts as artifacts
import app.ml.mechanical as mechanical
from app.api.models import AUDIT_ACTION_MODEL_APPROVE
from app.exchange.types import PositionSide
from app.jobs.drift import models_to_check
from app.ml.artifacts import (
    ArtifactError,
    GitState,
    LoadedModel,
    ModelNotTradable,
    accept_primary,
    approve_model,
    create_mechanical_model,
    load_model,
    load_registered_model,
    promote_to_candidate,
    register_model,
    require_model_for_start,
    retire_model,
    retrain_registered_recipe,
    warm_up_model,
    write_artifact,
)
from app.ml.features import feature_columns
from app.ml.models import MODEL_MECHANICAL, ModelArtifact, is_mechanical
from app.ml.research_summary import journal_header
from app.ml.statistics import GateThresholds, preview_gate_g1
from app.ml.strategy import BREAKOUT, DERIVATIVE_CANDIDATES, EMA_CROSS, StrategySpec
from app.ml.trade_sim import TargetParams
from app.risk.costs import CostModel
from app.trading.models import Bot
from tests.db.factories import make_account, make_audit, make_bot, make_mechanical_model, make_model, model_values
from tests.ml.holdout_proofs import open_holdout_after_gate
from tests.ml.test_artifacts import _metadata
from tests.ml.test_gate_g1 import _model, _split, _strong_and_junk

BTC = "BTC/USDT:USDT"
LOOSE = GateThresholds(min_trades_per_fold=1, min_oos_trades=1)
CLEAN = GitState(commit="a1b2c3d", dirty=False)
DIRTY = GitState(commit="a1b2c3d", dirty=True)

integration = pytest.mark.integration


@pytest.fixture
def clean_git(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(artifacts, "read_git_state", lambda _root: CLEAN)


@pytest_asyncio.fixture
async def sessions(conn: AsyncConnection) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


async def _create(
    sessions: async_sessionmaker[AsyncSession], root: Path, spec: StrategySpec = EMA_CROSS, symbol: str = BTC
) -> str:
    return await create_mechanical_model(sessions, spec=spec, trade_symbol=symbol, root=root)


def _directories(root: Path) -> list[str]:
    return [path.name for path in root.iterdir()]


async def _loaded(sessions: async_sessionmaker[AsyncSession], version: str) -> LoadedModel:
    async with sessions() as session:
        return await load_registered_model(session, version)


async def _count(conn: AsyncConnection, table: Any) -> int:
    return int((await conn.execute(select(func.count()).select_from(table))).scalar_one())


# --- створення ---


@integration
@pytest.mark.asyncio
@pytest.mark.parametrize("spec", [EMA_CROSS, BREAKOUT], ids=lambda spec: spec.name)
async def test_created_model_is_mechanical_and_has_no_research_evidence(
    conn: AsyncConnection,
    sessions: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    clean_git: None,
    spec: StrategySpec,
) -> None:
    version = await _create(sessions, tmp_path, spec)
    assert version.startswith(f"mechanical-{spec.name}-")
    row = (await conn.execute(select(ModelArtifact.__table__).where(ModelArtifact.model_version == version))).one()
    assert (row.status, row.label_type, row.algorithm, row.timeframe) == (MODEL_MECHANICAL, "rule_only", "rule", "1h")
    assert (row.experiment_id, row.validated_by, row.live_corridor, row.confirmed_audit_id) == (None, None, None, None)
    meta = row.metadata_json
    assert meta["mechanical"] is True
    assert (meta["n_trials_total"], meta["metrics"], meta["train_range_ms"]) == (None, {}, None)
    assert meta["reproducibility"]["data_hash"] is None
    assert meta["primary_strategy"] == spec.metadata()
    # Значення за замовчуванням проєкту: підбору немає.
    assert artifacts.target_params_of(meta) == TargetParams()
    assert artifacts.cost_model_of(meta) == CostModel()
    assert tuple(meta["recipe"]["feature_columns"]) == feature_columns(())
    assert json.loads((tmp_path / version / "model_metadata.json").read_text())["mechanical"] is True


async def _journal(conn: AsyncConnection) -> list[tuple[int, str]]:
    """Кількість і вміст рядків журналу досліджень: незмінність N — ще не незмінність журналу."""
    digest = text("md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), ''))")
    content = []
    for table in ("experiments", "experiment_trials", "trial_invalidations", "holdout_openings", "drift_checks"):
        row = (await conn.execute(select(func.count(), digest).select_from(text(f"{table} t")))).one()
        content.append((int(row[0]), str(row[1])))
    return content


@integration
@pytest.mark.asyncio
async def test_whole_life_leaves_the_journal_g1_and_holdout_untouched(
    conn: AsyncConnection, sessions: async_sessionmaker[AsyncSession], tmp_path: Path, clean_git: None
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        experiment, trial, _ = await _strong_and_junk(session, _split())
        real = await _model(conn, experiment)
        await session.flush()
        gate: dict[str, Any] = {"experiment_id": experiment, "trial_id": trial, "thresholds": LOOSE}
        journal, g1 = await _journal(conn), await preview_gate_g1(session, **gate)
        header = await journal_header(sessions)

        version = await _create(sessions, tmp_path)
        assert version != await _create(sessions, tmp_path)
        accept_primary(await _loaded(sessions, version), PositionSide.LONG, mode="demo")
        with pytest.raises(ValueError, match="експерименту"):
            await open_holdout_after_gate(session, model_version=version, **gate)
        async with sessions() as other, other.begin():
            await retire_model(other, model_version=version)
        with pytest.raises(ValueError, match="експерименту"):
            await open_holdout_after_gate(session, model_version=version, **gate)

        assert await _journal(conn) == journal
        assert await journal_header(sessions) == header
        assert repr(await preview_gate_g1(session, **gate)) == repr(g1)
        # Відкриття справжньої моделі лишилось першим: жодного не витрачено.
        assert (await open_holdout_after_gate(session, model_version=real, **gate)).opening_no == 1


@integration
@pytest.mark.asyncio
async def test_drift_check_skips_it(conn: AsyncConnection, sessions: async_sessionmaker[AsyncSession]) -> None:
    version = await make_mechanical_model(conn)
    await make_bot(conn, await make_account(conn, "demo"), "demo", status="RUNNING", model_version=version)
    async with sessions() as session:
        checked, skipped = await models_to_check(session)
    assert version not in checked
    assert version in skipped


@integration
@pytest.mark.asyncio
async def test_ordinary_model_keeps_sql_null_corridor_and_no_mark(
    conn: AsyncConnection, sessions: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    version = "rule-only-2026-12-22-001"
    meta = {**_metadata(label_type="rule_only", version=version), "experiment_id": None}
    write_artifact(tmp_path / version, meta, booster=None, calibrator=None)
    async with sessions() as session, session.begin():
        await register_model(session, tmp_path / version)
    query = "SELECT status, live_corridor IS NULL, metadata_json ? 'mechanical' FROM models WHERE model_version = :v"
    assert tuple((await conn.execute(text(query), {"v": version})).one()) == ("TRAINED", True, False)


@integration
@pytest.mark.asyncio
async def test_uncommitted_code_gives_no_mechanical_model(
    conn: AsyncConnection,
    sessions: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(artifacts, "read_git_state", lambda _root: DIRTY)
    before = await _count(conn, ModelArtifact)
    with pytest.raises(ArtifactError, match="git_dirty"):
        await _create(sessions, tmp_path)
    assert await _count(conn, ModelArtifact) == before
    assert _directories(tmp_path) == []


@integration
@pytest.mark.asyncio
@pytest.mark.parametrize("spec", [*DERIVATIVE_CANDIDATES, StrategySpec(name="ema_cross", fast=5, slow=9)])
async def test_only_catalog_rules_are_accepted(
    sessions: async_sessionmaker[AsyncSession], tmp_path: Path, clean_git: None, spec: StrategySpec
) -> None:
    with pytest.raises(ArtifactError, match="кандидата"):
        await _create(sessions, tmp_path, spec)
    assert _directories(tmp_path) == []


@integration
@pytest.mark.asyncio
async def test_failed_insert_leaves_no_directory(
    sessions: async_sessionmaker[AsyncSession], tmp_path: Path, clean_git: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*_args: Any, **_kwargs: Any) -> str:
        raise OSError("db is gone")

    monkeypatch.setattr(artifacts, "_insert_model", broken)
    with pytest.raises(OSError, match="db is gone"):
        await _create(sessions, tmp_path)
    assert _directories(tmp_path) == []


# --- режими ---


@integration
@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["demo", "testnet"])
async def test_demo_and_testnet_accept_it(
    sessions: async_sessionmaker[AsyncSession], tmp_path: Path, clean_git: None, mode: str
) -> None:
    version = await _create(sessions, tmp_path)
    async with sessions() as session:
        assert (await require_model_for_start(session, model_version=version, mode=mode)).model_version == version
    loaded = await _loaded(sessions, version)
    warm_up_model(loaded, None, mode=mode, columns=feature_columns(()))
    assert accept_primary(loaded, PositionSide.SHORT, mode=mode) is PositionSide.SHORT


@integration
@pytest.mark.asyncio
async def test_live_refuses_it_at_start_warm_up_and_entry(
    sessions: async_sessionmaker[AsyncSession], tmp_path: Path, clean_git: None
) -> None:
    version = await _create(sessions, tmp_path)
    async with sessions() as session:
        with pytest.raises(ModelNotTradable, match="механічний"):
            await require_model_for_start(session, model_version=version, mode="live")
    loaded = await _loaded(sessions, version)
    with pytest.raises(ModelNotTradable, match="механічний"):
        warm_up_model(loaded, None, mode="live", columns=feature_columns(()))
    with pytest.raises(ModelNotTradable, match="механічний"):
        accept_primary(loaded, PositionSide.LONG, mode="live")


@pytest.mark.parametrize("mode", ["demo", "testnet", "live"])
@pytest.mark.parametrize(
    ("status", "label_type", "mark"),
    [
        ("APPROVED", "rule_only", {"mechanical": True}),
        ("CANDIDATE", "rule_only", {"mechanical": True}),
        ("APPROVED", "rule_only", {"mechanical": False}),
        ("APPROVED", "rule_only", {"mechanical": None}),
        ("MECHANICAL", "rule_only", {}),
        ("MECHANICAL", "rule_only", {"mechanical": "true"}),
        ("MECHANICAL", "meta", {"mechanical": True}),
        ("RETIRED", "rule_only", {"mechanical": True}),
    ],
)
def test_mark_and_status_that_disagree_trade_nowhere(
    mode: str, status: str, label_type: str, mark: dict[str, Any]
) -> None:
    # БД такий рядок не пропускає (CHECK); код відмовляє і без неї.
    with pytest.raises(ModelNotTradable):
        artifacts._require_mode_accepts(mode, status=status, label_type=label_type, metadata=mark)


def test_mark_is_any_presence_of_the_key() -> None:
    assert is_mechanical({"mechanical": True})
    assert is_mechanical({"mechanical": False})
    assert not is_mechanical({"status": "APPROVED"})


# --- переходи ---


@integration
@pytest.mark.asyncio
async def test_it_never_becomes_candidate_or_approved(
    conn: AsyncConnection, sessions: async_sessionmaker[AsyncSession], tmp_path: Path, clean_git: None
) -> None:
    version = await _create(sessions, tmp_path)
    audit = await make_audit(conn, AUDIT_ACTION_MODEL_APPROVE, target=version)
    async with sessions() as session:
        # Причина — саме механічність, а не статус чи брак доказів.
        for attempt in (
            promote_to_candidate(session, model_version=version, oos_trades=()),
            approve_model(session, model_version=version, confirmed_audit_id=audit),
            retrain_registered_recipe(session, (), validation_version=version, root=tmp_path),
            register_model(session, tmp_path / version),
        ):
            with pytest.raises(ArtifactError, match="механічний артефакт"):
                await attempt


@integration
@pytest.mark.asyncio
async def test_retired_it_trades_nowhere_and_keeps_the_mark(
    conn: AsyncConnection, sessions: async_sessionmaker[AsyncSession], tmp_path: Path, clean_git: None
) -> None:
    version = await _create(sessions, tmp_path)
    async with sessions() as session, session.begin():
        await retire_model(session, model_version=version)
    row = (
        await conn.execute(
            select(ModelArtifact.status, ModelArtifact.metadata_json).where(ModelArtifact.model_version == version)
        )
    ).one()
    assert (row.status, row.metadata_json["mechanical"]) == ("RETIRED", True)
    for mode in ("demo", "testnet", "live"):
        async with sessions() as session:
            with pytest.raises(ModelNotTradable):
                await require_model_for_start(session, model_version=version, mode=mode)


@integration
@pytest.mark.asyncio
async def test_a_marked_file_is_not_registered_as_a_research_model(
    sessions: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    version = "rule-only-2026-12-22-001"
    directory = tmp_path / version
    directory.mkdir()
    meta = {**_metadata(label_type="rule_only", version=version), "mechanical": True, "artifact_dir": str(directory)}
    (directory / "model_metadata.json").write_text(json.dumps(meta))
    async with sessions() as session:
        with pytest.raises(ArtifactError, match="механічн"):
            await register_model(session, directory)


def test_mark_and_mechanical_status_go_together_in_files(tmp_path: Path) -> None:
    unmarked = {**_metadata(label_type="rule_only", version="a"), "status": MODEL_MECHANICAL}
    with pytest.raises(ArtifactError):
        write_artifact(tmp_path / "a", unmarked, booster=None, calibrator=None)
    directory = tmp_path / "b"
    directory.mkdir()
    marked = {**_metadata(label_type="rule_only", version="b"), "mechanical": False}
    (directory / "model_metadata.json").write_text(json.dumps(marked))
    with pytest.raises(ArtifactError, match="позначка"):
        load_model(directory)


# --- обмеження БД ---


def _mechanical_values(version: str, **overrides: Any) -> dict[str, Any]:
    values = model_values(
        version,
        status=MODEL_MECHANICAL,
        label_type="rule_only",
        algorithm="rule",
        artifact_path=None,
        metadata_json={"mechanical": True},
    )
    values.update(overrides)
    return values


@integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "constraint"),
    [
        ({"label_type": "meta", "artifact_path": "models/x/model.txt"}, "ck_models_mechanical_contents"),
        ({"git_dirty": True}, "ck_models_mechanical_contents"),
        ({"live_corridor": {"n_trades": [1]}}, "ck_models_mechanical_contents"),
        ({"metadata_json": {}}, "ck_models_mechanical_contents"),
        ({"metadata_json": {"mechanical": None}}, "ck_models_mechanical_"),
        ({"metadata_json": {"mechanical": False}}, "ck_models_mechanical_"),
        ({"status": "TRAINED"}, "ck_models_mechanical_mark"),
        ({"status": "CANDIDATE", "live_corridor": {"n_trades": [1]}}, "ck_models_mechanical_"),
        ({"status": "TRAINED", "metadata_json": {"mechanical": False}}, "ck_models_mechanical_"),
    ],
)
async def test_db_refuses_a_malformed_mechanical_row(
    conn: AsyncConnection, overrides: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(IntegrityError) as refused:
        async with conn.begin_nested():
            await conn.execute(insert(ModelArtifact).values(_mechanical_values("mechanical-bad", **overrides)))
    assert constraint in str(refused.value.orig)


@integration
@pytest.mark.asyncio
async def test_db_keeps_the_mark_and_allows_only_retirement(conn: AsyncConnection) -> None:
    await conn.execute(insert(ModelArtifact).values(_mechanical_values("mechanical-db")))
    ordinary = await make_model(conn)
    row = update(ModelArtifact).where(ModelArtifact.model_version == "mechanical-db")
    for statement in (
        # Одним записом зняти позначку й поставити торговий статус.
        row.values(status="CANDIDATE", live_corridor={"n_trades": [1]}, metadata_json={}),
        row.values(status="TRAINED", metadata_json={}),
        row.values(metadata_json={}),
        update(ModelArtifact)
        .where(ModelArtifact.model_version == ordinary)
        .values(
            status=MODEL_MECHANICAL, label_type="rule_only", artifact_path=None, metadata_json={"mechanical": True}
        ),
    ):
        with pytest.raises(IntegrityError, match="models:"):
            async with conn.begin_nested():
                await conn.execute(statement)
    await conn.execute(row.values(status="RETIRED"))
    with pytest.raises(IntegrityError):
        async with conn.begin_nested():
            await conn.execute(row.values(status=MODEL_MECHANICAL))
    # Склад тримається і після зняття: рядок не стане доказом дослідження.
    with pytest.raises(IntegrityError, match="mechanical_contents"):
        async with conn.begin_nested():
            await conn.execute(row.values(live_corridor={"n_trades": [1]}))


@integration
@pytest.mark.asyncio
async def test_db_never_gives_a_mechanical_model_to_a_live_bot(conn: AsyncConnection) -> None:
    await conn.execute(insert(ModelArtifact).values(_mechanical_values("mechanical-live")))
    account = await make_account(conn, "live")
    with pytest.raises(IntegrityError, match="cannot use mechanical model"):
        async with conn.begin_nested():
            await make_bot(conn, account, "live", status="STOPPED", model_version="mechanical-live")
    bot = await make_bot(conn, account, "live", status="STOPPED", model_version=await make_model(conn))
    with pytest.raises(IntegrityError, match="cannot use mechanical model"):
        async with conn.begin_nested():
            await conn.execute(update(Bot).where(Bot.id == bot).values(model_version="mechanical-live"))
    for mode in ("demo", "testnet"):
        other = await make_account(conn, mode)
        await make_bot(conn, other, mode, status="STOPPED", model_version="mechanical-live")


@integration
@pytest.mark.asyncio
async def test_db_guard_never_blocks_stopping_a_live_bot(owner_conn: AsyncConnection) -> None:
    """Навіть якщо механічна модель якось опинилась у Live-бота, пауза, `ERROR` і зупинка проходять (інваріант 6)."""
    conn = owner_conn  # обійти тригери для підготовки може лише власник
    await conn.execute(insert(ModelArtifact).values(_mechanical_values("mechanical-stuck")))
    pending = await make_mechanical_model(conn)
    account = await make_account(conn, "live")
    bot = await make_bot(conn, account, "live", status="STOPPED", model_version=await make_model(conn))
    row = update(Bot).where(Bot.id == bot)
    await conn.execute(text("SET LOCAL session_replication_role = 'replica'"))  # обхід тригерів лише для підготовки
    await conn.execute(row.values(model_version="mechanical-stuck", status="RUNNING", pending_model_version=pending))
    await conn.execute(text("SET LOCAL session_replication_role = 'origin'"))
    await conn.execute(row.values(status="PAUSED", pause_reasons=["MANUAL"]))
    await conn.execute(row.values(pending_model_version=None))
    await conn.execute(row.values(status="RECONCILING"))
    await conn.execute(row.values(status="EMERGENCY_STOP"))
    await conn.execute(row.values(status="ERROR"))
    await conn.execute(row.values(status="STOPPED"))


# --- CLI ---


def test_cli_accepts_only_catalog_rules_and_no_numbers(capsys: pytest.CaptureFixture[str]) -> None:
    for argv in (
        ["create", "--strategy", "funding_extreme", "--symbol", BTC],
        ["create", "--strategy", "ema_cross"],
        ["create", "--strategy", "ema_cross", "--symbol", BTC, "--tp", "3"],
        [],
    ):
        with pytest.raises(SystemExit) as refused:
            mechanical._parse_args(argv)
        assert refused.value.code == 2
    capsys.readouterr()


@integration
def test_cli_creates_a_model_and_reports_refusals(
    migrated_db: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert migrated_db.database is not None
    monkeypatch.setenv("POSTGRES_DB", migrated_db.database)
    monkeypatch.setattr(mechanical, "repo_models_dir", lambda: tmp_path)
    monkeypatch.setattr(artifacts, "read_git_state", lambda _root: CLEAN)
    argv = ["create", "--strategy", "ema_cross", "--symbol", BTC]
    assert mechanical.main(argv) == mechanical.EXIT_OK
    created = [path.name for path in tmp_path.iterdir()]
    assert len(created) == 1
    out = capsys.readouterr()
    assert created[0] in out.out + out.err

    assert mechanical.main([*argv[:-1], "NOPE/USDT:USDT"]) == mechanical.EXIT_ARGS_INVALID
    monkeypatch.setattr(artifacts, "read_git_state", lambda _root: DIRTY)
    assert mechanical.main(argv) == mechanical.EXIT_REFUSED
    monkeypatch.setattr(artifacts, "read_git_state", lambda _root: CLEAN)
    monkeypatch.setenv("POSTGRES_PORT", "1")
    assert mechanical.main(argv) == mechanical.EXIT_DB_UNAVAILABLE
    assert [path.name for path in tmp_path.iterdir()] == created
