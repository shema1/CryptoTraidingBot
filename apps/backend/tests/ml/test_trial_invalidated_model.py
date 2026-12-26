"""Позначка спроби недійсною після відкриття hold-out зупиняє її модель (T2.32, рішення 0077).

Людина знайшла витік уже після Gate G1: допуск, перенавчання, `CANDIDATE` і `APPROVED` відмовляють без запису, а
допущена модель більше не проходить `require_model_for_start` у жодному режимі. Статус у БД не змінюється.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from app.api.models import AUDIT_ACTION_TRIAL_INVALIDATE
from app.ml import artifacts as artifacts_module
from app.ml.artifacts import (
    GitState,
    ModelNotTradable,
    ModelTrialInvalidated,
    approve_model,
    hash_inputs,
    models_stopped_by,
    promote_to_candidate,
    refusal_reason,
    require_model_for_start,
    retire_model,
)
from app.ml.meta_model import fit_frozen_meta
from app.ml.models import ExperimentTrial, HoldoutOpening, ModelArtifact, TrialInvalidation
from app.ml.statistics import live_corridor
from app.ml.validation import HoldoutLimitError, ResearchLineBusy, _open_holdout, invalidate_trial
from tests.db.dbutil import make_engine
from tests.db.factories import make_mechanical_model
from tests.ml import test_holdout_admission as admission
from tests.ml.test_artifact_status import (
    World,
    _admit,
    _audit,
    _candidate,
    _learning_world,
    _oos_trades,
    _retrain,
    _world,
)
from tests.ml.test_artifacts import learning_books

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

MODES = ("demo", "testnet", "live")


@pytest.fixture(autouse=True)
def _fast_corridor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.ml.artifacts.CORRIDOR_REPLICATES", 20)


async def _mark(session: AsyncSession, trial_id: int) -> int:
    audit = await _audit(session, str(trial_id), confirmed=True, action=AUDIT_ACTION_TRIAL_INVALIDATE)
    return await invalidate_trial(
        session, trial_id=trial_id, audit_id=audit, reason="витік, знайдений після відкриття hold-out"
    )


def _forbid(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    def _called(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError(f"{name} не мав виконуватись")

    monkeypatch.setattr(artifacts_module, name, _called)


def _mark_while_waiting(
    monkeypatch: pytest.MonkeyPatch, lock: str, session: AsyncSession, trial_id: int, events: list[str]
) -> None:
    """Позначка, закомічена саме тоді, коли запис чекав lock лінії: перевірка до lock її ще не бачила."""

    async def _waited(_session: AsyncSession, _line: str) -> None:
        events.append("lock")
        await _mark(session, trial_id)

    monkeypatch.setattr(artifacts_module, lock, _waited)


async def _row(session: AsyncSession, version: str) -> ModelArtifact:
    row = await session.get(ModelArtifact, version, populate_existing=True)
    assert row is not None
    return row


async def _retrained(session: AsyncSession, evidence: str) -> list[str]:
    stmt = select(ModelArtifact.model_version).where(ModelArtifact.validated_by == evidence)
    return list((await session.execute(stmt)).scalars())


async def _admitted(session: AsyncSession, root: Path, *, tag: str) -> tuple[World, str]:
    """Записаний успішний допуск і перенавчена модель у `TRAINED`."""
    world = await _world(session, root, version=f"lgbm-meta-2026-12-26-{tag}1")
    assert (await _admit(session, world)).passed is True
    return world, await _candidate(session, root, world, version=f"lgbm-meta-2026-12-26-{tag}2", dirty=False)


async def _approved(session: AsyncSession, root: Path, *, tag: str) -> tuple[World, str]:
    world, model = await _admitted(session, root, tag=tag)
    await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
    await approve_model(session, model_version=model, confirmed_audit_id=await _audit(session, model, confirmed=True))
    return world, model


async def _another_trial(session: AsyncSession, experiment_id: str) -> int:
    inserted = await session.execute(
        insert(ExperimentTrial)
        .values(
            experiment_id=experiment_id,
            trial_no=2,
            state="FAILED",
            params={},
            oos_results=[],
            oos_entry_ms=[],
            metrics={},
        )
        .returning(ExperimentTrial.id)
    )
    return int(inserted.scalar_one())


# ---------------------------------------------------------------- допуск


async def test_a_trial_marked_after_the_opening_gets_no_admission(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await admission._meta_world(session, tmp_path, version="lgbm-meta-2026-12-26-011")
        await _mark(session, world.trial_id)
        # Відмова — до розрахунку: недійсна спроба запечатаного вікна не «дивиться».
        _forbid(monkeypatch, "_holdout_reports")
        with pytest.raises(ModelTrialInvalidated):
            await admission._record(conn, world.opening_id, world.books)
        assert "admission" not in await admission._stored_result(session, world.opening_id)


async def test_a_mark_set_while_the_admission_is_computed_leaves_no_admission(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Розрахунок іде без lock, тож позначка може з'явитися під час нього: запис перевіряє її ще раз під lock."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await admission._meta_world(session, tmp_path, version="lgbm-meta-2026-12-26-021")

        async def marked_meanwhile(*_args: Any, **_kwargs: Any) -> None:
            # Звіти не потрібні: відмова має бути до їх оцінки.
            async with admission.admission_sessions(conn)() as other, other.begin():
                await _mark(other, world.trial_id)

        monkeypatch.setattr(artifacts_module, "_holdout_reports", marked_meanwhile)
        with pytest.raises(ModelTrialInvalidated):
            await admission._record(conn, world.opening_id, world.books)
        assert "admission" not in await admission._stored_result(session, world.opening_id)


async def test_a_mark_does_not_return_a_spent_opening(conn: AsyncConnection, tmp_path: Path) -> None:
    """Hold-out уже бачили: позначка не звільняє номер відкриття, третього відкриття відрізка не буде."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, _model = await _admitted(session, tmp_path, tag="06")
        await _mark(session, world.trial_id)
        window: dict[str, Any] = {
            "research_line": world.symbol,
            "holdout_from_ms": world.split.holdout_from_ms,
            "holdout_to_ms": world.split.holdout_to_ms,
            "experiment_id": world.experiment_id,
            "model_version": world.evidence,
        }
        assert (await _open_holdout(session, **window)).opening_no == 2
        with pytest.raises(HoldoutLimitError):
            await _open_holdout(session, **window)
        numbers = (await session.execute(select(HoldoutOpening.opening_no).order_by(HoldoutOpening.opening_no))).all()
        assert [item.opening_no for item in numbers] == [1, 2]


# ---------------------------------------------------------------- перенавчання


async def test_a_marked_trial_is_not_retrained(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    books, _split = learning_books()
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world = await _world(session, tmp_path, version="rule-only-2026-12-26-011", label_type="rule_only")
        assert (await _admit(session, world, data_hash=hash_inputs(books, None))).passed is True
        await _mark(session, world.trial_id)
        before = set(os.listdir(tmp_path))
        _forbid(monkeypatch, "hash_inputs")
        with pytest.raises(ModelTrialInvalidated):
            await _retrain(session, books, world.evidence, tmp_path, at_ms=world.split.data_to_ms)
        assert set(os.listdir(tmp_path)) == before
        assert await _retrained(session, world.evidence) == []


async def test_a_mark_set_while_the_recipe_is_retrained_leaves_no_model(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lock лінії — лише після обох навчань і до файлу артефакту: на час навчання позначка його не чекає."""
    monkeypatch.setattr("app.ml.artifacts.read_git_state", lambda _root: GitState(commit="def456", dirty=False))
    books, split = learning_books()
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, _fit = await _learning_world(session, tmp_path, books, split, version="lgbm-meta-2026-12-26-071")
        await _admit(session, world)
        events: list[str] = []

        def _fitted(*args: Any, **kwargs: Any) -> Any:
            events.append("fit")
            return fit_frozen_meta(*args, **kwargs)

        monkeypatch.setattr(artifacts_module, "fit_frozen_meta", _fitted)
        _mark_while_waiting(monkeypatch, "_lock_line", session, world.trial_id, events)
        before = set(os.listdir(tmp_path))
        with pytest.raises(ModelTrialInvalidated):
            await _retrain(session, books, world.evidence, tmp_path, at_ms=split.data_to_ms)
        assert events == ["fit", "fit", "lock"]
        assert set(os.listdir(tmp_path)) == before
        assert await _retrained(session, world.evidence) == []


# ---------------------------------------------------------------- CANDIDATE і APPROVED


async def test_a_marked_trial_does_not_become_a_candidate(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="03")
        await _mark(session, world.trial_id)
        _forbid(monkeypatch, "live_corridor")
        with pytest.raises(ModelTrialInvalidated):
            await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
        row = await _row(session, model)
        assert (row.status, row.live_corridor) == ("TRAINED", None)
        assert row.metadata_json["status"] == "TRAINED"


async def test_a_mark_set_while_the_corridor_is_computed_gives_no_candidate(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="08")
        events: list[str] = []

        def _corridor(*args: Any, **kwargs: Any) -> Any:
            events.append("corridor")
            return live_corridor(*args, **kwargs)

        monkeypatch.setattr(artifacts_module, "live_corridor", _corridor)
        _mark_while_waiting(monkeypatch, "_lock_line", session, world.trial_id, events)
        with pytest.raises(ModelTrialInvalidated):
            await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
        assert events == ["corridor", "lock"]
        row = await _row(session, model)
        assert (row.status, row.live_corridor) == ("TRAINED", None)


@pytest.mark.parametrize("while_waiting", [False, True], ids=["before", "while-waiting-for-the-lock"])
async def test_a_trial_marked_after_the_candidate_is_not_approved(
    conn: AsyncConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, while_waiting: bool
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="04")
        await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
        audit = await _audit(session, model, confirmed=True)
        events: list[str] = []
        if while_waiting:
            _mark_while_waiting(monkeypatch, "_lock_line_bounded", session, world.trial_id, events)
        else:
            await _mark(session, world.trial_id)
        with pytest.raises(ModelTrialInvalidated):
            await approve_model(session, model_version=model, confirmed_audit_id=audit)
        assert events == (["lock"] if while_waiting else [])
        row = await _row(session, model)
        assert (row.status, row.confirmed_audit_id, row.metadata_json["status"]) == ("CANDIDATE", None, "CANDIDATE")


async def test_an_admitted_model_of_a_marked_trial_opens_no_new_entries(conn: AsyncConnection, tmp_path: Path) -> None:
    """Старт, `MODEL_SWAP` і `RiskGate` питають одну функцію. Статус лишається, а зняти модель у `RETIRED` можна."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="05")
        await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
        await require_model_for_start(session, model_version=model, mode="demo")
        audit = await _audit(session, model, confirmed=True)
        await approve_model(session, model_version=model, confirmed_audit_id=audit)
        for mode in MODES:
            await require_model_for_start(session, model_version=model, mode=mode)
        await _mark(session, world.trial_id)
        for mode in MODES:
            with pytest.raises(ModelTrialInvalidated) as refused:
                await require_model_for_start(session, model_version=model, mode=mode)
            assert refused.value.trial_id == world.trial_id
            assert refusal_reason(refused.value) == "trial_invalidated"
        assert (await _row(session, model)).status == "APPROVED"
        await retire_model(session, model_version=model)


async def test_a_mark_after_the_candidate_stops_the_demo_model(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="09")
        await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
        await _mark(session, world.trial_id)
        for mode in ("demo", "testnet"):
            with pytest.raises(ModelTrialInvalidated):
                await require_model_for_start(session, model_version=model, mode=mode)


async def test_a_mark_of_another_trial_does_not_stop_the_model(conn: AsyncConnection, tmp_path: Path) -> None:
    """Позначка діє на одну спробу: інша спроба того самого експерименту моделі не зупиняє (рішення 0077)."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="10")
        other = await _another_trial(session, world.experiment_id)
        await _mark(session, other)
        await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
        audit = await _audit(session, model, confirmed=True)
        await approve_model(session, model_version=model, confirmed_audit_id=audit)
        for mode in MODES:
            row = await require_model_for_start(session, model_version=model, mode=mode)
            assert row.model_version == model
        assert await models_stopped_by(session, trial_id=other) == ()


async def test_the_mark_names_the_models_it_stopped(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, approved = await _approved(session, tmp_path, tag="11")
        candidate = await _candidate(session, tmp_path, world, version="lgbm-meta-2026-12-26-113", dirty=False)
        await promote_to_candidate(session, model_version=candidate, oos_trades=_oos_trades(world))
        retired = await _candidate(session, tmp_path, world, version="lgbm-meta-2026-12-26-114", dirty=False)
        await promote_to_candidate(session, model_version=retired, oos_trades=_oos_trades(world))
        await retire_model(session, model_version=retired)
        await _candidate(session, tmp_path, world, version="lgbm-meta-2026-12-26-115", dirty=False)
        assert await models_stopped_by(session, trial_id=world.trial_id) == ()
        await _mark(session, world.trial_id)
        assert await models_stopped_by(session, trial_id=world.trial_id) == (approved, candidate)


# ---------------------------------------------------------------- зв'язок моделі зі спробою

_Metadata = Callable[[dict[str, Any]], dict[str, Any]]


def _metrics(value: Any) -> _Metadata:
    return lambda meta: {**meta, "metrics": {**meta["metrics"], "g1_trial_id": value}}


def _opening_id(value: Any) -> _Metadata:
    return lambda meta: {**meta, "validated_opening_id": value}


@pytest.mark.parametrize(
    "change",
    [
        _opening_id(None),
        _opening_id("1"),
        _opening_id(True),
        _opening_id([1]),
        _opening_id(2**63),
        _opening_id(2**63 - 1),
        _metrics(None),
        _metrics("1"),
        _metrics(1.0),
        _metrics(2**63 - 1),
        lambda meta: {**meta, "metrics": "g1_trial_id"},
        lambda meta: {key: value for key, value in meta.items() if key != "metrics"},
    ],
    ids=[
        "no-opening",
        "opening-text",
        "opening-bool",
        "opening-list",
        "opening-over-bigint",
        "opening-unknown",
        "no-trial",
        "trial-text",
        "trial-float",
        "trial-differs",
        "metrics-text",
        "no-metrics",
    ],
)
async def test_a_broken_link_in_the_model_stops_it_in_every_mode(
    conn: AsyncConnection, tmp_path: Path, change: _Metadata
) -> None:
    """За зіпсованим зв'язком позначки не видно, тож модель не торгує (fail-closed), а не вважається дійсною."""
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        _, model = await _approved(session, tmp_path, tag="12")
        meta = dict((await _row(session, model)).metadata_json)
        await session.execute(
            update(ModelArtifact).where(ModelArtifact.model_version == model).values(metadata_json=change(meta))
        )
        await _assert_not_tradable(session, model)


@pytest.mark.parametrize("trial", [None, "1", True, 1.5, 2**64, 2**63 - 1], ids=str)
async def test_a_broken_trial_of_the_opening_stops_the_model_in_every_mode(
    conn: AsyncConnection, tmp_path: Path, trial: Any
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _approved(session, tmp_path, tag="13")
        result = await admission._stored_result(session, world.opening_id)
        await session.execute(
            update(HoldoutOpening)
            .where(HoldoutOpening.id == world.opening_id)
            .values(result={**result, "trial_id": trial})
        )
        await _assert_not_tradable(session, model)


async def test_an_opening_of_another_model_or_experiment_stops_the_model(
    owner_conn: AsyncConnection, tmp_path: Path
) -> None:
    """Від власника БД: роль застосунку у відкритті змінює лише `result`."""
    async with AsyncSession(bind=owner_conn, expire_on_commit=False) as session:
        world, model = await _approved(session, tmp_path, tag="14")
        foreign = await _world(session, tmp_path, version="lgbm-meta-2026-12-26-149", opened=False)

        async def _opening(**values: Any) -> None:
            await session.execute(update(HoldoutOpening).where(HoldoutOpening.id == world.opening_id).values(values))

        await _opening(model_version=foreign.evidence)
        await _assert_not_tradable(session, model)
        await _opening(model_version=world.evidence, experiment_id=foreign.experiment_id)
        await _assert_not_tradable(session, model)
        # Спроба чужого експерименту в обох записах: ідентифікатори збігаються, але це не спроба цієї моделі.
        await _opening(experiment_id=world.experiment_id)
        result = await admission._stored_result(session, world.opening_id)
        await _opening(result={**result, "trial_id": foreign.trial_id})
        meta = dict((await _row(session, model)).metadata_json)
        await session.execute(
            update(ModelArtifact)
            .where(ModelArtifact.model_version == model)
            .values(metadata_json=_metrics(foreign.trial_id)(meta))
        )
        await _assert_not_tradable(session, model)


async def _assert_not_tradable(session: AsyncSession, model: str) -> None:
    for mode in MODES:
        with pytest.raises(ModelNotTradable, match="не зв'язана") as refused:
            await require_model_for_start(session, model_version=model, mode=mode)
        assert refusal_reason(refused.value) == "model_not_tradable"


async def test_a_model_without_an_admission_trades_only_outside_live(conn: AsyncConnection, tmp_path: Path) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        _, model = await _approved(session, tmp_path, tag="15")
        meta = dict((await _row(session, model)).metadata_json)

        async def _values(metadata: dict[str, Any]) -> None:
            await session.execute(
                update(ModelArtifact)
                .where(ModelArtifact.model_version == model)
                .values(validated_by=None, metadata_json=metadata)
            )

        # Зник лише стовпець БД, а метадані допуск пам'ятають: це зламаний зв'язок, а не модель без допуску.
        await _values(meta)
        await _assert_not_tradable(session, model)
        await _values({**meta, "validated_by": None, "validated_opening_id": None})
        for mode in ("demo", "testnet"):
            await require_model_for_start(session, model_version=model, mode=mode)
        with pytest.raises(ModelNotTradable, match="без допуску"):
            await require_model_for_start(session, model_version=model, mode="live")


async def test_a_mechanical_model_needs_no_trial(conn: AsyncConnection) -> None:
    model = await make_mechanical_model(conn)
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        for mode in ("demo", "testnet"):
            await require_model_for_start(session, model_version=model, mode=mode)
        with pytest.raises(ModelNotTradable, match="механічний"):
            await require_model_for_start(session, model_version=model, mode="live")


# ---------------------------------------------------------------- lock лінії зайнятий дослідженням


_BUSY_LINE_KEY = 20_261_226


@asynccontextmanager
async def _line_busy(url: URL, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """Друге з'єднання тримає lock лінії, як дослідження на час навчання. Ключ — окремий: справжній уже взяла
    транзакція тесту, коли створювала експеримент, а всі дані тесту живуть у ній одній."""
    monkeypatch.setattr("app.ml.validation.LINE_LOCK_TIMEOUT_MS", 100)
    monkeypatch.setattr("app.ml.validation._line_key", lambda _line: _BUSY_LINE_KEY)
    engine = make_engine(url)
    try:
        async with engine.connect() as holder, holder.begin():
            await holder.execute(select(func.pg_advisory_xact_lock(_BUSY_LINE_KEY)))
            yield
    finally:
        await engine.dispose()


async def test_a_mark_does_not_wait_for_the_research_and_leaves_nothing(
    conn: AsyncConnection, migrated_db: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="16")
        await session.execute(text("SET LOCAL lock_timeout = 7000"))
        async with _line_busy(migrated_db, monkeypatch):
            with pytest.raises(ResearchLineBusy):
                await _mark(session, world.trial_id)
            # Транзакція жива, її власний тайм-аут повернувся, позначки немає.
            assert await session.scalar(text("SELECT current_setting('lock_timeout')")) == "7s"
            assert await session.scalar(select(func.count()).select_from(TrialInvalidation)) == 0
        await _mark(session, world.trial_id)
        assert await session.scalar(text("SELECT current_setting('lock_timeout')")) == "7s"
        with pytest.raises(ModelTrialInvalidated):
            await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))


async def test_an_approval_does_not_wait_for_the_research_and_leaves_nothing(
    conn: AsyncConnection, migrated_db: URL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with AsyncSession(bind=conn, expire_on_commit=False) as session:
        world, model = await _admitted(session, tmp_path, tag="17")
        await promote_to_candidate(session, model_version=model, oos_trades=_oos_trades(world))
        audit = await _audit(session, model, confirmed=True)
        async with _line_busy(migrated_db, monkeypatch):
            with pytest.raises(ResearchLineBusy):
                await approve_model(session, model_version=model, confirmed_audit_id=audit)
        row = await _row(session, model)
        assert (row.status, row.confirmed_audit_id) == ("CANDIDATE", None)
        await approve_model(session, model_version=model, confirmed_audit_id=audit)
        assert (await _row(session, model)).status == "APPROVED"
