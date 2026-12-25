"""Рішення 0074: рання зупинка не відкриває hold-out, а друге відкриття — лише для кандидата, відомого до першого."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from app.ml.artifacts import _lgbm_payload
from app.ml.decision import ENTRY_RULE_WARMUP_FOLDS
from app.ml.meta_model import lgbm_journal_params
from app.ml.models import ExperimentTrial, HoldoutOpening
from app.ml.statistics import (
    HOLDOUT_BLOCK_REOPEN,
    HOLDOUT_BLOCK_TREES,
    GateThresholds,
    holdout_blockers,
)
from app.ml.validation import (
    RecordedOpening,
    ResearchSplit,
    _open_holdout,
    build_split,
    record_trial,
)
from tests.ml.holdout_proofs import open_holdout_after_gate
from tests.ml.test_gate_g1 import BTC, ETH, HOUR, _candidate, _line, _model, _paths, _records, _split, _strong_and_junk

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

_LOOSE = GateThresholds(min_trades_per_fold=1, min_oos_trades=1)
_LGBM = _lgbm_payload(lgbm_journal_params())
_CAP = _LGBM["n_estimators"]


async def _open(session: AsyncSession, experiment_id: str, trial_id: int, model: str) -> RecordedOpening:
    return await open_holdout_after_gate(
        session, experiment_id=experiment_id, trial_id=trial_id, model_version=model, thresholds=_LOOSE
    )


async def _openings(session: AsyncSession) -> int:
    return int((await session.execute(select(func.count()).select_from(HoldoutOpening))).scalar_one())


async def _strong(
    session: AsyncSession, experiment_id: str, split: ResearchSplit, name: str, **extra: object
) -> ExperimentTrial:
    """Ще одна сильна спроба: G1 вона проходить, тож відмова можлива лише з причини, яку перевіряє тест."""
    strong_r, _junk_r = _paths(len(split.folds) * 2)
    written = await record_trial(
        session,
        experiment_id=experiment_id,
        split=split,
        state="COMPLETE",
        params={**_candidate(name, split), **extra},
        folds=_records(split, strong_r, meta=True, warmup=ENTRY_RULE_WARMUP_FOLDS),
    )
    stored = await session.get(ExperimentTrial, written.trial_id)
    assert stored is not None
    return stored


async def _raw_opening(
    session: AsyncSession, split: ResearchSplit, *, line: str, experiment_id: str, model: str, result: Any
) -> None:
    await _open_holdout(
        session,
        research_line=line,
        holdout_from_ms=split.holdout_from_ms,
        holdout_to_ms=split.holdout_to_ms,
        experiment_id=experiment_id,
        model_version=model,
        result=result,
    )


async def test_a_trial_with_early_stopping_does_not_open_the_holdout(conn: AsyncConnection) -> None:
    """Допуск відхилив би такий рецепт уже після незворотного відкриття, тож відмова — до G1 і без запису."""
    split = _split()
    async with AsyncSession(bind=conn) as session:
        experiment_id, _strong_id, _junk_id = await _strong_and_junk(session, split)
        model = await _model(conn, experiment_id)
        n_folds = len(split.folds)
        stopped = await _strong(
            session, experiment_id, split, "stopped", lgbm=_LGBM, best_iteration=[_CAP] * (n_folds - 1) + [40]
        )
        broken = await _strong(session, experiment_id, split, "broken", lgbm=_LGBM, best_iteration="200")
        for trial in (stopped, broken):
            with pytest.raises(ValueError, match=HOLDOUT_BLOCK_TREES):
                await _open(session, experiment_id, trial.id, model)
            assert await holdout_blockers(session, experiment_id, trial_id=trial.id) == (HOLDOUT_BLOCK_TREES,)
        assert await _openings(session) == 0
        # Без спроби перевірка експерименту про дерева нічого не каже.
        assert await holdout_blockers(session, experiment_id) == ()
        capped = await _strong(session, experiment_id, split, "capped", lgbm=_LGBM, best_iteration=[_CAP] * n_folds)
        assert await holdout_blockers(session, experiment_id, trial_id=capped.id) == ()
        assert (await _open(session, experiment_id, capped.id, model)).opening_no == 1


async def test_second_opening_only_for_a_candidate_recorded_before_the_first(
    conn: AsyncConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Порядок — за журналом: спроба, дописана після першого відкриття, вже бачила його результат, хоч би що
    показував годинник."""
    split = _split()
    async with AsyncSession(bind=conn) as session:
        experiment_id, strong_id, _junk_id = await _strong_and_junk(session, split)
        model = await _model(conn, experiment_id)
        second_model = await _model(conn, experiment_id)
        known = await _strong(session, experiment_id, split, "known")
        last_known = (await session.execute(select(func.max(ExperimentTrial.id)))).scalar_one()
        opened = await _open(session, experiment_id, strong_id, model)
        first = await session.get(HoldoutOpening, opened.opening_id)
        assert first is not None
        assert first.result is not None
        assert first.result["journal_max_trial_id"] == last_known == known.id
        # Та сама мілісекунда і годинник назад порядку не змінюють.
        for name, clock in (("same-ms", first.opened_at_ms), ("clock-back", first.opened_at_ms - 86_400_000)):
            monkeypatch.setattr("app.ml.validation.now_ms", lambda clock=clock: clock)
            late = await _strong(session, experiment_id, split, name)
            assert late.created_at_ms == clock
            with pytest.raises(ValueError, match=HOLDOUT_BLOCK_REOPEN):
                await _open(session, experiment_id, late.id, second_model)
            assert await holdout_blockers(session, experiment_id, trial_id=late.id) == (HOLDOUT_BLOCK_REOPEN,)
        assert await _openings(session) == 1
        assert await holdout_blockers(session, experiment_id, trial_id=known.id) == ()
        assert (await _open(session, experiment_id, known.id, second_model)).opening_no == 2


async def test_the_same_trial_or_model_does_not_open_the_window_twice(conn: AsyncConnection) -> None:
    split = _split()
    async with AsyncSession(bind=conn) as session:
        experiment_id, strong_id, _junk_id = await _strong_and_junk(session, split)
        other = await _strong(session, experiment_id, split, "other")
        model = await _model(conn, experiment_id)
        second_model = await _model(conn, experiment_id)
        await _open(session, experiment_id, strong_id, model)
        for trial_id, version, reason in ((strong_id, second_model, "спроб"), (other.id, model, "модел")):
            with pytest.raises(ValueError, match=f"{HOLDOUT_BLOCK_REOPEN}.*{reason}"):
                await _open(session, experiment_id, trial_id, version)
        assert await _openings(session) == 1
        assert (await _open(session, experiment_id, other.id, second_model)).opening_no == 2


async def test_an_opening_by_another_line_limits_this_line_too(conn: AsyncConnection) -> None:
    """Відрізок спільний для програми (рішення 0026): перегляд його лінією ETH рахується і для BTC."""
    split = _split()
    async with AsyncSession(bind=conn) as session:
        experiment_id, strong_id, _junk_id = await _strong_and_junk(session, split)
        model = await _model(conn, experiment_id)
        eth = await _line(session, split, research_line=ETH)
        await _raw_opening(
            session,
            split,
            line=ETH,
            experiment_id=eth,
            model=await _model(conn, eth),
            result={"trial_id": -1, "journal_max_trial_id": strong_id},
        )
        late = await _strong(session, experiment_id, split, "late")
        with pytest.raises(ValueError, match=HOLDOUT_BLOCK_REOPEN):
            await _open(session, experiment_id, late.id, model)
        assert await _openings(session) == 1
        assert (await _open(session, experiment_id, strong_id, model)).opening_no == 2


@pytest.mark.parametrize("line", [BTC, ETH], ids=["same-line", "other-line"])
@pytest.mark.parametrize(
    ("shift_from", "shift_to", "overlaps"),
    [(-1, -1, True), (1, 1, True), ("before", 0, False), ("after", 0, False)],
    ids=["hour-earlier", "hour-later", "ends-at-start", "starts-at-end"],
)
async def test_a_partly_opened_window_counts_as_opened(
    conn: AsyncConnection, line: str, shift_from: Any, shift_to: int, overlaps: bool
) -> None:
    """Спільні свічки вже видно, хоч межі вікон різні; вікно впритул спільних свічок не має."""
    split = _split()
    start, end = split.holdout_from_ms, split.holdout_to_ms
    if shift_from == "before":
        window = (start - 24 * HOUR, start)
    elif shift_from == "after":
        window = (end, end + 24 * HOUR)
    else:
        window = (start + shift_from * HOUR, end + shift_to * HOUR)
    async with AsyncSession(bind=conn) as session:
        experiment_id, strong_id, _junk_id = await _strong_and_junk(session, split)
        owner = experiment_id if line == BTC else await _line(session, split, research_line=ETH)
        # Напряму: `_open_holdout` відкриває лише вікно самого експерименту, а рядок міг лишитись від іншої розбивки.
        await session.execute(
            insert(HoldoutOpening).values(
                research_line=line,
                holdout_from_ms=window[0],
                holdout_to_ms=window[1],
                opening_no=1,
                experiment_id=owner,
                model_version=await _model(conn, owner),
                result={"trial_id": -1, "journal_max_trial_id": strong_id},
                opened_at_ms=1,
            )
        )
        late = await _strong(session, experiment_id, split, "late")
        assert await holdout_blockers(session, experiment_id, trial_id=strong_id) == ()
        expected = (HOLDOUT_BLOCK_REOPEN,) if overlaps else ()
        assert await holdout_blockers(session, experiment_id, trial_id=late.id) == expected
        if overlaps:
            with pytest.raises(ValueError, match=HOLDOUT_BLOCK_REOPEN):
                await _open(session, experiment_id, late.id, await _model(conn, experiment_id))
            assert await _openings(session) == 1


@pytest.mark.parametrize("result", [None, {}, {"journal_max_trial_id": None}, {"journal_max_trial_id": "999999999"}])
async def test_a_first_opening_without_the_journal_mark_refuses(
    conn: AsyncConnection, result: dict[str, Any] | None
) -> None:
    split = _split()
    async with AsyncSession(bind=conn) as session:
        experiment_id, strong_id, _junk_id = await _strong_and_junk(session, split)
        await _raw_opening(
            session,
            split,
            line=BTC,
            experiment_id=experiment_id,
            model=await _model(conn, experiment_id),
            result=result,
        )
        with pytest.raises(ValueError, match=HOLDOUT_BLOCK_REOPEN):
            await _open(session, experiment_id, strong_id, await _model(conn, experiment_id))
        assert await _openings(session) == 1


async def test_a_shifted_window_opens_for_new_trials(conn: AsyncConnection) -> None:
    """Прапорець `holdout_opened` діє на всю лінію, тож він не вирішує: нове вікно ніхто не бачив."""
    old = _split()
    new = build_split(
        data_from_ms=0,
        data_to_ms=1900 * HOUR,
        horizon_bars=4,
        count_trades=lambda _start, _end: 1,
        min_train_ms=48 * HOUR,
        test_segment_ms=24 * HOUR,
        test_segment_extended_ms=48 * HOUR,
        min_trades_per_fold=1,
    )
    assert new.holdout_from_ms >= old.holdout_to_ms
    async with AsyncSession(bind=conn) as session:
        experiment_id, strong_id, _junk_id = await _strong_and_junk(session, old)
        await _open(session, experiment_id, strong_id, await _model(conn, experiment_id))
        moved = await _line(session, new)
        trial = await _strong(session, moved, new, "moved")
        assert trial.metrics["holdout_opened"] is True
        assert await holdout_blockers(session, moved, trial_id=trial.id) == ()
        assert (await _open(session, moved, trial.id, await _model(conn, moved))).opening_no == 1
        assert await _openings(session) == 2
