"""Калібрування slippage за фактичними fills (ТЗ §5.2.2, T5.8 3/4, рішення 0049 п. 9).

Рядки — `decision_log` `RESULT`/`SLIPPAGE` (писач — цикл бота, `app/trading/slippage.py`). Рішення власника
2026-12-04: рекомендація — лише з Demo і Live (Testnet — окремо, без рекомендації); вхід і time-stop із затримкою
понад `CALIBRATION_MAX_DELAY_MS` (або без затримки) — пізні й у рекомендацію не йдуть; рекомендація лише підвищує
параметри моделі витрат. Затверджена модель не змінюється.
"""

from __future__ import annotations

import json
import uuid
from decimal import Decimal
from typing import Any, cast

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import func, insert, select
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
from structlog.testing import capture_logs

from app.core.config import Settings
from app.ml.models import ModelArtifact
from app.ml.slippage_calibration import (
    CALIBRATION_MAX_DELAY_MS,
    CALIBRATION_MIN_ROWS,
    CalibrationError,
    CalibrationStatus,
    SlippageObservation,
    calibrate,
    calibrate_model,
    calibrate_models,
    calibration_model_versions,
    leg_stats,
    load_observations,
    render_markdown,
    run,
)
from app.risk.costs import CostModel, SlippageLeg
from app.trading.models import DecisionLog
from app.trading.slippage import (
    DETAIL_EXPECTED,
    DETAIL_MODEL_VERSION,
    SlippageKind,
    SlippageRecord,
)
from app.trading.slippage import _details as slippage_details
from tests.db.factories import T0, make_account, make_bot, make_model, make_order

D = Decimal
COSTS = CostModel()  # вхід 0.05·ATR, SL 2× входу = 0.10·ATR, TP 0.05·ATR, bps 0


def _obs(
    kind: SlippageKind,
    actual: str,
    expected: str | None = None,
    *,
    mode: str = "demo",
    delay_ms: int | None = 1_000,
) -> SlippageObservation:
    defaults = {
        SlippageKind.ENTRY: "0.05",
        SlippageKind.TIME_STOP: "0.05",
        SlippageKind.STOP_LOSS: "0.10",
        SlippageKind.TAKE_PROFIT: "0.05",
    }
    return SlippageObservation(
        kind=kind,
        mode=mode,
        actual_atr=D(actual),
        expected_atr=D(expected if expected is not None else defaults[kind]),
        delay_ms=delay_ms,
    )


def _many(kind: SlippageKind, actual: str, count: int = CALIBRATION_MIN_ROWS, **kw: Any) -> list[SlippageObservation]:
    return [_obs(kind, actual, **kw) for _ in range(count)]


def _leg(result: Any, leg: SlippageLeg) -> Any:
    return next(item for item in result.legs if item.stats.leg is leg)


# --- статистика ноги ---


def test_time_stop_rows_belong_to_the_entry_leg_like_the_simulator() -> None:
    stats = leg_stats(
        [_obs(SlippageKind.ENTRY, "0.1"), _obs(SlippageKind.TIME_STOP, "0.3"), _obs(SlippageKind.STOP_LOSS, "1")],
        SlippageLeg.ENTRY,
    )
    assert stats.rows == 2
    assert dict(stats.kinds) == {"ENTRY": 1, "TIME_STOP": 1}
    assert stats.mean_actual_atr == D("0.2")


def test_late_entry_and_time_stop_rows_are_excluded_at_the_boundary() -> None:
    rows = [
        _obs(SlippageKind.ENTRY, "0.1", delay_ms=CALIBRATION_MAX_DELAY_MS),  # рівно межа — ще вчасно
        _obs(SlippageKind.ENTRY, "0.9", delay_ms=CALIBRATION_MAX_DELAY_MS + 1),
        _obs(SlippageKind.TIME_STOP, "0.9", delay_ms=None),  # без затримки — не перевірити, пізній
    ]
    stats = leg_stats(rows, SlippageLeg.ENTRY)
    assert (stats.rows, stats.late) == (1, 2)
    assert stats.mean_actual_atr == D("0.1")
    assert stats.mean_actual_with_late_atr == D("0.633333")  # (0.1 + 0.9 + 0.9) / 3, видно в звіті


def test_stop_and_target_rows_have_no_delay_and_are_never_late() -> None:
    rows = [_obs(SlippageKind.STOP_LOSS, "0.2", delay_ms=None), _obs(SlippageKind.TAKE_PROFIT, "0.1", delay_ms=None)]
    assert (leg_stats(rows, SlippageLeg.STOP).rows, leg_stats(rows, SlippageLeg.STOP).late) == (1, 0)
    assert (leg_stats(rows, SlippageLeg.TARGET).rows, leg_stats(rows, SlippageLeg.TARGET).late) == (1, 0)


def test_median_and_p90_are_nearest_rank_and_share_above_counts_strictly() -> None:
    rows = [_obs(SlippageKind.ENTRY, str(D(i) / 100), expected="0.05") for i in range(1, 11)]  # 0.01 … 0.10
    stats = leg_stats(rows, SlippageLeg.ENTRY)
    assert stats.median_actual_atr == D("0.05")  # ранг ⌈0.5·10⌉ = 5
    assert stats.p90_actual_atr == D("0.09")  # ранг ⌈0.9·10⌉ = 9
    assert stats.share_above_expected == D("0.5")  # 0.06 … 0.10; рівне очікуваному не рахується
    assert stats.mean_expected_atr == D("0.05")


def test_empty_leg_has_no_statistics() -> None:
    stats = leg_stats([], SlippageLeg.TARGET)
    assert stats.rows == 0
    assert stats.mean_actual_atr is None
    assert stats.p90_actual_atr is None


# --- рекомендація ---


def test_fewer_rows_than_the_minimum_keep_the_current_parameter() -> None:
    result = calibrate("m1", COSTS, _many(SlippageKind.ENTRY, "0.5", CALIBRATION_MIN_ROWS - 1))
    entry = _leg(result, SlippageLeg.ENTRY)
    assert entry.status is CalibrationStatus.INSUFFICIENT_DATA
    assert entry.calibrated_atr is None
    assert entry.recommended_atr == D("0.05")
    assert result.recommended == COSTS


def test_slippage_above_the_model_raises_the_atr_fraction_by_the_excess() -> None:
    result = calibrate("m1", COSTS, _many(SlippageKind.ENTRY, "0.08123"))
    entry = _leg(result, SlippageLeg.ENTRY)
    assert entry.status is CalibrationStatus.RAISE
    assert entry.calibrated_atr == D("0.08123")  # 0.05 + (0.08123 − 0.05)
    assert entry.recommended_atr == D("0.0813")  # округлення вгору до 1e-4
    assert result.recommended.slippage_entry_atr == D("0.0813")


def test_slippage_below_the_model_is_shown_but_never_lowers_the_parameter() -> None:
    result = calibrate("m1", COSTS, _many(SlippageKind.TAKE_PROFIT, "0.01"))
    target = _leg(result, SlippageLeg.TARGET)
    assert target.status is CalibrationStatus.KEEP
    assert target.calibrated_atr == D("0.01")
    assert target.recommended_atr == D("0.05")
    assert result.recommended == COSTS


def test_excess_is_measured_against_the_expected_of_each_row_including_bps() -> None:
    # Очікуване рядка вже містить bps у частках ATR (0.05 + bps): ATR-частка росте лише на перевищення.
    costs = CostModel(slippage_entry_bps=D("2"))
    result = calibrate("m1", costs, _many(SlippageKind.ENTRY, "0.10", expected="0.07"))
    assert _leg(result, SlippageLeg.ENTRY).recommended_atr == D("0.08")
    assert result.recommended.slippage_entry_bps == D("2")


def test_testnet_rows_do_not_enter_the_recommendation_and_are_shown_apart() -> None:
    rows = _many(SlippageKind.ENTRY, "0.9", mode="testnet") + _many(SlippageKind.ENTRY, "0.05", mode="live")
    result = calibrate("m1", COSTS, rows)
    entry = _leg(result, SlippageLeg.ENTRY)
    assert entry.stats.rows == CALIBRATION_MIN_ROWS
    assert entry.stats.mean_actual_atr == D("0.05")
    assert result.recommended == COSTS
    testnet = next(item for item in result.by_mode["testnet"] if item.leg is SlippageLeg.ENTRY)
    assert (testnet.rows, testnet.mean_actual_atr) == (CALIBRATION_MIN_ROWS, D("0.9"))
    assert "demo" not in result.by_mode  # режим без рядків таблиці не має
    assert "## Режим testnet (без рекомендації)" in render_markdown(result)


def test_demo_and_live_rows_are_pooled() -> None:
    rows = _many(SlippageKind.ENTRY, "0.1", 10, mode="demo") + _many(SlippageKind.ENTRY, "0.2", 10, mode="live")
    result = calibrate("m1", COSTS, rows)
    entry = _leg(result, SlippageLeg.ENTRY)
    assert (entry.status, entry.recommended_atr) == (CalibrationStatus.RAISE, D("0.15"))
    # Рев'ю T5.8 3/4: Live видно окремо від Demo — інакше м'якший Demo ховає гірший Live.
    by_mode = {mode: legs[0].mean_actual_atr for mode, legs in result.by_mode.items()}
    assert by_mode == {"demo": D("0.1"), "live": D("0.2")}


def test_late_rows_do_not_count_towards_the_minimum() -> None:
    rows = _many(SlippageKind.ENTRY, "0.5", CALIBRATION_MIN_ROWS, delay_ms=CALIBRATION_MAX_DELAY_MS + 1)
    entry = _leg(calibrate("m1", COSTS, rows), SlippageLeg.ENTRY)
    assert entry.status is CalibrationStatus.INSUFFICIENT_DATA
    assert entry.stats.late == CALIBRATION_MIN_ROWS


def test_negative_delay_is_an_anomaly_and_late() -> None:
    stats = leg_stats(
        [_obs(SlippageKind.ENTRY, "0.1", delay_ms=-1), _obs(SlippageKind.ENTRY, "0.2")], SlippageLeg.ENTRY
    )
    assert (stats.rows, stats.late, stats.mean_actual_atr) == (1, 1, D("0.2"))


def test_any_excess_raises_even_below_the_display_quantum() -> None:
    entry = _leg(calibrate("m1", COSTS, _many(SlippageKind.ENTRY, "0.0500004")), SlippageLeg.ENTRY)
    assert entry.status is CalibrationStatus.RAISE
    assert entry.recommended_atr == D("0.0501")  # вгору до 1e-4


def test_implicit_stop_raised_by_the_entry_is_reported_as_raise_without_own_rows() -> None:
    result = calibrate("m1", COSTS, _many(SlippageKind.ENTRY, "0.2"))
    stop = _leg(result, SlippageLeg.STOP)
    assert stop.stats.rows == 0
    assert (stop.status, stop.current_atr, stop.recommended_atr) == (CalibrationStatus.RAISE, D("0.10"), D("0.4"))


def test_explicit_stop_below_the_raised_entry_is_lifted_to_the_entry() -> None:
    # Рев'ю T5.8 3/4: явний SL 0.12, вхід піднято до 0.2 — SL не лишається дешевшим за вхід.
    result = calibrate("m1", CostModel(slippage_sl_atr=D("0.12")), _many(SlippageKind.ENTRY, "0.2"))
    assert result.recommended.slippage_entry_atr == D("0.2")
    assert result.recommended.slippage_sl_atr == D("0.2")
    assert _leg(result, SlippageLeg.STOP).status is CalibrationStatus.RAISE


def test_explicit_stop_above_the_raised_entry_is_kept() -> None:
    result = calibrate("m1", CostModel(slippage_sl_atr=D("0.3")), _many(SlippageKind.ENTRY, "0.2"))
    assert result.recommended.slippage_sl_atr == D("0.3")
    assert _leg(result, SlippageLeg.STOP).status is CalibrationStatus.INSUFFICIENT_DATA


def test_writer_and_reader_share_the_detail_keys() -> None:
    # Перейменування ключа в писачі не має мовчки зробити всі рядки зіпсованими.
    record = SlippageRecord(
        order_id=uuid.uuid4(),
        signal_id=None,
        kind=SlippageKind.ENTRY,
        slippage_atr=D("0.1"),
        expected_atr=D("0.05"),
        reference_price=D("100"),
        average_price=D("100.2"),
        atr=D("2"),
        model_version="m1",
    )
    details = slippage_details(record)
    assert details[DETAIL_EXPECTED] == "0.05"
    assert details[DETAIL_MODEL_VERSION] == "m1"


def test_implicit_stop_follows_twice_the_raised_entry() -> None:
    # SL не заданий явно (2× входу): вхід піднято, а серія SL у межі — SL лишається неявним 2× нового входу.
    result = calibrate("m1", COSTS, _many(SlippageKind.ENTRY, "0.08") + _many(SlippageKind.STOP_LOSS, "0.10"))
    assert result.recommended.slippage_entry_atr == D("0.08")
    assert result.recommended.slippage_sl_atr is None
    assert result.recommended.stop_slippage_atr == D("0.16")
    assert _leg(result, SlippageLeg.STOP).recommended_atr == D("0.16")


def test_stop_above_twice_the_entry_becomes_explicit() -> None:
    result = calibrate("m1", COSTS, _many(SlippageKind.STOP_LOSS, "0.25"))
    assert result.recommended.slippage_entry_atr == D("0.05")
    assert result.recommended.slippage_sl_atr == D("0.25")
    assert _leg(result, SlippageLeg.STOP).status is CalibrationStatus.RAISE


def test_explicit_stop_is_never_lowered() -> None:
    costs = CostModel(slippage_sl_atr=D("0.3"))
    result = calibrate("m1", costs, _many(SlippageKind.STOP_LOSS, "0.05", expected="0.3"))
    assert result.recommended.slippage_sl_atr == D("0.3")
    assert _leg(result, SlippageLeg.STOP).status is CalibrationStatus.KEEP


_KINDS = st.sampled_from(list(SlippageKind))
_ATR = st.decimals(min_value=D("-1"), max_value=D("2"), places=4, allow_nan=False, allow_infinity=False)
_ROW = st.builds(
    SlippageObservation,
    kind=_KINDS,
    mode=st.sampled_from(["demo", "live", "testnet"]),
    actual_atr=_ATR,
    expected_atr=st.decimals(min_value=D("0"), max_value=D("0.5"), places=4),
    delay_ms=st.one_of(st.none(), st.integers(min_value=0, max_value=2 * CALIBRATION_MAX_DELAY_MS)),
)
_COSTS = st.builds(
    CostModel,
    slippage_entry_atr=st.decimals(min_value=D("0"), max_value=D("0.5"), places=3),
    slippage_sl_atr=st.one_of(st.none(), st.decimals(min_value=D("0"), max_value=D("1"), places=3)),
    slippage_tp_atr=st.decimals(min_value=D("0"), max_value=D("0.5"), places=3),
)


@settings(max_examples=200, deadline=None)
@given(costs=_COSTS, rows=st.lists(_ROW, max_size=80))
def test_recommendation_never_lowers_any_cost(costs: CostModel, rows: list[SlippageObservation]) -> None:
    recommended = calibrate("m1", costs, rows).recommended
    assert recommended.slippage_entry_atr >= costs.slippage_entry_atr
    assert recommended.stop_slippage_atr >= costs.stop_slippage_atr
    assert recommended.slippage_tp_atr >= costs.slippage_tp_atr
    assert recommended.slippage_entry_bps == costs.slippage_entry_bps
    assert recommended.stop_slippage_bps == costs.stop_slippage_bps
    assert recommended.taker_fee_rate == costs.taker_fee_rate


def test_payload_is_json_with_decimal_strings_in_the_cost_model_format() -> None:
    result = calibrate("m1", COSTS, _many(SlippageKind.ENTRY, "0.08"), malformed_rows=2)
    payload = json.loads(json.dumps(result.payload()))
    assert payload["model_version"] == "m1"
    assert payload["malformed_rows"] == 2
    assert payload["recommended_cost_model"]["slippage_entry_atr"] == "0.08"
    assert payload["recommended_cost_model"]["slippage_sl_atr"] is None
    assert payload["current_cost_model"]["slippage_entry_atr"] == "0.05"
    entry = next(item for item in payload["legs"] if item["leg"] == "ENTRY")
    assert (entry["status"], entry["rows"], entry["mean_actual_atr"]) == ("RAISE", CALIBRATION_MIN_ROWS, "0.080000")


def test_markdown_report_names_every_leg_and_says_the_model_is_not_changed() -> None:
    text = render_markdown(calibrate("m1", COSTS, _many(SlippageKind.ENTRY, "0.08")))
    for word in ("m1", "ENTRY", "STOP", "TARGET", "RAISE", "INSUFFICIENT_DATA", "0.08"):
        assert word in text
    assert "не змінюється" in text


# --- рядки з БД ---


def _details(kind: SlippageKind, model: str, **extra: Any) -> dict[str, Any]:
    details: dict[str, Any] = {
        "kind": kind.value,
        "reference_price": "100",
        "average_price": "100.1",
        "atr": "2",
        "expected_slippage_atr": "0.05",
        "model_version": model,
    }
    details.update(extra)
    return details


async def _row(
    conn: AsyncConnection,
    bot: uuid.UUID,
    account: uuid.UUID,
    mode: str,
    *,
    kind: SlippageKind | str = SlippageKind.ENTRY,
    actual: str | None = "0.07",
    details: dict[str, Any],
    stage: str = "RESULT",
    decision: str = "SLIPPAGE",
) -> None:
    order = await make_order(conn, account, mode, bot)
    await conn.execute(
        insert(DecisionLog).values(
            bot_id=bot,
            order_id=order,
            stage=stage,
            decision=decision,
            reason_code=kind if isinstance(kind, str) else kind.value,
            slippage_atr=None if actual is None else D(actual),
            details=details,
            ts_ms=T0,
        )
    )


def _session(conn: AsyncConnection) -> AsyncSession:
    return AsyncSession(bind=conn, expire_on_commit=False, join_transaction_mode="create_savepoint")


def _metadata(costs: dict[str, Any] | None) -> dict[str, Any]:
    return {} if costs is None else {"cost_model": costs}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_rows_of_the_model_are_loaded_with_the_mode_of_their_bot(conn: AsyncConnection) -> None:
    model = await make_model(conn, metadata_json=_metadata({"slippage_entry_atr": "0.05"}))
    other = await make_model(conn)
    demo = await make_account(conn, "demo")
    testnet = await make_account(conn, "testnet")
    demo_bot = await make_bot(conn, demo, "demo", model_version=model)
    testnet_bot = await make_bot(conn, testnet, "testnet", model_version=model)
    await _row(conn, demo_bot, demo, "demo", details=_details(SlippageKind.ENTRY, model, delay_ms=1200))
    await _row(
        conn,
        testnet_bot,
        testnet,
        "testnet",
        kind=SlippageKind.STOP_LOSS,
        actual="0.2",
        details=_details(SlippageKind.STOP_LOSS, model, expected_slippage_atr="0.1"),
    )
    await _row(conn, demo_bot, demo, "demo", details=_details(SlippageKind.ENTRY, other))  # інша модель
    await _row(conn, demo_bot, demo, "demo", stage="RISK", decision="APPROVE", actual=None, details={"x": 1})
    await _row(conn, demo_bot, demo, "demo", details={"model_version": model})  # без очікуваного — зіпсований

    async with _session(conn) as session:
        observations, malformed = await load_observations(session, model)
        versions = await calibration_model_versions(session)

    assert malformed == 1
    assert sorted((o.kind.value, o.mode, o.actual_atr, o.expected_atr, o.delay_ms) for o in observations) == [
        ("ENTRY", "demo", D("0.07"), D("0.05"), 1200),
        ("STOP_LOSS", "testnet", D("0.2"), D("0.1"), None),
    ]
    assert model in versions
    assert other in versions


@pytest.mark.integration
@pytest.mark.asyncio
async def test_calibrate_model_uses_the_cost_model_of_the_model_and_does_not_change_it(conn: AsyncConnection) -> None:
    payload = {"slippage_entry_atr": "0.05", "slippage_tp_atr": "0.05", "slippage_sl_atr": None}
    model = await make_model(conn, metadata_json=_metadata(payload))
    account = await make_account(conn, "demo")
    bot = await make_bot(conn, account, "demo", model_version=model)
    for _ in range(CALIBRATION_MIN_ROWS):
        await _row(conn, bot, account, "demo", actual="0.09", details=_details(SlippageKind.ENTRY, model, delay_ms=900))

    async with _session(conn) as session:
        result = await calibrate_model(session, model)
    assert result.recommended.slippage_entry_atr == D("0.09")
    stored = await conn.execute(select(ModelArtifact.metadata_json).where(ModelArtifact.model_version == model))
    assert stored.scalar_one() == {"cost_model": payload}
    count = await conn.execute(select(func.count()).select_from(DecisionLog).where(DecisionLog.bot_id == bot))
    assert count.scalar_one() == CALIBRATION_MIN_ROWS  # звіт нічого не пише


@pytest.mark.integration
@pytest.mark.asyncio
async def test_malformed_rows_are_counted_and_skipped(conn: AsyncConnection) -> None:
    model = await make_model(conn)
    account = await make_account(conn, "demo")
    bot = await make_bot(conn, account, "demo", model_version=model)
    bad: list[tuple[SlippageKind | str, dict[str, Any]]] = [
        (SlippageKind.ENTRY, _details(SlippageKind.ENTRY, model, delay_ms=True)),
        (SlippageKind.ENTRY, _details(SlippageKind.ENTRY, model, delay_ms="900")),
        (SlippageKind.ENTRY, _details(SlippageKind.ENTRY, model, delay_ms=900.0)),
        (SlippageKind.ENTRY, _details(SlippageKind.ENTRY, model, expected_slippage_atr=0.05)),
        (SlippageKind.ENTRY, _details(SlippageKind.ENTRY, model, expected_slippage_atr="NaN")),
        (SlippageKind.ENTRY, _details(SlippageKind.ENTRY, model, expected_slippage_atr="Infinity")),
        (SlippageKind.ENTRY, _details(SlippageKind.ENTRY, model, expected_slippage_atr="abc")),
        ("LIQUIDATION", _details(SlippageKind.ENTRY, model, delay_ms=900)),
    ]
    for kind, details in bad:
        await _row(conn, bot, account, "demo", kind=kind, details=details)
    await _row(conn, bot, account, "demo", details=_details(SlippageKind.ENTRY, model, delay_ms=900))

    async with _session(conn) as session:
        observations, malformed = await load_observations(session, model)
    assert malformed == len(bad)
    assert len(observations) == 1


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "costs",
    [{"slippage_entry_atr": "-0.1"}, {"slippage_entry_atr": "NaN"}, {"slippage_entry_atr": "x"}, "broken"],
    ids=["negative", "nan", "not-a-number", "not-a-mapping"],
)
async def test_unreadable_cost_model_is_refused(conn: AsyncConnection, costs: Any) -> None:
    model = await make_model(conn, metadata_json={"cost_model": costs})
    async with _session(conn) as session:
        with pytest.raises(CalibrationError):
            await calibrate_model(session, model)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_one_refused_model_does_not_hide_the_reports_of_others(conn: AsyncConnection) -> None:
    good = await make_model(conn, metadata_json=_metadata({"slippage_entry_atr": "0.05"}))
    account = await make_account(conn, "demo")
    bot = await make_bot(conn, account, "demo", model_version=good)
    await _row(conn, bot, account, "demo", details=_details(SlippageKind.ENTRY, good, delay_ms=900))
    await _row(conn, bot, account, "demo", details=_details(SlippageKind.ENTRY, "m-gone", delay_ms=900))

    async with _session(conn) as session:
        reports, failures = await calibrate_models(session, [])
    assert [report.model_version for report in reports] == [good]
    assert list(failures) == ["m-gone"]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_model_without_a_cost_model_is_refused(conn: AsyncConnection) -> None:
    model = await make_model(conn)
    async with _session(conn) as session:
        with pytest.raises(CalibrationError):
            await calibrate_model(session, model)
        with pytest.raises(CalibrationError):
            await calibrate_model(session, "m-missing")


# --- CLI ---


class _StubSettings:
    """Лише те, що бере `run`: URL БД (`ValueError` — немає пароля)."""

    def __init__(self, url: URL | None) -> None:
        self._url = url

    def database_url(self) -> URL:
        if self._url is None:
            raise ValueError("POSTGRES_APP_PASSWORD")
        return self._url


@pytest.mark.asyncio
async def test_cli_without_a_database_password_exits_15() -> None:
    assert await run(cast(Settings, _StubSettings(None)), model_versions=[], as_json=False) == 15


@pytest.mark.asyncio
async def test_cli_with_an_unreachable_database_exits_11_without_the_password_in_the_log() -> None:
    secret = uuid.uuid4().hex  # фіктивний пароль недоступної БД
    url = URL.create("postgresql+asyncpg", username="u", password=secret, host="127.0.0.1", port=1, database="x")
    with capture_logs() as logs:
        code = await run(cast(Settings, _StubSettings(url)), model_versions=[], as_json=False)
    assert code == 11
    assert [entry["event"] for entry in logs] == ["slippage_calibration_db_unavailable"]
    assert secret not in repr(logs)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cli_reports_no_rows_and_refuses_an_unknown_model(
    migrated_db: URL, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = cast(Settings, _StubSettings(migrated_db))
    assert await run(settings, model_versions=[], as_json=False) == 0
    assert "Рядків slippage немає" in capsys.readouterr().out
    assert await run(settings, model_versions=[], as_json=True) == 0
    assert json.loads(capsys.readouterr().out) == []
    with capture_logs() as logs:
        assert await run(settings, model_versions=["m-unknown"], as_json=False) == 13
    assert [(entry["event"], entry["model_version"]) for entry in logs] == [
        ("slippage_calibration_model_refused", "m-unknown")
    ]
