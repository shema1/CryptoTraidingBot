"""Група `/data` з БД (T6.1, частина 3, ТЗ §4.2, §16): прогалини в даних і постановка backfill."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from sqlalchemy import insert, select, update

from app.api.common import encode_cursor
from app.core.clock import now_ms
from app.data.backfill import BACKFILL_DEDUP_KEY, JOB_KIND_BACKFILL
from app.data.derivatives import DERIVATIVES_DEDUP_KEY, JOB_KIND_DERIVATIVES
from app.data.models import DataGap
from app.jobs.models import Job
from tests.api.dbapi import Api, error_of

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("real_clock")]

HOUR = 3_600_000


def _symbol() -> str:
    # Унікальний символ на тест: списки фільтруються за ним, а не залежать від решти БД.
    return f"G{uuid.uuid4().hex[:8].upper()}/USDT:USDT"


async def _gap(
    api: Api, symbol: str, *, source: str = "candles", timeframe: str = "1h", n: int = 0, resolved: bool = False
) -> int:
    detected = now_ms() - 10_000 + n
    values: dict[str, Any] = {
        "source": source,
        "exchange": "bybit",
        "symbol": symbol,
        "timeframe": timeframe,
        "from_ms": (n + 1) * HOUR,
        "to_ms": (n + 2) * HOUR,
        "detected_at_ms": detected,
        "resolved_at_ms": detected + 1 if resolved else None,
    }
    async with api.engine.begin() as conn:
        return int((await conn.execute(insert(DataGap).values(**values).returning(DataGap.id))).scalar_one())


async def test_gaps_list_filters(api_factory: Any) -> None:
    api: Api = await api_factory()
    symbol = _symbol()
    open_candle = await _gap(api, symbol, n=0)
    resolved = await _gap(api, symbol, n=1, resolved=True)
    oi = await _gap(api, symbol, source="open_interest", n=2)
    ls = await _gap(api, symbol, source="long_short", timeframe="5min", n=3)

    async def ids(**params: Any) -> list[int]:
        response = await api.get("/data/gaps", params={"symbol": symbol, **params})
        assert response.status_code == 200, response.text
        return [item["id"] for item in response.json()["items"]]

    assert await ids() == [ls, oi, resolved, open_candle]
    assert await ids(state="open") == [ls, oi, open_candle]
    assert await ids(state="resolved") == [resolved]
    assert await ids(source="open_interest") == [oi]
    assert await ids(timeframe="5min") == [ls]
    item = (await api.get("/data/gaps", params={"symbol": symbol, "state": "resolved"})).json()["items"][0]
    assert item["resolved_at_ms"] is not None
    assert (item["from_ms"], item["to_ms"], item["exchange"], item["source"]) == (
        2 * HOUR,
        3 * HOUR,
        "bybit",
        "candles",
    )


async def test_gaps_pagination_by_integer_cursor(api_factory: Any) -> None:
    api: Api = await api_factory()
    symbol = _symbol()
    created = [await _gap(api, symbol, n=n) for n in range(5)]
    collected: list[int] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"symbol": symbol, "limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        page = (await api.get("/data/gaps", params=params)).json()
        collected += [item["id"] for item in page["items"]]
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert pages == 3
    assert collected == list(reversed(created))


async def test_gaps_cursor_of_another_kind_is_rejected(api_factory: Any) -> None:
    api: Api = await api_factory()
    for cursor in (encode_cursor(1, uuid.uuid4()), encode_cursor(1, "text"), "garbage"):
        response = await api.get("/data/gaps", params={"cursor": cursor})
        assert response.status_code == 422, cursor
        assert error_of(response)["code"] == "VALIDATION_ERROR"


async def _cancel_active_backfill(api: Api) -> None:
    await api.sql(
        update(Job)
        .where(Job.dedup_key.in_([BACKFILL_DEDUP_KEY, DERIVATIVES_DEDUP_KEY]), Job.status.in_(("QUEUED", "RUNNING")))
        .values(status="CANCELED", error="CANCELED", finished_at_ms=now_ms())
    )


async def test_backfill_queues_candles_and_derivatives_once(api_factory: Any) -> None:
    api: Api = await api_factory()
    await _cancel_active_backfill(api)
    key = f"bf-{uuid.uuid4()}"
    try:
        response = await api.call("POST", "/data/backfill", key=key)
        assert response.status_code == 202, response.text
        queued = response.json()
        async with api.engine.connect() as conn:
            rows = {
                row.kind: row
                for row in (
                    await conn.execute(
                        select(Job.id, Job.kind, Job.status, Job.params).where(
                            Job.id.in_([uuid.UUID(queued["candles_job_id"]), uuid.UUID(queued["derivatives_job_id"])])
                        )
                    )
                ).all()
            }
        assert set(rows) == {JOB_KIND_BACKFILL, JOB_KIND_DERIVATIVES}
        assert all(row.status == "QUEUED" for row in rows.values())
        assert rows[JOB_KIND_BACKFILL].params["symbols"] == queued["candle_symbols"]
        assert queued["start_ms"] >= 0
        assert queued["candle_symbols"]
        assert queued["derivative_symbols"]
        # Інша дія (новий ключ), поки задачі активні: ті самі задачі, дублів немає.
        again = await api.call("POST", "/data/backfill")
        assert again.status_code == 202
        assert again.json()["candles_job_id"] == queued["candles_job_id"]
        assert again.json()["derivatives_job_id"] == queued["derivatives_job_id"]
        audit = await api.audit("data.backfill")
        assert any(a.idempotency_key == key for a in audit)
    finally:
        await _cancel_active_backfill(api)


async def test_backfill_retry_with_same_key_is_replayed(api_factory: Any) -> None:
    api: Api = await api_factory()
    await _cancel_active_backfill(api)
    key = f"bf-{uuid.uuid4()}"
    try:
        first = await api.call("POST", "/data/backfill", key=key)
        second = await api.call("POST", "/data/backfill", key=key)
        assert first.status_code == second.status_code == 202
        assert second.headers["Idempotency-Replayed"] == "true"
        assert second.json() == first.json()
    finally:
        await _cancel_active_backfill(api)


# --- Потік ордерів з UI (T6.18, b3-ui.md Е1) ---

DAY = 86_400_000


def _research() -> str:
    from tests.api.fakes import make_settings

    return make_settings().research_symbols[0]


def _today() -> int:
    now = now_ms()
    return now - now % DAY


async def _cancel_active_order_flow(api: Api) -> None:
    from app.data.order_flow import ORDER_FLOW_DEDUP_KEY

    await api.sql(
        update(Job)
        .where(Job.dedup_key == ORDER_FLOW_DEDUP_KEY, Job.status.in_(("QUEUED", "RUNNING")))
        .values(status="CANCELED", error="CANCELED", finished_at_ms=now_ms())
    )


async def test_order_flow_is_queued_once_with_audit_and_an_active_job_is_reported_as_existing(
    api_factory: Any,
) -> None:
    from app.data.order_flow import JOB_KIND_ORDER_FLOW, ORDER_FLOW_JOB_PRIORITY

    api: Api = await api_factory()
    await _cancel_active_order_flow(api)
    symbol = _research()
    body = {"symbols": [symbol], "start_ms": _today() - 2 * DAY, "end_ms": _today()}
    key = f"of-{uuid.uuid4()}"
    try:
        response = await api.call("POST", "/data/order-flow", key=key, json=body)
        assert response.status_code == 202, response.text
        queued = response.json()
        assert queued["existing"] is False
        job = queued["job"]
        assert (job["kind"], job["status"], job["priority"]) == (JOB_KIND_ORDER_FLOW, "QUEUED", ORDER_FLOW_JOB_PRIORITY)
        assert (job["params"]["symbols"], job["params"]["start_ms"], job["params"]["end_ms"]) == (
            [symbol],
            body["start_ms"],
            body["end_ms"],
        )
        audit = await api.audit("data.order_flow", target=job["id"])
        assert len(audit) == 1
        assert audit[0].idempotency_key == key

        # Інші параметри, поки задача активна: та сама задача, `existing`, з її власними параметрами.
        other = {"symbols": [symbol], "start_ms": _today() - 5 * DAY, "end_ms": None}
        again = await api.call("POST", "/data/order-flow", json=other)
        assert again.status_code == 202, again.text
        assert again.json()["existing"] is True
        assert again.json()["job"]["id"] == job["id"]
        assert again.json()["job"]["params"]["start_ms"] == body["start_ms"]
        async with api.engine.connect() as conn:
            active = (
                await conn.execute(
                    select(Job.id).where(Job.kind == JOB_KIND_ORDER_FLOW, Job.status.in_(("QUEUED", "RUNNING")))
                )
            ).all()
        assert [str(row.id) for row in active] == [job["id"]]
    finally:
        await _cancel_active_order_flow(api)


async def test_order_flow_retry_with_same_key_is_replayed_once(api_factory: Any) -> None:
    """Повтор з тим самим `Idempotency-Key` — та сама відповідь, один рядок `jobs` і один `audit_log`."""
    from app.data.order_flow import ORDER_FLOW_DEDUP_KEY

    api: Api = await api_factory()
    await _cancel_active_order_flow(api)
    body = {"symbols": [_research()], "start_ms": _today() - 2 * DAY, "end_ms": _today()}
    key = f"of-{uuid.uuid4()}"
    try:
        first = await api.call("POST", "/data/order-flow", key=key, json=body)
        second = await api.call("POST", "/data/order-flow", key=key, json=body)
        assert first.status_code == second.status_code == 202, second.text
        assert second.headers["Idempotency-Replayed"] == "true"
        assert second.json() == first.json()
        assert first.json()["existing"] is False
        job_id = first.json()["job"]["id"]
        assert len(await api.audit("data.order_flow", target=job_id)) == 1
        async with api.engine.connect() as conn:
            active = (
                await conn.execute(
                    select(Job.id).where(Job.dedup_key == ORDER_FLOW_DEDUP_KEY, Job.status.in_(("QUEUED", "RUNNING")))
                )
            ).all()
        assert [str(row.id) for row in active] == [job_id]
    finally:
        await _cancel_active_order_flow(api)


async def test_order_flow_is_not_queued_when_the_audit_write_fails(
    api_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`audit_log` у тій самій транзакції (b3-ui.md М3, розділ 10): збій аудиту відкочує й задачу."""
    from app.api.audit import AuditWriter
    from app.data.order_flow import ORDER_FLOW_DEDUP_KEY

    async def broken(self: AuditWriter, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("audit down")

    api: Api = await api_factory()
    await _cancel_active_order_flow(api)
    monkeypatch.setattr(AuditWriter, "write", broken)
    body = {"symbols": [_research()], "start_ms": _today() - 2 * DAY, "end_ms": _today()}
    try:
        response = await api.call("POST", "/data/order-flow", json=body)
        assert response.status_code == 500, response.text
        assert error_of(response)["code"] == "INTERNAL_ERROR"
        async with api.engine.connect() as conn:
            active = (
                await conn.execute(
                    select(Job.id).where(Job.dedup_key == ORDER_FLOW_DEDUP_KEY, Job.status.in_(("QUEUED", "RUNNING")))
                )
            ).all()
        assert active == []
    finally:
        await _cancel_active_order_flow(api)


async def test_order_flow_without_a_body_queues_the_configured_defaults(api_factory: Any) -> None:
    from tests.api.fakes import make_settings

    api: Api = await api_factory()
    await _cancel_active_order_flow(api)
    settings = make_settings()
    try:
        response = await api.call("POST", "/data/order-flow", json={})
        assert response.status_code == 202, response.text
        params = response.json()["job"]["params"]
        assert params["symbols"] == list(settings.research_symbols)
        assert (params["start_ms"], params["end_ms"]) == (settings.order_flow_start_ms, None)
        assert params["parallel_days"] == settings.order_flow_parallel_days
    finally:
        await _cancel_active_order_flow(api)


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        ({"symbols": ["ZZZ/USDT:USDT"]}, "symbol_not_configured"),
        ({"start_ms": 0}, "start_before_configured"),
        ({"end_ms": None, "start_ms": None, "symbols": None, "parallel_days": 2}, None),
    ],
    ids=["foreign-symbol", "before-start", "unknown-field"],
)
async def test_bad_order_flow_request_is_422_and_queues_nothing(
    api_factory: Any, body: dict[str, Any], reason: str | None
) -> None:
    api: Api = await api_factory()
    await _cancel_active_order_flow(api)
    response = await api.call("POST", "/data/order-flow", json=body)
    assert response.status_code == 422, response.text
    error = error_of(response)
    assert error["code"] == "VALIDATION_ERROR"
    if reason is not None:
        assert error["details"]["reason"] == reason
    from app.data.order_flow import ORDER_FLOW_DEDUP_KEY

    async with api.engine.connect() as conn:
        active = (
            await conn.execute(
                select(Job.id).where(Job.dedup_key == ORDER_FLOW_DEDUP_KEY, Job.status.in_(("QUEUED", "RUNNING")))
            )
        ).all()
    assert active == []


async def test_order_flow_estimate_counts_missing_days_and_uses_the_last_done_job_rate(api_factory: Any) -> None:
    from decimal import Decimal

    from sqlalchemy import delete

    from app.data.models import OrderFlowHourly
    from app.data.order_flow import JOB_KIND_ORDER_FLOW

    api: Api = await api_factory()
    await _cancel_active_order_flow(api)
    symbol = _research()
    start = _today() - 3 * DAY
    hours = [
        {
            "exchange": "bybit",
            "symbol": symbol,
            "open_time_ms": start + hour * HOUR,
            "n_trades": 0,
            "rpi_n_trades": 0,
            "buy_qty": Decimal(0),
            "sell_qty": Decimal(0),
            "buy_notional": Decimal(0),
            "sell_notional": Decimal(0),
            "max_trade_notional": Decimal(0),
            "source": "archive",
        }
        for hour in range(24)
    ]
    window = (OrderFlowHourly.symbol == symbol) & (OrderFlowHourly.open_time_ms >= start)
    await api.owner_sql(delete(OrderFlowHourly).where(window))
    await api.sql(insert(OrderFlowHourly).values(hours))
    finished = now_ms()
    # Остання DONE-задача: 10 діб за 10 год — 1 год на добу.
    rate_job = await api.sql(
        insert(Job)
        .values(
            kind=JOB_KIND_ORDER_FLOW,
            status="DONE",
            params={},
            result={"days_loaded": 10},
            started_at_ms=finished - 10 * 3_600_000,
            heartbeat_at_ms=finished,
            finished_at_ms=finished,
        )
        .returning(Job.id)
    )
    rate_id = str(rate_job.scalar_one())
    try:
        response = await api.get(
            "/data/order-flow/estimate", params={"symbols": symbol, "start_ms": start, "end_ms": _today()}
        )
        assert response.status_code == 200, response.text
        estimate = response.json()
        assert estimate["symbols"] == [{"symbol": symbol, "days_to_load": 2, "days_complete": 1}]
        assert (estimate["days_to_load"], estimate["start_ms"], estimate["end_ms"]) == (2, start, _today())
        assert estimate["estimated_ms"] == 2 * 3_600_000
        assert estimate["rate_job_id"] == rate_id
        assert estimate["active_job"] is None

        bad = await api.get("/data/order-flow/estimate", params={"symbols": f"{symbol},ZZZ/USDT:USDT"})
        assert bad.status_code == 422
        assert error_of(bad)["details"]["reason"] == "symbol_not_configured"
    finally:
        await api.owner_sql(delete(OrderFlowHourly).where(window))
        await api.owner_sql(delete(Job).where(Job.id == uuid.UUID(rate_id)))
