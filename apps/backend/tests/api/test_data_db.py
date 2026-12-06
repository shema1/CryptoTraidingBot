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
