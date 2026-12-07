"""Спільні правила API (T6.1, частина 2): `Decimal` рядком, курсор пагінації, мапінг відмови команди бота на код
помилки, відповіді без БД і OpenAPI нових груп."""

from __future__ import annotations

import base64
import json
import uuid
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel

from app.api.common import (
    DEFAULT_PAGE_LIMIT,
    MAX_PAGE_LIMIT,
    DecimalStr,
    decode_cursor,
    encode_cursor,
    refusal_error,
)
from app.api.errors import ApiError, ErrorCode
from app.trading.bot_control import BotControlRefused
from app.trading.bot_data import BOT_TIMEFRAME
from tests.api.fakes import AUTH, BASE_URL, FakeLockState, FakeTrading, make_app

BOT = uuid.UUID("33333333-3333-4333-8333-333333333333")
KEY = "0123456789abcdef-common-0001"


class _Money(BaseModel):
    value: DecimalStr


class TestDecimalStr:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (Decimal("65000.50"), "65000.50"),
            (Decimal("1E+3"), "1000"),
            (Decimal("0.00000010"), "0.00000010"),
            (Decimal("-1.5E-7"), "-0.00000015"),
            (Decimal(0), "0"),
        ],
    )
    def test_json_is_plain_string_never_float_or_exponent(self, value: Decimal, expected: str) -> None:
        assert json.loads(_Money(value=value).model_dump_json()) == {"value": expected}

    def test_python_dump_keeps_decimal(self) -> None:
        assert _Money(value=Decimal("1.5")).model_dump()["value"] == Decimal("1.5")


class TestCursor:
    def test_roundtrip(self) -> None:
        cursor = encode_cursor(1_767_225_600_000, BOT)
        assert decode_cursor(cursor) == (1_767_225_600_000, BOT)

    @pytest.mark.parametrize(
        "raw",
        [
            "",
            "!!!",
            base64.urlsafe_b64encode(b"not json").decode(),
            base64.urlsafe_b64encode(b'["x", "y"]').decode(),
            base64.urlsafe_b64encode(b"[1]").decode(),
            base64.urlsafe_b64encode(json.dumps([1.5, str(BOT)]).encode()).decode(),
            base64.urlsafe_b64encode(json.dumps([True, str(BOT)]).encode()).decode(),
            base64.urlsafe_b64encode(json.dumps([-1, str(BOT)]).encode()).decode(),
            base64.urlsafe_b64encode(json.dumps([1, str(BOT), 3]).encode()).decode(),
        ],
    )
    def test_invalid_cursor_is_validation_error(self, raw: str) -> None:
        with pytest.raises(ApiError) as caught:
            decode_cursor(raw)
        assert caught.value.status == 422
        assert caught.value.code is ErrorCode.VALIDATION_ERROR

    @pytest.mark.parametrize("row_id", [7, "lgbm-meta-2026-11-15-001"], ids=["int", "text"])
    def test_int_and_text_ids_roundtrip_through_json(self, row_id: int | str) -> None:
        cursor = encode_cursor(1_767_225_600_000, row_id)
        assert json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))) == [1_767_225_600_000, row_id]

    @pytest.mark.parametrize("row_id", [7, "lgbm-meta-2026-11-15-001"], ids=["int", "text"])
    def test_uuid_cursor_decoder_rejects_other_id_types(self, row_id: int | str) -> None:
        with pytest.raises(ApiError) as caught:
            decode_cursor(encode_cursor(1, row_id))
        assert (caught.value.status, caught.value.code) == (422, ErrorCode.VALIDATION_ERROR)

    def test_page_limits(self) -> None:
        assert MAX_PAGE_LIMIT == 500
        assert 1 <= DEFAULT_PAGE_LIMIT <= MAX_PAGE_LIMIT


class TestRefusalMapping:
    def test_bot_not_found_is_404(self) -> None:
        error = refusal_error(BotControlRefused("start", "bot_not_found"))
        assert (error.status, error.code) == (404, ErrorCode.BOT_NOT_FOUND)

    @pytest.mark.parametrize(
        ("reason", "code"),
        [
            ("confirmation_required", ErrorCode.CONFIRMATION_REQUIRED),
            # Підтвердження є, але не підходить (чуже, застаріле, використане) — T6.2.
            ("confirmation_rejected", ErrorCode.CONFIRMATION_INVALID),
        ],
    )
    def test_confirmation_is_403(self, reason: str, code: ErrorCode) -> None:
        error = refusal_error(BotControlRefused("start", reason, {"audit_id": 7}))
        assert (error.status, error.code) == (403, code)
        assert error.details == {"audit_id": 7, "command": "start", "reason": reason}

    def test_confirmation_required_from_the_operation_carries_the_phrase(self) -> None:
        """Рев'ю T6.2: обробник не попросив підтвердження (стан бота змінився між читанням і операцією), а операція
        його вимагає — відповідь та сама, що з `confirm_action()`: з `action` і `phrase` для діалогу."""
        refused = BotControlRefused("start", "confirmation_required", {"phrase": "x"})
        error = refusal_error(refused, confirm={"action": "bot.start.live", "phrase": "START LIVE S m"})
        assert (error.status, error.code) == (403, ErrorCode.CONFIRMATION_REQUIRED)
        assert error.details == {
            "action": "bot.start.live",
            "phrase": "START LIVE S m",
            "command": "start",
            "reason": "confirmation_required",
        }
        # Для інших відмов підказка не додається.
        rejected = BotControlRefused("start", "confirmation_rejected")
        other = refusal_error(rejected, confirm={"action": "a", "phrase": "p"})
        assert other.details == {"command": "start", "reason": "confirmation_rejected"}

    @pytest.mark.parametrize("reason", ["not_stopped", "symbol_busy", "locked", "position_open", "new_unknown_reason"])
    def test_everything_else_is_409_with_reason(self, reason: str) -> None:
        error = refusal_error(BotControlRefused("stop", reason, {"orders": ["a"]}))
        assert (error.status, error.code) == (409, ErrorCode.COMMAND_REFUSED)
        assert error.details == {"command": "stop", "reason": reason, "orders": ["a"]}

    def test_details_cannot_override_reason(self) -> None:
        error = refusal_error(BotControlRefused("stop", "locked", {"reason": "x", "command": "y"}))
        assert error.details is not None
        assert error.details["reason"] == "locked"
        assert error.details["command"] == "stop"


class TestWithoutDatabase:
    """`ApiContext.sessions = None` (тести, запуск без БД): ендпоінти з БД відповідають 503, а не 500."""

    @pytest.mark.parametrize(
        "path",
        [
            "/bots",
            f"/bots/{BOT}",
            "/positions",
            f"/positions/{BOT}",
            "/orders",
            f"/orders/{BOT}",
            "/system/accounts",
            f"/risk/accounts/{BOT}/config",
            f"/risk/accounts/{BOT}/status",
            "/risk/status",
            "/data/gaps",
            "/models",
            "/models/m-1",
            "/jobs",
            f"/jobs/{BOT}",
        ],
    )
    def test_reads_are_503(self, path: str) -> None:
        with TestClient(make_app(), base_url=BASE_URL, raise_server_exceptions=False) as client:
            response = client.get(path, headers=AUTH)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"

    def test_command_is_503_and_nothing_started(self) -> None:
        trading = FakeTrading(assembled=frozenset())
        app = make_app(trading=trading)
        with TestClient(app, base_url=BASE_URL, raise_server_exceptions=False) as client:
            response = client.post(f"/bots/{BOT}/start", headers={**AUTH, "Idempotency-Key": KEY})
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"


class TestGuards:
    def test_exposure_increasing_commands_check_instance_lock(self) -> None:
        lock = FakeLockState(held=False)
        app = make_app(lock=lock, trading=FakeTrading())
        with TestClient(app, base_url=BASE_URL, raise_server_exceptions=False) as client:
            commands = [
                ("POST", f"/bots/{BOT}/start"),
                ("POST", f"/bots/{BOT}/resume"),
                ("PUT", f"/bots/{BOT}/pending-model"),
                ("POST", f"/bots/{BOT}/pending-model/rollback"),
            ]
            for index, (method, path) in enumerate(commands):
                body = {"model_version": "m-1"} if method == "PUT" else None
                response = client.request(
                    method, path, headers={**AUTH, "Idempotency-Key": f"{KEY}-{index}"}, json=body
                )
                assert response.status_code == 503, path
                assert response.json()["error"]["code"] == "INSTANCE_LOCK_LOST", path

    def test_commands_require_idempotency_key(self) -> None:
        app = make_app(trading=FakeTrading())
        with TestClient(app, base_url=BASE_URL, raise_server_exceptions=False) as client:
            for method, path in [
                ("POST", "/bots"),
                ("POST", f"/bots/{BOT}/start"),
                ("POST", f"/bots/{BOT}/pause"),
                ("POST", f"/bots/{BOT}/resume"),
                ("POST", f"/bots/{BOT}/stop"),
                ("PUT", f"/bots/{BOT}/pending-model"),
                ("POST", f"/bots/{BOT}/pending-model/rollback"),
                ("DELETE", f"/bots/{BOT}/pending-model"),
            ]:
                assert client.request(method, path, headers=AUTH).status_code == 400, (method, path)

    def test_bot_body_rejects_unknown_fields_and_bad_values(self) -> None:
        app = make_app(trading=FakeTrading())
        valid = {
            "account_id": str(BOT),
            "symbol": "BTC/USDT:USDT",
            "timeframe": BOT_TIMEFRAME.value,
            "model_version": "m-1",
        }
        bad = [
            {**valid, "extra": 1},
            {**valid, "symbol": "BTCUSDT"},
            {**valid, "timeframe": "5m"},
            {**valid, "model_version": ""},
            {**valid, "max_hold_bars": 0},
            {**valid, "max_hold_bars": 1.5},
            {**valid, "account_id": "nope"},
        ]
        with TestClient(app, base_url=BASE_URL, raise_server_exceptions=False) as client:
            for index, body in enumerate(bad):
                response = client.post("/bots", headers={**AUTH, "Idempotency-Key": f"{KEY}-bad-{index}"}, json=body)
                assert response.status_code == 422, body
                assert response.json()["error"]["code"] == "VALIDATION_ERROR", body

    @pytest.mark.parametrize("query", ["limit=0", "limit=501", "limit=x", "status=NOPE"])
    def test_list_query_validation(self, query: str) -> None:
        with TestClient(make_app(), base_url=BASE_URL, raise_server_exceptions=False) as client:
            for path in ("/bots", "/positions", "/orders"):
                response = client.get(f"{path}?{query}", headers=AUTH)
                # Невідомий параметр фільтра (`status` для /orders) — не помилка; решта — 422 до звернення до БД.
                if path == "/orders" and query.startswith("status="):
                    continue
                assert response.status_code == 422, (path, query)
                assert response.json()["error"]["code"] == "VALIDATION_ERROR", (path, query)


class TestOpenApi:
    def _schema(self) -> dict[str, object]:
        return make_app(trading=FakeTrading()).openapi()

    def test_routes_are_documented(self) -> None:
        paths = self._schema()["paths"]
        assert isinstance(paths, dict)
        expected = {
            ("/bots", "post"),
            ("/bots", "get"),
            ("/bots/{bot_id}", "get"),
            ("/bots/{bot_id}/start", "post"),
            ("/bots/{bot_id}/pause", "post"),
            ("/bots/{bot_id}/resume", "post"),
            ("/bots/{bot_id}/stop", "post"),
            ("/bots/{bot_id}/pending-model", "put"),
            ("/bots/{bot_id}/pending-model", "delete"),
            ("/bots/{bot_id}/pending-model/rollback", "post"),
            ("/positions", "get"),
            ("/positions/{position_id}", "get"),
            ("/orders", "get"),
            ("/orders/{order_id}", "get"),
        }
        assert {(p, m) for p, ops in paths.items() for m in ops} >= expected

    def test_money_fields_are_strings_in_responses(self) -> None:
        schemas = self._schema()["components"]["schemas"]  # type: ignore[index]
        for name, fields in {
            "PositionOut": ("qty", "entry_price", "sl_price", "tp_price", "realized_pnl", "entry_atr"),
            "OrderOut": ("qty", "price", "sl_price", "tp_price", "filled_qty"),
            "ChartCandleOut": ("open", "high", "low", "close", "volume"),
            "ChartMarkOut": ("entry_price", "sl_price", "tp_price", "realized_pnl"),
            "ChartOpenOut": ("entry_price", "sl_price", "tp_price", "realized_pnl"),
        }.items():
            properties = schemas[name]["properties"]
            for field in fields:
                rendered = json.dumps(properties[field])
                assert '"number"' not in rendered, (name, field, rendered)
                assert '"string"' in rendered, (name, field, rendered)

    def test_command_errors_are_documented(self) -> None:
        paths = self._schema()["paths"]
        start = paths["/bots/{bot_id}/start"]["post"]["responses"]  # type: ignore[index]
        assert {"403", "404", "409", "503"} <= set(start)

    def test_page_size_is_bounded_in_schema(self) -> None:
        parameters = self._schema()["paths"]["/bots"]["get"]["parameters"]  # type: ignore[index]
        limit = next(p for p in parameters if p["name"] == "limit")
        assert limit["schema"]["maximum"] == MAX_PAGE_LIMIT
        assert limit["schema"]["minimum"] == 1
