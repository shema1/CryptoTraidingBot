"""Повнота OpenAPI всіх груп (T6.1, ТЗ §16; «Готово, коли: OpenAPI-схема повна»).

Схема — єдине джерело для TS-типів UI (T6.4) і довідки полів (T6.5), тож тест вимагає від кожного ендпоінта й поля:
опис, коди помилок у `responses`, default і діапазони для полів, що їх задає людина. Допоміжні маршрути фікстури
(`/test/*`) не перевіряються: їх додає `make_app`, у застосунку їх немає.
"""

from __future__ import annotations

from typing import Any

import pytest

from app.api.idempotency import MUTATING_METHODS
from tests.api.fakes import FakeTrading, make_app

HTTP_METHODS = ("get", "post", "put", "patch", "delete")
RANGE_KEYS = ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "minLength", "maxLength", "pattern", "enum")
# Мутації, де 404 неможливий: ідентифікатор не шукається в БД (звірка йде в торговий процес, а не в таблицю).
# Деградований стан віддає звичайне тіло `HealthResponse` з кодом 503 (UI бачить, що саме не працює).
HEALTH_DEGRADED = {("get", "/system/health", "503")}
NO_NOT_FOUND = {("post", "/system/accounts/{account_id}/reconcile")}


@pytest.fixture(scope="module")
def schema() -> dict[str, Any]:
    return make_app(trading=FakeTrading()).openapi()


def _operations(schema: dict[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    return [
        (method, path, operation)
        for path, item in schema["paths"].items()
        if not path.startswith("/test")
        for method, operation in item.items()
        if method in HTTP_METHODS
    ]


def _ids(operations: list[tuple[str, str, dict[str, Any]]]) -> list[str]:
    return [f"{method.upper()} {path}" for method, path, _ in operations]


def _resolve(schema: dict[str, Any], node: dict[str, Any]) -> dict[str, Any]:
    ref = node.get("$ref")
    return schema["components"]["schemas"][ref.rsplit("/", 1)[-1]] if ref else node


def _branches(node: dict[str, Any]) -> list[dict[str, Any]]:
    return [node, *node.get("anyOf", []), *node.get("oneOf", [])]


def _has_range(node: dict[str, Any]) -> bool:
    return any(key in branch for branch in _branches(node) for key in RANGE_KEYS)


def _nullable(node: dict[str, Any]) -> bool:
    return any(branch.get("type") == "null" for branch in _branches(node))


@pytest.fixture(scope="module")
def operations(schema: dict[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    return _operations(schema)


def test_schema_covers_every_group(operations: list[tuple[str, str, dict[str, Any]]]) -> None:
    groups = {path.split("/")[1] for _, path, _ in operations}
    assert groups == {"system", "risk", "data", "models", "jobs", "bots", "positions", "orders", "decisions"}
    assert len(operations) == 63


class TestOperations:
    def test_have_summary(self, operations: list[tuple[str, str, dict[str, Any]]]) -> None:
        missing = [name for name, (_, _, op) in zip(_ids(operations), operations, strict=True) if not op.get("summary")]
        assert missing == []

    def test_errors_are_documented_with_the_error_schema(
        self, operations: list[tuple[str, str, dict[str, Any]]]
    ) -> None:
        problems: list[str] = []
        for name, (method, path, op) in zip(_ids(operations), operations, strict=True):
            responses = op["responses"]
            expected = {"401", "403", "503"}
            # Heartbeat не читає БД і не деградує окремим тілом: живість невідома — це `problems: null`.
            # «Потребує уваги» відповідає 200 завжди: джерело, яке не прочитано, — `checked: false` (T6.17).
            if (method, path) in {("get", "/system/heartbeat"), ("get", "/system/attention")}:
                expected.discard("503")
            if method.upper() in MUTATING_METHODS:
                expected |= {"400", "409", "413", "422"}
            if "{" in path and (method, path) not in NO_NOT_FOUND and path != "/system/alerts/{alert_id}/ack":
                expected.add("404")
            if any(p["in"] in ("query", "path") for p in op.get("parameters", [])) or "requestBody" in op:
                expected.add("422")
            for code in sorted(expected - set(responses)):
                problems.append(f"{name}: немає {code}")
            for code, response in responses.items():
                if code.startswith(("4", "5")):
                    ref = response.get("content", {}).get("application/json", {}).get("schema", {}).get("$ref", "")
                    if not ref.endswith("/ErrorResponse") and (method, path, code) not in HEALTH_DEGRADED:
                        problems.append(f"{name}: {code} без схеми ErrorResponse")
                    if not response.get("description"):
                        problems.append(f"{name}: {code} без опису")
        assert problems == []

    def test_success_responses_have_a_body_schema(self, operations: list[tuple[str, str, dict[str, Any]]]) -> None:
        problems = [
            f"{name}: {code}"
            for name, (_, _, op) in zip(_ids(operations), operations, strict=True)
            for code, response in op["responses"].items()
            if code.startswith("2")
            and "$ref" not in response.get("content", {}).get("application/json", {}).get("schema", {})
        ]
        assert problems == []

    def test_parameters_have_descriptions(self, operations: list[tuple[str, str, dict[str, Any]]]) -> None:
        problems = [
            f"{name}: {param['in']} {param['name']}"
            for name, (_, _, op) in zip(_ids(operations), operations, strict=True)
            for param in op.get("parameters", [])
            if not param.get("description")
        ]
        assert problems == []

    def test_list_filters_and_paths_are_constrained(self, operations: list[tuple[str, str, dict[str, Any]]]) -> None:
        # Фільтр з вільним текстом без patern/enum/format/діапазону приймав би будь-що.
        problems = []
        for name, (_, _, op) in zip(_ids(operations), operations, strict=True):
            for param in op.get("parameters", []):
                node = param["schema"]
                if param["name"].lower() == "idempotency-key" or param["name"] == "cursor":
                    continue
                typed = any(b.get("format") or b.get("type") in ("integer", "boolean") for b in _branches(node))
                if not (typed or _has_range(node)):
                    problems.append(f"{name}: {param['in']} {param['name']}")
        assert problems == []

    def test_mutations_declare_idempotency_key(self, operations: list[tuple[str, str, dict[str, Any]]]) -> None:
        problems = [
            name
            for name, (method, _, op) in zip(_ids(operations), operations, strict=True)
            if method.upper() in MUTATING_METHODS
            and not any(p["name"] == "Idempotency-Key" and p["required"] for p in op.get("parameters", []))
        ]
        assert problems == []


class TestSchemas:
    def test_every_field_has_a_description(self, schema: dict[str, Any]) -> None:
        problems = [
            f"{name}.{field}"
            for name, component in schema["components"]["schemas"].items()
            for field, node in component.get("properties", {}).items()
            if not node.get("description")
        ]
        assert problems == []

    def test_request_bodies_have_default_and_range(self, schema: dict[str, Any], operations: list[Any]) -> None:
        checked = 0
        problems: list[str] = []
        for method, path, op in operations:
            body = op.get("requestBody")
            if body is None:
                continue
            component = _resolve(schema, body["content"]["application/json"]["schema"])
            required = set(component.get("required", []))
            assert component.get("additionalProperties") is False, f"{method} {path}: тіло приймає зайві поля"
            for field, node in component["properties"].items():
                checked += 1
                where = f"{method.upper()} {path} {field}"
                if field not in required and "default" not in node and not _nullable(node):
                    problems.append(f"{where}: необов'язкове поле без default")
                kinds = {b.get("type") for b in _branches(node)}
                free_text = kinds == {"string", None} and not _has_range(node) and "format" not in node
                numeric = bool(kinds & {"integer", "number"})
                if numeric and not _has_range(node):
                    problems.append(f"{where}: число без діапазону")
                if free_text:
                    problems.append(f"{where}: рядок без довжини, патерну чи переліку")
        assert checked >= 20
        assert problems == []

    def test_money_in_requests_is_decimal_not_bare_number(self, schema: dict[str, Any]) -> None:
        # Ціна, кількість і ліміти приймаються рядком (Decimal); float відхиляє валідатор (test_risk_db).
        properties = schema["components"]["schemas"]["RiskLimitsIn"]["properties"]
        for field in ("max_notional_per_symbol_usd", "min_equity_usd", "risk_per_trade_pct"):
            kinds = {b.get("type") for b in _branches(properties[field])}
            assert "string" in kinds, field

    def test_risk_limits_defaults_match_the_single_source(self, schema: dict[str, Any]) -> None:
        # Одне джерело для чисел (documentation.md, правило 4): описи, default і діапазони беруться з `RiskLimits`.
        from app.risk.limits import RiskLimits

        source = RiskLimits.model_json_schema()
        body = schema["components"]["schemas"]["RiskLimitsIn"]

        def ranges(node: dict[str, Any]) -> dict[str, float]:
            return {
                key: float(branch[key])
                for branch in _branches(node)
                for key in ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum")
                if key in branch
            }

        for field, info in RiskLimits.model_fields.items():
            node, origin = body["properties"][field], source["properties"][field]
            assert node["description"] == info.description, field
            assert ranges(node) == ranges(origin) != {}, field
            if info.is_required():
                assert field in body["required"], field
                assert "default" not in node, field
            elif info.default is not None:
                assert str(node["default"]) == str(origin["default"]), field
            else:
                assert node.get("default") is None, field
                assert _nullable(node), field


def test_every_ref_resolves(schema: dict[str, Any]) -> None:
    # Висяча `$ref` (напр. на прибрану `HTTPValidationError`) ламає генерацію TS-типів для UI (T6.4).
    refs: set[str] = set()

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            ref = node.get("$ref")
            if isinstance(ref, str):
                refs.add(ref)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(schema)
    known = {f"#/components/schemas/{name}" for name in schema["components"]["schemas"]}
    assert refs
    assert refs - known == set()
