import json
from pathlib import Path

import pytest

from graph_neo4j.contract import validate_contract
from graph_neo4j.errors import InvalidReadPlan
from graph_neo4j.read_validation import validate_read_plan


ROOT = Path(__file__).resolve().parents[2]
MAX_SAFE_INTEGER = 2**53 - 1


@pytest.fixture
def plan():
    return {"kind": "read", "cypher": "RETURN $value", "params": {"value": 1}}


def assert_read_error(plan, code):
    with pytest.raises(InvalidReadPlan) as caught:
        validate_read_plan(plan)

    error = caught.value.to_port_error()
    assert error == {"code": code, "message": str(caught.value)}
    validate_contract("PortError", error)


@pytest.mark.parametrize("name", ["read_plan", "read_repaired", "read_bad_syntax"])
def test_accepts_contract_fixtures_without_parsing_cypher(name):
    fixtures = json.loads((ROOT / "docs" / "graph-exchange-fixtures.json").read_text(encoding="utf-8"))
    plan = fixtures["fixtures"][name]
    assert validate_read_plan(plan) == plan


@pytest.mark.parametrize("params", [
    {},
    {"": None, "параметр": "семантика 🧭", "at": "2026-11-15T11:31:00"},
    {"value": [True, False, None, "данные", 0, 0.125], "empty": []},
    {"min": -MAX_SAFE_INTEGER, "max": MAX_SAFE_INTEGER},
    {"value": [-float(MAX_SAFE_INTEGER), float(MAX_SAFE_INTEGER), -1.5, 1.5]},
])
def test_accepts_json_parameters(plan, params):
    plan["params"] = params
    assert validate_read_plan(plan) == plan


@pytest.mark.parametrize("text", ["a" * 8182, "я" * 4091, "🧭" * 2045 + "я"])
@pytest.mark.parametrize("extra", ["", " "])
def test_checks_cypher_size_in_utf8_bytes(plan, text, extra):
    plan["cypher"] = f"RETURN '{text}' {extra}"
    assert len(plan["cypher"].encode("utf-8")) == 8192 + len(extra)
    if extra:
        assert_read_error(plan, "read_limit_exceeded")
    else:
        assert validate_read_plan(plan) == plan


@pytest.mark.parametrize("malformed", [
    None,
    [],
    {"kind": "write", "cypher": "RETURN 1", "params": {}},
    {"cypher": "RETURN 1", "params": {}},
    {"kind": "read", "cypher": "RETURN 1"},
    {"kind": "read", "cypher": "RETURN 1", "params": {}, "extra": True},
])
def test_rejects_malformed_read_plans(malformed):
    assert_read_error(malformed, "read_invalid_params")


def test_requires_cypher_field(plan):
    del plan["cypher"]
    assert_read_error(plan, "read_syntax")


@pytest.mark.parametrize("cypher", ["", None, 1, b"RETURN 1", "RETURN '\ud800'"])
def test_rejects_invalid_cypher_text(plan, cypher):
    plan["cypher"] = cypher
    assert_read_error(plan, "read_syntax")


@pytest.mark.parametrize("params", [None, [], "value", {1: "numeric key"}, {"\ud800": "invalid key"}])
def test_requires_params_object_with_utf8_string_keys(plan, params):
    plan["params"] = params
    assert_read_error(plan, "read_invalid_params")


@pytest.mark.parametrize("value", [
    b"value", (1, 2), {1, 2}, {"nested": "value"},
    "\ud800", float("nan"), float("inf"), float("-inf"),
    MAX_SAFE_INTEGER + 1, -MAX_SAFE_INTEGER - 1,
    float(MAX_SAFE_INTEGER + 1), -float(MAX_SAFE_INTEGER + 1),
])
@pytest.mark.parametrize("inside_list", [False, True])
def test_rejects_invalid_scalars_and_list_elements(plan, value, inside_list):
    plan["params"]["value"] = [value] if inside_list else value
    assert_read_error(plan, "read_invalid_params")


def test_rejects_nested_and_cyclic_lists(plan):
    nested = [1]
    plan["params"]["value"] = [nested]
    assert_read_error(plan, "read_invalid_params")

    nested.append(nested)
    assert_read_error(plan, "read_invalid_params")


def test_returns_an_independent_copy(plan):
    plan["params"]["value"] = ["исходное значение"]
    checked = validate_read_plan(plan)
    assert checked == plan

    plan["cypher"] = "RETURN 1"
    plan["params"]["value"].append("original")
    checked["params"]["value"].append("copy")
    checked["params"]["extra"] = True

    assert checked["cypher"] == "RETURN $value"
    assert checked["params"]["value"] == ["исходное значение", "copy"]
    assert plan["params"] == {"value": ["исходное значение", "original"]}
