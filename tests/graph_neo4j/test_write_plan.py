import json
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from graph_neo4j.action_write import ActionContext, Fact, write_action
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.write_plan import validate_write_plan


ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def plan():
    return {
        "kind": "write",
        "runs": [{"ref": "run", "trigger_nodes": [{"temp": "a"}]}],
        "operations": [
            {"op": "update_edge", "run_ref": "run", "edge_id": "period", "changes": {"active": False}, "ref": "closed"},
            {"op": "create_node", "run_ref": "run", "temp": "a", "name": "A", "properties": {}},
            {"op": "create_edge", "run_ref": "run", "from": {"temp": "a"}, "to": {"id": "existing"},
             "type": "EVENT", "label": "changed", "properties": {}, "ref": "event",
             "cause_ref": {"kind": "state_close", "ref": "closed"}},
            {"op": "update_node", "run_ref": "run", "target": {"temp": "a"}, "changes": {"status": "new"},
             "event_ref": "event"},
        ],
    }


def test_accepts_fixture_plans_and_deferred_triggers(plan):
    fixtures = json.loads((ROOT / "docs" / "graph-exchange-fixtures.json").read_text(encoding="utf-8"))
    demo = ROOT / "examples" / "neo4j_n101" / "data" / "write_plan.json"
    validate_write_plan(plan)
    validate_write_plan(json.loads(demo.read_text(encoding="utf-8")))
    plans = [candidate for candidate in fixtures["fixtures"].values()
             if isinstance(candidate, dict) and candidate.get("kind") == "write"]
    assert len(plans) == 8
    for candidate in plans:
        validate_write_plan(candidate)


@pytest.mark.parametrize("kind", ["event", "state_open", "state_close"])
def test_stored_cause_is_valid_statically_without_inspecting_database(plan, kind):
    cause = {"kind": kind, "id": "stored-fact"}
    plan["operations"][2]["cause_ref"] = cause
    checked = validate_write_plan(plan)
    assert checked["operations"][2]["cause_ref"] == cause


@pytest.mark.parametrize("count", [0, 201])
def test_rejects_operation_counts_outside_contract(plan, count):
    operation = {"op": "update_edge", "run_ref": "run", "edge_id": "state", "changes": {"active": False}}
    plan["operations"] = [operation] * count
    with pytest.raises(InvalidWritePlan, match="format"):
        validate_write_plan(plan)


def test_accepts_operation_count_at_contract_limit(plan):
    operation = {"op": "update_edge", "run_ref": "run", "edge_id": "state", "changes": {"active": False}}
    plan["operations"] = [*plan["operations"], *([operation] * 196)]
    validate_write_plan(plan)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), {2: "numeric key"}, 2**53])
def test_rejects_non_contract_properties(plan, bad):
    plan["operations"][1]["properties"]["value"] = bad
    with pytest.raises(InvalidWritePlan, match="format"):
        validate_write_plan(plan)


@pytest.mark.parametrize("space", ["run", "temp", "fact"])
def test_rejects_duplicate_declarations(plan, space):
    if space == "run":
        plan["runs"].append(plan["runs"][0])
    elif space == "temp":
        plan["operations"].append(plan["operations"][1])
    else:
        plan["operations"][0]["ref"] = "event"
        del plan["operations"][2]["cause_ref"]
    with pytest.raises(InvalidWritePlan, match="Duplicate"):
        validate_write_plan(plan)


def test_rejects_operation_with_unknown_run(plan):
    plan["operations"][0]["run_ref"] = "unknown"
    with pytest.raises(InvalidWritePlan, match="run_ref"):
        validate_write_plan(plan)


@pytest.mark.parametrize("location", ["forward", "missing_trigger"])
def test_rejects_unresolved_temp_refs(plan, location):
    if location == "forward":
        plan["operations"][1:3] = reversed(plan["operations"][1:3])
    else:
        plan["runs"][0]["trigger_nodes"] = [{"temp": "unknown"}]
    with pytest.raises(InvalidWritePlan, match="temp reference"):
        validate_write_plan(plan)


@pytest.mark.parametrize("kind,ref", [("event", "closed"), ("state_open", "closed"), ("event", "event")])
def test_rejects_wrong_kind_and_forward_causes(plan, kind, ref):
    plan["operations"][2]["cause_ref"] = {"kind": kind, "ref": ref}
    with pytest.raises(InvalidWritePlan, match="cause_ref"):
        validate_write_plan(plan)


@pytest.mark.parametrize("condition", ["wrong_kind", "other_run", "forward"])
def test_event_ref_requires_earlier_event_from_same_run(plan, condition):
    if condition == "wrong_kind":
        plan["operations"][-1]["event_ref"] = "closed"
    elif condition == "other_run":
        plan["runs"].append({"ref": "other", "trigger_nodes": [{"id": "existing"}]})
        plan["operations"][-1]["run_ref"] = "other"
    else:
        plan["operations"][-2:] = reversed(plan["operations"][-2:])
    with pytest.raises(InvalidWritePlan, match="event_ref"):
        validate_write_plan(plan)


def test_execution_context_distinguishes_local_and_stored_refs(plan):
    transaction = MagicMock()
    transaction.run.return_value.single.return_value = {"used": False}
    message = {"message_id": str(uuid4())}
    first = ActionContext(transaction, message, plan)
    second = ActionContext(transaction, message, plan)
    assert first.run_ids["run"] != second.run_ids["run"]
    first.temp_ids["a"] = "new-node"
    first.facts["closed"] = Fact("state_close", "period")
    assert first.resolve_node({"temp": "a"}) == "new-node"
    assert first.resolve_node({"id": "existing"}) == "existing"
    assert first.resolve_cause({"kind": "state_close", "ref": "closed"}) == Fact("state_close", "period")
    assert first.resolve_fact("closed", "state_close") == Fact("state_close", "period")
    assert first.resolve_cause({"kind": "event", "id": "stored"}) == Fact("event", "stored")
    with pytest.raises(InvalidWritePlan):
        first.resolve_cause({"kind": "state_open", "ref": "closed"})
    with pytest.raises(InvalidWritePlan):
        second.resolve_node({"temp": "a"})


def test_invalid_action_submission_fails_before_writer_is_called(plan):
    writer = MagicMock()
    execute = MagicMock()
    submission = {"request_id": str(uuid4()), "text": " ", "client_timestamp": "2026-11-15T11:31:00"}

    assert write_action(writer, submission, plan, execute)["code"] == "invalid_input"
    writer.write.assert_not_called()
    execute.assert_not_called()
