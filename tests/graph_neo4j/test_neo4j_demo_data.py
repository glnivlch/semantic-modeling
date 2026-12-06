from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from uuid import UUID

from jsonschema import Draft202012Validator
import pytest

from demo_data import create_demo_graph
from graph_core import GraphCore
from examples.neo4j_n101.input_data import load_input


ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("definition", ["Submission", "WritePlan"])
def test_demo_conforms_to_revision_2_schema(definition):
    schema = json.loads((ROOT / "docs" / "graph-contract.schema.json").read_text(encoding="utf-8"))
    example = load_input()
    values = {"Submission": example.submission, "WritePlan": example.plan}
    Draft202012Validator({**schema, "$ref": f"#/$defs/{definition}"}).validate(values[definition])


def test_plan_has_ordered_references_without_inferred_causes():
    example = load_input()
    assert UUID(example.submission["request_id"]).version == 4
    runs = {run["ref"] for run in example.plan["runs"]}
    assert len(runs) == len(example.plan["runs"]) == 4
    known_temps, known_event_refs = set(), {}
    for operation in example.plan["operations"]:
        assert operation["run_ref"] in runs
        for field in ("from", "to", "target"):
            if field in operation:
                assert operation[field]["temp"] in known_temps
        if operation["op"] == "create_node":
            assert operation["temp"] not in known_temps
            known_temps.add(operation["temp"])
        elif operation["op"] == "create_edge" and operation["type"] == "EVENT":
            assert operation["ref"] not in known_event_refs
            known_event_refs[operation["ref"]] = operation["run_ref"]
            assert "cause_ref" not in operation
            assert operation["properties"]["event_timestamp"] < example.submission["client_timestamp"]
        elif operation["op"] == "update_node":
            assert known_event_refs[operation["event_ref"]] == operation["run_ref"]
    assert all(trigger["temp"] in known_temps for run in example.plan["runs"] for trigger in run["trigger_nodes"])


def test_preserves_legacy_facts_and_instants():
    with closing(GraphCore()) as old_graph:
        legacy = create_demo_graph(old_graph)
    operations = load_input().plan["operations"]
    initial = {op["properties"]["source_key"]: op for op in operations if op["op"] == "create_node"}
    edges = [op for op in operations if op["op"] == "create_edge"]
    legacy_to_demo = {key: op["temp"] for key, op in initial.items()}
    assert set(initial) == {node["id"] for node in legacy["nodes"]}
    local_zone = timezone(timedelta(hours=5))
    for old in legacy["nodes"]:
        node = initial[old["id"]]
        properties = node["properties"]
        assert node["name"] == old["label"]
        assert properties["category"] == old["type"]
        for key, value in old["properties"].items():
            if key == "occurred_at":
                edge = next(e for e in edges if e["to"]["temp"] == node["temp"] and e["type"] == "EVENT")
                actual = datetime.fromisoformat(edge["properties"]["event_timestamp"]).replace(tzinfo=local_zone)
                assert actual == datetime.fromisoformat(value)
            elif key == "observed_at":
                assert datetime.fromisoformat(properties[key]).replace(tzinfo=local_zone) == datetime.fromisoformat(value)
            else:
                assert properties[key] == value

    labels = {
        "HAS_COMPONENT": ("STATE", "содержит компонент"), "INSTALLED_ON": ("STATE", "установлен на"),
        "MONITORS": ("STATE", "контролирует температуру"), "PRODUCED_MEASUREMENT": ("EVENT", "выдал показание"),
        "MEASURES": ("STATE", "относится к объекту"),
    }
    expected = Counter()
    for edge in legacy["edges"]:
        if edge["relation"] == "HAS_EVENT":
            kind, label = "EVENT", "перегрелся" if edge["target"] == "event:overheat-001" else "остановился"
        else:
            kind, label = labels[edge["relation"]]
        expected[legacy_to_demo[edge["source"]], legacy_to_demo[edge["target"]], kind, label] += 1
    assert Counter(
        (e["from"]["temp"], e["to"]["temp"], e["type"], e["label"]) for e in edges
    ) == expected
