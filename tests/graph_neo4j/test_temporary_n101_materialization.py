import json
from pathlib import Path
from uuid import UUID

from jsonschema import Draft202012Validator

from examples.neo4j_n101.input_data import load_input
from examples.neo4j_n101.materialize import materialize


def test_temporary_materializer_emits_contract_snapshot_and_unique_ids():
    root = Path(__file__).resolve().parents[2]
    schema = json.loads((root / "docs" / "graph-contract.schema.json").read_text(encoding="utf-8"))
    example = load_input()
    demo = materialize(example)
    Draft202012Validator({**schema, "$ref": "#/$defs/Bootstrap"}).validate({
        "graph": demo.graph, "history": [demo.message],
    })

    nodes, edges = demo.graph["nodes"], demo.graph["relationships"]
    origins = [edge for edge in edges if edge["relationship_type"] == "START_ACTION"]
    ids = [item["id"] for item in nodes + edges]
    ids.extend(edge["properties"]["run_id"] for edge in origins)
    ids.append(example.submission["request_id"])
    assert len(ids) == len(set(ids))
    assert all(UUID(value).version == 4 for value in ids)
    assert len(demo.message["result"]["rows"]) == len(example.plan["operations"])
