import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import UUID

from jsonschema import Draft202012Validator

from examples.neo4j_n101.input_data import DATA_DIR, load_input
from examples.neo4j_n101.materialize import load_reference


def test_legacy_n101_reference_has_contract_shape_and_exact_fixed_ids():
    root = Path(__file__).resolve().parents[2]
    schema = json.loads((root / "docs" / "graph-contract.schema.json").read_text(encoding="utf-8"))
    example = load_input()
    demo = load_reference()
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
    fixed = json.loads((DATA_DIR / "temporary_seed_ids.json").read_text(encoding="utf-8"))
    fixed_objects = {value for group in fixed.values() if isinstance(group, dict) for value in group.values()}
    assert set(ids) == {example.submission["request_id"], fixed["message"], *fixed_objects}


def test_n101_print_plan_works_with_invalid_neo4j_settings():
    root = Path(__file__).resolve().parents[2]
    expected = load_input()
    result = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", str(root / "scripts" / "seed_neo4j_demo.py"), "--print-plan"],
        cwd=root, env={**os.environ, "NEO4J_URI": "invalid"}, capture_output=True, encoding="utf-8", timeout=20,
    )
    assert result.returncode == 0 and not result.stderr
    assert json.loads(result.stdout) == {"submission": expected.submission, "plan": expected.plan}
