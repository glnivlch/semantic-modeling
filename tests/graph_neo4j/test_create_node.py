from unittest.mock import Mock
from uuid import uuid4

from neo4j.time import DateTime
import pytest

from graph_neo4j.action_write import ActionContext, ActionQueries
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.serialization import MAX_SAFE_INTEGER
from graph_neo4j.write import create_node
from graph_neo4j.write_plan import validate_write_plan


def test_create_node_passes_values_as_parameters_and_registers_temp_after_both_writes():
    message_id, run_id, node_id, version_id, link_id = (str(uuid4()) for _ in range(5))
    stamp = DateTime(2026, 12, 16, 11, 12, 13)
    name = "Письмо '); MATCH (n) DETACH DELETE n //"
    properties = {"заметка`": "строка\n2026-12-16T01:02:03", "keywords": ["архив", "письмо"]}
    operation = {"op": "create_node", "temp": "letter", "run_ref": "catalog", "name": name, "properties": properties}
    node = {"id": node_id, "name": name}
    version = {
        **properties, "version_id": version_id, "version_no": 1, "deleted": False, "run_id": run_id, "timestamp": stamp,
    }
    context = Mock(spec=ActionContext)
    context.message = {"message_id": message_id}
    context.temp_ids = {}
    context.ids = Mock()
    context.ids.object_id.side_effect = [node_id, version_id, link_id]
    context.run_ids = {"catalog": run_id}
    queries = Mock(spec=ActionQueries)

    def run(query, **params):
        assert name not in query and "заметка`" not in query
        assert context.temp_ids == {}
        result = Mock()
        if "CREATE (d:Denotate" in query:
            assert params == {"message_id": message_id, "node_id": node_id, "name": name}
            result.single.return_value = {"node": node, "timestamp": stamp}
        else:
            assert "(d)-[:HAS_VERSION " in query and "->(v)" in query
            assert params == {"node_id": node_id, "properties": version, "link_id": link_id,
                              "run_id": run_id, "timestamp": stamp}
            result.single.return_value = {"version": version}
        return result

    queries.run.side_effect = run
    result = create_node(queries, context, operation)

    assert queries.run.call_count == 2
    assert context.ids.object_id.call_count == 3
    assert context.temp_ids == {"letter": node_id}
    assert result == {
        "node": {"type": "node", "labels": ["Denotate"], "id": node_id, "properties": node},
        "version": {"type": "node", "labels": ["Version"], "id": version_id,
                    "properties": {**version, "timestamp": "2026-12-16T11:12:13"}},
    }


@pytest.mark.parametrize("properties", [
    {"version_no": 7}, {"name": "reserved"}, {"timestamp": "2026-12-16T11:12:13"}, {"event_id": "reserved"},
    {"deleted": False}, {"value": None}, {"value": [None]}, {"value": ["a", 2]},
    {"value": {"nested": 1}}, {"value": [[1]]}, {"value": float("nan")},
    {"value": float("inf")}, {"value": -float("inf")}, {"value": MAX_SAFE_INTEGER + 1},
    {"value": -(MAX_SAFE_INTEGER + 1)}, {"value": [MAX_SAFE_INTEGER + 1]},
])
def test_create_node_inherits_plan_validation_for_invalid_properties(properties):
    plan = {
        "kind": "write", "runs": [{"ref": "catalog", "trigger_nodes": [{"temp": "letter"}]}],
        "operations": [{"op": "create_node", "run_ref": "catalog", "temp": "letter", "name": "Letter",
                        "properties": properties}],
    }
    with pytest.raises(InvalidWritePlan, match="format"):
        validate_write_plan(plan)
