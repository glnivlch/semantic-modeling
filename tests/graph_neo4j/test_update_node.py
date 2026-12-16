from datetime import datetime
from unittest.mock import Mock

import pytest

from graph_neo4j.action_write import ActionContext, ActionQueries
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.write import update_node
from graph_neo4j.write_plan import validate_write_plan


STAMP = datetime(2026, 12, 16, 11, 12, 13)


def _stored_version(number, *, deleted=False):
    return {
        "node": {"version_id": f"version-{number}", "version_no": number, "deleted": deleted,
                 "run_id": "old-run", "timestamp": STAMP, "title": "Письмо", "remove": True},
        "link": {"version_ref_id": f"link-{number}", "run_id": "old-run", "timestamp": STAMP},
        "labels": ["Version"], "owners": 1, "event_resolves": True,
    }


@pytest.fixture
def update_request():
    context = Mock(spec=ActionContext)
    context.message = {"message_id": "message"}
    context.run_ids = {"catalog": "new-run"}
    context.resolve_node.return_value = "letter"
    context.ids = Mock()
    context.ids.object_id.side_effect = ["new-version", "new-link"]
    queries = Mock(spec=ActionQueries)
    record = {"node": {"id": "letter", "name": "Письмо"}, "labels": ["Denotate"], "incoming": False,
              "timestamp": STAMP, "versions": [_stored_version(1)]}
    operation = {"op": "update_node", "run_ref": "catalog", "target": {"temp": "local"},
                 "changes": {"remove": None, "note`": "строка\nс кавычкой '"}}
    return queries, context, record, operation


def test_update_merges_highest_number_and_omits_previous_event(update_request):
    queries, context, record, operation = update_request
    newest = _stored_version(2)
    newest["node"].update(timestamp=datetime(2026, 12, 15), event_id="old-event", retained="Сохранить")
    newest["link"]["timestamp"] = newest["node"]["timestamp"]
    record["versions"].insert(0, newest)
    expected = {"version_id": "new-version", "version_no": 3, "deleted": False, "run_id": "new-run", "timestamp": STAMP,
                "title": "Письмо", "retained": "Сохранить", "note`": "строка\nс кавычкой '"}
    written = Mock()
    written.single.return_value = {"version": expected}
    queries.run.side_effect = [[record], written]

    result = update_node(queries, context, operation)

    context.resolve_node.assert_called_once_with({"temp": "local"})
    assert queries.run.call_args.kwargs == {"node_id": "letter", "link_id": "new-link", "run_id": "new-run",
                                          "timestamp": STAMP, "properties": expected}
    assert "note`" not in queries.run.call_args.args[0]
    assert result["version"]["properties"] == {**expected, "timestamp": "2026-12-16T11:12:13"}
    assert newest["node"]["event_id"] == "old-event" and newest["node"]["remove"] is True


@pytest.mark.parametrize("corruption", ["empty", "duplicate", "shared", "reverse", "run", "time", "event", "restored", "label"])
def test_corrupt_chain_is_a_storage_failure_before_allocating_ids(update_request, corruption):
    queries, context, record, operation = update_request
    (version,) = record["versions"]
    if corruption == "empty":
        record["versions"].clear()
    elif corruption == "duplicate":
        record["versions"].append(_stored_version(1))
    elif corruption == "shared":
        version["owners"] = 2
    elif corruption == "reverse":
        record["incoming"] = True
    elif corruption == "run":
        version["link"]["run_id"] = "wrong"
    elif corruption == "time":
        version["link"]["timestamp"] = datetime(2026, 12, 15)
    elif corruption == "event":
        version["node"]["event_id"] = "missing"
        version["event_resolves"] = False
    elif corruption == "restored":
        version["node"]["deleted"] = True
        record["versions"].append(_stored_version(2))
    else:
        version["labels"] = ["Denotate"]
    queries.run.return_value = [record]

    with pytest.raises(ValueError) as error:
        update_node(queries, context, operation)
    assert not isinstance(error.value, InvalidWritePlan)
    context.ids.object_id.assert_not_called()


@pytest.mark.parametrize("changes", [
    {"deleted": False}, {"deleted": None}, {"version_id": "reserved"}, {"version_no": 9}, {"run_id": "reserved"},
    {"timestamp": "reserved"}, {"event_id": "reserved"}, {"name": "reserved"},
    {"value": float("inf")}, {"value": {"nested": 1}}, {"value": [True, 1]}, {"value": 2**53},
])
def test_invalid_update_changes_fail_plan_validation(changes):
    target = {"id": "letter"}
    plan = {"kind": "write", "runs": [{"ref": "catalog", "trigger_nodes": [target]}], "operations": [
        {"op": "update_node", "run_ref": "catalog", "target": target, "changes": changes},
    ]}
    with pytest.raises(InvalidWritePlan):
        validate_write_plan(plan)
