import os
from uuid import UUID, uuid4

from neo4j import READ_ACCESS
import pytest

from graph_neo4j import Neo4jGraphPort, write_ids
from graph_neo4j.action_write import Fact, write_action
from graph_neo4j.contract import validate_contract
from graph_neo4j.message_write import MessageWriter
from graph_neo4j.schema import initialize_schema
from graph_neo4j.write import create_event, create_node, create_state, update_edge, update_node
from language.contract import validate_interpret_input
from write_test_support import with_test_sources


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
STAMP = "2026-12-16T11:12:13"
TITLE = "Отметка '); MATCH (n) DETACH DELETE n //\n"


@pytest.fixture(scope="module")
def store(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver, Neo4jGraphPort(driver, settings.database), MessageWriter(driver, settings.database)


def _submission():
    return {"request_id": str(uuid4()), "text": "История выставки в библиотеке", "client_timestamp": STAMP}


def _node(temp, run="catalog"):
    return {"op": "create_node", "run_ref": run, "temp": temp, "name": temp,
            "properties": {"observed_on": "2026-12-14"}}


def _event(source, target, *, run="catalog", ref=None, cause=None, timestamp=None):
    operation = {"op": "create_edge", "type": "EVENT", "run_ref": run, "from": source, "to": target,
                 "label": TITLE, "properties": {}}
    if ref is not None:
        operation["ref"] = ref
    if cause is not None:
        operation["cause_ref"] = cause
    if timestamp is not None:
        operation["properties"]["event_timestamp"] = timestamp
    return operation


def _plan(*operations, triggers):
    return {"kind": "write", "operations": list(operations), "runs": [
        {"ref": run, "trigger_nodes": [trigger]} for run, trigger in triggers.items()
    ]}


def _execute(queries, context, operation):
    match operation["op"]:
        case "create_node":
            return create_node(queries, context, operation)
        case "update_node":
            return update_node(queries, context, operation)
        case "create_edge" if operation["type"] == "EVENT":
            return create_event(queries, context, operation)
        case "create_edge":
            return create_state(queries, context, operation)
        case "update_edge":
            return update_edge(queries, context, operation)
    pytest.fail(f"Unexpected operation {operation['op']}")


def _write(writer, submission, plan, execute=_execute):
    return write_action(writer, submission, plan, with_test_sources(plan, execute))


def _seed(writer):
    local = {"temp": "Книга"}
    saved = _write(writer, _submission(), _plan(_node("Книга"), _node("Выставка"), triggers={"catalog": local}))
    return tuple({"id": row["node"]["id"]} for row in saved["result"]["rows"])


def _assert_saved(port, submission, message):
    validate_contract("Message", message)
    assert port.find_message(submission["request_id"]) == message
    state = port.load_state()
    validate_contract("Bootstrap", state)
    validate_interpret_input(submission, state["graph"])
    assert message in state["history"]
    return state


def _assert_rejected(store, plan, execute=_execute):
    _, _, port, writer = store
    before = port.load_state()
    submission = _submission()
    assert _write(writer, submission, plan, execute)["code"] == "invalid_write_plan"
    assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == before


def test_events_keep_parallel_edges_depth_of_causes_direction_and_native_time(store, monkeypatch):
    settings, driver, port, writer = store
    ids = iter(UUID(f"72b86e34-2e52-4b72-a5c4-{i:012}") for i in range(1, 23))
    monkeypatch.setattr(write_ids, "uuid4", lambda: next(ids))
    local_a, local_b = {"temp": "Книга"}, {"temp": "Выставка"}
    submission = _submission()
    plan = _plan(_node("Книга"), _node("Выставка"), _event(local_a, local_b, timestamp="2026-12-14"),
                 _event(local_a, local_b), triggers={"catalog": local_a})
    saved = _write(writer, submission, plan)
    _assert_saved(port, submission, saved)
    a, b, root, parallel = saved["result"]["rows"]
    root = root["edge"]
    parallel = parallel["edge"]
    assert root["id"] != parallel["id"]
    assert all(edge["properties"]["label"] == TITLE and "cause_id" not in edge["properties"]
               for edge in (root, parallel))
    assert root["properties"]["event_timestamp"] == "2026-12-14"
    assert root["properties"]["event_time_source"] == "explicit"
    assert parallel["properties"]["event_timestamp"] == STAMP
    assert parallel["properties"]["event_time_source"] == "message_clock"
    assert a["version"]["properties"]["observed_on"] == "2026-12-14"

    stored_a, stored_b, local_c = {"id": a["node"]["id"]}, {"id": b["node"]["id"]}, {"temp": "Каталог"}
    more = _submission()
    next_plan = _plan(
        _node("Каталог", "review"),
        _event(stored_b, local_c, run="review", ref="child", cause={"kind": "event", "id": root["id"]},
               timestamp="2026-12-15T10:43:21"),
        _event(local_c, stored_a, run="publish", cause={"kind": "event", "ref": "child"}),
        triggers={"review": stored_b, "publish": local_c},
    )
    extended = _write(writer, more, next_plan)
    state = _assert_saved(port, more, extended)
    c, child_row, grandchild_row = extended["result"]["rows"]
    child, grandchild = child_row["edge"], grandchild_row["edge"]
    assert (root["from"], root["to"]) == (stored_a["id"], stored_b["id"])
    assert (child["from"], child["to"]) == (stored_b["id"], c["node"]["id"])
    assert (grandchild["from"], grandchild["to"]) == (c["node"]["id"], stored_a["id"])
    assert child["properties"]["cause_id"] == root["id"]
    assert grandchild["properties"]["cause_id"] == child["id"]
    assert child["properties"]["event_timestamp"] == "2026-12-15T10:43:21"
    assert all(edge["properties"]["timestamp"] == STAMP for edge in (root, parallel, child, grandchild))
    assert child_row["target"] == c["node"] and grandchild_row["target"] == a["node"]
    assert len({edge["properties"]["run_id"] for edge in (root, child, grandchild)}) == 3
    assert all(edge["properties"]["cause_kind"] == "event" for edge in (child, grandchild))
    ids = [obj["id"] for key in ("nodes", "relationships") for obj in state["graph"][key]]
    assert len(set(ids)) == len(ids)
    assert port.find_message(submission["request_id"])["result"] == saved["result"]
    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        actual = session.run(
            "MATCH ()-[e:EVENT]->() WHERE e.event_id IN $ids "
            "RETURN e.event_id AS id, valueType(e.timestamp) AS stamp, valueType(e.event_timestamp) AS time",
            ids=[root["id"], parallel["id"], child["id"]],
        )
        assert {rec["id"]: (rec["stamp"], rec["time"]) for rec in actual} == {
            root["id"]: ("LOCAL DATETIME NOT NULL", "DATE NOT NULL"),
            parallel["id"]: ("LOCAL DATETIME NOT NULL", "LOCAL DATETIME NOT NULL"),
            child["id"]: ("LOCAL DATETIME NOT NULL", "LOCAL DATETIME NOT NULL"),
        }


@pytest.mark.parametrize("side", ["source", "target"])
@pytest.mark.parametrize("invalid", ["unknown", "deleted"])
def test_rejects_unknown_or_deleted_event_endpoint(store, invalid, side):
    _, _, _, writer = store
    source, target = _seed(writer)
    bad = source if side == "source" else target
    if invalid == "deleted":
        operation = {"op": "update_node", "run_ref": "catalog", "target": bad, "changes": {"deleted": True}}
        saved = _write(writer, _submission(), _plan(operation, triggers={"catalog": bad}))
        assert saved["result"]["rows"][0]["version"]["properties"]["deleted"] is True
    else:
        bad = {"id": str(uuid4())}
    event = _event(bad, target) if side == "source" else _event(source, bad)
    _assert_rejected(store, _plan(event, triggers={"catalog": source}))


@pytest.mark.parametrize("timestamp", ["2026-02-29", "2026-11-15T24:00:00", "2026-11-15T00:00:00Z"])
def test_rejects_invalid_event_timestamp_and_rolls_back_earlier_writes(store, timestamp):
    a, b = {"temp": "a"}, {"temp": "b"}
    _assert_rejected(store, _plan(_node("a"), _node("b"), _event(a, b, timestamp=timestamp), triggers={"catalog": a}))


@pytest.mark.parametrize("mode", ["unknown", "wrong_kind", "forward", "permanent_bypass"])
def test_rejects_incorrect_cause_and_attempt_to_use_new_id_as_permanent(store, monkeypatch, mode):
    _, _, _, writer = store
    a, b = _seed(writer)
    root = _event(a, b, ref="root")
    if mode == "unknown":
        operations = [_event(a, b, cause={"kind": "event", "id": str(uuid4())})]
    elif mode == "wrong_kind":
        submission = _submission()
        saved = _write(writer, submission, _plan(root, triggers={"catalog": a}))
        event_id = saved["result"]["rows"][0]["edge"]["id"]
        operations = [_event(a, b, cause={"kind": "state_open", "id": event_id})]
    elif mode == "forward":
        operations = [_event(a, b, cause={"kind": "event", "ref": "root"}), root]
    else:
        message_id, run_id, fresh_event = (uuid4() for _ in range(3))
        candidates = iter((message_id, run_id, fresh_event))
        monkeypatch.setattr(write_ids, "uuid4", lambda: next(candidates))
        root.pop("ref")
        operations = [root, _event(a, b, cause={"kind": "event", "id": str(fresh_event)})]
    _assert_rejected(store, _plan(*operations, triggers={"catalog": a}))


def _state(a, b, properties):
    return {"op": "create_edge", "type": "STATE", "run_ref": "catalog", "from": a, "to": b,
            "label": "На выставке", "properties": properties, "ref": "opened"}


@pytest.mark.parametrize("reference", ["id", "ref"])
def test_state_open_and_confirmed_closure_can_be_causes(store, reference):
    _, _, port, writer = store
    a, b = _seed(writer)
    state_op = _state(a, b, {"active": True})
    submission = _submission()
    plan = _plan(state_op, _event(a, b, cause={"kind": "state_open", "ref": "opened"}), triggers={"catalog": a})
    opening = _write(writer, submission, plan)
    _assert_saved(port, submission, opening)
    state_row, open_cause = opening["result"]["rows"]
    state_id = state_row["edge"]["id"]
    assert open_cause["edge"]["properties"]["cause_id"] == state_id
    assert open_cause["edge"]["properties"]["cause_kind"] == "state_open"

    close_op = {"op": "update_edge", "run_ref": "catalog", "edge_id": state_id,
                "changes": {"active": False}, "ref": "closed"}
    submission = _submission()
    if reference == "id":
        closed = _write(writer, submission, _plan(close_op, triggers={"catalog": a}))
        assert closed["result"]["rows"][0]["edge"]["properties"]["end_run_id"]
        submission = _submission()
        operations = [_event(a, b, cause={"kind": "state_open", "id": state_id}),
                      _event(a, b, cause={"kind": "state_close", "id": state_id})]
    else:
        # Нижняя граница существовала в начале плана; верхняя ещё не была фактом по постоянному ID.
        _assert_rejected(store, _plan(close_op, _event(a, b, cause={"kind": "state_close", "id": state_id}),
                                     triggers={"catalog": a}))
        operations = [close_op, _event(a, b, cause={"kind": "state_close", "ref": "closed"})]
    saved = _write(writer, submission, _plan(*operations, triggers={"catalog": a}))
    _assert_saved(port, submission, saved)
    properties = saved["result"]["rows"][-1]["edge"]["properties"]
    assert (properties["cause_id"], properties["cause_kind"]) == (state_id, "state_close")


@pytest.mark.parametrize("end_date", [None, "2026-12-16", "2026-12-17", "2026-12-16T11:12:14"])
def test_unconfirmed_or_planned_closure_cannot_be_a_cause(store, end_date):
    _, _, _, writer = store
    a, b = _seed(writer)
    properties = {"end_date": end_date} if end_date is not None else {"active": True}
    saved = _write(writer, _submission(), _plan(_state(a, b, properties), triggers={"catalog": a}))
    state_id = saved["result"]["rows"][0]["edge"]["id"]
    _assert_rejected(store, _plan(_event(a, b, cause={"kind": "state_close", "id": state_id}), triggers={"catalog": a}))


@pytest.mark.parametrize("end_date", ["2026-12-15", STAMP])
def test_stored_closure_with_reached_calendar_or_exact_boundary_can_be_a_cause(store, end_date):
    _, _, port, writer = store
    a, b = _seed(writer)
    old = _write(writer, _submission(), _plan(_state(a, b, {"end_date": end_date}), triggers={"catalog": a}))
    state_id = old["result"]["rows"][0]["edge"]["id"]
    submission = _submission()
    plan = _plan(_event(a, b, cause={"kind": "state_close", "id": state_id}), triggers={"catalog": a})
    saved = _write(writer, submission, plan)
    _assert_saved(port, submission, saved)
    assert saved["result"]["rows"][0]["edge"]["properties"]["cause_id"] == state_id


def test_local_cause_must_belong_to_current_action(store):
    _, _, _, writer = store
    a, b = _seed(writer)
    old = _write(writer, _submission(), _plan(_event(a, b), triggers={"catalog": a}))
    old_event = old["result"]["rows"][0]["edge"]["id"]

    def replace_local_fact(queries, context, operation):
        row = _execute(queries, context, operation)
        if "ref" in operation:
            context.facts[operation["ref"]] = Fact("event", old_event)
        return row

    plan = _plan(_event(a, b, ref="new"), _event(a, b, cause={"kind": "event", "ref": "new"}), triggers={"catalog": a})
    _assert_rejected(store, plan, replace_local_fact)


def test_rolls_back_entire_event_chain_after_later_update_failure(store):
    _, _, _, writer = store
    a, b = _seed(writer)
    bad_target = {"id": str(uuid4())}
    update = {"op": "update_node", "run_ref": "catalog", "target": bad_target,
              "event_ref": "next", "changes": {"reviewed": True}}
    created = []

    def observe(queries, context, operation):
        row = _execute(queries, context, operation)
        if operation["op"] == "create_edge":
            created.append(row["edge"]["id"])
        return row

    plan = _plan(_event(a, b, ref="root"), _event(a, b, ref="next", cause={"kind": "event", "ref": "root"}),
                 update, triggers={"catalog": a})
    _assert_rejected(store, plan, observe)
    assert len(set(created)) == 2


def test_create_node_event_and_update_in_one_plan_preserve_previous_versions(store):
    _, _, port, writer = store
    a, b = {"temp": "Рецензент"}, {"temp": "Рукопись"}
    update = {"op": "update_node", "run_ref": "catalog", "target": b,
              "event_ref": "reviewed", "changes": {"reviewed": True}}
    followup = {"op": "update_node", "run_ref": "catalog", "target": b, "changes": {"copies": 2}}
    submission = _submission()
    plan = _plan(_node("Рецензент"), _node("Рукопись"), _event(a, b, ref="reviewed"), update, followup,
                 triggers={"catalog": a})
    saved = _write(writer, submission, plan)
    state = _assert_saved(port, submission, saved)
    _, first, review, second, third = saved["result"]["rows"]
    assert "event_id" not in first["version"]["properties"]
    assert second["version"]["properties"]["event_id"] == review["edge"]["id"]
    assert second["version"]["properties"]["run_id"] == review["edge"]["properties"]["run_id"]
    assert "event_id" not in third["version"]["properties"]
    assert all(row["version"] in state["graph"]["nodes"] for row in (first, second, third))
