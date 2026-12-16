from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from threading import Event
from uuid import uuid4

from neo4j import READ_ACCESS
import pytest

from graph_neo4j import Neo4jGraphPort
from graph_neo4j.action_write import write_action
from graph_neo4j.connection import open_driver
from graph_neo4j.contract import validate_contract
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.message_write import MessageWriter
from graph_neo4j.schema import initialize_schema
from graph_neo4j.write import create_event, create_node, create_state, update_edge, update_node
from language.contract import validate_interpret_input
from write_test_support import WAIT, assert_message_insert_blocked, with_test_sources


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
STAMP = "2026-12-16T11:12:13"
LABEL = "выставлена в зале `№ 2`"
A = {"temp": "a"}
B = {"temp": "b"}


@pytest.fixture(scope="module")
def store(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver, Neo4jGraphPort(driver, settings.database), MessageWriter(driver, settings.database)


def _submission(timestamp=STAMP):
    return {"request_id": str(uuid4()), "text": "История выставки в библиотеке", "client_timestamp": timestamp}


def _node(temp, name):
    return {"op": "create_node", "run_ref": "exhibition", "temp": temp, "name": name, "properties": {}}


def _state(source, target, *, label=LABEL, ref=None, **properties):
    operation = {"op": "create_edge", "type": "STATE", "run_ref": "exhibition", "from": source, "to": target,
                 "label": label, "properties": properties}
    if ref is not None:
        operation["ref"] = ref
    return operation


def _close(state_id, *, ref=None, **changes):
    operation = {"op": "update_edge", "run_ref": "exhibition", "edge_id": state_id,
                 "changes": {"active": False, **changes}}
    if ref is not None:
        operation["ref"] = ref
    return operation


def _event(source, target, cause=None):
    operation = {"op": "create_edge", "type": "EVENT", "run_ref": "exhibition", "from": source, "to": target,
                 "label": LABEL, "properties": {}}
    if cause is not None:
        operation["cause_ref"] = cause
    return operation


def _plan(*operations, trigger):
    return {"kind": "write", "operations": list(operations),
            "runs": [{"ref": "exhibition", "trigger_nodes": [trigger]}]}


def _execute(queries, context, operation):
    match operation["op"]:
        case "create_node":
            return create_node(queries, context, operation)
        case "update_node":
            return update_node(queries, context, operation)
        case "update_edge":
            return update_edge(queries, context, operation)
        case "create_edge" if operation["type"] == "EVENT":
            return create_event(queries, context, operation)
        case "create_edge":
            return create_state(queries, context, operation)
    pytest.fail(f"Unexpected operation {operation['op']}")


def _write(writer, submission, plan, execute=_execute):
    return write_action(writer, submission, plan, with_test_sources(plan, execute))


def _seed(writer):
    result = _write(writer, _submission(), _plan(_node("a", "Атлас"), _node("b", "Зал"), trigger=A))
    return tuple({"id": row["node"]["id"]} for row in result["result"]["rows"])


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


@pytest.mark.parametrize("properties", [
    {"start_date": "2026-12-14T11:00:00", "active": True},
    {"start_date": "2026-12-14", "end_date": "2026-12-15T11:00:00", "comment": "Завершено"},
    {"active": True, "comment": "Начало неизвестно"},
    {"start_date": "2026-12-10", "active": False},
    {"start_date": "2026-12-14T11:00:00", "end_date": "2026-12-20", "active": True},
    {"start_date": "2026-12-16", "end_date": "2026-12-16"},
    {"start_date": STAMP, "end_date": STAMP},
    {},
])
def test_state_preserves_boundaries_precision_activity_and_opening_source(store, properties):
    settings, driver, port, writer = store
    submission = _submission()
    plan = _plan(_node("a", "Атлас"), _node("b", "Зал"), _state(A, B, **properties), trigger=A)
    saved = _write(writer, submission, plan)
    state = _assert_saved(port, submission, saved)
    first, second, relation = saved["result"]["rows"]
    edge = relation["edge"]
    expected = {**properties, "label": LABEL, "state_id": edge["id"], "run_id": edge["properties"]["run_id"],
                "timestamp": STAMP}
    if "end_date" in properties or properties.get("active") is False:
        expected["end_run_id"] = expected["run_id"]
    assert edge["relationship_type"] == "STATE" and edge["properties"] == expected
    assert (edge["from"], edge["to"]) == (first["node"]["id"], second["node"]["id"])
    assert relation["source"] == first["node"] and relation["target"] == second["node"]
    assert edge in state["graph"]["relationships"]
    ids = [obj["id"] for key in ("nodes", "relationships") for obj in state["graph"][key]]
    assert len(set(ids)) == len(ids)

    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        row = session.run(
            "MATCH ()-[e:STATE {state_id: $id}]->() "
            "RETURN valueType(e.timestamp) AS stamp, valueType(e.start_date) AS start, valueType(e.end_date) AS end",
            id=edge["id"],
        ).single(strict=True)
        assert row["stamp"] == "LOCAL DATETIME NOT NULL"
        for field in ("start", "end"):
            value = properties.get(f"{field}_date")
            assert row[field] == ("NULL" if value is None else
                                  "LOCAL DATETIME NOT NULL" if "T" in value else "DATE NOT NULL")


def test_state_overlap_is_scoped_to_direction_pair_kind_and_exact_label(store):
    _, _, port, writer = store
    a, b = _seed(writer)
    bounds = {"start_date": "2026-12-14T10:00:00", "end_date": "2026-12-16T10:00:00"}
    seed = _write(writer, _submission(), _plan(_state(a, b, **bounds), trigger=a))["result"]["rows"][0]["edge"]
    fresh = {"temp": "elsewhere"}
    submission = _submission()
    plan = _plan(_node("elsewhere", "Запасной зал"), _state(a, fresh, **bounds), _state(b, a, **bounds),
                 _state(a, b, label=LABEL.upper(), **bounds), _event(a, b), trigger=a)
    saved = _write(writer, submission, plan)
    state = _assert_saved(port, submission, saved)
    assert seed in state["graph"]["relationships"]
    contained = {"start_date": "2026-12-14T11:00:00", "end_date": "2026-12-15T10:00:00"}
    _assert_rejected(store, _plan(_state(a, b, **contained), trigger=a))
    adjacent = {"start_date": "2026-12-16T10:00:00", "end_date": "2026-12-16T11:00:00"}
    result = _write(writer, _submission(), _plan(_state(a, b, **adjacent), trigger=a))
    assert result["result"]["rows"][0]["edge"]["id"] != seed["id"]


@pytest.mark.parametrize("properties", [
    {"start_date": "2026-12-17", "end_date": "2026-12-16T23:59:59"},
    {"start_date": "2026-02-29"}, {"active": "true"}, {"end_run_id": "unexpected"}, {"comment": None},
])
def test_rejects_bad_state_plan_without_persisting_earlier_nodes(store, properties):
    _assert_rejected(store, _plan(_node("a", "Атлас"), _node("b", "Зал"), _state(A, B, **properties), trigger=A))


def test_accepts_uncertain_overlap_and_rejects_proved_cross_precision_overlap_in_same_plan(store):
    _, _, port, writer = store
    a, b = _seed(writer)
    uncertain = _plan(_state(a, b, start_date="2026-12-16", end_date="2026-12-16"),
                      _state(a, b, start_date=STAMP, end_date="2026-12-16T12:00:00"), trigger=a)
    submission = _submission()
    saved = _write(writer, submission, uncertain)
    _assert_saved(port, submission, saved)
    first = _state(a, b, label="монтаж", start_date="2026-12-14", end_date="2026-12-16")
    second = _state(a, b, label="монтаж", start_date="2026-12-15T00:00:00", end_date="2026-12-16T00:00:00")
    observed = []

    def observe(queries, context, operation):
        row = _execute(queries, context, operation)
        observed.append(row["edge"]["id"])
        return row

    _assert_rejected(store, _plan(first, second, trigger=a), observe)
    assert len(observed) == 1


@pytest.mark.parametrize("ending", [{"end_date": "2026-12-14T12:00:00"}, {}, {"end_date": "2026-12-20"}])
def test_close_preserves_original_id_direction_properties_and_history(store, ending):
    _, _, port, writer = store
    a, b = _seed(writer)
    opening = _write(writer, _submission(), _plan(
        _state(a, b, start_date="2026-12-14T11:00:00", active=True, comment="На первом этаже"), trigger=a,
    ))
    opened = opening["result"]["rows"][0]["edge"]
    submission = _submission("2026-12-17T11:12:13")
    close_op = _close(opened["id"], comment="Снята с выставки", **ending)
    saved = _write(writer, submission, _plan(close_op, trigger=b))
    graph = _assert_saved(port, submission, saved)["graph"]
    closed = saved["result"]["rows"][0]["edge"]
    end_run_id = closed["properties"]["end_run_id"]
    assert end_run_id != opened["properties"]["run_id"]
    assert closed == {**opened, "properties": {**opened["properties"], **ending,
                      "active": False, "comment": "Снята с выставки", "end_run_id": end_run_id}}
    assert port.find_message(opening["request_id"]) == opening
    assert [edge for edge in graph["relationships"] if edge["id"] == opened["id"]] == [closed]
    _assert_rejected(store, _plan(_close(opened["id"], end_date="2026-12-19"), trigger=b))


def test_close_historical_state_can_use_edge_id_after_participant_was_deleted(store):
    _, _, port, writer = store
    a, b = _seed(writer)
    opened = _write(writer, _submission(), _plan(_state(a, b, active=True, comment="История"), trigger=a))
    state_id = opened["result"]["rows"][0]["edge"]["id"]
    deletion = {"op": "update_node", "run_ref": "exhibition", "target": b, "changes": {"deleted": True}}
    deleted = _write(writer, _submission(), _plan(deletion, trigger=a))
    assert deleted["result"]["rows"][0]["version"]["properties"]["deleted"] is True
    _assert_rejected(store, _plan(_state(a, b, active=True), trigger=a))
    submission = _submission()
    saved = _write(writer, submission, _plan(_close(state_id), trigger=a))
    _assert_saved(port, submission, saved)
    row = saved["result"]["rows"][0]
    assert row["target"]["id"] == b["id"] and row["edge"]["id"] == state_id
    assert row["edge"]["properties"]["comment"] == "История"


@pytest.mark.parametrize("mode", ["unknown", "event", "scheduled", "reverse", "bad_input"])
def test_rejects_invalid_close(store, mode):
    _, _, _, writer = store
    a, b = _seed(writer)
    if mode == "unknown":
        target = str(uuid4())
    else:
        properties = {"start_date": "2026-12-15T11:00:00"}
        if mode == "scheduled":
            properties["end_date"] = "2026-12-20"
        op = _event(a, b) if mode == "event" else _state(a, b, **properties)
        saved = _write(writer, _submission(), _plan(op, trigger=a))
        target = saved["result"]["rows"][0]["edge"]["id"]
    changes = {"active": True} if mode == "bad_input" else {"end_date": "2026-12-14"}
    _assert_rejected(store, _plan(_close(target, **changes), trigger=a))


@pytest.mark.parametrize("phase", ["opening", "closure"])
def test_failed_following_event_rolls_back_state_changes(store, phase):
    _, _, _, writer = store
    a, b = _seed(writer)
    if phase == "opening":
        first = _state(a, b, active=True)
    else:
        saved = _write(writer, _submission(), _plan(_state(a, b, active=True), trigger=a))
        first = _close(saved["result"]["rows"][0]["edge"]["id"])
    event = _event(a, b, cause={"kind": "state_close", "id": str(uuid4())})
    observed = []

    def observe(queries, context, operation):
        result = _execute(queries, context, operation)
        observed.append(result["edge"]["properties"]["active"])
        return result

    _assert_rejected(store, _plan(first, event, trigger=a), observe)
    assert observed == [phase == "opening"]


def test_close_and_reopen_in_one_plan_checks_updated_historical_period(store):
    _, _, port, writer = store
    a, b = _seed(writer)
    saved = _write(writer, _submission(), _plan(_state(a, b, start_date="2026-12-14T10:00:00"), trigger=a))
    opened = saved["result"]["rows"][0]["edge"]
    boundary = "2026-12-15T10:00:00"
    close = _close(opened["id"], end_date=boundary)
    _assert_rejected(store, _plan(close, _state(a, b, start_date="2026-12-15T09:00:00", end_date=STAMP), trigger=a))
    submission = _submission()
    result = _write(writer, submission, _plan(close, _state(a, b, start_date=boundary), trigger=a))
    assert result["result"]["rows"][0]["edge"]["id"] == opened["id"]
    assert result["result"]["rows"][1]["edge"]["id"] != opened["id"]
    assert port.find_message(saved["request_id"])["result"] == saved["result"]
    _assert_saved(port, submission, result)


def test_close_rejects_overlap_that_could_not_be_proved_until_end_was_known(store):
    _, _, _, writer = store
    a, b = _seed(writer)
    existing = _state(a, b, start_date="2026-12-14T10:00:00", end_date="2026-12-14T12:00:00")
    unbounded = _state(a, b, start_date="2026-12-14T11:00:00")
    result = _write(writer, _submission(), _plan(existing, unbounded, trigger=a))
    state_id = result["result"]["rows"][1]["edge"]["id"]
    _assert_rejected(store, _plan(_close(state_id, end_date="2026-12-14T13:00:00"), trigger=a))


def test_invalid_stored_state_is_storage_error_and_rolls_back_message(store):
    settings, driver, port, writer = store
    a, b = _seed(writer)
    opening = _state(a, b, start_date="2026-12-14T10:00:00", end_date="2026-12-14T12:00:00")
    result = _write(writer, _submission(), _plan(opening, trigger=a))
    state_id = result["result"]["rows"][0]["edge"]["id"]
    with driver.session(database=settings.database) as session:
        session.run(
            "MATCH ()-[e:STATE {state_id: $id}]->() SET e.end_date = date('2026-12-13')", id=state_id,
        ).consume()

    submission = _submission()
    assert _write(writer, submission, _plan(opening, trigger=a))["code"] == "storage_unavailable"
    assert port.find_message(submission["request_id"]) is None
    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        row = session.run(
            "MATCH (:Denotate {id: $source})-[e:STATE]->(:Denotate {id: $target}) RETURN count(e) AS count",
            source=a["id"], target=b["id"],
        ).single(strict=True)
        assert row["count"] == 1


def _remap_fixture(value, ids):
    if isinstance(value, dict):
        return {key: ids.get(item, item) if key in ("id", "edge_id") else _remap_fixture(item, ids)
                for key, item in value.items()}
    if isinstance(value, list):
        return [_remap_fixture(item, ids) for item in value]
    return value


@pytest.mark.parametrize("close_fixture", ["close_plan", "closing_cause_plan"])
def test_contract_e4_e5_preserve_opening_history_and_closure_cause(store, close_fixture):
    _, _, port, writer = store
    fixture_path = Path(__file__).resolve().parents[3] / "docs" / "graph-exchange-fixtures.json"
    examples = json.loads(fixture_path.read_text(encoding="utf-8"))
    a, b = _seed(writer)
    ids = {"a": a["id"], "b": b["id"]}

    def apply_fixture(plan, timestamp):
        submission = _submission(timestamp)
        result = _write(writer, submission, _remap_fixture(examples["fixtures"][plan], ids))
        state = _assert_saved(port, submission, result)
        return result, state

    opening, _ = apply_fixture("appointment_plan", examples["inputs"]["appointment"]["client_timestamp"])
    opened = opening["result"]["rows"][0]["edge"]
    ids["state_1"] = opened["id"]
    close_time = examples["inputs"]["close"]["client_timestamp"] if close_fixture == "close_plan" else (
        examples["semantic_cases"]["state_close_cause"]["later"]["properties"]["timestamp"]
    )
    closure, _ = apply_fixture(close_fixture, close_time)
    closed = closure["result"]["rows"][0]["edge"]
    resumption, state = apply_fixture("resume_plan", examples["inputs"]["resume"]["client_timestamp"])
    resumed = resumption["result"]["rows"][0]["edge"]
    assert closed["id"] == opened["id"] != resumed["id"]
    assert closed["properties"]["run_id"] == opened["properties"]["run_id"]
    assert closed["properties"]["end_run_id"] != opened["properties"]["run_id"]
    assert closed["properties"]["end_date"] == "2026-11-15T11:40:00"
    assert resumed["properties"]["start_date"] == "2026-11-15T11:45:00"
    assert port.find_message(opening["request_id"])["result"]["rows"][0]["edge"] == opened
    assert "end_date" not in opened["properties"]
    assert {edge["id"] for edge in state["graph"]["relationships"]
            if (edge["from"], edge["to"], edge["relationship_type"]) == (a["id"], b["id"], "STATE")} == {
        closed["id"], resumed["id"],
    }
    if close_fixture == "closing_cause_plan":
        cause = closure["result"]["rows"][1]["edge"]["properties"]
        assert (cause["cause_kind"], cause["cause_id"], cause["run_id"]) == (
            "state_close", closed["id"], closed["properties"]["end_run_id"],
        )


def test_event_can_use_local_opening_from_another_run(store):
    _, _, port, writer = store
    a, b = _seed(writer)
    state_op = _state(a, b, ref="opened", active=True)
    event_op = {**_event(a, b, {"kind": "state_open", "ref": "opened"}), "run_ref": "notice"}
    plan = _plan(state_op, event_op, trigger=a)
    plan["runs"].append({"ref": "notice", "trigger_nodes": [b]})
    submission = _submission()
    result = _write(writer, submission, plan)
    state_row, event_row = result["result"]["rows"]
    opened = state_row["edge"]
    event = event_row["edge"]["properties"]
    assert (event["cause_kind"], event["cause_id"]) == ("state_open", opened["id"])
    assert event["run_id"] != opened["properties"]["run_id"]
    _assert_saved(port, submission, result)


@pytest.mark.parametrize("mode", ["overlap", "double_close", "close_then_overlap", "close_then_adjacent", "rollback"])
def test_state_writers_serialize_and_recheck_period_after_admission(store, mode):
    settings, driver, port, writer = store
    a, b = _seed(writer)
    first, second = _submission(), _submission()
    boundary = "2026-12-15T10:00:00"
    if mode in ("overlap", "rollback"):
        first_op = _state(a, b, start_date="2026-12-14T10:00:00", end_date=boundary)
        second_op = _state(a, b, start_date="2026-12-14T11:00:00", end_date=STAMP)
    else:
        opened = _write(writer, _submission(), _plan(_state(a, b, start_date="2026-12-14T10:00:00"), trigger=a))
        state_id = opened["result"]["rows"][0]["edge"]["id"]
        first_op = _close(state_id, end_date=boundary)
        if mode == "double_close":
            second_op = _close(state_id)
        else:
            start = boundary if mode == "close_then_adjacent" else "2026-12-15T09:00:00"
            second_op = _state(a, b, start_date=start, end_date=STAMP)

    before = port.load_state()
    holding, release, entered_second = Event(), Event(), Event()

    def hold_first(queries, context, operation):
        row = _execute(queries, context, operation)
        holding.set()
        assert release.wait(WAIT * 2)
        if mode == "rollback":
            raise InvalidWritePlan("test rollback after creating a period")
        return row

    def execute_second(queries, context, operation):
        entered_second.set()
        return _execute(queries, context, operation)

    with open_driver(settings) as other, ThreadPoolExecutor(max_workers=2) as pool:
        first_call = pool.submit(_write, writer, first, _plan(first_op, trigger=a), hold_first)
        try:
            assert holding.wait(WAIT)
            second_call = pool.submit(_write, MessageWriter(other, settings.database), second,
                                      _plan(second_op, trigger=a), execute_second)
            assert_message_insert_blocked(driver, settings.database, second["request_id"])
            assert not entered_second.is_set()
            assert port.load_state() == before
        finally:
            release.set()
        first_result, second_result = first_call.result(timeout=WAIT), second_call.result(timeout=WAIT)

    history = list(before["history"])
    if mode == "rollback":
        assert first_result["code"] == "invalid_write_plan"
        assert port.find_message(first["request_id"]) is None
    else:
        _assert_saved(port, first, first_result)
        history.append(first_result)
    if mode in ("rollback", "close_then_adjacent"):
        _assert_saved(port, second, second_result)
        previous_number = history[-1]["message_no"]
        assert second_result["message_no"] == previous_number + 1
        history.append(second_result)
    else:
        assert second_result["code"] == "invalid_write_plan"
        assert port.find_message(second["request_id"]) is None
    assert port.load_state()["history"] == history
