from concurrent.futures import ThreadPoolExecutor
import os
from threading import Event
from uuid import uuid4

from neo4j import READ_ACCESS
from neo4j.exceptions import DriverError
import pytest

from graph_neo4j import Neo4jGraphPort
from graph_neo4j.action_write import ActionQueries, Fact, write_action
from graph_neo4j.connection import open_driver
from graph_neo4j.contract import validate_contract
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.message_write import MessageWriter
from graph_neo4j.schema import initialize_schema
from graph_neo4j.write import create_event, create_node, update_node
from language.contract import validate_interpret_input
from write_test_support import WAIT, assert_message_insert_blocked, with_test_sources


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
STAMP = "2026-12-16T11:12:13"


@pytest.fixture(scope="module")
def store(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver, Neo4jGraphPort(driver, settings.database), MessageWriter(driver, settings.database)


def _submission(timestamp=STAMP):
    return {"request_id": str(uuid4()), "text": "Обновление библиотечного каталога", "client_timestamp": timestamp}


def _create(temp="letter", *, properties=None):
    return {"op": "create_node", "temp": temp, "run_ref": "catalog", "name": "Письмо",
            "properties": {} if properties is None else properties}


def _update(target, changes, **fields):
    return {"op": "update_node", "target": target, "changes": changes, "run_ref": "catalog", **fields}


def _plan(*operations, trigger):
    return {"kind": "write", "operations": list(operations),
            "runs": [{"ref": "catalog", "trigger_nodes": [trigger]}]}


def _execute(queries, context, operation):
    if operation["op"] == "create_node":
        return create_node(queries, context, operation)
    assert operation["op"] == "update_node"
    return update_node(queries, context, operation)


def _write(writer, submission, plan, execute=_execute):
    return write_action(writer, submission, plan, with_test_sources(plan, execute))


def _seed(writer):
    local = {"temp": "letter"}
    saved = _write(writer, _submission(), _plan(_create(properties={"retained": "Серия", "remove": True}), trigger=local))
    return saved, {"id": saved["result"]["rows"][0]["node"]["id"]}


def _versions(graph, node_id):
    links = [e for e in graph["relationships"] if e["from"] == node_id and e["relationship_type"] == "HAS_VERSION"]
    linked = {e["to"]: e for e in links}
    versions = sorted((n for n in graph["nodes"] if n["id"] in linked), key=lambda n: n["properties"]["version_no"])
    for version in versions:
        link = linked[version["id"]]
        assert (link["properties"]["run_id"], link["properties"]["timestamp"]) == (
            version["properties"]["run_id"], version["properties"]["timestamp"],
        )
    return versions


def _assert_saved(port, submission, message):
    validate_contract("Message", message)
    assert port.find_message(submission["request_id"]) == message
    state = port.load_state()
    validate_contract("Bootstrap", state)
    validate_interpret_input(submission, state["graph"])
    assert message in state["history"]
    return state


def test_updates_temp_twice_and_preserves_every_version_and_result(store):
    _, _, port, writer = store
    local = {"temp": "letter"}
    special = "Строка '); MATCH (n) DETACH DELETE n //\n"
    submission = _submission()
    plan = _plan(
        _create(properties={"title": "Черновик", "retained": "Серия", "remove": True}),
        _update(local, {"title": "Чистовик", "remove": None, "note`": special}),
        _update(local, {"copies": 2, "title": "Публикация"}), trigger=local,
    )
    saved = _write(writer, submission, plan)
    graph = _assert_saved(port, submission, saved)["graph"]
    rows = saved["result"]["rows"]
    node_id = rows[0]["node"]["id"]
    assert all(row["node"] == rows[0]["node"] for row in rows)
    versions = _versions(graph, node_id)
    assert versions == [row["version"] for row in rows]
    first, second, third = [v["properties"] for v in versions]
    assert [v["version_no"] for v in (first, second, third)] == [1, 2, 3]
    assert {v["timestamp"] for v in (first, second, third)} == {STAMP}
    assert {v["run_id"] for v in (first, second, third)} == {first["run_id"]}
    assert first["title"] == "Черновик" and first["remove"] is True and "note`" not in first
    assert second["title"] == "Чистовик" and second["note`"] == special and "copies" not in second
    assert third["title"] == "Публикация" and third["copies"] == 2 and third["note`"] == special
    assert all(v["retained"] == "Серия" for v in (first, second, third))
    assert all("remove" not in v for v in (second, third))
    object_ids = [obj["id"] for key in ("nodes", "relationships") for obj in graph[key]]
    assert len(object_ids) == len(set(object_ids))


def test_updates_existing_node_from_latest_applied_version_even_with_client_clock_reversed(store):
    settings, driver, port, writer = store
    initial, target = _seed(writer)
    earlier = _submission("2026-12-15T10:00:00")
    corrected = _write(writer, earlier, _plan(_update(target, {"title": "Исправлено"}), trigger=target))
    final_submission = _submission()
    final = _write(writer, final_submission, _plan(_update(target, {"copies": 3}), trigger=target))
    graph = _assert_saved(port, final_submission, final)["graph"]
    versions = _versions(graph, target["id"])
    assert versions == [m["result"]["rows"][0]["version"] for m in (initial, corrected, final)]
    assert [v["properties"]["timestamp"] for v in versions] == [STAMP, earlier["client_timestamp"], STAMP]
    assert [v["properties"]["version_no"] for v in versions] == [1, 2, 3]
    assert final["result"]["rows"][0]["version"]["properties"]["title"] == "Исправлено"
    assert len({v["properties"]["run_id"] for v in versions}) == 3
    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        assert session.run(
            "MATCH (:Denotate {id: $id})-[h:HAS_VERSION]->(v:Version) WHERE v.version_no = 3 "
            "RETURN [valueType(v.timestamp), valueType(h.timestamp)] AS types",
            id=target["id"],
        ).single(strict=True)["types"] == ["LOCAL DATETIME NOT NULL"] * 2


def test_logical_deletion_preserves_properties_identity_and_history(store):
    _, _, port, writer = store
    initial, target = _seed(writer)
    original = _submission()
    deleted = _write(writer, original, _plan(_update(target, {"deleted": True, "remove": None}), trigger=target))
    snapshot = _assert_saved(port, original, deleted)
    row = deleted["result"]["rows"][0]
    assert row["node"] == initial["result"]["rows"][0]["node"]
    assert row["version"]["properties"]["deleted"] is True
    assert row["version"]["properties"]["retained"] == "Серия" and "remove" not in row["version"]["properties"]
    assert _versions(snapshot["graph"], target["id"]) == [initial["result"]["rows"][0]["version"], row["version"]]
    for changes in ({"title": "Нельзя менять"}, {"deleted": True}, {"deleted": False}):
        submission = _submission()
        assert _write(writer, submission, _plan(_update(target, changes), trigger=target))["code"] == "invalid_write_plan"
        assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == snapshot


@pytest.mark.parametrize("condition", ["unknown", "reserved", "later_unknown"])
def test_invalid_update_plan_leaves_no_committed_changes(store, condition):
    _, _, port, writer = store
    _, target = _seed(writer)
    unknown = {"id": str(uuid4())}
    plans = {
        "unknown": _plan(_update(unknown, {"title": "Absent"}), trigger=unknown),
        "reserved": _plan(_update(target, {"version_id": "Bad"}), trigger=target),
        "later_unknown": _plan(_update(target, {"title": "Temporary"}), _update(unknown, {"title": "Absent"}), trigger=target),
    }
    before = port.load_state()
    submission = _submission()
    observed = []

    def observe(queries, context, operation):
        row = _execute(queries, context, operation)
        observed.append(row["version"]["properties"]["version_no"])
        return row

    assert _write(writer, submission, plans[condition], observe)["code"] == "invalid_write_plan"
    assert observed == ([2] if condition == "later_unknown" else [])
    assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == before


def _test_event(queries, context, operation, *, mode):
    actual_operation = operation
    if mode == "other_run":
        context.run_ids["foreign"] = context.ids.run_id()
        actual_operation = {**operation, "run_ref": "foreign"}
    row = create_event(queries, context, actual_operation)
    if mode == "wrong_fact":
        context.facts[operation["ref"]] = Fact("state_open", row["edge"]["id"])
    elif mode == "missing":
        context.facts[operation["ref"]] = Fact("event", str(uuid4()))
    return row


@pytest.mark.parametrize("mode", ["match", "wrong_fact", "other_run", "missing"])
def test_event_ref_is_verified_against_actual_event_and_never_implicitly_inherited(store, mode):
    _, _, port, writer = store
    _, target = _seed(writer)
    _, source = _seed(writer)
    event = {"op": "create_edge", "run_ref": "catalog", "from": source, "to": target, "type": "EVENT", "label": "Reviewed",
             "properties": {}, "ref": "review"}
    plan = _plan(event, _update(target, {"reviewed": True}, event_ref="review"), _update(target, {"copies": 2}), trigger=source)
    submission = _submission()
    before = port.load_state()

    def execute(queries, context, operation):
        if operation["op"] == "create_edge":
            return _test_event(queries, context, operation, mode=mode)
        return _execute(queries, context, operation)

    result = _write(writer, submission, plan, execute)
    if mode == "match":
        state = _assert_saved(port, submission, result)
        event_row, second, third = result["result"]["rows"]
        assert second["version"]["properties"]["event_id"] == event_row["edge"]["id"]
        assert "event_id" not in third["version"]["properties"]
        assert _versions(state["graph"], target["id"])[1:] == [second["version"], third["version"]]
    else:
        assert result["code"] == "invalid_write_plan"
        assert port.find_message(submission["request_id"]) is None
        assert port.load_state() == before


def test_technical_failure_after_partial_new_version_rolls_back(store, monkeypatch):
    _, _, port, writer = store
    _, target = _seed(writer)
    before = port.load_state()
    submission = _submission()
    observed = []
    run = ActionQueries.run

    def fail_before_link(self, query, parameters=None, **kwargs):
        if "CREATE (v:Version)" in query:
            result = run(
                self, "CREATE (v:Version) SET v = $properties RETURN v.version_no AS number",
                properties=kwargs["properties"],
            ).single(strict=True)
            observed.append(result["number"])
            raise DriverError("injected failure before HAS_VERSION")
        return run(self, query, parameters, **kwargs)

    monkeypatch.setattr(ActionQueries, "run", fail_before_link)
    assert _write(writer, submission, _plan(_update(target, {"copies": 8}), trigger=target))["code"] == "storage_unavailable"
    assert observed == [2]
    assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == before


def test_corrupt_existing_chain_reports_storage_error_before_any_new_version(fresh_neo4j):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    port, writer = Neo4jGraphPort(driver, settings.database), MessageWriter(driver, settings.database)
    _, target = _seed(writer)
    with driver.session(database=settings.database) as session:
        session.run(
            "MATCH (d:Denotate {id: $node})-[h:HAS_VERSION]->(v:Version) "
            "CREATE (d)-[:HAS_VERSION {version_ref_id: $id, timestamp: h.timestamp, run_id: h.run_id}]->(v)",
            node=target["id"], id=str(uuid4()),
        ).consume()

    submission = _submission()
    result = _write(writer, submission, _plan(_update(target, {"copies": 8}), trigger=target))
    assert result["code"] == "storage_unavailable"
    assert port.find_message(submission["request_id"]) is None
    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        assert session.run("MATCH (v:Version) RETURN count(v) AS count").single(strict=True)["count"] == 1


@pytest.mark.parametrize("mode", ["changes", "delete_first", "delete_second"])
def test_concurrent_updates_recheck_latest_version_after_message_admission(store, mode):
    settings, driver, port, writer = store
    _, target = _seed(writer)
    before = port.load_state()
    first, second = _submission(), _submission()
    first_changes = {"deleted": True} if mode == "delete_first" else {"title": "Edited"}
    second_changes = {"deleted": True} if mode == "delete_second" else {"copies": 4}
    holding, release, entered_second = Event(), Event(), Event()

    def hold_first(queries, context, operation):
        row = _execute(queries, context, operation)
        holding.set()
        assert release.wait(WAIT * 2)
        return row

    def run_second(queries, context, operation):
        entered_second.set()
        return _execute(queries, context, operation)

    with open_driver(settings) as other, ThreadPoolExecutor(max_workers=2) as pool:
        first_call = pool.submit(_write, writer, first, _plan(_update(target, first_changes), trigger=target), hold_first)
        try:
            assert holding.wait(WAIT)
            second_call = pool.submit(_write, MessageWriter(other, settings.database), second,
                                      _plan(_update(target, second_changes), trigger=target), run_second)
            assert_message_insert_blocked(driver, settings.database, second["request_id"])
            assert not entered_second.is_set()
            assert port.load_state() == before
        finally:
            release.set()
        first_result, second_result = first_call.result(timeout=WAIT), second_call.result(timeout=WAIT)

    snapshot = _assert_saved(port, first, first_result)
    versions = _versions(snapshot["graph"], target["id"])
    if mode == "delete_first":
        assert second_result["code"] == "invalid_write_plan"
        assert port.find_message(second["request_id"]) is None
        assert [v["properties"]["version_no"] for v in versions] == [1, 2]
        assert versions[-1]["properties"]["deleted"] is True
    else:
        _assert_saved(port, second, second_result)
        assert second_result["message_no"] == first_result["message_no"] + 1
        assert [v["properties"]["version_no"] for v in versions] == [1, 2, 3]
        final = versions[-1]["properties"]
        assert final["title"] == "Edited" and final["retained"] == "Серия"
        if mode == "delete_second":
            assert final["deleted"] is True
        else:
            assert final["copies"] == 4 and final["deleted"] is False
