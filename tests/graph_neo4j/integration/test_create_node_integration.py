import os
from uuid import UUID, uuid4

from neo4j import READ_ACCESS
from neo4j.exceptions import DriverError
import pytest

from graph_neo4j import Neo4jGraphPort, write_ids
from graph_neo4j.action_write import ActionQueries, write_action
from graph_neo4j.contract import validate_contract
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.message_write import MessageWriter
from graph_neo4j.schema import initialize_schema
from graph_neo4j.serialization import MAX_SAFE_INTEGER
from graph_neo4j.write import create_node
from language.contract import validate_interpret_input
from write_test_support import with_test_sources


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
    return {"request_id": str(uuid4()), "text": "Пополнение библиотечного каталога", "client_timestamp": timestamp}


def _new_node(temp, *, name="Атлас", run="catalog", properties=None):
    return {"op": "create_node", "temp": temp, "run_ref": run, "name": name,
            "properties": {} if properties is None else properties}


def _plan(*operations, triggers=None):
    if triggers is None:
        triggers = {operations[0]["run_ref"]: [operations[-1]["temp"]]}
    return {"kind": "write", "operations": list(operations), "runs": [
        {"ref": run, "trigger_nodes": [{"temp": temp} for temp in nodes]} for run, nodes in triggers.items()
    ]}


def _with_test_sources(plan):
    def execute(queries, context, operation):
        row = create_node(queries, context, operation)
        assert context.resolve_node({"temp": operation["temp"]}) == row["node"]["id"]
        return row

    return with_test_sources(plan, execute)


def _saved_node_result(port, submission, saved):
    validate_contract("Message", saved)
    assert port.find_message(submission["request_id"]) == saved
    state = port.load_state()
    validate_contract("Bootstrap", state)
    validate_interpret_input(submission, state["graph"])
    assert next(item for item in state["history"] if item["request_id"] == submission["request_id"]) == saved
    return state["graph"]


def test_create_node_persists_first_version_and_direction_with_native_time(store, monkeypatch):
    settings, driver, port, writer = store
    submission = _submission()
    plan = _plan(_new_node("atlas"))
    ids = list(map(UUID, (f"894ebda1-3a93-4f66-87a2-{index:012d}" for index in range(1, 7))))
    candidates = iter(ids)
    monkeypatch.setattr(write_ids, "uuid4", lambda: next(candidates))

    saved = write_action(writer, submission, plan, _with_test_sources(plan))
    graph = _saved_node_result(port, submission, saved)
    message_id, run_id, node_id, version_id, link_id, source_id = map(str, ids)
    assert saved["message_id"] == message_id
    assert saved["result"] == {"rows": [{
        "node": {"type": "node", "id": node_id, "labels": ["Denotate"],
                 "properties": {"id": node_id, "name": "Атлас"}},
        "version": {"type": "node", "id": version_id, "labels": ["Version"], "properties": {
            "version_id": version_id, "version_no": 1, "deleted": False, "timestamp": STAMP, "run_id": run_id,
        }},
    }]}
    links = {item["id"]: item for item in graph["relationships"]}
    assert links[link_id] == {
        "type": "relationship", "id": link_id, "relationship_type": "HAS_VERSION", "from": node_id, "to": version_id,
        "properties": {"version_ref_id": link_id, "run_id": run_id, "timestamp": STAMP},
    }
    assert (links[source_id]["from"], links[source_id]["to"]) == (message_id, node_id)
    assert len({message_id, node_id, version_id, link_id, source_id}) == 5
    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        types = session.run(
            "MATCH (m:Message {msg_id: $message})-[:START_ACTION]->(d)-[r:HAS_VERSION]->(v) "
            "RETURN [valueType(m.timestamp), valueType(v.timestamp), valueType(r.timestamp)] AS types",
            message=message_id,
        ).single(strict=True)["types"]
    assert types == ["LOCAL DATETIME NOT NULL"] * 3


def test_create_nodes_preserves_properties_distinct_ids_and_run_context(store):
    settings, driver, port, writer = store
    submission = _submission()
    name = "Письмо '); MATCH (n) DETACH DELETE n //"
    properties = {
        "quoted` key": "a\n'b'\\c", "available": True, "minimum": -MAX_SAFE_INTEGER, "maximum": MAX_SAFE_INTEGER,
        "rating": 2.75, "texts": ["архив", "2026-11-15"], "flags": [False, True], "counts": [0, MAX_SAFE_INTEGER],
        "ratios": [1.5, 2.5], "numeric": [1, 2.5], "empty": [], "observed_at": "2026-10-11T12:13:14",
    }
    plan = _plan(
        _new_node("first", name=name, properties=properties), _new_node("second", name=name),
        _new_node("third", name=name, run="archive"), triggers={"catalog": ["second"], "archive": ["third"]},
    )

    saved = write_action(writer, submission, plan, _with_test_sources(plan))
    graph = _saved_node_result(port, submission, saved)
    rows = saved["result"]["rows"]
    assert [row["node"]["properties"]["name"] for row in rows] == [name] * 3
    assert len({row["node"]["id"] for row in rows}) == 3
    first, second, third = (row["version"]["properties"] for row in rows)
    assert {key: first[key] for key in properties} == properties
    assert first["run_id"] == second["run_id"] != third["run_id"]
    assert all(v["version_no"] == 1 and v["deleted"] is False and v["timestamp"] == STAMP for v in (first, second, third))
    source_targets = {edge["properties"]["run_id"]: edge["to"] for edge in graph["relationships"]
                      if edge["relationship_type"] == "START_ACTION" and edge["from"] == saved["message_id"]}
    assert source_targets == {first["run_id"]: rows[1]["node"]["id"], third["run_id"]: rows[2]["node"]["id"]}
    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        assert session.run(
            "MATCH (v:Version {version_id: $id}) RETURN valueType(v.observed_at) AS type",
            id=first["version_id"],
        ).single(strict=True)["type"] == "STRING NOT NULL"

    next_submission = _submission()
    next_plan = _plan(_new_node("first", name=name))
    other = write_action(writer, next_submission, next_plan, _with_test_sources(next_plan))
    _saved_node_result(port, next_submission, other)
    other_row = other["result"]["rows"][0]
    assert other_row["node"]["id"] not in {row["node"]["id"] for row in rows}
    assert other_row["version"]["properties"]["run_id"] not in {first["run_id"], third["run_id"]}
    assert port.find_message(submission["request_id"])["result"] == saved["result"]


@pytest.mark.parametrize("timestamp", ["2026-02-30T11:12:13", "2026-12-16T11:12:13.001", "2026-12-16T11:12:13+05:00"])
def test_create_node_rejects_invalid_submission_time_before_mutation(store, timestamp):
    _, _, port, writer = store
    before = port.load_state()
    submission = _submission(timestamp)
    plan = _plan(_new_node("invalid"))
    assert write_action(writer, submission, plan, _with_test_sources(plan))["code"] == "invalid_input"
    assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == before


def test_create_node_rolls_back_invalid_plan_before_creating_denotate(store):
    _, _, port, writer = store
    before = port.load_state()
    submission = _submission()
    plan = _plan(_new_node("invalid", properties={"version_id": "interfering ID"}))

    def reject_executor(*_):
        pytest.fail("An invalid plan must not reach the executor")

    assert write_action(writer, submission, plan, reject_executor)["code"] == "invalid_write_plan"
    assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == before


def test_create_node_rolls_back_denotate_if_first_version_cannot_be_written(store, monkeypatch):
    _, _, port, writer = store
    before = port.load_state()
    submission = _submission()
    plan = _plan(_new_node("unfinished"))
    run = ActionQueries.run
    observed = []

    def fail_before_version(self, query, parameters=None, **kwargs):
        if "CREATE (v:Version)" in query:
            record = run(
                self, "MATCH (d:Denotate {id: $id}) RETURN d.name AS name, EXISTS { (d)-[:HAS_VERSION]->() } AS linked",
                id=kwargs["node_id"],
            ).single(strict=True)
            observed.append((record["name"], record["linked"]))
            raise DriverError("injected failure before creating Version and HAS_VERSION")
        return run(self, query, parameters, **kwargs)

    monkeypatch.setattr(ActionQueries, "run", fail_before_version)
    assert write_action(writer, submission, plan, _with_test_sources(plan))["code"] == "storage_unavailable"
    assert observed == [("Атлас", False)]
    assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == before


def test_create_node_rolls_back_first_complete_node_after_later_operation_failure(store):
    _, _, port, writer = store
    before = port.load_state()
    submission = _submission()
    plan = _plan(_new_node("complete"), _new_node("fails"))
    observed = []

    def fail_later(queries, context, operation):
        if operation["temp"] == "fails":
            record = queries.run(
                "MATCH (:Denotate {id: $id})-[:HAS_VERSION]->(v:Version) RETURN v.version_no AS version_no",
                id=context.resolve_node({"temp": "complete"}),
            ).single(strict=True)
            observed.append(record["version_no"])
            raise InvalidWritePlan("injected failure in the subsequent operation")
        return create_node(queries, context, operation)

    assert write_action(writer, submission, plan, fail_later)["code"] == "invalid_write_plan"
    assert observed == [1]
    assert port.find_message(submission["request_id"]) is None
    assert port.load_state() == before
