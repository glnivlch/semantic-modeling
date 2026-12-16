from concurrent.futures import ThreadPoolExecutor
import json
import os
from threading import Event
from uuid import uuid4

from neo4j import Transaction
from neo4j.exceptions import ServiceUnavailable
from neo4j.time import Date, DateTime
import pytest

from examples.neo4j_n101.input_data import load_input
from examples.neo4j_n101.materialize import load_reference
from examples.neo4j_n101.seed import DemoConflictError, DemoSeedError, matches_demo, seed_demo
from graph_neo4j import Neo4jGraphPort, message_write
from graph_neo4j.connection import open_driver
from graph_neo4j.schema import initialize_schema
from graph_neo4j.serialization import NODE_ID_KEYS, RELATIONSHIP_ID_KEYS
from write_test_support import WAIT, assert_message_insert_blocked


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]


@pytest.fixture(scope="module")
def store(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver


@pytest.fixture
def empty_db(store):
    settings, driver = store
    try:
        yield settings, driver, Neo4jGraphPort(driver, settings.database)
    finally:
        with driver.session(database=settings.database) as session:
            session.run("MATCH (n) DETACH DELETE n").consume()


def _raw_demo(driver, database):
    with driver.session(database=database) as session:
        nodes = session.run("MATCH (n) RETURN labels(n) AS labels, properties(n) AS props ORDER BY elementId(n)").data()
        links = session.run("MATCH (a)-[r]->(b) RETURN elementId(a) AS source, elementId(b) AS target, "
                            "type(r) AS type, properties(r) AS props ORDER BY elementId(r)").data()
    return nodes, links


def _native(properties):
    return {key: (DateTime if "T" in value else Date).from_iso_format(value)
            if key in {"timestamp", "event_timestamp", "start_date", "end_date"} else value
            for key, value in properties.items()}


def _install_legacy_fixture(driver, database, demo):
    """Материализовать старое представление только для регрессии совместимости."""
    by_id = {node["id"]: node["labels"][0] for node in demo.graph["nodes"]}
    with driver.session(database=database) as session, session.begin_transaction() as transaction:
        for node in demo.graph["nodes"]:
            label = by_id[node["id"]]
            props = _native(node["properties"])
            if label == "Message":
                props.update(request_id=demo.message["request_id"], message_no=1, status="ok",
                             result_json=json.dumps(demo.message["result"], ensure_ascii=False))
            transaction.run(f"CREATE (n:{label}) SET n = $props", props=props).consume()
        for link in demo.graph["relationships"]:
            kind = link["relationship_type"]
            assert kind in RELATIONSHIP_ID_KEYS
            source, target = by_id[link["from"]], by_id[link["to"]]
            transaction.run(
                f"MATCH (a:{source} {{{NODE_ID_KEYS[source]}: $source}}), (b:{target} {{{NODE_ID_KEYS[target]}: $target}}) "
                f"CREATE (a)-[r:{kind}]->(b) SET r = $props",
                source=link["from"], target=link["to"], props=_native(link["properties"]),
            ).consume()


def test_seed_rolls_back_then_repeats_and_reopens(empty_db, monkeypatch, run_demo_cli):
    settings, driver, port = empty_db
    example = load_input()
    finish = message_write.finalize_action

    def fail_after_writes(*args):
        finish(*args)
        raise ValueError("forced rollback after result was stored")

    with monkeypatch.context() as patch:
        patch.setattr(message_write, "finalize_action", fail_after_writes)
        with pytest.raises(DemoSeedError, match="storage_unavailable"):
            seed_demo(driver, settings.database, example)
    assert _raw_demo(driver, settings.database) == ([], [])

    result = run_demo_cli(settings)
    assert result.returncode == 0 and "Н-101 загружен" in result.stdout, result.stderr
    before = port.load_state()
    reference = load_reference()
    assert matches_demo(before, reference)
    assert before["history"][0] == port.find_message(example.submission["request_id"])
    assert before["history"][0]["message_id"] != reference.message["message_id"]
    raw = _raw_demo(driver, settings.database)
    repeat = run_demo_cli(settings)
    assert repeat.returncode == 0 and "совпадение проверено" in repeat.stdout, repeat.stderr
    assert _raw_demo(driver, settings.database) == raw and port.load_state() == before

    with open_driver(settings) as reopened:
        assert seed_demo(reopened, settings.database, example) is False
        with reopened.session(database=settings.database) as session:
            rows = session.run("MATCH (m:Message) RETURN m.result_json AS result").single(strict=True)
            assert json.loads(rows["result"]) == before["history"][0]["result"]
            session.run("MATCH (n:Denotate {name: 'Насос Н-101'}) SET n.name = 'Изменённый насос'").consume()

        with pytest.raises(DemoConflictError):
            seed_demo(reopened, settings.database, example)
        with reopened.session(database=settings.database) as session:
            assert session.run("MATCH (n:Denotate {name: 'Изменённый насос'}) RETURN count(n) AS total").single()["total"] == 1


def test_seed_recognizes_exact_legacy_ids_graph_and_history(empty_db, run_demo_cli):
    settings, driver, port = empty_db
    demo = load_reference()
    _install_legacy_fixture(driver, settings.database, demo)
    raw = _raw_demo(driver, settings.database)
    state = port.load_state()
    assert state["history"] == [demo.message]
    for key in ("nodes", "relationships"):
        assert state["graph"][key] == sorted(demo.graph[key], key=lambda item: item["id"])
    response = run_demo_cli(settings)
    assert response.returncode == 0 and "совпадение проверено" in response.stdout, response.stderr
    assert _raw_demo(driver, settings.database) == raw and port.load_state() == state


def test_seed_refuses_foreign_data(empty_db, run_demo_cli):
    settings, driver, _ = empty_db
    with driver.session(database=settings.database) as session:
        session.run("CREATE (:Foreign {name: 'Existing data'})").consume()

    result = run_demo_cli(settings)
    assert result.returncode == 1
    assert "Загрузка отменена" in result.stderr
    with driver.session(database=settings.database) as session:
        assert session.run("MATCH (n) RETURN labels(n) AS labels, n.name AS name").data() == [
            {"labels": ["Foreign"], "name": "Existing data"},
        ]


def _other_submission():
    return {"request_id": str(uuid4()), "text": "Другой каталог", "client_timestamp": "2026-11-15T11:50:00"}


def _other_plan():
    return {"kind": "write", "runs": [{"ref": "main", "trigger_nodes": [{"temp": "a"}]}], "operations": [
        {"op": "create_node", "run_ref": "main", "temp": "a", "name": "Каталог", "properties": {}},
    ]}


@pytest.mark.parametrize("mode", ["partial", "message_only", "request_conflict", "extended"])
def test_seed_refuses_incomplete_or_extended_history_without_changes(empty_db, mode):
    settings, driver, port = empty_db
    example = load_input()
    if mode == "request_conflict":
        other = {**example.submission, "text": "Другой текст"}
        assert port.save_question(other, "Ответ", [])["kind"] == "question"
    else:
        assert seed_demo(driver, settings.database, example)
        if mode == "extended":
            assert port.apply_write(_other_submission(), _other_plan())["kind"] == "action"
        else:
            with driver.session(database=settings.database) as session:
                query = ("MATCH (n:Version) WITH n LIMIT 1 DETACH DELETE n" if mode == "partial"
                         else "MATCH (n) WHERE NOT n:Message DETACH DELETE n")
                session.run(query).consume()
    raw = _raw_demo(driver, settings.database)
    with pytest.raises(DemoConflictError):
        seed_demo(driver, settings.database, example)
    assert _raw_demo(driver, settings.database) == raw


@pytest.mark.parametrize("committed", [True, False])
def test_seed_reconciles_unknown_commit_without_resending(empty_db, monkeypatch, committed):
    settings, driver, port = empty_db
    example = load_input()
    commit = Transaction.commit
    write_commit = message_write._commit
    calls = []

    def lose_confirmation(transaction):
        calls.append(transaction)
        if committed:
            commit(transaction)
        raise ServiceUnavailable("lost confirmation")

    def write_with_fault(transaction, message):
        with monkeypatch.context() as patch:
            patch.setattr(Transaction, "commit", lose_confirmation)
            return write_commit(transaction, message)

    monkeypatch.setattr(message_write, "_commit", write_with_fault)
    if committed:
        assert seed_demo(driver, settings.database, example)
        assert matches_demo(port.load_state(), load_reference())
    else:
        with pytest.raises(DemoSeedError, match="commit_unknown"):
            seed_demo(driver, settings.database, example)
        assert _raw_demo(driver, settings.database) == ([], [])
    assert len(calls) == 1


@pytest.mark.parametrize("first_kind", ["seed", "action", "question", "rollback"])
def test_seed_checks_empty_after_admission(empty_db, monkeypatch, first_kind):
    settings, driver, port = empty_db
    example = load_input()
    first_submission = example.submission if first_kind == "seed" else _other_submission()
    holding, release = Event(), Event()
    commit = message_write._commit

    def hold_first(transaction, message):
        if message["request_id"] == first_submission["request_id"] and not holding.is_set():
            holding.set()
            assert release.wait(WAIT * 2)
            if first_kind == "rollback":
                raise ValueError("rollback first writer")
        return commit(transaction, message)

    def start_first():
        if first_kind == "seed":
            return seed_demo(driver, settings.database, example)
        if first_kind == "question":
            return port.save_question(first_submission, "Ответ", [])
        return port.apply_write(first_submission, _other_plan())

    monkeypatch.setattr(message_write, "_commit", hold_first)
    with open_driver(settings) as other, ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(start_first)
        try:
            assert holding.wait(WAIT)
            second = pool.submit(seed_demo, other, settings.database, example)
            assert_message_insert_blocked(driver, settings.database, example.submission["request_id"])
        finally:
            release.set()
        first_result = first.result(timeout=WAIT)
        if first_kind in {"action", "question"}:
            with pytest.raises(DemoConflictError):
                second.result(timeout=WAIT)
            assert port.load_state()["history"] == [first_result]
            assert port.find_message(example.submission["request_id"]) is None
        else:
            if first_kind == "seed":
                assert first_result is True and second.result(timeout=WAIT) is False
            else:
                assert first_result["code"] == "storage_unavailable" and second.result(timeout=WAIT) is True
            assert matches_demo(port.load_state(), load_reference())


@pytest.mark.parametrize("later_operation", ["create", "close"])
def test_seed_can_verify_own_commit_after_another_writer_is_admitted(empty_db, monkeypatch, later_operation):
    settings, driver, port = empty_db
    example = load_input()
    later = _other_submission()
    ready, release, later_done = Event(), Event(), Event()
    commit = message_write._commit
    load_state = Neo4jGraphPort.load_state
    open_period = []

    def hold_before_commit(transaction, message):
        if message["request_id"] == example.submission["request_id"]:
            open_period.append(next(row["edge"] for row in message["result"]["rows"]
                                    if row.get("edge", {}).get("relationship_type") == "STATE"))
            ready.set()
            assert release.wait(WAIT * 2)
        return commit(transaction, message)

    def wait_for_later_snapshot(self):
        if self._write_precondition is not None:
            assert later_done.wait(WAIT * 2)
        return load_state(self)

    monkeypatch.setattr(message_write, "_commit", hold_before_commit)
    monkeypatch.setattr(Neo4jGraphPort, "load_state", wait_for_later_snapshot)
    with open_driver(settings) as other, ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(seed_demo, driver, settings.database, example)
        try:
            assert ready.wait(WAIT)
            plan = _other_plan()
            if later_operation == "close":
                (period,) = open_period
                plan["runs"][0]["trigger_nodes"] = [{"id": period["from"]}]
                plan["operations"] = [{"op": "update_edge", "run_ref": "main", "edge_id": period["id"],
                                       "changes": {"active": False}}]
            second = pool.submit(Neo4jGraphPort(other, settings.database).apply_write, later, plan)
            assert_message_insert_blocked(driver, settings.database, later["request_id"])
            release.set()
            assert second.result(timeout=WAIT)["kind"] == "action"
        finally:
            release.set()
            later_done.set()
        assert first.result(timeout=WAIT) is True
    assert len(port.load_state()["history"]) == 2
    with pytest.raises(DemoConflictError):
        seed_demo(driver, settings.database, example)
