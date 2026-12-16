import json
import os
from pathlib import Path
from uuid import uuid4

from jsonschema import Draft202012Validator
from neo4j import Transaction
import pytest

from examples.neo4j_n101.input_data import load_input
from examples.neo4j_n101.materialize import load_reference
from examples.neo4j_n101.seed import matches_demo
from graph_neo4j import Neo4jGraphPort, snapshot
from graph_neo4j.connection import open_driver
from graph_neo4j.schema import initialize_schema
from language.contract import validate_interpret_input


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
ROOT = Path(__file__).resolve().parents[3]


def _validate_bootstrap(state):
    schema = json.loads((ROOT / "docs" / "graph-contract.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator({**schema, "$ref": "#/$defs/Bootstrap"}).validate(state)
    assert json.loads(json.dumps(state, ensure_ascii=False, allow_nan=False)) == state


def _raw_state(driver, database):
    with driver.session(database=database) as session:
        return (
            sorted((record.data() for record in session.run(snapshot.READ_NODES)), key=lambda row: row["key"]),
            sorted((record.data() for record in session.run(
                "MATCH ()-[r]->() RETURN elementId(r) AS key, properties(r) AS stored"
            )), key=lambda row: row["key"]),
        )


def test_loads_empty_and_full_n101_with_history_after_reconnect(fresh_neo4j, run_demo_cli):
    settings, driver = fresh_neo4j
    port = Neo4jGraphPort(driver, settings.database)
    empty = port.load_state()
    assert empty == {"graph": {"nodes": [], "relationships": []}, "history": []}
    _validate_bootstrap(empty)

    initialize_schema(driver, settings.database)
    result = run_demo_cli(settings)
    assert result.returncode == 0, result.stderr

    expected = port.load_state()
    assert matches_demo(expected, load_reference())
    seeded = port.find_message(load_input().submission["request_id"])
    assert expected["history"] == [seeded]
    question = {
        "request_id": str(uuid4()), "text": "Сколько измерений?", "client_timestamp": "2026-11-10T10:04:00",
    }
    saved = port.save_question(question, "Два измерения.", [{"count": 2}])
    earlier = {**question, "request_id": str(uuid4()), "client_timestamp": "2026-11-09T10:04:00"}
    saved_earlier = port.save_question(earlier, "Нет сведений.", [])
    before = _raw_state(driver, settings.database)

    actual = port.load_state()
    assert actual["history"] == [seeded, saved, saved_earlier]
    assert [message["message_no"] for message in actual["history"]] == [1, 2, 3]
    assert saved["response_text"] == "Два измерения."
    assert saved["result"] == {"rows": [{"count": 2}]}
    assert saved_earlier["result"] == {"rows": []}
    assert actual["graph"] == expected["graph"]

    graph = actual["graph"]
    ids = {node["id"] for node in graph["nodes"]}
    assert {node["labels"][0] for node in graph["nodes"]} == {"Denotate", "Version", "Message"}
    assert saved["message_id"] not in ids and saved_earlier["message_id"] not in ids
    assert {relation["relationship_type"] for relation in graph["relationships"]} == {
        "EVENT", "STATE", "HAS_VERSION", "START_ACTION",
    }
    assert all({relation["from"], relation["to"]} <= ids for relation in graph["relationships"])
    _validate_bootstrap(actual)
    validate_interpret_input(question, graph)

    with open_driver(settings) as reopened_driver:
        assert Neo4jGraphPort(reopened_driver, settings.database).load_state() == actual
        assert Neo4jGraphPort(reopened_driver, "missing").load_state()["code"] == "storage_unavailable"
    assert _raw_state(driver, settings.database) == before


@pytest.mark.parametrize("higher_number_commits_first", [False, True])
def test_retries_when_atomic_graph_and_message_write_commits_mid_read(
    fresh_neo4j, monkeypatch, higher_number_commits_first,
):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    port = Neo4jGraphPort(driver, settings.database)
    request_id = str(uuid4())
    message_id, node_id, version_id, link_id, start_id, run_id = (str(uuid4()) for _ in range(6))

    expected_history = [(message_id, request_id)]
    with driver.session(database=settings.database) as writer_session:
        with writer_session.begin_transaction() as writer:
            writer.run(
                "WITH localdatetime('2026-11-10T10:03:00') AS stamp "
                "CREATE (m:Message {msg_id: $message, request_id: $request, message_no: 1, "
                "timestamp: stamp, text: 'Открыт новый объект', kind: 'action', status: 'ok', result_json: $result}), "
                "(d:Denotate {id: $node, name: 'Объект'}), "
                "(v:Version {version_id: $version, version_no: 1, timestamp: stamp, deleted: false, run_id: $run}), "
                "(m)-[:START_ACTION {start_action_id: $start, timestamp: stamp, run_id: $run}]->(d), "
                "(d)-[:HAS_VERSION {version_ref_id: $link, timestamp: stamp, run_id: $run}]->(v)",
                message=message_id, request=request_id, result='{"rows": []}', node=node_id,
                version=version_id, run=run_id, start=start_id, link=link_id,
            ).consume()
            if higher_number_commits_first:
                # Второй писатель уже получил больший номер. Его фиксация
                # оставляет max(message_no) неизменным при позднем COMMIT первого.
                question_id, question_request = str(uuid4()), str(uuid4())
                with driver.session(database=settings.database) as other_writer:
                    other_writer.run(
                        "CREATE (:Message {msg_id: $id, request_id: $request, message_no: 2, "
                        "timestamp: localdatetime('2026-11-10T10:04:00'), text: 'Что известно?', "
                        "kind: 'question', status: 'ok', result_json: $result, response_text: 'Есть сведения'})",
                        id=question_id, request=question_request, result='{"rows": []}',
                    ).consume()
                expected_history.append((question_id, question_request))

            visible = port.load_state()
            assert visible["graph"] == {"nodes": [], "relationships": []}
            assert [message["message_no"] for message in visible["history"]] == (
                [2] if higher_number_commits_first else []
            )

            original_run = Transaction.run
            node_reads = []

            def commit_between_reads(self, query, *args, **kwargs):
                if query == snapshot.READ_NODES:
                    node_reads.append(self)
                if query == snapshot.READ_RELATIONSHIPS and len(node_reads) == 1:
                    writer.commit()
                return original_run(self, query, *args, **kwargs)

            monkeypatch.setattr(Transaction, "run", commit_between_reads)
            actual = port.load_state()

    assert len(node_reads) == 2
    assert node_reads[0] is not node_reads[1]
    assert {node["id"] for node in actual["graph"]["nodes"]} == {node_id, version_id, message_id}
    assert [(message["message_id"], message["request_id"]) for message in actual["history"]] == expected_history
    _validate_bootstrap(actual)


def test_reports_corrupt_history_and_graph_links(fresh_neo4j, run_demo_cli):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    result = run_demo_cli(settings)
    assert result.returncode == 0, result.stderr
    port = Neo4jGraphPort(driver, settings.database)
    good = port.find_message(load_input().submission["request_id"])["result"]

    with driver.session(database=settings.database) as session:
        session.run("MATCH (m:Message) SET m.result_json = '{invalid}'").consume()
        error = port.load_state()
        assert error["code"] == "snapshot_unavailable"
        assert "формату" in error["message"]

        session.run("MATCH (m:Message) SET m.result_json = $result", result=json.dumps(good)).consume()
        session.run(
            "MATCH ()-[r:STATE]->() WITH r ORDER BY r.state_id LIMIT 1 SET r.active = false "
            "RETURN r.state_id AS id"
        ).consume()
        error = port.load_state()
        assert error["code"] == "snapshot_unavailable"
        assert "целостность" in error["message"]
        session.run(
            "MATCH ()-[r:STATE {active: false}]->() SET r.end_run_id = r.run_id"
        ).consume()
        _validate_bootstrap(port.load_state())

        event_ids = [record["id"] for record in session.run(
            "MATCH ()-[e:EVENT]->() RETURN e.event_id AS id ORDER BY id LIMIT 2"
        )]
        session.run(
            "MATCH ()-[a:EVENT {event_id: $first}]->(), ()-[b:EVENT {event_id: $second}]->() "
            "SET a.cause_kind = 'event', a.cause_id = b.event_id", first=event_ids[0], second=event_ids[1],
        ).consume()
        _validate_bootstrap(port.load_state())
        session.run(
            "MATCH ()-[a:EVENT {event_id: $first}]->(), ()-[b:EVENT {event_id: $second}]->() "
            "SET b.cause_kind = 'event', b.cause_id = a.event_id", first=event_ids[0], second=event_ids[1],
        ).consume()
        error = port.load_state()
        assert error["code"] == "snapshot_unavailable"
        assert "целостность" in error["message"]
        session.run("MATCH ()-[e:EVENT]->() REMOVE e.cause_kind, e.cause_id").consume()

        session.run(
            "MATCH (d)-[r:HAS_VERSION]->(v) WITH d, r, v LIMIT 1 "
            "WITH d, r, v, properties(r) AS props DELETE r "
            "CREATE (v)-[replacement:HAS_VERSION]->(d) SET replacement = props"
        ).consume()
        before = _raw_state(driver, settings.database)
        error = port.load_state()

    assert error["code"] == "snapshot_unavailable"
    assert "целостность" in error["message"]
    assert _raw_state(driver, settings.database) == before
