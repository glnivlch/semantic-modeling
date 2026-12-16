from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from threading import Barrier, local
from uuid import UUID, uuid4

from jsonschema import Draft202012Validator
from neo4j import Transaction
from neo4j.exceptions import DriverError, IncompleteCommit
import pytest

from graph_neo4j import Neo4jGraphPort, message_write, write_ids
from graph_neo4j.connection import open_driver
from graph_neo4j.messages import insert_message, next_message_no, submission_timestamp
from graph_neo4j.schema import initialize_schema


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
DOCS = Path(__file__).resolve().parents[3] / "docs"


@pytest.fixture(scope="module")
def store(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver, Neo4jGraphPort(driver, settings.database)


def submission(text="Какие факты сохранены?"):
    return {"request_id": str(uuid4()), "text": text, "client_timestamp": "2026-11-15T11:31:00"}


def assert_contract(definition, value):
    schema = json.loads((DOCS / "graph-contract.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator({**schema, "$ref": f"#/$defs/{definition}"}).validate(value)


def test_saves_empty_and_existing_fixture_rows_and_restores_them(store):
    settings, driver, graph = store
    saved_fixture = json.loads((DOCS / "graph-exchange-fixtures.json").read_text(encoding="utf-8"))
    rows = saved_fixture["ui_responses"]["question"]["message"]["result"]["rows"]
    first, second = submission(), submission("Есть ли связь?")
    assert graph.find_message(first["request_id"]) is None
    empty = graph.save_question(first, "Данных нет.", [])
    populated = graph.save_question(second, "Есть основание.", rows)

    for message in (empty, populated):
        assert_contract("Message", message)
        assert UUID(message["message_id"]).version == 4
        assert message["message_id"] != message["request_id"]
        assert message["kind"] == "question"
    assert populated["message_no"] == empty["message_no"] + 1
    assert empty["result"] == {"rows": []}
    assert populated["result"] == {"rows": rows}
    assert [list(row) for row in populated["result"]["rows"]] == [list(row) for row in rows]

    with open_driver(settings) as reopened:
        reader = Neo4jGraphPort(reopened, settings.database)
        assert reader.find_message(first["request_id"]) == empty
        assert reader.find_message(second["request_id"]) == populated
    with driver.session(database=settings.database) as session:
        raw = session.run(
            "MATCH (m:Message {request_id: $id}) "
            "RETURN m.result_json AS result_json, valueType(m.timestamp) AS stamp, COUNT { (m)--() } AS links",
            id=second["request_id"],
        ).single(strict=True)
        assert json.loads(raw["result_json"]) == {"rows": rows}
        assert raw["stamp"] == "LOCAL DATETIME NOT NULL" and raw["links"] == 0


def test_action_history_uses_the_same_sequence_and_decoder(store):
    settings, driver, graph = store
    action = submission("Сохранено действие")
    with driver.session(database=settings.database) as session, session.begin_transaction() as transaction:
        saved = insert_message(
            transaction, action, submission_timestamp(action), next_message_no(transaction),
            "action", '{"rows":[]}',
        )
        transaction.commit()
    assert_contract("Message", saved)
    assert graph.find_message(action["request_id"]) == saved
    repeated = graph.save_question(action, "Новый ответ", [])
    assert repeated == saved
    question = graph.save_question(submission(), "Данных нет.", [])
    assert question["message_no"] == saved["message_no"] + 1


def test_missing_database_is_a_storage_error(store):
    _, driver, _ = store
    graph = Neo4jGraphPort(driver, "unavailable-messages-db")
    original = submission()
    assert graph.find_message(original["request_id"])["code"] == "storage_unavailable"
    assert graph.save_question(original, "Ответ", [])["code"] == "storage_unavailable"


def test_rejects_uuid_collisions_with_nodes_and_relationships(store, monkeypatch):
    settings, driver, graph = store
    original = submission()
    node_id, edge_id, free_id = (uuid4() for _ in range(3))
    with driver.session(database=settings.database) as session:
        session.run(
            "CREATE (:Denotate {id: $node_id})-[:STATE {state_id: $edge_id}]->(:Denotate {id: $other_id})",
            node_id=str(node_id), edge_id=str(edge_id), other_id=str(uuid4()),
        ).consume()
    candidates = iter((UUID(original["request_id"]), node_id, edge_id, free_id))
    monkeypatch.setattr(write_ids, "uuid4", lambda: next(candidates))

    saved = graph.save_question(original, "Ответ", [])

    assert saved["message_id"] == str(free_id)


@pytest.mark.parametrize("field,value", [("text", "Другой вопрос"), ("client_timestamp", "2026-11-15T11:32:00")])
def test_repeated_id_with_changed_submission_conflicts(store, field, value):
    _, _, graph = store
    original = submission()
    saved = graph.save_question(original, "Исходный ответ", [{"count": 2}])
    assert graph.save_question(original, "Пересчитанный ответ", []) == saved
    conflict = graph.save_question({**original, field: value}, "Другой ответ", [])
    assert_contract("PortError", conflict)
    assert conflict["code"] == "request_id_conflict"
    assert graph.find_message(original["request_id"]) == saved


@pytest.mark.parametrize("pattern", ["same", "different_ids", "different_text"])
def test_competing_writers_use_unique_request_ids_and_sequential_numbers(store, monkeypatch, pattern):
    settings, driver, graph = store
    first = submission()
    second = {
        "same": first,
        "different_ids": submission(),
        "different_text": {**first, "text": "Другой вопрос"},
    }[pattern]
    with driver.session(database=settings.database) as session:
        previous = session.run("MATCH (m:Message) RETURN coalesce(max(m.message_no), 0) AS n").single()["n"]

    barrier = Barrier(2, timeout=15)
    worker = local()

    def competing_number(transaction):
        number = next_message_no(transaction)
        if not getattr(worker, "synchronized", False):
            worker.synchronized = True
            barrier.wait()
        return number

    monkeypatch.setattr(message_write, "next_message_no", competing_number)

    def write(item):
        with open_driver(settings) as separate_driver:
            return Neo4jGraphPort(separate_driver, settings.database).save_question(item, "Ответ", [])

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(write, (first, second)))
    if pattern == "different_ids":
        assert sorted(message["message_no"] for message in results) == [previous + 1, previous + 2]
    else:
        saved = graph.find_message(first["request_id"])
        assert saved["message_no"] == previous + 1
        if pattern == "same":
            assert results == [saved, saved]
        else:
            assert saved in results
            assert [error["code"] for error in results if "code" in error] == ["request_id_conflict"]
    with driver.session(database=settings.database) as session:
        actual = session.run(
            "MATCH (m:Message) WHERE m.request_id IN $ids RETURN count(m) AS total",
            ids=[first["request_id"], second["request_id"]],
        ).single()["total"]
        assert actual == (2 if pattern == "different_ids" else 1)


def test_fault_after_insert_rolls_back_whole_message(store, monkeypatch):
    _, _, graph = store
    original = submission()

    def fail_after_insert(*args, **kwargs):
        insert_message(*args, **kwargs)
        raise DriverError("injected failure before commit")

    with monkeypatch.context() as patch:
        patch.setattr(message_write, "insert_message", fail_after_insert)
        failure = graph.save_question(original, "Ответ", [{"count": 2}])
    assert failure["code"] == "storage_unavailable"
    assert "Транзакция отменена" in failure["message"]
    assert graph.find_message(original["request_id"]) is None
    assert graph.save_question(original, "Ответ", [{"count": 2}])["result"] == {"rows": [{"count": 2}]}


def test_lost_confirmation_after_real_commit_is_reconciled_by_lookup(store, monkeypatch):
    _, _, graph = store
    original = submission()
    commit = Transaction.commit

    def lose_confirmation(transaction):
        commit(transaction)
        raise IncompleteCommit("injected lost confirmation")

    with monkeypatch.context() as patch:
        patch.setattr(Transaction, "commit", lose_confirmation)
        failure = graph.save_question(original, "Ответ", [{"count": 2}])
    assert_contract("PortError", failure)
    assert failure["code"] == "commit_unknown"
    saved = graph.find_message(original["request_id"])
    assert saved["result"] == {"rows": [{"count": 2}]}
    assert graph.save_question(original, "Другой результат", []) == saved
