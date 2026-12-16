from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from threading import Event
from uuid import UUID, uuid4

from neo4j import Transaction
from neo4j.exceptions import IncompleteCommit
import pytest

from graph_neo4j import Neo4jGraphPort, message_write, write_ids
from graph_neo4j.action_write import write_action
from graph_neo4j.connection import open_driver
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.message_write import MessageWriter
from graph_neo4j.schema import initialize_schema
from graph_neo4j.serialization import serialize_node
from write_test_support import WAIT, assert_message_insert_blocked
from graph_neo4j.write_ids import WriteIds


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]


@pytest.fixture(scope="module")
def store(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver, Neo4jGraphPort(driver, settings.database)


def _submission():
    return {"request_id": str(uuid4()), "text": "Объект каталога", "client_timestamp": "2026-11-15T11:31:00"}


def _plan(*names):
    return {
        "kind": "write",
        "runs": [{"ref": name, "trigger_nodes": [{"temp": name}]} for name in names],
        "operations": [
            {"op": "create_node", "run_ref": name, "temp": name, "name": name, "properties": {}} for name in names
        ],
    }


def _insert_test_graph(transaction, context, operation):
    """Создать минимальный предметный граф исключительно для теста транзакций."""
    run_id = context.run_ids[operation["run_ref"]]
    node_id, version_id, link_id, start_id = (context.ids.object_id() for _ in range(4))
    record = transaction.run(
        "MATCH (m:Message {msg_id: $message}) "
        "CREATE (d:Denotate {id: $node, name: $name}), "
        "(v:Version {version_id: $version, version_no: 1, timestamp: m.timestamp, deleted: false, run_id: $run}), "
        "(d)-[:HAS_VERSION {version_ref_id: $link, timestamp: m.timestamp, run_id: $run}]->(v), "
        "(m)-[:START_ACTION {start_action_id: $start, timestamp: m.timestamp, run_id: $run}]->(d) "
        "RETURN properties(d) AS node, properties(v) AS version",
        message=context.message["message_id"], node=node_id, name=operation["name"], version=version_id,
        run=run_id, link=link_id, start=start_id,
    ).single(strict=True)
    context.temp_ids[operation["temp"]] = node_id
    return {"node": serialize_node("Denotate", record["node"]), "version": serialize_node("Version", record["version"])}


@pytest.mark.parametrize("first_commits,question_second", [(True, False), (False, False), (True, True)])
def test_message_insert_serializes_writers_and_preserves_snapshot(store, first_commits, question_second):
    settings, driver, port = store
    first, second = _submission(), _submission()
    old_state = port.load_state()
    last_number = max((item["message_no"] for item in old_state["history"]), default=0)
    inserted = Event()
    release = Event()
    entered_second = Event()
    observations = []

    def hold_first(transaction, context, operation):
        row = _insert_test_graph(transaction, context, operation)
        inserted.set()
        assert release.wait(WAIT * 2)
        if not first_commits:
            raise InvalidWritePlan("test rollback after graph changes")
        return row

    def execute_second(transaction, context, operation):
        entered_second.set()
        observations.append(transaction.run(
            "MATCH (m:Message {request_id: $id})-[:START_ACTION]->(d:Denotate) RETURN d.name AS name",
            id=first["request_id"],
        ).value())
        return _insert_test_graph(transaction, context, operation)

    def write_second():
        with open_driver(settings) as other:
            if question_second:
                return Neo4jGraphPort(other, settings.database).save_question(second, "Ответ", [])
            return write_action(MessageWriter(other, settings.database), second, _plan("second"), execute_second)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first_call = pool.submit(write_action, MessageWriter(driver, settings.database), first, _plan("first"), hold_first)
        try:
            assert inserted.wait(WAIT)
            second_call = pool.submit(write_second)
            assert_message_insert_blocked(driver, settings.database, second["request_id"])
            assert not entered_second.is_set()
            assert port.load_state() == old_state
        finally:
            release.set()
        first_result = first_call.result(timeout=WAIT)
        second_result = second_call.result(timeout=WAIT)

    assert second_result["message_no"] == last_number + (2 if first_commits else 1)
    if first_commits:
        assert first_result["message_no"] == last_number + 1
    else:
        assert first_result["code"] == "invalid_write_plan"
        assert port.find_message(first["request_id"]) is None
    if question_second:
        assert second_result["kind"] == "question"
    else:
        assert observations == ([["first"]] if first_commits else [[]])
    expected_history = old_state["history"] + ([first_result] if first_commits else []) + [second_result]
    new_state = port.load_state()
    assert new_state["history"] == expected_history
    expected_new_denotates = int(first_commits) + int(not question_second)
    assert len(new_state["graph"]["nodes"]) == len(old_state["graph"]["nodes"]) + expected_new_denotates * 3


def test_rolls_back_after_message_insert_and_after_an_incomplete_operation(store):
    settings, driver, port = store
    writer = MessageWriter(driver, settings.database)
    original = _submission()
    before = port.load_state()

    invalid_plan = _plan("invalid")
    invalid_plan["operations"][0]["run_ref"] = "undeclared"
    assert write_action(writer, original, invalid_plan, _insert_test_graph)["code"] == "invalid_write_plan"
    assert port.find_message(original["request_id"]) is None

    def reject_after_insert(transaction, context, operation):
        assert transaction.run(
            "MATCH (m:Message {request_id: $id}) RETURN m.kind AS kind", id=original["request_id"],
        ).single(strict=True)["kind"] == "action"
        raise InvalidWritePlan("test rollback before graph changes")

    assert write_action(writer, original, _plan("incomplete"), reject_after_insert)["code"] == "invalid_write_plan"
    assert port.find_message(original["request_id"]) is None
    assert port.load_state() == before

    def stop_after_first_operation(transaction, context, operation):
        if operation["name"] == "incomplete":
            return None
        return _insert_test_graph(transaction, context, operation)

    assert write_action(writer, original, _plan("written", "incomplete"), stop_after_first_operation)["code"] == (
        "storage_unavailable"
    )
    assert port.find_message(original["request_id"]) is None
    assert port.load_state() == before


def test_action_replay_and_commit_unknown_use_original_message(store, monkeypatch):
    settings, driver, port = store
    writer = MessageWriter(driver, settings.database)
    original = _submission()
    commit = Transaction.commit
    calls = []

    def lose_confirmation(transaction):
        commit(transaction)
        calls.append(transaction)
        raise IncompleteCommit("test lost confirmation")

    with monkeypatch.context() as patch:
        patch.setattr(Transaction, "commit", lose_confirmation)
        assert write_action(writer, original, _plan("committed"), _insert_test_graph)["code"] == "commit_unknown"
    assert len(calls) == 1
    saved = port.find_message(original["request_id"])
    assert saved["result"]["rows"][0]["node"]["properties"]["name"] == "committed"
    assert write_action(writer, original, {"kind": "read"}, _insert_test_graph) == saved
    conflict = write_action(writer, {**original, "text": "other"}, _plan("different"), _insert_test_graph)
    assert conflict["code"] == "request_id_conflict"
    assert port.load_state()["history"].count(saved) == 1


@pytest.mark.parametrize("conflicting_text", [False, True])
def test_concurrent_replay_resolves_request_id_before_checking_new_plan(store, conflicting_text):
    settings, driver, port = store
    original = _submission()
    repeat = {**original, "text": "Другой ввод"} if conflicting_text else original
    inserted, release = Event(), Event()
    before = port.load_state()

    def hold_first(queries, context, operation):
        row = _insert_test_graph(queries, context, operation)
        inserted.set()
        assert release.wait(WAIT * 2)
        return row

    def reject_executor(*_):
        pytest.fail("A replay must not execute a graph operation")

    with open_driver(settings) as other, ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(write_action, MessageWriter(driver, settings.database), original, _plan("original"), hold_first)
        try:
            assert inserted.wait(WAIT)
            second = pool.submit(
                write_action, MessageWriter(other, settings.database), repeat, {"kind": "read"}, reject_executor,
            )
            assert_message_insert_blocked(other, settings.database, original["request_id"])
        finally:
            release.set()
        saved = first.result(timeout=WAIT)
        replay = second.result(timeout=WAIT)

    if conflicting_text:
        assert replay["code"] == "request_id_conflict"
    else:
        assert replay == saved
    after = port.load_state()
    assert after["history"] == [*before["history"], saved]
    assert len(after["graph"]["nodes"]) == len(before["graph"]["nodes"]) + 3


@pytest.mark.parametrize("failure", ["commit", "finalize", "executor"])
def test_action_cannot_commit_before_finalization_or_leave_partial_changes(store, failure):
    settings, driver, port = store
    original = _submission()
    before = port.load_state()

    def fail_after_graph_write(queries, context, operation):
        row = _insert_test_graph(queries, context, operation)
        if failure == "commit":
            queries.commit()
        elif failure == "finalize":
            row["version"]["properties"]["bad_value"] = float("nan")
        else:
            raise RuntimeError("Injected executor or driver failure")
        return row

    outcome = write_action(MessageWriter(driver, settings.database), original, _plan("partial"), fail_after_graph_write)
    assert outcome["code"] == "storage_unavailable"
    assert port.find_message(original["request_id"]) is None
    assert port.load_state() == before


def test_action_executes_checked_copy_if_caller_changes_plan(store):
    settings, driver, _ = store
    plan = _plan("first step", "second step")

    def change_original_plan(queries, context, operation):
        if operation["name"] == "first step":
            plan["operations"].pop()
        return _insert_test_graph(queries, context, operation)

    saved = write_action(MessageWriter(driver, settings.database), _submission(), plan, change_original_plan)
    assert {row["node"]["properties"]["name"] for row in saved["result"]["rows"]} == {"first step", "second step"}


def test_executor_edits_do_not_change_reserved_message_or_previous_result_row(store):
    settings, driver, port = store
    writer = MessageWriter(driver, settings.database)
    original, another = _submission(), _submission()
    previous = write_action(writer, another, _plan("saved separately"), _insert_test_graph)
    emitted = []

    def reuse_output(queries, context, operation):
        row = _insert_test_graph(queries, context, operation)
        if emitted:
            emitted[0]["node"]["properties"]["name"] = "mutated"
            context.message["message_id"] = previous["message_id"]
        emitted.append(row)
        return row

    saved = write_action(writer, original, _plan("first row", "second row"), reuse_output)
    assert saved["request_id"] == original["request_id"]
    assert saved == port.find_message(original["request_id"])
    assert previous == port.find_message(another["request_id"])
    assert {row["node"]["properties"]["name"] for row in saved["result"]["rows"]} == {"first row", "second row"}


def test_run_id_search_covers_every_contract_reference_even_without_source_edge(store):
    settings, driver, port = store
    ids = [uuid4() for _ in range(7)]
    before = port.load_state()

    with driver.session(database=settings.database) as session, closing(session.begin_transaction()) as transaction:
        transaction.run(
            "CREATE (v:Version {run_id: $version}), (a:Denotate), (b:Denotate), "
            "(a)-[:HAS_VERSION {run_id: $version_link}]->(v), "
            "(a)-[:EVENT {run_id: $event}]->(b), (a)-[:STATE {run_id: $open, end_run_id: $close}]->(b), "
            "(:Message)-[:START_ACTION {run_id: $start}]->(a)",
            **dict(zip(("version", "version_link", "event", "open", "close", "start"), map(str, ids[:6]), strict=True)),
        ).consume()
        candidates = iter(ids)
        assert WriteIds(transaction, generate=lambda: next(candidates)).run_id() == str(ids[-1])

    assert port.load_state() == before


def test_exhausted_run_id_generation_rolls_back_reserved_message(store, monkeypatch):
    settings, driver, port = store
    original = _submission()
    before = port.load_state()
    candidates = iter((uuid4(), *([UUID(int=0)] * write_ids.MAX_ID_ATTEMPTS)))
    monkeypatch.setattr(write_ids, "uuid4", lambda: next(candidates))

    def reject_executor(*_):
        pytest.fail("No operation may run without its allocated run ID")

    result = write_action(MessageWriter(driver, settings.database), original, _plan("unallocated"), reject_executor)
    assert result["code"] == "storage_unavailable"
    assert port.find_message(original["request_id"]) is None
    assert port.load_state() == before
