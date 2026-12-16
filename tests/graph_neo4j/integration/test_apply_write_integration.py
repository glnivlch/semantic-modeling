from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
from threading import Event
from time import perf_counter
from uuid import UUID, uuid4

from neo4j import READ_ACCESS, Transaction
from neo4j.exceptions import ServiceUnavailable
import pytest

from graph_neo4j import Neo4jGraphPort, message_write
from graph_neo4j.action_write import ActionQueries
from graph_neo4j.connection import open_driver
from graph_neo4j.contract import validate_contract
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.schema import initialize_schema
from graph_neo4j.write import write_action_sources
from language.contract import validate_interpret_input, validate_interpret_output

from write_test_support import WAIT, assert_message_insert_blocked


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
STAMP = "2026-11-15T11:50:00"
A, B = {"temp": "a"}, {"temp": "b"}


@pytest.fixture(scope="module")
def store(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver, Neo4jGraphPort(driver, settings.database)


def submission(text="Выставка", timestamp=STAMP):
    return {"request_id": str(uuid4()), "text": text, "client_timestamp": timestamp}


def create(temp, name, *, run="main", **properties):
    return {"op": "create_node", "run_ref": run, "temp": temp, "name": name, "properties": properties}


def update(target, *, run="main", event_ref=None, **changes):
    operation = {"op": "update_node", "run_ref": run, "target": target, "changes": changes}
    if event_ref is not None:
        operation["event_ref"] = event_ref
    return operation


def edge(source, target, kind, label, *, run="main", ref=None, cause=None, **properties):
    operation = {"op": "create_edge", "run_ref": run, "from": source, "to": target,
                 "type": kind, "label": label, "properties": properties}
    if ref is not None:
        operation["ref"] = ref
    if cause is not None:
        operation["cause_ref"] = cause
    return operation


def plan(*operations, triggers=(A,)):
    return {"kind": "write", "runs": [{"ref": "main", "trigger_nodes": list(triggers)}], "operations": list(operations)}


def assert_saved(port, sent, saved):
    validate_contract("Message", saved)
    assert (saved["request_id"], saved["timestamp"], saved["text"], saved["kind"], saved["status"]) == (
        sent["request_id"], sent["client_timestamp"], sent["text"], "action", "ok",
    )
    assert UUID(saved["message_id"]).version == 4
    assert port.find_message(sent["request_id"]) == saved
    state = port.load_state()
    validate_contract("Bootstrap", state)
    validate_interpret_input(sent, state["graph"])
    assert saved == state["history"][-1]
    return state


def test_mixed_plan_order_history_and_sources(store):
    settings, driver, port = store
    opening_submission = submission("Атлас размещён в зале", "2026-11-15T11:00:00")
    opening_plan = plan(create("a", "Атлас"), create("b", "Зал"), edge(A, B, "STATE", "экспонируется", active=True))
    opened = port.apply_write(opening_submission, opening_plan)
    first_rows = opened["result"]["rows"]
    a, b = [{"id": row["node"]["id"]} for row in first_rows[:2]]
    original = first_rows[2]["edge"]

    sent = submission("Атлас больше не экспонируется")
    graph_before = port.load_state()["graph"]
    validate_interpret_input(sent, graph_before)
    closing = {"op": "update_edge", "run_ref": "main", "edge_id": original["id"],
               "ref": "closed", "changes": {"active": False, "end_date": "2026-11-15T11:45:00"}}
    mixed = plan(
        create("c", "Этикетка", colour="синяя"), closing,
        edge(a, b, "EVENT", "снят с выставки", ref="notice", cause={"kind": "state_close", "ref": "closed"}),
        update({"temp": "c"}, event_ref="notice", colour="белая"), update({"temp": "c"}, colour="зелёная"),
        create("late", "Архив", run="archive"), edge(a, {"temp": "late"}, "STATE", "хранится", run="archive"),
        triggers=(a, {"temp": "late"}, a),
    )
    mixed["runs"].extend([{"ref": "archive", "trigger_nodes": [a]}, {"ref": "source_only", "trigger_nodes": [b]}])
    validate_interpret_output(mixed)
    saved = port.apply_write(sent, mixed)
    state = assert_saved(port, sent, saved)
    rows = saved["result"]["rows"]
    assert len(rows) == 7
    assert [rows[i]["version"]["properties"]["colour"] for i in (0, 3, 4)] == ["синяя", "белая", "зелёная"]
    assert [rows[i]["version"]["properties"]["version_no"] for i in (0, 3, 4)] == [1, 2, 3]
    closed, event, new_state = [rows[i]["edge"] for i in (1, 2, 6)]
    assert closed["id"] == original["id"] and closed["properties"]["end_date"] == "2026-11-15T11:45:00"
    assert closed["properties"]["run_id"] == original["properties"]["run_id"]
    props = event["properties"]
    assert (props["cause_kind"], props["cause_id"], props["run_id"]) == (
        "state_close", closed["id"], closed["properties"]["end_run_id"],
    )
    assert rows[3]["version"]["properties"]["event_id"] == event["id"]
    assert new_state["from"] == a["id"] and new_state["to"] == rows[5]["node"]["id"]
    assert port.find_message(opening_submission["request_id"]) == opened and "end_date" not in original["properties"]
    sources = [r for r in state["graph"]["relationships"] if r["from"] == saved["message_id"]]
    assert all(r["relationship_type"] == "START_ACTION" and r["properties"]["timestamp"] == STAMP for r in sources)
    assert Counter((r["properties"]["run_id"], r["to"]) for r in sources if r["to"] != b["id"]) == {
        (props["run_id"], a["id"]): 2, (props["run_id"], rows[5]["node"]["id"]): 1,
        (new_state["properties"]["run_id"], a["id"]): 1,
    }
    assert len(sources) == 5 and len({r["id"] for r in sources}) == 5
    assert sources and {r["properties"]["run_id"] for r in sources if r["to"] == b["id"]}.isdisjoint(
        {props["run_id"], new_state["properties"]["run_id"]},
    )
    with driver.session(database=settings.database, default_access_mode=READ_ACCESS) as session:
        raw = session.run("MATCH (m:Message {msg_id: $id}) RETURN m.result_json AS result", id=saved["message_id"])
        assert json.loads(raw.single(strict=True)["result"]) == saved["result"]


@pytest.mark.parametrize("failure", ["last_operation", "unknown_trigger", "start_action", "finalize"])
def test_rolls_back_every_stage(store, monkeypatch, failure):
    _, _, port = store
    sent = submission()
    before = port.load_state()
    writes = plan(create("a", "Временный узел"), create("b", "Временный зал"), triggers=(A, B))
    expected = "invalid_write_plan"
    reached = []
    if failure == "last_operation":
        writes["operations"].append(update({"id": str(uuid4())}, colour="синий"))
    elif failure == "unknown_trigger":
        writes["runs"][0]["trigger_nodes"][1] = {"id": str(uuid4())}
    elif failure == "start_action":
        expected = "storage_unavailable"
        original_run = ActionQueries.run

        def fail_second(queries, query, *args, **kwargs):
            if ":START_ACTION {start_action_id:" in query:
                reached.append(query)
                if len(reached) == 2:
                    raise ValueError("failure while writing second source")
            return original_run(queries, query, *args, **kwargs)

        monkeypatch.setattr(ActionQueries, "run", fail_second)
    elif failure == "finalize":
        expected = "storage_unavailable"

        def fail_result(rows):
            reached.extend(rows)
            raise ValueError("failed to encode result")

        monkeypatch.setattr("graph_neo4j.messages.encode_result", fail_result)
    assert port.apply_write(sent, writes)["code"] == expected
    assert port.find_message(sent["request_id"]) is None
    assert port.load_state() == before
    if failure in {"start_action", "finalize"}:
        assert len(reached) == 2


def test_action_can_delete_its_own_trigger_but_previously_deleted_trigger_is_rejected(store):
    _, _, port = store
    initial = port.apply_write(submission(), plan(create("a", "Старый зал")))
    node = {"id": initial["result"]["rows"][0]["node"]["id"]}
    sent = submission()
    deletion = port.apply_write(sent, plan(update(node, deleted=True), triggers=(node,)))
    before = assert_saved(port, sent, deletion)
    assert deletion["result"]["rows"][0]["version"]["properties"]["deleted"]
    rejected = submission()
    assert port.apply_write(rejected, plan(create("a", "Новый зал"), triggers=(node,)))["code"] == "invalid_write_plan"
    assert port.find_message(rejected["request_id"]) is None and port.load_state() == before


def test_replays_and_conflicts_share_history_with_questions(store):
    _, _, port = store
    first, second = submission(), submission()
    original = plan(create("a", "Экспонат"))
    saved = port.apply_write(first, original)
    question = port.save_question(second, "Готово", [])
    before = port.load_state()
    assert port.apply_write(first, original) == saved
    assert port.apply_write(first, plan(create("a", "Другой план"))) == saved
    assert port.apply_write(first, {"kind": "read"}) == saved
    assert port.apply_write(second, {"kind": "read"}) == question
    assert port.save_question(first, "Готово", []) == saved
    assert port.apply_write({**first, "text": "Конфликт"}, original)["code"] == "request_id_conflict"
    assert port.apply_write({**second, "client_timestamp": "2026-11-15T11:51:00"}, original)["code"] == "request_id_conflict"
    assert port.load_state() == before


@pytest.mark.parametrize("kind", ["action", "question"])
def test_submission_is_captured_before_opening_write_transaction(store, monkeypatch, kind):
    settings, driver, _ = store
    port = Neo4jGraphPort(driver, settings.database)
    sent = submission("Исходный текст")
    original = sent.copy()
    verify_schema = message_write.verify_schema

    def mutate_submission(session):
        sent.update(submission("Изменённый текст", "2026-11-15T12:00:00"))
        return verify_schema(session)

    monkeypatch.setattr(message_write, "verify_schema", mutate_submission)
    if kind == "action":
        saved = port.apply_write(sent, plan(create("a", "Атлас")))
    else:
        saved = port.save_question(sent, "Ответ", [])
    assert sent != original and port.find_message(sent["request_id"]) is None
    assert (saved["request_id"], saved["timestamp"], saved["text"], saved["kind"]) == (
        original["request_id"], original["client_timestamp"], original["text"], kind,
    )
    assert port.find_message(original["request_id"]) == saved
    assert port.load_state()["history"][-1] == saved


@pytest.mark.parametrize("mode", ["version", "open_state", "closed_cause", "event_cause"])
def test_rejects_reuse_of_saved_data_without_a_run_source(store, mode):
    settings, driver, port = store
    seeded = port.apply_write(submission(), plan(create("a", "Атлас"), create("b", "Зал")))["result"]["rows"]
    a, b = [{"id": row["node"]["id"]} for row in seeded]
    if mode == "version":
        run_id = seeded[0]["version"]["properties"]["run_id"]
        operation = update(a, colour="зелёный")
    elif mode == "event_cause":
        stored = port.apply_write(submission(), plan(edge(a, b, "EVENT", "выставлен"), triggers=(a,)))
        cause = stored["result"]["rows"][0]["edge"]
        run_id = cause["properties"]["run_id"]
        operation = edge(a, b, "EVENT", "объявлен", cause={"kind": "event", "id": cause["id"]})
    else:
        stored = port.apply_write(submission(), plan(edge(a, b, "STATE", "экспонируется", active=True), triggers=(a,)))
        state = stored["result"]["rows"][0]["edge"]
        close = {"op": "update_edge", "run_ref": "main", "edge_id": state["id"], "changes": {"active": False}}
        if mode == "closed_cause":
            closed = port.apply_write(submission(), plan(close, triggers=(a,)))["result"]["rows"][0]["edge"]
            run_id = closed["properties"]["end_run_id"]
            operation = edge(a, b, "EVENT", "снят с выставки", cause={"kind": "state_close", "id": state["id"]})
        else:
            run_id = state["properties"]["run_id"]
            operation = close

    before = port.load_state()
    corrupted = str(uuid4())
    change_source = "MATCH ()-[origin:START_ACTION {run_id: $old}]->() SET origin.run_id = $new"
    sent = submission()
    with driver.session(database=settings.database) as session:
        changed = session.run(change_source, old=run_id, new=corrupted).consume()
        assert changed.counters.properties_set == 1
        try:
            assert port.load_state()["code"] == "snapshot_unavailable"
            assert port.apply_write(sent, plan(operation, triggers=(a,)))["code"] == "storage_unavailable"
            assert port.find_message(sent["request_id"]) is None
        finally:
            session.run(change_source, old=corrupted, new=run_id).consume()
    assert port.load_state() == before


@pytest.mark.parametrize("mode", ["replay", "conflict", "distinct", "rollback"])
def test_concurrent_writer_waits_for_message_before_execution(store, monkeypatch, mode):
    settings, driver, port = store
    sent = submission()
    distinct = mode in {"distinct", "rollback"}
    second_submission = submission("Другая запись") if distinct else sent
    if mode == "conflict":
        second_submission = {**sent, "text": "Другой текст"}
    second_plan = plan(create("a", "Второй экспонат")) if distinct else {"kind": "read"}
    before = port.load_state()
    entered, release = Event(), Event()

    def hold(queries, context, checked):
        write_action_sources(queries, context, checked)
        if context.message["request_id"] == sent["request_id"]:
            entered.set()
            assert release.wait(WAIT * 2)
            if mode == "rollback":
                raise InvalidWritePlan("rollback after graph and sources were written")

    monkeypatch.setattr("graph_neo4j.port.write_action_sources", hold)
    with open_driver(settings) as other, ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(port.apply_write, sent, plan(create("a", "Оригинал")))
        try:
            assert entered.wait(WAIT)
            second = pool.submit(Neo4jGraphPort(other, settings.database).apply_write, second_submission, second_plan)
            assert_message_insert_blocked(driver, settings.database, second_submission["request_id"])
            assert port.load_state() == before
        finally:
            release.set()
        saved, result = first.result(timeout=WAIT), second.result(timeout=WAIT)
    if mode == "conflict":
        assert result["code"] == "request_id_conflict"
    elif mode == "replay":
        assert result == saved
    if mode == "rollback":
        assert saved["code"] == "invalid_write_plan" and port.find_message(sent["request_id"]) is None
        assert result["message_no"] == before["history"][-1]["message_no"] + 1
        assert assert_saved(port, second_submission, result)["history"] == [*before["history"], result]
    elif mode == "distinct":
        assert port.find_message(sent["request_id"]) == saved
        assert result["message_no"] == saved["message_no"] + 1
        assert assert_saved(port, second_submission, result)["history"] == [*before["history"], saved, result]
    else:
        assert assert_saved(port, sent, saved)["history"] == [*before["history"], saved]


def test_lost_commit_confirmation_is_recovered_through_find_message(store, monkeypatch):
    _, _, port = store
    sent = submission()
    commit = Transaction.commit
    calls = []

    def lose_confirmation(transaction):
        calls.append(transaction)
        commit(transaction)
        raise ServiceUnavailable("lost confirmation")

    with monkeypatch.context() as patch:
        patch.setattr(Transaction, "commit", lose_confirmation)
        assert port.apply_write(sent, plan(create("a", "Подтверждённый экспонат")))["code"] == "commit_unknown"
    assert len(calls) == 1
    saved = port.find_message(sent["request_id"])
    before = assert_saved(port, sent, saved)
    assert port.apply_write(sent, {"kind": "read"}) == saved and port.load_state() == before


def test_public_operation_limit(store):
    _, _, port = store
    sent = submission("Каталог из 200 экспонатов")
    full = plan(*(create(f"item_{i}", f"Экспонат {i}") for i in range(200)), triggers=({"temp": "item_199"},))
    started = perf_counter()
    saved = port.apply_write(sent, full)
    elapsed = perf_counter() - started
    print(f"apply_write 200 operations: {elapsed:.3f}s")
    assert len(saved["result"]["rows"]) == 200
    assert [row["node"]["properties"]["name"] for row in saved["result"]["rows"]] == [
        f"Экспонат {i}" for i in range(200)
    ]
    before = assert_saved(port, sent, saved)
    oversized = {**full, "operations": [*full["operations"], create("item_200", "Лишний экспонат")]}
    rejected = submission()
    assert port.apply_write(rejected, oversized)["code"] == "invalid_write_plan"
    assert port.find_message(rejected["request_id"]) is None and port.load_state() == before
