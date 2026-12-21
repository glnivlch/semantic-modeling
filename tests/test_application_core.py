from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
from pathlib import Path
from threading import Event
from unittest.mock import Mock, call

import pytest

from application_core import ApplicationCore, GraphPort, LanguagePort
from graph_neo4j.contract import validate_contract


@pytest.fixture
def exchange():
    path = Path(__file__).resolve().parents[1] / "docs" / "graph-exchange-fixtures.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture
def ports(exchange):
    graph = Mock(spec=GraphPort)
    language = Mock(spec=LanguagePort)
    trace = Mock()
    trace.attach_mock(graph, "graph")
    trace.attach_mock(language, "language")
    graph.load_state.return_value = exchange["bootstrap"]["before_appointment"]
    graph.find_message.return_value = None
    return graph, language, trace


def fail(code):
    return {"code": code, "message": "Диагностика порта"}


def code(result):
    validate_contract("ErrorResponse", result)
    return result["error"]["code"]


def saved_message(submission, **values):
    return {
        "message_id": "saved-question", "request_id": submission["request_id"], "message_no": 42,
        "timestamp": submission["client_timestamp"], "text": submission["text"], "kind": "question",
        "status": "ok", "response_text": "Ответ", "result": {"rows": []}, **values,
    }


@pytest.mark.parametrize("empty", [False, True])
def test_question_saves_selected_original_rows_without_refresh(exchange, ports, empty):
    graph, language, trace = ports
    sample = exchange["fixtures"]
    submission = exchange["inputs"]["question"]
    snapshot = exchange["bootstrap"]["before_appointment"]["graph"]
    rows = [] if empty else [sample["neo4j_read"]["rows"][0], {"count": 3}, {"count": 4}]
    indices = [] if empty else [2, 0]
    selected = [rows[i] for i in indices]
    language.interpret.return_value = sample["read_plan"]
    graph.execute_read.return_value = {"rows": rows}
    language.answer.return_value = {"answer": "Ответ", "selected_row_indices": indices}
    graph.save_question.return_value = saved_message(submission, result={"rows": selected})

    core = ApplicationCore(graph, language)
    result = core.submit(submission)
    validate_contract("MessageResponse", result)
    assert result == {"message": graph.save_question.return_value}
    assert trace.mock_calls == [
        call.graph.load_state(), call.graph.find_message(submission["request_id"]),
        call.language.interpret(submission, snapshot), call.graph.execute_read(sample["read_plan"]),
        call.language.answer(submission, snapshot, sample["read_plan"], rows),
        call.graph.save_question(submission, "Ответ", selected),
    ]
    assert core.bootstrap()["history"][-1] == result["message"]


def test_language_cannot_mutate_original_rows_or_snapshot(exchange, ports):
    graph, language, _ = ports
    submission = exchange["inputs"]["question"]
    language.interpret.return_value = exchange["fixtures"]["read_plan"]
    graph.execute_read.return_value = {"rows": [{"count": 3}]}
    graph.save_question.return_value = saved_message(submission, result={"rows": [{"count": 3}]})

    def answer(sent, snapshot, read, rows):
        sent["text"] = "changed"
        snapshot["nodes"].clear()
        read["params"].clear()
        rows[0]["count"] = 999
        return {"answer": "Ответ", "selected_row_indices": [0]}

    language.answer.side_effect = answer
    core = ApplicationCore(graph, language)
    result = core.submit(submission)
    assert result == {"message": graph.save_question.return_value}
    graph.save_question.assert_called_once_with(submission, "Ответ", [{"count": 3}])
    result["message"]["text"] = "also changed"
    boot = core.bootstrap()
    boot["graph"]["nodes"].clear()
    assert core.bootstrap()["graph"] == exchange["bootstrap"]["before_appointment"]["graph"]
    assert core.bootstrap()["history"][-1]["text"] == submission["text"]


@pytest.mark.parametrize("indices", [[0, 0], [1], [-1], [True], [0.0], ["0"]])
def test_invalid_indices_cannot_save(exchange, ports, indices):
    graph, language, _ = ports
    language.interpret.return_value = exchange["fixtures"]["read_plan"]
    graph.execute_read.return_value = {"rows": [{"count": 1}]}
    language.answer.return_value = {"answer": "Ответ", "selected_row_indices": indices}
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["question"])) == "invalid_llm_response"
    graph.save_question.assert_not_called()


@pytest.mark.parametrize("attempts", [2, 3])
def test_repair_uses_last_plan_and_error_then_answers_successful_plan(exchange, ports, attempts):
    graph, language, trace = ports
    sample = exchange["fixtures"]
    submission = exchange["inputs"]["question"]
    snapshot = exchange["bootstrap"]["before_appointment"]["graph"]
    first = sample["read_bad_syntax"]
    second = sample["read_repaired"]
    third = {**second, "cypher": "RETURN 3 AS count", "params": {}}
    plans = [first, second, third][:attempts]
    errors = [sample["read_repair_error"], fail("missing_endpoints")][:attempts - 1]
    language.interpret.return_value = first
    language.repair_read.side_effect = plans[1:]
    graph.execute_read.side_effect = [*errors, sample["neo4j_read"]]
    language.answer.return_value = sample["llm_answer"]
    graph.save_question.return_value = saved_message(submission)

    core = ApplicationCore(graph, language)
    assert "message" in core.submit(submission)
    expected = [call.graph.load_state(), call.graph.find_message(submission["request_id"]),
                call.language.interpret(submission, snapshot)]
    for plan, error in zip(plans, errors):
        expected += [call.graph.execute_read(plan), call.language.repair_read(submission, snapshot, plan, error)]
    rows = sample["neo4j_read"]["rows"]
    answer = sample["llm_answer"]
    expected += [call.graph.execute_read(plans[-1]), call.language.answer(submission, snapshot, plans[-1], rows),
                 call.graph.save_question(submission, answer["answer"],
                                          [rows[index] for index in answer["selected_row_indices"]])]
    assert trace.mock_calls == expected


def test_exhausted_repair_stops_on_third_attempt(exchange, ports):
    graph, language, _ = ports
    language.interpret.return_value = exchange["fixtures"]["read_bad_syntax"]
    language.repair_read.return_value = exchange["fixtures"]["read_repaired"]
    graph.execute_read.return_value = fail("read_syntax")
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["question"])) == "read_retry_exhausted"
    assert graph.execute_read.call_count == 3
    assert language.repair_read.call_count == 2
    language.answer.assert_not_called()
    graph.save_question.assert_not_called()


@pytest.mark.parametrize("repairable", [
    "read_syntax", "read_semantics", "read_not_allowed", "read_invalid_params", "unsupported_result_type",
    "missing_endpoints",
])
def test_each_repairable_code_reaches_only_the_language_port(exchange, ports, repairable):
    graph, language, _ = ports
    original = exchange["fixtures"]["read_plan"]
    language.interpret.return_value = original
    language.repair_read.return_value = exchange["fixtures"]["llm_insufficient"]
    graph.execute_read.return_value = fail(repairable)
    core = ApplicationCore(graph, language)
    submission = exchange["inputs"]["question"]
    assert code(core.submit(submission)) == "insufficient_input"
    language.repair_read.assert_called_once_with(
        submission, exchange["bootstrap"]["before_appointment"]["graph"], original, fail(repairable),
    )
    graph.execute_read.assert_called_once()
    graph.save_question.assert_not_called()


@pytest.mark.parametrize("terminal", ["read_limit_exceeded", "storage_unavailable"])
def test_terminal_read_failure_stops_after_one_call(exchange, ports, terminal):
    graph, language, _ = ports
    language.interpret.return_value = exchange["fixtures"]["read_plan"]
    graph.execute_read.return_value = fail(terminal)
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["question"])) == terminal
    graph.execute_read.assert_called_once()
    language.repair_read.assert_not_called()
    language.answer.assert_not_called()
    graph.save_question.assert_not_called()


@pytest.mark.parametrize("stage", ["interpret", "repair_read"])
def test_clarification_has_no_side_effects(exchange, ports, stage):
    graph, language, _ = ports
    clarification = exchange["fixtures"]["llm_insufficient"]
    if stage == "interpret":
        language.interpret.return_value = clarification
    else:
        language.interpret.return_value = exchange["fixtures"]["read_bad_syntax"]
        graph.execute_read.return_value = fail("read_syntax")
        language.repair_read.return_value = clarification
    core = ApplicationCore(graph, language)
    result = core.submit(exchange["inputs"]["insufficient"])
    assert code(result) == "insufficient_input"
    assert result["error"]["message"] == clarification["message"]
    assert graph.execute_read.call_count == (stage == "repair_read")
    language.answer.assert_not_called()
    graph.save_question.assert_not_called()
    graph.apply_write.assert_not_called()


@pytest.mark.parametrize("failure", ["llm_timeout", "llm_unavailable", "context_limit_exceeded", "invalid_llm_response"])
@pytest.mark.parametrize("stage", ["interpret", "repair_read", "answer"])
def test_language_failure_is_sanitized(exchange, ports, failure, stage):
    graph, language, _ = ports
    language.interpret.return_value = exchange["fixtures"]["read_plan"]
    graph.execute_read.return_value = fail("read_syntax") if stage == "repair_read" else {"rows": []}
    getattr(language, stage).return_value = fail(failure)
    core = ApplicationCore(graph, language)
    result = core.submit(exchange["inputs"]["question"])
    assert code(result) == failure
    assert result["error"]["message"] != fail(failure)["message"]
    graph.save_question.assert_not_called()
    graph.apply_write.assert_not_called()


@pytest.mark.parametrize("result", [{"kind": "write", "operations": []}, {"kind": "read", "cypher": "RETURN 1"}, []])
def test_invalid_repair_rejected_before_another_read(exchange, ports, result):
    graph, language, _ = ports
    language.interpret.return_value = exchange["fixtures"]["read_bad_syntax"]
    graph.execute_read.return_value = fail("read_syntax")
    language.repair_read.return_value = result
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["question"])) == "invalid_llm_response"
    graph.execute_read.assert_called_once()
    graph.save_question.assert_not_called()


@pytest.mark.parametrize("changes", [
    {"text": "  "}, {"text": "я" * 8193}, {"text": "\ud800"}, {"request_id": "bad"},
    {"client_timestamp": "2026-02-29T12:00:00"}, {"client_timestamp": "2026-02-22T12:00:00\n"}, {"extra": 1},
])
def test_input_validation_precedes_lookup(exchange, ports, changes):
    graph, language, _ = ports
    core = ApplicationCore(graph, language)
    assert code(core.submit({**exchange["inputs"]["question"], **changes})) == "invalid_input"
    graph.find_message.assert_not_called()
    language.interpret.assert_not_called()


def write_setup(exchange, ports):
    graph, language, _ = ports
    initial = exchange["bootstrap"]["before_appointment"]
    output = exchange["ui_responses"]["appointment"]
    after = {"graph": output["graph"], "history": [*initial["history"], output["message"]]}
    graph.load_state.side_effect = [initial, after]
    graph.apply_write.return_value = output["message"]
    language.interpret.return_value = exchange["fixtures"]["appointment_plan"]
    return initial, output, after


def test_action_refresh_and_repeat_uses_current_cache(exchange, ports):
    graph, language, trace = ports
    initial, output, after = write_setup(exchange, ports)
    submission = exchange["inputs"]["appointment"]
    core = ApplicationCore(graph, language)
    assert core.submit(submission) == output
    graph.find_message.return_value = output["message"]
    assert core.submit(submission) == output
    assert code(core.submit({**submission, "client_timestamp": "2026-11-15T11:31:00"})) == "request_id_conflict"
    assert trace.mock_calls == [
        call.graph.load_state(), call.graph.find_message(submission["request_id"]),
        call.language.interpret(submission, initial["graph"]),
        call.graph.apply_write(submission, exchange["fixtures"]["appointment_plan"]), call.graph.load_state(),
        call.graph.find_message(submission["request_id"]), call.graph.find_message(submission["request_id"]),
    ]
    assert core.bootstrap() == after


def test_repeated_question_after_restart_uses_database_result(exchange, ports):
    graph, language, _ = ports
    graph.load_state.return_value = exchange["bootstrap"]["reopened"]
    submission = exchange["inputs"]["question"]
    graph.find_message.return_value = next(m for m in graph.load_state.return_value["history"]
                                           if m["request_id"] == submission["request_id"])
    core = ApplicationCore(graph, language)
    assert core.submit(submission) == {"message": graph.find_message.return_value}
    assert code(core.submit({**submission, "text": "Другой текст"})) == "request_id_conflict"
    graph.load_state.assert_called_once()
    language.interpret.assert_not_called()
    graph.save_question.assert_not_called()


def test_lookup_for_another_id_is_an_invalid_graph_response(exchange, ports):
    graph, language, _ = ports
    original = exchange["inputs"]["question"]
    graph.find_message.return_value = saved_message({**original, "request_id": exchange["inputs"]["scalar"]["request_id"]})
    core = ApplicationCore(graph, language)
    assert code(core.submit(original)) == "storage_unavailable"
    language.interpret.assert_not_called()


@pytest.mark.parametrize("mistake", ["unknown_trigger", "unknown_target", "reserved_property", "forward_event",
                                     "unknown_cause", "missing_state", "deleted_target", "deleted_in_plan"])
def test_invalid_write_references_or_properties_rejected_before_apply(exchange, ports, mistake):
    graph, language, _ = ports
    plan = deepcopy(exchange["fixtures"]["appointment_plan"])
    if mistake == "unknown_trigger":
        plan["runs"][0]["trigger_nodes"] = [{"id": "missing"}]
    elif mistake == "unknown_target":
        plan["operations"][0]["to"] = {"id": "missing"}
    elif mistake == "reserved_property":
        plan = deepcopy(exchange["fixtures"]["direct_plan"])
        plan["operations"][0]["changes"]["version_no"] = 4
    elif mistake == "forward_event":
        plan = deepcopy(exchange["fixtures"]["direct_plan"])
        plan["operations"][0]["event_ref"] = "later"
        plan["operations"].append({
            "op": "create_edge", "run_ref": plan["runs"][0]["ref"], "from": {"id": "a"}, "to": {"id": "b"},
            "type": "EVENT", "label": "Событие", "properties": {}, "ref": "later",
        })
    elif mistake == "unknown_cause":
        op = plan["operations"][0]
        op.update(type="EVENT", properties={}, cause_ref={"kind": "event", "id": "missing"})
    elif mistake == "missing_state":
        plan = exchange["fixtures"]["close_plan"]
    elif mistake == "deleted_target":
        snapshot = graph.load_state.return_value["graph"]
        version_ids = {edge["to"] for edge in snapshot["relationships"]
                       if edge["relationship_type"] == "HAS_VERSION" and edge["from"] == "b"}
        assert version_ids
        for node in snapshot["nodes"]:
            if node["id"] in version_ids:
                node["properties"]["deleted"] = True
    else:
        plan["operations"].insert(0, {
            "op": "update_node", "run_ref": plan["runs"][0]["ref"], "target": {"id": "b"},
            "changes": {"deleted": True},
        })
    language.interpret.return_value = plan
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["appointment"])) == "invalid_write_plan"
    graph.apply_write.assert_not_called()


def test_failed_action_refresh_returns_warning_then_bootstrap_unblocks(exchange, ports):
    graph, language, _ = ports
    initial, output, after = write_setup(exchange, ports)
    graph.load_state.side_effect = [initial, fail("storage_unavailable"), after]
    core = ApplicationCore(graph, language)
    result = core.submit(exchange["inputs"]["appointment"])
    validate_contract("MessageResponse", result)
    assert result["message"] == output["message"]
    assert result["warning"]["code"] == "snapshot_refresh_failed"
    assert code(core.submit(exchange["inputs"]["question"])) == "snapshot_unavailable"
    language.interpret.assert_called_once()
    assert core.bootstrap() == after


@pytest.mark.parametrize("bad_state", [fail("storage_unavailable"), {"graph": [], "history": []}])
def test_startup_snapshot_failure_recovers_on_bootstrap(exchange, ports, bad_state):
    graph, language, _ = ports
    valid = exchange["bootstrap"]["before_appointment"]
    graph.load_state.side_effect = [bad_state, bad_state, valid]
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["question"])) == "snapshot_unavailable"
    assert code(core.bootstrap()) == "snapshot_unavailable"
    assert core.bootstrap() == valid
    language.interpret.assert_not_called()


@pytest.mark.parametrize("failed_commit", [False, True])
def test_action_commit_unknown_is_resolved_by_request_id(exchange, ports, failed_commit):
    graph, language, _ = ports
    initial, output, after = write_setup(exchange, ports)
    graph.apply_write.return_value = fail("commit_unknown")
    graph.find_message.side_effect = [None, None if failed_commit else output["message"], output["message"]]
    core = ApplicationCore(graph, language)
    submission = exchange["inputs"]["appointment"]
    first = core.submit(submission)
    if failed_commit:
        assert code(first) == "commit_unknown"
        assert core.submit(submission) == output
    else:
        assert first == output
    assert core.bootstrap() == after
    assert graph.load_state.call_count == 2
    graph.apply_write.assert_called_once()
    language.interpret.assert_called_once()


@pytest.mark.parametrize("failure", ["storage_unavailable", "commit_unknown"])
def test_question_save_failure_has_no_success_and_preserves_cache(exchange, ports, failure):
    graph, language, _ = ports
    language.interpret.return_value = exchange["fixtures"]["read_plan"]
    graph.execute_read.return_value = {"rows": []}
    language.answer.return_value = exchange["fixtures"]["llm_empty_answer"]
    graph.save_question.return_value = fail(failure)
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["question"])) == failure
    assert graph.find_message.call_count == (2 if failure == "commit_unknown" else 1)
    assert core.bootstrap() == exchange["bootstrap"]["before_appointment"]
    assert graph.load_state.call_count == (2 if failure == "commit_unknown" else 1)


def test_bootstrap_rechecks_history_until_uncertain_question_appears(exchange, ports):
    graph, language, _ = ports
    initial = exchange["bootstrap"]["before_appointment"]
    submission = exchange["inputs"]["question"]
    saved = saved_message(submission)
    after = {**initial, "history": [*initial["history"], saved]}
    graph.load_state.side_effect = [initial, initial, after]
    language.interpret.return_value = exchange["fixtures"]["read_plan"]
    graph.execute_read.return_value = {"rows": []}
    language.answer.return_value = exchange["fixtures"]["llm_empty_answer"]
    graph.save_question.return_value = fail("commit_unknown")
    core = ApplicationCore(graph, language)

    assert code(core.submit(submission)) == "commit_unknown"
    assert core.bootstrap() == initial
    assert core.bootstrap() == after
    assert core.bootstrap() == after
    assert graph.load_state.call_count == 3
    graph.save_question.assert_called_once()


def test_empty_reconciliation_does_not_forget_a_late_action(exchange, ports):
    graph, language, _ = ports
    initial, _, after = write_setup(exchange, ports)
    graph.load_state.side_effect = [initial, initial, after]
    graph.apply_write.return_value = fail("commit_unknown")
    core = ApplicationCore(graph, language)
    assert code(core.submit(exchange["inputs"]["appointment"])) == "commit_unknown"
    assert core.bootstrap() == initial

    question = exchange["inputs"]["question"]
    language.interpret.return_value = exchange["fixtures"]["llm_insufficient"]
    assert code(core.submit(question)) == "insufficient_input"
    assert language.interpret.call_args == call(question, after["graph"])
    assert core.bootstrap() == after
    assert graph.load_state.call_count == 3
    graph.apply_write.assert_called_once()


def test_refresh_exception_after_commit_blocks_new_input_until_bootstrap(exchange, ports):
    graph, language, _ = ports
    initial, output, after = write_setup(exchange, ports)
    graph.load_state.side_effect = [initial, RuntimeError("snapshot adapter bug"), after]
    core = ApplicationCore(graph, language)
    result = core.submit(exchange["inputs"]["appointment"])
    assert result["message"] == output["message"]
    assert result["warning"]["code"] == "snapshot_refresh_failed"

    assert code(core.submit(exchange["inputs"]["question"])) == "snapshot_unavailable"
    language.interpret.assert_called_once()
    graph.find_message.return_value = output["message"]
    assert core.submit(exchange["inputs"]["appointment"])["warning"]["code"] == "snapshot_refresh_failed"
    assert core.bootstrap() == after
    graph.apply_write.assert_called_once()


def test_persistence_exception_keeps_action_pending_for_reconciliation(exchange, ports):
    graph, language, _ = ports
    _, output, after = write_setup(exchange, ports)
    graph.apply_write.side_effect = RuntimeError("persistence adapter bug")
    core = ApplicationCore(graph, language)
    submission = exchange["inputs"]["appointment"]
    with pytest.raises(RuntimeError, match="persistence adapter bug"):
        core.submit(submission)
    assert core.bootstrap() == after
    graph.find_message.return_value = output["message"]
    assert core.submit(submission) == output
    graph.apply_write.assert_called_once()


def test_question_commit_recovery_updates_only_history(exchange, ports):
    graph, language, _ = ports
    submission = exchange["inputs"]["question"]
    language.interpret.return_value = exchange["fixtures"]["read_plan"]
    graph.execute_read.return_value = {"rows": []}
    language.answer.return_value = exchange["fixtures"]["llm_empty_answer"]
    graph.save_question.return_value = fail("commit_unknown")
    saved = saved_message(submission)
    graph.find_message.side_effect = [None, saved, saved]
    core = ApplicationCore(graph, language)
    assert core.submit(submission) == {"message": saved}
    assert core.submit(submission) == {"message": saved}
    assert core.bootstrap()["history"].count(saved) == 1
    graph.load_state.assert_called_once()


@pytest.mark.parametrize("stage", ["lookup", "rows", "write"])
def test_graph_failures_do_not_publish_changes(exchange, ports, stage):
    graph, language, _ = ports
    plan = "appointment_plan" if stage == "write" else "read_plan"
    language.interpret.return_value = exchange["fixtures"][plan]
    if stage == "lookup":
        graph.find_message.return_value = fail("storage_unavailable")
    elif stage == "rows":
        graph.execute_read.return_value = {"rows": [{"count": float("inf")}]}
    else:
        graph.apply_write.return_value = fail("storage_unavailable")
    core = ApplicationCore(graph, language)
    submission = exchange["inputs"]["appointment" if stage == "write" else "question"]
    assert code(core.submit(submission)) == "storage_unavailable"
    assert core.bootstrap() == exchange["bootstrap"]["before_appointment"]
    graph.load_state.assert_called_once()
    graph.save_question.assert_not_called()
    language.answer.assert_not_called()


def test_parallel_submission_receives_busy_without_calling_ports(exchange, ports):
    graph, language, _ = ports
    running = Event()
    release = Event()

    def interpret(*args):
        running.set()
        assert release.wait(5)
        return exchange["fixtures"]["llm_insufficient"]

    language.interpret.side_effect = interpret
    core = ApplicationCore(graph, language)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(core.submit, exchange["inputs"]["question"])
        try:
            assert running.wait(5)
            assert code(core.submit(exchange["inputs"]["appointment"])) == "request_in_progress"
        finally:
            release.set()
        assert code(future.result(timeout=5)) == "insufficient_input"
    graph.find_message.assert_called_once()


def test_unexpected_port_exception_propagates_and_releases_lock(exchange, ports):
    graph, language, _ = ports
    language.interpret.side_effect = [RuntimeError("adapter bug"), exchange["fixtures"]["llm_insufficient"]]
    core = ApplicationCore(graph, language)
    with pytest.raises(RuntimeError, match="adapter bug"):
        core.submit(exchange["inputs"]["question"])
    assert code(core.submit(exchange["inputs"]["question"])) == "insufficient_input"


def test_waiting_bootstrap_completes_after_active_submission_raises(exchange, ports):
    graph, language, _ = ports
    started = Event()
    waiting = Event()
    release = Event()
    core = ApplicationCore(graph, language)

    def broken_interpret(*args):
        started.set()
        assert release.wait(5)
        raise RuntimeError("adapter bug")

    def bootstrap():
        waiting.set()
        return core.bootstrap()

    language.interpret.side_effect = broken_interpret
    with ThreadPoolExecutor(max_workers=2) as pool:
        active = pool.submit(core.submit, exchange["inputs"]["question"])
        try:
            assert started.wait(5)
            delayed = pool.submit(bootstrap)
            assert waiting.wait(5)
            assert not delayed.done()
            assert code(core.submit(exchange["inputs"]["appointment"])) == "request_in_progress"
        finally:
            release.set()
        with pytest.raises(RuntimeError, match="adapter bug"):
            active.result(timeout=5)
        assert delayed.result(timeout=5) == exchange["bootstrap"]["before_appointment"]
    graph.find_message.assert_called_once()
