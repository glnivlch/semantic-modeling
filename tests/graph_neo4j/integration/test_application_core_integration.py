import os
from unittest.mock import Mock, call
from uuid import uuid4

import pytest

from application_core import ApplicationCore, GraphPort, LanguagePort
from graph_neo4j import Neo4jGraphPort
from graph_neo4j.contract import validate_contract
from graph_neo4j.schema import initialize_schema


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]


def submission(text, minute):
    return {"request_id": str(uuid4()), "text": text, "client_timestamp": f"2026-11-16T11:{minute}:00"}


def test_n101_read_repair_write_and_clarification(fresh_neo4j, run_demo_cli):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    seed = run_demo_cli(settings)
    assert seed.returncode == 0, seed.stderr

    store = Neo4jGraphPort(driver, settings.database)
    graph = Mock(spec=GraphPort, wraps=store)
    language = Mock(spec=LanguagePort)
    core = ApplicationCore(graph, language)
    before = core.bootstrap()
    validate_contract("Bootstrap", before)
    assert sum(node["labels"] == ["Denotate"] for node in before["graph"]["nodes"]) == 7

    question = submission("Какие объекты описаны для насосного узла Н-101?", "20")
    bad = {"kind": "read", "cypher": "MATCH (n:Denotate) RETURN", "params": {}}
    read = {"kind": "read", "cypher": "MATCH (n:Denotate) RETURN n ORDER BY n.name", "params": {}}
    language.interpret.return_value = bad
    language.repair_read.return_value = read
    language.answer.return_value = {"answer": "Вот два объекта узла Н-101.", "selected_row_indices": [6, 0]}

    question_result = core.submit(question)
    validate_contract("MessageResponse", question_result)
    queried = store.execute_read(read)["rows"]
    assert len(queried) == 7
    assert question_result["message"]["result"]["rows"] == [queried[6], queried[0]]
    language.interpret.assert_called_once_with(question, before["graph"])
    submitted, snapshot, previous, error = language.repair_read.call_args.args
    assert (submitted, snapshot, previous, error["code"]) == (question, before["graph"], bad, "read_syntax")
    language.answer.assert_called_once_with(question, before["graph"], read, queried)
    assert graph.execute_read.call_args_list == [call(bad), call(read)]
    assert core.submit(question) == question_result
    graph.save_question.assert_called_once()
    graph.load_state.assert_called_once()
    assert store.load_state()["graph"] == before["graph"]

    action = submission("Добавь резервный насос Н-102.", "21")
    language.interpret.return_value = {
        "kind": "write",
        "runs": [{"ref": "reserve", "trigger_nodes": [{"temp": "pump"}]}],
        "operations": [{
            "op": "create_node", "run_ref": "reserve", "temp": "pump",
            "name": "Резервный насос Н-102", "properties": {"status": "резерв"},
        }],
    }
    action_result = core.submit(action)
    validate_contract("MessageResponse", action_result)
    assert any(node["properties"].get("name") == "Резервный насос Н-102" for node in action_result["graph"]["nodes"])
    assert core.submit(action) == action_result
    graph.apply_write.assert_called_once()
    assert graph.load_state.call_count == 2

    unclear = submission("А он что сделал?", "22")
    saved = store.load_state()
    language.interpret.return_value = {"kind": "insufficient_input", "message": "Уточните, о каком объекте речь."}
    clarification = core.submit(unclear)
    validate_contract("ErrorResponse", clarification)
    assert clarification == {"error": {"code": "insufficient_input", "message": "Уточните, о каком объекте речь."}}
    assert language.interpret.call_args == call(unclear, saved["graph"])
    assert store.find_message(unclear["request_id"]) is None
    assert store.load_state() == saved == core.bootstrap()
    assert len(saved["history"]) == len(before["history"]) + 2
    assert graph.apply_write.call_count == graph.save_question.call_count == 1
    assert graph.load_state.call_count == 2

def test_retry_recovers_an_action_committed_with_a_lost_acknowledgement(fresh_neo4j):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    store = Neo4jGraphPort(driver, settings.database)
    graph = Mock(spec=GraphPort, wraps=store)
    language = Mock(spec=LanguagePort)
    action = submission("Добавь насос Н-103.", "23")
    language.interpret.return_value = {
        "kind": "write",
        "runs": [{"ref": "new_run", "trigger_nodes": [{"temp": "pump"}]}],
        "operations": [{
            "op": "create_node", "run_ref": "new_run", "temp": "pump",
            "name": "Насос Н-103", "properties": {},
        }],
    }

    def lose_acknowledgement(sent, plan):
        committed = store.apply_write(sent, plan)
        validate_contract("Message", committed)
        return {"code": "commit_unknown", "message": "Тестовая потеря подтверждения."}

    graph.apply_write.side_effect = lose_acknowledgement
    # Первый поиск до записи и сверка сразу после попытки ещё не видят сообщение.
    graph.find_message.side_effect = [None, None]
    core = ApplicationCore(graph, language)
    assert core.submit(action)["error"]["code"] == "commit_unknown"

    graph.find_message.side_effect = None
    result = core.submit(action)
    validate_contract("MessageResponse", result)
    assert result["message"] == store.find_message(action["request_id"])
    assert core.bootstrap() == store.load_state()
    assert len(core.bootstrap()["history"]) == 1
    assert sum(node["properties"].get("name") == "Насос Н-103" for node in result["graph"]["nodes"]) == 1
    graph.apply_write.assert_called_once()
    language.interpret.assert_called_once()
