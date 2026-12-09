import json
from pathlib import Path

import pytest
from jsonschema import ValidationError

from language.contract import (
    validate_answer_input,
    validate_answer_output,
    validate_interpret_input,
    validate_interpret_output,
    validate_repair_read_input,
    validate_repair_read_output,
)


@pytest.fixture(scope="module")
def exchange_examples():
    path = Path(__file__).resolve().parents[2] / "docs" / "graph-exchange-fixtures.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture
def appointment_question(exchange_examples):
    return (
        exchange_examples["inputs"]["question"],
        exchange_examples["ui_responses"]["appointment"]["graph"],
    )


def test_interpret_accepts_read_example(exchange_examples, appointment_question):
    validate_interpret_input(*appointment_question)
    validate_interpret_output(exchange_examples["fixtures"]["read_plan"])


@pytest.mark.parametrize(
    ("input_name", "snapshot_name", "plan_name"),
    [
        ("initialization", "empty", "init_plan"),
        ("direct_change", "before_appointment", "direct_plan"),
    ],
)
def test_interpret_accepts_write_examples(exchange_examples, input_name, snapshot_name, plan_name):
    validate_interpret_input(
        exchange_examples["inputs"][input_name],
        exchange_examples["bootstrap"][snapshot_name]["graph"],
    )
    validate_interpret_output(exchange_examples["fixtures"][plan_name])


def test_interpret_and_repair_accept_request_for_clarification(exchange_examples):
    validate_interpret_input(
        exchange_examples["inputs"]["insufficient"],
        exchange_examples["bootstrap"]["reopened"]["graph"],
    )
    clarification = exchange_examples["fixtures"]["llm_insufficient"]
    validate_interpret_output(clarification)
    validate_repair_read_output(clarification)


def test_interpret_rejects_submission_without_timestamp(appointment_question):
    submission, graph = appointment_question
    incomplete = submission.copy()
    del incomplete["client_timestamp"]

    with pytest.raises(ValidationError, match="client_timestamp"):
        validate_interpret_input(incomplete, graph)


def test_interpret_rejects_snapshot_without_relationships(appointment_question):
    submission, graph = appointment_question

    with pytest.raises(ValidationError, match="relationships"):
        validate_interpret_input(submission, {"nodes": graph["nodes"]})


def test_interpret_rejects_read_plan_without_params():
    with pytest.raises(ValidationError):
        validate_interpret_output({"kind": "read", "cypher": "RETURN 1"})


def test_repair_accepts_read_error_and_corrected_plan(exchange_examples, appointment_question):
    fixtures = exchange_examples["fixtures"]
    validate_repair_read_input(
        *appointment_question, fixtures["read_bad_syntax"], fixtures["read_repair_error"],
    )
    validate_repair_read_output(fixtures["read_repaired"])


def test_repair_rejects_error_without_code(exchange_examples, appointment_question):
    read = exchange_examples["fixtures"]["read_bad_syntax"]

    with pytest.raises(ValidationError, match="code"):
        validate_repair_read_input(*appointment_question, read, {"message": "Ошибка чтения"})


def test_repair_rejects_valid_write_plan(exchange_examples):
    with pytest.raises(ValidationError):
        validate_repair_read_output(exchange_examples["fixtures"]["direct_plan"])


@pytest.mark.parametrize(
    ("rows_name", "answer_name"),
    [
        ("neo4j_read", "llm_answer"),
        ("neo4j_scalar", "llm_scalar_answer"),
        ("neo4j_empty", "llm_empty_answer"),
    ],
)
def test_answer_accepts_graph_scalar_and_empty_rows(
    exchange_examples, appointment_question, rows_name, answer_name,
):
    fixtures = exchange_examples["fixtures"]
    validate_answer_input(*appointment_question, fixtures["read_plan"], fixtures[rows_name]["rows"])
    validate_answer_output(fixtures[answer_name])


@pytest.mark.parametrize("rows", [{"rows": []}, [2]])
def test_answer_rejects_invalid_rows(exchange_examples, appointment_question, rows):
    with pytest.raises(ValidationError):
        validate_answer_input(*appointment_question, exchange_examples["fixtures"]["read_plan"], rows)


@pytest.mark.parametrize(
    "result",
    [
        {"selected_row_indices": []},
        {"answer": "А", "selected_row_indices": [-1]},
        {"answer": "А", "selected_row_indices": [0, 0]},
        {"answer": "А", "selected_row_indices": [True]},
    ],
)
def test_answer_rejects_invalid_output(result):
    with pytest.raises(ValidationError):
        validate_answer_output(result)
