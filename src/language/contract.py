"""Проверки форматов языкового порта по общему контракту ревизии 2."""

import json
from functools import cache
from pathlib import Path

from jsonschema import Draft202012Validator


CONTRACT_SCHEMA = Path(__file__).resolve().parents[2] / "docs" / "graph-contract.schema.json"


@cache
def _schema() -> dict:
    return json.loads(CONTRACT_SCHEMA.read_text(encoding="utf-8"))


@cache
def _validator(*definitions: str) -> Draft202012Validator:
    references = [{"$ref": f"#/$defs/{name}"} for name in definitions]
    constraint = references[0] if len(references) == 1 else {"oneOf": references}
    return Draft202012Validator({**_schema(), **constraint})


def validate_interpret_input(submission: object, graph: object) -> None:
    _validator("Submission").validate(submission)
    _validator("Snapshot").validate(graph)


def validate_interpret_output(result: object) -> None:
    _validator("Interpretation").validate(result)


def validate_repair_read_input(
    submission: object, graph: object, read: object, error: object,
) -> None:
    validate_interpret_input(submission, graph)
    _validator("ReadPlan").validate(read)
    _validator("PortError").validate(error)


def validate_repair_read_output(result: object) -> None:
    _validator("ReadPlan", "InsufficientInput").validate(result)


def validate_answer_input(submission: object, graph: object, read: object, rows: object) -> None:
    validate_interpret_input(submission, graph)
    _validator("ReadPlan").validate(read)
    _validator("Rows").validate({"rows": rows})


def validate_answer_output(result: object) -> None:
    _validator("Answer").validate(result)
