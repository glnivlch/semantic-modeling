"""Проверка форм JSON по контракту графового порта."""

from functools import cache
import json
from pathlib import Path

from jsonschema import Draft202012Validator, ValidationError


CONTRACT_SCHEMA = Path(__file__).resolve().parents[2] / "docs" / "graph-contract.schema.json"


@cache
def _schema() -> dict:
    return json.loads(CONTRACT_SCHEMA.read_text(encoding="utf-8"))


@cache
def _validator(definition: str) -> Draft202012Validator:
    return Draft202012Validator({**_schema(), "$ref": f"#/$defs/{definition}"})


def validate_contract(definition: str, value: object) -> None:
    try:
        _validator(definition).validate(value)
    except ValidationError:
        raise ValueError(f"Invalid contract value: {definition}") from None
