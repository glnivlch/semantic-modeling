"""Проверка ReadPlan перед разбором Cypher и обращением к Neo4j."""

import json
from typing import Literal, TypedDict

from .contract import validate_contract
from .errors import InvalidReadPlan


MAX_CYPHER_BYTES = 8 * 1024
type ReadScalar = str | int | float | bool | None


class ReadPlan(TypedDict):
    kind: Literal["read"]
    cypher: str
    params: dict[str, ReadScalar | list[ReadScalar]]


def validate_read_plan(plan: object) -> ReadPlan:
    """Проверить план и вернуть независимую копию для исполнения."""
    if not isinstance(plan, dict):
        raise InvalidReadPlan("read_invalid_params", "Некорректный формат плана чтения.")

    plan = plan.copy()
    cypher = plan.get("cypher")
    if not isinstance(cypher, str) or not cypher:
        raise InvalidReadPlan("read_syntax", "Ожидается непустая строка запроса Cypher.")
    try:
        cypher_size = len(cypher.encode("utf-8"))
    except UnicodeEncodeError:
        raise InvalidReadPlan("read_syntax", "Запрос Cypher должен кодироваться в UTF-8.") from None
    if cypher_size > MAX_CYPHER_BYTES:
        raise InvalidReadPlan("read_limit_exceeded", "Размер запроса Cypher превышает 8 КиБ.")

    try:
        encoded = json.dumps(plan, ensure_ascii=False, allow_nan=False).encode("utf-8")
        checked = json.loads(encoded)
        if checked != plan:
            raise ValueError("Non-JSON plan value")
        validate_contract("ReadPlan", checked)
    except (TypeError, ValueError, RecursionError):
        raise InvalidReadPlan("read_invalid_params", "Некорректный формат плана чтения или его параметров.") from None
    return checked
