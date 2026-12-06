"""Общая форма Message, поиск и запись внутри транзакции Neo4j."""

from datetime import datetime
from functools import cache
import json
from math import isfinite
from pathlib import Path
from typing import Literal, NotRequired, TypedDict
from uuid import UUID, uuid4

from jsonschema import Draft202012Validator, ValidationError
from neo4j import Session, Transaction
from neo4j.time import DateTime


MAX_SAFE_INTEGER = 2**53 - 1
MAX_ID_ATTEMPTS = 16
CONTRACT_SCHEMA = Path(__file__).resolve().parents[2] / "docs" / "graph-contract.schema.json"
type JsonValue = str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]
type ResultRow = dict[str, JsonValue]


class Submission(TypedDict):
    request_id: str
    text: str
    client_timestamp: str


class Rows(TypedDict):
    rows: list[ResultRow]


class Message(TypedDict):
    message_id: str
    request_id: str
    message_no: int
    timestamp: str
    text: str
    kind: Literal["action", "question"]
    status: Literal["ok"]
    result: Rows
    response_text: NotRequired[str]


def submission_timestamp(submission: Submission) -> datetime:
    timestamp = datetime.fromisoformat(submission["client_timestamp"])
    request_id = UUID(submission["request_id"])
    if (
        timestamp.tzinfo is not None
        or timestamp.isoformat(timespec="seconds") != submission["client_timestamp"]
        or request_id.version != 4
        or str(request_id) != submission["request_id"]
        or not submission["text"].strip()
        or len(submission["text"].encode("utf-8")) > 16 * 1024
    ):
        raise ValueError("Invalid submission")
    return timestamp


def _safe_integer(text: str) -> int:
    value = int(text)
    if abs(value) > MAX_SAFE_INTEGER:
        raise ValueError("Unsafe JSON integer")
    return value


def _safe_float(text: str) -> float:
    value = float(text)
    if not isfinite(value) or (value.is_integer() and abs(value) > MAX_SAFE_INTEGER):
        raise ValueError("Unsafe JSON number")
    return value


@cache
def _contract_validator(definition: str) -> Draft202012Validator:
    schema = json.loads(CONTRACT_SCHEMA.read_text(encoding="utf-8"))
    return Draft202012Validator({**schema, "$ref": f"#/$defs/{definition}"})


def _validate_contract(definition: str, value: object) -> None:
    try:
        _contract_validator(definition).validate(value)
    except ValidationError:
        raise ValueError(f"Invalid contract value: {definition}") from None


def _parse_result(value: str) -> Rows:
    if not isinstance(value, str):
        raise ValueError("Expected result_json string")
    return json.loads(value, parse_int=_safe_integer, parse_float=_safe_float, parse_constant=_safe_float)


def decode_result(value: str) -> Rows:
    result = _parse_result(value)
    _validate_contract("Rows", result)
    return result


def encode_result(rows: list[ResultRow]) -> str:
    text = json.dumps({"rows": rows}, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    text.encode("utf-8")
    if decode_result(text)["rows"] != rows:
        # JSON-кодировщик иначе молча меняет числовые ключи и кортежи.
        raise ValueError("Result contains non-JSON values")
    return text


def decode_message(stored: dict) -> Message:
    timestamp = stored["timestamp"]
    if isinstance(timestamp, DateTime):
        if timestamp.nanosecond:
            raise ValueError("Unexpected message timestamp precision")
        timestamp = timestamp.to_native()
    if not isinstance(timestamp, datetime) or timestamp.tzinfo is not None or timestamp.microsecond:
        raise ValueError("Expected a local message timestamp to the second")
    if stored["kind"] not in ("action", "question") or stored["status"] != "ok":
        raise ValueError("Invalid saved message")

    message: Message = {
        "message_id": stored["msg_id"],
        "request_id": stored["request_id"],
        "message_no": stored["message_no"],
        "timestamp": timestamp.isoformat(timespec="seconds"),
        "text": stored["text"],
        "kind": stored["kind"],
        "status": "ok",
        "result": _parse_result(stored["result_json"]),
    }
    if message["kind"] == "question":
        answer = stored["response_text"]
        if not isinstance(answer, str) or not answer:
            raise ValueError("Invalid saved answer")
        message["response_text"] = answer
    _validate_contract("Message", message)
    return message


def read_message(query_runner: Session | Transaction, request_id: str) -> Message | None:
    records = list(query_runner.run(
        "MATCH (m:Message {request_id: $request_id}) RETURN properties(m) AS message LIMIT 2",
        request_id=request_id,
    ))
    if not records:
        return None
    if len(records) != 1:
        raise ValueError("Non-unique request_id in storage")
    return decode_message(records[0]["message"])


def next_message_no(transaction: Transaction) -> int:
    number = transaction.run(
        "MATCH (m:Message) RETURN coalesce(max(m.message_no), 0) + 1 AS number"
    ).single(strict=True)["number"]
    if type(number) is not int or not 1 <= number <= MAX_SAFE_INTEGER:
        raise ValueError("Message number outside the contract range")
    return number


def _allocate_message_id(transaction: Transaction, request_id: str) -> str:
    for _ in range(MAX_ID_ATTEMPTS):
        candidate = str(uuid4())
        if candidate == request_id:
            continue
        used = transaction.run(
            "RETURN EXISTS { MATCH (:Message {msg_id: $id}) } "
            "OR EXISTS { MATCH (:Denotate {id: $id}) } "
            "OR EXISTS { MATCH (:Version {version_id: $id}) } "
            "OR EXISTS { MATCH ()-[:EVENT {event_id: $id}]->() } "
            "OR EXISTS { MATCH ()-[:STATE {state_id: $id}]->() } "
            "OR EXISTS { MATCH ()-[:HAS_VERSION {version_ref_id: $id}]->() } "
            "OR EXISTS { MATCH ()-[:START_ACTION {start_action_id: $id}]->() } AS used",
            id=candidate,
        ).single(strict=True)["used"]
        if not used:
            return candidate
    raise ValueError("Could not allocate a unique message ID")


def insert_message(
    transaction: Transaction,
    submission: Submission,
    timestamp: datetime,
    message_no: int,
    kind: Literal["action", "question"],
    result_json: str,
    *,
    response_text: str | None = None,
) -> Message:
    """Вставить сообщение в переданной транзакции и вернуть его контрактную форму."""
    msg_id = _allocate_message_id(transaction, submission["request_id"])
    properties = {
        "msg_id": msg_id, "request_id": submission["request_id"], "message_no": message_no,
        "timestamp": timestamp, "text": submission["text"], "kind": kind,
        "status": "ok", "result_json": result_json,
    }
    if response_text is not None:
        properties["response_text"] = response_text
    record = transaction.run(
        "CREATE (m:Message) SET m = $properties RETURN properties(m) AS message",
        properties=properties,
    ).single(strict=True)
    return decode_message(record["message"])
