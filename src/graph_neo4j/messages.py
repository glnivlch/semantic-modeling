"""Общая форма Message, поиск и запись внутри транзакции Neo4j."""

from datetime import datetime
import json
from math import isfinite
from typing import Literal, NotRequired, TypedDict
from uuid import UUID

from neo4j import Session, Transaction

from .contract import validate_contract
from .serialization import JsonValue, MAX_SAFE_INTEGER, serialize_local_datetime
from .write_ids import WriteIds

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


def _unique_json_object(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    result: dict[str, JsonValue] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate key in result_json")
        result[key] = value
    return result


def _parse_result(value: str) -> Rows:
    if not isinstance(value, str):
        raise ValueError("Expected result_json string")
    return json.loads(
        value, parse_int=_safe_integer, parse_float=_safe_float, parse_constant=_safe_float,
        object_pairs_hook=_unique_json_object,
    )


def decode_result(value: str) -> Rows:
    result = _parse_result(value)
    validate_contract("Rows", result)
    return result


def encode_result(rows: list[ResultRow]) -> str:
    text = json.dumps({"rows": rows}, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    text.encode("utf-8")
    if decode_result(text)["rows"] != rows:
        # JSON-кодировщик иначе молча меняет числовые ключи и кортежи.
        raise ValueError("Result contains non-JSON values")
    return text


def decode_message(stored: dict) -> Message:
    timestamp = serialize_local_datetime(stored["timestamp"])
    if stored["kind"] not in ("action", "question") or stored["status"] != "ok":
        raise ValueError("Invalid saved message")

    message: Message = {
        "message_id": stored["msg_id"],
        "request_id": stored["request_id"],
        "message_no": stored["message_no"],
        "timestamp": timestamp,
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
    validate_contract("Message", message)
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
    msg_id = WriteIds(transaction).object_id(exclude=submission["request_id"])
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


def finalize_action(transaction: Transaction, message: Message, rows: list[ResultRow]) -> Message:
    if not rows:
        raise ValueError("An action must have operation results")
    record = transaction.run(
        "MATCH (m:Message {msg_id: $id, kind: 'action'}) "
        "SET m.result_json = $result RETURN properties(m) AS message",
        id=message["message_id"], result=encode_result(rows),
    ).single(strict=True)
    return decode_message(record["message"])
