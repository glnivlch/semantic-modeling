"""Преобразование значений Neo4j в JSON ревизии 2."""

from collections.abc import Mapping
from datetime import date, datetime
from math import isfinite
from typing import Literal, TypedDict

from neo4j.time import Date, DateTime


MAX_SAFE_INTEGER = 2**53 - 1
type JsonValue = str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]

NODE_ID_KEYS = {"Denotate": "id", "Version": "version_id", "Message": "msg_id"}
MESSAGE_NODE_KEYS = ("msg_id", "kind", "text", "timestamp")
RELATIONSHIP_ID_KEYS = {
    "EVENT": "event_id", "STATE": "state_id", "HAS_VERSION": "version_ref_id", "START_ACTION": "start_action_id",
}
TEMPORAL_KEYS = {"EVENT": ("event_timestamp",), "STATE": ("start_date", "end_date")}


class GraphNode(TypedDict):
    type: Literal["node"]
    id: str
    labels: list[str]
    properties: dict[str, JsonValue]


GraphRelationship = TypedDict("GraphRelationship", {
    "type": Literal["relationship"],
    "id": str,
    "relationship_type": str,
    "from": str,
    "to": str,
    "properties": dict[str, JsonValue],
})


def serialize_local_datetime(value: object) -> str:
    if isinstance(value, DateTime):
        if value.nanosecond:
            raise ValueError("Expected local date-time to the second")
        value = value.to_native()
    if not isinstance(value, datetime) or value.tzinfo is not None or value.microsecond:
        raise ValueError("Expected local date-time to the second")
    return value.isoformat(timespec="seconds")


def _serialize_value(value: object) -> JsonValue:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        value.encode("utf-8")
        return value
    if isinstance(value, (int, float)):
        if isinstance(value, int):
            safe = abs(value) <= MAX_SAFE_INTEGER
        else:
            safe = isfinite(value) and (not value.is_integer() or abs(value) <= MAX_SAFE_INTEGER)
        if not safe:
            raise ValueError("Number is outside the contract range")
        return value
    if isinstance(value, (datetime, DateTime)):
        return serialize_local_datetime(value)
    if isinstance(value, Date):
        return value.to_native().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, list):
        return [_serialize_value(item) for item in value]
    if isinstance(value, dict):
        return _serialize_properties(value)
    raise ValueError("Unsupported Neo4j value")


def _serialize_properties(properties: Mapping[str, object]) -> dict[str, JsonValue]:
    for key in properties:
        key.encode("utf-8")
    return {key: _serialize_value(properties[key]) for key in sorted(properties)}


def _application_id(properties: Mapping[str, object], key: str) -> str:
    value = properties[key]
    if not isinstance(value, str) or not value:
        raise ValueError("Expected an application ID")
    return value


def serialize_node(label: str, properties: Mapping[str, object]) -> GraphNode:
    if label in ("Version", "Message"):
        serialize_local_datetime(properties["timestamp"])
    if label == "Version" and type(properties["version_no"]) is not int:
        raise ValueError("Expected an integer version number")
    return {
        "type": "node", "id": _application_id(properties, NODE_ID_KEYS[label]), "labels": [label],
        "properties": _serialize_properties(properties),
    }


def serialize_relationship(
    relationship_type: str, properties: Mapping[str, object], source_id: str, target_id: str,
) -> GraphRelationship:
    timestamp = serialize_local_datetime(properties["timestamp"])
    for key in TEMPORAL_KEYS.get(relationship_type, ()):
        if key in properties and not isinstance(properties[key], (Date, DateTime, date)):
            raise ValueError("Expected native Neo4j date or local date-time")
    public_properties = _serialize_properties(properties)
    if relationship_type == "EVENT" and properties.get("event_time_source") == "message_clock":
        if public_properties["event_timestamp"] != timestamp:
            raise ValueError("Expected the recording time for a message-clock event")
    return {
        "type": "relationship", "id": _application_id(properties, RELATIONSHIP_ID_KEYS[relationship_type]),
        "relationship_type": relationship_type, "from": source_id, "to": target_id,
        "properties": public_properties,
    }
