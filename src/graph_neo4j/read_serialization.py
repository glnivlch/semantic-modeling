"""Потоковая сериализация результата чтения графового порта."""

from collections.abc import Iterable
from datetime import datetime, time
import json

from neo4j import Record
from neo4j.graph import Node, Path, Relationship
from neo4j.time import DateTime, Duration, Time

from .contract import validate_contract
from .messages import ResultRow
from .serialization import (
    MESSAGE_NODE_KEYS, NODE_ID_KEYS, RELATIONSHIP_ID_KEYS, TEMPORAL_KEYS, JsonValue, _application_id, _serialize_value,
    serialize_local_datetime,
)


MAX_ROWS = 200
MAX_RESULT_BYTES = 1024 * 1024
STRUCTURAL_TAGS = frozenset({"node", "relationship", "path"})


class ReadResultLimit(ValueError):
    """Результат превысил ограничение по строкам или объёму JSON."""


class MissingEndpoints(ValueError):
    """В строке результата отсутствует один из концов связи."""


class ResultBudget:
    """Считает размер компактного UTF-8 JSON {"rows":[…]} по мере обхода."""

    def __init__(self) -> None:
        self.remaining = MAX_RESULT_BYTES - len(b'{"rows":[]}')

    def consume(self, size: int) -> None:
        self.remaining -= size
        if self.remaining < 0:
            raise ReadResultLimit

    def scalar(self, value: JsonValue) -> None:
        if isinstance(value, str) and len(value) + 2 > self.remaining:
            raise ReadResultLimit
        self.consume(len(json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")))


class RowSerializer:
    def __init__(self, budget: ResultBudget) -> None:
        self.budget = budget
        self.nodes: dict[str, str] = {}
        self.relationships: list[tuple[ResultRow, Relationship]] = []

    def serialize(self, record: Record) -> ResultRow:
        row = self._map(record.items())
        for wrapped, relationship in self.relationships:
            start, end = relationship.nodes
            if start is None or end is None or start.element_id not in self.nodes or end.element_id not in self.nodes:
                raise MissingEndpoints
            for key, value in (("from", self.nodes[start.element_id]), ("to", self.nodes[end.element_id])):
                wrapped[key] = value
                self.budget.scalar(value)
            validate_contract("Relationship", wrapped)
        return row

    def _map(self, items: Iterable[tuple[str, object]]) -> ResultRow:
        self.budget.consume(2)
        result: ResultRow = {}
        for key, value in items:
            if not isinstance(key, str) or key in result:
                raise ValueError("Result keys must be unique strings")
            self.budget.consume(1 + bool(result))
            self.budget.scalar(key)
            result[key] = self._value(value)
        return result

    def _list(self, values: Iterable[object]) -> list[JsonValue]:
        self.budget.consume(2)
        result: list[JsonValue] = []
        for value in values:
            if result:
                self.budget.consume(1)
            result.append(self._value(value))
        return result

    def _value(self, value: object) -> JsonValue:
        if isinstance(value, Node):
            return self._node(value)
        if isinstance(value, Relationship):
            return self._relationship(value)
        if isinstance(value, Path):
            return self._path(value)
        if isinstance(value, list):
            return self._list(value)
        if isinstance(value, dict):
            tag = value.get("type")
            if isinstance(tag, str) and tag in STRUCTURAL_TAGS:
                raise ValueError("Reserved graph result type")
            return self._map(value.items())
        if isinstance(value, Duration):
            value = value.iso_format()
        if isinstance(value, (DateTime, Time, datetime, time)):
            if value.tzinfo is not None:
                raise ValueError("Expected local temporal value")
            value = value.iso_format() if isinstance(value, (DateTime, Time)) else value.isoformat()
        serialized = value if isinstance(value, str) else _serialize_value(value)
        self.budget.scalar(serialized)
        return serialized

    def _path(self, path: Path) -> ResultRow:
        result = self._map((("type", "path"),))
        for key, values in (("nodes", path.nodes), ("relationships", path.relationships)):
            self.budget.consume(2)
            self.budget.scalar(key)
            result[key] = self._list(values)
        return result

    def _properties(
        self, result: ResultRow, properties: Iterable[tuple[str, object]], second_precision: tuple[str, ...],
    ) -> None:
        self.budget.consume(2)
        self.budget.scalar("properties")
        result["properties"] = self._map(
            (key, serialize_local_datetime(value) if key in second_precision and isinstance(value, (DateTime, datetime))
             else value)
            for key, value in properties
        )

    def _node(self, node: Node) -> ResultRow:
        if len(node.labels) != 1:
            raise ValueError("Expected a single contractual node label")
        label = next(iter(node.labels))
        identifier = _application_id(node, NODE_ID_KEYS[label])
        self.nodes[node.element_id] = identifier
        wrapped = self._map((("type", "node"), ("id", identifier), ("labels", [label])))
        properties = node.items()
        if label == "Message":
            properties = ((key, value) for key, value in properties if key in MESSAGE_NODE_KEYS)
        self._properties(wrapped, properties, ("timestamp",) if label in {"Version", "Message"} else ())
        validate_contract("Node", wrapped)
        return wrapped

    def _relationship(self, relationship: Relationship) -> ResultRow:
        kind = relationship.type
        identifier = _application_id(relationship, RELATIONSHIP_ID_KEYS[kind])
        wrapped = self._map((("type", "relationship"), ("id", identifier), ("relationship_type", kind)))
        for key in ("from", "to"):
            self.budget.consume(2)
            self.budget.scalar(key)
            wrapped[key] = None  # Значение учитывается после разрешения конца связи.
        self._properties(wrapped, relationship.items(), ("timestamp", *TEMPORAL_KEYS.get(kind, ())))
        self.relationships.append((wrapped, relationship))
        return wrapped
