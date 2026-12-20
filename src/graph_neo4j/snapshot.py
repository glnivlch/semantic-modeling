"""Чтение и проверка снимка графа и истории."""

from collections import defaultdict
from typing import TypedDict

from neo4j import Record, Session, Transaction
from neo4j.exceptions import TransientError

from .contract import validate_contract
from .messages import Message, decode_message
from .serialization import (
    MAX_SAFE_INTEGER, MESSAGE_NODE_KEYS, GraphNode, GraphRelationship, serialize_node, serialize_relationship,
)


MAX_SNAPSHOT_ATTEMPTS = 3

HISTORY_MARK = "MATCH (m:Message) RETURN count(m) AS size, coalesce(max(m.message_no), 0) AS number"
READ_NODES = "MATCH (n) RETURN elementId(n) AS key, labels(n) AS labels, properties(n) AS stored"
READ_RELATIONSHIPS = (
    "MATCH (source)-[r]->(target) RETURN elementId(source) AS source, elementId(target) AS target, "
    "type(r) AS kind, properties(r) AS stored"
)

ENDPOINT_LABELS = {
    "EVENT": ("Denotate", "Denotate"),
    "STATE": ("Denotate", "Denotate"),
    "HAS_VERSION": ("Denotate", "Version"),
    "START_ACTION": ("Message", "Denotate"),
}


class Snapshot(TypedDict):
    nodes: list[GraphNode]
    relationships: list[GraphRelationship]


class State(TypedDict):
    """Согласованные граф и история в форме Bootstrap ревизии 2."""

    graph: Snapshot
    history: list[Message]


class SnapshotIntegrityError(ValueError):
    """Данные снимка нарушают ограничения ссылок или уникальности."""


class SnapshotChangedError(RuntimeError):
    """За отведённые попытки не удалось прочитать одну ревизию."""


def _history_mark(transaction: Transaction) -> tuple[int, int]:
    record = transaction.run(HISTORY_MARK).single(strict=True)
    number = record["number"]
    if type(number) is not int or not 0 <= number <= MAX_SAFE_INTEGER:
        raise ValueError("Invalid latest message number")
    return record["size"], number


def read_state(session: Session) -> State:
    for attempt in range(MAX_SNAPSHOT_ATTEMPTS):
        # При штатной записи история только пополняется. Её размер также
        # обнаруживает позднюю фиксацию сообщения с номером ниже максимума.
        try:
            with session.begin_transaction() as transaction:
                before = _history_mark(transaction)
                nodes = list(transaction.run(READ_NODES))
                relationships = list(transaction.run(READ_RELATIONSHIPS))
                after = _history_mark(transaction)
        except TransientError:
            if attempt == MAX_SNAPSHOT_ATTEMPTS - 1:
                raise
            continue
        if before == after:
            return _assemble_state(nodes, relationships, after)
    raise SnapshotChangedError


def _assemble_state(nodes: list[Record], relationships: list[Record], mark: tuple[int, int]) -> State:
    graph_nodes: dict[str, GraphNode] = {}
    history: list[Message] = []
    object_ids: set[str] = set()
    for node in nodes:
        (label,) = node["labels"]
        stored = node["stored"]
        if label == "Message":
            message = decode_message(stored)
            history.append(message)
            if message["kind"] == "question":
                _add_unique_id(object_ids, message["message_id"])
                continue
            stored = {key: stored[key] for key in MESSAGE_NODE_KEYS}
        serialized = serialize_node(label, stored)
        _add_unique_id(object_ids, serialized["id"])
        graph_nodes[node["key"]] = serialized

    graph_relationships: list[GraphRelationship] = []
    for relation in relationships:
        source = graph_nodes.get(relation["source"])
        target = graph_nodes.get(relation["target"])
        if source is None or target is None:
            raise SnapshotIntegrityError("Missing relationship endpoint")
        kind = relation["kind"]
        if (source["labels"][0], target["labels"][0]) != ENDPOINT_LABELS[kind]:
            raise SnapshotIntegrityError("Invalid relationship direction or endpoint label")
        serialized = serialize_relationship(kind, relation["stored"], source["id"], target["id"])
        _add_unique_id(object_ids, serialized["id"])
        graph_relationships.append(serialized)

    graph = Snapshot(
        nodes=sorted(graph_nodes.values(), key=lambda node: node["id"]),
        relationships=sorted(graph_relationships, key=lambda relation: relation["id"]),
    )
    validate_contract("Snapshot", graph)
    _check_graph_links(graph)
    history.sort(key=lambda message: message["message_no"])
    _check_history(history, mark)
    return {"graph": graph, "history": history}


def _add_unique_id(seen: set[str], object_id: str) -> None:
    if object_id in seen:
        raise SnapshotIntegrityError("Duplicate application ID")
    seen.add(object_id)


def _check_history(history: list[Message], mark: tuple[int, int]) -> None:
    request_ids: set[str] = set()
    last_number = 0
    for message in history:
        _add_unique_id(request_ids, message["request_id"])
        if (type(message["message_no"]) is not int or message["message_no"] <= last_number
                or message["request_id"] == message["message_id"]):
            raise SnapshotIntegrityError("Invalid message ordering or identity")
        last_number = message["message_no"]
    if (len(history), last_number) != mark:
        raise SnapshotIntegrityError("History and its database mark differ")


def _check_graph_links(graph: Snapshot) -> None:
    relationships = {relation["id"]: relation for relation in graph["relationships"]}
    versions = {node["id"]: node["properties"] for node in graph["nodes"] if node["labels"] == ["Version"]}
    version_links: set[str] = set()
    version_numbers = defaultdict(set)
    run_sources = {}

    event_causes: dict[str, str] = {}
    for relation in relationships.values():
        properties = relation["properties"]
        run_id = properties["run_id"]
        match relation["relationship_type"]:
            case "START_ACTION":
                if run_sources.setdefault(run_id, relation["from"]) != relation["from"]:
                    raise SnapshotIntegrityError("A run has multiple source messages")
            case "HAS_VERSION":
                version_id = relation["to"]
                version = versions[version_id]
                if version_id in version_links or version["run_id"] != run_id:
                    raise SnapshotIntegrityError("Invalid version link")
                version_links.add(version_id)
                numbers = version_numbers[relation["from"]]
                if version["version_no"] in numbers:
                    raise SnapshotIntegrityError("Duplicate version number for a denotate")
                numbers.add(version["version_no"])

    if version_links != versions.keys() or any(
        node["id"] not in version_numbers for node in graph["nodes"] if node["labels"] == ["Denotate"]
    ):
        raise SnapshotIntegrityError("Missing version link")

    for version in versions.values():
        if "event_id" in version:
            event = relationships.get(version["event_id"])
            if (event is None or event["relationship_type"] != "EVENT"
                    or event["properties"]["run_id"] != version["run_id"]):
                raise SnapshotIntegrityError("Invalid version event reference")

    for relation in relationships.values():
        properties = relation["properties"]
        if properties["run_id"] not in run_sources or (
            "end_run_id" in properties and properties["end_run_id"] not in run_sources
        ):
            raise SnapshotIntegrityError("Missing source message for a run")
        if relation["relationship_type"] == "EVENT":
            _check_cause(properties, relationships)
            if properties.get("cause_kind") == "event":
                event_causes[relation["id"]] = properties["cause_id"]
        if relation["relationship_type"] == "STATE" and "end_run_id" not in properties and (
            "end_date" in properties or properties.get("active") is False
        ):
            raise SnapshotIntegrityError("Missing source of the end of a state")
    _check_cause_cycles(event_causes)


def _check_cause(properties: dict, relationships: dict[str, GraphRelationship]) -> None:
    if "cause_id" not in properties and "cause_kind" not in properties:
        return
    kind = properties.get("cause_kind")
    cause = relationships.get(properties.get("cause_id"))
    expected_type = "EVENT" if kind == "event" else "STATE"
    if (kind is None or cause is None or cause["relationship_type"] != expected_type
            or (kind == "state_close" and "end_run_id" not in cause["properties"])):
        raise SnapshotIntegrityError("Invalid event cause reference")


def _check_cause_cycles(event_causes: dict[str, str]) -> None:
    checked: set[str] = set()
    for event_id in event_causes:
        chain: set[str] = set()
        while event_id in event_causes and event_id not in checked:
            if event_id in chain:
                raise SnapshotIntegrityError("Circular event cause references")
            chain.add(event_id)
            event_id = event_causes[event_id]
        checked.update(chain)
