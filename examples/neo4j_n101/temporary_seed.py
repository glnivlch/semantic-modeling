"""Временная атомарная загрузка только встроенного набора Н-101."""

import json

from neo4j import Driver, ManagedTransaction
from neo4j.time import Date, DateTime

from graph_neo4j.connection import verify_server
from graph_neo4j.schema import verify_schema

from .input_data import DemoInput
from .materialize import DemoData, EDGE_KEYS, NODE_KEYS, materialize


EDGE_ENDPOINTS = {
    "EVENT": ("Denotate", "Denotate"),
    "STATE": ("Denotate", "Denotate"),
    "HAS_VERSION": ("Denotate", "Version"),
    "START_ACTION": ("Message", "Denotate"),
}
TEMPORAL_KEYS = {"timestamp", "event_timestamp", "start_date", "end_date"}


class DemoConflictError(RuntimeError):
    """В базе есть данные, отличные от полного демонстрационного набора."""


def _native_properties(properties):
    result = properties.copy()
    for key in TEMPORAL_KEYS & result.keys():
        value = result[key]
        temporal_type = DateTime if "T" in value else Date
        result[key] = temporal_type.from_iso_format(value)
    return result


def _storage_rows(demo: DemoData):
    nodes = []
    for node in demo.graph["nodes"]:
        properties = _native_properties(node["properties"])
        if node["labels"] == ["Message"]:
            properties.update(
                request_id=demo.message["request_id"], message_no=demo.message["message_no"],
                status=demo.message["status"],
                result_json=json.dumps(demo.message["result"], ensure_ascii=False, allow_nan=False),
            )
        nodes.append({"id": node["id"], "labels": node["labels"], "properties": properties})

    edges = [
        {"id": edge["id"], "kind": edge["relationship_type"], "source": edge["from"],
         "target": edge["to"], "properties": _native_properties(edge["properties"])}
        for edge in demo.graph["relationships"]
    ]
    return nodes, edges


def _counts(transaction: ManagedTransaction) -> tuple[int, int]:
    node_count = transaction.run("MATCH (n) RETURN count(n) AS total").single(strict=True)["total"]
    edge_count = transaction.run("MATCH ()-[r]->() RETURN count(r) AS total").single(strict=True)["total"]
    return node_count, edge_count


def _matches_demo(transaction: ManagedTransaction, nodes, edges) -> bool:
    if _counts(transaction) != (len(nodes), len(edges)):
        return False
    stored_nodes = transaction.run(
        "MATCH (n) RETURN coalesce(n.id, n.version_id, n.msg_id) AS id, "
        "labels(n) AS labels, properties(n) AS properties ORDER BY id"
    ).data()
    stored_edges = transaction.run(
        "MATCH (a)-[r]->(b) "
        "RETURN coalesce(r.event_id, r.state_id, r.version_ref_id, r.start_action_id) AS id, "
        "type(r) AS kind, coalesce(a.id, a.msg_id, a.version_id) AS source, "
        "coalesce(b.id, b.msg_id, b.version_id) AS target, properties(r) AS properties ORDER BY id"
    ).data()
    return stored_nodes == sorted(nodes, key=lambda row: row["id"]) and stored_edges == sorted(
        edges, key=lambda row: row["id"]
    )


def _insert_demo(transaction: ManagedTransaction, nodes, edges) -> None:
    # Метки и имена свойств подставляются только из фиксированных таблиц схемы.
    for label in ("Message", "Denotate", "Version"):
        batch = [node["properties"] for node in nodes if node["labels"] == [label]]
        transaction.run(f"UNWIND $batch AS props CREATE (n:{label}) SET n = props", batch=batch).consume()

    for kind, (source, target) in EDGE_ENDPOINTS.items():
        batch = [edge for edge in edges if edge["kind"] == kind]
        transaction.run(
            f"UNWIND $batch AS row MATCH (a:{source} {{{NODE_KEYS[source]}: row.source}}), "
            f"(b:{target} {{{NODE_KEYS[target]}: row.target}}) "
            f"CREATE (a)-[r:{kind}]->(b) SET r = row.properties",
            batch=batch,
        ).consume()


def _seed_transaction(transaction: ManagedTransaction, nodes, edges) -> bool:
    if _counts(transaction) != (0, 0):
        if _matches_demo(transaction, nodes, edges):
            return False
        raise DemoConflictError("В базе есть посторонние или изменённые данные. Загрузка отменена.")

    # Ограничение Message.request_id блокирует дубли при параллельном запуске seed.
    _insert_demo(transaction, nodes, edges)
    if not _matches_demo(transaction, nodes, edges):
        raise DemoConflictError("Записанный граф отличается от набора Н-101. Транзакция отменена.")
    return True


def seed_demo(driver: Driver, database: str, example: DemoInput) -> bool:
    """Загрузить Н-101 в пустую базу. Точный повтор возвращает False."""
    nodes, edges = _storage_rows(materialize(example))
    with driver.session(database=database) as session:
        verify_server(session)
        verify_schema(session)
        return session.execute_write(_seed_transaction, nodes, edges)
