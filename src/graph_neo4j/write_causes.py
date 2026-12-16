"""Разрешение явно указанных причин в транзакции записи."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from neo4j import Record, Transaction

from .contract import validate_contract
from .errors import InvalidWritePlan
from .serialization import serialize_local_datetime, serialize_relationship
from .write_plan import CauseRef, WritePlan
from .write_temporal import parse_temporal

if TYPE_CHECKING:
    from .action_write import ActionContext, ActionQueries, Fact


_READ_CAUSES = (
    "UNWIND $ids AS id CALL (id) { "
    "MATCH (source)-[edge:EVENT {event_id: id}]->(target) RETURN source, edge, target "
    "UNION ALL MATCH (source)-[edge:STATE {state_id: id}]->(target) RETURN source, edge, target "
    "} RETURN id, type(edge) AS kind, properties(edge) AS stored, "
    "labels(source) AS source_labels, labels(target) AS target_labels, source.id AS source, target.id AS target"
)


def capture_stored_causes(transaction: Transaction, plan: WritePlan) -> dict[str, Record]:
    ids = set()
    for operation in plan["operations"]:
        if operation["op"] == "create_edge" and "cause_ref" in operation:
            cause = operation["cause_ref"]
            if "id" in cause:
                ids.add(cause["id"])
    return _read_causes(transaction, sorted(ids)) if ids else {}


def resolve_event_cause(
    queries: ActionQueries, context: ActionContext, reference: CauseRef, timestamp: object,
) -> Fact:
    fact = context.resolve_cause(reference)
    if "id" in reference:
        # Закрытие, выполненное в этом плане, не превращает старый STATE в прежний факт закрытия.
        record = context.stored_cause(fact.id)
    else:
        record = _read_causes(queries, [fact.id]).get(fact.id)
    expected_type = "EVENT" if fact.kind == "event" else "STATE"
    if record is None or record["kind"] != expected_type:
        raise InvalidWritePlan("Unknown cause or incorrect fact kind")

    if record["source_labels"] != ["Denotate"] or record["target_labels"] != ["Denotate"]:
        raise ValueError("Stored cause has invalid endpoints")
    edge = serialize_relationship(record["kind"], record["stored"], record["source"], record["target"])
    validate_contract("Relationship", edge)
    properties = record["stored"]
    if expected_type == "STATE" and "end_run_id" not in properties and (
        "end_date" in properties or properties.get("active") is False
    ):
        raise ValueError("Stored STATE lacks a source for its end")
    fact_run = properties.get("end_run_id") if fact.kind == "state_close" else properties["run_id"]
    if fact_run is None or ("ref" in reference and fact_run not in context.run_ids.values()):
        raise InvalidWritePlan("Unconfirmed state closure or local fact from another action")
    context.check_run_sources(queries, (properties[key] for key in ("run_id", "end_run_id") if key in properties))
    if fact.kind == "state_close" and "end_date" in properties:
        _check_closure_time(edge["properties"]["end_date"], timestamp)
    return fact


def _read_causes(queries: Transaction | ActionQueries, ids: list[str]) -> dict[str, Record]:
    found = {}
    for record in queries.run(_READ_CAUSES, ids=ids):
        app_id = record["id"]
        if app_id in found:
            raise ValueError("Duplicate application ID for a cause")
        found[app_id] = record
    return found


def _check_closure_time(end: str, timestamp: object) -> None:
    closing = parse_temporal(end)
    recorded_at = datetime.fromisoformat(serialize_local_datetime(timestamp))
    if isinstance(closing, datetime):
        if closing > recorded_at:
            raise InvalidWritePlan("Scheduled STATE closure has not occurred")
    elif closing >= recorded_at.date():
        # До согласования граница с точностью до дня не подтверждает закрытие в тот же день.
        raise InvalidWritePlan("STATE closure is future or uncertain at day precision")
