"""Внутренние предметные операции в транзакции действия."""

from collections.abc import Mapping

from .action_write import ActionContext, ActionQueries, Fact
from .contract import validate_contract
from .errors import InvalidWritePlan
from .messages import ResultRow
from .serialization import MAX_SAFE_INTEGER, GraphNode, GraphRelationship, serialize_node, serialize_relationship
from .write_causes import resolve_event_cause
from .write_plan import CreateEdge, CreateNode, UpdateEdge, UpdateNode, WriteOperation, WritePlan
from .write_temporal import StatePeriod, parse_temporal


_INSERT_DENOTATE = (
    "MATCH (m:Message {msg_id: $message_id, kind: 'action'}) "
    "CREATE (d:Denotate {id: $node_id, name: $name}) "
    "RETURN properties(d) AS node, m.timestamp AS timestamp"
)
_INSERT_VERSION = (
    "MATCH (d:Denotate {id: $node_id}) "
    "CREATE (v:Version) SET v = $properties "
    "CREATE (d)-[:HAS_VERSION {version_ref_id: $link_id, run_id: $run_id, timestamp: $timestamp}]->(v) "
    "RETURN properties(v) AS version"
)
_READ_VERSION_CHAIN = (
    "MATCH (d:Denotate {id: $node_id}), (m:Message {msg_id: $message_id, kind: 'action'}) "
    "OPTIONAL MATCH (d)-[h:HAS_VERSION]->(v) "
    "RETURN properties(d) AS node, labels(d) AS labels, m.timestamp AS timestamp, "
    "EXISTS { ()-[:HAS_VERSION]->(d) } AS incoming, "
    "collect(CASE WHEN v IS NOT NULL THEN {node: properties(v), labels: labels(v), link: properties(h), "
    "owners: COUNT { ()-[:HAS_VERSION]->(v) }, "
    "event_resolves: v.event_id IS NULL OR EXISTS { "
    "MATCH (:Denotate)-[e:EVENT {event_id: v.event_id}]->(:Denotate) WHERE e.run_id = v.run_id } "
    "} END) AS versions"
)
_CHECK_EVENT = (
    "RETURN EXISTS { MATCH (:Denotate)-[:EVENT {event_id: $event_id, run_id: $run_id}]->(:Denotate) } AS found"
)
_INSERT_EVENT = (
    "MATCH (source:Denotate {id: $source_id}), (target:Denotate {id: $target_id}) "
    "CREATE (source)-[edge:EVENT]->(target) SET edge = $properties RETURN properties(edge) AS edge"
)
_INSERT_STATE = (
    "MATCH (source:Denotate {id: $source_id}), (target:Denotate {id: $target_id}) "
    "CREATE (source)-[edge:STATE]->(target) SET edge = $properties RETURN properties(edge) AS edge"
)
_READ_STATE_PERIODS = (
    "MATCH (:Denotate {id: $source_id})-[edge:STATE {label: $label}]->(:Denotate {id: $target_id}) "
    "RETURN properties(edge) AS edge"
)
_READ_STATE = (
    "MATCH (source)-[edge:STATE {state_id: $state_id}]->(target) "
    "RETURN properties(source) AS source, properties(target) AS target, properties(edge) AS edge, "
    "labels(source) AS source_labels, labels(target) AS target_labels"
)
_CLOSE_STATE = (
    "MATCH ()-[edge:STATE {state_id: $state_id}]->() "
    "SET edge += $changes RETURN properties(edge) AS edge"
)
_INSERT_START_ACTION = (
    "MATCH (m:Message {msg_id: $message_id, kind: 'action'}), (d:Denotate {id: $target_id}) "
    "CREATE (m)-[origin:START_ACTION {start_action_id: $link_id, run_id: $run_id, timestamp: m.timestamp}]->(d) "
    "RETURN origin.start_action_id AS id"
)
_VERSION_SYSTEM_KEYS = frozenset({"version_id", "version_no", "deleted", "run_id", "timestamp", "event_id"})
_OTHER_RESERVED_KEYS = frozenset({
    "id", "name", "msg_id", "request_id", "message_no", "state_id", "start_action_id", "version_ref_id", "end_run_id",
})


def execute_operation(queries: ActionQueries, context: ActionContext, operation: WriteOperation) -> ResultRow:
    """Выполнить одну проверенную предметную операцию."""
    match operation["op"]:
        case "create_node":
            return create_node(queries, context, operation)
        case "update_node":
            return update_node(queries, context, operation)
        case "create_edge":
            if operation["type"] == "EVENT":
                return create_event(queries, context, operation)
            return create_state(queries, context, operation)
        case "update_edge":
            return update_edge(queries, context, operation)
    raise InvalidWritePlan("Unknown write operation")


def write_action_sources(queries: ActionQueries, context: ActionContext, plan: WritePlan) -> None:
    """Записать источники цепочек после разрешения поздних триггеров."""
    checked_targets: set[str] = set()
    action_runs = set(context.run_ids.values())
    for run in plan["runs"]:
        run_id = context.run_ids[run["ref"]]
        for trigger in run["trigger_nodes"]:
            target_id = context.resolve_node(trigger)
            if target_id not in checked_targets:
                _, version, _ = _read_denotate(queries, context, target_id)
                # Удаление данным действием не лишает его источника в истории.
                if version["deleted"] and version["run_id"] not in action_runs:
                    raise InvalidWritePlan("Cannot use a previously deleted denotate as a trigger")
                checked_targets.add(target_id)
            queries.run(
                _INSERT_START_ACTION, message_id=context.message["message_id"], target_id=target_id,
                link_id=context.ids.object_id(), run_id=run_id,
            ).single(strict=True)


def create_node(queries: ActionQueries, context: ActionContext, operation: CreateNode) -> ResultRow:
    """Создать денотат и его первую версию из уже проверенной операции."""
    run_id = context.run_ids[operation["run_ref"]]
    node_id = context.ids.object_id()
    inserted_node = queries.run(
        _INSERT_DENOTATE, message_id=context.message["message_id"], node_id=node_id, name=operation["name"],
    ).single(strict=True)
    version = _append_version(
        queries, context, node_id, operation["properties"], run_id=run_id, timestamp=inserted_node["timestamp"],
    )
    row: ResultRow = {
        "node": serialize_node("Denotate", inserted_node["node"]),
        "version": version,
    }
    context.temp_ids[operation["temp"]] = node_id
    return row


def update_node(queries: ActionQueries, context: ActionContext, operation: UpdateNode) -> ResultRow:
    """Добавить полную версию существующего денотата в транзакции действия."""
    node_id = context.resolve_node(operation["target"])
    run_id = context.run_ids[operation["run_ref"]]
    node, base, timestamp = _read_active_denotate(queries, context, node_id)

    changes = operation["changes"]
    properties = {key: value for key, value in base.items() if key not in _VERSION_SYSTEM_KEYS}
    for key, value in changes.items():
        if key == "deleted":
            continue
        if value is None:
            properties.pop(key, None)
        else:
            properties[key] = value

    event_id = None
    if "event_ref" in operation:
        event_id = context.resolve_fact(operation["event_ref"], "event").id
        if not queries.run(_CHECK_EVENT, event_id=event_id, run_id=run_id).single(strict=True)["found"]:
            raise InvalidWritePlan("event_ref does not identify an EVENT of the same run")
    version_no = base["version_no"] + 1
    if version_no > MAX_SAFE_INTEGER:
        raise ValueError("Version number outside the contract range")
    version = _append_version(
        queries, context, node_id, properties, run_id=run_id, timestamp=timestamp, version_no=version_no,
        deleted=changes.get("deleted", False), event_id=event_id,
    )
    return {"node": node, "version": version}


def create_event(queries: ActionQueries, context: ActionContext, operation: CreateEdge) -> ResultRow:
    """Создать направленный EVENT и зарегистрировать ссылку для следующих операций."""
    if operation["type"] != "EVENT":
        raise InvalidWritePlan("Expected create_edge(EVENT)")
    run_id = context.run_ids[operation["run_ref"]]
    source_id = context.resolve_node(operation["from"])
    target_id = context.resolve_node(operation["to"])
    source, _, timestamp = _read_active_denotate(queries, context, source_id)
    target = source if source_id == target_id else _read_active_denotate(queries, context, target_id)[0]
    event_time, time_source = timestamp, "message_clock"
    if "event_timestamp" in operation["properties"]:
        try:
            event_time = parse_temporal(operation["properties"]["event_timestamp"])
        except ValueError as error:
            raise InvalidWritePlan("Invalid event_timestamp") from error
        time_source = "explicit"
    properties = {
        "label": operation["label"], "run_id": run_id,
        "timestamp": timestamp, "event_timestamp": event_time, "event_time_source": time_source,
    }
    if "cause_ref" in operation:
        cause = resolve_event_cause(queries, context, operation["cause_ref"], timestamp)
        properties.update(cause_kind=cause.kind, cause_id=cause.id)
    properties["event_id"] = context.ids.object_id()
    record = queries.run(
        _INSERT_EVENT, source_id=source_id, target_id=target_id, properties=properties,
    ).single(strict=True)
    edge = serialize_relationship("EVENT", record["edge"], source_id, target_id)
    if "ref" in operation:
        context.facts[operation["ref"]] = Fact("event", edge["id"])
    return {"source": source, "edge": edge, "target": target}


def create_state(queries: ActionQueries, context: ActionContext, operation: CreateEdge) -> ResultRow:
    """Создать отдельный экземпляр STATE и зарегистрировать факт его открытия."""
    if operation["type"] != "STATE":
        raise InvalidWritePlan("Expected create_edge(STATE)")
    run_id = context.run_ids[operation["run_ref"]]
    source_id = context.resolve_node(operation["from"])
    target_id = context.resolve_node(operation["to"])
    source, _, timestamp = _read_active_denotate(queries, context, source_id)
    target = source if source_id == target_id else _read_active_denotate(queries, context, target_id)[0]
    properties = dict(operation["properties"])
    period = _input_period(properties.get("start_date"), properties.get("end_date"))
    _check_state_overlap(queries, source_id, target_id, operation["label"], period)
    properties.update(state_id=context.ids.object_id(), label=operation["label"], run_id=run_id, timestamp=timestamp)
    if period.start is not None:
        properties["start_date"] = period.start
    if period.end is not None:
        properties["end_date"] = period.end
    if period.end is not None or properties.get("active") is False:
        properties["end_run_id"] = run_id
    record = queries.run(
        _INSERT_STATE, source_id=source_id, target_id=target_id, properties=properties,
    ).single(strict=True)
    edge = serialize_relationship("STATE", record["edge"], source_id, target_id)
    if "ref" in operation:
        context.facts[operation["ref"]] = Fact("state_open", edge["id"])
    return {"source": source, "edge": edge, "target": target}


def update_edge(queries: ActionQueries, context: ActionContext, operation: UpdateEdge) -> ResultRow:
    """Закрыть существующий STATE без перепривязки участников и источника открытия."""
    state_id = operation["edge_id"]
    records = list(queries.run(_READ_STATE, state_id=state_id))
    if not records:
        raise InvalidWritePlan("Unknown STATE")
    (record,) = records
    if record["source_labels"] != ["Denotate"] or record["target_labels"] != ["Denotate"]:
        raise ValueError("Stored STATE has invalid endpoints")
    source = serialize_node("Denotate", record["source"])
    target = serialize_node("Denotate", record["target"])
    validate_contract("Node", source)
    validate_contract("Node", target)
    source_id, target_id = source["id"], target["id"]
    stored, _ = _stored_state(record["edge"], source_id, target_id)
    properties = stored["properties"]
    context.check_run_sources(queries, (properties[key] for key in ("run_id", "end_run_id") if key in properties))
    if "end_date" in properties or "end_run_id" in properties:
        raise InvalidWritePlan("STATE already has a closure or a scheduled end")

    changes = dict(operation["changes"])
    period = _input_period(properties.get("start_date"), changes.get("end_date"))
    _check_state_overlap(queries, source_id, target_id, properties["label"], period, exclude=state_id)
    if period.end is not None:
        changes["end_date"] = period.end
    changes["end_run_id"] = context.run_ids[operation["run_ref"]]
    updated = queries.run(_CLOSE_STATE, state_id=state_id, changes=changes).single(strict=True)
    edge = serialize_relationship("STATE", updated["edge"], source_id, target_id)
    if "ref" in operation:
        context.facts[operation["ref"]] = Fact("state_close", state_id)
    return {"source": source, "edge": edge, "target": target}


def _input_period(start: str | None, end: str | None) -> StatePeriod:
    try:
        period = StatePeriod.parse(start, end)
    except ValueError as error:
        raise InvalidWritePlan("Invalid STATE boundary") from error
    if period.is_reversed():
        raise InvalidWritePlan("STATE end precedes its start")
    return period


def _stored_state(properties: dict, source_id: str, target_id: str) -> tuple[GraphRelationship, StatePeriod]:
    edge = serialize_relationship("STATE", properties, source_id, target_id)
    validate_contract("Relationship", edge)
    if "end_run_id" not in properties and ("end_date" in properties or properties.get("active") is False):
        raise ValueError("Stored STATE lacks a source for its end")
    stored = edge["properties"]
    period = StatePeriod.parse(stored.get("start_date"), stored.get("end_date"))
    if period.is_reversed():
        raise ValueError("Stored STATE end precedes its start")
    return edge, period


def _check_state_overlap(
    queries: ActionQueries, source_id: str, target_id: str, label: str, period: StatePeriod, *, exclude: str | None = None,
) -> None:
    for record in queries.run(_READ_STATE_PERIODS, source_id=source_id, target_id=target_id, label=label):
        stored, other = _stored_state(record["edge"], source_id, target_id)
        if stored["id"] != exclude and period.certainly_overlaps(other):
            raise InvalidWritePlan("STATE certainly overlaps another period")


def _read_active_denotate(
    queries: ActionQueries, context: ActionContext, node_id: str,
) -> tuple[GraphNode, dict, object]:
    node, base, timestamp = _read_denotate(queries, context, node_id)
    if base["deleted"]:
        raise InvalidWritePlan("Cannot use a deleted denotate in a write operation")
    return node, base, timestamp


def _read_denotate(
    queries: ActionQueries, context: ActionContext, node_id: str,
) -> tuple[GraphNode, dict, object]:
    records = list(queries.run(_READ_VERSION_CHAIN, node_id=node_id, message_id=context.message["message_id"]))
    if not records:
        raise InvalidWritePlan("Unknown denotate")
    (record,) = records
    node = serialize_node("Denotate", record["node"])
    validate_contract("Node", node)
    base = _base_version(node_id, record["versions"], record["labels"], record["incoming"])
    context.check_run_sources(queries, (entry["node"]["run_id"] for entry in record["versions"]))
    return node, base, record["timestamp"]


def _base_version(node_id: str, chain: list[dict], labels: list[str], incoming: bool) -> dict:
    if labels != ["Denotate"] or incoming or not chain:
        raise ValueError("Invalid denotate version chain")
    versions: dict[int, dict] = {}
    for entry in chain:
        stored = entry["node"]
        if entry["labels"] != ["Version"] or entry["owners"] != 1 or _OTHER_RESERVED_KEYS.intersection(stored):
            raise ValueError("Invalid stored version")
        node = serialize_node("Version", stored)
        link = serialize_relationship("HAS_VERSION", entry["link"], node_id, node["id"])
        validate_contract("Node", node)
        validate_contract("Relationship", link)
        if (link["properties"]["run_id"] != stored["run_id"]
                or link["properties"]["timestamp"] != node["properties"]["timestamp"]
                or not entry["event_resolves"] or stored["version_no"] in versions):
            raise ValueError("Inconsistent stored version chain")
        versions[stored["version_no"]] = stored

    # Порядок применения версий задаёт version_no, временные срезы используют timestamp.
    last_number = max(versions)
    if any(v["deleted"] for number, v in versions.items() if number != last_number):
        raise ValueError("Stored version follows logical deletion")
    return versions[last_number]


def _append_version(
    queries: ActionQueries, context: ActionContext, node_id: str, properties: Mapping[str, object],
    *, run_id: str, timestamp: object, version_no: int = 1, deleted: bool = False, event_id: str | None = None,
) -> GraphNode:
    version_id, link_id = (context.ids.object_id() for _ in range(2))
    version_properties = {
        **properties, "version_id": version_id, "version_no": version_no,
        "deleted": deleted, "run_id": run_id, "timestamp": timestamp,
    }
    if event_id is not None:
        version_properties["event_id"] = event_id
    result = queries.run(
        _INSERT_VERSION, node_id=node_id, link_id=link_id, run_id=run_id, timestamp=timestamp,
        properties=version_properties,
    ).single(strict=True)
    return serialize_node("Version", result["version"])
