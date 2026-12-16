"""Загрузка Н-101 через графовый порт и сверка сохранённого набора."""

from uuid import UUID

from neo4j import READ_ACCESS, Driver

from graph_neo4j import Neo4jGraphPort, State
from graph_neo4j.action_write import ActionQueries
from graph_neo4j.connection import verify_server
from graph_neo4j.errors import InvalidWritePlan

from .input_data import DemoInput
from .materialize import DemoData, load_reference


_ID_FIELDS = frozenset({
    "id", "from", "to", "msg_id", "message_id", "version_id", "event_id", "state_id",
    "start_action_id", "version_ref_id", "run_id", "end_run_id", "cause_id",
})
_CLOSE_PROPERTIES = frozenset({"active", "comment", "end_date", "end_run_id"})


class DemoSeedError(RuntimeError):
    """Загрузку или проверку результата не удалось подтвердить."""


class DemoConflictError(DemoSeedError):
    """База не пуста и не соответствует полному демонстрационному набору."""


def seed_demo(driver: Driver, database: str, example: DemoInput) -> bool:
    """Вернуть True для новой загрузки и False для подтверждённого повтора."""
    reference = load_reference()
    created = False
    occupied = False

    def require_empty(queries: ActionQueries) -> None:
        nonlocal created, occupied
        # Один узел уже существует. Это Message данной транзакции.
        if len(list(queries.run("MATCH (n) RETURN 1 AS found LIMIT 2"))) != 1:
            occupied = True
            raise InvalidWritePlan("Demo loading requires an empty database")
        created = True

    with driver.session(database=database, default_access_mode=READ_ACCESS) as session:
        verify_server(session)
    port = Neo4jGraphPort(driver, database, _write_precondition=require_empty)
    request_id = example.submission["request_id"]
    message = port.apply_write(example.submission, example.plan)
    if "code" in message and message["code"] == "commit_unknown":
        message = port.find_message(request_id)
        if message is None or "code" in message:
            raise DemoSeedError("Не удалось подтвердить загрузку Н-101 (commit_unknown). Проверьте историю отправки.")
    if "code" in message:
        if occupied or message["code"] == "request_id_conflict":
            raise DemoConflictError("В базе есть данные, отличные от исходной Н-101. Загрузка отменена.")
        raise DemoSeedError(f"Не удалось загрузить Н-101 ({message['code']}). Проверьте подключение и схему.")

    state = port.load_state()
    if "code" in state and state["code"] == "storage_unavailable":
        raise DemoSeedError("Не удалось проверить сохранённый граф Н-101 (storage_unavailable).")
    if "code" in state or not state["history"] or state["history"][0] != message or not matches_demo(
        state, reference, allow_later_actions=created,
    ):
        if created:
            raise DemoSeedError("Сообщение Н-101 сохранено, но соответствие графа не подтверждено.")
        raise DemoConflictError("База отличается от исходной Н-101 или содержит дополнительную историю. Загрузка отменена.")
    return created


def _remap(value, ids):
    if isinstance(value, dict):
        return {key: ids.get(item, item) if key in _ID_FIELDS and isinstance(item, str) else _remap(item, ids)
                for key, item in value.items()}
    if isinstance(value, list):
        return [_remap(item, ids) for item in value]
    return value


def _bind(ids: dict[str, str], expected: str, actual: str) -> None:
    identifier = UUID(actual)
    if identifier.version != 4 or str(identifier) != actual or ids.setdefault(expected, actual) != actual:
        raise ValueError("Invalid or inconsistent demo identifier")


def matches_demo(state: State, expected: DemoData, *, allow_later_actions: bool = False) -> bool:
    """Сопоставить эталонный набор с сохранённой записью, учитывая UUID новой загрузки."""
    history = state["history"]
    if not history or (len(history) != 1 and not allow_later_actions):
        return False
    message = history[0]
    graph = state["graph"]
    extended = len(history) > 1
    if not extended and (len(graph["nodes"]) != len(expected.graph["nodes"])
                         or len(graph["relationships"]) != len(expected.graph["relationships"])):
        return False

    ids: dict[str, str] = {}
    try:
        _bind(ids, expected.message["message_id"], message["message_id"])
        for reference, saved in zip(expected.message["result"]["rows"], message["result"]["rows"], strict=True):
            for column, item in reference.items():
                _bind(ids, item["id"], saved[column]["id"])
                if "run_id" in item["properties"]:
                    _bind(ids, item["properties"]["run_id"], saved[column]["properties"]["run_id"])
    except (AttributeError, KeyError, TypeError, ValueError):
        return False
    if _remap(expected.message, ids) != message:
        return False

    nodes = {node["id"]: node for node in graph["nodes"]}
    if any(nodes.get(ids[node["id"]]) != _remap(node, ids) for node in expected.graph["nodes"]):
        return False
    return _match_relationships(graph["relationships"], expected.graph["relationships"], ids, history[1:])


def _match_relationships(actual, expected, ids, later_history):
    by_id = {edge["id"]: edge for edge in actual}
    by_signature = {}
    for edge in actual:
        by_signature.setdefault(_signature(edge), []).append(edge)

    # После фиксации новой загрузки штатный писатель уже может закрыть её STATE.
    later_states = {}
    for message in later_history:
        if message["kind"] == "action":
            for row in message["result"]["rows"]:
                edge = row.get("edge")
                if isinstance(edge, dict) and edge.get("relationship_type") == "STATE" and isinstance(edge.get("id"), str):
                    later_states[edge["id"]] = edge

    used_runs = set()
    for reference in expected:
        mapped = _remap(reference, ids)
        if reference["id"] not in ids:
            matches = by_signature.get(_signature(mapped), [])
            if len(matches) != 1:
                return False
            try:
                _bind(ids, reference["id"], matches[0]["id"])
            except ValueError:
                return False
            mapped = _remap(reference, ids)
        stored = by_id.get(mapped["id"])
        if mapped["relationship_type"] == "START_ACTION":
            used_runs.add(mapped["properties"]["run_id"])
        if stored != mapped:
            if (mapped["relationship_type"] != "STATE" or stored is None
                    or later_states.get(mapped["id"]) != stored or _state_origin(stored) != _state_origin(mapped)):
                return False
    return len(used_runs) == len({edge["properties"]["run_id"] for edge in expected
                                  if edge["relationship_type"] == "START_ACTION"})


def _signature(edge):
    return edge["relationship_type"], edge["from"], edge["to"], edge["properties"]["run_id"]


def _state_origin(edge):
    return {**edge, "properties": {key: value for key, value in edge["properties"].items()
                                  if key not in _CLOSE_PROPERTIES}}
