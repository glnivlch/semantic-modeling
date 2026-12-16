"""Форма и локальные ссылки WritePlan без доступа к Neo4j."""

import json
from typing import Literal, NotRequired, TypedDict

from .contract import validate_contract
from .errors import InvalidWritePlan


class StoredNodeRef(TypedDict):
    id: str


class TempNodeRef(TypedDict):
    temp: str


type NodeRef = StoredNodeRef | TempNodeRef
type FactKind = Literal["event", "state_open", "state_close"]
type Property = str | int | float | bool | list[str] | list[bool] | list[int | float]


class StoredCauseRef(TypedDict):
    kind: FactKind
    id: str


class LocalCauseRef(TypedDict):
    kind: FactKind
    ref: str


type CauseRef = StoredCauseRef | LocalCauseRef


class WriteRun(TypedDict):
    ref: str
    trigger_nodes: list[NodeRef]


class CreateNode(TypedDict):
    op: Literal["create_node"]
    run_ref: str
    temp: str
    name: str
    properties: dict[str, Property]


class EventProperties(TypedDict, total=False):
    event_timestamp: str


class StateProperties(TypedDict, total=False):
    start_date: str
    end_date: str
    active: bool
    comment: str


CreateEdge = TypedDict("CreateEdge", {
    "op": Literal["create_edge"], "run_ref": str, "from": NodeRef, "to": NodeRef,
    "type": Literal["EVENT", "STATE"], "label": str, "properties": EventProperties | StateProperties,
    "ref": NotRequired[str], "cause_ref": NotRequired[CauseRef],
})


class UpdateNode(TypedDict):
    op: Literal["update_node"]
    run_ref: str
    target: NodeRef
    changes: dict[str, Property | None]
    event_ref: NotRequired[str]


class CloseStateChanges(TypedDict):
    active: Literal[False]
    end_date: NotRequired[str]
    comment: NotRequired[str]


class UpdateEdge(TypedDict):
    op: Literal["update_edge"]
    run_ref: str
    edge_id: str
    changes: CloseStateChanges
    ref: NotRequired[str]


type WriteOperation = CreateNode | CreateEdge | UpdateNode | UpdateEdge


class WritePlan(TypedDict):
    kind: Literal["write"]
    runs: list[WriteRun]
    operations: list[WriteOperation]


def validate_write_plan(plan: object) -> WritePlan:
    """Проверить план и вернуть независимую копию для исполнения."""
    try:
        encoded = json.dumps(plan, ensure_ascii=False, allow_nan=False).encode("utf-8")
        checked = json.loads(encoded)
        if checked != plan:
            raise ValueError("Non-JSON plan value")
        validate_contract("WritePlan", checked)
    except (TypeError, ValueError, RecursionError) as error:
        raise InvalidWritePlan("Invalid WritePlan format") from error

    runs: set[str] = set()
    for run in checked["runs"]:
        _add_ref(runs, run["ref"])

    nodes: set[str] = set()
    facts: dict[str, tuple[FactKind, str]] = {}
    for operation in checked["operations"]:
        run_ref = operation["run_ref"]
        if run_ref not in runs:
            raise InvalidWritePlan("Unknown run_ref")
        match operation["op"]:
            case "create_node":
                _add_ref(nodes, operation["temp"])
            case "update_node":
                _check_node(operation["target"], nodes)
                if "event_ref" in operation and facts.get(operation["event_ref"]) != ("event", run_ref):
                    raise InvalidWritePlan("event_ref must refer to an earlier EVENT in the same run")
            case "create_edge":
                _check_node(operation["from"], nodes)
                _check_node(operation["to"], nodes)
                if "cause_ref" in operation:
                    cause = operation["cause_ref"]
                    if "ref" in cause and facts.get(cause["ref"], (None, None))[0] != cause["kind"]:
                        raise InvalidWritePlan("cause_ref must refer to an earlier fact of the declared kind")
                if "ref" in operation:
                    kind = "event" if operation["type"] == "EVENT" else "state_open"
                    _add_fact(facts, operation["ref"], kind, run_ref)
            case "update_edge":
                if "ref" in operation:
                    _add_fact(facts, operation["ref"], "state_close", run_ref)

    for run in checked["runs"]:
        for trigger in run["trigger_nodes"]:
            _check_node(trigger, nodes)
    return checked


def _add_ref(refs: set[str], ref: str) -> None:
    if ref in refs:
        raise InvalidWritePlan("Duplicate plan reference")
    refs.add(ref)


def _check_node(reference: NodeRef, nodes: set[str]) -> None:
    if "temp" in reference and reference["temp"] not in nodes:
        raise InvalidWritePlan("Unknown or forward temp reference")


def _add_fact(facts: dict[str, tuple[FactKind, str]], ref: str, kind: FactKind, run_ref: str) -> None:
    if ref in facts:
        raise InvalidWritePlan("Duplicate operation ref")
    facts[ref] = (kind, run_ref)
