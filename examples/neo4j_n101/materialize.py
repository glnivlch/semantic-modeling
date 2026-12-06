"""Подготовка фиксированного набора Н-101, без обращения к Neo4j."""

from dataclasses import dataclass
import json
from .input_data import DATA_DIR, DemoInput


NODE_KEYS = {"Denotate": "id", "Version": "version_id", "Message": "msg_id"}
EDGE_KEYS = {
    "EVENT": "event_id",
    "STATE": "state_id",
    "HAS_VERSION": "version_ref_id",
    "START_ACTION": "start_action_id",
}


@dataclass
class DemoData:
    graph: dict
    message: dict


def _node(label, properties):
    return {"type": "node", "id": properties[NODE_KEYS[label]], "labels": [label], "properties": properties}


def _edge(kind, source_id, target_id, properties):
    return {
        "type": "relationship", "id": properties[EDGE_KEYS[kind]], "relationship_type": kind,
        "from": source_id, "to": target_id, "properties": properties,
    }


def materialize(example: DemoInput) -> DemoData:
    """Разложить только встроенный пример на записи, которые загрузит seed-команда."""
    submission, plan = example.submission, example.plan
    ids = json.loads((DATA_DIR / "temporary_seed_ids.json").read_text(encoding="utf-8"))
    timestamp = submission["client_timestamp"]
    nodes, edges, rows = [], [], []
    denotates, latest_versions = {}, {}

    for operation in plan["operations"]:
        op = operation["op"]
        run_id = ids["runs"][operation["run_ref"]]
        if op == "create_edge":
            kind = operation["type"]
            source = denotates[operation["from"]["temp"]]
            target = denotates[operation["to"]["temp"]]
            properties = {
                EDGE_KEYS[kind]: ids["edges"][operation["ref"]], "label": operation["label"],
                "timestamp": timestamp, "run_id": run_id, **operation["properties"],
            }
            if kind == "EVENT":
                properties["event_time_source"] = "explicit"
            edge = _edge(kind, source["id"], target["id"], properties)
            edges.append(edge)
            rows.append({"source": source, "edge": edge, "target": target})
            continue

        if op == "create_node":
            temp = operation["temp"]
            node = _node("Denotate", {"id": ids["nodes"][temp], "name": operation["name"]})
            denotates[temp] = node
            nodes.append(node)
            version_no, properties = 1, operation["properties"]
        elif op == "update_node":
            temp = operation["target"]["temp"]
            node = denotates[temp]
            version_no, previous_properties = latest_versions[temp]
            version_no += 1
            properties = {**previous_properties, **operation["changes"]}
        else:
            raise ValueError(f"Операция {op} отсутствует в демонстрационной модели Н-101.")

        latest_versions[temp] = version_no, properties
        version_key = f"{temp}:{version_no}"
        version_properties = {
            **properties, "version_id": ids["versions"][version_key], "timestamp": timestamp,
            "version_no": version_no, "run_id": run_id, "deleted": False,
        }
        if op == "update_node":
            version_properties["event_id"] = ids["edges"][operation["event_ref"]]
        version = _node("Version", version_properties)
        nodes.append(version)
        edges.append(_edge("HAS_VERSION", node["id"], version["id"], {
            "version_ref_id": ids["version_edges"][version_key], "timestamp": timestamp, "run_id": run_id,
        }))
        rows.append({"node": node, "version": version})

    message_id = ids["message"]
    source = {"msg_id": message_id, "kind": "action", "text": submission["text"], "timestamp": timestamp}
    nodes.append(_node("Message", source))
    for run in plan["runs"]:
        ref = run["ref"]
        # У каждой из четырёх цепочек набора один триггер.
        (trigger,) = run["trigger_nodes"]
        edges.append(_edge("START_ACTION", message_id, denotates[trigger["temp"]]["id"], {
            "start_action_id": ids["triggers"][ref], "timestamp": timestamp, "run_id": ids["runs"][ref],
        }))

    message = {
        "message_id": message_id, "request_id": submission["request_id"], "message_no": 1,
        "timestamp": timestamp, "text": submission["text"], "kind": "action", "status": "ok",
        "result": {"rows": rows},
    }
    return DemoData({"nodes": nodes, "relationships": edges}, message)
