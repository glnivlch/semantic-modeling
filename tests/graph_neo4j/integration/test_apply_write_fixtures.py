from collections import Counter
import json
from pathlib import Path
from uuid import UUID

from examples.neo4j_n101.input_data import load_input
from examples.neo4j_n101.materialize import load_reference
from graph_neo4j import Neo4jGraphPort
from graph_neo4j.schema import initialize_schema
from language.contract import validate_interpret_output

from test_apply_write_integration import assert_saved, create, plan, pytestmark, submission


ID_FIELDS = frozenset({
    "id", "from", "to", "edge_id", "message_id", "msg_id", "version_id", "event_id", "state_id",
    "start_action_id", "version_ref_id", "run_id", "end_run_id", "cause_id",
})


def remap(value, ids):
    if isinstance(value, dict):
        return {key: ids.get(item, item) if key in ID_FIELDS and isinstance(item, str) else remap(item, ids)
                for key, item in value.items()}
    if isinstance(value, list):
        return [remap(item, ids) for item in value]
    return value


def bind_row_ids(reference, actual, ids):
    assert reference.keys() == actual.keys()
    for column, item in reference.items():
        saved = actual[column]
        for field in ("id", "from", "to"):
            if field in item:
                assert ids.setdefault(item[field], saved[field]) == saved[field]
        for field in ("run_id", "end_run_id"):
            if field in item["properties"]:
                old, new = item["properties"][field], saved["properties"][field]
                assert ids.setdefault(old, new) == new


def assert_fixture_rows(expected, actual, ids):
    for reference, saved in zip(expected, actual, strict=True):
        bind_row_ids(reference, saved, ids)
    assert remap(expected, ids) == actual


def assert_written_graph(before, after, message, write_plan):
    previous = before["graph"]
    graph = after["graph"]
    rows = message["result"]["rows"]
    assert after["history"] == [*before["history"], message]
    assert message["message_no"] == (before["history"][-1]["message_no"] + 1 if before["history"] else 1)
    nodes = {item["id"]: item for item in graph["nodes"]}
    edges = {item["id"]: item for item in graph["relationships"]}
    assert not (nodes.keys() & edges.keys())
    counts = Counter(op["op"] for op in write_plan["operations"])
    assert len(nodes) == len(previous["nodes"]) + 1 + 2 * counts["create_node"] + counts["update_node"]
    assert len(edges) == len(previous["relationships"]) + counts["create_node"] + counts["update_node"] + (
        counts["create_edge"] + sum(len(run["trigger_nodes"]) for run in write_plan["runs"])
    )
    temps, runs, local_events = {}, {}, {}

    def target(ref):
        return ref["id"] if "id" in ref else temps[ref["temp"]]

    for op, row in zip(write_plan["operations"], rows, strict=True):
        if "node" in row:
            node, version = row["node"], row["version"]
            assert nodes[node["id"]] == node and nodes[version["id"]] == version
            properties = version["properties"]
            run = properties["run_id"]
            owners = [link for link in edges.values() if link["relationship_type"] == "HAS_VERSION" and link["to"] == version["id"]]
            assert len(owners) == 1 and owners[0]["from"] == node["id"]
            assert owners[0]["properties"]["run_id"] == run
            if op["op"] == "create_node":
                temps[op["temp"]] = node["id"]
                assert properties["version_no"] == 1 and node["properties"]["name"] == op["name"]
            else:
                assert node["id"] == target(op["target"])
                if "event_ref" in op:
                    assert properties["event_id"] == local_events[op["event_ref"]]
        else:
            edge = row["edge"]
            properties = edge["properties"]
            assert row["source"]["id"] == edge["from"] and row["target"]["id"] == edge["to"]
            assert edges[edge["id"]] == edge
            if op["op"] == "create_edge":
                assert (edge["from"], edge["to"], edge["relationship_type"], properties["label"]) == (
                    target(op["from"]), target(op["to"]), op["type"], op["label"],
                )
                for key, value in op["properties"].items():
                    assert properties[key] == value
                if "ref" in op and op["type"] == "EVENT":
                    local_events[op["ref"]] = edge["id"]
                run = properties["run_id"]
            else:
                assert edge["id"] == op["edge_id"] and not properties["active"]
                run = properties["end_run_id"]
        if op["op"] != "update_edge":
            assert properties["timestamp"] == message["timestamp"]
        assert runs.setdefault(op["run_ref"], run) == run

    origins = [edge for edge in edges.values() if edge["from"] == message["message_id"]]
    assert all(edge["relationship_type"] == "START_ACTION" and edge["properties"]["timestamp"] == message["timestamp"]
               for edge in origins)
    assert Counter((edge["properties"]["run_id"], edge["to"]) for edge in origins) == Counter(
        (runs[run["ref"]], target(trigger)) for run in write_plan["runs"] for trigger in run["trigger_nodes"]
    )


def test_eight_shared_write_plans_and_history(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    port = Neo4jGraphPort(driver, settings.database)
    path = Path(__file__).resolve().parents[3] / "docs" / "graph-exchange-fixtures.json"
    fixtures = json.loads(path.read_text(encoding="utf-8"))
    specifications = fixtures["fixtures"]
    inputs = fixtures["inputs"]
    state = port.load_state()
    assert state == fixtures["bootstrap"]["empty"]
    executed = set()

    def apply(sent, write_plan):
        nonlocal state
        validate_interpret_output(write_plan)
        saved = port.apply_write(sent, write_plan)
        after = assert_saved(port, sent, saved)
        assert_written_graph(state, after, saved, write_plan)
        state = after
        return saved

    def apply_fixture(name, sent, ids):
        executed.add(name)
        return apply(sent, remap(specifications[name], ids))

    initialized = apply_fixture("init_plan", inputs["initialization"], {})["result"]["rows"]
    assert len(initialized) == 7 and initialized[-1]["version"]["properties"]["status"] == "остановлен"
    reference = fixtures["bootstrap"]["before_appointment"]
    seed_message = reference["history"][0]
    seed_rows = seed_message["result"]["rows"]
    initial_plan = plan(*(create(
        row["node"]["id"], row["node"]["properties"]["name"],
        **{key: value for key, value in row["version"]["properties"].items()
           if key not in {"version_id", "version_no", "run_id", "timestamp", "deleted"}},
    ) for row in seed_rows), triggers=tuple({"temp": row["node"]["id"]} for row in seed_rows))
    ids = {}
    seed = apply(submission(seed_message["text"], seed_message["timestamp"]), initial_plan)
    assert_fixture_rows(seed_rows, seed["result"]["rows"], ids)

    history = {m["message_id"]: m["result"]["rows"] for m in fixtures["bootstrap"]["reopened"]["history"]}
    for fixture, input_name, reference_id in [
        ("appointment_plan", "appointment", "msg_42"), ("close_plan", "close", "msg_44"),
        ("resume_plan", "resume", "msg_45"), ("multi_chain_plan", "multi_action", "msg_46"),
        ("direct_plan", "direct_change", "msg_50"),
    ]:
        saved = apply_fixture(fixture, inputs[input_name], ids)
        expected = history[reference_id]
        if reference_id == "msg_46":
            assert ["edge" in row for row in expected] == [True, True, True, False]
            expected = [expected[i] for i in (0, 3, 1, 2)]
        assert_fixture_rows(expected, saved["result"]["rows"], ids)

    dated = apply_fixture("dated_plan", inputs["relative_date"], ids)["result"]["rows"]
    dated_reference = fixtures["semantic_cases"]["relative_date"]
    assert_fixture_rows([{"edge": dated_reference["stored_event"]}], [{"edge": dated[0]["edge"]}], ids)
    assert_fixture_rows([{"version": dated_reference["stored_version"]}], [{"version": dated[1]["version"]}], ids)

    # Ветка причинности стартует с отдельного ещё открытого периода.
    opening_op = {**specifications["appointment_plan"]["operations"][0], "run_ref": "main",
                  "from": {"temp": "a"}, "to": {"temp": "b"}}
    opening = apply(submission("Отдельный исходный период", inputs["appointment"]["client_timestamp"]),
                    plan(create("a", "А"), create("b", "Б"), opening_op))
    a, b, state_row = opening["result"]["rows"]
    branch_ids = {"a": a["node"]["id"], "b": b["node"]["id"], "state_1": state_row["edge"]["id"]}
    cause = fixtures["semantic_cases"]["state_close_cause"]["later"]["properties"]
    closed, effect = apply_fixture("closing_cause_plan", submission("Закрытие вызвало увольнение", cause["timestamp"]),
                                   branch_ids)["result"]["rows"]
    assert closed["edge"]["id"] == branch_ids["state_1"]
    properties = effect["edge"]["properties"]
    assert (properties["cause_kind"], properties["cause_id"], properties["run_id"]) == (
        cause["cause_kind"], closed["edge"]["id"], closed["edge"]["properties"]["end_run_id"],
    )
    assert executed == {name for name, value in specifications.items() if isinstance(value, dict) and value.get("kind") == "write"}


def test_n101_public_plan_matches_demo_with_generated_ids(fresh_neo4j):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    port = Neo4jGraphPort(driver, settings.database)
    example = load_input()
    reference = load_reference()
    saved = port.apply_write(example.submission, example.plan)
    snapshot = assert_saved(port, example.submission, saved)
    assert_written_graph({"graph": {"nodes": [], "relationships": []}, "history": []}, snapshot, saved, example.plan)
    ids = {reference.message["message_id"]: saved["message_id"]}
    assert_fixture_rows(reference.message["result"]["rows"], saved["result"]["rows"], ids)
    graph = snapshot["graph"]
    for link in reference.graph["relationships"]:
        if link["id"] in ids:
            continue
        signature = remap(link, ids)
        (match,) = [row for row in graph["relationships"] if (
            row["relationship_type"], row["from"], row["to"], row["properties"]["run_id"],
        ) == (signature["relationship_type"], signature["from"], signature["to"], signature["properties"]["run_id"])]
        ids[link["id"]] = match["id"]
    assert saved == remap(reference.message, ids)
    for key in ("nodes", "relationships"):
        assert sorted(graph[key], key=lambda item: item["id"]) == sorted(remap(reference.graph[key], ids), key=lambda item: item["id"])
    assert len(graph["nodes"]) == 17 and len(graph["relationships"]) == 22
    assert len(set(ids.values())) == len(ids) and all(UUID(value).version == 4 for value in ids.values())
    assert port.apply_write(example.submission, example.plan) == saved
    assert port.load_state() == snapshot
