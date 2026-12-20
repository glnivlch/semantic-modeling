from datetime import date, datetime
import json
from unittest.mock import MagicMock

from neo4j import READ_ACCESS, Record
from neo4j.exceptions import BrokenRecordError, Neo4jError, ServiceUnavailable
from neo4j.graph import Graph, Node, Path
from neo4j.spatial import CartesianPoint
from neo4j.time import Date, DateTime, Duration, Time
import pytest

from graph_neo4j import Neo4jGraphPort
from graph_neo4j.contract import validate_contract


class ServerError(Neo4jError):
    def __init__(self, code):
        super().__init__("secret")
        self.server_code = code

    @property
    def code(self):
        return self.server_code


@pytest.fixture
def port():
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    transaction = session.begin_transaction.return_value.__enter__.return_value
    return Neo4jGraphPort(driver, "neo4j"), driver, session, transaction


def plan(cypher="RETURN $value", **params):
    return {"kind": "read", "cypher": cypher, "params": params}


@pytest.fixture
def graph_values():
    graph = Graph()
    first = Node(graph, "n1", 1, ["Denotate"], {"id": "a", "name": "А"})
    second = Node(graph, "n2", 2, ["Denotate"], {"id": "b", "name": "Б"})
    relation_type = graph.relationship_type("STATE")
    edge = relation_type(graph, "r1", 1, {
        "state_id": "state", "label": "перемещение", "timestamp": DateTime(2026, 3, 1, 10),
        "run_id": "run", "start_date": Date(2026, 3, 1),
    })
    edge._start_node = first
    edge._end_node = second
    return first, second, edge, Path(second, edge)


def test_checks_before_opening_a_session(port):
    graph_port, driver, *_ = port
    assert graph_port.execute_read(plan("MATCH (n) SET n.value = 1 RETURN n"))["code"] == "read_not_allowed"
    assert graph_port.execute_read(plan())["code"] == "read_invalid_params"
    driver.session.assert_not_called()


def test_explicit_read_transaction_and_original_query(port):
    graph_port, driver, session, tx = port
    tx.run.return_value = iter([Record([("output", "данные")])])
    read = plan("RETURN $value AS output; // comment", value="данные", parameters="ordinary key")
    assert graph_port.execute_read(read) == {"rows": [{"output": "данные"}]}
    driver.session.assert_called_once_with(
        database="neo4j", default_access_mode=READ_ACCESS, fetch_size=16, connection_acquisition_timeout=5,
    )
    session.begin_transaction.assert_called_once_with(timeout=5)
    tx.run.assert_called_once_with(read["cypher"], read["params"])
    tx.commit.assert_not_called()
    session.begin_transaction.return_value.__exit__.assert_called_once()
    driver.session.return_value.__exit__.assert_called_once()


def test_serializes_driver_values_in_order(port, graph_values):
    first, second, edge, reverse_path = graph_values
    graph_port, _, _, tx = port
    tx.run.return_value = iter([
        Record([
            ("answers", {"z": [edge, None, False, 2**53 - 1, 0.125], "a": reverse_path}),
            ("time", [Date(2026, 3, 1), Time(10, 0), datetime(2026, 3, 1, 10), date(2026, 3, 1), Duration(days=1)]),
        ]),
        Record([("answers", [edge, second, first]), ("time", [])]),
    ])
    result = graph_port.execute_read(plan("RETURN 1"))
    validate_contract("Rows", result)
    head, tail = result["rows"]
    assert list(head) == ["answers", "time"]
    assert list(head["answers"]) == ["z", "a"]
    assert [node["id"] for node in head["answers"]["a"]["nodes"]] == ["b", "a"]
    wrapped = head["answers"]["z"][0]
    assert (wrapped["from"], wrapped["to"], wrapped["id"]) == ("a", "b", "state")
    assert head["answers"]["a"]["relationships"] == [wrapped]
    assert tail["answers"][0] == wrapped
    assert head["time"] == ["2026-03-01", "10:00:00.000000000", "2026-03-01T10:00:00", "2026-03-01", "P1D"]


def test_endpoint_from_another_row_does_not_count(port, graph_values):
    first, second, edge, _ = graph_values
    graph_port, _, _, tx = port
    tx.run.return_value = iter([Record([("other", second)]), Record([("values", [first, edge])])])
    assert graph_port.execute_read(plan("RETURN 1"))["code"] == "missing_endpoints"


@pytest.mark.parametrize("value", [
    float("nan"), float("inf"), 2**53, float(2**53), b"bytes", CartesianPoint((1, 2)),
    {"type": "path", "nodes": []}, {"nested": [{"type": "node"}]}, {1: "not a string"},
])
def test_unsupported_results_are_not_partially_returned(port, value):
    graph_port, _, _, tx = port
    tx.run.return_value = iter([Record([("x", 1)]), Record([("x", value)])])
    result = graph_port.execute_read(plan("RETURN 1"))
    validate_contract("PortError", result)
    assert result["code"] == "unsupported_result_type"


@pytest.mark.parametrize("count", [0, 199, 200, 201, 202])
def test_row_limit_stops_iteration(port, count):
    graph_port, _, _, tx = port
    evaluated = []

    def records():
        for number in range(count):
            evaluated.append(number)
            yield Record([("number", number)])

    tx.run.return_value = records()
    result = graph_port.execute_read(plan("RETURN 1"))
    assert len(evaluated) == min(count, 201)
    if count <= 200:
        assert result == {"rows": [{"number": number} for number in range(count)]}
    else:
        assert result["code"] == "read_limit_exceeded"
        assert "rows" not in result


@pytest.mark.parametrize("size", [1024**2 - 1, 1024**2, 1024**2 + 1])
def test_json_size_includes_envelope_keys_escapes_and_utf8(port, size):
    graph_port, _, _, tx = port
    initial = {"rows": [{"s": "я\na"}, {"s": ""}]}
    overhead = len(json.dumps(initial, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    value = "a" * (size - overhead)
    tx.run.return_value = iter([Record([("s", "я\na")]), Record([("s", value)])])
    result = graph_port.execute_read(plan("RETURN 1"))
    if size > 1024**2:
        assert result["code"] == "read_limit_exceeded"
    else:
        assert result["rows"][1]["s"] == value


@pytest.mark.parametrize("server_code,code", [
    (None, "storage_unavailable"),
    ("Neo.ClientError.Statement.SyntaxError", "read_syntax"),
    ("Neo.ClientError.Statement.SemanticError", "read_semantics"),
    ("Neo.ClientError.Statement.ParameterMissing", "read_invalid_params"),
    ("Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration", "read_limit_exceeded"),
])
def test_neo4j_errors_are_safe_and_not_retried(port, server_code, code):
    graph_port, _, _, tx = port
    tx.run.side_effect = ServerError(server_code) if server_code else ServiceUnavailable("secret")
    result = graph_port.execute_read(plan("RETURN 1"))
    assert result["code"] == code
    assert "secret" not in result["message"]
    tx.run.assert_called_once()


def test_expired_deadline_drops_partial_results(port, monkeypatch):
    graph_port, _, _, tx = port
    clock = iter([0, 0, 1, 5])
    monkeypatch.setattr("graph_neo4j.read.monotonic", lambda: next(clock))
    tx.run.return_value = iter([Record([("x", 1)]), Record([("x", 2)])])
    result = graph_port.execute_read(plan("RETURN 1"))
    assert result["code"] == "read_limit_exceeded"
    assert "rows" not in result


def test_broken_record_is_a_result_error_and_resources_close(port):
    graph_port, driver, session, tx = port
    broken = MagicMock()
    broken.items.side_effect = BrokenRecordError("private value")
    tx.run.return_value = iter([Record([("x", 1)]), broken])
    result = graph_port.execute_read(plan("RETURN 1"))
    assert result["code"] == "unsupported_result_type"
    assert "private value" not in result["message"]
    assert "rows" not in result
    session.begin_transaction.return_value.__exit__.assert_called_once()
    driver.session.return_value.__exit__.assert_called_once()


@pytest.mark.parametrize("count,code", [(200, "storage_unavailable"), (201, "read_limit_exceeded")])
def test_rollback_failure_preserves_a_known_rejection(port, count, code):
    graph_port, driver, session, tx = port
    tx.run.return_value = (Record([("x", 1)]) for _ in range(count))
    session.begin_transaction.return_value.__exit__.side_effect = ServiceUnavailable("private endpoint")
    result = graph_port.execute_read(plan("RETURN 1"))
    assert result["code"] == code
    assert "private endpoint" not in result["message"]
    assert "rows" not in result
    tx.run.assert_called_once()
    driver.session.return_value.__exit__.assert_called_once()
