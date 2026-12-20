import os
from pathlib import Path
import re

from neo4j.graph import Path as GraphPath
import pytest

from examples.neo4j_n101.input_data import load_input
from graph_neo4j import Neo4jGraphPort
from graph_neo4j.contract import validate_contract
from graph_neo4j.schema import initialize_schema


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
ROOT = Path(__file__).resolve().parents[3]


def test_n101_expected_graph_and_documented_queries(fresh_neo4j, run_demo_cli):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    result = run_demo_cli(settings)
    assert result.returncode == 0, result.stderr

    guide = (ROOT / "docs" / "neo4j-demo-n101.md").read_text(encoding="utf-8")
    parameter, *graph_queries, source_query = re.findall(r"```cypher\n(.*?)\n```", guide, re.DOTALL)
    request_id = load_input().submission["request_id"]
    assert parameter == f":param demoRequest => '{request_id}'"

    port = Neo4jGraphPort(driver, settings.database)
    before = port.load_state()
    for query, count in zip([*graph_queries, source_query], (22, 9, 9, 4, 5, 4), strict=True):
        read = port.execute_read({"kind": "read", "cypher": query, "params": {"demoRequest": request_id}})
        validate_contract("Rows", read)
        assert len(read["rows"]) == count
        assert all(next(iter(row.values()))["type"] == "path" for row in read["rows"])
    missing = port.execute_read({"kind": "read", "cypher": "MATCH ()-[r]->() RETURN r LIMIT 1", "params": {}})
    assert missing["code"] == "missing_endpoints"
    assert port.load_state() == before

    with driver.session(database=settings.database) as session:
        counts = {row["kind"]: row["total"] for row in session.run(
            "MATCH (n) RETURN head(labels(n)) AS kind, count(n) AS total"
        )}
        assert counts == {"Denotate": 7, "Version": 9, "Message": 1}
        counts = {row["kind"]: row["total"] for row in session.run(
            "MATCH ()-[r]->() RETURN type(r) AS kind, count(r) AS total"
        )}
        assert counts == {"HAS_VERSION": 9, "START_ACTION": 4, "EVENT": 4, "STATE": 5}
        types = session.run(
            "MATCH ()-[e:EVENT]->(), ()-[s:STATE]->() WHERE s.start_date IS NOT NULL "
            "RETURN DISTINCT valueType(e.timestamp) AS stamp, valueType(e.event_timestamp) AS event, "
            "valueType(s.start_date) AS start"
        ).single(strict=True)
        assert all(value == "LOCAL DATETIME NOT NULL" for value in types)
        assert session.run(
            "MATCH ()-[e:EVENT]->() WHERE properties(e)['cause_id'] IS NOT NULL RETURN count(e) AS total"
        ).single()["total"] == 0
        assert [row["value"] for row in session.run(
            "MATCH (:Denotate)-[:HAS_VERSION]->(v:Version) "
            "WHERE v.category = 'Measurement' RETURN v.value AS value ORDER BY value"
        )] == [95, 96]

        for query, count in zip(graph_queries, (22, 9, 9, 4, 5), strict=True):
            paths = list(session.run(query, demoRequest=request_id))
            assert len(paths) == count
            assert all(isinstance(row[0], GraphPath) for row in paths)
        sources = list(session.run(source_query, demoRequest=request_id))
        assert len(sources) == 4
        assert all(isinstance(row["source"], GraphPath) for row in sources)
        assert sum(row["effect"] is not None for row in sources) == 2
        assert all(row["cause"] is None for row in sources)
