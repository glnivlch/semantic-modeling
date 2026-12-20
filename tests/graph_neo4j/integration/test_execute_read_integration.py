import json
import os
from pathlib import Path

import pytest

from graph_neo4j import Neo4jGraphPort
from graph_neo4j.contract import validate_contract


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
ROOT = Path(__file__).resolve().parents[3]


def plan(cypher, **params):
    return {"kind": "read", "cypher": cypher, "params": params}


def test_read_contract_fixtures_and_limits_on_neo4j(isolated_neo4j):
    settings, driver = isolated_neo4j
    port = Neo4jGraphPort(driver, settings.database)
    before = port.load_state()
    fixture = json.loads((ROOT / "docs" / "graph-exchange-fixtures.json").read_text(encoding="utf-8"))
    for name in ("read_plan", "read_repaired"):
        assert port.execute_read(fixture["fixtures"][name]) == {"rows": []}
    assert port.execute_read(fixture["fixtures"]["read_bad_syntax"])["code"] == "read_syntax"

    assert port.execute_read(plan("UNWIND $values AS value RETURN value ORDER BY value LIMIT $n",
                                  values=list(range(201)), n=200))["rows"][-1] == {"value": 199}
    assert port.execute_read(plan("UNWIND $values AS value RETURN value",
                                  values=list(range(201))))["code"] == "read_limit_exceeded"
    assert port.execute_read(plan("RETURN $text AS output", text="я" * (512 * 1024)))["code"] == "read_limit_exceeded"
    assert port.execute_read(plan("RETURN unknown_variable"))["code"] == "read_semantics"
    assert port.load_state() == before


@pytest.mark.parametrize("query,params,expected", [
    ("RETURN $`имя``параметра` AS `колонка``1`; // comment", {"имя`параметра": "🧭"}, {"колонка`1": "🧭"}),
    ("RETURN CASE WHEN $date IS :: STRING THEN date($date) END AS value",
     {"date": "2026-03-01"}, {"value": "2026-03-01"}),
    ("RETURN {values: [date('2026-03-01'), duration('P1D')]} AS value", {},
     {"value": {"values": ["2026-03-01", "P1D"]}}),
    ("RETURN all(x IN [1, 2] WHERE x > 0) AS ok, 'a\\'b' AS value", {}, {"ok": True, "value": "a'b"}),
    ("RETURN 'строка; $ignored' AS value /* многострочный\n комментарий */", {}, {"value": "строка; $ignored"}),
    ("RETURN EXISTS { MATCH (:Denotate)-->() } AS value", {}, {"value": False}),
    ("RETURN $x IS :: NULL AS empty, $ys IS :: LIST<ANY> AS items", {"x": None, "ys": [1]},
     {"empty": True, "items": True}),
])
def test_local_grammar_agrees_with_neo4j_for_supported_syntax(isolated_neo4j, query, params, expected):
    settings, driver = isolated_neo4j
    port = Neo4jGraphPort(driver, settings.database)
    assert port.execute_read(plan(query, **params)) == {"rows": [expected]}


@pytest.mark.parametrize("pattern", [
    "() -[:STATE*1..8]-> ()", "()-[:STATE]->{1,8}()", "() (()-[:STATE]->()){1,4} ()",
])
def test_allowed_bounded_paths_on_neo4j(isolated_neo4j, pattern):
    settings, driver = isolated_neo4j
    port = Neo4jGraphPort(driver, settings.database)
    result = port.execute_read(plan(f"MATCH p = {pattern} RETURN p"))
    validate_contract("Rows", result)
    assert result == {"rows": []}


@pytest.mark.parametrize("query,hint", [
    ("RETURN head()", "число аргументов"),
    ("RETURN 1 AS private_alias, 2 AS private_alias", "имена столбцов"),
    ("RETURN 1 ORDER BY sum(2)", "агрегаты"),
    ("RETURN 1 + true", "типы операндов"),
    ("RETURN private_name", "где объявлена переменная"),
])
def test_semantic_errors_reuse_safe_server_diagnostics(isolated_neo4j, query, hint):
    settings, driver = isolated_neo4j
    port = Neo4jGraphPort(driver, settings.database)
    result = port.execute_read(plan(query))
    assert result["code"] == "read_semantics"
    assert hint in result["message"]
    assert "Строка 1, столбец" in result["message"]
    assert "private" not in result["message"]
    validate_contract("PortError", result)
