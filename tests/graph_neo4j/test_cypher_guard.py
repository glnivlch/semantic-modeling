import json
from pathlib import Path
import re

import pytest

from graph_neo4j.cypher_guard import validate_read_query
from graph_neo4j.errors import InvalidReadPlan


ROOT = Path(__file__).resolve().parents[2]


def plan(cypher, **params):
    return {"kind": "read", "cypher": cypher, "params": params}


@pytest.mark.parametrize("name", ["read_plan", "read_repaired", "read_bad_syntax"])
def test_signed_off_read_fixtures(name):
    fixture = json.loads((ROOT / "docs" / "graph-exchange-fixtures.json").read_text(encoding="utf-8"))
    read = fixture["fixtures"][name]
    if name == "read_bad_syntax":
        with pytest.raises(InvalidReadPlan) as caught:
            validate_read_query(read)
        assert caught.value.code == "read_syntax"
    else:
        assert validate_read_query(read) == read


def test_documented_n101_queries():
    guide = (ROOT / "docs" / "neo4j-demo-n101.md").read_text(encoding="utf-8")
    console, *queries = re.findall(r"^```cypher\n(.*?)\n```", guide, re.DOTALL | re.MULTILINE)
    assert console.startswith(":param")
    assert len(queries) == 6
    for query in queries:
        read = plan(query, demoRequest="demo")
        assert validate_read_query(read) == read


@pytest.mark.parametrize("expression", [
    "coalesce(null, 1)", "count(*)", "collect(DISTINCT x)", "min(x)", "max(x)", "sum(x)", "avg(x)",
    "size([x])", "head([x])", "last([x])", "ToLoWeR('А')", "trim(' a ')", "toString(x)",
    "toInteger('7')", "date($day)", "localdatetime($instant)", "duration('P1D')",
    "labels(n)", "type(r)", "properties(n)['name']", "nodes(p)", "relationships(p)", "length(p)",
    "all(v IN [1, 2] WHERE v > 0)", "any(v IN [1] WHERE v = 1)", "none(v IN [] WHERE v < 1)",
    "single(v IN [1] WHERE v = 1)",
])
def test_contract_function_is_allowed(expression):
    assert validate_read_query(plan(
        f"MATCH p=(n)-[r]->() UNWIND [1] AS x RETURN {expression}",
        day="2026-03-01", instant="2026-03-01T10:00:00",
    ))


@pytest.mark.parametrize("cypher", [
    "return \"строка; $name\" AS `имя столбца`; // comment",
    "RETURN 'a\\'b' AS `escaped``name`, 2 AS other /* кириллица */",
    "RETURN $`имя``параметра`",
    "MATCH (n) WHERE EXISTS { MATCH (n)-->(m) WHERE EXISTS { MATCH (m)-->() } } RETURN n",
    "RETURN CASE 1 WHEN 2 THEN [3] ELSE [4, 5][0..1] END AS value",
    "RETURN $x IS NOT :: LOCAL DATETIME OR $x IS :: LIST<INTEGER NOT NULL>",
    "RETURN $x IS :: NULL, $x IS :: LIST<ANY>",
    "RETURN {value: CASE WHEN $x IS :: INTEGER THEN [$x] ELSE [] END}",
    "UnWiNd $entries AS entry WITH DISTINCT entry ORDER BY entry DESC SKIP $skip LIMIT $limit RETURN entry",
    "RETURN 1e1 / 2.0 + -1 AS value /* multiline\n comment */",
    "MATCH p = ()-[:STATE*0..8]->() RETURN p",
    "MATCH p = ()-[:STATE*..8]->() RETURN p",
    "MATCH p = ()-[:STATE]->{1,8}() RETURN p",
    "MATCH p = () (()-[:STATE]->()){1,4} () RETURN p",
    "MATCH p = ()-[:STATE*3]->()-[:STATE*5]->() RETURN p",
])
def test_allowed_queries(cypher):
    read = plan(cypher, x=None, entries=[1], skip=0, limit=1, **{"имя`параметра": "значение"})
    assert validate_read_query(read) == read


@pytest.mark.parametrize("cypher,code", [
    ("CREATE (n)", "read_not_allowed"),
    ("MATCH (n) SET n.value = 1 RETURN n", "read_not_allowed"),
    ("CALL db.labels()", "read_not_allowed"),
    ("SHOW DATABASES", "read_not_allowed"),
    ("LOAD CSV FROM $file AS row RETURN row", "read_not_allowed"),
    ("RETURN 1 UNION RETURN 2", "read_not_allowed"),
    ("RETURN 1; RETURN 2", "read_not_allowed"),
    ("RETURN 1;;", "read_not_allowed"),
    ("RETURN CASE WHEN true THEN 1 ELSE lower('a') END", "read_not_allowed"),
    ("RETURN ns.count(1)", "read_not_allowed"),
    ("MATCH (n) WHERE EXISTS { MATCH (n) WITH n DELETE n } RETURN n", "read_not_allowed"),
    ("MATCH p=()-[*]->() RETURN p", "read_not_allowed"),
    ("MATCH p=()-[*1..]->() RETURN p", "read_not_allowed"),
    ("MATCH p=()-[*1..9]->() RETURN p", "read_limit_exceeded"),
    ("MATCH p=()-[*2..8]->()-->() RETURN p", "read_limit_exceeded"),
    ("MATCH p=() (()-[:STATE]->()-[:STATE]->()){1,5} () RETURN p", "read_limit_exceeded"),
    ("MATCH p=()-[*8..7]->() RETURN p", "read_semantics"),
    ("MATCH (n) WHERE EXISTS { MATCH (n)-[*1..9]->() } RETURN n", "read_limit_exceeded"),
    ("MATCH (n) WHERE EXISTS { MATCH (n {name: $missing}) } RETURN n", "read_invalid_params"),
    ("RETURN 1 LIMIT $limit", "read_invalid_params"),
    ("RETURN '\\u0061'", "read_not_allowed"),
    ("RETURN 1 // comment\u2028", "read_not_allowed"),
    ("RETURN 1 ſKIP 0", "read_syntax"),
    ("RETURN $limit IS :: INVALID", "read_not_allowed"),
    ("RETURN $limit IS :: LOCAL INVALID", "read_not_allowed"),
    ("RETURN 'unterminated", "read_syntax"),
    ("RETURN `unclosed", "read_syntax"),
    ("RETURN 1 /* unterminated", "read_syntax"),
    ("RETURN 1 /* outer /* nested */ */", "read_syntax"),
    ("RETURN", "read_syntax"),
    ("/* comment */", "read_syntax"),
])
def test_rejects_invalid_and_unsupported_queries(cypher, code):
    with pytest.raises(InvalidReadPlan) as caught:
        validate_read_query(plan(cypher, limit=True))
    assert caught.value.code == code


def test_deep_input_is_checked_without_recursive_tree_walk():
    inner = "coalesce(" * 650 + "$present" + ",0)" * 650
    assert validate_read_query(plan("RETURN " + inner, present=None))
    with pytest.raises(InvalidReadPlan) as caught:
        validate_read_query(plan("RETURN " + inner))
    assert caught.value.code == "read_invalid_params"


def test_missing_parameter_diagnostic_identifies_position_without_echoing_name():
    with pytest.raises(InvalidReadPlan) as caught:
        validate_read_query(plan("RETURN\n  $private_name"))
    assert caught.value.code == "read_invalid_params"
    assert "строка 2, столбец 3" in str(caught.value)
    assert "private_name" not in str(caught.value)
