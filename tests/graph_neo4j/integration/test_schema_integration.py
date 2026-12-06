import os
from pathlib import Path
from secrets import token_urlsafe
import subprocess
import sys
from time import monotonic, sleep
from uuid import uuid4

from neo4j.exceptions import ClientError, ServiceUnavailable
import pytest

from graph_neo4j.config import Neo4jSettings
from graph_neo4j.connection import open_driver
from graph_neo4j.schema import initialize_schema


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
ROOT = Path(__file__).resolve().parents[3]
EXPECTED = {
    "message_request_id_unique": ("NODE", "Message", "request_id"),
    "message_msg_id_unique": ("NODE", "Message", "msg_id"),
    "denotate_id_unique": ("NODE", "Denotate", "id"),
    "version_id_unique": ("NODE", "Version", "version_id"),
    "event_id_unique": ("RELATIONSHIP", "EVENT", "event_id"),
    "state_id_unique": ("RELATIONSHIP", "STATE", "state_id"),
    "has_version_id_unique": ("RELATIONSHIP", "HAS_VERSION", "version_ref_id"),
    "start_action_id_unique": ("RELATIONSHIP", "START_ACTION", "start_action_id"),
}
RELATIONSHIP_ENDPOINTS = {
    "EVENT": ("Denotate", "Denotate"),
    "STATE": ("Denotate", "Denotate"),
    "HAS_VERSION": ("Denotate", "Version"),
    "START_ACTION": ("Message", "Denotate"),
}


def docker(*args, **kwargs):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True, timeout=60, **kwargs).stdout


@pytest.fixture(scope="module")
def isolated_neo4j():
    name = f"semantic-modeling-schema-test-{uuid4().hex[:12]}"
    password = token_urlsafe(24)
    container_id = docker(
        "run", "--detach", "--rm", "--name", name,
        "--tmpfs", "/data", "--tmpfs", "/logs",
        "--publish", "127.0.0.1::7687", "--env", "NEO4J_AUTH",
        "neo4j:5.26.34-community-ubi10",
        env={**os.environ, "NEO4J_AUTH": f"neo4j/{password}"},
    ).strip()
    try:
        address = docker("port", container_id, "7687/tcp").strip()
        assert address.startswith("127.0.0.1:")
        settings = Neo4jSettings(f"bolt://{address}", "neo4j", password, "neo4j")
        with open_driver(settings) as driver:
            deadline = monotonic() + 60
            while True:
                try:
                    driver.verify_connectivity()
                    break
                except ServiceUnavailable:
                    if monotonic() >= deadline:
                        raise
                    sleep(1)
            yield settings, driver
    finally:
        docker("stop", container_id)


def test_cli_initialization_is_repeatable_and_keeps_data(isolated_neo4j):
    settings, driver = isolated_neo4j
    sentinel = str(uuid4())
    with driver.session(database=settings.database) as session:
        session.run("CREATE (:Denotate {id: $id, name: 'Sentinel'})", id=sentinel).consume()

    env = {
        **os.environ,
        "NEO4J_URI": settings.uri,
        "NEO4J_USER": settings.user,
        "NEO4J_PASSWORD": settings.password,
        "NEO4J_DATABASE": settings.database,
    }
    for _ in range(2):
        result = subprocess.run(
            [sys.executable, "-B", str(ROOT / "scripts" / "init_neo4j.py")],
            cwd=ROOT, env=env, capture_output=True, timeout=60,
        )
        assert result.returncode == 0, result.stderr.decode(errors="replace")

    with driver.session(database=settings.database) as session:
        constraints = {
            row["name"]: (row["entityType"], row["labelsOrTypes"][0], row["properties"][0])
            for row in session.run(
                "SHOW CONSTRAINTS YIELD name, type, entityType, labelsOrTypes, properties, ownedIndex "
                "RETURN * ORDER BY name"
            )
        }
        assert constraints == EXPECTED
        indexes = {
            row["owningConstraint"]: (row["entityType"], row["labelsOrTypes"][0], row["properties"][0])
            for row in session.run(
                "SHOW INDEXES YIELD name, type, state, owningConstraint, entityType, labelsOrTypes, properties "
                "WHERE owningConstraint IS NOT NULL AND type = 'RANGE' AND state = 'ONLINE' "
                "RETURN * ORDER BY name"
            )
        }
        assert indexes == EXPECTED
        value = session.run("MATCH (n:Denotate {id: $id}) RETURN n.name AS name", id=sentinel).single(strict=True)
        assert value["name"] == "Sentinel"


@pytest.fixture(scope="module")
def initialized_neo4j(isolated_neo4j):
    settings, driver = isolated_neo4j
    initialize_schema(driver, settings.database)
    return settings, driver


@pytest.mark.parametrize("entity_type, label, property_key", EXPECTED.values(), ids=EXPECTED.keys())
def test_duplicate_ids_are_rejected(initialized_neo4j, entity_type, label, property_key):
    settings, driver = initialized_neo4j
    if entity_type == "NODE":
        pattern = f"(:{label} {{{property_key}: $id}})"
    else:
        source, target = RELATIONSHIP_ENDPOINTS[label]
        pattern = f"(:{source})-[:{label} {{{property_key}: $id}}]->(:{target})"
    query = f"CREATE {pattern}"
    identifier = str(uuid4())

    with driver.session(database=settings.database) as session:
        session.run(query, id=identifier).consume()
        with pytest.raises(ClientError) as error:
            session.run(query, id=identifier).consume()

    assert error.value.code == "Neo.ClientError.Schema.ConstraintValidationFailed"
