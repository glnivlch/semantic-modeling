import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from neo4j.exceptions import ClientError
import pytest

from graph_neo4j.schema import initialize_schema


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]
ROOT = Path(__file__).resolve().parents[3]
EXPECTED = {
    "message_request_id_unique": ("NODE", "Message", "request_id"),
    "message_msg_id_unique": ("NODE", "Message", "msg_id"),
    "message_no_unique": ("NODE", "Message", "message_no"),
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
    identifier = 42 if property_key == "message_no" else str(uuid4())

    with driver.session(database=settings.database) as session:
        session.run(query, id=identifier).consume()
        with pytest.raises(ClientError) as error:
            session.run(query, id=identifier).consume()

    assert error.value.code == "Neo.ClientError.Schema.ConstraintValidationFailed"
