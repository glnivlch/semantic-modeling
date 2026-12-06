"""Инициализация ограничений графового хранилища Neo4j."""

from dataclasses import dataclass

from neo4j import Driver, Session

from .connection import verify_server


class SchemaError(RuntimeError):
    """Фактические ограничения не соответствуют ожидаемой схеме."""


@dataclass(frozen=True)
class UniqueConstraint:
    name: str
    label: str
    property_key: str
    relationship: bool = False

    @property
    def statement(self) -> str:
        pattern = f"()-[item:{self.label}]-()" if self.relationship else f"(item:{self.label})"
        return (
            f"CYPHER 5 CREATE CONSTRAINT {self.name} IF NOT EXISTS "
            f"FOR {pattern} REQUIRE item.{self.property_key} IS UNIQUE"
        )

    @property
    def signature(self) -> tuple[str, str, tuple[str, ...], tuple[str, ...]]:
        constraint_type = "RELATIONSHIP_UNIQUENESS" if self.relationship else "UNIQUENESS"
        entity_type = "RELATIONSHIP" if self.relationship else "NODE"
        return constraint_type, entity_type, (self.label,), (self.property_key,)


UNIQUE_CONSTRAINTS = (
    UniqueConstraint("message_request_id_unique", "Message", "request_id"),
    UniqueConstraint("message_msg_id_unique", "Message", "msg_id"),
    UniqueConstraint("message_no_unique", "Message", "message_no"),
    UniqueConstraint("denotate_id_unique", "Denotate", "id"),
    UniqueConstraint("version_id_unique", "Version", "version_id"),
    UniqueConstraint("event_id_unique", "EVENT", "event_id", relationship=True),
    UniqueConstraint("state_id_unique", "STATE", "state_id", relationship=True),
    UniqueConstraint("has_version_id_unique", "HAS_VERSION", "version_ref_id", relationship=True),
    UniqueConstraint("start_action_id_unique", "START_ACTION", "start_action_id", relationship=True),
)


def initialize_schema(driver: Driver, database: str) -> None:
    """Установить ограничения и проверить их фактические определения."""
    with driver.session(database=database) as session:
        verify_server(session)
        for constraint in UNIQUE_CONSTRAINTS:
            session.run(constraint.statement).consume()
        verify_schema(session)


def verify_schema(session: Session) -> None:
    """Проверить существующие ограничения без изменения схемы."""
    records = session.run(
        "CYPHER 5 SHOW CONSTRAINTS YIELD type, entityType, labelsOrTypes, properties"
    )
    actual = {
        (row["type"], row["entityType"], tuple(row["labelsOrTypes"]), tuple(row["properties"]))
        for row in records
    }

    missing = [constraint.name for constraint in UNIQUE_CONSTRAINTS if constraint.signature not in actual]
    if missing:
        raise SchemaError(f"В Neo4j отсутствуют ожидаемые ограничения: {', '.join(missing)}.")
