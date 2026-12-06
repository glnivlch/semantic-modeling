"""Создание драйвера Neo4j и проверка целевой сборки."""

from neo4j import Driver, GraphDatabase, Session

from .config import Neo4jSettings


EXPECTED_VERSION = "5.26.34"
EXPECTED_EDITION = "community"


class ServerVersionError(RuntimeError):
    """Сборка Neo4j отличается от закреплённой в спецификации."""


def open_driver(settings: Neo4jSettings) -> Driver:
    """Создать драйвер. Владелец закрывает его через with или close()."""
    return GraphDatabase.driver(settings.uri, auth=(settings.user, settings.password))


def verify_server(session: Session) -> None:
    """Проверить сборку через сессию выбранной базы."""
    server = session.run(
        "CALL dbms.components() YIELD versions, edition "
        "RETURN versions[0] AS version, edition"
    ).single(strict=True)
    version, edition = server["version"], server["edition"]
    if (version, edition) != (EXPECTED_VERSION, EXPECTED_EDITION):
        raise ServerVersionError(
            f"Ожидалась Neo4j {EXPECTED_VERSION} {EXPECTED_EDITION}, "
            f"получена {version} {edition}."
        )
