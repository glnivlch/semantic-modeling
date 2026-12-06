from unittest.mock import Mock

import pytest

from graph_neo4j.config import Neo4jSettings
from graph_neo4j.connection import ServerVersionError, open_driver, verify_server


def test_opens_driver_with_configured_uri_and_authentication(monkeypatch):
    factory = Mock()
    monkeypatch.setattr("graph_neo4j.connection.GraphDatabase.driver", factory)
    settings = Neo4jSettings("bolt://127.0.0.1:12345", "user", "secret", "neo4j")

    assert open_driver(settings) is factory.return_value
    factory.assert_called_once_with(settings.uri, auth=(settings.user, settings.password))


@pytest.mark.parametrize("version, edition", [("5.26.33", "community"), ("5.26.34", "enterprise")])
def test_rejects_incompatible_servers(version, edition):
    session = Mock()
    session.run.return_value.single.return_value = {"version": version, "edition": edition}

    with pytest.raises(ServerVersionError, match="5.26.34 community"):
        verify_server(session)
