from unittest.mock import Mock
from uuid import uuid4

from neo4j.exceptions import ServiceUnavailable
import pytest

from graph_neo4j import Neo4jGraphPort


VALID_SUBMISSION = {
    "request_id": str(uuid4()), "text": "Новый каталог", "client_timestamp": "2026-11-15T11:20:00",
}


@pytest.mark.parametrize("changes", [
    {"request_id": "invalid"}, {"text": "\t "}, {"text": "я" * 8193},
    {"client_timestamp": "2026-02-29T11:20:00"}, {"extra": True},
])
def test_apply_write_rejects_bad_submission_before_accessing_neo4j(changes):
    driver = Mock()
    port = Neo4jGraphPort(driver, "neo4j")
    assert port.apply_write({**VALID_SUBMISSION, **changes}, {"kind": "read"})["code"] == "invalid_input"
    driver.session.assert_not_called()


def test_apply_write_returns_storage_unavailable_when_session_cannot_open():
    driver = Mock()
    driver.session.side_effect = ServiceUnavailable("connection refused")
    port = Neo4jGraphPort(driver, "neo4j")
    assert port.apply_write(VALID_SUBMISSION, {"kind": "read"})["code"] == "storage_unavailable"
    driver.session.assert_called_once_with(database="neo4j")
