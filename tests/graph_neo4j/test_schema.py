from unittest.mock import MagicMock

import pytest

from graph_neo4j.schema import SchemaError, initialize_schema


def test_detects_missing_constraint_even_if_ddl_does_not_raise():
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    session.run.return_value.single.return_value = {"version": "5.26.34", "edition": "community"}
    session.run.return_value.__iter__.return_value = iter([
        {"type": "UNIQUENESS", "entityType": "NODE", "labelsOrTypes": ["Unrelated"], "properties": ["id"]},
    ])

    with pytest.raises(SchemaError, match="message_request_id_unique"):
        initialize_schema(driver, "test-db")

    driver.session.assert_called_once_with(database="test-db")
    driver.session.return_value.__exit__.assert_called_once()
