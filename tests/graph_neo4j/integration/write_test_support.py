"""Тестовые служебные связи и синхронизация транзакций записи."""

from time import monotonic, sleep

from neo4j import READ_ACCESS
import pytest


WAIT = 20


def with_test_sources(plan, execute_operation):
    """Связать все триггеры с сообщением после выполнения предметных операций."""
    remaining = len(plan["operations"])

    def execute(queries, context, operation):
        nonlocal remaining
        row = execute_operation(queries, context, operation)
        remaining -= 1
        if remaining == 0:
            for run in plan["runs"]:
                for trigger in run["trigger_nodes"]:
                    queries.run(
                        "MATCH (m:Message {msg_id: $message}), (d:Denotate {id: $target}) "
                        "CREATE (m)-[:START_ACTION {start_action_id: $id, run_id: $run, timestamp: m.timestamp}]->(d)",
                        message=context.message["message_id"], target=context.resolve_node(trigger),
                        id=context.ids.object_id(), run=context.run_ids[run["ref"]],
                    ).consume()
        return row

    return execute


def assert_message_insert_blocked(driver, database, request_id):
    """Дождаться серверной блокировки вставки сообщения."""
    deadline = monotonic() + WAIT
    with driver.session(database=database, default_access_mode=READ_ACCESS) as session:
        while monotonic() < deadline:
            records = session.run(
                "SHOW TRANSACTIONS YIELD currentQuery, parameters, status "
                "WHERE currentQuery STARTS WITH 'CREATE (m:Message)' "
                "AND parameters.properties.request_id = $id RETURN status",
                id=request_id,
            )
            if any(record["status"].lower().startswith("blocked") for record in records):
                return
            sleep(0.02)
    pytest.fail("Second Message insert did not wait for a server lock")
