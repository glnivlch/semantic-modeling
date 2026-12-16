from datetime import datetime
from unittest.mock import MagicMock, Mock
from uuid import uuid4

from neo4j.exceptions import ConstraintError, IncompleteCommit, Neo4jError, ServiceUnavailable, TransactionError
import pytest

from graph_neo4j import Neo4jGraphPort, message_write
from graph_neo4j.messages import decode_message, decode_result, encode_result
from graph_neo4j.write_ids import MAX_ID_ATTEMPTS, WriteIds


@pytest.fixture
def submission():
    return {"request_id": str(uuid4()), "text": "Вопрос", "client_timestamp": "2026-11-15T11:31:00"}


def test_result_roundtrip_preserves_rows_and_keys():
    rows = [{"z": [{"value": 0}, None, False], "a": "А"}, {"count": 0}]
    restored = decode_result(encode_result(rows))
    assert restored == {"rows": rows}
    assert list(restored["rows"][0]) == ["z", "a"]


@pytest.mark.parametrize("value", [2**53, float(2**53), float("inf"), {2: "key"}, (1, 2), {"type": "node"}])
def test_non_contract_values_cannot_be_encoded(value):
    with pytest.raises(ValueError):
        encode_result([{"value": value}])


@pytest.mark.parametrize("result_json", [
    '{"rows": [1]}', '{"rows": [{"value": NaN}]}', '{"x": []}',
    '{"rows": [], "rows": []}', '{"rows": [{"nested": {"a": 1, "a": 2}}]}',
])
def test_invalid_saved_result_cannot_be_restored(result_json):
    with pytest.raises(ValueError):
        decode_result(result_json)


def test_decode_action_does_not_require_question_fields(submission):
    stored = {
        "msg_id": str(uuid4()), "request_id": submission["request_id"], "message_no": 3,
        "timestamp": datetime.fromisoformat(submission["client_timestamp"]), "text": submission["text"],
        "kind": "action", "status": "ok", "result_json": '{"rows": []}',
    }
    message = decode_message(stored)
    assert message["message_id"] == stored["msg_id"]
    assert message["timestamp"] == submission["client_timestamp"]
    assert "response_text" not in message


def test_lookup_distinguishes_missing_unavailable_and_invalid_storage(submission):
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    port_instance = Neo4jGraphPort(driver, "neo4j")
    assert port_instance.find_message(submission["request_id"]) is None
    session.run.return_value = [{"message": {"timestamp": "invalid"}}]
    assert port_instance.find_message(submission["request_id"])["code"] == "storage_unavailable"
    session.run.side_effect = ServiceUnavailable("private server details")
    failure = port_instance.find_message(submission["request_id"])
    assert failure["code"] == "storage_unavailable"
    assert "private server details" not in failure["message"]


@pytest.mark.parametrize(
    "error,code",
    [
        (IncompleteCommit("lost confirmation"), "commit_unknown"),
        (OSError("connection interrupted"), "commit_unknown"),
        (Neo4jError("rollback"), "storage_unavailable"),
        (TransactionError(None, "transaction already failed"), "storage_unavailable"),
    ],
)
def test_commit_error_is_classified_without_retry(monkeypatch, submission, error, code):
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    transaction = session.begin_transaction.return_value
    transaction.commit.side_effect = error
    monkeypatch.setattr(message_write, "verify_schema", lambda *_: None)
    monkeypatch.setattr(message_write, "read_message", lambda *_: None)
    monkeypatch.setattr(message_write, "next_message_no", lambda *_: 1)
    monkeypatch.setattr(message_write, "insert_message", lambda *_, **__: {"unexpected": "success"})

    failure = Neo4jGraphPort(driver, "neo4j").save_question(submission, "Ответ", [])

    assert failure["code"] == code
    transaction.commit.assert_called_once()
    transaction.close.assert_called_once()
    session.begin_transaction.assert_called_once()
    if code == "storage_unavailable":
        assert "Транзакция отменена" in failure["message"]


def test_rejects_bad_timestamp_before_opening_session(submission):
    driver = MagicMock()
    submission["client_timestamp"] += "+05:00"
    assert Neo4jGraphPort(driver, "neo4j").save_question(submission, "Ответ", [])["code"] == "invalid_input"
    driver.session.assert_not_called()


def test_outdated_schema_blocks_write_before_transaction(submission):
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    failure = Neo4jGraphPort(driver, "neo4j").save_question(submission, "Ответ", [])
    assert failure["code"] == "storage_unavailable"
    assert "Схема" in failure["message"]
    session.begin_transaction.assert_not_called()


def test_uuid_candidates_are_bounded(submission):
    transaction = MagicMock()
    transaction.run.return_value.single.return_value = {"used": True}
    generate = Mock(return_value=uuid4())
    with pytest.raises(ValueError, match="unique application ID"):
        WriteIds(transaction, generate=generate).object_id(exclude=submission["request_id"])

    assert generate.call_count == transaction.run.call_count == MAX_ID_ATTEMPTS


def test_write_attempts_are_bounded_even_when_numbers_keep_colliding(monkeypatch, submission):
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    transaction = session.begin_transaction.return_value
    read = Mock(return_value=None)
    insert = Mock(side_effect=ConstraintError("number collision"))
    monkeypatch.setattr(message_write, "verify_schema", Mock())
    monkeypatch.setattr(message_write, "read_message", read)
    monkeypatch.setattr(message_write, "next_message_no", Mock(side_effect=range(1, message_write.MAX_NUMBER_ATTEMPTS + 1)))
    monkeypatch.setattr(message_write, "insert_message", insert)

    failure = Neo4jGraphPort(driver, "neo4j").save_question(submission, "Ответ", [])

    assert failure["code"] == "storage_unavailable"
    assert insert.call_count == transaction.close.call_count == message_write.MAX_NUMBER_ATTEMPTS
    read.assert_called_with(session, submission["request_id"])
    transaction.commit.assert_not_called()


@pytest.mark.parametrize("commit_error", [None, IncompleteCommit("lost confirmation")])
def test_session_close_failure_does_not_replace_commit_outcome(monkeypatch, submission, commit_error):
    driver = MagicMock()
    context = driver.session.return_value
    transaction = context.__enter__.return_value.begin_transaction.return_value
    transaction.commit.side_effect = commit_error
    context.__exit__.side_effect = ServiceUnavailable("connection closed")
    saved = {"message_id": str(uuid4())}
    monkeypatch.setattr(message_write, "verify_schema", Mock())
    monkeypatch.setattr(message_write, "read_message", Mock(return_value=None))
    monkeypatch.setattr(message_write, "next_message_no", Mock(return_value=1))
    monkeypatch.setattr(message_write, "insert_message", Mock(return_value=saved))

    result = Neo4jGraphPort(driver, "neo4j").save_question(submission, "Ответ", [])

    if commit_error is None:
        assert result == saved
    else:
        assert result["code"] == "commit_unknown"
