from datetime import timezone
from unittest.mock import MagicMock

from neo4j import READ_ACCESS
from neo4j.exceptions import ServiceUnavailable, TransientError
from neo4j.time import Date, DateTime, Duration
import pytest

from graph_neo4j import Neo4jGraphPort
from graph_neo4j.serialization import serialize_relationship
from graph_neo4j.snapshot import HISTORY_MARK, MAX_SNAPSHOT_ATTEMPTS, READ_NODES, READ_RELATIONSHIPS


@pytest.fixture
def reader():
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    transaction = session.begin_transaction.return_value.__enter__.return_value
    return Neo4jGraphPort(driver, "neo4j"), driver, session, transaction


def _mark(size, number=None):
    result = MagicMock()
    result.single.return_value = {"size": size, "number": size if number is None else number}
    return result


def test_loads_empty_state_in_a_read_session(reader):
    port, driver, session, transaction = reader
    transaction.run.side_effect = [_mark(0), [], [], _mark(0)]

    assert port.load_state() == {"graph": {"nodes": [], "relationships": []}, "history": []}
    driver.session.assert_called_once_with(database="neo4j", default_access_mode=READ_ACCESS)
    session.begin_transaction.assert_called_once_with()
    assert [call.args[0] for call in transaction.run.call_args_list] == [
        HISTORY_MARK, READ_NODES, READ_RELATIONSHIPS, HISTORY_MARK,
    ]


def test_reports_storage_unavailable(reader):
    port, _, session, _ = reader
    session.begin_transaction.side_effect = ServiceUnavailable("Internal connection details")

    assert port.load_state() == {"code": "storage_unavailable", "message": "Не удалось получить данные из Neo4j."}


def test_retries_changed_snapshot_before_validating_and_bounds_attempts(reader):
    port, _, session, transaction = reader
    mixed_nodes = [{"labels": [], "stored": {}, "key": "unused"}]
    transaction.run.side_effect = [
        item for revision in range(MAX_SNAPSHOT_ATTEMPTS)
        for item in (_mark(revision, number=5), mixed_nodes, [], _mark(revision + 1, number=5))
    ]

    error = port.load_state()
    assert error["code"] == "snapshot_unavailable"
    assert "изменялся" in error["message"]
    assert session.begin_transaction.call_count == MAX_SNAPSHOT_ATTEMPTS


def test_retries_a_transient_read_failure_in_a_new_transaction(reader):
    port, _, session, transaction = reader
    transaction.run.side_effect = [_mark(0), [], TransientError("Retry read"), _mark(0), [], [], _mark(0)]

    assert port.load_state() == {"graph": {"nodes": [], "relationships": []}, "history": []}
    assert session.begin_transaction.call_count == 2


def test_bounds_retries_if_storage_keeps_returning_transient_errors(reader):
    port, _, session, transaction = reader
    transaction.run.side_effect = TransientError("Retry read")

    assert port.load_state()["code"] == "storage_unavailable"
    assert session.begin_transaction.call_count == MAX_SNAPSHOT_ATTEMPTS


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf"), 2**53, float(2**53), Duration(seconds=1)])
def test_reports_unsupported_saved_values(reader, value):
    port, _, _, transaction = reader
    nodes = [{
        "labels": ["Version"], "key": "internal",
        "stored": {"version_id": "version", "version_no": 1, "timestamp": DateTime(2026, 11, 10),
                   "run_id": "run", "deleted": False, "measurement": value},
    }]
    transaction.run.side_effect = [_mark(0), nodes, [], _mark(0)]

    error = port.load_state()
    assert error["code"] == "snapshot_unavailable"
    assert "формату" in error["message"]


def test_serializes_dates_and_local_datetimes_with_original_precision():
    properties = {
        "state_id": "state", "timestamp": DateTime(2026, 11, 10, 10, 3), "start_date": Date(2026, 11, 9),
        "end_date": DateTime(2026, 11, 10, 11, 45, 59), "run_id": "run", "label": "работает с",
    }
    serialized = serialize_relationship("STATE", properties, "left", "right")

    assert serialized["id"] == "state"
    assert (serialized["from"], serialized["to"]) == ("left", "right")
    assert serialized["properties"] == {
        **properties, "timestamp": "2026-11-10T10:03:00", "start_date": "2026-11-09",
        "end_date": "2026-11-10T11:45:59",
    }


@pytest.mark.parametrize("timestamp", [
    "2026-11-10T10:03:00", Date(2026, 11, 10), DateTime(2026, 11, 10, nanosecond=1),
    DateTime(2026, 11, 10, tzinfo=timezone.utc),
])
def test_rejects_timestamp_outside_contract_precision(timestamp):
    with pytest.raises(ValueError, match="local date-time"):
        serialize_relationship("EVENT", {"timestamp": timestamp, "event_id": "event"}, "left", "right")


@pytest.mark.parametrize("event_time", [Date(2026, 11, 10), DateTime(2026, 11, 10, 10, 4)])
def test_only_recording_time_is_valid_for_message_clock_event(event_time):
    stamp = DateTime(2026, 11, 10, 10, 3)
    properties = {
        "event_id": "event", "timestamp": stamp, "event_timestamp": event_time, "event_time_source": "message_clock",
    }
    with pytest.raises(ValueError, match="recording time"):
        serialize_relationship("EVENT", properties, "left", "right")

    properties["event_timestamp"] = stamp
    result = serialize_relationship("EVENT", properties, "left", "right")
    assert result["properties"]["event_timestamp"] == result["properties"]["timestamp"]
