from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

from graph_neo4j.write_ids import MAX_ID_ATTEMPTS, OBJECT_ID_EXISTS, RUN_ID_EXISTS, WriteIds


def test_rejects_request_id_reserved_message_and_already_allocated_objects():
    transaction = MagicMock()
    transaction.run.return_value.single.return_value = {"used": False}
    request, message, first, second = (uuid4() for _ in range(4))
    candidates = iter((request, message, first, first, second))
    ids = WriteIds(transaction, reserved_object_id=str(message), generate=lambda: next(candidates))

    assert ids.object_id(exclude=str(request)) == str(first)
    assert ids.object_id() == str(second)
    assert [call.kwargs["id"] for call in transaction.run.call_args_list] == [str(first), str(second)]


def test_run_ids_check_persisted_runs_and_have_a_separate_local_namespace():
    transaction = MagicMock()
    transaction.run.return_value.single.side_effect = [{"used": False}, {"used": True}, {"used": False}, {"used": False}]
    used, shared, next_run = (uuid4() for _ in range(3))
    candidates = iter((shared, used, shared, shared, next_run))
    ids = WriteIds(transaction, generate=lambda: next(candidates))

    assert ids.object_id() == str(shared)
    assert ids.run_id() == str(shared)
    assert ids.run_id() == str(next_run)
    assert [call.args[0] for call in transaction.run.call_args_list] == [
        OBJECT_ID_EXISTS, RUN_ID_EXISTS, RUN_ID_EXISTS, RUN_ID_EXISTS,
    ]


def test_bounds_run_id_generation_and_rejects_non_v4_candidates():
    transaction = MagicMock()
    transaction.run.return_value.single.return_value = {"used": True}
    invalid = UUID(int=1)
    candidates = MagicMock(side_effect=[invalid] + [uuid4()] * (MAX_ID_ATTEMPTS - 1))

    with pytest.raises(ValueError, match="unique application ID"):
        WriteIds(transaction, generate=candidates).run_id()
    assert candidates.call_count == MAX_ID_ATTEMPTS
    assert transaction.run.call_count == MAX_ID_ATTEMPTS - 1
