"""Выделение прикладных UUID в пределах одной пишущей транзакции."""

from collections.abc import Callable
from uuid import UUID, uuid4

from neo4j import Transaction


MAX_ID_ATTEMPTS = 16
OBJECT_ID_EXISTS = (
    "RETURN EXISTS { MATCH (:Message {msg_id: $id}) } "
    "OR EXISTS { MATCH (:Denotate {id: $id}) } "
    "OR EXISTS { MATCH (:Version {version_id: $id}) } "
    "OR EXISTS { MATCH ()-[:EVENT {event_id: $id}]->() } "
    "OR EXISTS { MATCH ()-[:STATE {state_id: $id}]->() } "
    "OR EXISTS { MATCH ()-[:HAS_VERSION {version_ref_id: $id}]->() } "
    "OR EXISTS { MATCH ()-[:START_ACTION {start_action_id: $id}]->() } AS used"
)
RUN_ID_EXISTS = (
    "RETURN EXISTS { MATCH ()-[:START_ACTION {run_id: $id}]->() } "
    "OR EXISTS { MATCH (:Version {run_id: $id}) } "
    "OR EXISTS { MATCH ()-[:HAS_VERSION {run_id: $id}]->() } "
    "OR EXISTS { MATCH ()-[:EVENT {run_id: $id}]->() } "
    "OR EXISTS { MATCH ()-[:STATE {run_id: $id}]->() } "
    "OR EXISTS { MATCH ()-[:STATE {end_run_id: $id}]->() } AS used"
)


class WriteIds:
    def __init__(
        self, transaction: Transaction, *, reserved_object_id: str | None = None,
        generate: Callable[[], UUID] | None = None,
    ) -> None:
        self._transaction = transaction
        self._generate = uuid4 if generate is None else generate
        self._objects = set() if reserved_object_id is None else {reserved_object_id}
        self._runs: set[str] = set()

    def object_id(self, *, exclude: str | None = None) -> str:
        return self._allocate(self._objects, OBJECT_ID_EXISTS, exclude)

    def run_id(self) -> str:
        return self._allocate(self._runs, RUN_ID_EXISTS)

    def _allocate(self, reserved: set[str], query: str, exclude: str | None = None) -> str:
        for _ in range(MAX_ID_ATTEMPTS):
            generated = self._generate()
            candidate = str(generated)
            if generated.version != 4 or candidate == exclude or candidate in reserved:
                continue
            if not self._transaction.run(query, id=candidate).single(strict=True)["used"]:
                reserved.add(candidate)
                return candidate
        raise ValueError("Could not allocate a unique application ID")
