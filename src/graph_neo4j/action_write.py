"""Внутренний запуск транзакции действия с переданным исполнителем операций."""

from collections.abc import Callable, Iterable
from copy import deepcopy
from dataclasses import dataclass

from neo4j import Record, Result, Transaction

from .contract import validate_contract
from .errors import InvalidWritePlan, PortError, storage_unavailable
from .message_write import MessageWriter
from .messages import Message, ResultRow, Submission, submission_timestamp
from .write_causes import capture_stored_causes
from .write_ids import WriteIds
from .write_plan import CauseRef, FactKind, NodeRef, WriteOperation, WritePlan, validate_write_plan


_READ_RUN_SOURCES = (
    "MATCH (source)-[link:START_ACTION]->(target) WHERE link.run_id IN $ids "
    "RETURN link.run_id AS id, count(DISTINCT source) AS sources, count(link) AS links, "
    "count(CASE WHEN labels(source) = ['Message'] AND source.kind = 'action' "
    "AND labels(target) = ['Denotate'] AND source.timestamp = link.timestamp THEN 1 END) AS valid_links"
)


@dataclass(frozen=True)
class Fact:
    kind: FactKind
    id: str


class ActionContext:
    """Локальные ID и результаты одного действия после вставки Message."""

    def __init__(self, transaction: Transaction, message: Message, plan: WritePlan) -> None:
        self.message = deepcopy(message)
        self.ids = WriteIds(transaction, reserved_object_id=message["message_id"])
        self.run_ids = {run["ref"]: self.ids.run_id() for run in plan["runs"]}
        self._checked_runs = set(self.run_ids.values())
        self._stored_causes = capture_stored_causes(transaction, plan)
        self.temp_ids: dict[str, str] = {}
        self.facts: dict[str, Fact] = {}
        self._rows: list[ResultRow] = []

    def resolve_node(self, ref: NodeRef) -> str:
        """Разрешить локальную ссылку или вернуть ID для проверки в базе исполнителем."""
        if "id" in ref:
            return ref["id"]
        if ref["temp"] not in self.temp_ids:
            raise InvalidWritePlan("Temporary node has not been created")
        return self.temp_ids[ref["temp"]]

    def resolve_cause(self, ref: CauseRef) -> Fact:
        """Вернуть локальный факт или ссылку на факт для проверки в базе."""
        if "id" in ref:
            return Fact(ref["kind"], ref["id"])
        return self.resolve_fact(ref["ref"], ref["kind"])

    def resolve_fact(self, ref: str, kind: FactKind) -> Fact:
        fact = self.facts.get(ref)
        if fact is None or fact.kind != kind:
            raise InvalidWritePlan("Reference does not resolve to a fact of the declared kind")
        return fact

    def stored_cause(self, app_id: str) -> Record | None:
        return self._stored_causes.get(app_id)

    def check_run_sources(self, queries: "ActionQueries", run_ids: Iterable[str]) -> None:
        """Проверить источники используемых цепочек. Текущие цепочки запишет финализатор."""
        unchecked = set(run_ids) - self._checked_runs
        if not unchecked:
            return
        valid = {row["id"] for row in queries.run(_READ_RUN_SOURCES, ids=sorted(unchecked))
                 if row["sources"] == 1 and row["links"] == row["valid_links"]}
        if valid != unchecked:
            raise ValueError("Stored run has missing or inconsistent sources")
        self._checked_runs.update(valid)


class ActionQueries:
    """Выполнение запросов без управления жизненным циклом транзакции."""

    def __init__(self, transaction: Transaction) -> None:
        self._transaction = transaction

    def run(self, query: str, parameters: dict | None = None, **kwargs: object) -> Result:
        return self._transaction.run(query, parameters, **kwargs)


type ExecuteOperation = Callable[[ActionQueries, ActionContext, WriteOperation], ResultRow]
type FinishAction = Callable[[ActionQueries, ActionContext, WritePlan], None]
type WritePrecondition = Callable[[ActionQueries], None]


def write_action(
    writer: MessageWriter, submission: Submission, plan: WritePlan, execute: ExecuteOperation,
    *, finish: FinishAction | None = None, precondition: WritePrecondition | None = None,
) -> Message | PortError:
    """Выполнить план только с полностью предоставленным внутренним исполнителем."""
    if not callable(execute):
        raise TypeError("An action requires an operation executor")
    try:
        submission = submission.copy()
        validate_contract("Submission", submission)
        timestamp = submission_timestamp(submission)
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        return {"code": "invalid_input", "message": "Некорректная отправка сообщения."}
    except OSError:
        return storage_unavailable()

    def complete(transaction: Transaction, message: Message) -> list[ResultRow]:
        # Конкурентный повтор должен сначала дождаться разрешения уникального request_id.
        checked_plan = validate_write_plan(plan)
        queries = ActionQueries(transaction)
        if precondition is not None:
            precondition(queries)
        context = ActionContext(transaction, message, checked_plan)
        for operation in checked_plan["operations"]:
            expected = (
                {"node": "node", "version": "node"} if operation["op"] in ("create_node", "update_node")
                else {"source": "node", "edge": "relationship", "target": "node"}
            )
            try:
                row = execute(queries, context, operation)
            except InvalidWritePlan:
                raise
            except Exception as error:
                raise ValueError("Action executor failed") from error
            if not isinstance(row, dict) or any(
                not isinstance(row.get(key), dict) or row[key].get("type") != value for key, value in expected.items()
            ):
                raise ValueError("An executor must produce the contract row for every write operation")
            context._rows.append(deepcopy(row))
        if finish is not None:
            finish(queries, context, checked_plan)
        return context._rows

    return writer.write(submission, timestamp, "action", '{"rows":[]}', complete=complete)
