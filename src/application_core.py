"""Синхронная координация графового и языкового портов ревизии 2."""

from collections.abc import Callable
from copy import deepcopy
import json
import logging
from threading import Lock
from typing import Protocol

from jsonschema import ValidationError

from graph_neo4j.contract import validate_contract
from graph_neo4j.errors import InvalidWritePlan
from graph_neo4j.messages import ResultRow, Submission, submission_timestamp
from graph_neo4j.write_plan import NodeRef, WritePlan, validate_write_plan
from language.contract import validate_answer_output, validate_interpret_output, validate_repair_read_output


class GraphPort(Protocol):
    def load_state(self) -> object: ...
    def find_message(self, request_id: str) -> object: ...
    def apply_write(self, submission: Submission, plan: WritePlan) -> object: ...
    def execute_read(self, read: object) -> object: ...
    def save_question(self, submission: Submission, answer: str, rows: list[ResultRow]) -> object: ...


class LanguagePort(Protocol):
    def interpret(self, submission: Submission, graph: dict) -> object: ...
    def repair_read(self, submission: Submission, graph: dict, read: dict, error: dict) -> object: ...
    def answer(self, submission: Submission, graph: dict, read: dict, rows: list[ResultRow]) -> object: ...


MAX_READ_ATTEMPTS = 3
logger = logging.getLogger(__name__)
REPAIRABLE = frozenset({
    "read_syntax", "read_semantics", "read_not_allowed", "read_invalid_params",
    "unsupported_result_type", "missing_endpoints",
})
LANGUAGE_ERRORS = frozenset({"llm_unavailable", "llm_timeout", "invalid_llm_response", "context_limit_exceeded"})
PUBLIC_MESSAGES = {
    "invalid_input": "Проверьте текст, ID и время отправки сообщения.",
    "request_in_progress": "Дождитесь завершения предыдущей отправки.",
    "request_id_conflict": "Этот ID уже связан с другой отправкой.",
    "read_limit_exceeded": "Сузьте вопрос и повторите отправку.",
    "read_retry_exhausted": "Не удалось сформировать рабочий запрос. Уточните вопрос.",
    "invalid_write_plan": "План записи нарушает правила графа.",
    "context_limit_exceeded": "Запрос и граф превышают объём контекста языковой модели.",
    "llm_unavailable": "Языковой модуль недоступен. Повторите отправку позже.",
    "invalid_llm_response": "Языковой модуль вернул некорректный результат.",
    "storage_unavailable": "Не удалось получить или сохранить данные графа.",
    "commit_unknown": "Не удалось подтвердить сохранение. Повторите исходную отправку.",
    "snapshot_unavailable": "Снимок графа недоступен. Повторите загрузку.",
    "llm_timeout": "Языковой модуль не ответил вовремя.",
}


def _error(code: str, message: str | None = None) -> dict:
    return {"error": {"code": code, "message": PUBLIC_MESSAGES[code] if message is None else message}}


def _json_copy(value: object) -> dict:
    # JSON Schema проверяет форму. Преобразование также проверяет UTF-8,
    # конечность чисел и исключает преобразование ключей и кортежей.
    encoded = json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    checked = json.loads(encoded)
    if checked != value:
        raise ValueError("Non-JSON contract value")
    return checked


def _checked(definition: str, value: object) -> dict:
    checked = _json_copy(value)
    validate_contract(definition, checked)
    return checked


def _reply(definition: str, value: object, failure: str) -> dict:
    try:
        if isinstance(value, dict) and "code" in value:
            return _checked("PortError", value)
        return _checked(definition, value)
    except (TypeError, ValueError, RecursionError):
        return {"code": failure, "message": PUBLIC_MESSAGES[failure]}


def _language_reply(validate: Callable[[object], None], value: object) -> dict:
    try:
        result = _json_copy(value)
        if isinstance(result, dict) and "code" in result:
            validate_contract("PortError", result)
            if result["code"] not in LANGUAGE_ERRORS:
                raise ValueError("Unexpected language error code")
        else:
            validate(result)
        return result
    except (TypeError, ValueError, RecursionError, ValidationError):
        return {"code": "invalid_llm_response", "message": PUBLIC_MESSAGES["invalid_llm_response"]}


def _same_submission(message: dict, submission: Submission) -> bool:
    return (
        message["request_id"] == submission["request_id"]
        and message["text"] == submission["text"]
        and message["timestamp"] == submission["client_timestamp"]
    )


class ApplicationCore:
    """Обрабатывает одну отправку за раз и хранит подтверждённое состояние."""

    def __init__(self, graph: GraphPort, language: LanguagePort) -> None:
        self._graph = graph
        self._language = language
        self._lock = Lock()
        self._unconfirmed: dict[str, bool] = {}  # request_id → могла ли измениться предметная часть графа.
        self._state: dict | None = None
        self._refresh()

    def bootstrap(self) -> dict:
        """Вернуть согласованный граф и историю либо повторить неудачную загрузку."""
        with self._lock:
            if self._state is None or self._unconfirmed:
                self._refresh()
            return deepcopy(self._state) if self._state is not None else _error("snapshot_unavailable")

    def submit(self, submission: object) -> dict:
        """Вернуть тело контрактного ответа для одной отправки."""
        if not self._lock.acquire(blocking=False):
            return _error("request_in_progress")
        try:
            try:
                checked = _checked("Submission", submission)
                submission_timestamp(checked)
            except (TypeError, ValueError, RecursionError):
                return _error("invalid_input")
            return self._submit(checked)
        finally:
            self._lock.release()

    def _submit(self, submission: Submission) -> dict:
        saved = self._find_message(submission["request_id"])
        if saved is not None:
            if "code" in saved:
                return _error("storage_unavailable")
            if not _same_submission(saved, submission):
                return _error("request_id_conflict")
            return self._publish(saved)

        if self._state is None:
            return _error("snapshot_unavailable")
        if any(self._unconfirmed.values()):
            self._refresh()
        if self._state is None:
            return _error("snapshot_unavailable")
        graph = self._state["graph"]

        result = self._language.interpret(deepcopy(submission), deepcopy(graph))
        if isinstance(result, dict) and result.get("kind") == "write":
            return self._write(submission, graph, result)

        result = _language_reply(validate_interpret_output, result)
        if "code" in result:
            return _error(result["code"])
        if result["kind"] == "insufficient_input":
            return _error("insufficient_input", result["message"])
        return self._read(submission, graph, result)

    def _find_message(self, request_id: str) -> dict | None:
        result = self._graph.find_message(request_id)
        if result is None:
            return None
        message = _reply("Message", result, "storage_unavailable")
        if "code" not in message and message["request_id"] != request_id:
            return {"code": "storage_unavailable", "message": PUBLIC_MESSAGES["storage_unavailable"]}
        return message

    def _refresh(self, expected: dict | None = None) -> None:
        self._state = None
        result = _reply("Bootstrap", self._graph.load_state(), "snapshot_unavailable")
        if "code" in result:
            return
        history = result["history"]
        if any(len({message[field] for message in history}) != len(history)
               for field in ("message_id", "request_id", "message_no")):
            return
        if not _has_snapshot_references(result["graph"]):
            return
        if expected is not None and expected not in history:
            return
        history.sort(key=lambda message: message["message_no"])
        self._state = result
        for message in history:
            self._unconfirmed.pop(message["request_id"], None)

    def _write(self, submission: Submission, graph: dict, raw_plan: object) -> dict:
        try:
            plan = validate_write_plan(raw_plan)
            _check_write_references(plan, graph)
        except InvalidWritePlan:
            return _error("invalid_write_plan")
        return self._save(submission, lambda: self._graph.apply_write(deepcopy(submission), plan), action=True)

    def _read(self, submission: Submission, graph: dict, plan: dict) -> dict:
        for attempt in range(MAX_READ_ATTEMPTS):
            result = _reply("Rows", self._graph.execute_read(deepcopy(plan)), "storage_unavailable")
            if "rows" in result:
                return self._answer(submission, graph, plan, result["rows"])
            code = result["code"]
            if code not in REPAIRABLE:
                return _error("read_limit_exceeded" if code == "read_limit_exceeded" else "storage_unavailable")
            if attempt == MAX_READ_ATTEMPTS - 1:
                break

            repaired = self._language.repair_read(deepcopy(submission), deepcopy(graph), deepcopy(plan), result)
            repaired = _language_reply(validate_repair_read_output, repaired)
            if "code" in repaired:
                return _error(repaired["code"])
            if repaired["kind"] == "insufficient_input":
                return _error("insufficient_input", repaired["message"])
            plan = repaired
        return _error("read_retry_exhausted")

    def _answer(self, submission: Submission, graph: dict, plan: dict, rows: list[ResultRow]) -> dict:
        answer = _language_reply(
            validate_answer_output,
            self._language.answer(deepcopy(submission), deepcopy(graph), deepcopy(plan), deepcopy(rows)),
        )
        if "code" in answer:
            return _error(answer["code"])
        indices = answer["selected_row_indices"]
        if any(type(index) is not int or index >= len(rows) for index in indices):
            return _error("invalid_llm_response")

        selected = [rows[index] for index in indices]
        return self._save(
            submission, lambda: self._graph.save_question(deepcopy(submission), answer["answer"], selected), action=False,
        )

    def _save(self, submission: Submission, persist: Callable[[], object], *, action: bool) -> dict:
        request_id = submission["request_id"]
        previous = self._unconfirmed.get(request_id)
        # При исключении вызов мог завершиться в БД. Исключение распространяется,
        # а следующему запросу понадобится сверка состояния.
        self._unconfirmed[request_id] = action or previous is True
        outcome = _reply("Message", persist(), "commit_unknown")
        if "code" not in outcome and _same_submission(outcome, submission):
            return self._publish(outcome, refresh_action=True)

        code = outcome.get("code", "commit_unknown")
        if code == "commit_unknown":
            saved = self._find_message(request_id)
            if saved is None or "code" in saved:
                return _error("commit_unknown")
            if not _same_submission(saved, submission):
                return _error("request_id_conflict")
            return self._publish(saved, refresh_action=True)
        if previous is None:
            self._unconfirmed.pop(request_id)
        else:
            self._unconfirmed[request_id] = previous
        if code in {"invalid_write_plan", "request_id_conflict"}:
            return _error(code)
        return _error("storage_unavailable")

    def _publish(self, message: dict, *, refresh_action: bool = False) -> dict:
        pending = self._unconfirmed.pop(message["request_id"], None)
        if message["kind"] == "question":
            if self._state is not None:
                history = self._state["history"]
                same_keys = any(any(item[key] == message[key] for key in ("message_id", "request_id", "message_no"))
                                for item in history)
                if same_keys and message not in history:
                    self._state = None
                elif not same_keys:
                    history.append(message)
                    history.sort(key=lambda item: item["message_no"])
            return {"message": deepcopy(message)}

        if refresh_action or (self._state is not None and
                              (pending or any(self._unconfirmed.values()) or message not in self._state["history"])):
            try:
                self._refresh(expected=message)
            except Exception:
                # Подтверждённое сообщение остаётся успешным даже при сбое перечитывания.
                self._state = None
                logger.error("Ошибка обновления снимка после подтверждённой записи.")
        if self._state is None:
            return {
                "message": deepcopy(message),
                "warning": {"code": "snapshot_refresh_failed", "message": "Изменения сохранены. Обновите снимок графа."},
            }
        return {"message": deepcopy(message), "graph": deepcopy(self._state["graph"])}


def _has_snapshot_references(snapshot: dict) -> bool:
    nodes = {node["id"]: node["labels"][0] for node in snapshot["nodes"]}
    edges = {edge["id"] for edge in snapshot["relationships"]}
    return (
        len(nodes) == len(snapshot["nodes"]) and len(edges) == len(snapshot["relationships"])
        and edges.isdisjoint(nodes)
        and all(edge["from"] in nodes and edge["to"] in nodes and (
            edge["relationship_type"] != "HAS_VERSION"
            or (nodes[edge["from"]], nodes[edge["to"]]) == ("Denotate", "Version")
        ) for edge in snapshot["relationships"])
    )


def _check_write_references(plan: WritePlan, snapshot: dict) -> None:
    nodes = {node["id"]: node for node in snapshot["nodes"]}
    edges = {edge["id"]: edge for edge in snapshot["relationships"]}
    latest: dict[str, dict] = {}
    for edge in edges.values():
        if edge["relationship_type"] == "HAS_VERSION":
            candidate = nodes[edge["to"]]["properties"]
            previous = latest.get(edge["from"])
            if previous is None or candidate["version_no"] > previous["version_no"]:
                latest[edge["from"]] = candidate

    blocked = {("id", key) for key, node in nodes.items()
               if node["labels"] != ["Denotate"] or latest.get(key, {}).get("deleted") is True}

    def check_node(reference: NodeRef) -> None:
        if "id" in reference:
            key = reference["id"]
            if key not in nodes or ("id", key) in blocked:
                raise InvalidWritePlan("Unknown or unavailable denotate")
        elif ("temp", reference["temp"]) in blocked:
            raise InvalidWritePlan("Deleted temporary denotate")

    for run in plan["runs"]:
        for reference in run["trigger_nodes"]:
            check_node(reference)

    closed: set[str] = set()
    for operation in plan["operations"]:
        match operation["op"]:
            case "update_node":
                target = operation["target"]
                check_node(target)
                if operation["changes"].get("deleted") is True:
                    blocked.add(next(iter(target.items())))
            case "create_edge":
                check_node(operation["from"])
                check_node(operation["to"])
                cause = operation.get("cause_ref")
                if cause is not None and "id" in cause:
                    edge = edges.get(cause["id"])
                    kind = "EVENT" if cause["kind"] == "event" else "STATE"
                    if edge is None or edge["relationship_type"] != kind or (
                        cause["kind"] == "state_close" and "end_run_id" not in edge["properties"]
                    ):
                        raise InvalidWritePlan("Unknown stored cause or incorrect fact kind")
            case "update_edge":
                edge_id = operation["edge_id"]
                edge = edges.get(edge_id)
                if edge is None or edge["relationship_type"] != "STATE" or edge_id in closed:
                    raise InvalidWritePlan("Unknown or already closed STATE")
                properties = edge["properties"]
                if "end_run_id" in properties or "end_date" in properties or properties.get("active") is False:
                    raise InvalidWritePlan("STATE already has a closure")
                closed.add(edge_id)
