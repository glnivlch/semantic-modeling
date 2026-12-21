"""Локальный адаптер для фиксированных сценариев Н-101."""

from application_core import LanguagePort
from graph_neo4j.messages import ResultRow, Submission


SHOW_PUMP = "Покажи насос Н-101."
COUNT_EVENTS = "Сколько событий связано с насосом Н-101?"
ADD_RESERVE = "Добавь резервный насос Н-102."
PUMP_NAME = "Насос Н-101"
RESERVE_NAME = "Резервный насос Н-102"


def _clarify(message: str) -> dict:
    return {"kind": "insufficient_input", "message": message}


class DemoLanguage:
    def interpret(self, submission: Submission, graph: dict) -> dict:
        match submission["text"].strip():
            case text if text == SHOW_PUMP:
                return {
                    "kind": "read",
                    "cypher": "MATCH (n:Denotate {name: $name}) RETURN n AS pump ORDER BY n.id",
                    "params": {"name": PUMP_NAME},
                }
            case text if text == COUNT_EVENTS:
                return {
                    "kind": "read",
                    "cypher": "MATCH (n:Denotate {name: $name}) OPTIONAL MATCH (n)-[e:EVENT]-() "
                              "WITH count(n) AS matched, count(DISTINCT e) AS event_count "
                              "WHERE matched > 0 RETURN event_count",
                    "params": {"name": PUMP_NAME},
                }
            case text if text == ADD_RESERVE:
                names = {node["properties"]["name"] for node in graph["nodes"] if node["labels"] == ["Denotate"]}
                if PUMP_NAME not in names:
                    return _clarify("Сначала загрузите учебный граф Н-101.")
                if RESERVE_NAME in names:
                    return _clarify("Резервный насос Н-102 уже есть в графе.")
                return {
                    "kind": "write",
                    "runs": [{"ref": "reserve", "trigger_nodes": [{"temp": "pump"}]}],
                    "operations": [{
                        "op": "create_node", "run_ref": "reserve", "temp": "pump",
                        "name": RESERVE_NAME, "properties": {"category": "Equipment", "status": "резерв"},
                    }],
                }
        return _clarify(f"Уточните запрос. Доступны команды: «{SHOW_PUMP}», «{COUNT_EVENTS}» и «{ADD_RESERVE}».")

    def repair_read(self, submission: Submission, graph: dict, read: dict, error: dict) -> dict:
        return _clarify("Демонстрационный запрос не выполнился. Проверьте учебный граф Н-101.")

    def answer(self, submission: Submission, graph: dict, read: dict, rows: list[ResultRow]) -> dict:
        text = submission["text"].strip()
        if text in {SHOW_PUMP, COUNT_EVENTS} and not rows:
            return {"answer": "Насос Н-101 не найден в графе.", "selected_row_indices": []}
        if text == SHOW_PUMP:
            return {"answer": "В графе найден насос Н-101.", "selected_row_indices": list(range(len(rows)))}
        if text == COUNT_EVENTS and len(rows) == 1:
            count = rows[0].get("event_count")
            if type(count) is int and count >= 0:
                return {"answer": f"Число записанных событий насоса Н-101 — {count}.", "selected_row_indices": [0]}
        return {"code": "invalid_llm_response", "message": "Данные демонстрационного запроса имеют неожиданный формат."}


class DisabledLanguage:
    """Режим просмотра графа и истории без подключённого языкового порта."""

    @staticmethod
    def _unavailable(*args: object) -> dict:
        return {"code": "llm_unavailable", "message": "Языковой порт не подключён."}

    interpret = _unavailable
    repair_read = _unavailable
    answer = _unavailable


def language_for_mode(mode: str) -> LanguagePort:
    if mode == "demo":
        return DemoLanguage()
    if mode == "disabled":
        return DisabledLanguage()
    raise ValueError("Неизвестный режим языкового порта.")
