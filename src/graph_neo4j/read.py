"""Одна попытка чтения Neo4j с ограниченным результатом."""

import re
from time import monotonic

from lark.exceptions import GrammarError
from neo4j import READ_ACCESS, Driver, Transaction
from neo4j.exceptions import BrokenRecordError, DriverError, GqlError, Neo4jError

from .cypher_guard import validate_read_query
from .errors import InvalidReadPlan, PortError, storage_unavailable
from .messages import Rows
from .read_serialization import MAX_ROWS, MissingEndpoints, ReadResultLimit, ResultBudget, RowSerializer
from .read_validation import ReadPlan


TIMEOUT_SECONDS = 5
FETCH_SIZE = 16
SEMANTIC_HINTS = {
    "22NB1": "Проверьте типы операндов выражения.",
    "42I13": "Проверьте число аргументов функции.",
    "42I18": "Вынесите ключи группировки в предшествующий WITH.",
    "42I37": "Для RETURN * нужны переменные в области видимости.",
    "42N31": "Проверьте допустимый тип и диапазон числового значения.",
}
LEGACY_SEMANTIC_HINTS = {
    "Multiple result columns with the same name": "Задайте уникальные имена столбцов через AS.",
    "Cannot use aggregation in ORDER BY": "Проверьте агрегаты в RETURN и ORDER BY.",
    "Invalid use of aggregating function": "Проверьте место вызова агрегата.",
    "Type mismatch:": "Проверьте типы операндов выражения.",
    "Aggregation column contains": "Вынесите ключи группировки в предшествующий WITH.",
}
LEGACY_POSITION = re.compile(r"\(line ([0-9]{1,6}), column ([0-9]{1,6}) \(offset: [0-9]{1,6}\)\)\s*$")


def execute_read(driver: Driver, database: str, plan: object) -> Rows | PortError:
    try:
        checked = validate_read_query(plan)
    except InvalidReadPlan as error:
        return error.to_port_error()
    except (GrammarError, OSError):
        return storage_unavailable()

    outcome: Rows | PortError = {"rows": []}
    deadline = monotonic() + TIMEOUT_SECONDS
    try:
        with driver.session(
            database=database, default_access_mode=READ_ACCESS, fetch_size=FETCH_SIZE,
            connection_acquisition_timeout=TIMEOUT_SECONDS,
        ) as session:
            with session.begin_transaction(timeout=TIMEOUT_SECONDS) as transaction:
                outcome = _read_rows(transaction, checked, deadline)
    except (Neo4jError, DriverError, OSError) as error:
        # Сбой закрытия не меняет уже установленную причину отказа.
        if "code" in outcome:
            return outcome
        return _neo4j_error(error) if isinstance(error, Neo4jError) else storage_unavailable()
    if "code" in outcome:
        return outcome
    return _timeout_error() if monotonic() >= deadline else outcome


def _read_rows(transaction: Transaction, plan: ReadPlan, deadline: float) -> Rows | PortError:
    rows: Rows = {"rows": []}
    budget = ResultBudget()
    try:
        if monotonic() >= deadline:
            return _timeout_error()
        for record in transaction.run(plan["cypher"], plan["params"]):
            if monotonic() >= deadline:
                return _timeout_error()
            if len(rows["rows"]) == MAX_ROWS:
                raise ReadResultLimit
            if rows["rows"]:
                budget.consume(1)
            rows["rows"].append(RowSerializer(budget).serialize(record))
    except ReadResultLimit:
        return {"code": "read_limit_exceeded", "message": "Результат превышает 200 строк или 1 МиБ JSON."}
    except MissingEndpoints:
        return {"code": "missing_endpoints", "message": "Верните оба конца связи в той же строке или верните путь."}
    except (BrokenRecordError, TypeError, ValueError, KeyError, OverflowError, RecursionError):
        return {"code": "unsupported_result_type", "message": "Результат содержит значение вне контракта графа."}
    except Neo4jError as error:
        return _neo4j_error(error)
    except (DriverError, OSError):
        return storage_unavailable()
    return _timeout_error() if monotonic() >= deadline else rows


def _timeout_error() -> PortError:
    return {"code": "read_limit_exceeded", "message": "Запрос превысил 5 секунд выполнения."}


def _neo4j_error(error: Neo4jError) -> PortError:
    match error.code:
        case ("Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration"
              | "Neo.ClientError.Transaction.TransactionTimedOut"
              | "Neo.TransientError.Transaction.TransactionTimedOutClientConfiguration"
              | "Neo.TransientError.Transaction.TransactionTimedOut"):
            return _timeout_error()
        case "Neo.ClientError.Statement.ParameterMissing":
            return {"code": "read_invalid_params", "message": "В запросе использован отсутствующий параметр."}
        case "Neo.ClientError.Statement.SyntaxError":
            return _syntax_error(error)
        case "Neo.ClientError.Procedure.ProcedureCallFailed":
            return {"code": "read_semantics", "message": "Проверьте аргументы встроенной функции."}
        case code if isinstance(code, str) and code.startswith("Neo.ClientError.Statement."):
            return {"code": "read_semantics", "message": "Проверьте выражения и типы значений запроса."}
        case _:
            return storage_unavailable()


def _syntax_error(error: Neo4jError) -> PortError:
    hint = None
    position = None
    detail = error
    while isinstance(detail, GqlError):
        hint = SEMANTIC_HINTS.get(detail.gql_status, hint)
        location = detail.diagnostic_record.get("_position")
        if isinstance(location, dict):
            line, column = location.get("line"), location.get("column")
            if type(line) is int and line > 0 and type(column) is int and column > 0:
                position = (line, column)
        detail = detail.__cause__

    # В 5.26 часть семантических ошибок имеет только legacy-код SyntaxError.
    first_line = (error.message or "").partition("\n")[0]
    if hint is None:
        if first_line.startswith("Variable ") and " not defined" in first_line:
            hint = "Проверьте, где объявлена переменная и передана ли она через WITH."
        else:
            hint = next((text for prefix, text in LEGACY_SEMANTIC_HINTS.items() if first_line.startswith(prefix)), None)
    if position is None and (match := LEGACY_POSITION.search(first_line)):
        position = (int(match[1]), int(match[2]))

    message = hint or "Neo4j отклонил синтаксис запроса."
    if position is not None:
        message += f" Строка {position[0]}, столбец {position[1]}."
    return {"code": "read_semantics" if hint else "read_syntax", "message": message}
