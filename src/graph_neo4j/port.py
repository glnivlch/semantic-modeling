"""Синхронный графовый порт Neo4j."""

from neo4j import READ_ACCESS, Driver
from neo4j.exceptions import DriverError, Neo4jError

from .action_write import WritePrecondition, write_action
from .errors import PortError, storage_unavailable
from .message_write import MessageWriter
from .messages import (
    Message,
    ResultRow,
    Rows,
    Submission,
    encode_result,
    read_message,
    submission_timestamp,
)
from .read import execute_read
from .snapshot import SnapshotChangedError, SnapshotIntegrityError, State, read_state
from .write import execute_operation, write_action_sources
from .write_plan import WritePlan


class Neo4jGraphPort:
    """Графовый порт на существующем драйвере, которым управляет вызывающая сторона."""

    def __init__(self, driver: Driver, database: str, *, _write_precondition: WritePrecondition | None = None) -> None:
        self._driver = driver
        self._database = database
        self._message_writer = MessageWriter(driver, database)
        self._write_precondition = _write_precondition

    def load_state(self) -> State | PortError:
        """Прочитать согласованный граф и полную историю сообщений."""
        try:
            with self._driver.session(database=self._database, default_access_mode=READ_ACCESS) as session:
                return read_state(session)
        except SnapshotChangedError:
            return {"code": "snapshot_unavailable", "message": "Граф изменялся во время загрузки. Повторите загрузку."}
        except SnapshotIntegrityError:
            return {"code": "snapshot_unavailable", "message": "Нарушена целостность сохранённого графа или истории."}
        except (KeyError, TypeError, ValueError, OverflowError, RecursionError, AttributeError):
            return {"code": "snapshot_unavailable", "message": "Данные Neo4j не соответствуют формату снимка."}
        except (DriverError, Neo4jError, OSError):
            return storage_unavailable()

    def find_message(self, request_id: str) -> Message | None | PortError:
        try:
            with self._driver.session(database=self._database, default_access_mode=READ_ACCESS) as session:
                return read_message(session, request_id)
        except (DriverError, Neo4jError, OSError, KeyError, TypeError, ValueError, RecursionError):
            return storage_unavailable()

    def execute_read(self, read: object) -> Rows | PortError:
        """Выполнить один проверенный запрос чтения."""
        return execute_read(self._driver, self._database, read)

    def save_question(self, submission: Submission, answer: str, rows: list[ResultRow]) -> Message | PortError:
        try:
            submission = submission.copy()
            timestamp = submission_timestamp(submission)
        except (AttributeError, KeyError, TypeError, ValueError):
            return {"code": "invalid_input", "message": "Некорректная отправка сообщения."}
        if not isinstance(answer, str) or not answer:
            return {"code": "invalid_llm_response", "message": "Языковой модуль вернул некорректный ответ."}
        try:
            result_json = encode_result(rows)
        except OSError:
            return storage_unavailable()
        except (TypeError, ValueError, RecursionError):
            return {"code": "unsupported_result_type", "message": "Невозможно сохранить строки основания."}

        return self._message_writer.write(submission, timestamp, "question", result_json, response_text=answer)

    def apply_write(self, submission: Submission, plan: WritePlan) -> Message | PortError:
        """Зафиксировать действие целиком и вернуть сохранённое сообщение."""
        return write_action(
            self._message_writer, submission, plan, execute_operation,
            finish=write_action_sources, precondition=self._write_precondition,
        )
