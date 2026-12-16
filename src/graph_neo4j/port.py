"""Синхронный графовый порт Neo4j."""

from contextlib import closing

from neo4j import READ_ACCESS, Driver
from neo4j.exceptions import ConstraintError, DriverError, Neo4jError, TransactionError

from .errors import PortError, storage_unavailable
from .messages import (
    Message,
    ResultRow,
    Submission,
    encode_result,
    insert_message,
    next_message_no,
    read_message,
    submission_timestamp,
)
from .schema import SchemaError, verify_schema
from .snapshot import SnapshotChangedError, SnapshotIntegrityError, State, read_state


MAX_NUMBER_ATTEMPTS = 16


def _check_repeat(saved: Message, submission: Submission) -> Message | PortError:
    if saved["text"] != submission["text"] or saved["timestamp"] != submission["client_timestamp"]:
        return {"code": "request_id_conflict", "message": "Этот ID отправки уже связан с другим вводом."}
    return saved


class Neo4jGraphPort:
    """Графовый порт на существующем драйвере, которым управляет вызывающая сторона."""

    def __init__(self, driver: Driver, database: str) -> None:
        self._driver = driver
        self._database = database
        self._schema_verified = False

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

    def save_question(self, submission: Submission, answer: str, rows: list[ResultRow]) -> Message | PortError:
        try:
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

        # Повтор допустим только после отклонения вставки и выхода из транзакции.
        last_collision = 0
        transaction_started = False
        outcome: Message | PortError | None = None
        try:
            with self._driver.session(database=self._database) as session:
                if not self._schema_verified:
                    verify_schema(session)
                    self._schema_verified = True
                for _ in range(MAX_NUMBER_ATTEMPTS):
                    # Обычный контекст Transaction при выходе без исключения делает COMMIT.
                    with closing(session.begin_transaction()) as transaction:
                        transaction_started = True
                        saved = read_message(transaction, submission["request_id"])
                        if saved is not None:
                            outcome = _check_repeat(saved, submission)
                            return outcome

                        number = next_message_no(transaction)
                        if number <= last_collision:
                            break
                        try:
                            message = insert_message(
                                transaction, submission, timestamp, number, "question", result_json,
                                response_text=answer,
                            )
                        except ConstraintError:
                            last_collision = number
                            continue

                        try:
                            transaction.commit()
                        except TransactionError:
                            # Драйвер отклоняет уже закрытую или неуспешную транзакцию до отправки COMMIT.
                            outcome = storage_unavailable(rolled_back=True)
                        except (DriverError, OSError):
                            outcome = {
                                "code": "commit_unknown",
                                "message": "Не удалось подтвердить фиксацию сообщения. Проверьте ID отправки.",
                            }
                        else:
                            outcome = message
                        return outcome
                # Последняя отклонённая вставка тоже могла проиграть такой же отправке.
                saved = read_message(session, submission["request_id"])
                if saved is not None:
                    outcome = _check_repeat(saved, submission)
                    return outcome
        except SchemaError:
            return {"code": "storage_unavailable", "message": "Схема Neo4j не готова для записи истории."}
        except (DriverError, Neo4jError, OSError, KeyError, TypeError, ValueError, RecursionError):
            # Сбой закрытия сессии не меняет уже подтверждённый или неизвестный исход.
            return outcome if outcome is not None else storage_unavailable(rolled_back=transaction_started)
        return storage_unavailable(rolled_back=True)
