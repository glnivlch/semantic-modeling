"""Общая транзакция сохранения вопроса или полностью выполненного действия."""

from collections.abc import Callable
from contextlib import closing
from datetime import datetime
from typing import Literal

from neo4j import Driver, Transaction
from neo4j.exceptions import ConstraintError, DriverError, Neo4jError, TransactionError

from .errors import InvalidWritePlan, PortError, storage_unavailable
from .messages import Message, ResultRow, Submission, finalize_action, insert_message, next_message_no, read_message
from .schema import SchemaError, verify_schema


MAX_NUMBER_ATTEMPTS = 16


def _check_repeat(saved: Message, submission: Submission) -> Message | PortError:
    if saved["text"] != submission["text"] or saved["timestamp"] != submission["client_timestamp"]:
        return {"code": "request_id_conflict", "message": "Этот ID отправки уже связан с другим вводом."}
    return saved


class MessageWriter:
    def __init__(self, driver: Driver, database: str) -> None:
        self._driver = driver
        self._database = database
        self._schema_verified = False

    def write(
        self, submission: Submission, timestamp: datetime, kind: Literal["action", "question"], result_json: str,
        *, response_text: str | None = None,
        complete: Callable[[Transaction, Message], list[ResultRow]] | None = None,
    ) -> Message | PortError:
        if (kind == "action") != (complete is not None):
            raise ValueError("A transaction executor is required only for an action")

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
                    # close() откатывает незавершённую транзакцию при любом выходе.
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
                                transaction, submission, timestamp, number, kind, result_json,
                                response_text=response_text,
                            )
                        except ConstraintError:
                            last_collision = number
                            continue

                        # Только после успешной вставки допустимо читать и менять предметный граф.
                        if complete is not None:
                            message = finalize_action(transaction, message, complete(transaction, message))
                        outcome = _commit(transaction, message)
                        return outcome

                saved = read_message(session, submission["request_id"])
                if saved is not None:
                    outcome = _check_repeat(saved, submission)
                    return outcome
        except InvalidWritePlan:
            return {"code": "invalid_write_plan", "message": "План записи нарушает правила графа."}
        except SchemaError:
            return {"code": "storage_unavailable", "message": "Схема Neo4j не готова для записи истории."}
        except (DriverError, Neo4jError, OSError, KeyError, TypeError, ValueError, RecursionError):
            # Сбой закрытия не меняет уже подтверждённый или неизвестный исход.
            return outcome if outcome is not None else storage_unavailable(rolled_back=transaction_started)
        return storage_unavailable(rolled_back=True)


def _commit(transaction: Transaction, message: Message) -> Message | PortError:
    try:
        transaction.commit()
    except TransactionError:
        # Драйвер отклоняет уже закрытую или неуспешную транзакцию до отправки COMMIT.
        return storage_unavailable(rolled_back=True)
    except (DriverError, OSError):
        return {
            "code": "commit_unknown",
            "message": "Не удалось подтвердить фиксацию сообщения. Проверьте ID отправки.",
        }
    return message
