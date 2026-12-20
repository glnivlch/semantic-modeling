"""Ошибки графового порта в формате ревизии 2."""

from typing import Literal, TypedDict


class PortError(TypedDict):
    code: str
    message: str


class InvalidWritePlan(ValueError):
    """План нарушает правила записи ревизии 2."""


class InvalidReadPlan(ValueError):
    """План нарушает правила чтения ревизии 2."""

    def __init__(
        self, code: Literal[
            "read_syntax", "read_semantics", "read_not_allowed", "read_invalid_params", "read_limit_exceeded",
        ], message: str,
    ) -> None:
        super().__init__(message)
        self.code = code

    def to_port_error(self) -> PortError:
        return {
            "code": self.code,
            "message": str(self),
        }


def storage_unavailable(*, rolled_back: bool = False) -> PortError:
    return {
        "code": "storage_unavailable",
        "message": (
            "Сообщение не сохранено. Транзакция отменена."
            if rolled_back else "Не удалось получить данные из Neo4j."
        ),
    }
