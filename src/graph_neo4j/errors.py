"""Ошибки графового порта в формате ревизии 2."""

from typing import TypedDict


class PortError(TypedDict):
    code: str
    message: str


def storage_unavailable(*, rolled_back: bool = False) -> PortError:
    return {
        "code": "storage_unavailable",
        "message": (
            "Сообщение не сохранено. Транзакция отменена."
            if rolled_back else "Не удалось получить данные из Neo4j."
        ),
    }
