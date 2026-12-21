"""Синхронный клиент модели, независимый от конкретного провайдера."""

from typing import Protocol


class ModelClient(Protocol):
    def complete(self, *, system: str, user: str, timeout: float) -> str:
        """Вернуть текст ответа модели за один вызов без истории диалога.

        Клиент отвечает за соблюдение timeout в секундах и извлечение текста
        из ответа провайдера. Ожидаемые сбои передаются через TimeoutError,
        ConnectionError, ContextLimitExceeded или InvalidModelResponse.
        """
        ...
