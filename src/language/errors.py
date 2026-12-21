"""Ошибки клиента модели и безопасные сообщения для управляющего ядра."""

from typing import Literal


class ContextLimitExceeded(Exception):
    """Провайдер не может принять контекст целиком."""


class InvalidModelResponse(Exception):
    """Из ответа провайдера невозможно извлечь текст модели."""


type LanguageErrorCode = Literal[
    "llm_timeout", "llm_unavailable", "context_limit_exceeded", "invalid_llm_response",
]

_MESSAGES = {
    "llm_timeout": "Языковая модель не ответила вовремя.",
    "llm_unavailable": "Языковая модель недоступна.",
    "context_limit_exceeded": "Запрос превышает объём контекста языковой модели.",
    "invalid_llm_response": "Языковая модель вернула некорректный ответ.",
}


def port_error(code: LanguageErrorCode) -> dict[str, str]:
    return {"code": code, "message": _MESSAGES[code]}
