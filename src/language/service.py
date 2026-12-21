"""Вызовы языковой модели по контракту обмена ревизии 2."""

from collections.abc import Callable
import json

from jsonschema import ValidationError

from .client import ModelClient
from .errors import ContextLimitExceeded, InvalidModelResponse, port_error


MODEL_TIMEOUT_SECONDS = 20


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    # Стандартный декодер молча оставляет последнее значение повторного ключа.
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Повторяющиеся ключи JSON")
    return result


def _json_text(value: object) -> str:
    text = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    text.encode("utf-8")  # В JSON могут быть экранированные одиночные суррогаты.
    return text


class LanguageService:
    """Передаёт модели полный контекст каждого вызова и проверяет результат."""

    def __init__(self, client: ModelClient) -> None:
        self._client = client

    def _request(self, system: str, payload: dict, validate: Callable[[object], None]) -> dict:
        user = _json_text(payload)
        try:
            text = self._client.complete(system=system, user=user, timeout=MODEL_TIMEOUT_SECONDS)
        except TimeoutError:
            return port_error("llm_timeout")
        except ConnectionError:
            return port_error("llm_unavailable")
        except ContextLimitExceeded:
            return port_error("context_limit_exceeded")
        except InvalidModelResponse:
            return port_error("invalid_llm_response")

        if not isinstance(text, str):
            return port_error("invalid_llm_response")
        try:
            result = json.loads(text, object_pairs_hook=_unique_object)
            _json_text(result)  # Проверяем UTF-8 и конечность чисел, включая переполнение 1e999.
            validate(result)
        except (ValueError, RecursionError, ValidationError):
            return port_error("invalid_llm_response")
        return result
