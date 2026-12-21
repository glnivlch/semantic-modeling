"""Подключение исходной JSON Schema и примеров к OpenAPI 3.1."""

import json

from fastapi import FastAPI

from graph_neo4j.contract import CONTRACT_SCHEMA

from .config import MAX_SUBMISSION_BODY_BYTES
from .demo_language import SHOW_PUMP


COMPONENT_REF = "#/components/schemas/"
CONTRACT_REF = "#/$defs/"
DESCRIPTIONS = {
    400: "Некорректная отправка или тело запроса",
    409: "Повтор в обработке или конфликт ID",
    422: "Необходимо уточнить ввод или запрос",
    502: "Сбой языкового модуля",
    503: "Временно недоступны данные графа или подтверждение записи",
    504: "Языковой модуль не ответил вовремя",
}


def _content(definition: str) -> dict:
    return {"application/json": {"schema": {"$ref": COMPONENT_REF + definition}}}


def request_body() -> dict:
    return {
        "required": True,
        "description": f"JSON в UTF-8. Тело до {MAX_SUBMISSION_BODY_BYTES // 1024} КиБ, текст до 16 КиБ в UTF-8.",
        "content": _content("Submission"),
    }


def responses(success: str, failures: tuple[int, ...]) -> dict:
    return {
        200: {"description": "Успех", "content": _content(success)},
        **{status: {"description": DESCRIPTIONS[status], "content": _content("ErrorResponse")} for status in failures},
        500: {
            "description": "Внутренняя ошибка HTTP-сервера",
            "content": {"application/json": {
                "schema": {"type": "object", "required": ["detail"], "properties": {"detail": {"type": "string"}}},
                "example": {"detail": "Внутренняя ошибка сервера."},
            }},
        },
    }


def _rebase_refs(value: object) -> object:
    if isinstance(value, dict):
        return {
            key: COMPONENT_REF + item.removeprefix(CONTRACT_REF)
            if key == "$ref" and isinstance(item, str) and item.startswith(CONTRACT_REF)
            else _rebase_refs(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_rebase_refs(item) for item in value]
    return value


def install_contract_docs(app: FastAPI) -> None:
    original = app.openapi

    def openapi() -> dict:
        if app.openapi_schema is None:
            definitions = json.loads(CONTRACT_SCHEMA.read_text(encoding="utf-8"))["$defs"]
            fixtures_path = CONTRACT_SCHEMA.with_name("graph-exchange-fixtures.json")
            examples = json.loads(fixtures_path.read_text(encoding="utf-8"))
            schema = original()
            schema.setdefault("components", {}).setdefault("schemas", {}).update(_rebase_refs(definitions))
            paths = schema["paths"]
            bootstrap = paths["/api/bootstrap"]["get"]["responses"]["200"]["content"]["application/json"]
            bootstrap["example"] = examples["bootstrap"]["empty"]
            messages = paths["/api/messages"]["post"]
            messages["requestBody"]["content"]["application/json"]["examples"] = {
                "demo": {
                    "summary": "Запрос для демонстрационного адаптера",
                    "value": {**examples["inputs"]["question"], "text": SHOW_PUMP},
                },
                "contract": {"summary": "Общий пример контракта", "value": examples["inputs"]["question"]},
            }
            output = messages["responses"]["200"]["content"]["application/json"]
            output["examples"] = {
                key: {"value": examples["ui_responses"][key]}
                for key in ("question", "appointment", "refresh_warning")
            }
            messages["responses"]["422"]["content"]["application/json"]["example"] = (
                examples["ui_responses"]["insufficient"]
            )
        return app.openapi_schema

    app.openapi = openapi
