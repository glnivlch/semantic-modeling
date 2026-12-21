import json

import pytest
from jsonschema import Draft202012Validator

from language.contract import CONTRACT_SCHEMA
from language.errors import ContextLimitExceeded, InvalidModelResponse


@pytest.fixture(scope="module")
def error_validator():
    schema = json.loads(CONTRACT_SCHEMA.read_text(encoding="utf-8"))
    return Draft202012Validator({**schema, "$ref": "#/$defs/PortError"})


@pytest.mark.parametrize(("exception", "code"), [
    (TimeoutError, "llm_timeout"),
    (ConnectionError, "llm_unavailable"),
    (ContextLimitExceeded, "context_limit_exceeded"),
    (InvalidModelResponse, "invalid_llm_response"),
])
def test_client_failure_is_safe_and_not_retried(
    service, client, appointment_question, error_validator, exception, code,
):
    client.complete.side_effect = exception("secret-provider-details")
    result = service.interpret(*appointment_question)

    error_validator.validate(result)
    assert result["code"] == code
    assert "secret-provider-details" not in result["message"]
    client.complete.assert_called_once()


@pytest.mark.parametrize("reply", [
    None,
    b"{}",
    "",
    "   ",
    '{"kind":"read"',
    'Ответ: {"kind":"read","cypher":"RETURN 1","params":{}}',
    '{"kind":"read","cypher":"RETURN 1","params":{}} {}',
    '["read"]',
    '{"kind":"write","kind":"read","cypher":"RETURN 1","params":{}}',
    '{"kind":"read","cypher":"RETURN $n","params":{"n":1,"n":2}}',
    '{"kind":"read","cypher":"RETURN $n","params":{"n":NaN}}',
    '{"kind":"read","cypher":"RETURN $n","params":{"n":1e999}}',
    r'{"kind":"insufficient_input","message":"\ud800"}',
])
def test_rejects_malformed_model_text(service, client, appointment_question, error_validator, reply):
    client.complete.return_value = reply
    result = service.interpret(*appointment_question)

    error_validator.validate(result)
    assert result["code"] == "invalid_llm_response"
    client.complete.assert_called_once()


def test_unexpected_client_error_propagates(service, client, appointment_question):
    client.complete.side_effect = RuntimeError("Ошибка реализации клиента")
    with pytest.raises(RuntimeError, match="Ошибка реализации клиента"):
        service.interpret(*appointment_question)
