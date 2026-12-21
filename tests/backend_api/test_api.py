from contextlib import asynccontextmanager, contextmanager, nullcontext
import asyncio
from copy import deepcopy
import json
from pathlib import Path
from threading import Event, get_ident
from unittest.mock import Mock, call

from anyio.to_thread import current_default_thread_limiter
import httpx
import pytest

from application_core import GraphPort, LanguagePort
from backend_api import create_app
from backend_api.config import MAX_SUBMISSION_BODY_BYTES, BackendSettings, load_backend_settings
from backend_api.demo_language import ADD_RESERVE, COUNT_EVENTS, SHOW_PUMP, DemoLanguage
from graph_neo4j.contract import validate_contract
from jsonschema import Draft202012Validator
from language.contract import validate_answer_output, validate_interpret_output, validate_repair_read_output


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def exchange():
    path = Path(__file__).resolve().parents[2] / "docs" / "graph-exchange-fixtures.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture
def ports(exchange):
    graph = Mock(spec=GraphPort)
    graph.load_state.return_value = exchange["bootstrap"]["before_appointment"]
    graph.find_message.return_value = None
    language = Mock(spec=LanguagePort)
    return graph, language


@asynccontextmanager
async def client_for(app):
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            yield client


@pytest.fixture
async def client(ports):
    graph, language = ports
    app = create_app(BackendSettings(), graph_factory=lambda: nullcontext(graph),
                     language_factory=lambda: nullcontext(language))
    async with client_for(app) as client:
        yield client


def test_factory_does_not_open_graph_or_load_state(ports):
    graph, _ = ports
    factory = Mock(return_value=nullcontext(graph))
    create_app(BackendSettings(), graph_factory=factory)
    factory.assert_not_called()
    graph.load_state.assert_not_called()


@pytest.mark.anyio
async def test_default_driver_owned_by_the_lifespan(ports, monkeypatch):
    graph, _ = ports
    events = []
    config = Mock(database="neo4j")
    driver = object()
    valid_thread = get_ident()

    @contextmanager
    def open_driver(settings):
        assert settings is config
        assert get_ident() != valid_thread
        events.append("open")
        try:
            yield driver
        finally:
            assert get_ident() != valid_thread
            events.append("close")

    def build_port(connection, database):
        assert (connection, database) == (driver, "neo4j")
        return graph

    monkeypatch.setattr("backend_api.app.load_settings", lambda: config)
    monkeypatch.setattr("backend_api.app.open_driver", open_driver)
    monkeypatch.setattr("backend_api.app.Neo4jGraphPort", build_port)
    app = create_app(BackendSettings())
    assert events == []
    async with client_for(app) as client:
        assert (await client.get("/api/health")).json() == {"status": "ok"}
        assert (await client.get("/api/bootstrap")).status_code == 200
        assert (await client.get("/api/bootstrap")).status_code == 200
        assert events == ["open"]
    assert events == ["open", "close"]
    graph.load_state.assert_called_once_with()


@pytest.mark.anyio
@pytest.mark.parametrize("stage", ["language", "core"])
async def test_partial_startup_closes_acquired_resources(ports, stage):
    graph, language = ports
    events = []

    @contextmanager
    def graph_resource():
        events.append("graph opened")
        try:
            yield graph
        finally:
            events.append("graph closed")

    @contextmanager
    def language_resource():
        if stage == "language":
            raise RuntimeError("startup failure")
        events.append("language opened")
        try:
            yield language
        finally:
            events.append("language closed")

    if stage == "core":
        graph.load_state.side_effect = RuntimeError("startup failure")
    app = create_app(BackendSettings(), graph_factory=graph_resource, language_factory=language_resource)
    with pytest.raises(RuntimeError, match="startup failure"):
        async with app.router.lifespan_context(app):
            pytest.fail("The application must fail startup")
    assert events == (
        ["graph opened", "graph closed"] if stage == "language"
        else ["graph opened", "language opened", "language closed", "graph closed"]
    )


@pytest.mark.anyio
async def test_health_bootstrap_and_openapi_match_contract(client, exchange):
    assert (await client.get("/api/health")).json() == {"status": "ok"}
    response = await client.get("/api/bootstrap")
    assert response.status_code == 200
    assert response.json() == exchange["bootstrap"]["before_appointment"]
    assert (await client.get("/docs")).status_code == 200
    spec = (await client.get("/openapi.json")).json()
    assert spec["openapi"] == "3.1.0"
    health = spec["paths"]["/api/health"]["get"]["responses"]["200"]["content"]["application/json"]
    Draft202012Validator(health["schema"]).validate(health["example"])
    assert set(spec["paths"]) == {"/api/health", "/api/bootstrap", "/api/messages"}
    assert "#/$defs/" not in json.dumps(spec)
    post = spec["paths"]["/api/messages"]["post"]
    assert set(post["responses"]) == {"200", "400", "409", "422", "500", "502", "503", "504"}
    request = post["requestBody"]["content"]["application/json"]
    candidate = request["examples"]["contract"]["value"]
    reference = request["schema"]["$ref"]
    Draft202012Validator({"components": spec["components"], "$ref": reference}).validate(candidate)
    for example in post["responses"]["200"]["content"]["application/json"]["examples"].values():
        validate_contract("MessageResponse", example["value"])
    validate_contract("ErrorResponse", post["responses"]["422"]["content"]["application/json"]["example"])
    internal_error = post["responses"]["500"]["content"]["application/json"]
    Draft202012Validator(internal_error["schema"]).validate(internal_error["example"])
    assert (await client.post("/api/submit", json=candidate)).status_code == 404
    assert (await client.post("/api/cypher", json={"cypher": "RETURN 1"})).status_code == 404


@pytest.mark.anyio
@pytest.mark.parametrize("body,media_type", [
    (b"{", "application/json"), (b"", "application/json"), (b"\xff", "application/json"),
    (b'{"text":"first","text":"second"}', "application/json"),
    (b'{"text":NaN}', "application/json"), (b'{"text":Infinity}', "application/json"),
    (b"{}", "text/plain"), (b"{}", None),
])
async def test_bad_json_is_a_contract_400_before_storage(client, ports, body, media_type):
    graph, language = ports
    headers = {"Content-Type": media_type} if media_type else {}
    response = await client.post("/api/messages", content=body, headers=headers)
    assert response.status_code == 400
    validate_contract("ErrorResponse", response.json())
    assert response.json()["error"]["code"] == "invalid_input"
    graph.find_message.assert_not_called()
    language.interpret.assert_not_called()


@pytest.mark.anyio
async def test_body_limit_stops_reading_stream_before_dispatch(client, ports):
    async def content():
        yield b" " * MAX_SUBMISSION_BODY_BYTES
        yield b" "
        pytest.fail("HTTP handler must stop reading once the body exceeds the limit")

    response = await client.post("/api/messages", content=content(), headers={"Content-Type": "application/json"})
    assert response.status_code == 400
    validate_contract("ErrorResponse", response.json())
    assert response.json()["error"]["code"] == "invalid_input"
    assert "128 КиБ" in response.json()["error"]["message"]
    ports[0].find_message.assert_not_called()


@pytest.mark.anyio
async def test_request_at_body_limit_with_fully_escaped_text(client, ports, exchange):
    graph, language = ports
    language.interpret.return_value = exchange["fixtures"]["llm_insufficient"]
    submission = {**exchange["inputs"]["question"], "text": "\0" * (16 * 1024 - 1) + "x"}
    encoded = json.dumps(submission).encode("ascii")
    assert len(encoded) < MAX_SUBMISSION_BODY_BYTES
    response = await client.post(
        "/api/messages", content=encoded.ljust(MAX_SUBMISSION_BODY_BYTES, b" "),
        headers={"Content-Type": "application/json; charset=utf-8"},
    )
    assert response.status_code == 422
    graph.find_message.assert_called_once_with(submission["request_id"])
    assert language.interpret.call_args.args[0] == submission


@pytest.mark.anyio
@pytest.mark.parametrize("patch", [
    {"text": True}, {"text": 12}, {"text": " \n "}, {"request_id": ["id"]},
    {"request_id": "00000000-0000-1000-8000-000000000043"}, {"request_id": "not a UUID"},
    {"client_timestamp": 1}, {"client_timestamp": "2026-02-29T11:31:00"},
    {"client_timestamp": "2026-11-16T11:31:00Z"}, {"unknown": "value"},
    {"text": "я" * 8193},
])
async def test_fields_are_not_coerced_and_unknown_keys_are_rejected(client, ports, exchange, patch):
    response = await client.post("/api/messages", json={**exchange["inputs"]["question"], **patch})
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_input"
    ports[0].find_message.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("body", [None, [], {}, 1, "submission"])
async def test_invalid_submission_objects(client, ports, body):
    response = await client.post("/api/messages", content=json.dumps(body), headers={"Content-Type": "application/json"})
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_input"
    ports[0].find_message.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("empty", [False, True])
async def test_question_preserves_submission_and_original_result(client, ports, exchange, empty):
    graph, language = ports
    sample = exchange["fixtures"]
    submission = {**exchange["inputs"]["question"], "text": "  Вопрос о насосе 🧭\n"}
    payload = deepcopy(exchange["ui_responses"]["question"])
    payload["message"]["text"] = submission["text"]
    if empty:
        payload["message"]["result"] = {"rows": []}
        payload["message"]["response_text"] = sample["llm_empty_answer"]["answer"]
    graph.execute_read.return_value = sample["neo4j_empty" if empty else "neo4j_read"]
    language.interpret.return_value = sample["read_plan"]
    language.answer.return_value = sample["llm_empty_answer" if empty else "llm_answer"]
    graph.save_question.return_value = payload["message"]

    response = await client.post("/api/messages", json=submission)
    assert response.status_code == 200
    assert response.json() == payload
    graph.save_question.assert_called_once_with(
        submission, payload["message"]["response_text"], payload["message"]["result"]["rows"],
    )
    bootstrap = (await client.get("/api/bootstrap")).json()
    assert bootstrap["history"][-1] == payload["message"]
    graph.load_state.assert_called_once()


@pytest.mark.anyio
@pytest.mark.parametrize("refresh_failure", [None, {"code": "storage_unavailable", "message": "failing"},
                                             RuntimeError("private snapshot details")])
async def test_action_and_replay_or_snapshot_warning(client, ports, exchange, refresh_failure, caplog):
    graph, language = ports
    before = exchange["bootstrap"]["before_appointment"]
    output = exchange["ui_responses"]["appointment"]
    message = output["message"]
    submission = exchange["inputs"]["appointment"]
    graph.apply_write.return_value = message
    language.interpret.return_value = exchange["fixtures"]["appointment_plan"]
    fresh = {"graph": output["graph"], "history": [*before["history"], message]}
    graph.load_state.side_effect = [refresh_failure, fresh] if refresh_failure else [fresh]

    result = await client.post("/api/messages", json=submission)
    assert result.status_code == 200
    validate_contract("MessageResponse", result.json())
    if refresh_failure:
        assert result.json()["warning"]["code"] == "snapshot_refresh_failed"
        assert result.json()["message"] == message
        assert "private snapshot details" not in result.text + caplog.text
        denied = await client.post("/api/messages", json=exchange["inputs"]["question"])
        assert denied.status_code == 503
        assert denied.json()["error"]["code"] == "snapshot_unavailable"
        assert (await client.get("/api/bootstrap")).json() == fresh
    else:
        assert result.json() == output

    graph.find_message.return_value = message
    assert (await client.post("/api/messages", json=submission)).json() == output
    changed = await client.post("/api/messages", json={**submission, "text": "Другая отправка."})
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "request_id_conflict"
    graph.apply_write.assert_called_once()
    language.interpret.assert_called_once()


@pytest.mark.anyio
async def test_clarification_is_a_contract_422(client, ports, exchange):
    graph, language = ports
    language.interpret.return_value = exchange["fixtures"]["llm_insufficient"]
    result = await client.post("/api/messages", json=exchange["inputs"]["insufficient"])
    assert result.status_code == 422
    assert result.json()["error"] == {
        "code": "insufficient_input", "message": language.interpret.return_value["message"],
    }
    graph.execute_read.assert_not_called()
    graph.apply_write.assert_not_called()
    graph.save_question.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("exhausted", [False, True])
async def test_repair_result_or_exhaustion(client, ports, exchange, exhausted):
    graph, language = ports
    sample = exchange["fixtures"]
    language.interpret.return_value = sample["read_bad_syntax"]
    language.repair_read.return_value = sample["read_repaired"]
    graph.execute_read.side_effect = [sample["read_repair_error"]] * 3 if exhausted else [
        sample["read_repair_error"], sample["neo4j_read"],
    ]
    language.answer.return_value = sample["llm_answer"]
    graph.save_question.return_value = exchange["ui_responses"]["question"]["message"]
    response = await client.post("/api/messages", json=exchange["inputs"]["question"])
    if exhausted:
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "read_retry_exhausted"
        assert graph.execute_read.call_count == 3
        assert language.repair_read.call_count == 2
        graph.save_question.assert_not_called()
    else:
        assert response.status_code == 200
        assert graph.execute_read.call_args_list == [call(sample["read_bad_syntax"]), call(sample["read_repaired"])]
        language.repair_read.assert_called_once()


@pytest.mark.anyio
@pytest.mark.parametrize("source,code,status", [
    ("graph", "storage_unavailable", 503), ("read", "read_limit_exceeded", 422),
    ("write", "invalid_write_plan", 422), ("write", "commit_unknown", 503),
    ("language", "llm_unavailable", 502), ("language", "invalid_llm_response", 502),
    ("language", "context_limit_exceeded", 422), ("language", "llm_timeout", 504),
])
async def test_port_errors_keep_public_codes_and_hide_diagnostics(client, ports, exchange, source, code, status):
    graph, language = ports
    error = {"code": code, "message": "private-token C:\\internal\\adapter.py"}
    submitted = exchange["inputs"]["question"]
    if source == "graph":
        graph.find_message.return_value = error
    elif source == "read":
        language.interpret.return_value = exchange["fixtures"]["read_plan"]
        graph.execute_read.return_value = error
    elif source == "write":
        language.interpret.return_value = exchange["fixtures"]["appointment_plan"]
        graph.apply_write.return_value = error
        submitted = exchange["inputs"]["appointment"]
    else:
        language.interpret.return_value = error

    response = await client.post("/api/messages", json=submitted)
    assert response.status_code == status
    validate_contract("ErrorResponse", response.json())
    assert response.json()["error"]["code"] == code
    assert "private-token" not in response.text
    language.repair_read.assert_not_called()
    graph.save_question.assert_not_called()


@pytest.mark.anyio
async def test_bootstrap_unavailable_with_working_health(ports, exchange):
    graph, _ = ports
    state = exchange["bootstrap"]["empty"]
    error = {"code": "storage_unavailable", "message": "password=secret"}
    graph.load_state.side_effect = [error, error, state]
    app = create_app(BackendSettings(), graph_factory=lambda: nullcontext(graph))
    async with client_for(app) as client:
        assert (await client.get("/api/health")).status_code == 200
        failed = await client.get("/api/bootstrap")
        assert failed.status_code == 503
        assert failed.json()["error"]["code"] == "snapshot_unavailable"
        assert "secret" not in failed.text
        assert (await client.get("/api/bootstrap")).json() == state


@pytest.mark.anyio
async def test_unexpected_error_and_cors(ports, exchange, caplog):
    graph, language = ports
    origin = "http://localhost:5173"
    language.interpret.side_effect = RuntimeError("secret at C:\\private\\language.py")
    app = create_app(BackendSettings(cors_origins=(origin,)), graph_factory=lambda: nullcontext(graph),
                     language_factory=lambda: nullcontext(language))
    async with client_for(app) as client:
        preflight = {"Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "content-type"}
        allowed = await client.options("/api/messages", headers={**preflight, "Origin": origin})
        assert allowed.status_code == 200
        assert allowed.headers["access-control-allow-origin"] == origin
        denied = await client.options("/api/messages", headers={**preflight, "Origin": "https://other.invalid"})
        assert denied.status_code == 400
        assert "access-control-allow-origin" not in denied.headers
        bad = await client.post("/api/messages", content=b"{", headers={"Content-Type": "application/json", "Origin": origin})
        assert bad.status_code == 400
        assert bad.headers["access-control-allow-origin"] == origin
        unexpected = await client.post("/api/messages", json=exchange["inputs"]["question"], headers={"Origin": origin})
        assert unexpected.status_code == 500
        assert unexpected.headers["access-control-allow-origin"] == origin
        assert set(unexpected.json()) == {"detail"}
        assert "secret" not in unexpected.text + caplog.text
        assert "Traceback" not in unexpected.text
        graph.save_question.assert_not_called()


@pytest.mark.anyio
async def test_single_core_gives_409_while_health_remains_responsive(client, ports, exchange):
    graph, language = ports
    entered, release = Event(), Event()
    loop_thread = get_ident()

    def interpret(*args):
        assert get_ident() != loop_thread
        entered.set()
        assert release.wait(10)
        return exchange["fixtures"]["llm_insufficient"]

    language.interpret.side_effect = interpret
    first = asyncio.create_task(client.post("/api/messages", json=exchange["inputs"]["question"]))
    try:
        assert await asyncio.to_thread(entered.wait, 5)
        health = await asyncio.wait_for(client.get("/api/health"), 2)
        assert health.status_code == 200
        competing = await asyncio.wait_for(client.post("/api/messages", json=exchange["inputs"]["appointment"]), 2)
        assert competing.status_code == 409
        assert competing.json()["error"]["code"] == "request_in_progress"
    finally:
        release.set()
        assert (await first).status_code == 422
    graph.find_message.assert_called_once()
    graph.load_state.assert_called_once()


@pytest.mark.anyio
async def test_waiting_bootstrap_keeps_message_workers_available(client, ports, exchange):
    graph, language = ports
    entered, release = Event(), Event()
    limiter = current_default_thread_limiter()
    original_tokens = limiter.total_tokens
    tasks = []

    def interpret(*args):
        entered.set()
        assert release.wait(10)
        return exchange["fixtures"]["llm_insufficient"]

    language.interpret.side_effect = interpret
    limiter.total_tokens = 2
    try:
        first = asyncio.create_task(client.post("/api/messages", json=exchange["inputs"]["question"]))
        tasks.append(first)
        assert await asyncio.to_thread(entered.wait, 5)
        bootstrap = [asyncio.create_task(client.get("/api/bootstrap")) for _ in range(2)]
        tasks.extend(bootstrap)
        done, _ = await asyncio.wait(bootstrap, timeout=0.1)
        assert not done
        response = await asyncio.wait_for(client.post("/api/messages", json=exchange["inputs"]["appointment"]), 2)
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "request_in_progress"
    finally:
        release.set()
        limiter.total_tokens = original_tokens
        results = await asyncio.gather(*tasks)

    assert [response.status_code for response in results] == [422, 200, 200]
    assert all(response.json() == exchange["bootstrap"]["before_appointment"] for response in results[1:])
    graph.load_state.assert_called_once()


@pytest.mark.anyio
async def test_cancelling_client_wait_does_not_cancel_confirmed_write(client, ports, exchange):
    graph, language = ports
    started, release = Event(), Event()
    submission = exchange["inputs"]["appointment"]
    outcome = exchange["ui_responses"]["appointment"]
    saved = None

    def persist(*args):
        nonlocal saved
        started.set()
        assert release.wait(10)
        saved = outcome["message"]
        return saved

    language.interpret.return_value = exchange["fixtures"]["appointment_plan"]
    graph.apply_write.side_effect = persist
    graph.find_message.side_effect = lambda _: saved
    graph.load_state.return_value = {
        "graph": outcome["graph"], "history": [*exchange["bootstrap"]["before_appointment"]["history"], outcome["message"]],
    }

    pending = asyncio.create_task(client.post("/api/messages", json=submission))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
    finally:
        release.set()

    state = await asyncio.wait_for(client.get("/api/bootstrap"), 5)
    assert state.json()["history"][-1] == outcome["message"]
    assert (await client.post("/api/messages", json=submission)).json() == outcome
    graph.apply_write.assert_called_once()


@pytest.mark.anyio
async def test_default_language_is_disabled(ports, exchange):
    graph, _ = ports
    app = create_app(BackendSettings(), graph_factory=lambda: nullcontext(graph))
    async with client_for(app) as client:
        response = await client.post("/api/messages", json=exchange["inputs"]["question"])
        assert response.status_code == 502
        assert response.json()["error"]["code"] == "llm_unavailable"
        graph.execute_read.assert_not_called()
        graph.apply_write.assert_not_called()


def test_backend_configuration_uses_explicit_local_defaults_and_environment():
    assert load_backend_settings({}) == BackendSettings()
    settings = load_backend_settings({
        "BACKEND_HOST": "localhost", "BACKEND_PORT": "9001", "BACKEND_LANGUAGE_MODE": "demo",
        "BACKEND_CORS_ORIGINS": "http://localhost:5173, https://localhost:5174",
        "BACKEND_LOG_LEVEL": "warning", "BACKEND_ACCESS_LOG": "false",
    })
    assert settings == BackendSettings("localhost", 9001, ("http://localhost:5173", "https://localhost:5174"),
                                       "demo", "warning", False)


@pytest.mark.parametrize("key,value", [
    ("BACKEND_HOST", ""), ("BACKEND_PORT", "0"), ("BACKEND_PORT", "65536"), ("BACKEND_PORT", "not a port"),
    ("BACKEND_CORS_ORIGINS", "*"), ("BACKEND_CORS_ORIGINS", "http://localhost:5173/page"),
    ("BACKEND_CORS_ORIGINS", "http://user:password@localhost"), ("BACKEND_LANGUAGE_MODE", "real"),
    ("BACKEND_LOG_LEVEL", "verbose"), ("BACKEND_ACCESS_LOG", "maybe"),
])
def test_invalid_backend_settings_are_rejected(key, value):
    with pytest.raises(ValueError, match=key):
        load_backend_settings({key: value})


def test_demo_language_uses_contract_and_only_fixed_commands(exchange):
    adapter = DemoLanguage()
    question = exchange["inputs"]["question"]
    graph = {"nodes": [
        {"id": "pump", "type": "node", "labels": ["Denotate"], "properties": {"name": "Насос Н-101"}},
    ], "relationships": []}
    for text, kind in [(SHOW_PUMP, "read"), (COUNT_EVENTS, "read"), (ADD_RESERVE, "write"), ("Что?", "insufficient_input")]:
        result = adapter.interpret({**question, "text": text}, graph)
        validate_interpret_output(result)
        assert result["kind"] == kind
    request = {**question, "text": SHOW_PUMP}
    read = adapter.interpret(request, graph)
    repaired = adapter.repair_read(request, graph, read, {"code": "read_syntax", "message": "test"})
    validate_repair_read_output(repaired)
    assert repaired["kind"] == "insufficient_input"
    answer = adapter.answer(request, graph, read, [])
    validate_answer_output(answer)
    assert answer["selected_row_indices"] == []
