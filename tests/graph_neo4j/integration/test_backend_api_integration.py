from contextlib import asynccontextmanager
import os
from uuid import uuid4

import httpx
import pytest

from backend_api import create_app
from backend_api.config import BackendSettings
from backend_api.demo_language import ADD_RESERVE, COUNT_EVENTS, PUMP_NAME, RESERVE_NAME, SHOW_PUMP
from graph_neo4j.contract import validate_contract
from graph_neo4j.schema import initialize_schema


pytestmark = [
    pytest.mark.anyio,
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@asynccontextmanager
async def client_for(app):
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            yield client


@pytest.fixture
def api_database(fresh_neo4j, monkeypatch):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    monkeypatch.setenv("NEO4J_URI", settings.uri)
    monkeypatch.setenv("NEO4J_USER", settings.user)
    monkeypatch.setenv("NEO4J_PASSWORD", settings.password)
    monkeypatch.setenv("NEO4J_DATABASE", settings.database)
    return settings


def submission(text):
    return {"request_id": str(uuid4()), "text": text, "client_timestamp": "2026-11-16T11:31:00"}


def checked_json(response, status, definition):
    assert response.status_code == status, response.text
    result = response.json()
    validate_contract(definition, result)
    return result


async def test_demo_http_scenario_persists_results_across_app_restart(api_database, run_demo_cli):
    seed = run_demo_cli(api_database)
    assert seed.returncode == 0, seed.stderr
    settings = BackendSettings(language_mode="demo")
    app = create_app(settings)

    async with client_for(app) as client:
        assert (await client.get("/api/health")).json() == {"status": "ok"}
        before = checked_json(await client.get("/api/bootstrap"), 200, "Bootstrap")
        pump, = [
            node for node in before["graph"]["nodes"]
            if node["labels"] == ["Denotate"] and node["properties"]["name"] == PUMP_NAME
        ]
        question = submission(f"  {SHOW_PUMP}\n")
        asked = checked_json(await client.post("/api/messages", json=question), 200, "MessageResponse")
        message = asked["message"]
        assert set(asked) == {"message"}
        assert message["kind"] == "question"
        assert (message["request_id"], message["text"], message["timestamp"]) == (
            question["request_id"], question["text"], question["client_timestamp"],
        )
        assert message["result"]["rows"] == [{"pump": pump}]
        assert (await client.post("/api/messages", json=question)).json() == asked
        after_question = checked_json(await client.get("/api/bootstrap"), 200, "Bootstrap")
        assert after_question == {**before, "history": [*before["history"], message]}

        counted = checked_json(await client.post("/api/messages", json=submission(COUNT_EVENTS)), 200, "MessageResponse")
        event_count = sum(
            edge["relationship_type"] == "EVENT" and pump["id"] in (edge["from"], edge["to"])
            for edge in before["graph"]["relationships"]
        )
        assert counted["message"]["result"]["rows"] == [{"event_count": event_count}]
        assert str(event_count) in counted["message"]["response_text"]

        action = submission(ADD_RESERVE)
        written = checked_json(await client.post("/api/messages", json=action), 200, "MessageResponse")
        assert written["message"]["kind"] == "action"
        reserve, = [
            node for node in written["graph"]["nodes"]
            if node["labels"] == ["Denotate"] and node["properties"]["name"] == RESERVE_NAME
        ]
        assert reserve["id"] not in {node["id"] for node in before["graph"]["nodes"]}
        assert (await client.post("/api/messages", json=action)).json() == written
        conflict = checked_json(
            await client.post("/api/messages", json={**action, "client_timestamp": "2026-11-16T11:32:00"}),
            409, "ErrorResponse",
        )
        assert conflict["error"]["code"] == "request_id_conflict"

        for text in ("А он что сделал?", ADD_RESERVE):
            clarification = checked_json(await client.post("/api/messages", json=submission(text)), 422, "ErrorResponse")
            assert clarification["error"]["code"] == "insufficient_input"
        saved = checked_json(await client.get("/api/bootstrap"), 200, "Bootstrap")
        assert saved == {
            "graph": written["graph"],
            "history": [*before["history"], message, counted["message"], written["message"]],
        }

    assert not hasattr(app.state, "core")
    async with client_for(create_app(settings)) as reopened:
        assert checked_json(await reopened.get("/api/bootstrap"), 200, "Bootstrap") == saved
        assert (await reopened.post("/api/messages", json=action)).json() == written
        assert (await reopened.get("/api/bootstrap")).json() == saved


async def test_demo_http_on_empty_neo4j_reports_missing_pump(api_database):
    async with client_for(create_app(BackendSettings(language_mode="demo"))) as client:
        empty = checked_json(await client.get("/api/bootstrap"), 200, "Bootstrap")
        assert empty == {"graph": {"nodes": [], "relationships": []}, "history": []}
        messages = []
        for text in (SHOW_PUMP, COUNT_EVENTS):
            output = checked_json(await client.post("/api/messages", json=submission(text)), 200, "MessageResponse")
            message = output["message"]
            assert message["result"]["rows"] == []
            assert "не найден" in message["response_text"]
            messages.append(message)
        response = await client.post("/api/messages", json=submission(ADD_RESERVE))
        clarification = checked_json(response, 422, "ErrorResponse")
        assert clarification["error"]["code"] == "insufficient_input"
        assert (await client.get("/api/bootstrap")).json() == {**empty, "history": messages}
