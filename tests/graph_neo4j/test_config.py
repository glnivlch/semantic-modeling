from pathlib import Path

import pytest

from graph_neo4j.config import ConfigError, DEFAULT_SETTINGS, load_settings


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch):
    for key in DEFAULT_SETTINGS:
        monkeypatch.delenv(key, raising=False)


def test_loads_template_format_with_environment_precedence(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# Local settings\n"
        "NEO4J_USER=local-user\n"
        "NEO4J_PASSWORD=test=secret\n"
        "NEO4J_DATABASE=local-db\n"
        "OTHER_SETTING=ignored\n",
        encoding="utf-8-sig",
    )
    monkeypatch.setenv("NEO4J_DATABASE", "override-db")

    settings = load_settings(env_file)

    assert settings.uri == "bolt://127.0.0.1:7687"
    assert settings.user == "local-user"
    assert settings.password == "test=secret"
    assert settings.database == "override-db"
    assert settings.password not in repr(settings)


def test_process_environment_without_dotenv(tmp_path, monkeypatch):
    monkeypatch.setenv("NEO4J_PASSWORD", "test-secret")

    settings = load_settings(tmp_path / ".env")

    assert (settings.user, settings.database) == ("neo4j", "neo4j")
    assert settings.password == "test-secret"


def test_complete_environment_ignores_dotenv(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_bytes(b"\xff")
    for key, value in {**DEFAULT_SETTINGS, "NEO4J_PASSWORD": "test-secret"}.items():
        monkeypatch.setenv(key, value)

    assert load_settings(env_file).password == "test-secret"


@pytest.mark.parametrize("key", DEFAULT_SETTINGS)
def test_rejects_empty_environment_override(key, tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("NEO4J_PASSWORD=test-secret\n", encoding="utf-8")
    monkeypatch.setenv(key, " ")

    with pytest.raises(ConfigError, match=key):
        load_settings(env_file)


@pytest.mark.parametrize(
    "uri",
    [
        "http://localhost:7474",
        "bolt://",
        "bolt://localhost:0",
        "bolt://localhost:65536",
        "bolt://localhost:port",
        "bolt://[::1",
        "bolt://localhost/path",
        "bolt://user:uri-secret@localhost:7687",
    ],
)
def test_rejects_invalid_uri_without_echoing_credentials(uri, tmp_path, monkeypatch):
    monkeypatch.setenv("NEO4J_URI", uri)
    monkeypatch.setenv("NEO4J_PASSWORD", "test-secret")

    with pytest.raises(ConfigError, match="NEO4J_URI") as error:
        load_settings(tmp_path / ".env")

    assert uri not in str(error.value)
    assert "test-secret" not in str(error.value)


def test_reports_unreadable_dotenv_without_leaking_its_contents(tmp_path: Path):
    env_file = tmp_path / ".env"
    env_file.write_bytes(b"NEO4J_PASSWORD=test-secret\xff")

    with pytest.raises(ConfigError, match=r"\.env") as error:
        load_settings(env_file)

    assert "test-secret" not in str(error.value)
