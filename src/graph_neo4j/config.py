"""Общие настройки Neo4j для приложения и команд запуска."""

from dataclasses import dataclass, field
import os
from pathlib import Path
from urllib.parse import urlsplit


DEFAULT_ENV_FILE = Path(__file__).resolve().parents[2] / ".env"
DEFAULT_SETTINGS = {
    "NEO4J_URI": "bolt://127.0.0.1:7687",
    "NEO4J_USER": "neo4j",
    "NEO4J_PASSWORD": "",
    "NEO4J_DATABASE": "neo4j",
}
DRIVER_SCHEMES = {"bolt", "bolt+s", "bolt+ssc", "neo4j", "neo4j+s", "neo4j+ssc"}


class ConfigError(ValueError):
    """Некорректная конфигурация Neo4j."""


@dataclass(frozen=True)
class Neo4jSettings:
    uri: str
    user: str
    password: str = field(repr=False)
    database: str


def load_settings(env_file: Path = DEFAULT_ENV_FILE) -> Neo4jSettings:
    """Загрузить настройки, отдавая приоритет окружению процесса."""
    settings = DEFAULT_SETTINGS.copy()
    environment = {key: os.environ[key] for key in settings if key in os.environ}
    if len(environment) < len(settings):
        try:
            lines = env_file.read_text(encoding="utf-8-sig").splitlines()
        except FileNotFoundError:
            lines = []
        except (OSError, UnicodeError):
            raise ConfigError("Не удалось прочитать локальный .env.") from None

        for line in lines:
            key, separator, value = line.partition("=")
            key = key.strip()
            if separator and key in settings:
                settings[key] = value.strip()

    settings.update(environment)

    missing = [key for key, value in settings.items() if not value.strip()]
    if missing:
        raise ConfigError(f"Заполните настройки Neo4j: {', '.join(missing)}.")

    uri = settings["NEO4J_URI"]
    try:
        parsed = urlsplit(uri)
        valid = (
            parsed.scheme in DRIVER_SCHEMES
            and bool(parsed.hostname)
            and parsed.username is None
            and not parsed.path
            and not parsed.fragment
            and parsed.port != 0
            and not any(character.isspace() for character in uri)
        )
    except ValueError:
        valid = False
    if not valid:
        raise ConfigError("Укажите корректный NEO4J_URI без учётных данных.")

    return Neo4jSettings(
        uri=uri,
        user=settings["NEO4J_USER"],
        password=settings["NEO4J_PASSWORD"],
        database=settings["NEO4J_DATABASE"],
    )
