"""Проверить локальное подключение к Neo4j для модуля графа."""

import os
from pathlib import Path
import sys

from neo4j import GraphDatabase
from neo4j.exceptions import AuthError, DriverError, Neo4jError


EXPECTED_VERSION = "5.26.34"
EXPECTED_EDITION = "community"
DEFAULT_SETTINGS = {
    "NEO4J_URI": "bolt://127.0.0.1:7687",
    "NEO4J_USER": "neo4j",
    "NEO4J_PASSWORD": "",
    "NEO4J_DATABASE": "neo4j",
}
ENV_FILE = Path(__file__).resolve().parents[1] / ".env"


def load_settings() -> dict[str, str]:
    """Взять значения из окружения и локального .env в формате .env.example."""
    settings = DEFAULT_SETTINGS.copy()
    if ENV_FILE.is_file():
        for line in ENV_FILE.read_text(encoding="utf-8-sig").splitlines():
            key, separator, value = line.partition("=")
            key = key.strip()
            if separator and key in settings:
                settings[key] = value.strip()

    for key in settings:
        settings[key] = os.environ.get(key, settings[key])
    return settings


def main() -> int:
    try:
        settings = load_settings()
    except (OSError, UnicodeError):
        print("Не удалось прочитать локальный .env.", file=sys.stderr)
        return 1

    missing = [key for key, value in settings.items() if not value]
    if missing:
        print(f"Заполните настройки Neo4j: {', '.join(missing)}.", file=sys.stderr)
        return 1

    database = settings["NEO4J_DATABASE"]
    auth = (settings["NEO4J_USER"], settings["NEO4J_PASSWORD"])
    try:
        with GraphDatabase.driver(settings["NEO4J_URI"], auth=auth) as driver:
            driver.verify_connectivity()
            with driver.session(database=database) as session:
                value = session.run("RETURN 1 AS ok").single(strict=True)["ok"]
                server = session.run(
                    "CALL dbms.components() YIELD versions, edition "
                    "RETURN versions[0] AS version, edition"
                ).single(strict=True)
    except AuthError:
        print("Neo4j отклонила данные для входа. Проверьте пользователя и пароль.", file=sys.stderr)
        return 1
    except (DriverError, Neo4jError) as error:
        print(
            f"Проверка Neo4j завершилась ошибкой ({type(error).__name__}). "
            "Проверьте контейнер, NEO4J_URI и NEO4J_DATABASE.",
            file=sys.stderr,
        )
        return 1

    version, edition = server["version"], server["edition"]
    if (version, edition) != (EXPECTED_VERSION, EXPECTED_EDITION):
        print(
            f"Ожидалась Neo4j {EXPECTED_VERSION} {EXPECTED_EDITION}, "
            f"получена {version} {edition}.",
            file=sys.stderr,
        )
        return 1
    if value != 1:
        print("Запрос RETURN 1 вернул неожиданный результат.", file=sys.stderr)
        return 1

    print(f"Neo4j {version} {edition}, БД {database}, RETURN 1 = {value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
