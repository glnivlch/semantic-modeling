"""Проверить локальное подключение к Neo4j для модуля графа."""

from pathlib import Path
import sys

from neo4j.exceptions import AuthError, DriverError, Neo4jError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from graph_neo4j.config import ConfigError, load_settings
from graph_neo4j.connection import (
    EXPECTED_EDITION,
    EXPECTED_VERSION,
    ServerVersionError,
    open_driver,
    verify_server,
)


def main() -> int:
    try:
        settings = load_settings()
        with open_driver(settings) as driver:
            driver.verify_connectivity()
            with driver.session(database=settings.database) as session:
                value = session.run("RETURN 1 AS ok").single(strict=True)["ok"]
                verify_server(session)
    except (ConfigError, ServerVersionError) as error:
        print(error, file=sys.stderr)
        return 1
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

    if value != 1:
        print("Запрос RETURN 1 вернул неожиданный результат.", file=sys.stderr)
        return 1

    print(f"Neo4j {EXPECTED_VERSION} {EXPECTED_EDITION}, БД {settings.database}, RETURN 1 = {value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
