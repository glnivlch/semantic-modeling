"""Инициализировать схему графового хранилища Neo4j."""

from pathlib import Path
import sys

from neo4j.exceptions import AuthError, DriverError, Neo4jError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from graph_neo4j.config import ConfigError, load_settings
from graph_neo4j.connection import ServerVersionError, open_driver
from graph_neo4j.schema import SchemaError, initialize_schema


def main() -> int:
    try:
        settings = load_settings()
        with open_driver(settings) as driver:
            initialize_schema(driver, settings.database)
    except (ConfigError, ServerVersionError, SchemaError) as error:
        print(error, file=sys.stderr)
        return 1
    except AuthError:
        print("Neo4j отклонила данные для входа. Проверьте пользователя и пароль.", file=sys.stderr)
        return 1
    except (DriverError, Neo4jError) as error:
        print(
            f"Не удалось инициализировать схему ({type(error).__name__}). "
            "Проверьте подключение, данные и существующие ограничения Neo4j.",
            file=sys.stderr,
        )
        return 1

    print(f"Схема Neo4j проверена, БД {settings.database}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
