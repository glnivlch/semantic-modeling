"""Загрузить демонстрационный граф Н-101 или показать его план."""

import argparse
import json
from pathlib import Path
import sys

from neo4j.exceptions import DriverError, Neo4jError

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]

from examples.neo4j_n101.input_data import load_input
from examples.neo4j_n101.temporary_seed import DemoConflictError, seed_demo
from graph_neo4j.config import ConfigError, load_settings
from graph_neo4j.connection import ServerVersionError, open_driver
from graph_neo4j.schema import SchemaError


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Загрузить демонстрационный граф Н-101 в Neo4j.")
    parser.add_argument("--print-plan", action="store_true", help="вывести Submission и WritePlan без подключения к БД")
    args = parser.parse_args(argv)
    example = load_input()
    if args.print_plan:
        print(json.dumps({"submission": example.submission, "plan": example.plan}, ensure_ascii=False, indent=2))
        return 0

    try:
        settings = load_settings()
        with open_driver(settings) as driver:
            created = seed_demo(driver, settings.database, example)
    except (ConfigError, ServerVersionError, SchemaError, DemoConflictError) as error:
        print(error, file=sys.stderr)
        return 1
    except (DriverError, Neo4jError) as error:
        print(f"Не удалось загрузить Н-101 ({type(error).__name__}). Проверьте подключение и схему.", file=sys.stderr)
        return 1

    if created:
        print("Демонстрационный граф Н-101 загружен.")
    else:
        print("Демонстрационный граф Н-101 уже загружен, совпадение проверено.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
