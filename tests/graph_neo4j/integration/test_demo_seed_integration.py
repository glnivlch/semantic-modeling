import json
import os

import pytest

from examples.neo4j_n101 import temporary_seed
from examples.neo4j_n101.input_data import load_input
from examples.neo4j_n101.materialize import materialize
from graph_neo4j.connection import open_driver
from graph_neo4j.schema import initialize_schema


pytestmark = [
    pytest.mark.neo4j_integration,
    pytest.mark.skipif(os.environ.get("RUN_NEO4J_INTEGRATION") != "1", reason="Docker integration is opt-in"),
]


def test_seed_rolls_back_then_repeats_and_reopens(fresh_neo4j, monkeypatch, run_demo_cli):
    settings, driver = fresh_neo4j
    example = load_input()
    initialize_schema(driver, settings.database)
    insert = temporary_seed._insert_demo

    def fail_after_writes(*args):
        insert(*args)
        raise RuntimeError("forced rollback")

    with monkeypatch.context() as patch:
        patch.setattr(temporary_seed, "_insert_demo", fail_after_writes)
        with pytest.raises(RuntimeError, match="forced rollback"):
            temporary_seed.seed_demo(driver, settings.database, example)
    with driver.session(database=settings.database) as session:
        assert session.run("MATCH (n) RETURN count(n) AS total").single()["total"] == 0

    for text in ("Н-101 загружен", "совпадение проверено"):
        result = run_demo_cli(settings)
        assert result.returncode == 0, result.stderr
        assert text in result.stdout

    with open_driver(settings) as reopened:
        assert temporary_seed.seed_demo(reopened, settings.database, example) is False
        with reopened.session(database=settings.database) as session:
            rows = session.run("MATCH (m:Message) RETURN m.result_json AS result").single(strict=True)
            assert json.loads(rows["result"]) == materialize(example).message["result"]
            session.run("MATCH (n:Denotate {name: 'Насос Н-101'}) SET n.name = 'Изменённый насос'").consume()

        with pytest.raises(temporary_seed.DemoConflictError):
            temporary_seed.seed_demo(reopened, settings.database, example)
        with reopened.session(database=settings.database) as session:
            assert session.run("MATCH (n:Denotate {name: 'Изменённый насос'}) RETURN count(n) AS total").single()["total"] == 1


def test_seed_refuses_foreign_data(fresh_neo4j, run_demo_cli):
    settings, driver = fresh_neo4j
    initialize_schema(driver, settings.database)
    with driver.session(database=settings.database) as session:
        session.run("CREATE (:Foreign {name: 'Existing data'})").consume()

    result = run_demo_cli(settings)
    assert result.returncode == 1
    assert "Загрузка отменена" in result.stderr
    with driver.session(database=settings.database) as session:
        assert session.run("MATCH (n) RETURN labels(n) AS labels, n.name AS name").data() == [
            {"labels": ["Foreign"], "name": "Existing data"},
        ]
