from contextlib import contextmanager
import os
from pathlib import Path
from secrets import token_urlsafe
import subprocess
import sys
from time import monotonic, sleep
from uuid import uuid4

from neo4j.exceptions import ServiceUnavailable
import pytest

from graph_neo4j.config import Neo4jSettings
from graph_neo4j.connection import open_driver


ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture
def run_demo_cli():
    def run(settings):
        env = {
            **os.environ,
            "NEO4J_URI": settings.uri, "NEO4J_USER": settings.user,
            "NEO4J_PASSWORD": settings.password, "NEO4J_DATABASE": settings.database,
        }
        return subprocess.run(
            [sys.executable, "-B", "-X", "utf8", str(ROOT / "scripts" / "seed_neo4j_demo.py")],
            cwd=ROOT, env=env, capture_output=True, encoding="utf-8", timeout=60,
        )
    return run


def docker(*args, **kwargs):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True, timeout=60, **kwargs).stdout


@contextmanager
def _isolated_neo4j():
    name = f"semantic-modeling-neo4j-test-{uuid4().hex[:12]}"
    # Образ передаёт пароль в CLI Neo4j. Ведущий дефис воспринимается как флаг.
    password = "test_" + token_urlsafe(24)
    container_id = docker(
        "run", "--detach", "--rm", "--name", name,
        "--tmpfs", "/data", "--tmpfs", "/logs",
        "--publish", "127.0.0.1::7687", "--env", "NEO4J_AUTH",
        "neo4j:5.26.34-community-ubi10",
        env={**os.environ, "NEO4J_AUTH": f"neo4j/{password}"},
    ).strip()
    try:
        address = docker("port", container_id, "7687/tcp").strip()
        assert address.startswith("127.0.0.1:")
        settings = Neo4jSettings(f"bolt://{address}", "neo4j", password, "neo4j")
        with open_driver(settings) as driver:
            deadline = monotonic() + 60
            while True:
                try:
                    driver.verify_connectivity()
                    break
                except ServiceUnavailable:
                    if monotonic() >= deadline:
                        raise
                    sleep(1)
            yield settings, driver
    finally:
        docker("stop", container_id)


@pytest.fixture(scope="module")
def isolated_neo4j():
    with _isolated_neo4j() as server:
        yield server


@pytest.fixture
def fresh_neo4j():
    with _isolated_neo4j() as server:
        yield server
