import json
from pathlib import Path
from unittest.mock import create_autospec

import pytest

from language import LanguageService, ModelClient


@pytest.fixture(scope="module")
def exchange_examples():
    path = Path(__file__).resolve().parents[2] / "docs" / "graph-exchange-fixtures.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture
def appointment_question(exchange_examples):
    return (
        exchange_examples["inputs"]["question"],
        exchange_examples["ui_responses"]["appointment"]["graph"],
    )


@pytest.fixture
def client():
    return create_autospec(ModelClient, instance=True, spec_set=True)


@pytest.fixture
def service(client):
    return LanguageService(client)
