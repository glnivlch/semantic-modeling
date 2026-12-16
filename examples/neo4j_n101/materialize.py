"""Неизменяемый эталон графа и полной истории прежней Н-101."""

from dataclasses import dataclass
import json

from graph_neo4j.messages import Message
from graph_neo4j.snapshot import Snapshot

from .input_data import DATA_DIR


@dataclass(frozen=True)
class DemoData:
    graph: Snapshot
    message: Message


def load_reference() -> DemoData:
    state = json.loads((DATA_DIR / "legacy_snapshot.json").read_text(encoding="utf-8"))
    (message,) = state["history"]
    return DemoData(state["graph"], message)
