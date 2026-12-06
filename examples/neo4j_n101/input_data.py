"""Входные данные примера в формате графового порта ревизии 2."""

from dataclasses import dataclass
import json
from pathlib import Path


DATA_DIR = Path(__file__).with_name("data")


@dataclass(frozen=True)
class DemoInput:
    submission: dict
    plan: dict


def load_input() -> DemoInput:
    submission = json.loads((DATA_DIR / "submission.json").read_text(encoding="utf-8"))
    plan = json.loads((DATA_DIR / "write_plan.json").read_text(encoding="utf-8"))
    return DemoInput(submission, plan)
