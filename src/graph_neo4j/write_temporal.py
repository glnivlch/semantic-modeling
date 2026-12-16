"""Разбор даты и местного времени из плана записи ревизии 2."""

from dataclasses import dataclass
from datetime import date, datetime
import re


_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_LOCAL_DATETIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}")


def parse_temporal(value: str) -> date | datetime:
    if _DATE.fullmatch(value):
        return date.fromisoformat(value)
    if _LOCAL_DATETIME.fullmatch(value):
        return datetime.fromisoformat(value)
    raise ValueError("Expected an ISO date or local date-time to the second")


@dataclass(frozen=True)
class StatePeriod:
    start: date | datetime | None
    end: date | datetime | None

    @classmethod
    def parse(cls, start: str | None, end: str | None) -> "StatePeriod":
        return cls(parse_temporal(start) if start is not None else None, parse_temporal(end) if end is not None else None)

    def is_reversed(self) -> bool:
        return _certainly_before(self.end, self.start)

    def certainly_overlaps(self, other: "StatePeriod") -> bool:
        # Четыре строгих сравнения доказывают, что более поздний старт
        # предшествует более раннему концу при любой допустимой точности.
        return all(_certainly_before(start, end) for start in (self.start, other.start) for end in (self.end, other.end))


def _certainly_before(first: date | datetime | None, second: date | datetime | None) -> bool:
    if first is None or second is None:
        return False
    if isinstance(first, datetime) and isinstance(second, datetime):
        return first < second
    first_day = first.date() if isinstance(first, datetime) else first
    second_day = second.date() if isinstance(second, datetime) else second
    return first_day < second_day
