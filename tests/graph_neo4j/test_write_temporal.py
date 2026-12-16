from datetime import date, datetime, timedelta
from itertools import product

import pytest

from graph_neo4j.write_temporal import StatePeriod, parse_temporal


@pytest.mark.parametrize("literal, expected", [
    ("2024-02-29", date(2024, 2, 29)), ("2024-02-29T23:59:58", datetime(2024, 2, 29, 23, 59, 58)),
])
def test_temporal_parser_preserves_input_precision(literal, expected):
    parsed = parse_temporal(literal)
    assert type(parsed) is type(expected)
    assert parsed == expected
    if isinstance(parsed, datetime):
        assert parsed.tzinfo is None


@pytest.mark.parametrize("value", [
    "2026-02-29", "2026-02-30T12:00:00", "2026-11-15T24:00:00", "2026-11-15T00:00:60",
    "2026-11-15 12:00:00", "2026-11-15T12:00", "2026-11-15T00:00:00Z", "2026-11-15T00:00:00+05:00",
    "2026-11-15T00:00:00.001", "20261115", "2026-11-15\n", "２０２６-１１-１５",
])
def test_temporal_parser_rejects_non_contract_or_invalid_calendar_values(value):
    with pytest.raises(ValueError):
        parse_temporal(value)


@pytest.mark.parametrize("start,end,reversed_period", [
    ("2026-12-16T12:00:00", "2026-12-16T11:59:59", True),
    ("2026-12-17", "2026-12-16", True),
    ("2026-12-17T00:00:00", "2026-12-16", True),
    ("2026-12-17", "2026-12-16T23:59:59", True),
    ("2026-12-16", "2026-12-16", False),
    ("2026-12-16T23:59:59", "2026-12-16", False),
    ("2026-12-16", "2026-12-16T00:00:00", False),
    ("2026-12-16T12:00:00", "2026-12-16T12:00:00", False),
    (None, "2026-12-16", False), ("2026-12-16", None, False),
])
def test_state_period_rejects_only_provably_reversed_bounds(start, end, reversed_period):
    assert StatePeriod.parse(start, end).is_reversed() is reversed_period


@pytest.mark.parametrize("left,right,overlap", [
    (("2026-12-16T10:00:00", "2026-12-16T11:00:00"), ("2026-12-16T11:00:00", "2026-12-16T12:00:00"), False),
    (("2026-12-16T10:00:00", "2026-12-16T11:00:00"), ("2026-12-16T12:00:00", "2026-12-16T13:00:00"), False),
    (("2026-12-16T10:00:00", "2026-12-16T11:00:00"), ("2026-12-16T10:59:59", "2026-12-16T12:00:00"), True),
    (("2026-12-16T10:00:00", "2026-12-16T14:00:00"), ("2026-12-16T11:00:00", "2026-12-16T13:00:00"), True),
    (("2026-12-16T10:00:00", "2026-12-16T14:00:00"), ("2026-12-16T11:00:00", "2026-12-16T11:00:00"), False),
    (("2026-12-16", "2026-12-18"), ("2026-12-17T00:00:00", "2026-12-18T00:00:00"), True),
    (("2026-12-16", "2026-12-17"), ("2026-12-17", "2026-12-18"), False),
    (("2026-12-16", "2026-12-18"), ("2026-12-17", "2026-12-19"), True),
    (("2026-12-16", "2026-12-16"), ("2026-12-16T10:00:00", "2026-12-16T11:00:00"), False),
    ((None, "2026-12-18"), ("2026-12-16", "2026-12-17"), False),
    (("2026-12-16", None), ("2026-12-16", "2026-12-17"), False),
])
def test_state_period_overlap_requires_a_guaranteed_nonempty_intersection(left, right, overlap):
    first, second = StatePeriod.parse(*left), StatePeriod.parse(*right)
    assert first.certainly_overlaps(second) is overlap
    assert second.certainly_overlaps(first) is overlap


def test_exact_intervals_match_discrete_half_open_reference():
    origin = datetime(2026, 12, 16, 11, 0)
    intervals = [(start, end) for start, end in product(range(5), repeat=2) if start <= end]
    for (a, b), (c, d) in product(intervals, repeat=2):
        left = StatePeriod(origin + timedelta(seconds=a), origin + timedelta(seconds=b))
        right = StatePeriod(origin + timedelta(seconds=c), origin + timedelta(seconds=d))
        assert left.certainly_overlaps(right) == bool(set(range(a, b)) & set(range(c, d)))
