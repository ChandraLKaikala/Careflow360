"""Exercise seasonal demand and saturated bed pools without generating live data."""
import ast
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from typing import NamedTuple
import unittest

from test_release_sequence_and_lifecycle import GENERATOR_PATH, nodes_from_source


WEEK = 7
STAY = timedelta(days=1)
SEASONS = (
    (datetime(2026, 7, 13, 8, tzinfo=timezone.utc), {"Emergency": 44, "ICU": 18}),
    (datetime(2026, 12, 7, 8, tzinfo=timezone.utc), {"Emergency": 108, "ICU": 54}),
)
RESERVED = {f"ED-{i:03d}" for i in range(1, 9)} | {f"ICU-{i:03d}" for i in range(1, 5)}


class Admission(NamedTuple):
    encounter: str
    department: str
    start: datetime
    end: datetime
    bed: str | None


def production_allocator():
    tree = ast.parse(GENERATOR_PATH.read_text(encoding="utf-8"))
    declaration = next(node for node in tree.body if isinstance(node, ast.Assign)
                       and ast.unparse(node.targets[0]) == "BED_POOLS")
    pools = ast.literal_eval(declaration.value)
    allocator = nodes_from_source(GENERATOR_PATH, {"BedAllocator"},
                                  {"datetime": datetime, "timezone": timezone})["BedAllocator"]
    return pools, allocator


def admissions_fixture(start, daily_arrivals, reserved=RESERVED):
    pools, allocator = production_allocator()
    beds = allocator(pools, reserved)
    rows = []
    for day in range(WEEK):
        arrival = start + timedelta(days=day)
        departure = arrival + STAY
        for department, count in daily_arrivals.items():
            for index in range(count):
                encounter = f"{arrival.date()}-{department}-{index}"
                rows.append(Admission(encounter, department, arrival, departure,
                                      beds.allocate(department, arrival, departure)))
    return rows


class SeasonalCapacityScenarios(unittest.TestCase):
    def test_winter_surge_preserves_boarding_and_capacity_by_department(self):
        summer, winter = [admissions_fixture(start, counts) for start, counts in SEASONS]
        self.assertEqual((len(summer), len(winter)), (434, 1134))
        self.assertEqual(len({row.encounter for row in [*summer, *winter]}), 1568)
        self.assertTrue(all(row.bed is not None for row in summer))
        daily = Counter((row.start.date(), row.department) for row in winter if row.bed is None)
        self.assertEqual(len(daily), 14)
        for day in range(WEEK):
            date = (SEASONS[1][0] + timedelta(days=day)).date()
            self.assertEqual(daily[date, "Emergency"], 36)
            self.assertEqual(daily[date, "ICU"], 18)
        self.assertEqual(sum(daily.values()), 378)
        occupied = defaultdict(list)
        for row in [*summer, *winter]:
            if row.bed is not None:
                self.assertNotIn(row.bed, RESERVED)
                occupied[row.bed].append(row)
        for bed, stays in occupied.items():
            for previous, next_stay in zip(stays, stays[1:]):
                self.assertLessEqual(previous.end, next_stay.start, bed)
        self.assertTrue(any(previous.end == next_stay.start for stays in occupied.values()
                            for previous, next_stay in zip(stays, stays[1:])))

    def test_fully_reserved_department_never_issues_a_bed_from_another_pool(self):
        pools, _ = production_allocator()
        prefix, size = pools["Emergency"]
        full_ed = {f"{prefix}-{i:03d}" for i in range(1, size + 1)}
        summer = admissions_fixture(*SEASONS[0], reserved=full_ed)
        for row in summer:
            if row.department == "Emergency":
                self.assertIsNone(row.bed)
            else:
                self.assertTrue(row.bed.startswith("ICU-"), row)
