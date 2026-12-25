"""Execute the bounded forecast query against immutable census fixtures."""
from datetime import date, timedelta
from pathlib import Path
import sqlite3
import unittest


REPORT = Path(__file__).resolve().parents[1] / "sql/evaluate_occupancy_horizons.sql"


class OccupancyHorizonReport(unittest.TestCase):
    def forecast(self, snapshots):
        query = (REPORT.read_text(encoding="utf-8").replace("workspace.careflow360_gold.department_daily_occupancy", "census")
                 .replace("current_date()", "fixture_day()").replace("current_timestamp()", "fixture_clock()"))
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("fixture_day", 0, lambda: "2026-12-10")
            db.create_function("fixture_clock", 0, lambda: "2026-12-10 12:00:00")
            db.create_function("date_add", 2, lambda day, days: str(date.fromisoformat(day) + timedelta(days=days)))
            db.create_function("date_sub", 2, lambda day, days: str(date.fromisoformat(day) - timedelta(days=days)))
            db.create_function("to_date", 1, lambda value: value[:10] if value else None)
            db.execute("CREATE TABLE census(snapshot_day TEXT, department TEXT, observed_at TEXT, occupied_beds INTEGER, capacity INTEGER)")
            db.executemany("INSERT INTO census VALUES (?,?,?,?,?)", snapshots)
            return [dict(row) for row in db.execute(query)]

    def test_exact_targets_and_persistence_ignore_future_observations(self):
        values = [("2026-12-03", "ICU", "2026-12-03 02:00:00", 8, 40),
                  ("2026-12-04", "ICU", "2026-12-04 02:00:00", 0, 40),
                  ("2026-12-09", "ICU", "2026-12-09 02:00:00", 23, 40),
                  ("2026-12-10", "ICU", "2026-12-10 13:00:00", 9, 40)]
        origins = [row for row in self.forecast(values) if row["origin_day"] == "2026-12-03"]
        self.assertEqual([r["horizon_days"] for r in origins], [1, 3, 7])
        self.assertEqual([r["forecast_beds"] for r in origins], [8, 8, 8])
        self.assertEqual([r["actual_beds"] for r in origins], [0, None, None])
        self.assertEqual([r["absolute_error_beds"] for r in origins], [8, None, None])
        self.assertEqual([r["target_status"] for r in origins], ["OBSERVED", "UNAVAILABLE_TARGET", "AWAITING_TARGET"])

    def test_invalid_duplicate_and_out_of_window_rows_do_not_supply_targets(self):
        values = [("2026-12-03", "ICU", "2026-12-03 02:00:00", 8, 40),
                  ("2026-12-04", "ICU", "2026-12-04 02:00:00", 4, 40),
                  ("2026-12-04", "ICU", "2026-12-04 03:00:00", 4, 40),
                  ("2026-12-06", "ICU", "2026-12-06 02:00:00", 41, 40),
                  ("2026-12-05", "ICU", "2026-12-06 02:00:00", 7, 40),
                  ("2026-09-11", "ICU", "2026-09-11 02:00:00", 7, 40)]
        report = self.forecast(values)
        self.assertEqual(len(report), 3)
        self.assertTrue(all(r["origin_day"] == "2026-12-03" and r["actual_beds"] is None for r in report))

    def test_targets_with_unreviewed_department_capacity_cannot_score(self):
        values = [("2026-12-03", "ICU", "2026-12-03 02:00:00", 8, 40),
                  ("2026-12-04", "ICU", "2026-12-04 02:00:00", 7, 80)]
        rows = self.forecast(values)
        self.assertEqual(len(rows), 3)
        self.assertIsNone(rows[0]["actual_beds"])
