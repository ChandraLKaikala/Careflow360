"""Execute the production forecast input joins, including duplicate historical days."""
from datetime import date, timedelta
from pathlib import Path
import sqlite3
import unittest


VIEWS = Path(__file__).resolve().parents[1] / "src/notebooks/03_create_views.py"
UTC_DATE = "CAST(convert_timezone(current_timezone(), 'UTC', current_timestamp()) AS DATE)"
OBSERVED_DAY = "CAST(convert_timezone(current_timezone(), 'UTC', max(observed_at)) AS DATE)"


class IssuanceInputs(unittest.TestCase):
    def forecast(self, snapshots, clock="2026-12-10"):
        source = VIEWS.read_text(encoding="utf-8")
        query = "WITH daily AS (" + source.split(" WITH daily AS (", 1)[1].split(
            " SELECT origin_day,target_day,department,method,forecast_beds", 1)[0]
        query += " SELECT occupied_beds, trailing, weekday FROM captured"
        query = query.replace("{observed}", "fixture").replace("DATE '{capture_day}'", "'2026-12-10'")
        query = query.replace(UTC_DATE, ":utc_day").replace(OBSERVED_DAY, "date(max(observed_at))")
        query = query.replace("CURRENT_TIMESTAMP()", "'2026-12-10 02:00:00'")
        with sqlite3.connect(":memory:") as db:
            db.create_function("date_add", 2, lambda d, n: str(date.fromisoformat(d) + timedelta(days=n)))
            db.create_function("date_sub", 2, lambda d, n: str(date.fromisoformat(d) - timedelta(days=n)))
            db.execute("""CREATE TABLE fixture(
                department TEXT, snapshot_day TEXT, occupied_beds INTEGER, capacity INTEGER, observed_at TEXT
            )""")
            db.executemany("INSERT INTO fixture VALUES ('ICU', ?, ?, 40, ?)", [
                (day, beds, measured[0] if measured else f"{day} 01:00:00")
                for day, beds, *measured in snapshots
            ])
            return db.execute(query, {"utc_day": clock}).fetchall()

    def test_exact_days_and_midnight(self):
        rows = [("2026-12-04", 9), ("2026-12-08", 3), ("2026-12-09", 6), ("2026-12-10", 12)]
        self.assertEqual(self.forecast(rows), [(12, 7, 9)])
        self.assertEqual(self.forecast(rows, clock="2026-12-11"), [])

    def test_ambiguous_or_invalid_days_do_not_supply_lags(self):
        rows = [("2026-12-04", 41), ("2026-12-09", 6), ("2026-12-09", 6), ("2026-12-10", 12)]
        self.assertEqual(self.forecast(rows), [(12, None, None)])
        self.assertEqual(self.forecast(rows + [("2026-12-10", 12)]), [])

    def test_absent_wrong_day_and_future_observation_times_do_not_supply_forecast(self):
        for observed_at in (None, "2026-12-09 01:00:00", "2026-12-10 03:00:00"):
            with self.subTest(observed_at=observed_at):
                self.assertEqual(self.forecast([("2026-12-10", 12, observed_at)]), [])

    def test_only_valid_unique_source_evidence_produces_errors(self):
        source = VIEWS.read_text(encoding="utf-8")
        query = source.split("MERGE INTO {errors} t USING (", 1)[1].split(") s ON", 1)[0]
        query = query.replace("{forecasts}", "forecasts").replace("{observed}", "observations")
        query = query.replace(UTC_DATE, "current_date()").replace(OBSERVED_DAY, "date(max(observed_at))")
        query = query.replace("CURRENT_TIMESTAMP()", "'2026-12-10 02:00:00'")
        query = query.replace("current_date()", "'2026-12-10'")
        with sqlite3.connect(":memory:") as db:
            db.create_function("date_add", 2, lambda d, n: str(date.fromisoformat(d) + timedelta(days=n)))
            db.create_function("try_divide", 2, lambda a, b: a / b if b else None)
            db.execute("""CREATE TABLE observations(
                department TEXT, snapshot_day TEXT, occupied_beds INTEGER, capacity INTEGER, observed_at TEXT
            )""")
            db.execute("""CREATE TABLE forecasts(
                origin_day TEXT, target_day TEXT, department TEXT, method TEXT, forecast_beds FLOAT
            )""")
            db.executemany("INSERT INTO observations VALUES (?, '2026-12-10', ?, ?, ?)", [
                ("ICU", 9, 10, "2026-12-10 01:00:00"),
                ("Emergency", 5, 10, "2026-12-10 01:00:00"),
                ("Emergency", 5, 10, "2026-12-10 01:00:00"),
                ("Telemetry", 12, 10, "2026-12-10 01:00:00"),
                ("Medical", 8, 10, "2026-12-10 03:00:00"),
                ("Surgical", 8, 10, "2026-12-09 01:00:00"),
                ("Observation", 8, 10, None),
            ])
            db.executemany("INSERT INTO forecasts VALUES ('2026-12-09', '2026-12-10', ?, 'persistence', 7)", [
                (d,) for d in ("ICU", "Emergency", "Telemetry", "Medical", "Surgical", "Observation")
            ])
            db.executemany("INSERT INTO forecasts VALUES (?, ?, 'ICU', ?, ?)", [
                ("2026-12-09", "2026-12-10", "same_weekday", 3),
                ("2026-12-09", "2026-12-10", "same_weekday", 5),
                ("2026-12-09", "2026-12-10", "trailing_three_days", 11),
                ("2026-12-08", "2026-12-10", "persistence", 3),
                ("2026-12-09", "2026-12-10", "unexpected", 3),
            ])
            self.assertEqual(db.execute(query).fetchall(), [
                ("2026-12-09", "2026-12-10", "ICU", "persistence", 7.0, 9, 10, 2.0, 1),
            ])
