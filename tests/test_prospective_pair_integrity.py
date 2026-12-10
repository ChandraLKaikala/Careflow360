"""Prospective report must not inflate matched evidence through duplicate keys."""
import sqlite3
from pathlib import Path
import unittest

SQL = Path(__file__).resolve().parents[1] / "sql/evaluate_prospective_occupancy.sql"

class ProspectivePairs(unittest.TestCase):
    def test_duplicate_and_disagreeing_actuals_are_excluded(self):
        with sqlite3.connect(":memory:") as db:
            db.execute("""CREATE TABLE errors (
                origin_day text, target_day text, department text, method text,
                high_occupancy int, absolute_error real, forecast_beds real,
                actual_beds int, capacity int)""")
            rows = [
                ("2026-10-01","2026-10-02","ICU","persistence",0,1,6,5,10),
                ("2026-10-01","2026-10-02","ICU","alternative",0,2,7,5,10),
                ("2026-10-02","2026-10-03","ICU","persistence",0,1,6,5,10),
                ("2026-10-02","2026-10-03","ICU","alternative",0,2,7,5,10),
                ("2026-10-02","2026-10-03","ICU","alternative",0,2,7,5,10),
                ("2026-10-03","2026-10-04","ICU","persistence",0,1,6,5,10),
                ("2026-10-03","2026-10-04","ICU","alternative",0,2,8,6,10),
            ]
            db.executemany("INSERT INTO errors VALUES (?,?,?,?,?,?,?,?,?)", rows)
            query = SQL.read_text().replace("workspace.careflow360_gold.department_occupancy_errors", "errors")
            results = db.execute(query.replace("date_add(origin_day, 1)", "date(origin_day, '+1 day')")).fetchall()
            alternative = next(row for row in results if row[1] == "alternative")
            self.assertEqual(alternative[3], 1)
            self.assertEqual(alternative[4:7], (2.0, 1.0, 2.0))

if __name__ == "__main__":
    unittest.main()
