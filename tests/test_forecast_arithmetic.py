from test_prospective_pair_integrity import evaluate
import sqlite3
import unittest

class ForecastArithmetic(unittest.TestCase):
    def test_inconsistent_errors_and_wrong_target_are_not_evaluable(self):
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
              CREATE TABLE department_occupancy_errors(origin_day TEXT,target_day TEXT,department TEXT,method TEXT,
                 actual_beds REAL,capacity REAL,forecast_beds REAL,absolute_error REAL,high_occupancy INT);
              INSERT INTO department_occupancy_errors VALUES
              ('2026-12-01','2026-12-02','ED','persistence',8,10,7,1,1),
              ('2026-12-01','2026-12-02','ED','trailing_three_days',8,10,6,2,1),
              ('2026-12-01','2026-12-02','ED','same_weekday',8,10,6,0,1),
              ('2026-12-01','2026-12-02','LAB','same_weekday',8,10,6,2,0),
              ('2026-12-01','2026-12-02','LAB','persistence',8,10,7,1,1),
              ('2026-12-01','2026-12-03','ED','persistence',8,10,7,1,1),
              ('2026-12-01','2026-12-03','ED','same_weekday',8,10,6,2,1);
            """)
            rows = evaluate(db)
        self.assertEqual(rows, [("ED", "trailing_three_days", 1, 1, 2.0, 1.0, -2.0, "OBSERVED")])
