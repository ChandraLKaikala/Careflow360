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
              ('2026-12-01','2026-12-02','Emergency','persistence',64,80,63,1,1),
              ('2026-12-01','2026-12-02','Emergency','trailing_three_days',64,80,62,2,1),
              ('2026-12-01','2026-12-02','Emergency','same_weekday',64,80,62,0,1),
              ('2026-12-01','2026-12-02','ICU','same_weekday',40,40,38,2,0),
              ('2026-12-01','2026-12-02','ICU','persistence',40,40,39,1,1),
              ('2026-12-01','2026-12-03','Emergency','persistence',64,80,63,1,1),
              ('2026-12-01','2026-12-03','Emergency','same_weekday',64,80,62,2,1);
            """)
            # Conflicting targets share the insert-only issue key. Neither
            # target is certifiable until the conflict is removed.
            self.assertEqual(evaluate(db), [(None,None,None,0,None,None,None,"NO_ELIGIBLE_MATCHES")])
            db.execute("DELETE FROM department_occupancy_errors WHERE target_day='2026-12-03'")
            rows = evaluate(db)
        self.assertEqual(rows, [("Emergency", "trailing_three_days", 1, 1, 2.0, 1.0, -2.0, "OBSERVED")])
