import pathlib
import sqlite3
import unittest

class ForecastArithmetic(unittest.TestCase):
    def test_inconsistent_errors_and_wrong_target_are_not_evaluable(self):
        sql = (pathlib.Path(__file__).resolve().parents[1] / "sql/evaluate_prospective_occupancy.sql").read_text()
        sql = sql.replace("workspace.careflow360_gold.", "").replace("date_add(origin_day, 1)", "date(origin_day, '+1 day')")
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
              CREATE TABLE department_occupancy_errors(origin_day TEXT,target_day TEXT,department TEXT,method TEXT,
                 actual_beds REAL,capacity REAL,forecast_beds REAL,absolute_error REAL,high_occupancy INT);
              INSERT INTO department_occupancy_errors VALUES
              ('2026-12-01','2026-12-02','ED','persistence',8,10,7,1,1),
              ('2026-12-01','2026-12-02','ED','valid',8,10,6,2,1),
              ('2026-12-01','2026-12-02','ED','bad_error',8,10,6,0,1),
              ('2026-12-01','2026-12-02','ED','bad_flag',8,10,6,2,0),
              ('2026-12-01','2026-12-03','ED','persistence',8,10,7,1,1),
              ('2026-12-01','2026-12-03','ED','bad_target',8,10,6,2,1);
            """)
            rows = db.execute(sql).fetchall()
        self.assertEqual([row[1] for row in rows],["persistence","valid"])
        self.assertEqual(rows[1][3:],(1,2.0,1.0,-2.0))
