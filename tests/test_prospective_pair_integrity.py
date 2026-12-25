"""Prospective report must not inflate matched evidence through duplicate keys."""
from datetime import date
import re
import sqlite3
from pathlib import Path
import unittest

SQL = Path(__file__).resolve().parents[1] / "sql/evaluate_prospective_occupancy.sql"

def evaluate(db, **params):
    query = SQL.read_text(encoding="utf-8").replace("workspace.careflow360_gold.", "")
    query = query.replace("date_add(origin_day, 1)", "date(origin_day, '+1 day')")
    query = query.replace("CAST(convert_timezone(current_timezone(), 'UTC', current_timestamp()) AS DATE)",
                          "date('2026-12-10')")
    query = re.sub(r"try_cast\((:\w+) AS DATE\)", r"date(\1)", query)
    db.create_function("datediff", 2, lambda end, start:
                       (date.fromisoformat(end) - date.fromisoformat(start)).days if end and start else None)
    return db.execute(query, {"holdout_start": "2026-10-02", "holdout_end": "2026-12-09",
                              "registered_on": "2026-10-01", **params}).fetchall()


class ProspectivePairs(unittest.TestCase):
    def test_duplicate_and_disagreeing_actuals_are_excluded(self):
        with sqlite3.connect(":memory:") as db:
            db.execute("""CREATE TABLE department_occupancy_errors (
                origin_day text, target_day text, department text, method text,
                high_occupancy int, absolute_error real, forecast_beds real,
                actual_beds int, capacity int)""")
            rows = [
                ("2026-10-01","2026-10-02","ICU","persistence",0,1,6,5,40),
                ("2026-10-01","2026-10-02","ICU","trailing_three_days",0,2,7,5,40),
                ("2026-10-02","2026-10-03","ICU","persistence",0,1,6,5,40),
                ("2026-10-02","2026-10-03","ICU","trailing_three_days",0,2,7,5,40),
                ("2026-10-02","2026-10-03","ICU","trailing_three_days",0,2,7,5,40),
                ("2026-10-03","2026-10-04","ICU","persistence",0,1,6,5,40),
                ("2026-10-03","2026-10-04","ICU","trailing_three_days",0,2,8,6,40),
            ]
            db.executemany("INSERT INTO department_occupancy_errors VALUES (?,?,?,?,?,?,?,?,?)", rows)
            db.executemany("INSERT INTO department_occupancy_errors VALUES (?,?,?,?,?,?,?,?,?)", [
                ("2026-10-01","2026-10-02","ICU","same_weekday",0,0,5,5,40),
                ("2026-10-01","2026-10-02","ICU","unrecognized",0,0,5,5,40),
                ("2026-09-30","2026-10-01","ICU","persistence",0,0,5,5,40),
                ("2026-09-30","2026-10-01","ICU","trailing_three_days",0,0,5,5,40),
            ])
            results = evaluate(db)
            self.assertEqual(results, [
                ("ICU", "same_weekday", 0, 1, 0.0, 1.0, 0.0, "OBSERVED"),
                ("ICU", "trailing_three_days", 0, 1, 2.0, 1.0, 2.0, "OBSERVED"),
            ])
            for params, expected in [
                ({"registered_on": "2026-10-02"}, "INVALID_WINDOW"),
                ({"holdout_start": "bad"}, "INVALID_WINDOW"),
                ({"holdout_end": "2027-01-01"}, "INVALID_WINDOW"),
                ({"holdout_end": "2026-12-11"}, "AWAITING_WINDOW_END"),
                ({"holdout_start": "2026-10-05"}, "NO_ELIGIBLE_MATCHES"),
            ]:
                with self.subTest(params=params):
                    self.assertEqual(evaluate(db, **params),
                                     [(None, None, None, 0, None, None, None, expected)])


class ProspectiveSettingEvidence(unittest.TestCase):
    def test_differs_from_valid_warehouse_capacity_cannot_certify(self):
        with sqlite3.connect(":memory:") as db:
            db.execute("""CREATE TABLE department_occupancy_errors (
                origin_day text,target_day text,department text,method text,high_occupancy int,
                absolute_error real,forecast_beds real,actual_beds int,capacity int)""")
            for department, capacity in (("ICU",80),(" ICU",40),("Other",80)):
                for method in ("persistence","same_weekday"):
                    db.execute("INSERT INTO department_occupancy_errors VALUES (?,?,?,?,?,?,?,?,?)",
                               ("2026-10-01","2026-10-02",department,method,0,0,5,5,capacity))
            self.assertEqual(evaluate(db), [(None,None,None,0,None,None,None,"NO_ELIGIBLE_MATCHES")])


    def test_issued_identity_cannot_hide_behind_a_different_target(self):
        for target in (None, "2026-10-03", "2027-01-01", "2026-09-01"):
            with self.subTest(target=target), sqlite3.connect(":memory:") as db:
                self.seed(db)
                db.execute("INSERT INTO department_occupancy_errors VALUES ('2026-10-01',?,'ICU','persistence',0,0,5,5,40)", (target,))
                self.assertEqual(evaluate(db)[0][-1], "NO_ELIGIBLE_MATCHES")

    def seed(self, db):
        db.execute("""CREATE TABLE department_occupancy_errors (
            origin_day text,target_day text,department text,method text,high_occupancy int,
            absolute_error real,forecast_beds real,actual_beds int,capacity int)""")
        for method in ("persistence", "same_weekday", "trailing_three_days"):
            db.execute("INSERT INTO department_occupancy_errors VALUES ('2026-10-01','2026-10-02','ICU',?,0,0,5,5,40)", (method,))
        self.assertEqual(len(evaluate(db)), 2)

    def test_forecast_values_must_be_possible_for_the_issuing_method(self):
        for method in ("persistence", "same_weekday", "trailing_three_days"):
            with self.subTest(method=method), sqlite3.connect(":memory:") as db:
                self.seed(db)
                db.execute("UPDATE department_occupancy_errors SET forecast_beds=5.5, absolute_error=0.5 WHERE method=?", (method,))
                self.assertEqual(len([r for r in evaluate(db) if r[-1]=="OBSERVED"]), 0 if method=="persistence" else 1)
        with sqlite3.connect(":memory:") as db:
            self.seed(db)
            db.execute("UPDATE department_occupancy_errors SET forecast_beds=16.0/3, absolute_error=1.0/3 WHERE method='trailing_three_days'")
            self.assertEqual(len(evaluate(db)), 2)


if __name__ == "__main__":
    unittest.main()
