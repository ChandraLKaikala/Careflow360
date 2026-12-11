"""Exercise the report's actual category aggregation on isolated event-window fixtures."""
import sqlite3
import unittest
from pathlib import Path


class CategoricalInputs(unittest.TestCase):
    def test_new_missing_sparse_and_different_model_lineages(self):
        report = (Path(__file__).resolve().parents[1] / "sql/monitor_triage_categorical_drift.sql").read_text(encoding="utf-8")
        _, aggregation = report.split("), categories AS (", 1)
        query = "WITH categories AS (" + aggregation
        with sqlite3.connect(":memory:") as db:
            db.create_function("try_divide", 2, lambda x, y: x / y if y else None)
            db.execute("CREATE TABLE observations (is_recent INT, model_version TEXT, model_run_id TEXT, feature TEXT, raw_value TEXT)")
            db.executemany("INSERT INTO observations VALUES (?,?,?,?,?)", [
                *((0, "19", "a", "arrival_mode", "walk") for _ in range(50)),
                *((1, "19", "a", "arrival_mode", " ambulance ") for _ in range(49)),
                (1, "19", "a", "arrival_mode", " "),
                (1, "20", "b", "arrival_mode", "walk"),
            ])
            results = {(row[0], row[3]): row[4:] for row in db.execute(query)}
        self.assertEqual(results["19", "walk"], (0, 50, 50, 50, 0, 1, -1))
        self.assertEqual(results["19", "ambulance"], (49, 0, 50, 50, .98, 0, .98))
        self.assertEqual(results["19", None], (1, 0, 50, 50, .02, 0, .02))
        self.assertEqual(results["20", "walk"], (1, 0, 1, 0, 1, None, None))
