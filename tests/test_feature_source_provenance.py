"""Exercise the deployed combined-feature time expressions."""
import ast
from pathlib import Path
import sqlite3
import unittest


class FeatureSourceTimes(unittest.TestCase):
    def test_combined_event_times_and_unknown_ingestion(self):
        src = (Path(__file__).resolve().parents[1] / "src/notebooks/04_train_triage_model.py").read_text(encoding="utf-8")
        exprs = {}
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "alias":
                base = node.func.value
                if isinstance(base, ast.Call) and isinstance(base.func, ast.Attribute) and base.func.attr == "expr":
                    exprs[node.args[0].value] = base.args[0].value
        q = "SELECT " + ", ".join(exprs[k] for k in ("feature_snapshot_ts", "feature_inputs_ingested_at"))
        with sqlite3.connect(":memory:") as db:
            db.create_function("greatest", 2, lambda a, b: max(x for x in (a, b) if x is not None))
            db.execute("CREATE TABLE events(triage_ts INT, latest_vital_ts INT, intake_ingested_at INT, _ingest_ts INT)")
            db.executemany("INSERT INTO events VALUES (?, ?, ?, ?)", [(10, 4, 12, 20), (4, 10, 20, 12), (4, 10, None, 12)])
            self.assertEqual(db.execute(q + " FROM events").fetchall(), [(10, 20), (10, 20), (10, None)])
