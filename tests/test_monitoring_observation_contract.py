"""Execute the report's actual SQL filters and encounter joins against isolated fixtures."""
import ast
from pathlib import Path
import re
import sqlite3
import unittest

ROOT = Path(__file__).resolve().parents[1]


def report_query(notebook, view):
    path = ROOT / "src/notebooks" / notebook
    names = dict(catalog="workspace", schema="gold", CATALOG="workspace", GOLD_SCHEMA="gold",
                 prediction_table="stored_predictions", source_table="stored_labels", numeric=["age"],
                 numeric_stack="'age',double(age)")
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.JoinedStr):
            first = node.values[0]
            if isinstance(first, ast.Constant) and "CREATE OR REPLACE VIEW" in first.value:
                expression = compile(ast.Expression(node), str(path), "eval")
                try:
                    statement = eval(expression, names)
                except NameError:
                    continue
                if f".{view}\n" in statement or f".{view} AS\n" in statement:
                    return statement
    raise AssertionError(f"Missing view {view}")


class MonitoringObservationContract(unittest.TestCase):
    def test_output_distribution_uses_unambiguous_valid_encounter_evidence(self):
        query = report_query("04_train_triage_model.py", "triage_output_distribution").split(" AS\n", 1)[1]
        # Spark allows GROUP BY ALL and count_if. Expand the group for the same
        # query to execute in SQLite and keep all validation expressions intact.
        query = query.replace("GROUP BY ALL", "GROUP BY feature_date,model_version,model_run_id,arrival_mode,sex,predicted_triage_acuity")
        query = query.replace("current_timestamp()", "CURRENT_TIMESTAMP")
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("isnan", 1, lambda value: value == "NaN")
            db.create_function("try_divide", 2, lambda top, bottom: top / bottom if bottom else None)
            class CountIf:
                def __init__(self):
                    self.count = 0
                def step(self, condition):
                    self.count += bool(condition)
                def finalize(self):
                    return self.count
            db.create_aggregate("count_if", 1, CountIf)
            db.execute("""CREATE TABLE stored_predictions (
                patient_id TEXT, encounter_id TEXT, feature_snapshot_ts TEXT, model_version TEXT,
                model_run_id TEXT, arrival_mode TEXT, sex TEXT, predicted_triage_acuity INT, raw_max_probability
            )""")
            db.executemany("INSERT INTO stored_predictions VALUES (?,?,?,?,?,?,?,?,?)", [
                ("p1", "e1", "2026-01-01", "1", "r", "walk", "F", 2, 0.8),
                ("p1", "e1", "2026-01-01", "1", "r", "walk", "F", 2, 0.8),
                ("p2", "e1", "2026-01-01", "1", "r", "walk", "F", 2, 1.1),
                ("p3", "e1", "2026-01-01", "1", "r", "walk", "F", 3, "NaN"),
                ("p4", "e1", "2026-01-01", "1", "r", "walk", "F", 99, 0.9),
                ("p5", "e1", "2026-01-01", "1", "r", "walk", "F", 2, 0.9),
                ("p5", "e1", "2026-01-01", "1", "r", "walk", "F", 4, 0.9),
                ("p6", "e1", "2026-01-01", "1", "r", "walk", "F", 3, 0.7),
                ("p6", "e1", "2099-01-01", "1", "r", "walk", "F", 3, 0.7),
                (" ", "e1", "2026-01-01", "1", "r", "walk", "F", 2, 0.8),
                ("p7", "e1", "2026-01-01", None, None, "walk", "F", 2, None),
                ("p8", "e1", "2026-01-01", "1", "other-r", "walk", "F", 2, 0.7),
            ])
            data = {(row["model_run_id"], row["predicted_triage_acuity"]): dict(row)
                    for row in db.execute(query)}
        self.assertEqual(set(data), {("r", 2), ("r", 3), ("other-r", 2), (None, 2)})
        for cls, expected in ((2, (2, 1, 0.8, 0.5)), (3, (2, 1, 0.7, 0.5))):
            row = data["r", cls]
            self.assertEqual(tuple(row[k] for k in ("encounters", "unknown_confidence", "mean_uncalibrated_probability",
                                                    "predicted_class_share")), expected)

    def test_timestamp_predicate_rejects_future_and_expired_rows(self):
        q = report_query("04_train_triage_model.py", "triage_feature_monitor")
        predicate = q.split("FROM stored_predictions WHERE ", 1)[1].split("), limits", 1)[0]
        predicate = predicate.replace("current_timestamp() - INTERVAL 28 DAYS", "72").replace("current_timestamp()", "100")
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE inputs (feature_snapshot_ts INTEGER)")
            db.executemany("INSERT INTO inputs VALUES (?)", [(None,), (71,), (72,), (100,), (101,)])
            self.assertEqual(db.execute("SELECT * FROM inputs WHERE " + predicate).fetchall(), [(72,), (100,)])

    def test_same_encounter_duplicates_conflicts_and_exact_lineage(self):
        with sqlite3.connect(":memory:") as db:
            db.create_function("struct", 2, lambda v, r: repr((v, r)))
            db.create_function("int", 1, int)
            db.execute("CREATE TABLE stored_predictions (patient_id TEXT,encounter_id TEXT,predicted_triage_acuity INT,model_version TEXT,model_run_id TEXT)")
            db.execute("CREATE TABLE stored_labels (patient_id TEXT,encounter_id TEXT,triage_acuity INT)")
            rows = [(1,1,2,"1","r"), (1,1,2,"1","r"), (2,1,3,"1","s"), (3,1,3,"1","r"),
                    (4,1,2,"1","r"), (4,1,3,"1","r"), (5,1,2,"1","r"), (5,1,2,"1","s")]
            db.executemany("INSERT INTO stored_predictions VALUES (?,?,?,?,?)", rows)
            db.executemany("INSERT INTO stored_labels VALUES (?,?,?)", [(1,1,2), (1,1,2), (2,1,2),
                           (3,1,3), (3,1,4), (4,1,2), (5,1,2)])
            for notebook in ("03_create_views.py", "04_train_triage_model.py"):
                query = report_query(notebook, "triage_model_quality").split("AS WITH ", 1)[1]
                query = "WITH " + query.replace("workspace.gold.triage_predictions", "stored_predictions").replace("workspace.gold.triage_training", "stored_labels")
                self.assertEqual(sorted(r[0] for r in db.execute(query)), ["2"])
            db.execute("CREATE TEMP VIEW quality AS " + query)
            agreement = report_query("04_train_triage_model.py", "triage_version_agreement")
            agreement = agreement.split(" AS\n", 1)[1].replace("workspace.gold.triage_model_quality", "quality")
            db.create_function("regexp", 2, lambda pattern, value: value is not None and bool(re.fullmatch(pattern, value)))
            agreement = agreement.replace(" AS STRING)", " AS TEXT)").replace(" RLIKE ", " REGEXP ")
            self.assertEqual(sorted(db.execute(agreement)), [("1", 1, 0.0, "s")])
