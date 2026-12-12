"""Execute the report's actual SQL filters and encounter joins against isolated fixtures."""
import ast
from pathlib import Path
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
            db.execute("CREATE TABLE stored_predictions (patient_id,encounter_id,predicted_triage_acuity,model_version,model_run_id)")
            db.execute("CREATE TABLE stored_labels (patient_id,encounter_id,triage_acuity)")
            rows = [(1,1,2,"1","r"), (1,1,2,"1","r"), (2,1,3,"1","s"), (3,1,3,"1","r"),
                    (4,1,2,"1","r"), (4,1,3,"1","r"), (5,1,2,"1","r"), (5,1,2,"1","s")]
            db.executemany("INSERT INTO stored_predictions VALUES (?,?,?,?,?)", rows)
            db.executemany("INSERT INTO stored_labels VALUES (?,?,?)", [(1,1,2), (1,1,2), (2,1,2),
                           (3,1,3), (3,1,4), (4,1,2), (5,1,2)])
            for notebook in ("03_create_views.py", "04_train_triage_model.py"):
                query = report_query(notebook, "triage_model_quality").split("AS WITH ", 1)[1]
                query = "WITH " + query.replace("workspace.gold.triage_predictions", "stored_predictions").replace("workspace.gold.triage_training", "stored_labels")
                self.assertEqual(sorted(r[0] for r in db.execute(query)), [1,2,5])
            db.execute("CREATE TEMP VIEW quality AS " + query)
            agreement = report_query("04_train_triage_model.py", "triage_version_agreement")
            agreement = agreement.split(" AS\n", 1)[1].replace("workspace.gold.triage_model_quality", "quality")
            self.assertEqual(sorted(db.execute(agreement)), [("1", 1, 0.0, "s"), ("1", 1, 100.0, "r")])
