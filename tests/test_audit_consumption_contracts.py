"""Behavioral regression fixtures for encounter counts and release asset checks.

SQLite evaluates the aggregate expressions from the actual dashboard/Genie
documents. It does not certify the Databricks dashboard renderer or Genie.
"""
import ast
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
import unittest


ROOT = Path(__file__).resolve().parents[1]


def dashboard_dataset(name):
    document = json.loads((ROOT / "dashboards/careflow_hospital_operations.json").read_text())
    return next(item["config"] for item in document["datasets"] if item["name"] == name)


class ConsumptionGrainTests(unittest.TestCase):
    def test_arrival_encounters_do_not_count_repeated_triage_events(self):
        expression = next(item["expr"] for item in dashboard_dataset("patient_arrivals")["measures"]
                          if item["name"] == "encounters")
        with sqlite3.connect(":memory:") as db:
            db.create_function("struct", -1, lambda *values: json.dumps(values))
            db.execute("CREATE TABLE triage(patient_id TEXT,encounter_id TEXT)")
            db.executemany("INSERT INTO triage VALUES(?,?)", [("p1", "e1"), ("p1", "e1"), ("p1", "e2")])
            self.assertEqual(db.execute("SELECT " + expression + " FROM triage").fetchone()[0], 2)

    def test_prediction_distribution_counts_return_visits(self):
        measures = dashboard_dataset("prediction_distribution")["measures"]
        with sqlite3.connect(":memory:") as db:
            db.create_function("struct", -1, lambda *values: json.dumps(values))
            db.execute("CREATE TABLE predictions(patient_id TEXT,encounter_id TEXT,predicted_triage_acuity INTEGER)")
            db.executemany("INSERT INTO predictions VALUES(?,?,?)", [
                ("p1", "e1", 3), ("p1", "e2", 3), ("p2", "e3", 3),
            ])
            result = db.execute("SELECT " + measures[0]["expr"] + " FROM predictions").fetchone()[0]
            self.assertEqual(result, 3, "Historical encounter predictions must include a returning patient's visits")
        self.assertEqual(measures[0]["name"], "encounters")

    def test_genie_alert_measure_is_active_and_join_fanout_safe(self):
        document = json.loads((ROOT / "extensions/genie/careflow_space.json").read_text())
        measures = document["instructions"]["sql_snippets"]["measures"]
        measure = next(item for item in measures if item["display_name"] == "Alert patient count")
        expression = "".join(measure["sql"]).replace("workspace.careflow360_gold.patient_360.", "")
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE patients(patient_id TEXT,is_currently_admitted BOOLEAN,latest_operational_alert_flag BOOLEAN)")
            db.executemany("INSERT INTO patients VALUES(?,?,?)", [
                ("p1", True, True), ("p1", True, True), ("p2", False, True), ("p3", True, False),
            ])
            self.assertEqual(db.execute("SELECT " + expression + " FROM patients").fetchone()[0], 1)
            db.execute("DELETE FROM patients")
            self.assertEqual(db.execute("SELECT " + expression + " FROM patients").fetchone()[0], 0)

    def test_genie_join_cardinality_matches_actual_dataset_grains(self):
        document = json.loads((ROOT / "extensions/genie/careflow_space.json").read_text())
        relationships = {item["right"]["identifier"].rsplit(".", 1)[1]: "".join(item["sql"])
                         for item in document["instructions"]["join_specs"]}
        self.assertIn("FROM_RELATIONSHIP_TYPE_ONE_TO_MANY", relationships["triage_training"])
        self.assertIn("FROM_RELATIONSHIP_TYPE_ONE_TO_ONE", relationships["live_alerts"])


class ReleaseAssetTests(unittest.TestCase):
    def check_assets(self, layout, *, missing=False):
        target = ("workspace.careflow360_silver.event_rejections" if layout == "split"
                  else "workspace.careflow360.silver_event_rejections")
        parameters = {"layout": layout, "allow_missing_expected_values": "true"}
        widgets = SimpleNamespace(text=lambda name, value, *_: parameters.setdefault(name, value),
                                  get=lambda name: parameters[name])
        spark = SimpleNamespace(
            sql=lambda _: SimpleNamespace(first=lambda: {"c": "workspace"}),
            catalog=SimpleNamespace(tableExists=lambda name: name != target if missing else True),
            table=lambda name: SimpleNamespace(limit=lambda _: SimpleNamespace(count=lambda: 0 if name == target else 1)),
        )
        source = ROOT / "src/notebooks/06_validate.py"
        tree = ast.parse(source.read_text())
        # Execute the real parameter and required-asset checks only; leave
        # runtime Spark transformations and later aggregate checks separate.
        boundary = next(node.lineno for node in tree.body if isinstance(node, ast.If)
                        and ast.unparse(node.test) == "spark.catalog.tableExists(triage)")
        selected = [node for node in tree.body if node.lineno < boundary
                    and not (isinstance(node, ast.ImportFrom) and node.module == "pyspark.sql")]
        scope = {"spark": spark, "dbutils": SimpleNamespace(widgets=widgets)}
        exec(compile(ast.Module(body=selected, type_ignores=[]), str(source), "exec"), scope)
        return target, scope

    def test_missing_rejection_evidence_blocks_each_layout(self):
        for layout in ("split", "unified"):
            with self.subTest(layout=layout):
                target, result = self.check_assets(layout, missing=True)
                self.assertIn(f"MISSING TABLE: {target}", result["errors"])

    def test_zero_rejections_is_valid_for_each_layout(self):
        for layout in ("split", "unified"):
            with self.subTest(layout=layout):
                target, result = self.check_assets(layout)
                self.assertIn(target, result["required"])
                self.assertEqual(result["errors"], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
