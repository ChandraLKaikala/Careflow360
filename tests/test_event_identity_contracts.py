"""Scheduled cohort reconciliation: offline contract for serverless SQL checks."""
import ast
from pathlib import Path
import re
from types import SimpleNamespace
import unittest

NOTEBOOK = Path(__file__).resolve().parents[1] / "src/notebooks/06_validate.py"

class EventIdentityContracts(unittest.TestCase):
    def run_check(self, counts, exists=True):
        calls = []
        def sql(statement, args):
            calls.append((statement, args))
            return SimpleNamespace(first=lambda: counts)
        spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda _: exists), sql=sql)
        tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
        func = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                    and node.name == "verify_stream_event_identity")
        scope = {"spark": spark, "re": re}
        exec(compile(ast.Module(body=[func], type_ignores=[]), "<event_identity>", "exec"), scope)
        result = scope[func.name]("workspace.bronze.adt", "workspace.silver.adt", "fixture")
        return result, calls

    def test_equal_identity_counts_accept(self):
        result, calls = self.run_check(dict(bronze_extra_ids=0, silver_extra_ids=0, bronze_only=0, silver_only=0))
        self.assertEqual(result, [])
        self.assertEqual(calls[0][1], {"prefix": "Pfixture-"})
        self.assertIn("SELECT * FROM b EXCEPT ALL SELECT * FROM s", calls[0][0])
        self.assertIn("SELECT * FROM s EXCEPT ALL SELECT * FROM b", calls[0][0])

    def test_substituted_key_equal_totals_fails(self):
        result, _ = self.run_check(dict(bronze_extra_ids=0, silver_extra_ids=0, bronze_only=1, silver_only=1))
        self.assertIn("Event identity mismatch", result[0])

    def test_duplicate_and_unavailable_fail(self):
        for counts in (dict(bronze_extra_ids=1, silver_extra_ids=0, bronze_only=0, silver_only=0),
                       dict(bronze_extra_ids=None, silver_extra_ids=0, bronze_only=0, silver_only=0), None):
            self.assertTrue(self.run_check(counts)[0])
        self.assertTrue(self.run_check(None, exists=False)[0])
        self.assertEqual(self.run_check(None, exists=False)[1], [])



class ScheduledPayloadTests(unittest.TestCase):
    def test_payload_substitutions_cannot_hide_behind_same_identity(self):
        import sqlite3

        views = ast.parse((NOTEBOOK.parent / "03_create_views.py").read_text(encoding="utf-8"))
        columns = ast.literal_eval(next(node.value for node in views.body if isinstance(node, ast.Assign)
                                         and node.targets[0].id == "PRESENTATION_COLUMNS"))
        tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
        func = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                    and node.name == "verify_stream_event_identity")
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("startswith", 2, lambda value, prefix: value.startswith(prefix))
            for stream, field in (("triage", "triage_acuity"), ("adt", "bed_id"),
                                  ("chief_complaints", "chief_complaint_raw"), ("vitals", "fall_detected"),
                                  ("vitals", "_source_file"), ("vitals", "_ingest_ts")):
                for layout in ("split", "unified"):
                    with self.subTest(stream=stream, field=field, layout=layout):
                        bronze, silver = (f"workspace.{layer}.{stream}" if layout == "split"
                                          else f"workspace.demo.{layer}_{stream}" for layer in ("bronze", "silver"))
                        for layer in ("bronze", "silver"):
                            db.execute(f"DROP TABLE IF EXISTS {layer}")
                            db.execute(f"CREATE TABLE {layer} ({','.join(columns[layer+'_'+stream])})")
                            db.execute(f"INSERT INTO {layer} (patient_id,encounter_id,event_id,event_ts) "
                                       "VALUES ('Pfixture-000001','encounter','event',123)")

                        def sql(statement, args):
                            # One unique event per side. SQLite EXCEPT is equivalent for this fixture.
                            query = statement.replace(bronze, "bronze").replace(silver, "silver")
                            return SimpleNamespace(first=lambda: db.execute(
                                query.replace("EXCEPT ALL", "EXCEPT"), args).fetchone())

                        spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda _: True), sql=sql)
                        scope = {"spark": spark, "re": re}
                        exec(compile(ast.Module(body=[func], type_ignores=[]), "<event_identity>", "exec"), scope)
                        check = scope[func.name]
                        self.assertEqual(check(bronze, silver, "fixture"), [])
                        db.execute(f"UPDATE silver SET {field}=1")
                        self.assertTrue(check(bronze, silver, "fixture"))
                        db.execute(f"UPDATE bronze SET {field}=1")
                        self.assertEqual(check(bronze, silver, "fixture"), [])


if __name__ == "__main__":
    unittest.main()
