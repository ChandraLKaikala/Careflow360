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

if __name__ == "__main__":
    unittest.main()
