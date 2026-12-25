"""Exercise the notebook with synthetic rows, simulated AI calls and a Delta receipt."""
import contextlib
import io
import pathlib
import re
import sqlite3
from types import SimpleNamespace
import unittest


NOTEBOOK = pathlib.Path(__file__).resolve().parents[1] / "src/notebooks/11_classify_synthetic_complaints.py"
TARGET = "workspace.careflow360_gold.chief_complaint_categories"


class ComplaintEnrichment(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("CREATE TABLE categories(chief_complaint_clean TEXT, clinical_category TEXT)")
        self.db.execute("CREATE TABLE complaints(chief_complaint_clean TEXT, source TEXT)")
        self.calls = []
        self.merge_counts = []
        self.before_merge = lambda: None
        self.receipt = lambda updates: {"num_updated_rows": updates}
        self.output = io.StringIO()
        self.db.create_function("array", -1, lambda *args: "labels")
        self.db.create_function("ai_classify", 2, self.classify)

    def classify(self, key, labels):
        self.calls.append(key)
        return {"case00": None, "case01": "unexpected"}.get(key, "general")

    def seed(self, rows):
        keys = [(f"case{i:02}",) for i in range(rows)]
        self.db.executemany("INSERT INTO categories VALUES (?, 'unclassified')", keys)
        self.db.executemany("INSERT INTO complaints VALUES (?, 'careflow360_synthetic')", keys)

    def sql(self, query, args=None):
        query = query.replace(TARGET, "categories").replace("workspace.careflow360_silver.chief_complaints", "complaints").strip()
        if not query.startswith("MERGE"):
            rows = self.db.execute(query, args or {}).fetchall()
            return SimpleNamespace(first=lambda: rows[0] if rows else None, collect=lambda: rows)
        self.before_merge()
        # Execute the real bounded source through SQLite's CTE syntax for VALUES.
        source, condition = query.split(") s ON ", 1)
        source = source.split("USING (", 1)[1]
        values = re.search(r"FROM \(VALUES (.*?)\) AS v\((.*?)\)", source, re.S)
        if values:
            source = f"WITH v({values[2]}) AS (VALUES {values[1]}) " + source.replace(values[0], "FROM v")
        match, update = condition.split("WHEN MATCHED AND ")
        update = update.split("THEN UPDATE")[0]
        result = self.db.execute(
            f"UPDATE categories AS t SET clinical_category=s.label FROM ({source}) s WHERE {match} AND {update}",
            args or {},
        )
        self.merge_counts.append(result.rowcount)
        return SimpleNamespace(first=lambda: self.receipt(result.rowcount))

    def execute(self):
        widgets = SimpleNamespace(text=lambda *args: None,
                                  get=lambda key: {"catalog": "workspace", "gold_schema": "careflow360_gold", "silver_schema": "careflow360_silver"}[key])
        env = {"spark": self, "dbutils": SimpleNamespace(widgets=widgets)}
        with contextlib.redirect_stdout(self.output):
            exec(compile(NOTEBOOK.read_text(), str(NOTEBOOK), "exec"), env)
        return env["classification_summary"]

    def test_bound_invalid_results_and_backlog(self):
        self.seed(54)
        self.db.execute("INSERT INTO categories VALUES (' ', 'unclassified')")
        self.assertEqual(self.execute(), {"attempted": 50, "updated": 48, "unresolved": 2, "backlog": 6, "withheld_unverified": 0})
        self.assertEqual(len(self.calls), 50)
        self.assertEqual(self.merge_counts, [48])
        self.assertNotIn("case", self.output.getvalue())
        self.assertEqual(self.execute(), {"attempted": 6, "updated": 4, "unresolved": 2, "backlog": 2, "withheld_unverified": 0})

    def test_empty_and_already_classified_skip_merge(self):
        self.db.execute("INSERT INTO categories VALUES ('existing', 'cardiac')")
        self.db.execute("INSERT INTO complaints VALUES ('existing', 'careflow360_synthetic')")
        self.assertEqual(self.execute(), dict.fromkeys(["attempted", "updated", "unresolved", "backlog", "withheld_unverified"], 0))
        self.assertFalse(self.calls)
        self.assertFalse(self.merge_counts)

    def test_duplicate_arriving_after_preflight_cannot_be_classified(self):
        self.seed(3)
        self.before_merge = lambda: self.db.execute("INSERT INTO categories VALUES ('case02','unclassified')")
        with self.assertRaisesRegex(RuntimeError, "Ambiguous synthetic complaint keys"):
            self.execute()
        self.assertEqual(self.merge_counts, [0])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM categories WHERE clinical_category='general'").fetchone()[0], 0)

    def test_competing_update_is_never_credited_or_overwritten(self):
        self.seed(3)
        self.before_merge = lambda: self.db.execute("UPDATE categories SET clinical_category='cardiac' WHERE chief_complaint_clean='case02'")
        self.assertEqual(self.execute(), {"attempted": 3, "updated": 0, "unresolved": 2, "backlog": 2, "withheld_unverified": 0})
        self.assertEqual(self.db.execute("SELECT clinical_category FROM categories WHERE chief_complaint_clean='case02'").fetchone()[0], "cardiac")

    def test_missing_and_invalid_post_commit_rows_are_not_successes(self):
        for change in ["DELETE FROM categories", "UPDATE categories SET clinical_category=NULL"]:
            with self.subTest(change=change):
                self.db.execute("DELETE FROM categories")
                self.seed(3)
                self.before_merge = lambda: self.db.execute(change)
                with self.assertRaisesRegex(RuntimeError, "missing inputs|Inconsistent synthetic"):
                    self.execute()
                self.assertNotIn("Synthetic complaint classification:", self.output.getvalue())

    def test_missing_or_inconsistent_merge_receipt_cannot_claim_success(self):
        self.seed(3)
        for count in [None, -1, True, 2]:
            with self.subTest(count=count):
                self.db.execute("UPDATE categories SET clinical_category='unclassified'")
                self.receipt = lambda updates: {"num_updated_rows": count}
                with self.assertRaisesRegex(RuntimeError, "MERGE"):
                    self.execute()


    def test_unverified_or_mixed_provenance_never_reaches_ai(self):
        self.seed(3)
        self.db.execute("INSERT INTO categories VALUES ('foreign', 'unclassified')")
        self.db.execute("INSERT INTO complaints VALUES ('foreign', 'external_upload')")
        self.db.execute("INSERT INTO complaints VALUES ('case02', NULL)")
        summary = self.execute()
        self.assertNotIn("foreign", self.calls)
        self.assertNotIn("case02", self.calls)
        self.assertEqual(summary["attempted"], 2)
        self.assertEqual(summary["withheld_unverified"], 2)

    def test_source_provenance_change_before_merge_cannot_be_written(self):
        self.seed(3)
        self.before_merge = lambda: self.db.execute("INSERT INTO complaints VALUES ('case02', 'external_upload')")
        with self.assertRaisesRegex(RuntimeError, "provenance"):
            self.execute()
        self.assertEqual(self.db.execute("SELECT clinical_category FROM categories WHERE chief_complaint_clean='case02'").fetchone()[0], "unclassified")
