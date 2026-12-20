"""The real maintenance query must prove receipts by configured landing path."""
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace
import unittest

from test_landing_backlog_path_identity import relative_path
from test_release_sequence_and_lifecycle import nodes_from_source

NOTEBOOK = Path(__file__).resolve().parents[1] / "src/notebooks/10_maintenance.py"
LANDING = "/Volumes/workspace/careflow360/landing/events"


class MaintenanceLandingIdentity(unittest.TestCase):
    def test_distinct_paths_require_exactly_one_committed_receipt_each(self):
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("regexp_extract", 3, relative_path)
            db.create_function("endswith", 2, lambda path, ending: path.endswith(ending))
            db.execute("CREATE TABLE landing_fixture(path TEXT)")
            db.execute("CREATE TABLE receipts(path TEXT, commit_time INTEGER, ingestion_state TEXT)")
            root_path = f"{LANDING}/adt/same.json"
            nested_path = f"{LANDING}/adt/nested/events/adt/same.json"
            foreign_path = f"/Volumes/foreign/sandbox/landing/events/adt/same.json"
            db.execute("INSERT INTO landing_fixture VALUES (?)", (root_path,))
            db.execute("INSERT INTO receipts VALUES (?, 99, 'INGESTED')", (foreign_path,))

            def query(statement):
                stream = re.search(r"bronze_(\w+)", statement).group(1)
                adapted = re.sub(r"cloud_files_state\(TABLE\([^)]*\)\)", "receipts", statement)
                adapted = re.sub(r"read_files\([^)]*\)", "landing_fixture", adapted)
                adapted = adapted.replace("current_timestamp()", "100")
                adapted = adapted.replace("COUNT_IF(commit_time IS NULL OR",
                                          "SUM(CASE WHEN commit_time IS NULL OR").replace(
                    "ingestion_state <> 'INGESTED')", "ingestion_state <> 'INGESTED' THEN 1 ELSE 0 END)")
                if stream != "adt":
                    return SimpleNamespace(first=lambda: {"files": 1, "pending": 0})
                return SimpleNamespace(first=lambda: db.execute(adapted).fetchone())

            scope = nodes_from_source(NOTEBOOK, {"input_backlog"}, {
                "spark": SimpleNamespace(sql=query), "catalog": "workspace",
                "PIPELINE": "workspace.careflow360", "pipeline_schema": "careflow360",
                "landing_volume": "landing",
            })
            check = scope["input_backlog"]
            self.assertEqual(check()["adt"], 1)
            db.execute("INSERT INTO receipts VALUES (?, 101, 'INGESTED')", (f"file://{root_path}",))
            self.assertEqual(check()["adt"], 1)
            db.execute("UPDATE receipts SET commit_time = 100 WHERE commit_time = 101")
            self.assertEqual(check()["adt"], 0)
            db.execute("INSERT INTO landing_fixture VALUES (?)", (nested_path,))
            self.assertEqual(check()["adt"], 1)
            db.execute("INSERT INTO receipts VALUES (?, 99, 'INGESTED')", (f"dbfs:{nested_path}",))
            self.assertEqual(check()["adt"], 0)
            db.execute("INSERT INTO receipts VALUES (?, NULL, 'INGESTED')", (nested_path,))
            self.assertEqual(check()["adt"], 1)
            db.execute("INSERT INTO landing_fixture VALUES (?)", (nested_path,))
            self.assertEqual(check()["adt"], 2)
