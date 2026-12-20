"""Execute the production backlog SQL against nested and foreign path fixtures."""
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace
import unittest

from test_release_sequence_and_lifecycle import nodes_from_source

SOURCE = Path(__file__).resolve().parents[1] / "src/notebooks/01_generate_sample_data.py"
ROOT = "/Volumes/workspace/careflow360/landing/events"


def relative_path(path, pattern, group):
    match = re.search(pattern, path)
    return match.group(group) if match else ""


class LandingBacklogIdentity(unittest.TestCase):
    def test_nested_same_name_and_foreign_receipts_cannot_hide_pending_files(self):
        visible = [f"dbfs:{ROOT}/adt/same.json", f"dbfs:{ROOT}/adt/nested/events/adt/same.json",
                   f"dbfs:{ROOT}/adt/other.json"]
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("regexp_extract", 3, relative_path)
            db.create_function("startswith", 2, lambda text, prefix: prefix is not None and text.startswith(prefix))
            db.create_function("current_clock", 0, lambda: 100)
            db.execute("CREATE TABLE landing_fixture(path TEXT)")
            db.execute("CREATE TABLE accepted(_source_file TEXT)")
            db.execute("CREATE TABLE receipts(path TEXT, commit_time INTEGER, ingestion_state TEXT DEFAULT 'INGESTED')")
            db.executemany("INSERT INTO landing_fixture VALUES (?)", [(path,) for path in visible])
            db.execute("INSERT INTO accepted VALUES (?)", (f"file:{ROOT}/adt/same.json",))
            db.executemany("INSERT INTO receipts(path,commit_time) VALUES (?,?)", [
                ("file:/Volumes/other/schema/landing/events/adt/other.json", 99),
                (f"dbfs:/Volumes/other/schema/landing/alias{ROOT}/adt/other.json", 99),
            ])

            def query(statement, args=None):
                adapted = (statement.replace("current_timestamp()", "current_clock()").replace(f"read_files('{ROOT}/adt/', format => 'binaryFile')", "landing_fixture")
                           .replace("cloud_files_state(TABLE(`workspace`.`careflow360`.`bronze_adt`))", "receipts")
                           .replace("FROM `workspace`.`careflow360`.`bronze_adt`", "FROM accepted")
                           .replace("LEFT ANTI JOIN consumed USING(relative_path)",
                                    "WHERE NOT EXISTS (SELECT 1 FROM consumed WHERE consumed.relative_path=visible.relative_path)"))
                return SimpleNamespace(first=lambda: db.execute(adapted, args or {}).fetchone())

            spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda path: True), sql=query)
            scope = nodes_from_source(SOURCE, {"pending_landing_files"}, {
                "events_root": ROOT, "catalog": "workspace", "schema": "careflow360", "spark": spark,
            })
            pending = lambda stream: scope["pending_landing_files"](stream, "bucket/volume")
            self.assertEqual(pending("adt"), 2)
            db.execute("INSERT INTO receipts(path,commit_time) VALUES (?,?)", (f"file://{ROOT}/adt/nested/events/adt/same.json", 99))
            self.assertEqual(pending("adt"), 1)
            db.execute("INSERT INTO receipts VALUES ('bucket/volume/events/adt/other.json',101,'INGESTED')")
            self.assertEqual(pending("adt"), 1)
            db.execute("UPDATE receipts SET commit_time=99,ingestion_state='SKIPPED' WHERE commit_time=101")
            self.assertEqual(pending("adt"), 1)
            db.execute("UPDATE receipts SET ingestion_state='INGESTED'")
            self.assertEqual(pending("adt"), 0)
            db.execute("DELETE FROM receipts WHERE path LIKE 'bucket/%'")
            db.execute("INSERT INTO accepted VALUES (?)", (visible[2],))
            self.assertEqual(pending("adt"), 0)
