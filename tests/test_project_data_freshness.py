"""Run the shared freshness query against generated publication evidence."""
from pathlib import Path
import re
import sqlite3
import unittest


ROOT = Path(__file__).resolve().parents[1]


class FreshnessQueryTests(unittest.TestCase):
    def test_distinguishes_current_stale_future_missing_and_unpublished_data(self):
        source = (ROOT / "sql/check_project_data_freshness.sql").read_text(encoding="utf-8")
        query = source.replace("workspace.careflow360_gold.", "").replace("workspace.retail_monitoring.", "")
        query = re.sub(r"COUNT_IF\(([^()]+)\)", r"SUM(CASE WHEN \1 THEN 1 ELSE 0 END)", query, flags=re.I)
        query = query.replace("current_timestamp() - INTERVAL 14 DAYS", "datetime('2026-12-12 15:00:00', '-14 days')")
        query = query.replace("current_timestamp() - INTERVAL 36 HOURS", "datetime('2026-12-12 15:00:00', '-36 hours')")
        query = query.replace("current_timestamp()", "'2026-12-12 15:00:00'")
        with sqlite3.connect(":memory:") as db:
            db.executescript("""CREATE TABLE triage_predictions(scored_at TEXT);
                CREATE TABLE curation_publication(dataset_group TEXT, status TEXT, published_at TEXT);""")
            def states():
                return [row[3] for row in db.execute(query)]

            self.assertEqual(states(), ["NO_RECENT_EVIDENCE", "PUBLICATION_UNCONFIRMED"])
            db.execute("INSERT INTO triage_predictions VALUES ('2026-12-12 14:00:00')")
            db.execute("""INSERT INTO curation_publication
                VALUES ('retail_silver_gold','PUBLISHED','2026-12-10 08:00:00')""")
            self.assertEqual(states(), ["RECENT", "STALE"])
            db.execute("INSERT INTO triage_predictions VALUES ('2026-12-12 16:00:00')")
            db.execute("UPDATE curation_publication SET status='VERIFYING'")
            self.assertEqual(states(), ["INVALID_TIMESTAMP", "PUBLICATION_UNCONFIRMED"])
            db.execute("UPDATE curation_publication SET status='PUBLISHED'")
            db.execute("INSERT INTO curation_publication SELECT * FROM curation_publication")
            self.assertEqual(states(), ["INVALID_TIMESTAMP", "PUBLICATION_UNCONFIRMED"])
