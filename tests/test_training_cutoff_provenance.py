from datetime import datetime, timedelta, timezone
import re
import sqlite3
import unittest

from test_release_sequence_and_lifecycle import ML_PATH, nodes_from_source


class TrainingCutoffProvenanceTests(unittest.TestCase):
    def test_processing_cutoff_precedes_canonical_encounter_selection(self):
        query = nodes_from_source(ML_PATH, {"intake_fact_query"}, {"features": ["age"]})["intake_fact_query"]
        with sqlite3.connect(":memory:") as db:
            db.execute("""CREATE TABLE intake_source (
                patient_id TEXT, encounter_id TEXT, event_id TEXT, event_ts TEXT,
                _ingest_ts TEXT, triage_acuity INTEGER, age INTEGER
            )""")
            db.executemany("INSERT INTO intake_source VALUES (?,?,?,?,?,?,?)", [
                ("p", "e", "backdated", "2026-12-07", "2026-12-11", 1, 40),
                ("p", "e", "available", "2026-12-08", "2026-12-09", 2, 41),
                ("p", "e", "future-event", "2026-12-11", "2026-12-09", 3, 41),
                ("p", "e2", "unknown-ingest", "2026-12-07", None, 4, 42),
                ("p", "e3", "same-cutoff", "2026-12-10", "2026-12-10", 5, 43),
                ("q", "e4", "future-only", "2026-12-11", "2026-12-09", 5, 44),
            ])
            history = {row[2] for row in db.execute(query("intake_source"))}
            snapshot = {row[2] for row in db.execute(query("intake_source", historical=True), {
                "training_cutoff": "2026-12-10",
            })}
        self.assertEqual(history, {"backdated", "unknown-ingest", "same-cutoff", "future-only"})
        self.assertEqual(snapshot, {"available", "same-cutoff"})

    def test_job_requires_an_aware_bounded_start_and_versioned_source(self):
        helpers = nodes_from_source(ML_PATH, {"resolve_model_attempt", "require_model_source_revision"}, {
            "datetime": datetime, "timedelta": timedelta, "timezone": timezone, "re": re,
        })
        now = datetime(2026, 12, 12, 10, tzinfo=timezone.utc)
        resolve = helpers["resolve_model_attempt"]
        revision = "b235" * 16
        self.assertEqual(resolve("2026-12-12T05:00:00-05:00", "17", revision, now), now)
        self.assertEqual(resolve("2026-12-12T10:05:00Z", "17", revision, now).isoformat(),
                         "2026-12-12T10:05:00+00:00")
        self.assertEqual(resolve("", None, "interactive-unversioned", now), now)
        for start in ("2026-12-12T10:00:00", "2026-12-12", "unresolved", "2026-12-12T10:05:01Z"):
            with self.subTest(start=start), self.assertRaisesRegex(ValueError, "job_started_at"):
                resolve(start, "17", revision, now)
        with self.assertRaisesRegex(ValueError, "job_started_at"):
            resolve("", "17", revision, now)
        for bad in ("interactive-unversioned", "a" * 63, "z" * 64, "0" * 64):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "source revision"):
                resolve("2026-12-12T10:00:00Z", "17", bad, now)
