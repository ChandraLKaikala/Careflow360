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

    def attempt_resolver(self):
        helpers = nodes_from_source(ML_PATH, {"resolve_model_attempt", "require_model_source_revision"}, {
            "datetime": datetime, "timedelta": timedelta, "timezone": timezone, "re": re,
        })
        return helpers["resolve_model_attempt"]

    def test_job_consumes_exact_managed_utc_milliseconds_and_versioned_source(self):
        now = datetime(2026, 12, 12, 10, tzinfo=timezone.utc)
        resolve = self.attempt_resolver()
        revision = "b235" * 16
        failed_job_epoch = "1797114760981"  # start_time from Jobs run 86448698722133
        expected = datetime(2026, 12, 12, 22, 32, 40, 981000, tzinfo=timezone.utc)
        self.assertEqual(resolve("", "17", revision, expected + timedelta(days=2), start_ms=failed_job_epoch), expected)
        self.assertEqual(resolve("2026-12-12T22:32:40", "17", revision, expected, start_ms=failed_job_epoch), expected)
        self.assertEqual(resolve("", "17", revision, now, start_ms=str(int(now.timestamp() * 1000) + 300_000)),
                         now + timedelta(minutes=5))
        for start in ("", "1797114760", "1797114760981.0", "-1797114760981", "{{job.start_time.timestamp_ms}}",
                      "100000000000", str(int(now.timestamp() * 1000) + 300_001)):
            with self.subTest(start=start), self.assertRaisesRegex(ValueError, "job_started_at_ms"):
                resolve("2026-12-12T10:00:00Z", "17", revision, now, start_ms=start)
        for bad in ("interactive-unversioned", "a" * 63, "z" * 64, "0" * 64):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "source revision"):
                resolve("", "17", bad, expected, start_ms=failed_job_epoch)

    def test_manual_run_requires_explicit_offset_and_cannot_use_job_milliseconds(self):
        now = datetime(2026, 12, 12, 10, tzinfo=timezone.utc)
        resolve = self.attempt_resolver()
        self.assertEqual(resolve("2026-12-12T05:00:00-05:00", None, "interactive-unversioned", now), now)
        self.assertEqual(resolve("", None, "interactive-unversioned", now), now)
        for start in ("2026-12-12T10:00:00", "2026-12-12", "unresolved", "2026-12-12T10:05:01Z"):
            with self.subTest(start=start), self.assertRaisesRegex(ValueError, "job_started_at"):
                resolve(start, None, "interactive-unversioned", now)
        with self.assertRaisesRegex(ValueError, "job_started_at_ms"):
            resolve("", None, "interactive-unversioned", now, start_ms=str(int(now.timestamp() * 1000)))

    def test_intake_selection_rejects_noncanonical_identity_invalid_class_and_conflicting_payload(self):
        query = nodes_from_source(ML_PATH, {"intake_fact_query"}, {"features": ["age"]})["intake_fact_query"]
        with sqlite3.connect(":memory:") as db:
            db.execute("""CREATE TABLE intake_source (
                patient_id TEXT, encounter_id TEXT, event_id TEXT, event_ts TEXT,
                _ingest_ts TEXT, triage_acuity INTEGER, age INTEGER
            )""")
            values = [
                ("p", "e", "good", "2026-12-08", "2026-12-09", 2, 41),
                ("p", "e", "good", "2026-12-08", "2026-12-09", 2, 41),
                ("p", "e", " early", "2026-12-05", "2026-12-09", 3, 41),
                ("p", "e", "bad-class", "2026-12-06", "2026-12-09", 8, 41),
                ("p", "e", "ambiguous", "2026-12-07", "2026-12-09", 1, 40),
                ("p", "e", "ambiguous", "2026-12-07", "2026-12-09", 1, 42),
                (" p", "e", "other", "2026-12-05", "2026-12-09", 3, 45),
                ("p", " e", "other", "2026-12-05", "2026-12-09", 3, 45),
            ]
            db.executemany("INSERT INTO intake_source VALUES (?,?,?,?,?,?,?)", values)
            for options in ({}, {"historical": True}):
                with self.subTest(options=options):
                    results = db.execute(query("intake_source", **options), {"training_cutoff":"2026-12-10"}).fetchall()
                    self.assertEqual([(r[0], r[1], r[2]) for r in results], [("p","e","good")])
