"""Execute rejection predicates over independent malformed-event fixtures.

SQLite evaluates the same null/key/type predicates; epoch seconds replace the
single Spark interval expression. Managed Lakeflow execution remains separate.
"""
import ast
from pathlib import Path
import sqlite3
import unittest


ROOT = Path(__file__).resolve().parents[1]
TREE = ast.parse((ROOT / "src/pipelines/02_silver.py").read_text(encoding="utf-8"))
RULE = next(node for node in TREE.body if getattr(node, "name", None) == "rejection_rules")
SCOPE = {}
exec(compile(ast.Module(body=[RULE], type_ignores=[]), "rejection_rules", "exec"), SCOPE)


class RejectionEvidenceTests(unittest.TestCase):
    def reasons(self, stream, **changes):
        row = dict(event_id="event", patient_id="patient", encounter_id="encounter",
                   event_ts=1000, _ingest_ts=1000, triage_acuity=3, age=35,
                   event_type="A01_ADMIT", chief_complaint_raw="synthetic complaint")
        row.update(changes)
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE event(event_id TEXT,patient_id TEXT,encounter_id TEXT,"
                       "event_ts INTEGER,_ingest_ts INTEGER,triage_acuity INTEGER,age INTEGER,"
                       "event_type TEXT,chief_complaint_raw TEXT)")
            db.execute("INSERT INTO event VALUES(?,?,?,?,?,?,?,?,?)", tuple(row.values()))
            return [reason for reason, predicate in SCOPE["rejection_rules"](stream)
                    if db.execute("SELECT " + predicate.replace(
                        "_ingest_ts + INTERVAL 5 MINUTES", "_ingest_ts + 300"
                    ) + " FROM event").fetchone()[0]]

    def test_all_streams_keep_every_identity_and_timestamp_reason(self):
        for stream in ("triage", "vitals", "adt", "chief_complaints"):
            with self.subTest(stream=stream):
                self.assertEqual(self.reasons(stream), [])
                self.assertEqual(self.reasons(stream, event_id=None, patient_id=" ",
                                              encounter_id="", event_ts=None, _ingest_ts=None),
                                 ["missing_event_id", "missing_patient_id", "missing_encounter_id",
                                  "missing_event_ts", "missing_ingest_ts"])

    def test_valid_late_event_is_not_mislabelled_as_quality_rejection(self):
        self.assertEqual(self.reasons("vitals", event_ts=1000, _ingest_ts=1000000), [])
        self.assertEqual(self.reasons("vitals", event_ts=1300), [])
        self.assertEqual(self.reasons("vitals", event_ts=1301), ["implausible_event_time"])

    def test_type_specific_reasons_are_complete_and_null_safe(self):
        self.assertEqual(self.reasons("triage", triage_acuity=8, age=-1),
                         ["invalid_triage_acuity", "invalid_age"])
        self.assertEqual(self.reasons("triage", triage_acuity=None, age=None),
                         ["missing_triage_acuity", "missing_age"])
        for value in (None, "", "A99_UNKNOWN"):
            self.assertEqual(self.reasons("adt", event_type=value), ["invalid_adt_event"])
        for value in (None, "", "   "):
            self.assertEqual(self.reasons("chief_complaints", chief_complaint_raw=value),
                             ["missing_complaint"])
        with self.assertRaises(ValueError):
            SCOPE["rejection_rules"]("unknown")

    def test_presentation_excludes_raw_clinical_payloads(self):
        tree = ast.parse((ROOT / "src/notebooks/03_create_views.py").read_text(encoding="utf-8"))
        mapping = next(n for n in tree.body if isinstance(n, ast.Assign)
                       and any(isinstance(t, ast.Name) and t.id == "PRESENTATION_COLUMNS"
                               for t in n.targets))
        columns = ast.literal_eval(mapping.value)["silver_event_rejections"]
        self.assertEqual(set(columns), {"event_stream", "event_id", "patient_id", "encounter_id",
                                        "event_ts", "_ingest_ts", "_source_file", "rejection_reasons"})


if __name__ == "__main__":
    unittest.main()
