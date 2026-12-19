import re
import sqlite3
import unittest
from unittest.mock import Mock

from test_release_sequence_and_lifecycle import ML_PATH, nodes_from_source


class VitalRevisionIntegrityTests(unittest.TestCase):
    def test_identical_retries_survive_but_conflicts_and_blank_keys_do_not(self):
        functions = nodes_from_source(ML_PATH, {"vital_revision_queries"}, {
            "encounter_keys": ["patient_id", "encounter_id"],
            "measurement_features": ["heart_rate"],
        })
        integrity, canonical = functions["vital_revision_queries"]("bronze")
        # Spark uses a typed interval with timestamps. In this fixture each integer is a minute.
        integrity = integrity.replace("INTERVAL 5 MINUTES", "5")
        canonical = canonical.replace("INTERVAL 5 MINUTES", "5")
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.execute("""CREATE TABLE bronze (
                patient_id TEXT, encounter_id TEXT, event_id TEXT, event_ts INTEGER,
                _ingest_ts INTEGER, _source_file TEXT, heart_rate INTEGER,
                fall_detected INTEGER, source TEXT
            )""")
            db.executemany("INSERT INTO bronze VALUES (?,?,?,?,?,?,?,?,?)", [
                ("p", "e", "retry", 7, 13, "first", 90, 0, "synthetic"),
                ("p", "e", "retry", 7, 15, "second", 90, 0, "synthetic"),
                ("p", "e", "conflict", 7, 10, "third", 70, 0, "synthetic"),
                ("p", "e", "conflict", 7, 11, "fourth", 71, 0, "synthetic"),
                ("p", "e", "source-conflict", 7, 10, "fifth", 70, 0, "device-a"),
                ("p", "e", "source-conflict", 7, 11, "sixth", 70, 0, "device-b"),
                (" ", "e", "blank-patient", 7, 10, "path", 70, 0, "synthetic"),
                ("p", "e", " ", 7, 10, "path", 70, 0, "synthetic"),
                ("p", "e", "future", 17, 10, "path", 70, 0, "synthetic"),
                ("q", "e", "null-measurement", 7, 10, "path", None, 0, "synthetic"),
            ])
            self.assertEqual(dict(db.execute(integrity).fetchone()), {"invalid_keys": 2, "conflicting_keys": 2})
            self.assertEqual({(row["vital_event_id"], row["_ingest_ts"]) for row in db.execute(canonical)},
                             {("retry", 13), ("null-measurement", 10)})

    def test_keyed_history_checks_leave_legacy_null_ids_alone(self):
        function = nodes_from_source(ML_PATH, {"vital_history_integrity_query"}, {
            "revision_keys": ["patient_id", "encounter_id", "vital_event_id"],
        })["vital_history_integrity_query"]
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.execute("CREATE TABLE history (patient_id TEXT, encounter_id TEXT, vital_event_id TEXT)")
            db.executemany("INSERT INTO history VALUES (?,?,?)", [
                (None, None, None), ("p", "e", None), ("p", "e", None),
                ("p", "e", "duplicate"), ("p", "e", "duplicate"),
                ("q", " ", "bad-encounter"), ("q", "e", " "), ("q", "e", "valid"),
            ])
            self.assertEqual(dict(db.execute(function("history")).fetchone()),
                             {"invalid_keys": 2, "duplicate_keys": 1, "existing_keyed_rows": 5})

    def test_postwrite_reconciliation_detects_duplicate_and_unexpected_writes(self):
        reconcile = nodes_from_source(ML_PATH, {"vital_history_integrity_query", "reconcile_vital_history"}, {
            "revision_keys": ["patient_id", "encounter_id", "vital_event_id"],
        })["reconcile_vital_history"]
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.execute("CREATE TABLE history (patient_id TEXT, encounter_id TEXT, vital_event_id TEXT)")
            db.execute("INSERT INTO history VALUES ('p','e','v1'), ('p','e',NULL)")
            spark = Mock()
            spark.sql.side_effect = lambda sql: Mock(first=db.execute(sql).fetchone)
            reconcile(spark, "history", 1)
            for unexpected, expected_count in (("v1", 2), (" ", 2), ("v2", 1)):
                db.execute("INSERT INTO history VALUES ('p','e',?)", (unexpected,))
                with self.subTest(unexpected=unexpected), self.assertRaisesRegex(RuntimeError, "Reconcile"):
                    reconcile(spark, "history", expected_count)
                db.execute("DELETE FROM history WHERE rowid=3")

    def test_delta_commit_count_comes_from_its_merge_result(self):
        spark, source = Mock(), Mock()
        spark.catalog.tableExists.return_value = True
        commit = nodes_from_source(ML_PATH, {"write_vital_revision_batch", "merge_prediction_rows"}, {
            "revision_keys": ["patient_id", "encounter_id", "vital_event_id"],
        })["write_vital_revision_batch"]
        spark.sql.return_value.first.return_value = {"num_inserted_rows": 1}
        self.assertEqual(commit(spark, "safe.history", source, 2), 1)
        query = spark.sql.call_args.args[0]
        self.assertIn("WHEN NOT MATCHED THEN INSERT *", query)
        self.assertNotIn("WHEN MATCHED", query)
        self.assertRegex(query, re.compile(r"t\.vital_event_id = s\.vital_event_id"))
        for result in ({"num_inserted_rows": 3}, {"num_inserted_rows": -1}, {"num_inserted_rows": None},
                       None, {}, {"num_inserted_rows": True}, {"num_inserted_rows": 1, "num_affected_rows": 2},
                       {"num_inserted_rows": 1, "num_updated_rows": 1},
                       {"num_inserted_rows": 1, "num_deleted_rows": 1}):
            spark.sql.return_value.first.return_value = result
            with self.assertRaisesRegex(RuntimeError, "MERGE result"):
                commit(spark, "safe.history", source, 2)
        spark.catalog.tableExists.return_value = False
        written = Mock()
        written.count.return_value = 2
        spark.table.return_value = written
        self.assertEqual(commit(spark, "safe.history", source, 2), 2)
        self.assertIn("CREATE TABLE safe.history USING DELTA AS SELECT", spark.sql.call_args.args[0])
        written.count.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "table creation"):
            commit(spark, "safe.history", source, 2)
