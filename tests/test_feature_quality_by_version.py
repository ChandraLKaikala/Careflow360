import sqlite3
import unittest
from pathlib import Path

SQL = Path(__file__).resolve().parents[1] / "sql/evaluate_triage_feature_quality_by_version.sql"


class VersionFeatureQualityTests(unittest.TestCase):
    def test_counts_and_valid_means_are_separated_by_version_and_window(self):
        source = SQL.read_text(encoding="utf-8")
        aggregate = source.split("), stats AS (", 1)[1].split(")\nSELECT *", 1)[0]
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.execute("CREATE TABLE features(model_version TEXT,feature TEXT,cohort TEXT,quality_state TEXT,valid_value REAL)")
            db.executemany("INSERT INTO features VALUES (?,?,?,?,?)", [
                ("v1", "age", "reference", "valid", 40),
                ("v1", "age", "recent", "missing", None),
                ("v1", "age", "recent", "invalid", None),
                ("v2", "age", "recent", "valid", 55),
                ("unknown legacy", "age", "reference", "valid", 30),
            ])
            rows = {row["model_version"]: dict(row) for row in db.execute(aggregate)}
        self.assertEqual(rows["v1"]["recent_n"], 2)
        self.assertEqual(rows["v1"]["recent_missing"], 1)
        self.assertEqual(rows["v1"]["recent_invalid"], 1)
        self.assertIsNone(rows["v1"]["recent_valid_mean"])
        self.assertEqual(rows["v1"]["reference_valid_mean"], 40)
        self.assertEqual(rows["v2"]["reference_n"], 0)
        self.assertEqual(rows["v2"]["recent_valid_mean"], 55)
        self.assertEqual(rows["unknown legacy"]["reference_valid_mean"], 30)

    def test_bounded_time_and_null_safe_quality_rates(self):
        source = SQL.read_text(encoding="utf-8")
        self.assertIn("feature_snapshot_ts <= current_timestamp()", source)
        self.assertIn("try_divide(recent_missing, recent_n)", source)
        self.assertIn("recent_valid_n<50 OR reference_valid_n<50", source)
        self.assertIn("UNKNOWN_MODEL_VERSION", source)
