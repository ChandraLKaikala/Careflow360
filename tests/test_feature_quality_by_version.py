import sqlite3
import unittest
from pathlib import Path

SQL = Path(__file__).resolve().parents[1] / "sql/evaluate_triage_feature_quality_by_version.sql"


class VersionFeatureQualityTests(unittest.TestCase):
    def test_foreign_and_unknown_runs_cannot_complete_an_exact_lineage(self):
        source = SQL.read_text(encoding="utf-8")
        _, analysis = source.split("), limits(feature,low,high) AS (", 1)
        query = "WITH limits(feature,low,high) AS (" + analysis
        query = query.replace("current_timestamp() - INTERVAL 7 DAYS", "7")
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("isnan", 1, lambda val: val == "NaN")
            db.create_function("try_divide", 2, lambda top, bottom: top / bottom if bottom else None)
            db.execute("""CREATE TABLE values_by_feature (
                model_version TEXT, model_run_id TEXT, feature_snapshot_ts INT, feature TEXT, raw_value REAL
            )""")
            db.executemany("INSERT INTO values_by_feature VALUES (?,?,?,?,?)", [
                *(("19", "recent-run", 7, "age", 30) for _ in range(50)),
                *(("19", "reference-run", 6, "age", 80) for _ in range(50)),
                *(("19", "complete-run", ts, "age", 40) for ts in (6, 7) for _ in range(50)),
                ("19", "complete-run", 7, "age", "NaN"),
                ("19", "complete-run", 6, "age", 130),
                ("19", " ", 7, "age", 55),
                ("19", None, 6, "age", 60),
                (" ", "unverifiable-run", 7, "age", 65),
                (None, None, 6, "age", 70),
            ])
            rows = {(row["model_version"], row["model_run_id"]): dict(row) for row in db.execute(query)}
        recent = rows["19", "recent-run"]
        self.assertEqual((recent["recent_valid_n"], recent["reference_valid_n"]), (50, 0))
        self.assertEqual(recent["support_status"], "INSUFFICIENT_VALID_SUPPORT")
        self.assertIsNone(recent["reference_missing_rate"])
        old = rows["19", "reference-run"]
        self.assertEqual((old["recent_valid_n"], old["reference_valid_n"]), (0, 50))
        self.assertEqual(old["support_status"], "INSUFFICIENT_VALID_SUPPORT")
        complete = rows["19", "complete-run"]
        self.assertEqual(complete["support_status"], "REVIEW_WITHIN_VERSION")
        self.assertEqual((complete["recent_valid_mean"], complete["reference_valid_mean"]), (40, 40))
        self.assertEqual((complete["recent_missing"], complete["reference_invalid"]), (1, 1))
        self.assertEqual(rows["19", None]["support_status"], "UNKNOWN_MODEL_RUN")
        self.assertEqual(rows["unknown legacy", "unverifiable-run"]["support_status"], "UNKNOWN_MODEL_VERSION")
        self.assertEqual(rows["unknown legacy", None]["support_status"], "UNKNOWN_MODEL_VERSION")

    def test_counts_and_valid_means_are_separated_by_version_and_window(self):
        source = SQL.read_text(encoding="utf-8")
        aggregate = source.split("), stats AS (", 1)[1].split(")\nSELECT COALESCE", 1)[0]
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.execute("CREATE TABLE features(model_version TEXT,model_run_id TEXT,feature TEXT,cohort TEXT,quality_state TEXT,valid_value REAL)")
            db.executemany("INSERT INTO features VALUES (?,?,?,?,?,?)", [
                ("v1", "run-1", "age", "reference", "valid", 40),
                ("v1", "run-1", "age", "recent", "missing", None),
                ("v1", "run-1", "age", "recent", "invalid", None),
                ("v2", "run-2", "age", "recent", "valid", 55),
                (None, None, "age", "reference", "valid", 30),
            ])
            rows = {row["model_version"]: dict(row) for row in db.execute(aggregate)}
        self.assertEqual(rows["v1"]["recent_n"], 2)
        self.assertEqual(rows["v1"]["recent_missing"], 1)
        self.assertEqual(rows["v1"]["recent_invalid"], 1)
        self.assertIsNone(rows["v1"]["recent_valid_mean"])
        self.assertEqual(rows["v1"]["reference_valid_mean"], 40)
        self.assertEqual(rows["v2"]["reference_n"], 0)
        self.assertEqual(rows["v2"]["recent_valid_mean"], 55)
        self.assertEqual(rows[None]["reference_valid_mean"], 30)

    def test_bounded_time_and_null_safe_quality_rates(self):
        source = SQL.read_text(encoding="utf-8")
        self.assertIn("feature_snapshot_ts <= current_timestamp()", source)
        self.assertIn("try_divide(recent_missing, recent_n)", source)
        self.assertIn("recent_valid_n<50 OR reference_valid_n<50", source)
        self.assertIn("UNKNOWN_MODEL_VERSION", source)
