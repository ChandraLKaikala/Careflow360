"""The as-of report must gate each source by its own recorded ingest time."""
from pathlib import Path
import unittest


class OccupancyAvailabilityContract(unittest.TestCase):
    def test_origin_and_target_share_ingest_cutoff(self):
        report = (Path(__file__).resolve().parents[1] / "sql/evaluate_occupancy_forecast.sql").read_text(encoding="utf-8")
        self.assertIn("SELECT origin_day AS day FROM origins UNION SELECT target_day AS day FROM origins", report)
        self.assertIn("AND t._ingest_ts < s.as_of", report)
        self.assertIn("AND a._ingest_ts < c.as_of", report)
        self.assertIn("a.event_ts <= a._ingest_ts + INTERVAL 5 MINUTES", report)
        observed_days = report.split("observed_days AS (", 1)[1].split("origins AS", 1)[0]
        self.assertIn("WHERE _ingest_ts <", observed_days)

    def test_empty_support_has_a_named_status_and_no_error_estimates(self):
        report = (Path(__file__).resolve().parents[1] / "sql/evaluate_occupancy_forecast.sql").read_text(encoding="utf-8")
        self.assertIn("SELECT 'no_eligible_origins', 'All departments', 0, 0,", report)
        self.assertIn("WHERE NOT EXISTS (SELECT 1 FROM metrics)", report)
