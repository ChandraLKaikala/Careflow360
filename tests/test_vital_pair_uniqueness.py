"""Persisted revision sensitivity checks duplicate keys across scoring runs."""
from pathlib import Path
import unittest


class VitalPairUniqueness(unittest.TestCase):
    def test_history_key_count_is_not_limited_to_requested_scoring_run(self):
        text = (Path(__file__).resolve().parents[1] / "sql/evaluate_vital_revision_sensitivity.sql").read_text(encoding="utf-8")
        requested, after = text.split("unique_revision_keys AS (", 1)
        keys, paired = after.split("), intake AS (", 1)
        self.assertIn("scoring_job_run_id = :scoring_job_run_id", requested)
        self.assertIn("LEFT SEMI JOIN", keys)
        self.assertIn("GROUP BY h.patient_id, h.encounter_id, h.vital_event_id", keys)
        self.assertIn("HAVING count(*) = 1", keys)
        self.assertNotIn("scoring_job_run_id", keys)
        self.assertIn("JOIN unique_revision_keys k", paired)
        self.assertIn("WHERE p.key_rows = 1", paired)
