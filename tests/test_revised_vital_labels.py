from pathlib import Path
import runpy
import unittest

evaluate = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/evaluate_revised_vital_labels.py"))["evaluate"]


class IndependentRevisionLabels(unittest.TestCase):
    def setUp(self):
        self.ids = {"patient_id": "synthetic-p", "encounter_id": "e", "vital_event_id": "v"}
        self.pair = {**self.ids, "intake_model_version": "19", "intake_model_run_id": "abc",
                     "revision_model_version": "19", "revision_model_run_id": "abc", "intake_class": "4",
                     "revision_class": "2", "feature_snapshot_ts": "2026-11-01T12:00:00Z"}
        self.label = {**self.ids, "reviewed_at": "2026-11-01T12:01:00Z", "label_origin": "independent_synthetic_review",
                      "review_id": "test-only", "reference_acuity": "2"}

    def test_no_labels_produces_no_accuracy_claim(self):
        result = evaluate([self.pair], [])
        self.assertEqual(result["unreviewed_events"], 1)
        self.assertIsNone(result["by_model"][0]["revision_ordinal_mae"])

    def test_explicit_review_produces_paired_metrics(self):
        row = evaluate([self.pair], [self.label])["by_model"][0]
        self.assertEqual((row["reviewed_encounters"], row["revision_closer"], row["intake_ordinal_mae"], row["revision_ordinal_mae"]), (1, 1, 2, 0))

    def test_rejects_ambiguous_misaligned_or_intake_proxy_outcomes(self):
        for labels in ([self.label, self.label], [{**self.label, "label_origin": "intake"}],
                       [{**self.label, "reviewed_at": "2026-10-30T12:00:00Z"}],
                       [{**self.label, "vital_event_id": "other"}]):
            with self.subTest(labels=labels), self.assertRaises(ValueError):
                evaluate([self.pair], labels)


    def test_mismatched_model_lineage_fails(self):
        with self.assertRaisesRegex(ValueError, "mismatched model lineage"):
            evaluate([{**self.pair, "revision_model_run_id": "different"}], [])
