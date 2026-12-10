import runpy
from pathlib import Path
import unittest


HELPER = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/submit_temporal_training_check.py"))["confidence_coverage"]


class TemporalConfidenceCoverage(unittest.TestCase):
    def test_fixed_thresholds_include_equality_and_preserve_empty_support(self):
        results = HELPER([4, 4, 2], [[.75, .25], [.4, .6], [.5, .5]], [4, 2])
        self.assertEqual([(x["encounters"], x["correct"]) for x in results],
                         [(3, 1), (3, 1), (1, 1), (0, 0)])
        self.assertEqual(results[2]["coverage"], 1 / 3)
        self.assertEqual(results[2]["confidence_minus_accuracy"], -.25)
        self.assertIsNone(results[3]["accuracy"])
        self.assertIsNone(results[3]["confidence_minus_accuracy"])

    def test_invalid_probability_rows_are_rejected(self):
        for probs in ([[.1, .1]], [[1.1, -.1]], [[float("nan"), .5]], [[.5], [.5]]):
            with self.subTest(probs=probs), self.assertRaises(ValueError):
                HELPER([1], probs, [1, 2])
