"""Offline guard for malformed synthetic benchmark probability evidence."""
import ast
from pathlib import Path
import unittest
from types import SimpleNamespace
import numpy as np

SOURCE = Path(__file__).resolve().parents[1] / "scripts/evaluate_synthetic_triage.py"

class ProbabilityEvidenceTests(unittest.TestCase):
    def test_probability_shape_range_normalization_and_class_order(self):
        node = next(n for n in ast.parse(SOURCE.read_text(encoding="utf-8")).body
                    if getattr(n, "name", None) == "verified_probability_evidence")
        scope = {"np": np}
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), scope)
        check = scope[node.name]
        X = [[1], [2]]
        classes = [5, 4, 3, 2, 1]
        probs = [[.8, .1, .1, 0, 0], [0, 0, 0, .1, .9]]
        def model(labels=classes, predictions=(5, 1), probabilities=probs):
            return SimpleNamespace(classes_=labels, predict=lambda _: predictions,
                                   predict_proba=lambda _: probabilities)
        prediction, probability = check(model(), X)
        self.assertEqual(prediction.tolist(), [5, 1])
        self.assertEqual(probability.shape, (2, 5))
        for invalid in (model(labels=[1, 1, 3, 4, 5]), model(predictions=(1, 5)),
                        model(probabilities=[[1, 0], [0, 1]]),
                        model(probabilities=[[float("nan"), 0, 0, 0, 0], probs[1]]),
                        model(probabilities=[[1, .1, 0, 0, 0], probs[1]]),
                        model(probabilities=[[1.1, -.1, 0, 0, 0], probs[1]])):
            with self.assertRaises(ValueError):
                check(invalid, X)
