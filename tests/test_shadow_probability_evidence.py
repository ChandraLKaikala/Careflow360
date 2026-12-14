"""Offline guard for malformed synthetic benchmark probability evidence."""
import ast
from pathlib import Path
import unittest
from types import SimpleNamespace
from tempfile import TemporaryDirectory
from unittest.mock import patch
import os
import numpy as np

SOURCE = Path(__file__).resolve().parents[1] / "scripts/evaluate_synthetic_triage.py"

class ProbabilityEvidenceTests(unittest.TestCase):
    def test_local_registry_receives_real_manifest_replay_context(self):
        node = next(n for n in ast.parse(SOURCE.read_text(encoding="utf-8")).body
                    if getattr(n, "name", None) == "local_promotion")
        calls = []
        tracking = SimpleNamespace(
            set_tracking_uri=lambda uri: None, set_registry_uri=lambda uri: None,
            set_experiment=lambda name: None, MlflowClient=lambda **kwargs: object())
        def exercise(*args, **kwargs):
            calls.append(kwargs)
            return {"manifest_reused_verified_version": bool(kwargs.get("replay_key"))}
        scope = {"TemporaryDirectory": TemporaryDirectory, "Path": Path, "os": os,
                 "mlflow": tracking, "exercise_promotion": exercise,
                 "log_local_model": lambda *args: None}
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), scope)
        context = {"careflow_release_key": "manual-generated-manifest",
                   "careflow_training_manifest": "b" * 64}
        with patch.dict(os.environ):
            result = scope["local_promotion"]({}, None, None, [], [], Path("."), context)
        self.assertTrue(result["manifest_reused_verified_version"])
        self.assertEqual(calls, [{"replay_key": context["careflow_release_key"],
                                  "training_manifest": context["careflow_training_manifest"]}])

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
