"""CPU tests for disjoint calibration fits and bounded aggregate explanations."""
import ast
from pathlib import Path
import types
import unittest

import numpy as np
import pandas as pd
from sklearn.base import clone
from sklearn.calibration import CalibratedClassifierCV
from sklearn.ensemble import RandomForestClassifier
from sklearn.inspection import permutation_importance
from sklearn.metrics import log_loss
from sklearn.model_selection import GroupShuffleSplit


PATH = Path(__file__).resolve().parents[1] / "src/notebooks/09_compare_free_edition_models.py"
NAMES = {"fit_calibration_pair", "probability_report", "validation_explanations"}
NODES = [node for node in ast.parse(PATH.read_text()).body if getattr(node, "name", None) in NAMES]
SCOPE = {"np": np, "clone": clone, "CalibratedClassifierCV": CalibratedClassifierCV,
         "GroupShuffleSplit": GroupShuffleSplit, "log_loss": log_loss,
         "permutation_importance": permutation_importance}
exec(compile(ast.Module(body=NODES, type_ignores=[]), str(PATH), "exec"), SCOPE)


class ModelCalibrationTests(unittest.TestCase):
    def test_real_sigmoid_pair_uses_disjoint_patient_fit_and_calibration_groups(self):
        patients = pd.Series([f"patient-{i // 2}" for i in range(400)])
        labels = pd.Series([i // 2 % 5 + 1 for i in range(400)])
        inputs = pd.DataFrame({"signal": labels, "nuisance": np.arange(400) % 7})
        raw, calibrated, evidence = SCOPE["fit_calibration_pair"](
            RandomForestClassifier(n_estimators=12, max_depth=5, random_state=42, n_jobs=1),
            inputs, labels, patients,
        )
        self.assertEqual(evidence["status"], "FITTED_FOR_VALIDATION")
        self.assertEqual(evidence["patient_overlap"], 0)
        self.assertEqual(evidence["fit_patients"] + evidence["calibration_patients"], 200)
        self.assertIs(raw, calibrated.calibrated_classifiers_[0].estimator)
        # Each fitted forest root sees only its disjoint fit portion, never all
        # 400 rows. Weighted samples sum the bootstrap size for the fit subset.
        fit_rows = sum(evidence["class_support"]["fit"].values())
        self.assertEqual(raw.estimators_[0].tree_.weighted_n_node_samples[0], fit_rows)
        self.assertLess(fit_rows, len(inputs))
        evaluation = pd.DataFrame({"signal": [1, 2, 3, 4, 5] * 8,
                                   "nuisance": [0, 1, 2, 3, 4] * 8})
        truth = pd.Series([1, 2, 3, 4, 5] * 8)
        for model in (raw, calibrated):
            metrics = SCOPE["probability_report"](model, evaluation, truth)
            self.assertEqual(sum(item["rows"] for item in metrics["confidence_bins"]), 40)
            self.assertGreaterEqual(metrics["multiclass_brier"], 0)
            self.assertLessEqual(metrics["multiclass_brier"], 2)
        explanation = SCOPE["validation_explanations"](calibrated, evaluation, truth)
        self.assertEqual({item["feature"] for item in explanation["features"]}, set(inputs.columns))
        self.assertEqual(explanation["sample_cap"], 128)
        self.assertTrue(all(np.isfinite(item["macro_f1_decrease_mean"])
                            for item in explanation["features"]))

    def test_missing_class_support_skips_calibrator_without_fitting(self):
        inputs = pd.DataFrame({"feature": range(80)})
        labels = pd.Series([1, 2] * 40)
        groups = pd.Series([f"patient-{i}" for i in range(80)])
        raw, calibrated, evidence = SCOPE["fit_calibration_pair"](
            RandomForestClassifier(n_estimators=2), inputs, labels, groups,
        )
        self.assertIsNone(raw)
        self.assertIsNone(calibrated)
        self.assertEqual(evidence["status"], "INSUFFICIENT_CLASS_SUPPORT")

    def test_brier_and_confidence_error_use_full_five_class_semantics(self):
        model = types.SimpleNamespace(classes_=np.array([1, 2]),
                                      predict_proba=lambda _: np.array([[0.8, 0.2], [0.4, 0.6]]),
                                      predict=lambda _: np.array([1, 2]))
        metrics = SCOPE["probability_report"](model, [0, 1], [1, 5])
        # The unseen class-5 truth contributes its full squared error of 1.
        self.assertAlmostEqual(metrics["multiclass_brier"], (0.08 + 1.52) / 2)
        self.assertAlmostEqual(metrics["expected_calibration_error"], 0.4)
        for probabilities in (np.array([[0.8, 0.1], [0.4, 0.6]]),
                              np.array([[np.nan, 0.2], [0.4, 0.6]]),
                              np.array([[1.2, -0.2], [0.4, 0.6]])):
            malformed = types.SimpleNamespace(**vars(model))
            malformed.predict_proba = lambda _, value=probabilities: value
            with self.assertRaises(ValueError):
                SCOPE["probability_report"](malformed, [0, 1], [1, 5])


if __name__ == "__main__":
    unittest.main()
