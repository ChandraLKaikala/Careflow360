"""Regression cases for contradictory synthetic evidence and registry receipts."""
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock

import numpy as np
import pandas as pd

from test_release_sequence_and_lifecycle import ML_PATH, nodes_from_source
from test_revised_vital_acceptance_metrics import EVALUATE, pair, training

BENCHMARK = ML_PATH.parents[2] / "scripts/evaluate_synthetic_triage.py"


class PairEvidence(unittest.TestCase):
    def test_repeated_encounter_must_share_one_original_intake(self):
        for field, value in (("intake_class", "3"), ("intake_raw_max_probability", ".6"),
                             ("intake_scored_at", "2026-11-01T11:05:00Z")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                EVALUATE([pair(), {**pair(event="other"), field: value}], [])
        # Different offsets can still identify one instant.
        EVALUATE([pair(), {**pair(event="other"), "intake_scored_at": "2026-11-01T12:02:00+01:00"}], [])

    def test_model_version_has_one_training_run_across_patients(self):
        other = dict(pair("other"), intake_model_run_id="second", revision_model_run_id="second")
        with self.assertRaises(ValueError):
            EVALUATE([pair(), other], [])

    def test_partial_history_cannot_hide_later_intake_measurement(self):
        with self.assertRaises(ValueError):
            EVALUATE([dict(pair(), latest_vital_ts="", intake_scored_at="",
                           intake_feature_snapshot_ts="2026-11-01T12:01:00Z")], [])

    def test_partial_history_cannot_hide_late_input_ingestion(self):
        with self.assertRaises(ValueError):
            EVALUATE([dict(pair(), intake_scored_at="", revision_feature_inputs_ingested_at="",
                           intake_feature_inputs_ingested_at="2026-11-01T13:00:00Z")], [])

    def test_invalid_offset_cannot_shift_training_boundary(self):
        with self.assertRaises(ValueError):
            EVALUATE([pair()], [], [dict(training()[0], training_cutoff="2026-11-01T11:00:00+00:60")])

    def test_confidence_must_be_decimal_in_range_before_rounding(self):
        for prob in ("1.00000000000000000001", "0.2_5", True):
            with self.subTest(prob=prob), self.assertRaises(ValueError):
                EVALUATE([dict(pair(), intake_raw_max_probability=prob)], [])


class RegistryEvidence(unittest.TestCase):
    def setUp(self):
        self.client, self.tracking = Mock(), Mock()
        self.ready = NS(version="12", status="READY", run_id="run")
        self.tracking.register_model.return_value = self.ready
        self.client.get_model_version.return_value = self.ready
        self.client.get_model_version_by_alias.return_value = self.ready
        self.loaded = self.tracking.sklearn.load_model.return_value
        self.loaded.classes_ = [1, 2, 3, 4, 5]
        self.loaded.feature_names_in_ = ["f"]
        self.loaded.predict.return_value = [1]
        self.probs = [[1., 0., 0., 0., 0.]]
        self.loaded.predict_proba.return_value = self.probs
        self.frame = pd.DataFrame({"f": [1]})
        self.scope = nodes_from_source(ML_PATH, {"verify_incumbent_inference", "register_verified_candidate"},
            {"client": self.client, "mlflow": self.tracking, "full_model_name": "test.synthetic.model",
             "MlflowException": OSError})

    def register(self, **updates):
        args = dict(pred=[1], probabilities=self.probs, classes=self.loaded.classes_)
        return self.scope["register_verified_candidate"]("run", self.frame, **{**args, **updates})

    def test_non_numeric_probabilities_cannot_score_or_promote(self):
        self.loaded.predict_proba.return_value = [["1", "0", "0", "0", "0"]]
        with self.assertRaises(RuntimeError):
            self.scope["verify_incumbent_inference"](self.loaded, self.frame)
        with self.assertRaises(RuntimeError):
            self.register()
        self.client.set_registered_model_alias.assert_not_called()

    def test_replay_must_not_alias_booleans_or_out_of_range_values_to_valid_outputs(self):
        for updates in (dict(pred=[True]), dict(classes=[True, 2, 3, 4, 5]),
                        dict(probabilities=[[1.0000000001, 0, 0, 0, 0]])):
            with self.subTest(updates=updates), self.assertRaises(RuntimeError):
                self.register(**updates)
        self.client.set_registered_model_alias.assert_not_called()

    def test_invalid_version_must_not_reach_model_loading(self):
        self.ready.version = "Champion"
        with self.assertRaises(RuntimeError):
            self.register()
        self.tracking.sklearn.load_model.assert_not_called()

    def test_alias_readback_requires_ready_even_after_lost_acknowledgement(self):
        self.client.get_model_version_by_alias.return_value = NS(version="12", run_id="run", status="FAILED")
        for failure in (None, OSError()):
            self.client.set_registered_model_alias.side_effect = failure
            with self.subTest(failure=failure), self.assertRaises((RuntimeError, OSError)):
                self.register()


class BenchmarkEvidence(unittest.TestCase):
    def test_unsigned_predictions_do_not_turn_one_step_decrease_into_large_error(self):
        check = nodes_from_source(BENCHMARK, {"verified_probability_evidence"}, {"np": np})["verified_probability_evidence"]
        model = NS(classes_=[1, 2, 3, 4, 5], predict=lambda _: np.array([1], dtype=np.uint8),
                   predict_proba=lambda _: [[1, 0, 0, 0, 0]])
        predictions, _ = check(model, [[0]])
        self.assertEqual(abs(predictions - np.array([2], dtype=np.uint8)).item(), 1)

    def test_validation_experiment_cannot_escape_user_directory(self):
        import re
        tracking = Mock()
        validate = nodes_from_source(BENCHMARK, {"workspace_promotion"}, {"mlflow": tracking, "re": re})["workspace_promotion"]
        with self.assertRaises(ValueError):
            validate({}, None, None, [], [], "abcdef123456",
                     "/Workspace/Users/example/../../Shared/triage_release_validation_abcdef123456")
        tracking.set_tracking_uri.assert_not_called()

    def test_manifest_hash_describes_parsed_source_when_file_changes(self):
        import ast
        import hashlib
        from pathlib import Path
        from unittest.mock import patch

        build = nodes_from_source(BENCHMARK, {"production_contract"},
                                  {"ROOT": ML_PATH.parents[2], "ast": ast, "hashlib": hashlib})["production_contract"]
        source = b"numeric = ['x']\ndef train_candidate(): pass\n"
        reads = iter([source, b"changed"])
        with patch.object(Path, "read_bytes", side_effect=lambda: next(reads)), \
                patch.object(Path, "read_text", side_effect=lambda **kw: next(reads).decode()):
            result = build()
        self.assertEqual(result["model_code_revision"], hashlib.sha256(source).hexdigest())
        self.assertEqual(result["numeric"], ["x"])

    def test_partial_version_inventory_cannot_prove_idempotence(self):
        class Page(list):
            token = "another-page"
        weak = NS(version="1", run_id="weak")
        checked = NS(version="2", run_id="strong")
        tracking = NS(register_model=lambda *args: weak)
        client = Mock()
        client.search_model_versions.return_value = Page([weak, checked])
        client.get_model_version_by_alias.return_value = checked
        register = Mock(side_effect=[checked, checked, RuntimeError("different training manifest"),
                                     RuntimeError("different originating training run"),
                                     RuntimeError("predictions differ")])
        exercise = nodes_from_source(BENCHMARK, {"exercise_promotion"},
            {"mlflow": tracking, "np": np, "verified_probability_evidence": lambda *args: ([1], [[1]])}
        )["exercise_promotion"]
        with self.assertRaisesRegex(RuntimeError, "inventory"):
            exercise({"register_verified_candidate": register}, client, "m",
                     Mock(side_effect=["weak", "strong"]), NS(classes_=[1]), None, [[0]], [1], "key")


class BenchmarkChampion(unittest.TestCase):
    def test_alias_and_pinned_version_must_agree_and_be_ready(self):
        check = nodes_from_source(BENCHMARK, {"read_champion_identity"})["read_champion_identity"]
        client = Mock()
        ready = dict(name="catalog.schema.model", version="12", status="READY", run_id="train")
        for method in (client.get_model_version_by_alias, client.get_model_version):
            for field, bad in (("version", "13"), ("status", "PENDING_REGISTRATION"),
                               ("name", "unrelated"), ("run_id", " "), ("run_id", "other")):
                client.get_model_version_by_alias.return_value = NS(**ready)
                client.get_model_version.return_value = NS(**ready)
                method.return_value = NS(**{**ready, field: bad})
                with self.subTest(field=field, bad=bad), self.assertRaises(RuntimeError):
                    check(client, ready["name"], "12")
        client.get_model_version.return_value = NS(**ready)
        self.assertEqual(check(client, ready["name"], "12").run_id, "train")
        client.get_model_version.side_effect = PermissionError()
        with self.assertRaises(PermissionError):
            check(client, ready["name"], "12")
