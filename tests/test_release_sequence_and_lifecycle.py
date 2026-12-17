"""Regression tests for the ML release sequence and encounter lifecycle.

Covers the externally audited P0 corrections:
  * candidate vs Champion compared on the SAME holdout data (never via
    metrics logged by different historical runs),
  * rejected candidates never score new patients — the approved model
    (incumbent Champion) is used instead, and promotion happens only after
    the required checks succeed,
  * alias-not-found handling returns None only for genuine first installs
    while registry permission/service errors propagate,
  * capacity-aware bed allocation and encounter closure rules in the
    generator (no bed ever holds two concurrently-admitted patients).
"""
from __future__ import annotations

import ast
import pathlib
import re
import types
import unittest
from datetime import datetime, timedelta, timezone

import pandas as pd
from sklearn.metrics import balanced_accuracy_score, f1_score

from test_end_to_end_contracts import FakeDbutils, FakeFs, FakeSpark, execute_code, event_rows

ROOT = pathlib.Path(__file__).resolve().parents[1]
ML_PATH = ROOT / "src/notebooks/04_train_triage_model.py"
GENERATOR_PATH = ROOT / "src/notebooks/01_generate_sample_data.py"


def nodes_from_source(path, wanted, extra_globals=None):
    """Extract named functions/classes from a notebook source file."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in wanted:
            found[node.name] = node
    assert set(found) == set(wanted), (wanted, sorted(found))
    scope = dict(extra_globals or {})
    exec(compile(ast.Module(body=list(found.values()), type_ignores=[]), str(path), "exec"), scope)
    return scope


class FakeMlflowException(Exception):
    def __init__(self, message, error_code=""):
        super().__init__(message)
        self.error_code = error_code


class ChampionLookupTests(unittest.TestCase):
    def lookup(self, behavior):
        calls = []

        class Client:
            def get_model_version_by_alias(self, name, alias):
                calls.append((name, alias))
                return behavior()

        scope = nodes_from_source(
            ML_PATH, {"find_champion_version"},
            {"MlflowException": FakeMlflowException},
        )
        return scope["find_champion_version"](Client(), "model", "Champion"), calls

    def test_missing_model_or_alias_returns_none(self):
        for code in ("RESOURCE_DOES_NOT_EXIST", "RESOURCE_NOT_FOUND"):
            def raise_missing(code=code):
                raise FakeMlflowException("not found", code)
            result, calls = self.lookup(raise_missing)
            self.assertIsNone(result)
            self.assertEqual(calls, [("model", "Champion")])

    def test_invalid_parameter_with_alias_returns_none(self):
        def raise_invalid():
            raise FakeMlflowException("No such alias: Champion", "INVALID_PARAMETER_VALUE")
        self.assertIsNone(self.lookup(raise_invalid)[0])

    def test_only_explicit_missing_exact_alias_allows_bootstrap(self):
        for message in ("Parameter validation failed for Champion", "No such alias: ChampionOld",
                        "No such alias: Other", "Champion lookup has invalid model name"):
            def invalid(message=message):
                raise FakeMlflowException(message, "INVALID_PARAMETER_VALUE")
            with self.subTest(message=message), self.assertRaises(FakeMlflowException):
                self.lookup(invalid)
        def missing():
            raise FakeMlflowException("INVALID_PARAMETER_VALUE: Registered Model Alias 'champion' does not exist.",
                                      "INVALID_PARAMETER_VALUE")
        self.assertIsNone(self.lookup(missing)[0])

    def test_permission_and_service_errors_propagate(self):
        for code in ("PERMISSION_DENIED", "INVALID_STATE", "INTERNAL_ERROR"):
            def raise_registry(code=code):
                raise FakeMlflowException("registry unavailable", code)
            with self.assertRaises(FakeMlflowException):
                self.lookup(raise_registry)

    def test_non_mlflow_errors_propagate(self):
        def raise_other():
            raise PermissionError("denied")
        with self.assertRaises(PermissionError):
            self.lookup(raise_other)


class SameHoldoutDecisionTests(unittest.TestCase):
    def test_candidate_wins_only_when_both_metrics_hold(self):
        scope = nodes_from_source(ML_PATH, {"candidate_wins_same_holdout"})
        wins = scope["candidate_wins_same_holdout"]
        champion = {"f1_macro": 0.5, "balanced_accuracy": 0.6}
        self.assertFalse(wins({"f1_macro": 0.5, "balanced_accuracy": 0.6}, champion))
        self.assertTrue(wins({"f1_macro": 0.6, "balanced_accuracy": 0.7}, champion))
        self.assertFalse(wins({"f1_macro": 0.49, "balanced_accuracy": 0.9}, champion))
        self.assertFalse(wins({"f1_macro": 0.9, "balanced_accuracy": 0.59}, champion))

    def test_champion_is_rescored_on_this_runs_holdout_not_logged_metrics(self):
        source = ML_PATH.read_text(encoding="utf-8")
        # The incumbent Champion must be LOADED and re-predicted on this
        # run's X_test/y_test — never compared via metrics from another run.
        self.assertIn("def evaluate_version_on_holdout", source)
        self.assertIn("loaded.predict(X_test)", source)
        self.assertIn("f1_score(y_test, preds, average=", source)
        self.assertNotIn("data.metrics.get", source)

    def test_evaluate_version_on_holdout_rescores_loaded_model(self):
        X = pd.DataFrame({"f": [1.0, 2.0, 3.0, 4.0, 6.0, 5.0]})
        y = pd.Series([0, 0, 1, 1, 1, 0])
        y_pred = pd.Series([0, 0, 1, 1, 0, 1])  # deliberately imperfect

        class FakeLoaded:
            def predict(self, X_test):
                assert len(X_test) == len(y_pred)
                return y_pred.to_numpy()

        def load_model(uri):
            assert uri == "models:/demo_model/3"
            return FakeLoaded()

        fake_mlflow = types.SimpleNamespace(
            sklearn=types.SimpleNamespace(load_model=load_model)
        )
        scope = nodes_from_source(
            ML_PATH, {"evaluate_version_on_holdout"},
            {"mlflow": fake_mlflow, "f1_score": f1_score,
             "balanced_accuracy_score": balanced_accuracy_score},
        )
        result = scope["evaluate_version_on_holdout"]("models:/demo_model/3", X, y)
        self.assertEqual(
            result["f1_macro"],
            float(f1_score(y, y_pred, average="macro", zero_division=0)),
        )
        self.assertEqual(
            result["balanced_accuracy"],
            float(balanced_accuracy_score(y, y_pred)),
        )


class ApprovedModelScoringTests(unittest.TestCase):
    def test_alias_moves_only_after_exact_version_load_and_prediction_match(self):
        from unittest.mock import Mock
        registry, mlflow = Mock(), Mock()
        candidate = types.SimpleNamespace(version="12", status="READY", run_id="abc")
        mlflow.register_model.return_value = candidate
        registry.get_model_version.return_value = candidate
        registry.get_model_version_by_alias.return_value = candidate
        verified = mlflow.sklearn.load_model.return_value
        fn = nodes_from_source(ML_PATH, {"register_verified_candidate", "verify_incumbent_inference"}, {
            "client": registry, "mlflow": mlflow, "full_model_name": "cat.gold.demo",
        })["register_verified_candidate"]
        verified.predict.return_value = [2, 3]
        with self.assertRaisesRegex(RuntimeError, "differ"):
            fn("abc", [0, 1], [1, 3])
        registry.set_registered_model_alias.assert_not_called()
        verified.predict.return_value = [1, 3]
        frame = pd.DataFrame({"f": [0, 1]})
        verified.feature_names_in_ = ["f"]
        verified.classes_ = [1, 2, 3, 4, 5]
        probs = [[1., 0., 0., 0., 0.], [0., 0., 1., 0., 0.]]
        verified.predict_proba.return_value = probs
        self.assertIs(fn("abc", frame, [1, 3], probabilities=probs, classes=verified.classes_), candidate)
        registry.set_registered_model_alias.assert_called_once_with("cat.gold.demo", "Champion", "12")
        mlflow.sklearn.load_model.assert_called_with("models:/cat.gold.demo/12")

    def test_serverless_bootstrap_uses_non_replacing_delta_ctas(self):
        source = ML_PATH.read_text(encoding="utf-8")
        self.assertNotIn('mode("errorifexists")', source)
        self.assertIn("CREATE TABLE {history_table} USING DELTA AS SELECT", source)
        self.assertIn("CREATE TABLE {target_name} USING DELTA AS SELECT", source)

    def test_rejected_candidate_never_scores_new_patients(self):
        source = ML_PATH.read_text(encoding="utf-8")
        # When the candidate loses, the approved pipeline is the LOADED
        # incumbent Champion, and new patients are scored with it only.
        self.assertIn("approved_pipeline = mlflow.sklearn.load_model(", source)
        self.assertIn("approved_pipeline.predict(pdf[features])", source)
        self.assertNotIn("= pipeline.predict(pdf[features])", source)
        # The alias moves only AFTER the same-holdout comparison succeeded.
        decision = source.index("candidate_wins_same_holdout(candidate_metrics, champion_metrics)")
        alias_set = source.index(
            'client.set_registered_model_alias(full_model_name, "Champion", registered.version)'
        )
        self.assertGreater(alias_set, decision,
                          "alias must be set only after the release decision")


class WeeklyReleaseManifestTests(unittest.TestCase):
    def test_registry_recovery_rejects_unreliable_inventory_before_registering(self):
        from unittest.mock import Mock

        class Page(list):
            def __init__(self, token=None, versions=()):
                super().__init__(types.SimpleNamespace(version=version) for version in versions)
                self.token = token

        cases = (
            ("repeats continuation token", [Page("a"), Page("b"), Page("a"), Page()], [], 3),
            ("invalid continuation token", [Page(1), Page()], [], 1),
            ("exceeds page limit", [Page(str(i)) for i in range(11)] + [Page()], [], 10),
            ("exceeds result limit", [Page(versions=range(1, 27))], [], 1),
            ("invalid model version", [Page(versions=["0"])], [], 1),
            ("repeats model version", [Page("a", ["8"]), Page(versions=["8"])], ["8", "8"], 2),
            ("returned a different model version", [Page(versions=["8"])], ["9"], 1),
        )
        for error, pages, exact_versions, expected_calls in cases:
            with self.subTest(error=error):
                registry, tracking = Mock(), Mock()
                registry.search_model_versions.side_effect = pages
                registry.get_model_version.side_effect = [
                    types.SimpleNamespace(version=version, tags={}) for version in exact_versions
                ]
                release = nodes_from_source(ML_PATH, {"find_registered_release", "register_verified_candidate"},
                    {"client": registry, "mlflow": tracking, "full_model_name": "cat.gold.demo",
                     "MlflowException": FakeMlflowException})["register_verified_candidate"]
                with self.assertRaisesRegex(RuntimeError, error):
                    release("original", [0], [2], {"careflow_release_key": "weekly-2026-12-13"})
                self.assertEqual(registry.search_model_versions.call_count, expected_calls)
                tracking.register_model.assert_not_called()
                registry.set_registered_model_alias.assert_not_called()

    def test_registry_recovery_reads_exact_candidate_on_later_page(self):
        from unittest.mock import Mock, call

        class FirstPage(list):
            token = "next-page"

        tags = {"careflow_release_key": "weekly-2026-12-13", "careflow_training_manifest": "sha"}
        other = types.SimpleNamespace(version="9", tags={})
        candidate = types.SimpleNamespace(version="10", tags=tags)
        registry = Mock()
        registry.search_model_versions.side_effect = [FirstPage([other]), [candidate]]
        registry.get_model_version.side_effect = [other, candidate]
        lookup = nodes_from_source(ML_PATH, {"find_registered_release"}, {
            "client": registry, "full_model_name": "cat.gold.demo", "MlflowException": FakeMlflowException,
        })["find_registered_release"]
        self.assertIs(lookup(tags), candidate)
        self.assertEqual(registry.search_model_versions.call_args_list, [
            call("name = 'cat.gold.demo'", max_results=25, page_token=None),
            call("name = 'cat.gold.demo'", max_results=25, page_token="next-page"),
        ])

    def test_new_candidate_must_match_exact_registry_version_before_artifact_load(self):
        from unittest.mock import Mock

        registry, tracking = Mock(), Mock()
        tracking.register_model.return_value = types.SimpleNamespace(version="8", run_id="original")
        registry.get_model_version.return_value = types.SimpleNamespace(version="9", status="READY", run_id="original")
        tracking.sklearn.load_model.return_value.predict.return_value = [2]
        registry.get_model_version_by_alias.return_value = registry.get_model_version.return_value
        release = nodes_from_source(ML_PATH, {"register_verified_candidate"}, {
            "client": registry, "mlflow": tracking, "full_model_name": "cat.gold.demo",
        })["register_verified_candidate"]
        with self.assertRaisesRegex(RuntimeError, "unexpected readiness or run lineage"):
            release("original", [0], [2])
        tracking.sklearn.load_model.assert_not_called()
        registry.set_registered_model_alias.assert_not_called()

    def test_completed_rejection_short_circuits_and_registry_retry_resumes_original_cohort(self):
        from unittest.mock import Mock, MagicMock
        client, tracking, release = Mock(), MagicMock(), Mock()
        champion = types.SimpleNamespace(version="19")
        last = types.SimpleNamespace(info=types.SimpleNamespace(run_id="original", status="FINISHED"),
            data=types.SimpleNamespace(tags={"release_decision":"retained_champion_holdout"}))
        interrupted = types.SimpleNamespace(info=types.SimpleNamespace(run_id="newer", status="FAILED"),
                                            data=types.SimpleNamespace(tags={}))
        client.search_runs.return_value=[interrupted,last]
        env={"client":client,"experiment":types.SimpleNamespace(experiment_id="1"),
             "full_model_name":"cat.gold.demo","mlflow":tracking,"features":["f"],"pd":pd,
             "release_candidate_or_keep_incumbent":release,"re":re}
        resume=nodes_from_source(ML_PATH,{"resume_training_decision", "require_model_source_revision"},env)["resume_training_decision"]
        latest={"careflow_release_key":"weekly-2026-12-13"}
        self.assertIs(resume(champion,latest),champion)
        release.assert_not_called()
        last.data.tags={"verification_artifact":"complete","careflow_training_manifest":"prior"}
        with self.assertRaisesRegex(ValueError, "source revision"):
            resume(champion, latest)
        tracking.artifacts.load_dict.assert_not_called()
        release.assert_not_called()
        last.data.tags["careflow_model_code_revision"] = "ab" * 32
        last.data.tags["careflow_feature_schema"] = "f"
        last.data.metrics = {"test_rows": 1.0}
        tracking.artifacts.load_dict.return_value={"rows":[{"f":2}],"predictions":[1],
                                                   "probabilities":[[.8,.2,0,0,0]],"classes":[1,2,3,4,5]}
        self.assertIs(resume(champion,latest),release.return_value)
        args=release.call_args.args
        self.assertEqual(args[1],"original")
        self.assertEqual(args[2].to_dict("records"),[{"f":2}])
        self.assertEqual(args[4]["careflow_training_manifest"],"prior")
        tracking.start_run.assert_called_once_with(run_id="original")

    def test_partitioned_registry_replay_preserves_original_context_and_tags(self):
        from unittest.mock import MagicMock
        registry, tracking = MagicMock(), MagicMock()
        context = {"careflow_release_key": "weekly-2026-12-13", "careflow_registered_model": "cat.gold.demo",
                   "careflow_training_manifest": "ab" * 32, "careflow_model_code_revision": "cd" * 32,
                   "careflow_feature_schema": "f", "careflow_patient_partition": "careflow-patient-v1",
                   "careflow_incumbent_partition": "NO_INCUMBENT", "careflow_evaluated_champion": "no-champion",
                   "careflow_train_cohort": "ef" * 32, "careflow_test_cohort": "dd" * 32}
        verified = tracking.sklearn.load_model.return_value
        verified.feature_names_in_ = ["f"]
        verified.predict.return_value = [2]
        verified.classes_ = [1, 2, 3, 4, 5]
        verified.predict_proba.return_value = [[0., 1., 0., 0., 0.]]
        replay = {"rows": [{"f": 2}], "predictions": verified.predict.return_value,
                  "classes": verified.classes_, "probabilities": verified.predict_proba.return_value}
        tracking.artifacts.load_dict.return_value = replay
        helpers = nodes_from_source(ML_PATH, {
            "resume_training_decision", "require_model_source_revision", "verification_digest",
            "release_candidate_or_keep_incumbent", "register_verified_candidate", "verify_incumbent_inference",
        }, {"client": registry, "experiment": types.SimpleNamespace(experiment_id="1"),
            "full_model_name": "cat.gold.demo", "mlflow": tracking, "features": ["f"], "pd": pd, "re": re,
            "MlflowException": FakeMlflowException, "find_registered_release": lambda *_: None,
            "find_champion_version": lambda *_: None})
        tags = {**context, "verification_artifact": "complete-v2",
                "verification_sha256": helpers["verification_digest"]("original", context, replay)}
        registry.search_runs.return_value = [types.SimpleNamespace(
            info=types.SimpleNamespace(run_id="original", status="FINISHED"),
            data=types.SimpleNamespace(tags=tags, metrics={"test_rows": 1.0}))]
        exact = types.SimpleNamespace(version="20", status="READY", run_id="original", tags=context)
        tracking.register_model.return_value = exact
        registry.get_model_version.return_value = exact
        registry.get_model_version_by_alias.return_value = exact
        new_context = {**context, "careflow_train_cohort": "00" * 32}
        self.assertIs(helpers["resume_training_decision"](None, new_context), exact)
        tracking.start_run.assert_called_once_with(run_id="original")
        tracking.register_model.assert_called_once_with("runs:/original/model", "cat.gold.demo", tags=context)
        tracking.set_tag.assert_any_call("release_decision", "promoted")
        tracking.set_tag.assert_any_call("registered_model_version", "20")

    def test_version_write_failure_cannot_leave_a_promoted_marker(self):
        from unittest.mock import Mock
        tracking = Mock()
        tags = {}
        def write(key, value):
            if key == "registered_model_version":
                raise FakeMlflowException("tracking unavailable")
            tags[key] = value
        tracking.set_tag.side_effect = write
        release = nodes_from_source(ML_PATH, {"release_candidate_or_keep_incumbent"}, {
            "mlflow": tracking, "MlflowException": FakeMlflowException,
            "register_verified_candidate": Mock(return_value=types.SimpleNamespace(version="20")),
        })["release_candidate_or_keep_incumbent"]
        with self.assertRaises(FakeMlflowException):
            release(None, "original", None, None, {"careflow_training_manifest": "sha"})
        self.assertNotIn("release_decision", tags)

    def test_interrupted_promotion_repairs_tags_without_registration_or_alias_writes(self):
        from unittest.mock import MagicMock
        registry, tracking = MagicMock(), MagicMock()
        context = {"careflow_release_key": "weekly-2026-12-13", "careflow_registered_model": "cat.gold.demo",
                   "careflow_training_manifest": "ab" * 32, "careflow_model_code_revision": "cd" * 32,
                   "careflow_feature_schema": "f", "careflow_evaluated_champion": "19:before"}
        champion = types.SimpleNamespace(version="20", status="READY", run_id="original", tags=context)
        prior = types.SimpleNamespace(version="19", status="READY", run_id="before", tags={})
        verified = tracking.sklearn.load_model.return_value
        verified.feature_names_in_, verified.classes_ = ["f"], [1, 2, 3, 4, 5]
        verified.predict.return_value = [2]
        verified.predict_proba.return_value = [[0., 1., 0., 0., 0.]]
        replay = {"rows": [{"f": 2}], "predictions": [2], "classes": verified.classes_,
                  "probabilities": verified.predict_proba.return_value}
        tracking.artifacts.load_dict.return_value = replay
        registry.get_model_version.return_value = champion
        registry.search_model_versions.return_value = [champion]
        registry.get_model_version_by_alias.return_value = champion
        helpers = nodes_from_source(ML_PATH, {
            "resume_training_decision", "require_model_source_revision", "verification_digest",
            "register_verified_candidate", "verify_incumbent_inference", "find_registered_release",
            "release_candidate_or_keep_incumbent",
        }, {"client": registry, "experiment": types.SimpleNamespace(experiment_id="1"),
            "full_model_name": "cat.gold.demo", "mlflow": tracking, "features": ["f"], "pd": pd, "re": re,
            "MlflowException": FakeMlflowException, "find_champion_version": registry.get_model_version_by_alias})
        tags = {**context, "verification_artifact": "complete-v2",
                "verification_sha256": helpers["verification_digest"]("original", context, replay)}
        attempt = types.SimpleNamespace(info=types.SimpleNamespace(run_id="original", status="FAILED"),
                                        data=types.SimpleNamespace(tags=tags, metrics={"test_rows": 1.0}))
        registry.search_runs.return_value = [attempt]
        resume = helpers["resume_training_decision"]
        for partial in ({"release_decision": "promoted"}, {"registered_model_version": "20"}):
            with self.subTest(partial=partial):
                attempt.data.tags = {**tags, **partial}
                tracking.reset_mock()
                self.assertIs(resume(champion, context), champion)
                tracking.sklearn.load_model.assert_called_once_with("models:/cat.gold.demo/20")
                tracking.start_run.assert_called_once_with(run_id="original")
                tracking.set_tag.assert_any_call("registered_model_version", "20")
                tracking.set_tag.assert_any_call("release_decision", "promoted")
                tracking.register_model.assert_not_called()
        tracking.reset_mock()
        with self.assertRaises(RuntimeError):
            resume(prior, context)
        for extra in ({"registered_model_version": "020"}, {"registered_model_version": "21"},
                      {"registered_model_version": "20", "release_decision": "retained_champion_baseline"}):
            attempt.data.tags = {**tags, **extra}
            with self.subTest(extra=extra), self.assertRaises(RuntimeError):
                resume(champion, context)
        attempt.data.tags = {**tags, "registered_model_version": "20"}
        registry.search_model_versions.return_value = []
        with self.assertRaises(RuntimeError):
            resume(champion, context)
        registry.search_model_versions.return_value = [champion]
        registry.get_model_version_by_alias.return_value = prior
        with self.assertRaises(RuntimeError):
            resume(champion, context)
        tracking.register_model.assert_not_called()
        tracking.start_run.assert_not_called()
        registry.set_registered_model_alias.assert_not_called()
        attempt.info.status = "FINISHED"
        attempt.data.tags["release_decision"] = "promoted"
        self.assertIs(resume(prior, context), prior)
        tracking.start_run.assert_not_called()

    def test_registry_replay_rejects_incomplete_holdout_before_reopening_run(self):
        from unittest.mock import MagicMock

        registry, tracking, release = MagicMock(), MagicMock(), MagicMock()
        context = {"careflow_release_key": "weekly-2026-12-13", "careflow_registered_model": "cat.gold.demo",
                   "careflow_training_manifest": "ab" * 32, "careflow_model_code_revision": "cd" * 32,
                   "careflow_feature_schema": "f"}
        last = types.SimpleNamespace(info=types.SimpleNamespace(run_id="original", status="FINISHED"),
            data=types.SimpleNamespace(tags={**context, "verification_artifact": "complete"},
                                       metrics={"test_rows": 2.0}))
        registry.search_runs.return_value = [last]
        helpers = nodes_from_source(ML_PATH, {"resume_training_decision", "require_model_source_revision",
                                             "verification_digest"}, {
            "client": registry, "experiment": types.SimpleNamespace(experiment_id="1"),
            "full_model_name": "cat.gold.demo", "mlflow": tracking, "features": ["f"], "pd": pd,
            "release_candidate_or_keep_incumbent": release, "re": re,
        })
        resume = helpers["resume_training_decision"]
        proof = {"rows": [{"f": 2}, {"f": 3}], "predictions": [1, 2],
                 "probabilities": [[.8, .2, 0, 0, 0], [.2, .8, 0, 0, 0]], "classes": [1, 2, 3, 4, 5]}
        truncated = {k: v[:1] for k, v in proof.items() if k != "classes"}
        for change in ({"probabilities": None}, {"rows": [{"f": 2}, {"wrong": 3}]}, truncated,
                       {"predictions": [1]}, {"classes": None}, {"probabilities": [[.8, .2], [.2, .8]]}):
            tracking.artifacts.load_dict.return_value = {**proof, **change}
            with self.subTest(change=change), self.assertRaisesRegex(RuntimeError, "holdout"):
                resume(None, context)
        tracking.start_run.assert_not_called()
        release.assert_not_called()

        # Newer receipts also bind values, even when the replay shape still agrees.
        last.data.tags["verification_artifact"] = "complete-v2"
        tracking.artifacts.load_dict.return_value = proof
        with self.assertRaisesRegex(RuntimeError, "digest"):
            resume(None, context)
        digest = helpers["verification_digest"]
        last.data.tags["verification_sha256"] = digest("original", context, proof)
        tracking.artifacts.load_dict.return_value = {**proof, "rows": [{"f": 2}, {"f": 4}]}
        with self.assertRaisesRegex(RuntimeError, "digest"):
            resume(None, context)
        tracking.artifacts.load_dict.return_value = proof
        last.data.tags["careflow_model_code_revision"] = "ef" * 32
        with self.assertRaisesRegex(RuntimeError, "digest"):
            resume(None, context)
        tracking.start_run.assert_not_called()
        release.assert_not_called()
        last.data.tags.update(context)
        self.assertIs(resume(None, context), release.return_value)
        tracking.start_run.assert_called_once_with(run_id="original")

    def test_matching_but_invalid_model_outputs_cannot_move_alias(self):
        from unittest.mock import Mock

        registry, tracking = Mock(), Mock()
        ready = types.SimpleNamespace(version="21", status="READY", run_id="candidate")
        registry.get_model_version.return_value = tracking.register_model.return_value = ready
        registry.get_model_version_by_alias.return_value = ready
        model = tracking.sklearn.load_model.return_value
        register = nodes_from_source(ML_PATH, {"register_verified_candidate", "verify_incumbent_inference"},
            {"client": registry, "mlflow": tracking, "full_model_name": "cat.gold.demo"})["register_verified_candidate"]
        frame = pd.DataFrame({"f": [2]})
        labels = [1, 2, 3, 4, 5]
        valid = [[.8, .2, 0, 0, 0]]
        for columns, classes, values in ((["f"], labels, None), (["f"], labels, [[.8, .6, 0, 0, 0]]),
                                          (["f"], labels, [[.2, .8, 0, 0, 0]]), (["wrong"], labels, valid),
                                          (["f"], [1, 2], [[.8, .2]])):
            model.feature_names_in_ = columns
            model.classes_ = classes
            model.predict.return_value = [1]
            model.predict_proba.return_value = values
            with self.subTest(columns=columns, values=values), self.assertRaises(RuntimeError):
                register("candidate", frame, [1], probabilities=values, classes=classes)
        registry.set_registered_model_alias.assert_not_called()

    def test_ambiguous_and_active_release_histories_never_refit(self):
        from unittest.mock import Mock
        tracking = Mock()
        args = {"client": tracking, "experiment": types.SimpleNamespace(experiment_id="test"),
                "full_model_name":"catalog.schema.model"}
        resume = nodes_from_source(ML_PATH, {"resume_training_decision"}, args)["resume_training_decision"]
        context = {"careflow_release_key": "test"}
        def attempt(status, **tags):
            return types.SimpleNamespace(info=types.SimpleNamespace(status=status),
                                         data=types.SimpleNamespace(tags=tags))
        old = attempt("FINISHED", verification_artifact="complete")
        failed = attempt("FAILED")
        for history, error in (([old, old], "Multiple training runs"),
                               ([attempt("RUNNING"), old], "still active"),
                               ([failed] * 26, "Too many matching")):
            tracking.search_runs.return_value = history
            with self.subTest(error=error), self.assertRaisesRegex(RuntimeError, error):
                resume(None, context)
        tracking.search_runs.return_value = [failed]
        self.assertIsNone(resume(None, context))

    def test_repair_reuses_existing_verified_candidate(self):
        from unittest.mock import Mock

        trained = types.SimpleNamespace(version="12", status="READY", run_id="original",
            tags={"careflow_release_key": "weekly-2026-12-13", "careflow_training_manifest": "sha"})
        registry, tracking = Mock(), Mock()
        registry.search_model_versions.return_value = [trained]
        registry.get_model_version.return_value = trained
        registry.get_model_version_by_alias.return_value = trained
        model = tracking.sklearn.load_model.return_value
        model.feature_names_in_ = ["f"]
        model.predict.return_value = [2]
        model.classes_ = [1, 2, 3, 4, 5]
        probs = [[0., 1., 0., 0., 0.]]
        model.predict_proba.return_value = probs
        frame = pd.DataFrame({"f": [0]})
        methods = nodes_from_source(ML_PATH, {"find_registered_release", "register_verified_candidate",
                                             "verify_incumbent_inference"}, {
            "client": registry, "mlflow": tracking, "full_model_name": "cat.gold.demo",
            "MlflowException": FakeMlflowException, "find_champion_version": lambda *_: registry.get_model_version_by_alias(),
        })
        release = methods["register_verified_candidate"]
        with self.assertRaisesRegex(RuntimeError, "different originating training run"):
            release("unrelated", [0], [2], trained.tags.copy())
        registry.set_registered_model_alias.assert_not_called()
        self.assertIs(release("original", frame, [2], trained.tags.copy(), probs, model.classes_), trained)
        tracking.register_model.assert_not_called()
        registry.set_registered_model_alias.assert_not_called()
        registry.get_model_version_by_alias.return_value = types.SimpleNamespace(version="14", run_id="newer", status="READY")
        for stored in ({"careflow_evaluated_champion": "10:older"}, {}):
            with self.assertRaisesRegex(RuntimeError, "differs from the incumbent"):
                release("original", frame, [2], {**trained.tags, **stored}, probs, model.classes_)
        registry.set_registered_model_alias.assert_not_called()

        context = {**trained.tags, "careflow_training_manifest": "different"}
        with self.assertRaisesRegex(RuntimeError, "different training manifest"):
            release("repaired", [0], [2], context)
        tracking.register_model.assert_not_called()

    def test_mismatched_probability_outputs_cannot_move_alias(self):
        from unittest.mock import Mock
        registry, tracking = Mock(), Mock()
        exact = types.SimpleNamespace(version="7",status="READY",run_id="r")
        registry.get_model_version.return_value=tracking.register_model.return_value=exact
        loaded=tracking.sklearn.load_model.return_value
        loaded.predict.return_value=[1]
        loaded.classes_=[1,2,3,4,5]
        loaded.predict_proba.return_value=[[0.6,0.4,0,0,0]]
        fn=nodes_from_source(ML_PATH, {"register_verified_candidate"},
            {"mlflow":tracking,"client":registry,"full_model_name":"cat.g.m"})["register_verified_candidate"]
        with self.assertRaisesRegex(RuntimeError,"probability"):
            fn("r",[0],[1],probabilities=[[0.99,0.01,0,0,0]],classes=loaded.classes_)
        loaded.predict_proba.return_value = [0.99, 0.01, 0, 0, 0]
        with self.assertRaisesRegex(RuntimeError, "probability"):
            fn("r", [0], [1], probabilities=[[0.99, 0.01, 0, 0, 0]], classes=loaded.classes_)
        registry.set_registered_model_alias.assert_not_called()

    def test_pending_candidate_cannot_move_alias_or_create_another_version(self):
        from unittest.mock import Mock

        pending = types.SimpleNamespace(version="13", status="PENDING_REGISTRATION", run_id="original",
            tags={"careflow_release_key": "weekly-2026-12-13", "careflow_training_manifest": "sha"})
        registry, tracking = Mock(), Mock()
        registry.search_model_versions.return_value = [pending]
        registry.get_model_version.return_value = pending
        methods = nodes_from_source(ML_PATH, {"find_registered_release", "register_verified_candidate"}, {
            "client": registry, "mlflow": tracking, "full_model_name": "cat.gold.demo",
            "MlflowException": FakeMlflowException,
        })
        from unittest.mock import patch
        with patch("time.sleep"), self.assertRaisesRegex(RuntimeError, "unexpected readiness"):
            methods["register_verified_candidate"]("original", [0], [0], pending.tags)
        registry.set_registered_model_alias.assert_not_called()
        tracking.register_model.assert_not_called()


class RegistryReleaseFallbackTests(unittest.TestCase):
    def test_fallback_requires_valid_probability_simplex_and_label_order(self):
        from unittest.mock import Mock
        model=Mock()
        model.feature_names_in_=["f"]
        model.classes_=[1,2]
        model.predict.return_value=[1]
        check=nodes_from_source(ML_PATH,{"verify_incumbent_inference"},{})["verify_incumbent_inference"]
        frame=pd.DataFrame({"f":[1]})
        for invalid in ([[.6,.6]], [[float("nan"),.1]], [[.4,.6]], [[1.1,-.1]], [[1.0]]):
            model.predict_proba.return_value=invalid
            with self.subTest(invalid=invalid),self.assertRaisesRegex(RuntimeError,"probability"):
                check(model,frame)
        model.predict_proba.return_value=[[.6,.4]]
        check(model,frame)

    def test_fallback_requires_exact_incumbent_to_remain_ready(self):
        winner = types.SimpleNamespace(version="19", run_id="approved", status="READY")
        prepared = {"observed": winner}
        tags = {}

        def fail_registration(*_args):
            raise FakeMlflowException("artifact verification unavailable")

        release = nodes_from_source(ML_PATH, {"release_candidate_or_keep_incumbent","verify_incumbent_inference"}, {
            "MlflowException": FakeMlflowException,
            "register_verified_candidate": fail_registration,
            "dbutils": types.SimpleNamespace(jobs=types.SimpleNamespace(taskValues=types.SimpleNamespace(set=lambda **kw:None))),
            "find_champion_version": lambda *_: prepared["observed"],
            "mlflow": types.SimpleNamespace(set_tag=tags.__setitem__,sklearn=types.SimpleNamespace(load_model=lambda _: types.SimpleNamespace(feature_names_in_=["f"],classes_=[1,2],predict=lambda frame: [1],predict_proba=lambda frame:[[.9,.1]]))),
            "client": object(),
            "full_model_name": "catalog.schema.model",
        })["release_candidate_or_keep_incumbent"]
        self.assertIs(release(winner, "candidate", pd.DataFrame({"f":[0]}), None), winner)
        self.assertEqual(tags["release_decision"], "retained_champion_registry_unverified")
        for observed in (None, types.SimpleNamespace(version="20", run_id="candidate", status="READY"),
                         types.SimpleNamespace(version="19", run_id="approved", status="PENDING_REGISTRATION")):
            prepared["observed"] = observed
            with self.assertRaises(FakeMlflowException):
                release(winner, "candidate", None, None)
        with self.assertRaises(FakeMlflowException):
            release(None, "candidate", None, None)


class BedAllocatorTests(unittest.TestCase):
    def allocator(self, pools=None, preoccupied=()):
        scope = nodes_from_source(
            GENERATOR_PATH, {"BedAllocator"},
            {"datetime": datetime, "timezone": timezone, "timedelta": timedelta},
        )
        pools = pools or {"Emergency": ("ED", 2), "ICU": ("ICU", 1)}
        return scope["BedAllocator"](pools, preoccupied)

    def test_never_assigns_same_bed_to_overlapping_stays(self):
        a = self.allocator()
        t0 = datetime(2026, 11, 3, tzinfo=timezone.utc)
        self.assertEqual(a.allocate("ICU", t0, t0 + timedelta(hours=2)), "ICU-001")
        # Pool of one is busy: boarding (None), never a shared bed.
        self.assertIsNone(
            a.allocate("ICU", t0 + timedelta(hours=1), t0 + timedelta(hours=3))
        )

    def test_bed_is_released_after_interval_ends(self):
        a = self.allocator()
        t0 = datetime(2026, 11, 3, tzinfo=timezone.utc)
        self.assertEqual(a.allocate("Emergency", t0, t0 + timedelta(hours=1)), "ED-001")
        self.assertEqual(
            a.allocate("Emergency", t0 + timedelta(hours=2), t0 + timedelta(hours=3)),
            "ED-001",
        )

    def test_open_ended_stay_holds_bed_for_whole_run(self):
        a = self.allocator()
        t0 = datetime(2026, 11, 3, tzinfo=timezone.utc)
        # Two still-admitted patients take both ED beds and never free them;
        # a third overlapping request must board (None), never share a bed.
        self.assertEqual(a.allocate("Emergency", t0, None), "ED-001")
        self.assertEqual(a.allocate("Emergency", t0 + timedelta(hours=1), None), "ED-002")
        self.assertIsNone(a.allocate("Emergency", t0 + timedelta(hours=10), None))

    def test_preoccupied_live_beds_are_never_reused(self):
        a = self.allocator(preoccupied={"ED-001"})
        t0 = datetime(2026, 11, 3, tzinfo=timezone.utc)
        self.assertEqual(a.allocate("Emergency", t0, None), "ED-002")


class EncounterLifecycleTests(unittest.TestCase):
    @staticmethod
    def generate(run_id="lifecycle01", n="120", batches="4"):
        fs = FakeFs()
        params = {
            "catalog": "workspace", "schema": "careflow360", "volume": "landing",
            "num_patients": n, "num_batches": batches, "run_id": run_id,
            "reset_events": "false", "seconds_between_batches": "0",
        }
        execute_code(GENERATOR_PATH, FakeSpark(), FakeDbutils(params, fs))
        return event_rows(fs, "adt")

    @staticmethod
    def parse_ts(value):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))

    def test_no_bed_ever_holds_two_concurrently_admitted_patients(self):
        rows = self.generate()
        per_encounter = {}
        for row in rows:
            per_encounter.setdefault((row["patient_id"], row["encounter_id"]), []).append(row)
        intervals = {}
        order = ["A01_ADMIT", "A02_TRANSFER", "A03_DISCHARGE"]
        for events in per_encounter.values():
            events.sort(key=lambda r: r["event_ts"])
            kinds = [r["event_type"] for r in events]
            self.assertEqual(kinds[0], "A01_ADMIT")
            self.assertEqual(kinds, sorted(kinds, key=order.index),
                             "ADT events must follow admit -> transfer -> discharge")
            admit, *rest = events
            transfer = next((r for r in rest if r["event_type"] == "A02_TRANSFER"), None)
            discharge = next((r for r in rest if r["event_type"] == "A03_DISCHARGE"), None)
            admit_ts = self.parse_ts(admit["event_ts"])
            ed_end = (
                self.parse_ts(transfer["event_ts"]) if transfer
                else self.parse_ts(discharge["event_ts"]) if discharge
                else None
            )
            if admit["bed_id"]:
                intervals.setdefault(admit["bed_id"], []).append((admit_ts, ed_end))
            if transfer and transfer["bed_id"]:
                start = self.parse_ts(transfer["event_ts"])
                end = self.parse_ts(discharge["event_ts"]) if discharge else None
                intervals.setdefault(transfer["bed_id"], []).append((start, end))
        never = datetime.max.replace(tzinfo=timezone.utc)
        conflicts = 0
        for stays in intervals.values():
            for i in range(len(stays)):
                for j in range(i + 1, len(stays)):
                    a_start, a_end = stays[i]
                    b_start, b_end = stays[j]
                    if (a_start < (b_end or never)) and (b_start < (a_end or never)):
                        conflicts += 1
        self.assertEqual(conflicts, 0,
                         "a bed must never hold two concurrently-admitted patients")

    def test_assigned_beds_match_department_pool_and_allow_boarding(self):
        rows = self.generate(run_id="lifecycle02")
        pools = {"ED": 80, "OBS": 60, "MED": 60, "SUR": 60, "ICU": 40, "TEL": 40}
        assigned = 0
        for row in rows:
            bed = row["bed_id"]
            if bed is None:
                continue
            prefix, _, number = bed.partition("-")
            self.assertIn(prefix, pools, bed)
            self.assertTrue(1 <= int(number) <= pools[prefix], bed)
            assigned += 1
        # Capacity pressure is realistic: some patients board without a bed,
        # but nobody ever shares one.
        self.assertGreater(assigned, 0)


class LoadOpenBedsRankingTests(unittest.TestCase):
    """Rank all recent ADT event types before looking for occupied beds."""

    def sql(self, table_name="workspace.careflow360_silver.adt",
            cutoff="2026-11-01T07:00:00Z"):
        scope = nodes_from_source(GENERATOR_PATH, {"open_beds_sql"})
        return scope["open_beds_sql"](table_name, cutoff)

    def test_window_sorts_recent_events_including_discharges(self):
        sql = self.sql()
        inner = sql[sql.index("FROM workspace") : sql.index(") WHERE")]
        self.assertNotIn("bed_id IS NOT NULL", inner)
        self.assertNotIn("event_type !=", inner)
        self.assertIn("WHERE event_ts >=", inner)
        outer = sql[sql.index(") WHERE"):]
        self.assertIn("rn = 1", outer)
        self.assertIn("event_type != 'A03_DISCHARGE'", outer)
        self.assertIn("bed_id IS NOT NULL", outer)

    def test_latest_event_semantics_over_fixture_events(self):
        import sqlite3
        older = "2026-11-02T01:00:00Z"   # inside the 48h window
        recent = "2026-11-03T05:30:00Z"   # inside the 48h window
        stale = "2026-10-20T00:00:00Z"    # outside the 48h window
        events = [
            # Still admitted: bed stays occupied.
            ("P1", "E1", "ED-001", "A01_ADMIT", older),
            # Discharged later: the NULL-bed discharge row must FREE ED-002
            # even though the admit row still references a non-null bed.
            ("P2", "E2", "ED-002", "A01_ADMIT", older),
            ("P2", "E2", None, "A03_DISCHARGE", recent),
            # Stale legacy encounter: ignored by the cutoff.
            ("P3", "E3", "MED-005", "A01_ADMIT", stale),
            # Transferred: only the latest bed is occupied; ED-003 was freed.
            ("P4", "E4", "ED-003", "A01_ADMIT", older),
            ("P4", "E4", "ICU-002", "A02_TRANSFER", recent),
            # A timestamp tie must prefer a discharge over a transfer.
            ("P5", "E5", None, "A03_DISCHARGE", recent),
            ("P5", "E5", "MED-001", "A02_TRANSFER", recent),
            # A timestamp tie must prefer a transfer over an admission.
            ("P6", "E6", "MED-002", "A02_TRANSFER", recent),
            ("P6", "E6", "ED-004", "A01_ADMIT", recent),
            # Events exactly at the cutoff are still in the window.
            ("P7", "E7", "ED-005", "A01_ADMIT", "2026-11-01T07:00:00Z"),
        ]
        conn = sqlite3.connect(":memory:")
        conn.execute(
            "CREATE TABLE adt (patient_id TEXT, encounter_id TEXT, bed_id TEXT,"
            " event_type TEXT, event_ts TEXT, event_id TEXT, department TEXT,"
            " _ingest_ts TEXT, _source_file TEXT)"
        )
        rows = [(*event, str(i), "Demo", event[-1], "a") for i, event in enumerate(events)]
        # A repeated ID across encounters follows the original earlier source.
        # A future discharge also cannot replace its valid open admission.
        rows.extend([
            ("P9", "E9", "ED-099", "A01_ADMIT", recent, "0", "Demo", recent, "z"),
            ("P1", "E1", None, "A03_DISCHARGE", "2030-12-01T00:00:00Z", "future", "Demo", recent, "z"),
        ])
        conn.executemany("INSERT INTO adt VALUES (?,?,?,?,?,?,?,?,?)", rows)
        conn.create_function("plus_five", 1, lambda value: (
            datetime.fromisoformat(value.replace("Z", "+00:00")) + timedelta(minutes=5)
        ).isoformat().replace("+00:00", "Z"))
        sql = (self.sql(table_name="adt").replace("TIMESTAMP '", "'")
               .replace("_ingest_ts + INTERVAL 5 MINUTES", "plus_five(_ingest_ts)"))
        rows = conn.execute(sql).fetchall()
        self.assertEqual({row[0] for row in rows}, {"ED-001", "ICU-002", "MED-002", "ED-005"})


if __name__ == "__main__":
    unittest.main(verbosity=2)


class HistoricalIntakeDrainTests(unittest.TestCase):
    def test_returning_patient_keeps_deferred_encounter_across_bounded_drains(self):
        class Keys(set):
            def select(self,*_): return self
            def join(self,right,keys,how):
                if how != "left_anti":
                    raise AssertionError(how)
                return Keys(self-right)
        eligible=Keys({("A","first"),("B","first")})
        current=Keys(eligible)
        scored=Keys()
        spark=types.SimpleNamespace(catalog=types.SimpleNamespace(tableExists=lambda _:True),table=lambda _:scored)
        f=nodes_from_source(ML_PATH,{"remaining_intake_keys"},{"eligible_keys":eligible,
            "current_keys":current,"prediction_table":"pred","spark":spark,
            "encounter_keys":["patient_id","encounter_id"]})["remaining_intake_keys"]
        scored.add(sorted(f())[0])  # budget of one; B's earlier visit was deferred
        current.remove(("B","first"))
        current.add(("B","second"))
        eligible.add(("B","second"))
        self.assertEqual(f(),{("B","first"),("B","second")})
        while f():
            scored.add(sorted(f())[0])
        self.assertEqual(scored,eligible)
        self.assertFalse(f())


class TestPredictionRunProvenance(unittest.TestCase):
    def test_prediction_run_provenance_preserves_unknown_values(self):
        from pathlib import Path
        root = Path(__file__).resolve().parents[1]
        notebook = (root / "src/notebooks/04_train_triage_model.py").read_text(encoding="utf-8")
        bundle = (root / "resources/03_jobs.yml").read_text(encoding="utf-8")
        assert 'scoring_job_run_id: "{{job.run_id}}"' in bundle
        assert 'widget("scoring_job_run_id", "").strip() or None' in notebook
        assert notebook.count('"scoring_job_run_id": "STRING"') == 2
        assert '.withColumn("scoring_job_run_id", F.lit(scoring_job_run_id).cast("string"))' in notebook

class ClassReleaseGuardTests(unittest.TestCase):
    def test_support_and_recall_nonregression(self):
        scope = nodes_from_source(ML_PATH, {"class_support_ready", "class_recall_nonregression"})
        ready = scope["class_support_ready"]
        guard = scope["class_recall_nonregression"]
        incumbent = {key: value for label in range(1, 6) for key, value in (
            (f"class_{label}_support", 40), (f"class_{label}_recall", 0.8)
        )}
        self.assertTrue(ready(incumbent))
        self.assertFalse(ready({**incumbent, "class_1_support": 19}))
        self.assertFalse(ready({**incumbent, "class_1_recall": None}))
        self.assertFalse(ready({**incumbent, "class_1_recall": float("nan")}))
        self.assertTrue(guard({**incumbent, "class_4_recall": 0.75}, incumbent))
        self.assertFalse(guard({**incumbent, "class_4_recall": 0.74}, incumbent))
        self.assertFalse(guard({**incumbent, "class_4_support": 41}, incumbent))
        source = ML_PATH.read_text(encoding="utf-8")
        candidate = source[source.index("def train_candidate"):source.index("def training_release_manifest")]
        self.assertLess(candidate.index("class_support_ready(metrics)"), candidate.index("mlflow.sklearn.log_model"))
        self.assertLess(candidate.index("class_recall_nonregression(candidate_metrics, champion_metrics)"),
                        candidate.index("mlflow.sklearn.log_model"))


class DailyInferenceBatchTests(unittest.TestCase):
    def test_intake_and_vital_batches_check_every_row_before_spark_conversion(self):
        from unittest.mock import Mock
        import numpy as np

        spark, model = Mock(), Mock()
        model.feature_names_in_ = ["f"]
        model.classes_ = np.array([3, 1, 2, 4, 5])
        score = nodes_from_source(ML_PATH, {"verify_incumbent_inference", "lineage_predictions"}, {
            "approved_pipeline": model, "features": ["f"], "spark": spark, "F": Mock(),
            "approved_version": "19", "approved_run_id": "run", "scoring_job_run_id": "job",
        })["lineage_predictions"]
        frame = pd.DataFrame({"f": range(17)})
        # A healthy 16-row probe cannot certify the last row in either scoring path.
        for invalid, prediction in [
            ([.2, .2, .2, .2, .3], 5), ([.9, .1, 0., 0., 0.], 1),
            ([np.nan, .1, 0., 0., 0.], 3), ([1.1, -.1, 0., 0., 0.], 3),
            ([.9, .1, 0., 0., 0.], 3.1), ([.9, .1, 0., 0., 0.], 6),
        ]:
            model.predict_proba.return_value = np.array([[.9, .1, 0., 0., 0.]] * 16 + [invalid])
            model.predict.return_value = np.array([3] * 16 + [prediction])
            with self.subTest(last=invalid, label=prediction), self.assertRaisesRegex(RuntimeError, "probability"):
                score(frame.copy(), Mock())
        spark.createDataFrame.assert_not_called()
        model.reset_mock()
        model.predict.return_value = np.array([3] * 17)
        model.predict_proba.return_value = np.array([[.9, .1, 0., 0., 0.]] * 17)
        score(frame, Mock())
        model.predict.assert_called_once()
        model.predict_proba.assert_called_once()
        published = spark.createDataFrame.call_args.args[0]
        self.assertEqual(published["raw_max_probability"].tolist(), [.9] * 17)
        self.assertEqual(published["predicted_triage_acuity"].tolist(), [3] * 17)

    def test_daily_inference_requires_ready_numeric_champion_before_artifact_load(self):
        from unittest.mock import Mock
        registry = Mock()
        load = nodes_from_source(ML_PATH, {"load_approved_pipeline"}, {
            "mlflow": registry, "full_model_name": "workspace.gold.model", "features": ["f"], "re": re,
        })["load_approved_pipeline"]
        ready = dict(version="19", run_id="training-run", status="READY")
        for change in (dict(version="latest"), dict(version="0"), dict(status="PENDING_REGISTRATION"),
                       dict(run_id=None), dict(run_id=" "), dict(run_id=" training-run")):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                load(types.SimpleNamespace(**{**ready, **change}))
        registry.sklearn.load_model.assert_not_called()
        pipeline = registry.sklearn.load_model.return_value
        pipeline.feature_names_in_ = ["f"]
        self.assertEqual(load(types.SimpleNamespace(**ready)), (pipeline, "19", "training-run"))
        registry.sklearn.load_model.assert_called_once_with("models:/workspace.gold.model/19")
        pipeline.feature_names_in_ = ["other"]
        with self.assertRaisesRegex(RuntimeError, "feature contract"):
            load(types.SimpleNamespace(**ready))
